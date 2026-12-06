# Moves keep key revisions

Date: 2026-12-05. Status: proposed.

## Intent

A KeyValue entry's revision should change only when the entry's value is written. Today it also changes when a
TKVL split or join moves the entry to another node: the move `Insert`s the entry into the destination, and every
applied `Insert` takes the writing transaction's revision (`RequirementsApplyer`, `KVObjectState.applyOps`). A
`KeyRevision` check of a moved key (`requireAtRevision`, `PutRequirement.AtRevision`, `deletesAtRevision`,
`prepareRequireRevisions`) then fails although the value never changed.

Callers that re-read and retry (AmoebaFS rename, `SimpleDurableServiceExecutor`) only pay extra retries. A lock-style
caller, which records a key's revision early and checks it at commit, cannot tell the false conflict from a real one:
the JanusGraph backend reports it as `PermanentLockingException` (`janusgraph-aspen/FINDINGS.md`, "Behaviour gaps").
This is wanted as a general rule for every Aspen user, not as a JanusGraph workaround: "a key's revision identifies
the write of its current value" becomes an invariant callers can rely on.

## Goals

- A key moved by any TKVL structural operation keeps its revision: split (`Split`), multi-split (`SplitMany`),
  batch join (`planBatchJoin` / `stageJoin`), and `splitTree` (`KeyValueListNode.splitAt`). Upper tiers use the same
  code and get the same behaviour.
- The store verifies every carried revision against a proof in the same transaction; it never trusts the client's
  claim on its own.
- No cost on ordinary writes (memory `no-hot-path-cost-for-rare-cases`): the extra bytes and checks are paid only by
  moves.

## Non-goals

- Carrying the entry's timestamp. The moved entry gets the moving transaction's timestamp (see Approaches).
- DataObject TKVL trees: they have no per-key revisions.
- Defence against a malicious client. Values are not verified (a client already chooses every value it writes); the
  check guards against buggy or stale clients giving a key a revision it did not hold.
- A persisted-format change: the stored `ValueState` already holds a per-entry revision and timestamp.

## Anti-goals

- Any extra work, bytes or checks on transactions that carry no revision.
- A store accepting a carried revision that no requirement of the same transaction proves.
- Weakening any existing safety argument (last-writer-wins, repair, `appliedBy`, blind-write rules).

## Approaches

1. **Chosen: moves carry the key's revision; the entry's timestamp is the moving transaction's.** The `Insert` op
   optionally carries a revision; the store gives the entry that revision and checks it is proven elsewhere in the
   transaction. Last-writer-wins and repair keep ordering entries by transaction timestamp exactly as now, and
   `appliedBy` tells a carried entry from a written one by its timestamp. No application reads entry timestamps
   (checked: Aspen client/compute, AmoebaFS, amoeba-disk, janusgraph-aspen), so the only visible change is the one
   wanted.
2. Carry revision and timestamp, making a move fully invisible. Rejected: a moved entry could then be older than
   writes its new object already applied, which last-writer-wins and repair would have to reason about, and
   `appliedBy` would need another discriminator (a persisted "moved" flag per entry). More store state and more
   safety arguments for a timestamp nothing reads.
3. A value-matching requirement instead of revision checks. Rejected: it does not make revisions stable, and it
   passes an A -> B -> A change, which is wrong for locks.

## Design

### Wire format

`KeyValueOperation`'s encoding already reserves `HasRevisionMask` (bit 7 of the opcode byte), documented as
`<code>[16-byte object-revision][8-byte timestamp]<varint-data-len><data>` but never written or read. An `Insert`
gains an optional carried revision (`Insert(key, value, carried = Some(rev))`, or a constructor/subclass at the
builder's choice); when present the encoder sets `HasRevisionMask` and writes the 16 revision bytes after the opcode,
replicated into every slice (as the key is). `decode` reads them. `HasTimestampMask` stays unused. No other op may
carry a revision; decode fails `KeyValueEncodingError` if one does.

Ordinary Inserts encode exactly as today: zero bytes or branches added to their path beyond the mask test.

### Store: applying

`RequirementsApplyer` and `KVObjectState.applyOps` (both paths that build a `ValueState` from an Insert, including the
`writer` variant used for growth and size) give a carried Insert's entry `ValueState(value, carried, txTimestamp)`
instead of `ValueState(value, ObjectRevision(txId), txTimestamp)`. `insertWins` is unchanged: it compares the
transaction timestamp first, and the revision only on a timestamp tie.

### Store: checking (vote and apply re-check)

`RequirementsChecker` refuses (abort vote; a new reason, e.g. `UnprovenCarriedRevision`) a KeyValueUpdate holding a
carried Insert unless both hold:

- **Revision-moving or allocating.** The update has a `requiredRevision`, or the transaction allocates the object.
  This keeps 2.5's blind-write rule, and matches what every TKVL move already does (`stageJoin`, `applyChange` for
  `Split`/`SplitMany`, `splitAt`, allocations). (Correction after review: a KeyValue allocation moves no revision, so
  an allocated node whose entries are all carried shows `appliedBy` no trace; tolerated, see transaction-requirements
  2.6.)
- **Proven.** For each carried `(key K, revision r)`, a requirement on a *different* object in the same transaction
  description states `KeyRevision(K, r)`: in a KeyValueUpdate's key requirements or in its `FullContentLock`. The
  carried update's own object never proves its own carry. Any other object counts (no attempt to identify "the"
  source: that is defence against malice, a non-goal). Every
  move already has this proof on its source: a split's source update holds `node.fullContentLock`, a join's absorbed
  node is updated with `rightContentLock`, `splitAt` locks the source with `fullContentLock`. The source's own stores
  enforce that requirement when they vote, so a committed carried revision was the key's revision at commit.
  Checked: every move site holds a `FullContentLock` on its source in every plan variant (`applyChange` stages
  `node.fullContentLock` for both `Split` and `SplitMany`, whatever else the batch does to the node; `stageJoin`
  locks the absorbed node with `rightContentLock`; `splitAt` with `fullContentLock`), and the carried revisions come
  from the same node read as that lock, so the client-side check never rejects a legitimate move.
- The blind-write rule (transaction-requirements 2.5) needs no change: a carried Insert sits either in an allocation
  (exempt) or in an update with a required revision (which covers a key Insert).

This check needs the decoded ops, which `DescriptionValidator` (description only) does not see, so it lives in
`RequirementsChecker` beside the existing blind-write checks (`KVWrites`, `refuseBlindWrites`). It runs only when the
update holds a carried Insert. `TransactionBuilder` applies the same rule client-side, as it mirrors the other
structural rules, so a bad move fails at build time.

### Store: `appliedBy`

`RequirementsApplyer.appliedBy` takes a KeyValueUpdate without a required revision as applied when some entry carries
the transaction's revision. A carried entry can now carry a revision `r` in an object that `r` itself wrote blindly
and that one store missed: that store would wrongly skip `r`'s write on recovery. The test becomes: an entry whose
revision is `r` **and whose timestamp is `r`'s timestamp**. `appliedBy` gains the transaction's start timestamp:
both `Tx` call sites (`appliedHere`, and the apply path beside `RequirementsApplyer.apply`) pass `txd.startTimestamp`,
the value `apply` stamps on entries; a recovered `Tx` has it in its description.

A carried entry's timestamp is its mover's, which must be strictly later than `r`'s. This is guaranteed by
construction, not left to which read path loaded the node (cache, other instance): every move site calls
`tx.ensureHappensAfter(vs.timestamp)` for each entry it carries, using the entry timestamp from the node as read.
`TransactionBuilder.buildTransaction` takes the start timestamp from `HLCTimestamp.now` after those updates, and
`happensAfter` is strictly later than every observed timestamp. The safety doc records this argument.

Invariant: once every store has applied an object's committed updates, a `(key, revision)` pair of that object
names one value at every store. TKVL moves never land on a key the destination holds (the destination is new, or a
join survivor whose range excluded the key, serialized by the locks above), so the pair is fresh there. A non-TKVL
user moving a key onto one its object holds gets last-writer-wins: the carried entry's later timestamp wins at every
store and a late apply of the older write loses `insertWins`. Repair compares each key by revision and entry timestamp
(`RepairSnapshot.keyVersions`), so a store holding the older value under the same revision differs per key (the
carried entry has the later timestamp) and is reconciled; the carrying update also moved the object's revision (the
first check above), which that store lacks.
(Correction after review: a missed allocation is found because the store lacks the object; a key already held at the
carried revision keeps its older entry timestamp; carrying onto a key the destination holds is unsupported. See
transaction-requirements 2.6, Repair.) (Second correction: keeping the older entry timestamp is a silent divergence,
since an Exists-checked Insert started between the two timestamps applies only at the lagging store. Repair now
compares each key by revision and entry timestamp and reinstalls it at the read's, the newest among the stores
matching the revision.)

### Client: TKVL move sites

Plans must distinguish a moved entry (carry its revision as read) from a written one (a batch put, the key being
inserted or renamed; no carry). The plan types that hold new content become per-key "value plus optional carried
revision":

- `Split.newContent` and `NewNode.content` (`KeyValueListNode`): the keys of `moveList` / each run that came from the
  node as read carry `fullContent(k).revision`; a key the batch or insert writes does not, even when it already
  existed (its value changes, so its revision must).
- `planBatchJoin`: the absorbed entries `source.contents` carry their revisions.
- `splitAt` (`splitTree`): `rightContents` carry their revisions.
- `ObjectAllocator.allocateKeyValueObject` / `stageKeyValueObjectAllocation` take the carried revisions (a parallel
  map, or a `Map[Key, (Value, Option[ObjectRevision])]` overload: builder's choice). All API changes are additive:
  `Insert(key, value)`, `allocateKeyValueObject` and `stageKeyValueObjectAllocation` keep their signatures and
  meaning (AmoebaFS and amoeba-disk call them).

`allocateChain` and `createInitialNode` write new content: no carry. `SplitFinalizationAction` writes new upper-tier
entries: no carry. Root reduction and tail removal move no entries.

Carrying is always on for KV trees; there is no option to turn it off.

## Tests

- Pure plan tests (`KeyValueNodePlanSuite`, `SplitPlanSuite`): moved keys carry their read revision, written keys
  (including a put of a moved-range key that exists) do not, for single split, multi-split, batch join and the
  insert/rename splits.
- Codec: an Insert with and without a carried revision round-trips for Replication and an RS IDA; any other op with
  `HasRevisionMask` fails to decode.
- Store (checker/applier level): a carried Insert is refused without a revision-moving/allocating update, and without
  a matching `KeyRevision`/`FullContentLock` proof on another object; accepted with one; the applied entry has the
  carried revision and the transaction's timestamp. A carried revision proven only on its own object is refused.
  `appliedBy` does not count a carried entry for the carried revision's transaction, and still counts a genuine
  blind write. A store that missed a carrying update is found by repair.
- Every move site raises the transaction's start timestamp above each carried entry's timestamp.
- Integration: a revision recorded before a split, a multi-split, a join and a `splitTree` still passes
  `prepareRequireRevisions`, `requireAtRevision`, `AtRevision` and `deletesAtRevision` afterwards; a real write of the
  key in between still fails them.
- The existing suites, AmoebaFS and amoeba-disk (`sbt publishLocal`, then `sbt test` in both, per CLAUDE.md), and
  the janusgraph-aspen lock tests.

## Documents to update

- `client/tkvl/CLAUDE.md`: replace the "Splits and joins move keys with new revisions" bullet with the new rule.
- `server/store/CLAUDE.md`: carried Inserts, their check, `appliedBy`'s timestamp match.
- `docs/safety/transaction-requirements.md`: the revision invariant, the proof rule and the `appliedBy` argument.
- `janusgraph-aspen/FINDINGS.md` (janusgraph repo): remove the behaviour gap.
- `Todo.txt`: remove the item.

## Left to the builder

- How `Insert` represents the carried revision (field, subclass) and the name of the abort reason.
- Which allocation-API shape carries the revisions.
- Where in `RequirementsChecker` the proof check sits, provided it runs at vote and at apply re-check and only for
  updates holding a carried Insert.

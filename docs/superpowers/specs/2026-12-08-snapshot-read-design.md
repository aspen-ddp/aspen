# Snapshot reads: consistent multi-object reads

Date: 2026-12-08

## Intent

Let a client read several objects in one request and get back a set that is consistent with respect to every
transaction: if any returned object reflects a transaction T (its value is T's write, or a later value whose history
includes T), then every returned object T wrote reflects T as well. Objects T did not touch may be at any version
consistent with the same rule.

The guarantee deliberately includes histories, not just the visible writer: if T wrote A and B and a later T2
overwrote only B, a result holding B at T2 and A from before T is **not** acceptable (RAMP's read-atomic definition
would accept it; we do not). Meeting that guarantee without a write-side cost turns out to give a full snapshot: the
returned set is exactly the committed state of every object at one moment (the start of the final validation pass).
The feature is therefore called a **snapshot read**.

It is a general-purpose client feature, expected to be used rarely. It must cost nothing on the write path.

## Goals

- One client call reading N objects (DataObjects and KeyValue objects, mixed, any pools) and returning a snapshot as
  defined above.
- Pure client-side mechanism built from existing reads: settled reads (`BaseReadDriver.settle`, `awaitCommit` parking
  in `Frontend.parkRead`) and `MetadataOnly` reads. No server, protocol, codec or transaction changes.
- Quiet objects: two read round trips (data, then a metadata validation pass).
- A deadline form, so a caller can bound the wait.

## Non-goals

- Byte-range reads, append positions and ranged-write state in a snapshot (can be added later; DataObject validation by
  revision already covers them).
- Guaranteed progress on objects under continuous writes: the read may never stabilize and then fails at its deadline.
- Any interaction with transactions (a snapshot read is not a transaction's read set and creates no requirements).

## Anti-goals

- Any per-transaction cost on writers or stores (sibling/write-set metadata, extra locks, CRL writes). This ruled out
  the RAMP-Fast style design and the read-only-transaction design (below).
- Returning early from a settled wait. The wait on an undecided lock holder is required for soundness (see
  `client/internal/CLAUDE.md`, settled reads), so a snapshot read never returns before it; a caller bounds it with the
  deadline and fails.

## Approaches considered

1. **Read, then a settled validation pass, repeated until stable (chosen).** Read everything; once every read has
   completed, read everything again with settled reads (metadata only where that suffices) and compare. Unchanged
   means snapshot. Purely a read, no collisions with writers, no write-path cost. Cost: two round trips when quiet;
   waits for in-flight writers to resolve; may not settle under continuous writes.
2. **Read, then commit a read-only transaction** holding `SharedRevisionLock`/`KeyRevision` requirements on everything
   read (`replaySafe`). Reuses the commit machinery, but every snapshot read becomes a Paxos commit with CRL writes,
   and its shared locks collide with concurrent writers (and vice versa). Rejected: too costly for writers.
3. **RAMP-style write-set metadata** (stores record, with each object, the other objects its last writer touched).
   Rejected: it detects only the visible writer's siblings, so it cannot meet the history guarantee (T masked by T2),
   and it adds a per-transaction cost.

## Why approach 1 is sound

Definitions: pass P1 reads every object; pass P2 starts only after every P1 read has completed, and reads every
object with a settled read.

- Every value P1 returns reflects only transactions committed before P2 starts: a store serves only applied state, a
  store applies only committed transactions, and every P1 reply arrived before P2 started.
- A settled read reflects every transaction that committed before it began (`client/internal/CLAUDE.md`, settled
  reads: commit voters hold T's locks until they apply T, and the stores that neither applied T nor hold its lock are
  below the read threshold).
- So if, for every object, P2's state matches P1's (comparison rules below), P1's value of each object is exactly that
  object's committed state at P2's start. All objects are then taken at one moment, which implies the guarantee.
- Revisions are transaction ids and never repeat, and every refcount change advances `ObjectRefcount.updateSerial`
  (`RefcountUpdate.advancesSerial`), so equality cannot hide an intervening change (no ABA) where the comparison relies on
  them.

### What "matches" means

- **DataObject, metadata read:** same revision and same refcount (`updateSerial` and count). Every `DataUpdate`
  requires a revision and moves it, so content changes always change the revision.
- **KeyValue object:** the object revision and refcount are not enough: a blind key `Insert` moves no object
  revision. P2 repeats the object's own read type (full, key set, or key range) settled, and matches when the object
  revision, refcount and, for every key in the read, presence and (revision, timestamp) are equal, and the set of
  present keys within the read (key set, or range bounds) is the same. Timestamps are included because a TKVL move
  keeps a key's revision at a new timestamp, and a superseding Insert may differ only there.
- **Deleted/missing objects:** see the failure rules below.

### Loop

1. P1: read every object with its requested read type (an ordinary read is enough; a settled one is not needed for
   soundness).
2. Validation pass: once all reads of the previous pass completed, read every object settled: `MetadataOnly` for
   DataObjects whose candidate came from the previous pass, the same read type for KeyValue objects.
3. If every object matches its candidate, return the candidates.
4. Otherwise, every object that did not match needs a new candidate. For KeyValue objects the validation reply is that
   candidate. DataObjects are read again with data in the next pass. Then go back to step 2. The next pass validates every object again, not only the changed
   ones, because the moment the snapshot is taken moves forward.
5. Stop with a failure at the deadline.

A pass is every read it issues: settled validations and data re-reads together. The next pass starts only when every
read of the current one has completed, and it covers every object, including those re-read with data. Only a pass that
needed no data re-read and found every object matching ends the loop. So a mismatched DataObject costs a data read in
one pass and a validation in the next. The validation reply's revision is never reused to skip that step, because it
comes without data. (Builder's call, confirmed by the reviewer's reading.)

A timestamp mismatch for a KeyValue key can be a false mismatch. An ordinary P1 read restores the max timestamp over
the replies it got, which may all be from voters that have not applied yet. That costs a pass and never gives a wrong
answer. In a quiet system the passes agree.

## Decisions (made in the conversation)

- History-inclusive guarantee (above), not RAMP's read-atomic.
- Approach 1.
- Client-side only, limited where possible to metadata reads for validation.

## Builder's calls (proposed by Claude, not discussed; change freely)

- **Name and API:** `AspenClient.readSnapshot(reads: Seq[SnapshotRead], deadline: Option[Deadline] = None):
  Future[SnapshotResult]`. `SnapshotRead` is a small sealed type: `Data(ptr)`, `KeyValue(ptr)`, `Keys(ptr, keys)`,
  `KeyRange(ptr, start, end, ordering)`, `Metadata(ptr)`. The result gives each request's state, typed per request
  (e.g. `result(i)`/typed accessors, or one result type per request kind). Public, because applications use it.
- **Untimed by default**, like `settledReader`. With a deadline, each pass's reads get the time left
  (`ClientObjectReader.Limit.By` semantics); past it the call fails with `ReadTimeout` for an object still being read,
  or a new `SnapshotNotStable` (a `TransientReadError`) when the passes complete but never match.
- **Failure on missing objects:** if any read fails (`InvalidObject`, including proven deletion), the snapshot read
  fails with that error, as an ordinary read would. No partial results. This holds in any pass, including for an
  object P1 read successfully and that was deleted before a later pass.
- **Deadline type:** `scala.concurrent.duration.Deadline`, the type `settledReaderBy` takes, shared by all passes.
  Validation reads can go through `ClientObjectReader(settled = true)` with `Limit.By`.
- **Duplicate pointers** in one request are an error (`IllegalArgumentException`), so each object has one read type.
- **No backoff between passes.** The settled waits already pace a busy object; a mismatch starts the next pass at once.
- **Single-object request:** still validated (it is the same code path, and one object's snapshot must also reflect
  commits it missed in P1, as for any read). Builder may short-circuit to one settled read, which is equivalent.
- **KeyValue validation transfers values again.** Acceptable for a rare feature; a key-metadata-only read type would be
  an optimization for later, not part of this work.

## Constraints

- Server threading rules are untouched: no server code changes.
- Tests must be deterministic (`LockstepThreading`) and fast; no flaky tests.
- Update `client/CLAUDE.md` (API) and `client/internal/CLAUDE.md` (mechanism and soundness argument); not the root
  CLAUDE.md.
- After changing `client`, `sbt publishLocal` and run the AmoebaFS and amoeba-disk test suites (public API added).

## Tests the builder should cover

- T wrote A and B; P1 reads A before T's prepare reaches A's stores and B after T applied: result has both at T.
- The masked case: T wrote A and B, T2 then wrote only B; P1 sees A before T and B at T2: result has A at T or later.
- A lock of an undecided transaction on one object during validation: the read waits for it, both outcomes.
- KeyValue: a blind key Insert between passes is detected (object revision unchanged); a TKVL move (same key revision,
  new timestamp) is detected; a key inserted into a range read is detected.
- Refcount change between passes is detected.
- Continuous writes until the deadline: fails with `SnapshotNotStable`/`ReadTimeout`, no hang.
- Deleted object fails the read.
- Quiet objects: exactly two passes.

## Left to the builder

- Where the loop lives (a `SnapshotReader` in `client/internal/read` driving `ReadManager.read` is the natural place)
  and how results are typed.
- How pass results are compared for each `ObjectState` subclass.

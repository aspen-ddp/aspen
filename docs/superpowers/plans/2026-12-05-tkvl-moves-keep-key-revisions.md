# Moves Keep Key Revisions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A key moved by a TKVL split, multi-split, join or `splitTree` keeps its revision, so a `KeyRevision` check
recorded before the move still passes while the value is unchanged.

**Architecture:** An `Insert` may carry a revision (the unused `HasRevisionMask` bit of the op encoding). Stores give
the entry the carried revision and the transaction's timestamp, and accept a carry only in a revision-moving or
allocating update, proven by a `KeyRevision(K, r)` on another object of the same transaction (shared rule object,
checked by `TransactionBuilder` and `RequirementsChecker`). `appliedBy` matches an entry's revision and timestamp. The
TKVL move sites carry each moved key's revision as read and raise the transaction's timestamp above it.

**Tech Stack:** Scala 3, sbt, ScalaTest (`AnyFunSuite`, `atest` async integration tests).

**Spec:** `docs/superpowers/specs/2026-12-05-tkvl-moves-keep-key-revisions-design.md`

Paths below are relative to `src/main/scala/io/github/aspen_ddp/aspen/` (main, `M/`) and
`src/test/scala/io/github/aspen_ddp/aspen/` (test, `T/`).

## Global Constraints

- No extra bytes, checks or allocations for transactions with no carried Insert: every new check is skipped unless an
  update holds one.
- Only `Insert` may carry a revision; `HasTimestampMask` stays unused; any other op or that bit fails decode with
  `KeyValueEncodingError`.
- A carried entry's timestamp is the transaction's timestamp; `insertWins` is unchanged.
- API changes are additive: `Insert(key, value)`, `ObjectAllocator.allocateKeyValueObject` and
  `stageKeyValueObjectAllocation` keep their current calls compiling with their current meaning.
- DataObject TKVL trees are untouched.
- Commit directly on main. Full test runs use a 100 s hang timeout, not longer. No flaky tests.

## Review Focus

1. A batch that both writes a key and splits its node: the written key must not carry (its value changed). Pinned by
   Task 4's `a split carries moved keys and not keys the batch writes`.
2. A put that replaces an existing key whose node splits in the same plan (key held, value new): must not carry.
   Pinned by Task 4's `an insert replacing a held key that splits the node does not carry it`.
3. A recovered vote re-applying a carried Insert onto its own already-applied entry: must be idempotent (same
   revision, same timestamp). Pinned by Task 3's `re-applying a carried Insert leaves the entry unchanged`.
4. A carried key proven only by a `KeyRevision` in its own update: refused. Pinned by Task 2's
   `a carry proven only on its own object is refused`.
5. A real write of a key between a lock's read and a move: the lock must still fail. Pinned by Task 5's
   `a write before the split still fails the lock`.

---

### Task 1: Insert carries a revision on the wire

**Files:**
- Modify: `M/common/objects/KeyValueOperation.scala`
- Test (create): `T/common/objects/KeyValueOperationSuite.scala`

**Interfaces:**
- Produces: `class Insert(val key: Key, val value: Array[Byte], val revision: Option[ObjectRevision])` (the existing
  `def revision: Option[ObjectRevision] = None` becomes this val); `Insert.apply(key: Key, value: Array[Byte])`
  unchanged (revision `None`); new `Insert.apply(key: Key, value: Array[Byte], revision: Option[ObjectRevision])`.

- [ ] **Step 1: Write the failing tests** in `KeyValueOperationSuite`:
  - `an Insert with a carried revision round-trips` — for `Replication(3, 2)` and `ReedSolomon(5, 3)`: encode
    `List(Insert(k, v, Some(r)), Insert(k2, v2), Delete(k3))`, decode slice 0 (Replication) / restore values from the
    slices (RS: assert key and revision only from slice 0), assert the first Insert's `revision == Some(r)`, the
    second's `== None`.
  - `a plain Insert encodes as before` — `Insert(k, v).encodedLength == 1 + varint(len) + len` (no 16 bytes) and the
    opcode byte is `InsertCode` with no mask bit.
  - `a revision on any other op, or a timestamp bit, fails to decode` — hand-build bytes: `(DeleteCode |
    HasRevisionMask)` + 16 bytes + len + key, and `(InsertCode | HasTimestampMask)` + ...; both throw
    `KeyValueEncodingError`.
- [ ] **Step 2: Run** `sbt 'testOnly *KeyValueOperationSuite'` — expect compile failure (no 3-arg Insert).
- [ ] **Step 3: Implement.** Opcode byte = `InsertCode | HasRevisionMask` when carried, followed by the 16-byte
  revision (`ObjectRevision.toArray` / `ObjectRevision(arr)`), then the varint data length and data, as the format
  comment documents. The revision bytes are replicated into every IDA slice. `encodedLength` adds 16 only when
  carried; plain ops take the existing path unchanged. `decode` reads the 16 bytes when the bit is set, refuses it on
  any code but `InsertCode`, and refuses `HasTimestampMask`.
- [ ] **Step 4: Run** the suite — PASS; then `sbt 'testOnly *KVObjectStateSuite *RequirementsApplyerSuite'` — PASS.
- [ ] **Step 5: Commit** `Insert can carry a key revision (HasRevisionMask)`.

### Task 2: The carried-revision rule (client and store)

**Files:**
- Create: `M/common/transaction/CarriedRevisions.scala`
- Modify: `M/common/transaction/RequirementError.scala` (new error), `M/client/TransactionError.scala` (new error),
  `M/client/internal/transaction/TransactionBuilder.scala` (beside `refuseBlindWrites`, ~line 123),
  `M/server/store/RequirementsChecker.scala` (the `KeyValueUpdate` case, after `refuseBlindWrites`, ~line 167)
- Test (create): `T/common/transaction/CarriedRevisionsSuite.scala`; modify `T/server/store/RequirementsCheckerSuite.scala`,
  `T/client/TransactionFailureSuite.scala`

**Interfaces:**
- Consumes: Task 1's `Insert.revision`.
- Produces:
  ```scala
  object CarriedRevisions:
    enum Violation:
      case NotRevisionMoving(key: Key)
      case Unproven(key: Key, revision: ObjectRevision)
    /** Each (key, revision) a KeyRevision or FullContentLock entry states, with the objects stating it */
    def proofs(updates: Iterable[(ObjectId, Option[FullContentLock], List[KeyRequirement])])
        : Map[(Key, ObjectRevision), Set[ObjectId]]
    /** The first carried Insert of `ops` (an update of `objectId`) the rule refuses */
    def violation(objectId: ObjectId, requiredRevision: Option[ObjectRevision], allocated: Boolean,
                  ops: List[KeyValueOperation],
                  proofs: => Map[(Key, ObjectRevision), Set[ObjectId]]): Option[Violation]
  ```
  `case class CarriedRevisionRefused() extends RequirementError` (purely local, like `BlindWrite`);
  `final case class UnprovenCarriedRevision(objectPointer: ObjectPointer, reason: String) extends TransactionCreationError`.

- [ ] **Step 1: Write the failing tests.** `CarriedRevisionsSuite` (pure):
  - `ops without a carried Insert pass without evaluating proofs` (pass a `proofs` thunk that throws).
  - `a carry in an update with neither a required revision nor an allocation is refused` → `NotRevisionMoving(k)`.
  - `a carry proven by a KeyRevision on another object passes`; `... by a FullContentLock entry on another object passes`.
  - `a carry proven only on its own object is refused` → `Unproven(k, r)`.
  - `a carry proven at a different revision is refused`.
  - `an allocated object's carry passes with a proof and no required revision`.
  `RequirementsCheckerSuite`: `a carried Insert without a proof votes CarriedRevisionRefused`, and
  `a carried Insert proven on another object passes` (two `KeyValueUpdate`s in `requirements`: destination with a
  required revision and the encoded carried Insert; source with `FullContentLock(List(KeyRevision(k, r)))`).
  `TransactionFailureSuite`: `an unproven carried Insert fails the build with UnprovenCarriedRevision`.
- [ ] **Step 2: Run** `sbt 'testOnly *CarriedRevisionsSuite *RequirementsCheckerSuite *TransactionFailureSuite'` — FAIL.
- [ ] **Step 3: Implement** `CarriedRevisions`, then call it: in `RequirementsChecker.check` with
  `allocated = allocating.contains(oid)` and proofs from every `KeyValueUpdate` in `requirements` (built lazily, once
  per check, only when needed), throwing `ObjectErr(oid, CarriedRevisionRefused())`; in `TransactionBuilder` for each
  `KVUpdate` (allocated = `allocatingObjects.exists(_.id == pointer.id)`), throwing `UnprovenCarriedRevision` with a
  message naming the key and what is missing. The checker runs it at vote and at apply re-check (both go through
  `check`).
- [ ] **Step 4: Run** the three suites — PASS; then `sbt 'testOnly *DescriptionValidatorSuite *BlindWrite*'` — PASS.
- [ ] **Step 5: Commit** `Stores and TransactionBuilder accept a carried revision only when proven`.

### Task 3: Stores apply carried revisions; appliedBy matches timestamps

**Files:**
- Modify: `M/server/store/RequirementsApplyer.scala` (Insert case ~line 140; `appliedBy` ~line 52),
  `M/server/store/KVObjectState.scala` (`growth` ~line 84, `applyOps` ~line 158), `M/server/transaction/Tx.scala`
  (`appliedHere` ~line 450 and the call at ~line 1295)
- Test: `T/server/store/RequirementsApplyerSuite.scala`, `T/server/store/KVObjectStateSuite.scala`

**Interfaces:**
- Consumes: Task 1's `Insert.revision`.
- Produces: `RequirementsApplyer.appliedBy(transactionId: TransactionId, timestamp: HLCTimestamp, requirements, objects,
  allocatedOver)`; callers pass `txd.startTimestamp`.

- [ ] **Step 1: Write the failing tests** (`RequirementsApplyerSuite`):
  - `a carried Insert gives the entry the carried revision and the transaction's timestamp`.
  - `re-applying a carried Insert leaves the entry unchanged` (apply twice, same tx; entry revision and timestamp equal
    after both).
  - `appliedBy does not count an entry carrying the revision at a later timestamp` (object with entry `(rev1, ts 200)`,
    `appliedBy(tx(rev1), HLCTimestamp(100), blind KeyValueUpdate, ...)` is empty).
  - `appliedBy still counts a blind write's entry` (entry `(rev of tx1, ts 100)`, `appliedBy(tx1, ts 100, ...)`
    contains the object).
  `KVObjectStateSuite`: `applyOps and growth use the carried revision` (applyOps with `writer = Some((txRev, ts))`
  yields the carried revision on the entry).
- [ ] **Step 2: Run** `sbt 'testOnly *RequirementsApplyerSuite *KVObjectStateSuite'` — FAIL.
- [ ] **Step 3: Implement.** The entry revision is `o.revision.getOrElse(ObjectRevision(transactionId))` (applyOps:
  `getOrElse` the writer's revision), and `insertWins` gets that same revision, so a re-apply ties and stays a no-op in
  effect. `appliedBy`'s blind-update branch requires `vs.revision == rev && vs.timestamp == timestamp`. Update both
  `Tx` call sites. Update the `appliedBy` scaladoc with the strictly-later argument (spec, "Store: appliedBy").
- [ ] **Step 4: Run** the two suites, then `sbt 'testOnly *server.transaction.* *ReplayIntegrationSuite *StoreRepairerSuite'` — PASS.
- [ ] **Step 5: Commit** `Stores apply carried key revisions; appliedBy matches the entry timestamp`.

### Task 4: TKVL moves carry their keys' revisions

**Files:**
- Modify: `M/client/tkvl/KeyValueListNode.scala` (`Split`, `NewNode`, `split` ~606, `planInsert`/`planRename` splits
  ~564/598, batch split ~711-717, `planBatchJoin` ~816, `applyChange` ~866-878, `allocateNewNodes` ~886,
  `stageJoin` ~957, `splitAt` ~1222), `M/client/ObjectAllocator.scala`
- Test: `T/client/tkvl/KeyValueNodePlanSuite.scala`, `T/client/tkvl/KeyValueListNodeSplitAtSuite.scala`

**Interfaces:**
- Consumes: Task 1's 3-arg `Insert`.
- Produces:
  - `final case class NewEntry(value: Value, carried: Option[ValueState])` in `KeyValueListNode`;
    `Split.newContent: Map[Key, NewEntry]`, `NewNode.content: Map[Key, NewEntry]`.
  - `ObjectAllocator.allocateKeyValueObject(..., carried: Map[Key, ObjectRevision] = Map())` and
    `stageKeyValueObjectAllocation(..., carried: Map[Key, ObjectRevision] = Map())`, new last parameter: an Insert of a
    key in `carried` takes its revision.
  - `planBatchJoin`'s Inserts carry `source.contents(k).revision`.

- [ ] **Step 1: Write the failing tests** (`KeyValueNodePlanSuite`, pure):
  - `a split carries moved keys and not keys the batch writes` — node holding a..j at distinct revisions, a batch
    putting one new key and rewriting one held key that both land on the new side: every other moved key's
    `NewEntry.carried.map(_.revision)` is its revision as read; the two written keys have `carried == None`.
  - `a multi-split carries every moved key` — same check over all `SplitMany.newNodes`.
  - `an insert replacing a held key that splits the node does not carry it` (`planInsert` of a held key with a larger
    value).
  - `a renamed key never carries` (`planRename` split).
  - `a batch join's inserts carry the absorbed entries' revisions`.
  `KeyValueListNodeSplitAtSuite`: `a move commits at a timestamp later than every carried entry's` (after a split
  and a join, each carried entry's stored timestamp is the moving transaction's and is `>` the timestamp it had before
  the move), and `splitAt carries the moved keys' revisions` (read the new right node after commit;
  entry revisions equal those read before).
- [ ] **Step 2: Run** `sbt 'testOnly *KeyValueNodePlanSuite *KeyValueListNodeSplitAtSuite'` — FAIL.
- [ ] **Step 3: Implement.** A key carries iff the node as read held it and the plan does not write it (insert's key,
  rename's new key, a batch's puts); pending entries never carry. Executors pass the carried revisions to the
  allocator and, for every carried entry (splits, multi-splits, joins via `rightContents`, `splitAt`), call
  `tx.ensureHappensAfter(vs.timestamp)` before staging. `allocateChain` and `createInitialNode` pass nothing.
- [ ] **Step 4: Run** `sbt 'testOnly *client.tkvl.*'` — PASS.
- [ ] **Step 5: Commit** `TKVL splits, joins and splitTree carry moved keys' revisions`.

### Task 5: End-to-end: locks survive moves

**Files:**
- Test: `T/client/tkvl/TKVLBatchSuite.scala` (`TKVLBatchRequirementSuite`, KV trees only, node size 400)

- [ ] **Step 1: Write the tests** (`atest`, `KeyValueObjects:` prefix). Each records `(k, rev)` with `tree.get`, forces
  the move through another batch, then commits a check of `k` at `rev`:
  - `a revision recorded before a split still holds after it` — check via `prepareRequireRevisions` (with
    `replaySafe`), `requireAtRevision`, an `AtRevision` put and `deletesAtRevision` (one transaction each, fresh
    state); all commit.
  - `... before a multi-split ...` (one batch large enough for `SplitMany`).
  - `... before a join ...` (delete the left node's keys so it absorbs the node holding `k`).
  - `... before splitTree ...` (check `k` in the new right tree).
  - `a write before the split still fails the lock` — rewrite `k`, then split; the check fails with
    `KeyNotAtRevision` (or aborts).
- [ ] **Step 2: Run** `sbt 'testOnly *TKVLBatchRequirementSuite -- -z "recorded before"'` — PASS (Tasks 1–4 in
  place); temporarily revert Task 4's carry in one site locally to confirm the split test fails, then restore.
- [ ] **Step 3: Commit** `Integration tests: key revisions survive splits, joins and splitTree`.

### Task 6: Docs, full run, applications

**Files:**
- Modify: `M/client/tkvl/CLAUDE.md` (replace the "Splits and joins move keys with new revisions" bullet),
  `M/server/store/CLAUDE.md` (carried Inserts, their check, `appliedBy`), `docs/safety/transaction-requirements.md`
  (revision invariant, proof rule, `appliedBy` strictly-later argument, repair argument), `Todo.txt` (remove the item),
  `../janusgraph/janusgraph-aspen/FINDINGS.md` (remove the behaviour gap; separate repo, separate commit)

- [ ] **Step 1:** Update the documents as listed, stating the rule as the spec does.
- [ ] **Step 2:** `sbt test` (100 s hang timeout) — all PASS; rerun any failure to check for flakiness before acting.
- [ ] **Step 3:** `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoeba-disk` — PASS; run the
  janusgraph-aspen lock tests (`AspenLockKeyColumnValueStoreTest`, `GraphTreeCommitTest`) — PASS.
- [ ] **Step 4: Commit** `Docs: moves keep key revisions; Todo item done` (and the FINDINGS commit in janusgraph).

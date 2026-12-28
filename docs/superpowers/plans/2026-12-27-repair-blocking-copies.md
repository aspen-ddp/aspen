# Repair Blocking Copies Sooner: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Repair a copy that makes transactions abort within about 15 s, and drain the repair backlog several times faster.

**Architecture:** Abort votes report suspect objects to `RepairService`, which looks each up once per cooldown and repairs it through `StoreRepairer`'s existing path. The scan repairs several entries at once, deletes them in batches, and walks each tree in resumable laps. All repairs of a host share one set of permits.

**Tech Stack:** Scala 3, ScalaTest, protobuf (`codec.proto`), sbt.

**Spec:** `docs/superpowers/specs/2026-12-27-repair-blocking-copies-design.md` (approved, commit 54182355). Read it with this plan.

## Global constraints

- Commit on `main`, no feature branch. At execution start, copy this plan to `docs/superpowers/plans/2026-12-27-repair-blocking-copies.md` and commit it.
- An abort causes no I/O, lock wait or unbounded work on a store's executor.
- No new message, and no change to any vote or outcome. Repairs install data only through `StoreRepairer`.
- Values: `MaxSuspects` 1,024 per store; `SuspectCooldown` 10 s; `SuspectLookupTimeout` 15 s; lookups 1 per store and `MaxSuspectLookups` 16 per host; `MaxEntriesPerScan` 8; `ErrorTreeShare` 60 s; `MaxDeletesPerBatch` 64; `RepairDeadline` 60 s; `maxConcurrentRepairs` default 16.
- Tests use injected clocks and promises, never sleeps. Full runs finish within 100 s.
- Scala 3 quiet syntax, indented if/then/else. No backward compatibility needed for persisted data.
- Main paths below are relative to `src/main/scala/io/github/aspen_ddp/aspen/`, test paths to the same package under `src/test/scala/`.

## Review focus

Inputs the spec implies but does not list as tests; each is pinned in the task named.

- The store moves to another host while a delete batch is queued: no entry of the batch is deleted (Task 2).
- A malformed ErrorTree entry among concurrent repairs: its slot, claim and permit are freed and the scan completes (Task 3).
- An administrator lowers `maxConcurrentRepairs` below what is in use: nothing new is granted until use falls below it (Task 1).
- A suspect that was deleted everywhere else: its slice is dropped and its entry removed (Task 5).
- Aborts on a store that is rebuilding or leaving: ignored, and its suspects are dropped (Task 5).

## Task 1: Permits, claims and the host limit

**Files:** create `server/repair/RepairPermits.scala`, `server/repair/ObjectClaims.scala`; modify `server/repair/HostRepairLimits.scala`, `src/main/protobuf/codec.proto` (`HostRepairLimits`, field 2 `uint32 maxConcurrentRepairs`). Tests: create `RepairPermitsSuite`, `ObjectClaimsSuite`; extend `RepairPolicySuite` (all in `server/repair/`).

**Produces:**
- `case class HostRepairLimits(maxConcurrentStoreScans: Int, maxConcurrentRepairs: Int = 16)`; each field decodes 0 as its own default.
- `final class RepairPermits(limit: () => Int)`: `acquire(suspect: Boolean): Future[RepairPermits.Permit]`; `Permit.release(): Unit` (idempotent); `limitChanged(): Unit`.
- `final class ObjectClaims`: `tryClaim(id: ObjectId): Option[Claim]`; `claim(id: ObjectId): Future[Claim]` (FIFO behind the holder); `Claim.release(): Unit` (idempotent).

Steps:
- [ ] Write failing tests, asserting:
  - limit 4, all taken, one scan then one suspect waiting: a release grants the suspect first;
  - limit 4: a third suspect waits while scans still get the other 2 permits;
  - limit 1 with both kinds always waiting: grants alternate;
  - limit lowered 4 to 2 with 4 held: no grant until 1 is held; raised, `limitChanged()` grants at once;
  - releasing a permit or claim twice frees one only;
  - `tryClaim` on a held id is `None`; two `claim`s are granted in order; other ids are unaffected;
  - `HostRepairLimits(11, 7)` round-trips, and empty bytes decode to `(4, 16)`.
- [ ] Run `sbt 'testOnly *RepairPermitsSuite *ObjectClaimsSuite *RepairPolicySuite'`; expect compile failure.
- [ ] Implement. The suspect cap is `max(1, limit / 2)`. Complete promises outside the internal lock.
- [ ] Run again; expect PASS. Commit "Repair: host-wide repair permits and per-object claims".

## Task 2: Batched entry deletes

**Files:** create `server/repair/EntryDeleter.scala`; modify `server/repair/StoreRepairer.scala` (reuse `deleteEntryIfUnchanged`). Test: create `server/repair/EntryDeleterSuite.scala` on `IntegrationTestSuite`.

**Produces:** `final class EntryDeleter(maxPerBatch: Int = 64)`, one per store and tree, with
`delete(key: Key, revision: ObjectRevision, stillOwned: () => Future[Boolean], batch: List[(Key, ObjectRevision)] => Future[Unit], single: (Key, ObjectRevision) => Future[Unit]): Future[Boolean]`.
True once the delete committed, false if the store is no longer owned, failed if the entry's own delete failed.

Steps:
- [ ] Write failing tests, asserting:
  - with the first batch held open, 100 more deletes queue, then go as batches of 64 and 36, never two at once;
  - a batch with one rewritten entry: that entry stays and its future fails, the others are deleted and true;
  - `stillOwned` false: every queued future is false, and `batch` and `single` are never called;
  - a batch that never completes is given up after `RepairDeadline`, and the next batch runs;
  - against a real ErrorTree of several nodes, deleting every entry through one deleter leaves no empty node but the head (check with `foreachNode`).
- [ ] Run `sbt 'testOnly *EntryDeleterSuite'`; expect compile failure.
- [ ] Implement. In `StoreRepairer`, `batch` is one transaction using `tree.prepareUpdates(Nil, Nil, deletesAtRevision = entries)` plus `MissedUpdateFinalizationAction.limitTracking(entryPool, tx)` and the `testingOnlyBeforeEntryDelete` seam. When a batch fails, run `single` for each entry, one after another.
- [ ] Run again; expect PASS. Commit "Repair: delete repaired entries in batches, one at a time per store and tree".

## Task 3: Several entries at once

**Files:** create `server/repair/StoreRepairState.scala`, `server/repair/RepairDeadlines.scala`; modify `server/repair/StoreRepairer.scala`, `client/tkvl/TierEngine.scala` and `client/tkvl/TieredKeyValueList.scala` (`foreachInRange` gains `stopWhen: () => Boolean = () => false`). Tests: `StoreRepairerSuite`, `TKVLSuite`.

**Consumes:** Tasks 1 and 2. **Produces:**
- `final class StoreRepairState`: `claims: ObjectClaims`, `errorDeleter: EntryDeleter`, `unackedDeleter: EntryDeleter`.
- `trait RepairDeadlines`: `within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T]`, failing with `RepairTimedOut(what, limit)`. `RepairService` supplies one whose timers are cancelled on completion.
- `StoreRepairer` gains constructor parameters `permits: RepairPermits`, `deadlines: RepairDeadlines`, `maxEntriesPerScan: Int = 8`, all defaulted for tests. `scan` and `sweepBootstrapTrees` gain a last parameter `state: StoreRepairState = StoreRepairState()`.

Steps:
- [ ] Write failing tests, asserting:
  - 20 entries with reconciles held: exactly 8 are in flight, and each completion admits one more;
  - no UnackedCommits entry is touched until the last ErrorTree entry's delete has committed;
  - an ErrorTree entry whose object is claimed is skipped, counted deferred, and stays;
  - two UnackedCommits entries naming one object never reconcile it at once, and both complete;
  - a sweep's node that is claimed waits, then is swept;
  - a repair that never completes: after 60 s its permit and claim are free, the entry stays, and the scan ends;
  - a malformed entry among 20: the other 19 are repaired and all permits are free at the end;
  - `foreachInRange` reads no further node once `stopWhen` holds.
- [ ] Run `sbt 'testOnly *StoreRepairerSuite *TKVLSuite'`; expect the new tests to fail.
- [ ] Implement. The walk's callback returns once one of the 8 slots is taken; the slot is held until the entry's delete settles. Order per object: claim, then permit, repair, release both, then delete. An UnackedCommits entry takes a claim and permit per object. `Counts.completedAt` is recorded only on a true delete.
- [ ] Run again, with the existing tests in both suites; expect PASS. Commit "Repair: a scan repairs up to 8 entries at once".

## Task 4: Laps, resuming and pacing

**Files:** create `server/repair/Lap.scala`; modify `StoreRepairState.scala`, `StoreRepairer.scala`, `DeferralState.scala`, `RepairService.scala`, `ScanState.scala`. Tests: create `LapSuite`; extend `StoreRepairerSuite`, `RepairServiceSuite`, `ScanStateSuite`.

**Produces:**
- `final class Lap(min: Key)`: `start(): Lap.Part`; `touch(keys: Iterable[Key]): Unit`; `finish(): Set[Key]` (the lap's touched keys; resets to `min`).
- `Lap.Part`: `from: Key`; `begin(key: Key): Unit`; `done(key: Key): Unit`. The next `start()` resumes at the lowest key begun but not done, else just after the last one done (`key ++ 0x00`). An older part finishing late never moves a newer one.
- `StoreRepairState` gains `errorLap` and `unackedLap`.
- `DeferralState.retain(entryKeys: Set[Key], tree: Byte)` prunes only keys with that prefix (0 ErrorTree, 1 UnackedCommits).
- `ScanState.advance` gains `cutOff: Boolean`: cut off after seeing entries means `nextDue = now`, interval at the floor.

Steps:
- [ ] Write failing tests, asserting:
  - keys 1 to 5 begun, 2 and 4 not done: the next part starts at 2; all done: just after 5; after `finish()`: at `min`;
  - a late `done` from an old part does not move the current one;
  - a scan cancelled mid-tree resumes there next time, and earlier deferred entries are not revisited until the next lap;
  - with the clock past 60 s and ErrorTree entries left, the UnackedCommits entries are repaired in that same scan;
  - with new ErrorTree entries added before every scan, UnackedCommits entries are still repaired;
  - deferral counts survive a cut-off part and are pruned only at that tree's lap end; the other tree's are untouched;
  - a failed walk keeps its position and backs off as today;
  - a store that leaves and returns starts at the beginning.
- [ ] Run `sbt 'testOnly *LapSuite *StoreRepairerSuite *RepairServiceSuite *ScanStateSuite'`; expect failures.
- [ ] Implement. `StoreRepairer` gains `clock: () => Long` for `ErrorTreeShare`. `RepairService` keeps one `StoreRepairState` per store beside `deferrals`, dropped in `selectDue` with them, and calls `permits.limitChanged()` after `refreshLimits`.
- [ ] Run again; expect PASS. Commit "Repair: scans resume where they stopped, and each tree gets a share".

## Task 5: Suspects in the repair service

**Files:** create `server/repair/SuspectSet.scala`, `server/repair/SuspectRepairs.scala`; modify `RepairService.scala`, `StoreRepairer.scala`. Tests: create `SuspectSetSuite`, `SuspectRepairsSuite`.

**Consumes:** `StoreRepairState`, `RepairPermits`, `RepairDeadlines`. **Produces:**
- `final class SuspectSet(clock: () => Long, max: Int = 1024, cooldown: FiniteDuration = 10.seconds)`: `report(id: ObjectId): Boolean` (true if added); `next(): Option[ObjectId]`; `finished(id: ObjectId): Unit`; `size: Int`.
- `StoreRepairer.lookupEntry(storeId: StoreId, id: ObjectId): Future[Option[(Key, ValueState)]]`.
- `StoreRepairer.repairSuspect(storeId, key, value, policy, deferral, state): Future[Boolean]` (true if its entry was deleted).
- `RepairService.suspect(storeId: StoreId, objectId: ObjectId): Unit`, callable from any thread.

Steps:
- [ ] Write failing tests, asserting:
  - 1,000 reports of one object from several threads: one is added and one lookup runs; none more until 10 s after it ends;
  - 2,000 distinct objects: `size` never exceeds 1,024, and expired cooldowns make room;
  - 100 objects on one store: never 2 lookups at once; 20 stores: never more than 16;
  - no entry found: no snapshot, reconcile or permit;
  - an entry found is repaired and deleted with no `sweep()` having run, and while all 4 scan slots are held;
  - 8 slow suspect repairs do not stop further lookups;
  - a lookup that never answers ends after 15 s, and the store's next one runs;
  - a claimed object goes to its cooldown without a repair;
  - the first pass has `awaitSettle` set, and an object that settles meanwhile completes in that pass;
  - an entry the store may still join is reconciled now and kept;
  - an object deleted elsewhere: `repairDelete` is called and the entry removed;
  - a store that is not repairable: ignored; one that leaves: its set is dropped.
- [ ] Run `sbt 'testOnly *SuspectSetSuite *SuspectRepairsSuite'`; expect compile failure.
- [ ] Implement `SuspectSet` without locks: a `ConcurrentHashMap` of states, an `AtomicInteger` count, and one `ConcurrentLinkedQueue` each for waiting and cooling objects. `report` removes at most 2 expired cooldowns, so it stays constant-time.
- [ ] Implement `SuspectRepairs`: one drain loop per store, started on the service's `ec` by a `compareAndSet`; lookups go through a second `RepairPermits(() => 16)`. Split `repairErrorEntry` so scan and suspect share its body; `repairUpdate` gains `settleFirst: Boolean`. Touch the entry's key in `errorLap`. Log each entry found at info, with its result.
- [ ] Run again, plus `*StoreRepairerSuite`; expect PASS. Commit "Repair: look up and repair suspect objects out of order".

## Task 6: Abort votes report suspects

**Files:** modify `server/transaction/Tx.scala` (`decideDisposition`), `common/transaction/RequirementError.scala`, `server/store/Frontend.scala`, `server/store/Store.scala`, `server/host/StoreLoader.scala`, `server/host/DeviceControl.scala`, `server/Host.scala`, and `TestNetwork.scala` (tests). Tests: extend `server/store/FrontendSuite.scala`; create `server/repair/SuspectIntegrationSuite.scala`.

**Consumes:** `RepairService.suspect`. **Produces:**
- `RequirementError.mayBeBehind(e: RequirementError): Boolean`: `stale(e)` or `MissingObject`.
- `Frontend` and `Store` gain `onSuspect: ObjectId => Unit = _ => ()`.
- `DeviceControl` gains `@volatile var onSuspect: (StoreId, ObjectId) => Unit = (_, _) => ()`, which `Host` sets once `repairService` exists.
- A host seam `suspectRepairs: Boolean = true`. `TestNetwork` passes false unless a test asks, so existing tests that expect entries to stay are unaffected.

Steps:
- [ ] Write failing `FrontendSuite` tests: `RevisionMismatch`, `RefcountMismatch`, `ContentMismatch`, `KeyExistenceError`, `WithinRangeError` and `MissingObject` each report their object once. `TransactionCollision`, `OutcomeKnown`, `NoClientPrepare`, `BackendCommitFailed`, `SliceSizeExceeded` and commit votes report nothing.
- [ ] Write a failing integration test: objects A and B, A stale on store 0 and B on store 1, 50 other entries ahead of both. A transaction over A and B aborts; after its suspects are handled, a retry commits. No `sweep()` ran.
- [ ] Run `sbt 'testOnly *FrontendSuite *SuspectIntegrationSuite'`; expect failures.
- [ ] Implement. Report from `decideDisposition` only when the outcome is unknown and the vote, not a proof of commit, is the abort.
- [ ] Run again; expect PASS. Run the full `sbt test` (100 s limit); expect PASS. Commit "Repair: abort votes report the objects they may be behind on".

## Task 7: Docs, applications and the real run

- [ ] Update `server/repair/CLAUDE.md`, `server/transaction/CLAUDE.md`, and `docs/safety/repair-process.md`: sections 4, 5, 7, 8.1 and 13 (remove the "drain is sequential" limitation, add the boundary empty node).
- [ ] Run `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoebadisk`; expect PASS.
- [ ] Run the full suite 8 times under load (30 busy loops, as Todo.txt describes); expect no new flake.
- [ ] Run the amoebas3 bulk-delete reproduction from the Todo item 3 times, keeping the logs. Expect no transaction failing for more than about 30 s, and a drain rate several times 500 to 1,200 entries a minute. Report the measured numbers, whatever they are.
- [ ] Only if that holds, remove the first item from `Todo.txt`. Commit "Docs: repairing blocking copies sooner".

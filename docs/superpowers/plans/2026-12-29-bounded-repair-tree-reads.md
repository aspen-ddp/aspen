# Bounded Repair Tree Reads: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** While a metadata pool cannot be read, every tree and metadata read repair starts ends within a fixed time, so abandoned reads no longer add up.

**Architecture:** A `ReadTimeout` fails a TKVL descent at once instead of sending it to the next candidate. A new `RepairReads` gives repair its own trees, read with a timed reader and cached apart from the pool's shared ones. `RepairService` paces a scan ended by a `ReadTimeout` as one cut off by its deadline.

**Tech stack:** Scala 3, ScalaTest, sbt.

**Spec:** `docs/superpowers/specs/2026-12-29-bounded-repair-tree-reads-design.md` (5f1dea2d). Read it with this plan.

## Global constraints

- Commit on `main`. The working tree held uncommitted work of the user's when this was written (Todo.txt, repair-process.md, Frontend and Tx among others). If it is still uncommitted, commit only this plan's own hunks.
- Read timeout: `StoreRepairer.ObjectReadTimeout`, 15 s a read. No existing deadline changes.
- `StoragePool.allocationTree`, `errorTree` and `unackedCommitsTree` keep untimed reads. `Host.unackedLookup`, the finalization actions and `StoreRepairer.inheritedGrowthScan` are not touched.
- Entry deletes read with the client, untimed.
- Trees with different readers never share a `TierCache`.
- Tests use timeouts of about 200 ms, and no real 15 s wait. A full test run gets 100 s.
- Scala 3 quiet syntax, indented if/then/else.
- `MAIN` is `src/main/scala/io/github/aspen_ddp/aspen`, `TEST` is `src/test/scala/io/github/aspen_ddp/aspen`.

## Review focus

Each line has a test in the task named.
- The outage ends: the same repairer's next lookup and scan succeed, with no failure remembered (Task 3).
- `allocationTree.get` times out: the entry is deferred and kept, its claim and permit are free, and a later scan repairs it (Task 3).
- One node is unreadable, the rest are fine: lookups of keys in other nodes still answer (Task 1).
- Someone else's untimed read of the same tree is under way when repair's times out: it is not failed, and completes after the outage (Task 3).
- The policy read times out: the last good policy stays in force (Task 4).

---

### Task 1: A `ReadTimeout` fails a descent at once

**Files:** modify `MAIN/client/tkvl/TierEngine.scala` (`fetchNode`, and `rtry` in `descend`), `MAIN/client/tkvl/CLAUDE.md`; test `TEST/client/tkvl/TierCacheTreeSuite.scala`.

**Produces:** any read of a tree whose reader is timed fails with the `ReadTimeout` itself. Signatures are unchanged.

- [ ] **Step 1: Write the failing tests**, for each `kind`, using the suite's three-tier `fixture`. The timed tree is `open(kind, rm)` with

```scala
val rm = new KVObjectRootManager(client, f.otherRm.treeKey, f.otherRm.pointer, TierCache.default(),
  readWith = Some(client.withReadTimeout(200.millis)))
```

Silence nodes with `net.withObjectReadsSilenced(ids)`, and count reads with `net.countReads` inside it.

`s"$kind: a lookup whose tier-0 read times out fails at once and leaves the cache alone"`: warm `rm` with a lookup of `initial.last`, silence every tier-0 node, look it up again. `parent` is the last tier-1 node, `leaf` the tier-0 node holding the key.

```scala
err shouldBe a [ReadTimeout]
reads.keySet shouldBe Set(leaf.pointer.id)
rm.cache.root.isDefined shouldBe true
rm.cache.node(1, parent.pointer.id).isDefined shouldBe true
```

`s"$kind: a lookup whose tier-1 read times out tries no other tier-1 node"`: `rm` is cold and every tier-1 node is silenced.

```scala
err shouldBe a [ReadTimeout]
reads.keySet.intersect(tier1Ids) shouldBe Set(parent.pointer.id)
```

`s"$kind: one unreadable node leaves lookups of keys in other nodes working"`: silence only `leaf`; look up `initial.head`.

```scala
found shouldBe bytesOf(initial.head)
```

- [ ] **Step 2: Run them:** `sbt 'testOnly *TierCacheTreeSuite'`. Expected: the first two fail (other nodes are read, and the error is `BrokenTree` or the test times out). The third passes already.
- [ ] **Step 3: Implement.** In `fetchNode`, a read failing with `ReadTimeout` fails the returned future; every other failure still gives `Left(blacklist + pointer.id)`. `rtry` consumes `fetchNode` with `foreach`, which would drop that failure and leave `p` incomplete for good: use `onComplete` and fail `p`. A timeout must not reach `cache.stale`. `navigate` needs no change, as it recovers only `BrokenTree` and `InvalidObject`. Update both scaladocs, and state the rule in the tkvl guide beside the `Readers` item.
- [ ] **Step 4: Run** `sbt 'testOnly *client.tkvl.* *eventlog.*'`. Expected: all pass. The event log reads trees under a deadline, so its timeouts take this path too.
- [ ] **Step 5: Commit:** `TKVL: a read that times out fails its descent at once`

### Task 2: `foreachNode` reads with the tree's reader

**Files:** modify `MAIN/client/tkvl/RootManager.scala`, `KVObjectRootManager.scala`, `TierEngine.scala`, `CLAUDE.md`; test `TEST/client/tkvl/KVObjectRootManagerSuite.scala`.

**Produces:** on `RootManager`, `def nodeReader: Option[ObjectReader] = None`: the reader the tree's read walks use, the client when None. `KVObjectRootManager` returns its `readWith`. The default keeps AmoebaFS's root managers compiling.

- [ ] **Step 1: Write the failing test** `"foreachNode reads with the tree's reader"`: a `CountingReader` tree over `multiTierTree()`. `visited` is the `NodeWalk` count.

```scala
walk.complete shouldBe true
counting.reads.get should be >= walk.visited
```

In `"a tree reading with a settled reader writes with the client"`, remove the `foreachNode` line: it is a read walk now, no longer one of the write paths that test covers.
- [ ] **Step 2: Run** `sbt 'testOnly *KVObjectRootManagerSuite'`. Expected: the new test fails with 0 reads.
- [ ] **Step 3: Implement.** `foreachNode` starts from `rootManager.readStoredRoot()`, not `writeRoot`, and its node reads use `rootManager.nodeReader.getOrElse(client)`. It still uses no cache. Take `foreachNode` out of the lists of write paths in `TierEngine`'s `writeRoot` scaladoc and in the guide.
- [ ] **Step 4: Run** `sbt 'testOnly *client.tkvl.* *StoreRepairerSuite'`. Expected: all pass.
- [ ] **Step 5: Commit:** `TKVL: foreachNode reads with its tree's reader`

### Task 3: Repair reads through timed trees of its own

**Files:** create `MAIN/server/repair/RepairReads.scala`; modify `MAIN/server/repair/StoreRepairer.scala`; test `TEST/server/repair/StoreRepairerSuite.scala`, `SuspectRepairsSuite.scala`.

**Consumes:** Tasks 1 and 2.

**Produces:**

```scala
/** The metadata trees of one pool, for repair: reads are timed, writes read with the client */
final case class RepairTrees(allocationTree: TieredKeyValueList, errorTree: TieredKeyValueList,
                             unackedCommitsTree: TieredKeyValueList)

/** Repair's reads, each of which ends within `timeout` */
final class RepairReads(client: AspenClient, timeout: FiniteDuration)(using ExecutionContext):
  val reader: ObjectReader                                       // client.withReadTimeout(timeout)
  def trees(poolId: PoolId): Future[RepairTrees]
  def poolObject(poolId: PoolId): Future[KeyValueObjectState]     // read fresh
  def hostObject(hostId: HostId): Future[KeyValueObjectState]     // read fresh
```

and on `StoreRepairer`, `private[repair] val reads: RepairReads`, made from `objectReadTimeout`.

- [ ] **Step 1: Write the failing tests** with `StoreRepairer(client, target, objectReadTimeout = 200.millis)`. Settle first, so that `client.testingOnlyOutstandingReads` is 0. Make an outage with `net.withReadSilenced` over all stores. Wrap each call in the suite's `within(10.seconds, ...)`.

In `StoreRepairerSuite`:
  - `"a suspect's lookup during an outage ends by itself, and the next one after it succeeds"`
  - `"a scan during an outage fails with ReadTimeout and leaves no read running"`
  - `"the ownership check during an outage leaves no read running"`: `Some(HostId.BootstrapHostId)` as the host, so the scan fails in the check
  - `"a bootstrap sweep during an outage leaves no read running"`

  Each one asserts, for its call:

```scala
err shouldBe a [ReadTimeout]
client.testingOnlyOutstandingReads shouldBe 0
```

  The lookup and scan tests then repeat the call on the same repairer after the outage: the lookup finds the seeded entry, and the scan gives `repaired shouldBe 1`.

  - `"an entry whose allocation tree read times out is deferred, and a later scan repairs it"`: silence only the allocation tree's nodes (`treeNodes(pool.allocationTree)`), scan, then scan again on the same repairer and `StoreRepairState` after it.

```scala
first.repaired shouldBe 0
first.deferred shouldBe 1
keptAfterFirst shouldBe true
second.repaired shouldBe 1
```

  - `"a timed-out repair read does not fail an untimed read of the same tree"`: set `net.readSilencedStores`, start `pool.errorTree.get(key)`, let a `lookupEntry` time out, then clear the set.

```scala
untimed.isCompleted shouldBe false   // before the set is cleared
found.isDefined shouldBe true        // within 10 s of it
```

- [ ] **Step 2: Run** `sbt 'testOnly *StoreRepairerSuite'`. Expected: the outage tests fail in `within`; the last one passes already.
- [ ] **Step 3: Implement `RepairReads`.**
  - Pool and host pointers come from trees of `Radicle.pointer` at `Radicle.StoragePoolsTreeKey` and `Radicle.HostsTreeKey`, keyed `Key(uuid)`, not from `client.getStoragePoolPointer`, which is untimed. A missing entry fails with `NoSuchElementException`, as there.
  - Every tree is `TieredKeyValueList(client, KVObjectRootManager(client, treeKey, pointer, readWith = Some(reader)))`, each with its own default cache.
  - A pool's `RepairTrees` are kept in a `TrieMap` once its pointer has been read. A failed lookup is not kept, and concurrent misses may each read.
- [ ] **Step 4: Move `StoreRepairer` onto it.**
  - Replace its `reader` with `reads.reader`, and every `client.getStoragePool` outside `inheritedGrowthScan` with `reads.trees`. The `pool: StoragePool` parameters become `trees: RepairTrees`.
  - `ownedHere` uses `StoragePoolState(kvos)` of `reads.poolObject`.
  - Entry deletes go through the same trees: their writes read with the client (`RootManager.forWrites`), and `entryRevisions` becomes timed.
  - In both `repairObject`s, a `ReadTimeout` of `allocationTree.get` is logged at info and gives `false`, as `repairListed` does for the object's own read.
- [ ] **Step 5: Run** `sbt 'testOnly *server.repair.*'`. Expected: all pass. `SuspectRepairsSuite` should need no change beyond comments that call tree reads untimed.
- [ ] **Step 6: Commit:** `Repair: tree and ownership reads time out`

### Task 4: Policy and limits reads, and the pacing of a timed-out scan

**Files:** modify `MAIN/server/repair/RepairPolicy.scala`, `HostRepairLimits.scala`, `RepairService.scala`; test `TEST/server/repair/RepairServiceSuite.scala`, `RepairPolicySuite.scala`.

**Consumes:** `RepairReads.poolObject` and `hostObject`, and `StoreRepairer.reads`.

**Produces:** `RepairPolicy.read(reads: RepairReads, poolId: PoolId)` and `HostRepairLimits.read(reads: RepairReads, hostId: HostId)`, in place of the `client` parameter.

- [ ] **Step 1: Write the failing tests.** In `RepairServiceSuite`, a service whose `scanStore` calls `control.sawEntry()` when asked to and then fails with `new ReadTimeout(pointer)`, run as `timeOutTwice` runs its own:
  - `"a scan ended by a read timeout after seeing entries is due at the next tick"`

```scala
state.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
state.nextDue shouldBe 10 * 60_000L
```

  - `"a scan ended by a read timeout before seeing any entry backs off"`

```scala
state.currentInterval shouldBe Duration(120, SECONDS)
```

  - `"a policy read that times out keeps the last good policy"`: `readPolicy` gives a policy with a 45 s floor on the first tick, then fails with `ReadTimeout`. The store's later scan is paced by the 45 s floor.

  In `RepairPolicySuite`, `"policy and limits reads during an outage leave no read running"`, with `RepairReads(client, 200.millis)`: both fail with `ReadTimeout`, and `client.testingOnlyOutstandingReads shouldBe 0`. Move the suite's two existing reads to the new signatures.
- [ ] **Step 2: Run** `sbt 'testOnly *RepairServiceSuite *RepairPolicySuite'`. Expected: `RepairPolicySuite` does not compile until the signatures change; after that, the first pacing test fails with a 120 s interval.
- [ ] **Step 3: Implement.** `readPolicy` and `readLimits` pass `repairer.reads`. In `scanEntries`, a `ReadTimeout` gives `(scanControl.sawEntries, true)` and the same warning as today, without cancelling: the scan has already settled. Update `ScanState.advance`'s scaladoc.
- [ ] **Step 4: Run** `sbt 'testOnly *server.repair.*'`. Expected: all pass.
- [ ] **Step 5: Commit:** `Repair: policy and limits reads time out, and a timed-out scan goes on at the next tick`

### Task 5: Documentation and full verification

**Files:** modify `docs/safety/repair-process.md`, `MAIN/server/repair/CLAUDE.md`, `Todo.txt`, and the scaladocs of `SuspectRepairs.SuspectLookupTimeout`, `RepairService.withDeadline` and `StoreRepairer.repairSuspect`.

- [ ] **Step 1: Update `repair-process.md`.**
  - 12.7: a walk, lookup or `allocationTree.get` that cannot be read fails after 15 s a read; a scan it ends is paced as a cut-off one and frees its slot then. The other deadlines remain as bounds on whole steps.
  - 12.8: drop "Tree reads are not timed".
  - 13: remove "Tree reads of timed-out lookups keep running", and correct "A hung ErrorTree read uses up its scan": the read ends the scan after 15 s, and the UnackedCommits part still does not start. Add that a delete's own reads stay untimed: a node only a delete reads, such as the right neighbor of one it empties, leaves one read running for each try while it is unreadable.
- [ ] **Step 2: Update the repair guide:** name `RepairReads.scala` in its file list, rewrite the "Timed object reads" item to cover the trees, and say why the pool's shared trees are not used.
- [ ] **Step 3: Remove the Todo item** "Bound the tree reads of repair ...".
- [ ] **Step 4: Check for leftovers:** `grep -rniE "tree reads? .*(untimed|not timed|no (time )?limit|no timeout)" src/main docs/safety`. Expected: nothing that describes repair.
- [ ] **Step 5: Run the full suite:** `timeout 100 sbt test`. Expected: all pass.
- [ ] **Step 6: Check the applications,** as the project's rules ask after a change to `client`: `sbt publishLocal`, then `sbt test` in `/home/rakis/devel/amoebafs` and `/home/rakis/devel/amoebadisk`. Expected: all pass.
- [ ] **Step 7: Commit:** `Docs: repair's tree reads are bounded`

# Split the FSIF Allocation Bitmap: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** An FSIF pool's allocation bitmap is spread over up to N objects (default 25), so concurrent allocations and deletions seldom queue on one object.

**Architecture:** The index space is divided into contiguous ranges, each with its own KeyValue object in today's format. A transaction allocates from one randomly chosen bitmap until it is full. A deletion updates every bitmap it touches in its own transaction; a deferred release frees one bitmap per task step.

**Tech stack:** Scala 3, ScalaTest, sbt.

**Spec:** `docs/superpowers/specs/2026-12-28-fsif-split-bitmap-design.md` (f74658a6). Read it with this plan.

## Global constraints

- Commit on `main`. First copy this plan to `docs/superpowers/plans/2026-12-28-fsif-split-bitmap.md` and commit it.
- Default 25 bitmaps, allowed 1 to 256; the actual number is `min(requested, segmentCount)`.
- The number of bitmaps is stored only as the length of the pointer list. `FsifConfig` and `codec.proto` do not change.
- One update per bitmap per transaction, guarded by the `KeyRevision` of every key it touches.
- Pools made before this change are not supported.
- No test may depend on a random pick. A full test run gets 100 s.
- Scala 3 quiet syntax, indented if/then/else.
- `ALLOC` below is `client/internal/allocation` under `src/main/scala/io/github/aspen_ddp/aspen/`; tests mirror it under `src/test/scala/...`.

## Review focus

Each line has a test in the task named.
- Nearly full pool: only one bitmap has a free index, and allocation finds it whatever the random order (Task 2).
- Fewer indices than requested bitmaps: one bitmap per index, no empty bitmap (Tasks 1 and 4).
- A transaction that touches two bitmaps aborts: neither changes (Task 2).
- A release task restarted between steps: finished bitmaps are not freed again, the rest are (Task 3).
- Bitmap count out of range, or given for a RocksDB pool: refused before anything is created (Task 4).

---

### Task 1: The partition of the index space

**Files:** create `ALLOC/FsifIndexPartition.scala`, test `ALLOC/FsifIndexPartitionSuite.scala`.

**Produces:**
- `final case class FsifIndexPartition(indexCount: Int, bitmapCount: Int)`, requiring `1 <= bitmapCount <= indexCount`
- `def start(bitmap: Int): Int`, `def size(bitmap: Int): Int`, `def bitmapOf(index: Int): Int`
- `object FsifIndexPartition`: `DefaultBitmaps = 25`, `MaxBitmaps = 256`, `def forRequested(indexCount: Int, requested: Int): FsifIndexPartition`, which throws `IllegalArgumentException` unless `requested` is in `[1, MaxBitmaps]` and applies the minimum

- [ ] Write the failing tests. For `(indexCount, requested)` in (1,25), (24,25), (25,25), (26,25), (3000,25), (1025,2), (7,1):
  - every index `i` satisfies `start(b) <= i < start(b) + size(b)` for `b = bitmapOf(i)`
  - the sizes sum to `indexCount`, differ by at most 1, and none is 0
  - `forRequested(1, 25).bitmapCount shouldBe 1`; requests of 0 and 257 throw
  - `FsifLayout.MaxSegmentCount` with 256 bitmaps: the last index maps to bitmap 255 (no `Int` overflow)
- [ ] Run `sbt 'testOnly *FsifIndexPartitionSuite'`; expect a compile failure.
- [ ] Implement with `Long` arithmetic: `start(b) = b * indexCount / bitmapCount` and `bitmapOf(i) = ((i + 1) * bitmapCount - 1) / indexCount`.
- [ ] Run it again; expect a pass. Commit.

### Task 2: The strategy uses several bitmaps

**Files:** modify `ALLOC/FsifIndexAllocationStrategy.scala`, the `prepareBitmap` call in `client/internal/BaseAspenClient.scala:646`, and `ALLOC/FsifIndexAllocationStrategySuite.scala` (including `FsifBitmapSizeLimitSuite`).

**Consumes:** Task 1.

**Produces:**
- `encodeConfig(indexCount: Int, bitmaps: List[KeyValueObjectPointer]): Array[Byte]`, as `[indexCount:4][count:4]` then `[length:4][pointer]` for each
- `decodeConfig(bytes: Array[Byte]): (Int, List[KeyValueObjectPointer])`
- `prepareBitmaps(indexCount: Int, requested: Int, allocator: ObjectAllocator)(using Transaction): Future[Map[Key, Value]]`, replacing `prepareBitmap`
- `Strategy(client, indexCount: Int, bitmaps: Vector[KeyValueObjectPointer])` with `val partition: FsifIndexPartition`
- `private[allocation] def bitmapsRead(poolId: PoolId)(using Transaction): Set[Int]`, the bitmaps this transaction has read, for tests
- `prepareRelease(poolId, indices)`: unchanged signature, indices may span bitmaps

- [ ] Adapt the suite's helpers. `install(indexCount)` keeps its signature and makes one bitmap, so the existing tests keep their meaning. Add `installSplit(indexCount, bitmaps)`, returning all pointers, and `setBitsOf(partition, pointers)`, returning pool-wide indices.
- [ ] Write the failing tests:
  - "allocations in one transaction stay in one bitmap until it is full": `installSplit(50, 5)`. Ten pointers made concurrently in one transaction are distinct, share one `bitmapOf`, and `bitmapsRead` has size 1. An eleventh makes it 2.
  - "a pool with one free index is still allocated from": `installSplit(6, 3)`. Six single allocations give indices 0 to 5. Delete one object; the next allocation gets its index.
  - "exhaustion is reported after every bitmap was read": `installSplit(3, 2)`, filled. The failure is `IndicesExhausted(poolId)` and `bitmapsRead` is `Set(0, 1)`.
  - "a deletion over two bitmaps is one transaction": `installSplit(2, 2)`, both allocated, both deleted in one transaction. No bits remain, and key 0 has the same revision in both bitmaps.
  - "an aborted transaction over two bitmaps changes neither": the same deletion with the suite's failing `DoesNotExist(Radicle.SystemIdKey)` requirement. Both bits stay set.
  - "transactions on different bitmaps both commit": `installSplit(2, 2)`, both allocated. Two transactions each delete one object; start both commits before awaiting either. Both succeed.
  - "config round-trips": pointers with empty and 4-byte store pointers.
- [ ] Run `sbt 'testOnly *FsifIndexAllocationStrategySuite *FsifBitmapSizeLimitSuite'`; expect a compile failure.
- [ ] Implement `TxState`: a shuffled order of all bitmaps, a position in it, the current key within that bitmap, one read promise per bitmap, the pool-wide reserved indices, and the existing updated-once flag.
- [ ] Implement `reserve` as a loop. Read the bitmap at the current position outside the monitor. Then, under the monitor: if the position has moved, start again; if there is a free index, reserve it; otherwise advance the position, reset the key and start again. Past the last bitmap, fail with `IndicesExhausted`. This keeps concurrent allocations of one transaction on the same bitmap.
- [ ] Implement `updateBits`: group the indices by bitmap, reuse or start each one's read, wait for all, then add one guarded update per bitmap. Within a bitmap, call the `FsifIndexBitmap` helpers with the index relative to `start(b)` and with `size(b)` as the index count. Keep the existing already-set failure and already-clear warning, reporting pool-wide indices.
- [ ] `BaseAspenClient` passes `FsifIndexPartition.DefaultBitmaps` for now. Update "a new FSIF pool records the strategy" to expect 25 zeroed bitmaps, all in pools of the metadata group, whose sizes sum to 3000.
- [ ] Update the class comment. Run the two suites plus `*AllocationTreeCoverageSuite *FsifIntegrationSuite`; expect a pass. Commit.

### Task 3: The release task frees one bitmap per step

**Files:** modify `compute/SteppedDurableTask.scala`, `ALLOC/FsifReleaseIndicesTask.scala`, `enrollRelease` in `ALLOC/FsifIndexAllocationStrategy.scala`; test `compute/SteppedDurableTaskSuite.scala` and `ALLOC/FsifIndexAllocationStrategySuite.scala`.

**Consumes:** `Strategy.partition` and `prepareRelease` from Task 2.

**Produces:**
- `SteppedDurableTask.Step`, a type alias for the existing step function type
- `protected def stepsFor(state: Map[String, Array[Byte]]): Array[Step] = steps`, which `runStep` calls once, with the state it just decoded, and uses for both of its length checks
- `FsifReleaseIndicesTask.prepare(client, release: Map[(PoolId, Int), Seq[Int]])(using Transaction): Future[Unit]`, with one state entry `pool:<uuid>:<bitmap>` each, holding pool-wide indices

- [ ] Write the failing tests:
  - `SteppedDurableTaskSuite`, "the number of steps can follow from the task's state": a test task whose state holds n entries and whose steps each record their entry. It runs exactly 3 steps for 3 entries.
  - "a deferred release over two bitmaps frees each in its own transaction": `installSplit(2, 2)`, both deleted with deferral. One task is enrolled; after it runs, no bits remain, and key 0's revision differs between the bitmaps.
  - "a release task resumes at its recorded step": the same setup, but before running, rewrite the task's `StepStateKey` with `Codec.encodeSteppedDurableTaskState(1, state)`. After it runs, only the bit of the second entry, in key order, is clear.
- [ ] Run both suites; expect failures.
- [ ] Implement. In `FsifReleaseIndicesTask`, `stepsFor` gives one step per entry in sorted key order. Each step returns the state unchanged, so the order holds across restarts. `steps` is empty there, with a comment saying why.
- [ ] Keep the per-pool `covered` check in `prepareCommit` as it is. Existing deferral tests must pass unchanged, two pools in one task included.
- [ ] Run both suites; expect a pass. Commit.

### Task 4: Configuration and documents

**Files:** modify `client/AspenClient.scala`, `client/internal/BaseAspenClient.scala`, `cmdline/AspenArgs.scala`, `cmdline/Main.scala`, `docs/Operation.md`, `ALLOC/CLAUDE.md`, `Todo.txt`; test `cmdline/MainSuite.scala` and `ALLOC/FsifIndexAllocationStrategySuite.scala`.

**Produces:**
- `createNewStoragePool(..., metadataGroup: Option[AllocationGroupId] = None, allocationBitmaps: Option[Int] = None)`, passed on through `createNewPool` and `createStoragePool`
- CLI option `--allocation-bitmaps <n>` and `Args.allocationBitmaps: Option[Int]`

- [ ] Write the failing tests:
  - `createNewStoragePool` with `Some(4)` and 3000 indices makes 4 bitmaps; with `None` and 3 indices it makes 3.
  - `Some(0)`, `Some(257)`, and `Some(4)` with `RocksDBConfig` each return a Future failed with `IllegalArgumentException`, and the pool name stays free: creating it properly afterwards succeeds.
  - `MainSuite`, beside the existing `--backend fsif` cases: `--allocation-bitmaps 10` parses to `Some(10)` with `fsif`; 0, 257, use without `fsif`, and use with `create-metadata-pool` are rejected.
- [ ] Run `sbt 'testOnly *MainSuite *FsifIndexAllocationStrategySuite'`; expect failures.
- [ ] Implement. Validate in `createNewStoragePool` before any read. Option text: "Objects the allocation bitmap of an fsif pool is split over, 1 to 256 (default 25). More let more allocations and deletions run side by side".
- [ ] Update `ALLOC/CLAUDE.md` (partition, one bitmap per transaction, per-bitmap release steps) and Operation.md's FSIF Pools section (the option, and that it is fixed at creation). Remove the first item from `Todo.txt`.
- [ ] Run the two suites, then the full `sbt test`; expect a pass within 100 s. If `FsifIntegrationSuite` became noticeably slower, have it pass `allocationBitmaps = Some(2)`. Commit.

### Task 5: Applications and measurement

**Files:** the spec gains a Results section. Nothing is committed in other repositories.

- [ ] Run `sbt publishLocal` here, then `sbt test` in `../amoebafs` and `../amoebadisk`; expect a pass.
- [ ] Measure before and after on the same quiet machine, three repeats each. For "before", publish from a worktree of f74658a6 and remove the worktree by force afterwards. For "after", publish `main` again, so that `main` is what stays published.
  - Overwrites: amoebas3 `scripts/bench.sh queue --concurrency 16`
  - Large PUTs: `scripts/bench.sh large-puts --concurrency 16`
  - Drain of 64 KiB objects: the temporary bench pattern described in the Results of amoebas3's several-cleanup-queues design, rebuilt in a scratch copy
- [ ] Record the numbers, the machine's state and any invalid run in the spec, whatever they show. Set its status to implemented. Commit.

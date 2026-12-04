# Bigger vdisk Transactions Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Random writes to a vdisk commit in about one transaction per block per second, and no read or commit makes a
pass over a block's pieces per request or per write.

**Architecture:** The piece lookups are fixed first (Tasks 1-3), since bigger transactions make them slower. Then
`VirtualDisk` gets a running total of the dirty bytes waiting on timers, a 1 s window, and narrower rules for skipping
it (Tasks 4-5). The transactions themselves do not change.

**Tech Stack:** Scala 3, ScalaTest, sbt.

**Spec:** `docs/superpowers/specs/2026-12-03-vdisk-bigger-transactions-design.md`

## Global Constraints

- Commit directly on `main`. End each commit message with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Scala 3 quiet syntax, indented if/then/else, lines of at most 120 characters.
- `coalesceWindow` defaults to `1.second`. `dirtySoftLimit` stays 64 MiB and `dirtyHardLimit` 256 MiB.
- FLUSH, FUA and UNMAP semantics, and the retry and resolution of transactions, do not change.
- All disk state is read and changed under the `VirtualDisk` monitor; no Aspen call is made while holding it.
- Read `src/main/scala/org/aspen_ddp/aspen/vdisk/CLAUDE.md` and section 5 of `DESIGN.md` there first.
- Tests must not be flaky, and may not wait out a real coalescing window except the one in Task 4 that says so.

Paths below are relative to `src/main/scala/org/aspen_ddp/aspen/` (main) and `src/test/scala/org/aspen_ddp/aspen/`
(test). "Pieces" are `(offset, bytes)` pairs, sorted by offset and not overlapping.

## Review Focus

- A block written without pause: its window runs from the first write, so it still commits (Task 4).
- Many blocks with equally little dirty data above the soft limit: enough of them commit (Task 5).
- A write to a full block whose commit is in flight: it is kept and waits for its own window (Task 4).
- A short last block written entirely: it waits out its window, and FLUSH commits it (Task 4).
- A sequential read whose readahead runs over dirty data: later reads return the dirty bytes (Task 1).

---

### Task 1: Reads snapshot only the dirty pieces in range

**Files:**
- Modify: `vdisk/SegmentMap.scala`, `vdisk/VirtualDisk.scala` (`readSegment`)
- Test: `vdisk/SegmentMapSuite.scala`, `vdisk/VirtualDiskSuite.scala`

**Interfaces:**
- Produces: `SegmentMap.slice(from: Int, to: Int): SegmentSnapshot`, the whole pieces (not trimmed) that overlap
  `[from, to)`, with `maxSeq` taken over those pieces.

- [ ] **Step 1: Write the failing tests** in `SegmentMapSuite`

```scala
test("slice holds the pieces overlapping the range, whole"):
  val m = SegmentMap()
  m.put(0, arr(10, 1), 1)
  m.put(10, arr(10, 2), 2)
  m.put(30, arr(10, 3), 3)
  m.slice(10, 30).pieces.map(_._1) should be (Vector(10))
  m.slice(9, 31).pieces.map(_._1) should be (Vector(0, 10, 30))
  m.slice(15, 16).pieces.map(_._1) should be (Vector(10))
  m.slice(20, 30).pieces should be (Vector.empty)
  m.slice(15, 15).pieces should be (Vector.empty)
  m.slice(9, 12).maxSeq should be (2L)
```

  Also extend "randomized against a per-byte model": after each operation pick a random `from < to` within `size` and
  assert `m.slice(from, to).pieces.map(_._1)` equals the offsets of `m.snapshot.pieces` filtered by
  `o < to && from < o + bytes.length`.

- [ ] **Step 2: Run** `sbt 'testOnly *SegmentMapSuite'`. Expected: does not compile, `slice` is not a member.

- [ ] **Step 3: Implement `slice`** with `floorEntry(from)` and `subMap`, as `put` finds its overlapped pieces. It must
  not iterate over pieces outside the range.

- [ ] **Step 4: Use it in `readSegment`:** `val overlay = st.dirty.slice(from, fetchEnd)`. It has to reach `fetchEnd`,
  not `to`: `fetchOnce` computes the gaps to fetch up to there. Update the comment on `readSegment` to say so.

- [ ] **Step 5: Add a regression test** to `VirtualDiskSuite`. It passes before this task too.

```scala
atest("readahead over dirty data leaves the dirty bytes on top"):
  val old = pattern(BlockSize, 70)
  val dirty = pattern(4096, 71)
  val model = old.clone()
  applyTo(model, 8192, dirty)
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.write(0, old, fua = false)
    _ <- d1.flush()
    d2 <- acquire(Held)
    _ <- d2.write(8192, dirty, fua = false)
    // The second read is sequential, so it reads ahead over the dirty piece
    r0 <- d2.read(0, 4096)
    r1 <- d2.read(4096, 4096)
    r2 <- d2.read(8192, 8192)
    _ <- d2.flush()
    after <- d2.read(0, BlockSize)
  yield
    (r0 ++ r1 ++ r2) should be (model)
    after should be (model)
```

- [ ] **Step 6: Run** `sbt 'testOnly *SegmentMapSuite *PieceGapsSuite *VirtualDiskSuite *VirtualDiskFailureSuite'`.
  Expected: all pass.

- [ ] **Step 7: Commit:** `vdisk: a read snapshots only the dirty pieces in its range`

---

### Task 2: `RangedWriteState.oldBytes` finds its pieces by binary search

**Files:**
- Modify: `client/RangedWrite.scala`
- Test: `client/internal/transaction/TransactionRangedWriteSuite.scala`

**Interfaces:**
- Produces: no signature that callers use changes. `fromRanges` still takes a `List[(Int, Array[Byte])]` in any order.

`fromRanges` can be given overlapping pieces: `RangedWriteFetch.combine` makes one per write, and a caller may read the
state for overlapping writes that it then commits separately. A binary search needs both offsets and ends to rise. So
`fromRanges` sorts by offset and drops every piece that ends no later than one kept before it, which loses no bytes.

- [ ] **Step 1: Write the tests** (`L` and `content` are the suite's own)

```scala
test("old bytes are found among overlapping, nested and unsorted pieces") {
  def piece(from: Int, to: Int) = (from, content.slice(from, to))
  val state = RangedWriteState.fromRanges(p1, rev1, L,
    List(piece(20, 25), piece(2, 12), piece(4, 6), piece(10, 15), piece(2, 5)))
  state.oldBytes(2, 13).toList should be (content.slice(2, 15).toList)
  state.oldBytes(7, 4).toList should be (content.slice(7, 11).toList)
  state.oldBytes(20, 5).toList should be (content.slice(20, 25).toList)
  intercept[IllegalArgumentException]:
    state.oldBytes(14, 7)
}
```

- [ ] **Step 2: Run** `sbt 'testOnly *TransactionRangedWriteSuite'`. Expected: PASS. This pins behavior the new lookup
  must keep.

- [ ] **Step 3: Implement.** The constructor's `pieces` becomes an `IndexedSeq`, documented as having rising offsets and
  ends. `oldBytes` binary searches once for the first piece ending after `offset` and walks forward from it. A piece
  starting after `pos` means the byte is missing: keep the existing exception and message.

- [ ] **Step 4: Run** `sbt 'testOnly *TransactionRangedWriteSuite *RangedWriteFetchSuite *RangedWriteIntegrationSuite *AppendIntegrationSuite'`.
  Expected: all pass.

- [ ] **Step 5: Commit:** `Ranged writes find their old bytes by binary search`

---

### Task 3: A commit passes over the clean pieces once

**Files:**
- Modify: `vdisk/CleanCache.scala`, `vdisk/BlockCommitter.scala` (`runDataTx`), `vdisk/VirtualDisk.scala`
  (`dataCommitted`, `fetchOnce`, companion object), `vdisk/CLAUDE.md`
- Test: `vdisk/CleanCacheSuite.scala`, `vdisk/PieceGapsSuite.scala`

**Interfaces:**
- Produces:
  - `CleanBlock.mergeAll(added: IndexedSeq[(Int, Array[Byte])]): CleanBlock`. `added` are pieces; it takes ownership of
    their arrays. `merge(offset, data)` stays and calls it.
  - `CleanCache.mergeAll(index: Long, added: IndexedSeq[(Int, Array[Byte])]): Unit`. Empty pieces and an empty `added`
    change nothing. `merge` stays and calls it.
  - `VirtualDisk.overlapping(pieces: IndexedSeq[(Int, Array[Byte])], writes: Seq[RangedWrite]): Vector[(Int, Array[Byte])]`
    (`private[vdisk]`): the pieces that overlap any of the sorted, non-overlapping `writes`, each once, in order.

- [ ] **Step 1: Write the failing tests**

  In `CleanCacheSuite`:

```scala
test("mergeAll equals merging the pieces one by one"):
  val rnd = scala.util.Random(99)
  /** Sorted, non-overlapping pieces within 64 bytes, some of them adjacent */
  def randomPieces(v: Int): Vector[(Int, Array[Byte])] =
    val cuts = Vector.fill(8)(rnd.nextInt(65)).distinct.sorted
    cuts.zip(cuts.drop(1)).filter(_ => rnd.nextBoolean()).map((a, e) => (a, arr(e - a, v)))
  for _ <- 0 until 2000 do
    val base = CleanBlock.empty.mergeAll(randomPieces(1)).mergeAll(randomPieces(2))
    val added = randomPieces(3)
    val expected = added.foldLeft(base)((b, p) => b.merge(p._1, p._2))
    val merged = base.mergeAll(added)
    shape(merged) should be (shape(expected))
    merged.bytes should be (expected.bytes)

test("mergeAll of nothing leaves the cache without an entry"):
  val c = CleanCache(1024)
  c.mergeAll(3, Vector.empty)
  c.mergeAll(3, Vector((0, Array.emptyByteArray)))
  c.get(3) should be (None)
```

  The existing merge tests pin `merge` against literal shapes. Because `merge` becomes a call to `mergeAll`, also assert
  in the randomized test that a 64-byte array painted from `base.pieces` and then `added` equals one painted from
  `merged.pieces`, so the two cannot be wrong together.

  In `PieceGapsSuite`:

```scala
test("overlapping finds each piece under any write once, in one pass"):
  val ps = pieces((0, 10), (10, 10), (30, 10), (50, 10))
  def writes(ranges: (Int, Int)*) = ranges.map((o, len) => RangedWrite(o, new Array[Byte](len)))
  VirtualDisk.overlapping(ps, writes((2, 2), (6, 2), (9, 2))).map(_._1) should be (Vector(0, 10))
  VirtualDisk.overlapping(ps, writes((20, 10), (40, 10))) should be (Vector.empty)
  VirtualDisk.overlapping(ps, writes((5, 50))).map(_._1) should be (Vector(0, 10, 30, 50))
  VirtualDisk.overlapping(ps, Nil) should be (Vector.empty)
  val n = 1280
  val many = Counting(pieces((0 until n).map(i => (i * 4096, 4096))*))
  VirtualDisk.overlapping(many, writes((0 until n by 2).map(i => (i * 4096, 4096))*)).size should be (n / 2)
  many.touched should be < 4 * n
```

- [ ] **Step 2: Run** `sbt 'testOnly *CleanCacheSuite *PieceGapsSuite'`. Expected: does not compile, `mergeAll` and
  `overlapping` are not members.

- [ ] **Step 3: Implement** the three functions as linear walks over two sorted sequences. `mergeAll` keeps the parts of
  an old piece on both sides of, and between, the added ones. Old pieces that nothing overlaps keep their arrays.

- [ ] **Step 4: Use them.**
  - `runDataTx`: `needed` is `overlapping(clean, writes)` filtered by `o + bytes.length <= len`.
  - `dataCommitted`: `cleanCache.mergeAll(b, input.snap.pieces)`.
  - `fetchOnce`: `cleanCache.mergeAll(b, fetched.toVector)`. The fetched ranges come from `gaps`, so they are sorted
    and do not overlap.

- [ ] **Step 5: Run** `sbt 'testOnly org.aspen_ddp.aspen.vdisk.*'`. Expected: all pass.

- [ ] **Step 6: Update `vdisk/CLAUDE.md`:** in the bullet on clean and dirty pieces, replace the "Known remaining full
  passes" sentence. Reads look only at the pieces in range (`SegmentMap.slice` for the dirty ones); a commit makes a
  fixed number of linear passes (`snapshot`, `overlapping`, `mergeAll`, `removeUpTo`), never one per write.

- [ ] **Step 7: Commit:** `vdisk: a commit passes over the clean pieces once, not once per write`

---

### Task 4: A 1 s window that only full blocks, FUA and a block's own FLUSH skip

**Files:**
- Modify: `vdisk/VDiskConfig.scala`, `vdisk/BlockState.scala`, `vdisk/VirtualDisk.scala`
- Test: `vdisk/VirtualDiskSuite.scala`

**Interfaces:**
- Produces:
  - `BlockState.waiting: Long` (`var`, initially 0): the part of the disk's waiting total that this block accounts for.
  - `VirtualDisk.waitingTotal` (`private var`, `Long`) and `private[vdisk] def waitingBytes: Long` for tests.
  - `VirtualDisk.countWaiting(st: BlockState): Unit` (`private`, under the monitor). It sets the block's share to
    `st.dirty.bytes` if `st.timer` is set, else 0, and adjusts the total by the difference. Calling it twice is harmless,
    so call it after anything that may have changed either.

- [ ] **Step 1: Write the failing tests** in `VirtualDiskSuite`, under a new `// ---- Writeback scheduling ----`. Reading
  the whole disk first makes every block looked up, so a write schedules its block before it returns. Asserting on
  `waitingBytes` straight after a write is then deterministic.

```scala
atest("a full block is written back without waiting, a partial one waits"):
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.read(0, DiskSize)
    _ <- d1.write(0, pattern(12288, 80), fua = false)
    partial = d1.waitingBytes
    _ <- d1.write(4096, pattern(4096, 81), fua = false)
    rewritten = d1.waitingBytes
    _ <- d1.write(12288, pattern(4096, 82), fua = false)
    full = d1.waitingBytes
    _ <- d1.flush()
  yield
    partial should be (12288L)
    rewritten should be (12288L)
    full should be (0L)
    d1.stats.mapTxCount should be (1L)

atest("a pending flush does not write back blocks written after it"):
  val gate = Promise[Unit]()
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.read(0, DiskSize)
    _ = d1.commitGate = () => gate.future
    _ <- d1.write(0, pattern(4096, 83), fua = false)
    flushed = d1.flush()
    _ <- d1.write(BlockSize, pattern(4096, 84), fua = false)
    waiting = d1.waitingBytes
    pending = flushed.isCompleted
    _ = gate.success(())
    _ <- flushed
  yield
    waiting should be (4096L)
    pending should be (false)
    d1.dirtyBytes should be (4096L)
    d1.waitingBytes should be (4096L)

atest("a flush covers a write made during its block's commit"):
  val gate = Promise[Unit]()
  val model = pattern(8192, 85)
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.read(0, DiskSize)
    _ = d1.commitGate = () => gate.future
    _ <- d1.write(0, model.take(4096), fua = false)
    first = d1.flush()
    _ <- d1.write(4096, model.drop(4096), fua = false)
    second = d1.flush()
    _ = gate.success(())
    _ <- first
    _ <- second
    dirty = d1.dirtyBytes
    d2 <- acquire()
    r <- d2.read(0, 8192)
  yield
    dirty should be (0L)
    r should be (model)

atest("a write during a full block's commit waits for its own window"):
  val started = Promise[Unit]()
  val gate = Promise[Unit]()
  val whole = pattern(BlockSize, 86)
  val newer = pattern(4096, 87)
  val model = whole.clone()
  applyTo(model, 4096, newer)
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.write(0, pattern(4096, 88), fua = true)
    _ = d1.commitGate = () =>
      started.trySuccess(())
      gate.future
    _ <- d1.write(0, whole, fua = false)
    flushed = d1.flush()
    // The commit has taken its snapshot once it reaches the gate
    _ <- started.future
    _ <- d1.write(4096, newer, fua = false)
    _ = gate.success(())
    _ <- flushed
    waiting = d1.waitingBytes
    own <- d1.read(0, BlockSize)
    _ <- d1.flush()
    d2 <- acquire()
    r <- d2.read(0, BlockSize)
  yield
    own should be (model)
    r should be (model)
    waiting should be (4096L)

atest("a short last block waits out its window and flush commits it"):
  val data = pattern(4096, 89)
  for
    _ <- createDisk(size = DiskSize + 4096)
    d1 <- acquire(Held)
    _ <- d1.read(0, DiskSize + 4096)
    _ <- d1.write(DiskSize, data, fua = false)
    waiting = d1.waitingBytes
    _ <- d1.flush()
    d2 <- acquire()
    r <- d2.read(DiskSize, 4096)
  yield
    waiting should be (4096L)
    d1.waitingBytes should be (0L)
    r should be (data)

atest("unmap and close take a block's bytes off the waiting total"):
  for
    _ <- createDisk()
    d1 <- acquire(Held)
    _ <- d1.read(0, DiskSize)
    _ <- d1.write(0, pattern(4096, 90), fua = false)
    _ <- d1.write(BlockSize, pattern(8192, 91), fua = false)
    both = d1.waitingBytes
    _ <- d1.unmap(List((0L, BlockSize.toLong)))
    one = d1.waitingBytes
    _ = d1.close()
  yield
    both should be (12288L)
    one should be (8192L)
    d1.waitingBytes should be (0L)

// Waits out a real (short) window: the point is that writes do not extend it
atest("a block written without pause is still written back"):
  def writeUntilCommitted(d: VirtualDisk, i: Int): Future[Int] =
    d.write((i % 3) * 4096, pattern(4096, i), fua = false).flatMap: _ =>
      if d.stats.mapTxCount > 0 || i >= 1000 then
        Future.successful(i)
      else
        val p = Promise[Unit]()
        client.backgroundTaskManager.schedule(5.millis)(p.success(()))
        p.future.flatMap(_ => writeUntilCommitted(d, i + 1))
  for
    _ <- createDisk()
    d1 <- acquire(VDiskConfig(coalesceWindow = 50.millis))
    _ <- writeUntilCommitted(d1, 0)
  yield
    d1.stats.mapTxCount should be > 0L

atest("the default coalescing window is one second"):
  Future.successful(VDiskConfig().coalesceWindow should be (1.second))
```

- [ ] **Step 2: Run** `sbt 'testOnly *VirtualDiskSuite'`. Expected: does not compile, `waitingBytes` is not a member.

- [ ] **Step 3: Add the waiting total** (`waiting`, `waitingTotal`, `waitingBytes`, `countWaiting`). Call `countWaiting`
  at the end of `armTimer` (also when the timer was already set, since the write added bytes), when the timer fires,
  where `kick` cancels the timer, and in `unmapBlock` after its timer and dirty data are gone. `stop` sets
  `waitingTotal = 0` beside `dirtyTotal = 0`.

- [ ] **Step 4: Change the rules.**
  - `VDiskConfig.coalesceWindow` defaults to `1.second`; update its `@param` comment (full blocks skip it too).
  - `urgent(st)` becomes: the window is 0, or `st.hasWaiters`, or `st.dirty.bytes >= currentGeometry.blockObjectSize`, or
    `dirtyTotal >= config.dirtyHardLimit`, or `dirtyTotal > config.dirtySoftLimit`. Task 5 replaces the last one.
  - Delete `pendingFlushes` and its updates in `flush`. The waiters `flush` registers through `awaitCommitted` keep its
    blocks urgent, so register them before kicking, as it does now.
  - Update the class comment of `VirtualDisk` ("Background writeback commits ...") to match.

- [ ] **Step 5: Run** `sbt 'testOnly org.aspen_ddp.aspen.vdisk.*'`. Expected: all pass. An existing test that wrote a
  full block under `Held` and relied on it staying uncommitted now sees it commit early. Fix such a test by holding
  `commitGate`, or by leaving one sector of the block unwritten where the full block is not its point. Never weaken its
  assertions.

- [ ] **Step 6: Run** `sbt 'testOnly *VirtualDiskSuite *VirtualDiskFailureSuite'` 5 times, with the machine otherwise
  loaded. Expected: every run passes.

- [ ] **Step 7: Commit:** `vdisk: blocks wait a second for more writes; a flush hurries only its own blocks`

---

### Task 5: Above the soft limit, the fullest blocks are written back

**Files:**
- Modify: `vdisk/VirtualDisk.scala`, `vdisk/VDiskConfig.scala`, `vdisk/DESIGN.md`, `Todo.txt` (repository root)
- Test: `vdisk/VirtualDiskSuite.scala`

**Interfaces:**
- Consumes: `waitingTotal`, `waitingBytes`, `BlockState.waiting` and `countWaiting` from Task 4.
- Produces: `VirtualDisk.relieveWaiting()(using Deferred): Unit` (`private`, under the monitor).

- [ ] **Step 1: Write the failing tests**

```scala
atest("above the soft limit the fullest blocks are written back and the others wait"):
  val gate = Promise[Unit]()
  for
    _ <- createDisk()
    d1 <- acquire(VDiskConfig(dirtySoftLimit = 16384, coalesceWindow = 10.seconds))
    _ <- d1.read(0, DiskSize)
    _ = d1.commitGate = () => gate.future
    _ <- d1.write(0, pattern(4096, 92), fua = false)
    _ <- d1.write(BlockSize, pattern(12288, 93), fua = false)
    atLimit = d1.waitingBytes
    _ <- d1.write(2 * BlockSize, pattern(4096, 94), fua = false)
    above = d1.waitingBytes
    // Block 1 is being committed. Its bytes no longer count, so block 3 waits too
    _ <- d1.write(3 * BlockSize, pattern(4096, 95), fua = false)
    later = d1.waitingBytes
    _ = gate.success(())
    _ <- d1.flush()
  yield
    atLimit should be (16384L)
    above should be (8192L)
    later should be (12288L)
    d1.dirtyBytes should be (0L)
    d1.waitingBytes should be (0L)

atest("above the soft limit equally full blocks are written back until enough are"):
  val gate = Promise[Unit]()
  for
    _ <- createDisk()
    d1 <- acquire(VDiskConfig(dirtySoftLimit = 12288, coalesceWindow = 10.seconds))
    _ <- d1.read(0, DiskSize)
    _ = d1.commitGate = () => gate.future
    _ <- Future.sequence((0 until 4).map(i => d1.write(i * BlockSize, pattern(4096, 96 + i), fua = false)))
    waiting = d1.waitingBytes
    _ = gate.success(())
    _ <- d1.flush()
  yield
    // 16384 is above the limit, and two blocks have to go to reach 3/4 of it, 9216
    waiting should be (8192L)
    d1.dirtyBytes should be (0L)
```

- [ ] **Step 2: Run** `sbt 'testOnly *VirtualDiskSuite -- -z "above the soft limit"'`. Expected: both FAIL. `above` is
  16384, because only the block just written is committed, and `waiting` is 12288 in the second.

- [ ] **Step 3: Implement.** Remove the `dirtySoftLimit` condition from `urgent`. In `dirtied`, after `armTimer`, call
  `relieveWaiting()` if `waitingTotal > config.dirtySoftLimit`. It collects the blocks whose timer is set into a list
  sorted by falling `dirty.bytes`, and kicks them in that order until `waitingTotal <= dirtySoftLimit / 4 * 3`. Its comment
  says why it goes below the limit: one scan of the blocks then pays for many writes.

- [ ] **Step 4: Update the `dirtySoftLimit` `@param`:** bytes of write data waiting out the coalescing window above which
  the blocks with the most are written back at once. Correct the class comment of `VirtualDisk` where it mentions it.

- [ ] **Step 5: Run** `sbt 'testOnly org.aspen_ddp.aspen.vdisk.*'`. Expected: all pass, including "writers wait at the
  hard dirty limit".

- [ ] **Step 6: Update the docs.**
  - `DESIGN.md` section 5, "Write path": the urgent conditions, the 1 s default, the soft limit rule, and that FLUSH
    hurries only the blocks it waits for. Add `waiting` to the `BlockState` table. In the read path, step 1 takes only
    the dirty pieces up to the end of the fetch, and the `dirty` row no longer says `dirty.snapshot` is the overlay.
  - `Todo.txt`: remove the first item ("vdisk: make transactions bigger under random writes ...").

- [ ] **Step 7: Run the whole suite:** `sbt Test/compile`, then `timeout 80 sbt test` (longer means a hang). Expected: all
  pass.

- [ ] **Step 8: Commit:** `vdisk: above the soft limit, write back the fullest blocks`

---

## After the last task: the user's measurement

It needs root, so the implementer does not run it. Report it as outstanding: the `randrw-verify` job of
`scripts/vdisk-e2e/smoke.fio` with `fsync=32` removed, and the stock file, before (`57c1d3aa`) and after, at
`--device-io-threads` 4 and 12 on RocksDB. Compare read IOPS, transactions per second and fsync latency. A FLUSH must
stay well under the 30 s SYNCHRONIZE CACHE timeout.

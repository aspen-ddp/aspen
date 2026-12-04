package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{DataObjectRangeState, InvalidObject, ObjectAllocator}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals

import java.util.{Arrays, UUID}
import scala.collection.mutable.ListBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

class VirtualDiskSuite extends IntegrationTestSuite:

  private type RangeReader = VirtualDisk.RangeReader

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)
  override def testPoolMaxSliceSize: Option[Int] =
    Some(RandomAccessReedSolomon(5, 3, 4, 64).minSliceSizeFor(16384).toInt)

  private val DiskSize = 65536
  private val BlockSize = 16384

  /** A window long enough that writeback never runs before the test flushes */
  private val Held = NoRenewals.copy(coalesceWindow = 10.seconds)
  private val Eager = NoRenewals.copy(coalesceWindow = 0.millis)

  private val opened = ListBuffer[VirtualDisk]()

  override def subFixtureTeardown(): Unit =
    opened.foreach(_.close())
    opened.clear()

  private def allocator(): Future[ObjectAllocator] =
    client.getStoragePool(Radicle.poolId).map(pool => new PoolObjectAllocator(client, pool))

  private def createDisk(name: String = "d", size: Long = DiskSize): Future[DiskInfo] =
    allocator().flatMap(alloc => DiskCatalog.create(client, name, alloc, size,
      settings = DiskSettings(WriteCache.WriteBack)))

  private def acquire(config: AmoebaDiskConfig = NoRenewals, name: String = "d"): Future[VirtualDisk] =
    VirtualDisk.acquire(client, name, config).map: d =>
      opened += d
      d

  /** Non-zero bytes, distinct per seed, so a lost or misplaced write never reads back as zeros */
  private def pattern(len: Int, seed: Int): Array[Byte] = Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  private def applyTo(model: Array[Byte], offset: Int, data: Array[Byte]): Unit =
    System.arraycopy(data, 0, model, offset, data.length)

  atest("write then read returns the data before any flush"):
    val data = pattern(8192, 1)
    for
      _ <- createDisk()
      d <- acquire(Held)
      _ <- d.write(4096, data, fua = false)
      r <- d.read(4096, 8192)
      partial <- d.read(8192, 4096)
    yield
      r should be (data)
      partial should be (data.slice(4096, 8192))
      d.dirtyBytes should be (8192L)

  atest("flush makes data visible to a new owner"):
    val data = pattern(8192, 2)
    val model = new Array[Byte](DiskSize)
    applyTo(model, 4096, data)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(4096, data, fua = false)
      _ <- d1.flush()
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      d1.dirtyBytes should be (0L)
      r should be (model)

  atest("fua write is durable without flush"):
    val data = pattern(4096, 3)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(20480, data, fua = true)
      d2 <- acquire()
      r <- d2.read(20480, 4096)
    yield
      r should be (data)

  atest("unwritten ranges read as zeros"):
    val data = pattern(4096, 4)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      fresh <- d1.read(0, DiskSize)
      // Block 1's object is allocated holding [0, 8192), so its tail lies beyond the object's length
      _ <- d1.write(BlockSize + 4096, data, fua = false)
      _ <- d1.flush()
      d2 <- acquire()
      block0 <- d2.read(0, BlockSize)
      block1 <- d2.read(BlockSize, BlockSize)
      tail <- d2.read(BlockSize + 8192, 8192)
    yield
      fresh should be (new Array[Byte](DiskSize))
      block0 should be (new Array[Byte](BlockSize))
      block1.slice(0, 4096) should be (new Array[Byte](4096))
      block1.slice(4096, 8192) should be (data)
      block1.slice(8192, BlockSize) should be (new Array[Byte](8192))
      tail should be (new Array[Byte](8192))

  atest("write spanning two block objects round-trips"):
    val data = pattern(8192, 5)
    val model = new Array[Byte](DiskSize)
    applyTo(model, 12288, data)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(12288, data, fua = false)
      before <- d1.read(12288, 8192)
      _ <- d1.flush()
      after <- d1.read(8192, 16384)
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      before should be (data)
      after should be (model.slice(8192, 8192 + 16384))
      r should be (model)

  atest("overlapping writes during an in-flight commit keep the newest bytes"):
    val rnd = new scala.util.Random(42)
    val model = new Array[Byte](DiskSize)
    // Writes are issued together without awaiting, over the first two blocks. With both blocks looked up and no
    // coalescing window, the first write to each starts its commit before returning. The commit gate holds those
    // commits, so the rest land on a block whose commit is in flight
    def burst(d: VirtualDisk, seedBase: Int): List[Future[Unit]] =
      (1 to 20).toList.map: i =>
        val offset = rnd.nextInt(8) * 4096
        val len = math.min((1 + rnd.nextInt(3)) * 4096, 2 * BlockSize - offset)
        val data = pattern(len, seedBase + i)
        applyTo(model, offset, data)
        d.write(offset, data, fua = false)
    def held(d: VirtualDisk, seedBase: Int): (List[Future[Unit]], Long) =
      val gate = Promise[Unit]()
      d.commitGate = () => gate.future
      val writes = burst(d, seedBase)
      val during = d.stats.writesDuringCommit
      d.commitGate = () => Future.unit
      gate.success(())
      (writes, during)
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      _ <- d1.read(0, 2 * BlockSize)
      // First against the map transactions that create the blocks, then against data transactions
      (first, duringMap) = held(d1, 0)
      _ <- d1.flush()
      (second, duringData) = held(d1, 100)
      _ <- d1.flush()
      _ <- Future.sequence(first ++ second)
      own <- d1.read(0, DiskSize)
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      duringMap should be > 0L
      duringData should be > duringMap
      own should be (model)
      r should be (model)

  atest("writes to many blocks commit concurrently"):
    val model = new Array[Byte](DiskSize)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      // Reading first looks every block up, so the flush finds all four ready for one map transaction
      _ <- d1.read(0, DiskSize)
      _ <- Future.sequence((0 until 4).map: b =>
        val data = pattern(8192, b)
        applyTo(model, b * BlockSize, data)
        d1.write(b * BlockSize, data, fua = false))
      _ <- d1.flush()
      // Every block is mapped now, so these are four independent data transactions
      _ <- Future.sequence((0 until 4).map: b =>
        val data = pattern(4096, 10 + b)
        applyTo(model, b * BlockSize + 4096, data)
        d1.write(b * BlockSize + 4096, data, fua = false))
      _ <- d1.flush()
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      d1.stats.mapTxCount should be (1L)
      d1.stats.maxConcurrentDataTx should be >= 2
      r should be (model)

  atest("read during first-write allocation returns written bytes"):
    val data = pattern(4096, 6)
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      // Once the block is known to be absent, the write starts its map transaction before returning
      _ <- d1.read(8192, 4096)
      w = d1.write(8192, data, fua = false)
      inFlight = d1.mapTxInFlight
      r <- d1.read(8192, 4096)
      _ <- w
      _ <- d1.flush()
    yield
      inFlight should be (true)
      r should be (data)

  atest("unaligned and zero-length requests"):
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      w1 <- d1.write(100, new Array[Byte](4096), fua = false).failed
      w2 <- d1.write(0, new Array[Byte](100), fua = false).failed
      r1 <- d1.read(100, 4096).failed
      empty <- d1.read(0, 0)
      _ <- d1.write(0, Array.emptyByteArray, fua = true)
      _ <- d1.flush()
    yield
      w1 shouldBe a [AmoebaDiskError.InvalidRequest]
      w2 shouldBe a [AmoebaDiskError.InvalidRequest]
      r1 shouldBe a [AmoebaDiskError.InvalidRequest]
      empty.length should be (0)
      d1.dirtyBytes should be (0L)

  atest("out-of-range requests fail without staging"):
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      w <- d1.write(61440, new Array[Byte](8192), fua = false).failed
      r <- d1.read(61440, 8192).failed
      dirty = d1.dirtyBytes
      _ <- d1.flush()
    yield
      w shouldBe a [AmoebaDiskError.OutOfRange]
      r shouldBe a [AmoebaDiskError.OutOfRange]
      dirty should be (0L)
      d1.stats.mapTxCount should be (0L)

  atest("second write to a mapped block uses ranged writes"):
    val first = pattern(8192, 7)
    val second = pattern(4096, 8)
    val third = pattern(4096, 9)
    val model = new Array[Byte](DiskSize)
    applyTo(model, 0, first)
    applyTo(model, 4096, second)
    applyTo(model, 12288, third)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, first, fua = false)
      _ <- d1.flush()
      _ <- d1.write(4096, second, fua = false)
      _ <- d1.flush()
      // A new owner knows nothing of the block's revision or length, so it reads the pre-image first. The write
      // also extends the object past its current 8192 bytes
      d2 <- acquire(Held)
      _ <- d2.write(12288, third, fua = false)
      _ <- d2.flush()
      d3 <- acquire()
      r <- d3.read(0, DiskSize)
    yield
      d1.stats.mapTxCount should be (1L)
      d1.stats.rangedTxCount should be (1L)
      d1.stats.overwriteTxCount should be (0L)
      // The first owner's clean cache holds the pre-image, the new owner has to read it
      d1.stats.preImageReads should be (0L)
      d2.stats.rangedTxCount should be (1L)
      d2.stats.preImageReads should be (1L)
      r should be (model)

  atest("a write covering a whole mapped block overwrites it"):
    val first = pattern(4096, 11)
    val whole = pattern(BlockSize, 12)
    val again = pattern(BlockSize, 13)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(BlockSize, first, fua = false)
      _ <- d1.flush()
      _ <- d1.write(BlockSize, whole, fua = false)
      _ <- d1.flush()
      // A new owner learns the revision before overwriting
      d2 <- acquire(Held)
      _ <- d2.write(BlockSize, again, fua = true)
      d3 <- acquire()
      r <- d3.read(BlockSize, BlockSize)
    yield
      d1.stats.overwriteTxCount should be (1L)
      d1.stats.rangedTxCount should be (0L)
      d2.stats.overwriteTxCount should be (1L)
      r should be (again)

  atest("sequential reads hit the clean cache"):
    val data = pattern(BlockSize, 14)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.write(BlockSize, data, fua = false)
      _ <- d1.flush()
      // A new owner starts with an empty clean cache
      d2 <- acquire()
      r0 <- d2.read(0, 4096)
      // A random read stays small
      afterRandom = d2.cleanBytes(0)
      // The second read is sequential, so its fetch reads ahead to the end of the block, and no further
      r1 <- d2.read(4096, 4096)
      afterSequential = d2.fetchCount
      r2 <- d2.read(8192, 4096)
      r3 <- d2.read(12288, 4096)
      reread <- d2.read(0, BlockSize)
    yield
      afterRandom should be (4096L)
      afterSequential should be (2L)
      d2.fetchCount should be (2L)
      d2.cleanBytes(0) should be (BlockSize.toLong)
      d2.cleanBytes(1) should be (0L)
      (r0 ++ r1 ++ r2 ++ r3) should be (data)
      reread should be (data)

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

  atest("clean cache evicts beyond its byte bound"):
    val data = pattern(BlockSize, 15)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.write(BlockSize, data, fua = false)
      _ <- d1.flush()
      d2 <- acquire(NoRenewals.copy(cleanCacheBytes = 16384))
      b0 <- d2.read(0, BlockSize)
      b1 <- d2.read(BlockSize, BlockSize)
      // Which entry goes is the cache policy's choice; only the bound is asserted
      cached = d2.cleanBytes(0) + d2.cleanBytes(1)
      again0 <- d2.read(0, BlockSize)
      again1 <- d2.read(BlockSize, BlockSize)
    yield
      b0 should be (data)
      b1 should be (data)
      cached should be <= 16384L
      again0 should be (data)
      again1 should be (data)

  atest("a fetch returning another revision is refetched"):
    val v1 = pattern(BlockSize, 16)
    val v2 = pattern(4096, 17)
    val model = v1.clone()
    applyTo(model, 0, v2)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      _ <- d1.write(0, v2, fua = false)
      _ <- d1.flush()
      _ = d1.dropClean(0)
      // The first fetch looks like a store still serving the first commit
      _ = d1.rangeReader = staleOnce(v1)
      r <- d1.read(0, BlockSize)
      cached = d1.cleanBytes(0)
      again <- d1.read(0, BlockSize)
    yield
      r should be (model)
      d1.fetchCount should be (2L)
      cached should be (BlockSize.toLong)
      again should be (model)

  atest("a commit based on another revision than the cached one drops the block's clean entry"):
    val v1 = pattern(BlockSize, 18)
    val v2 = pattern(4096, 19)
    val v3 = pattern(4096, 20)
    val model = v1.clone()
    applyTo(model, 0, v2)
    applyTo(model, 4096, v3)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      // A new owner's first read comes from a lagging store, so it learns a wrong revision and caches wrong bytes
      d2 <- acquire(Held)
      _ = d2.rangeReader = staleOnce(pattern(BlockSize, 99))
      _ <- d2.read(4096, 4096)
      // The commit's pre-image read shows the real revision, so the cached bytes cannot be trusted at its result
      _ <- d2.write(0, v2, fua = false)
      _ <- d2.flush()
      cachedAfterCommit = d2.cleanBytes(0)
      // Had the wrong bytes survived, this ranged write would take them as its pre-image
      _ <- d2.write(4096, v3, fua = false)
      _ <- d2.flush()
      d3 <- acquire()
      r <- d3.read(0, BlockSize)
    yield
      cachedAfterCommit should be (4096L)
      d2.stats.preImageReads should be (2L)
      r should be (model)

  atest("a read during a commit on a block of unknown revision caches nothing"):
    val v1 = pattern(BlockSize, 21)
    val v2 = pattern(4096, 22)
    val model = v1.clone()
    applyTo(model, 0, v2)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      d2 <- acquire(Held)
      gate = Promise[Unit]()
      started = Promise[Unit]()
      _ = d2.commitGate = () =>
        started.trySuccess(())
        gate.future
      _ <- d2.write(0, v2, fua = false)
      flushed = d2.flush()
      // The block's lookup runs first, so wait for the data transaction itself to be in flight
      _ <- started.future
      // The commit is in flight and the revision is unknown, so what the read fetched has nothing to be checked against
      _ = d2.rangeReader = staleOnce(pattern(BlockSize, 98))
      _ <- d2.read(4096, 4096)
      during = d2.cleanBytes(0)
      _ = d2.rangeReader = (reader, ptr, ranges) => reader.readRanges(ptr, ranges)
      _ = gate.success(())
      _ <- flushed
      after = d2.cleanBytes(0)
      own <- d2.read(0, BlockSize)
    yield
      during should be (0L)
      after should be (4096L)
      own should be (model)

  atest("a fetch spanning a commit on a block of unknown revision is returned uncached"):
    val v1 = pattern(BlockSize, 23)
    val v2 = pattern(4096, 24)
    val entered = Promise[Unit]()
    val release = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      d2 <- acquire(Held)
      _ <- d2.write(0, v2, fua = false)
      _ = d2.rangeReader = (reader, ptr, ranges) =>
        entered.trySuccess(())
        release.future.flatMap(_ => reader.readRanges(ptr, ranges))
      read = d2.read(4096, 4096)
      _ <- entered.future
      // The commit completes while the fetch is outstanding
      _ <- d2.flush()
      _ = release.success(())
      r <- read
    yield
      r should be (v1.slice(4096, 8192))
      d2.fetchCount should be (1L)
      d2.cleanBytes(0) should be (4096L)

  atest("only fetches of a block of unknown revision are settled"):
    val v = pattern(BlockSize, 29)
    val settled = ListBuffer[Boolean]()
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v, fua = false)
      _ <- d1.flush()
      d2 <- acquire(Held)
      _ = d2.rangeReader = (reader, ptr, ranges) =>
        settled.synchronized(settled += (reader eq client.settledReader))
        reader.readRanges(ptr, ranges)
      r1 <- d2.read(8192, 4096)
      _ = d2.dropClean(0)
      r2 <- d2.read(8192, 4096)
    yield
      settled.toList should be (List(true, false))
      r1 should be (v.slice(8192, 12288))
      r2 should be (r1)

  atest("a wrongly learned revision is corrected by a later fetch"):
    val v1 = pattern(BlockSize, 27)
    val v2 = pattern(4096, 28)
    val model = v1.clone()
    applyTo(model, 4096, v2)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      // A new owner's first fetch comes from a store lagging at an older revision, and every later one is current
      d2 <- acquire(Held)
      _ = d2.rangeReader = staleOnce(pattern(BlockSize, 97))
      _ <- d2.read(4096, 4096)
      // The current revision differs from the learned one, so the block is relearned and its clean entry dropped
      r1 <- d2.read(8192, 4096)
      r2 <- d2.read(4096, 4096)
      fetches = d2.fetchCount
      _ <- d2.write(4096, v2, fua = false)
      _ <- d2.flush()
      d3 <- acquire()
      r <- d3.read(0, BlockSize)
    yield
      r1 should be (v1.slice(8192, 12288))
      r2 should be (v1.slice(4096, 8192))
      fetches should be (4L)
      r should be (model)

  atest("a fenced owner's read of an uncached range fails with Fenced"):
    val v1 = pattern(BlockSize, 25)
    val v2 = pattern(BlockSize, 26)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, v1, fua = false)
      _ <- d1.flush()
      _ = d1.dropClean(0)
      d2 <- acquire(Held)
      _ <- d2.write(0, v2, fua = false)
      _ <- d2.flush()
      err <- d1.read(0, 4096).failed
      later <- d1.read(BlockSize, 4096).failed
    yield
      err should be (AmoebaDiskError.Fenced)
      later should be (AmoebaDiskError.Fenced)

  // ---- UNMAP ----

  atest("unmap of a whole block reads back zeros and frees the object"):
    val data = pattern(BlockSize, 30)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(BlockSize, data, fua = false)
      _ <- d1.flush()
      ptr = d1.blockPointer(1).get
      _ <- d1.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      own <- d1.read(BlockSize, BlockSize)
      _ <- d1.flush()
      gone <- client.readMetadata(ptr).failed
      d2 <- acquire()
      mapped <- d2.lookupBlock(1)
      r <- d2.read(BlockSize, BlockSize)
    yield
      own should be (new Array[Byte](BlockSize))
      gone shouldBe an [InvalidObject]
      d1.stats.deletedObjects should be (1L)
      mapped should be (None)
      r should be (new Array[Byte](BlockSize))

  atest("partial unmap reads back zeros"):
    val data = pattern(BlockSize, 31)
    val model = data.clone()
    Arrays.fill(model, 4096, 8192, 0.toByte)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.unmap(List((4096L, 4096L)))
      own <- d1.read(0, BlockSize)
    yield
      own should be (model)

  atest("partial unmap survives reacquire after flush"):
    val data = pattern(BlockSize, 37)
    val model = data.clone()
    Arrays.fill(model, 4096, 8192, 0.toByte)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.unmap(List((4096L, 4096L)))
      _ <- d1.flush()
      _ = d1.close()
      d2 <- acquire()
      r <- d2.read(0, BlockSize)
    yield
      r should be (model)

  atest("unmap of a whole block plus partial neighbours"):
    val data = pattern(3 * BlockSize, 38)
    val model = data.clone()
    Arrays.fill(model, 8192, 40960, 0.toByte)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.flush()
      _ <- d1.unmap(List((8192L, 32768L)))
      own <- d1.read(0, 3 * BlockSize)
      _ <- d1.flush()
      d2 <- acquire()
      mapped1 <- d2.lookupBlock(1)
      r <- d2.read(0, 3 * BlockSize)
    yield
      own should be (model)
      d1.blockPointer(1) should be (None)
      d1.stats.deletedObjects should be (1L)
      mapped1 should be (None)
      r should be (model)

  atest("partial unmap of an untouched block makes no transaction"):
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.unmap(List((4096L, 4096L)))
      _ <- d1.flush()
      r <- d1.read(0, BlockSize)
    yield
      d1.stats.mapTxCount should be (0L)
      d1.stats.rangedTxCount should be (0L)
      r should be (new Array[Byte](BlockSize))

  atest("partial unmaps that only together cover a block zero it and keep its object"):
    val data = pattern(2 * BlockSize, 31)
    val model = data.clone()
    Arrays.fill(model, 4096, 2 * BlockSize, 0.toByte)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.flush()
      _ <- d1.unmap(List((4096L, 8192L), (12288L, 8192L), (BlockSize + 4096L, 12288L)))
      own <- d1.read(0, 2 * BlockSize)
      _ <- d1.flush()
      d2 <- acquire()
      mapped0 <- d2.lookupBlock(0)
      mapped1 <- d2.lookupBlock(1)
      r <- d2.read(0, 2 * BlockSize)
    yield
      own should be (model)
      d1.stats.deletedObjects should be (0L)
      mapped0 should not be (None)
      mapped1 should not be (None)
      r should be (model)

  atest("partial unmap of a block a new owner has not looked up zeroes it"):
    val data = pattern(BlockSize, 39)
    val model = data.clone()
    Arrays.fill(model, 4096, 8192, 0.toByte)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      _ <- d1.write(0, data, fua = false)
      _ <- d1.flush()
      d2 <- acquire(Held)
      _ <- d2.unmap(List((4096L, 4096L)))
      own <- d2.read(0, BlockSize)
      _ <- d2.flush()
      d3 <- acquire()
      r <- d3.read(0, BlockSize)
    yield
      own should be (model)
      r should be (model)

  atest("partial unmap during an in-flight data commit zeroes the block after it"):
    val x = pattern(BlockSize, 40)
    val model = x.clone()
    Arrays.fill(model, 0, 8192, 0.toByte)
    val started = Promise[Unit]()
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      _ <- d1.write(BlockSize, x, fua = false)
      _ <- d1.flush()
      _ = d1.commitGate = () =>
        started.trySuccess(())
        gate.future
      _ <- d1.write(BlockSize, pattern(4096, 41), fua = false)
      _ <- started.future
      _ <- d1.unmap(List((BlockSize.toLong, 8192L)))
      own <- d1.read(BlockSize, BlockSize)
      flushed = d1.flush()
      _ = gate.success(())
      _ <- flushed
      d2 <- acquire()
      r <- d2.read(BlockSize, BlockSize)
    yield
      own should be (model)
      r should be (model)

  atest("write, unmap, write before flush keeps the second write"):
    val x = pattern(BlockSize, 32)
    val z = pattern(4096, 33)
    val y = pattern(4096, 34)
    val model = new Array[Byte](DiskSize)
    applyTo(model, BlockSize + 8192, y)
    applyTo(model, 2 * BlockSize + 4096, y)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      // Block 1 is mapped and has more dirty data when it is unmapped, so the second write replaces its object
      _ <- d1.write(BlockSize, x, fua = false)
      _ <- d1.flush()
      _ <- d1.write(BlockSize, z, fua = false)
      // Block 2 has never been committed, and may still be being looked up
      _ <- d1.write(2 * BlockSize, x, fua = false)
      _ <- d1.unmap(List((BlockSize.toLong, 2L * BlockSize)))
      _ <- d1.write(BlockSize + 8192, y, fua = false)
      _ <- d1.write(2 * BlockSize + 4096, y, fua = false)
      own <- d1.read(0, DiskSize)
      _ <- d1.flush()
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      own should be (model)
      d1.stats.deletedObjects should be (1L)
      r should be (model)

  atest("unmap to the end of the disk frees a short last block"):
    val size = DiskSize + 4096L
    val data = pattern(4096, 35)
    for
      _ <- createDisk(size = size)
      d1 <- acquire(Held)
      _ <- d1.write(DiskSize, data, fua = false)
      _ <- d1.flush()
      _ <- d1.unmap(List((DiskSize.toLong, 4096L)))
      _ <- d1.flush()
      d2 <- acquire()
      mapped <- d2.lookupBlock(4)
      r <- d2.read(DiskSize, 4096)
    yield
      d1.stats.deletedObjects should be (1L)
      mapped should be (None)
      r should be (new Array[Byte](4096))

  atest("unmap rejects invalid ranges"):
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      unaligned <- d1.unmap(List((100L, 4096L))).failed
      outside <- d1.unmap(List((0L, DiskSize + 4096L))).failed
    yield
      unaligned shouldBe a [AmoebaDiskError.InvalidRequest]
      outside shouldBe a [AmoebaDiskError.OutOfRange]

  atest("unmap during an in-flight data commit deletes the object once the commit is done"):
    val x = pattern(BlockSize, 36)
    val started = Promise[Unit]()
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      _ <- d1.write(BlockSize, x, fua = false)
      _ <- d1.flush()
      ptr = d1.blockPointer(1).get
      _ = d1.commitGate = () =>
        started.trySuccess(())
        gate.future
      // The block is mapped, so the write starts its data transaction, which is held once its input is taken
      _ <- d1.write(BlockSize, pattern(4096, 37), fua = false)
      _ <- started.future
      _ <- d1.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      flushed = d1.flush()
      held = flushed.isCompleted
      _ = gate.success(())
      _ <- flushed
      own <- d1.read(BlockSize, BlockSize)
      gone <- client.readMetadata(ptr).failed
      d2 <- acquire()
      mapped <- d2.lookupBlock(1)
    yield
      held should be (false)
      own should be (new Array[Byte](BlockSize))
      gone shouldBe an [InvalidObject]
      mapped should be (None)

  // The FUA data is never committed, so the write is durable only once the old object is deleted: until then a crash
  // would leave the block reading its pre-FUA contents
  atest("FUA and FLUSH waiting on a block that is unmapped complete once its object is deleted"):
    val x = pattern(BlockSize, 41)
    val dataStarted = Promise[Unit]()
    val dataGate = Promise[Unit]()
    val mapStarted = Promise[Unit]()
    val mapGate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      _ <- d1.write(BlockSize, x, fua = false)
      _ <- d1.flush()
      ptr = d1.blockPointer(1).get
      _ = d1.commitGate = () =>
        if dataStarted.trySuccess(()) then
          dataGate.future
        else
          mapStarted.trySuccess(())
          mapGate.future
      fua = d1.write(BlockSize, pattern(4096, 42), fua = true)
      _ <- dataStarted.future
      flushed = d1.flush()
      _ <- d1.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ = dataGate.success(())
      // The deletion's map transaction starts once the superseded data commit has ended, and is held here
      _ <- mapStarted.future
      _ = (fua.isCompleted, flushed.isCompleted) should be ((false, false))
      _ = mapGate.success(())
      _ <- fua
      gone <- client.readMetadata(ptr).failed
      _ <- flushed
      d2 <- acquire()
      r <- d2.read(BlockSize, BlockSize)
    yield
      gone shouldBe an [InvalidObject]
      r should be (new Array[Byte](BlockSize))

  atest("unmap during an in-flight map transaction deletes the object it creates"):
    val x = pattern(BlockSize, 38)
    val y = pattern(4096, 39)
    val model = new Array[Byte](BlockSize)
    applyTo(model, 4096, y)
    val started = Promise[Unit]()
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Eager)
      // Once the block is known to be absent, the write starts its map transaction before returning. It is held
      // once its content is taken
      _ <- d1.read(BlockSize, 4096)
      _ = d1.commitGate = () =>
        started.trySuccess(())
        gate.future
      _ <- d1.write(BlockSize, x, fua = false)
      inFlight = d1.mapTxInFlight
      _ <- started.future
      _ <- d1.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ <- d1.write(BlockSize + 4096, y, fua = false)
      _ = gate.success(())
      _ <- d1.flush()
      own <- d1.read(BlockSize, BlockSize)
      d2 <- acquire()
      r <- d2.read(BlockSize, BlockSize)
    yield
      inFlight should be (true)
      d1.stats.deletedObjects should be (1L)
      own should be (model)
      r should be (model)

  // ---- Grow ----

  atest("grow extends the device"):
    val data = pattern(4096, 40)
    for
      _ <- createDisk()
      d1 <- acquire(Held)
      before <- d1.write(98304, data, fua = false).failed
      _ <- d1.grow(131072)
      _ <- d1.write(98304, data, fua = false)
      _ <- d1.flush()
      d2 <- acquire()
      r <- d2.read(98304, 4096)
    yield
      before shouldBe a [AmoebaDiskError.OutOfRange]
      d1.geometry.size should be (131072L)
      d2.geometry.size should be (131072L)
      r should be (data)

  // ---- Dirty limit ----

  private val Throttled = NoRenewals.copy(dirtyHardLimit = 32768, dirtySoftLimit = 16384, coalesceWindow = 10.seconds)

  atest("writers wait at the hard dirty limit"):
    val model = new Array[Byte](DiskSize)
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(Throttled)
      _ = d1.commitGate = () => gate.future
      writes = (0 until 16).toList.map: i =>
        val data = pattern(4096, 50 + i)
        applyTo(model, i * 4096, data)
        d1.write(i * 4096, data, fua = false)
      done = writes.map(_.isCompleted)
      _ = gate.success(())
      _ <- Future.sequence(writes)
      _ <- d1.flush()
      own <- d1.read(0, DiskSize)
      d2 <- acquire()
      r <- d2.read(0, DiskSize)
    yield
      // The eighth write brings the dirty total to the limit, and nothing can be written back while the gate holds
      done.take(7).forall(identity) should be (true)
      done.drop(7).exists(identity) should be (false)
      own should be (model)
      r should be (model)

  atest("a writer waiting at the hard dirty limit fails on close"):
    for
      _ <- createDisk()
      d1 <- acquire(Throttled)
      _ = d1.commitGate = () => Promise[Unit]().future
      writes = (0 until 8).toList.map(i => d1.write(i * 4096, pattern(4096, 60 + i), fua = false))
      waiting = writes.last.isCompleted
      _ = d1.close()
      err <- writes.last.failed
    yield
      waiting should be (false)
      err should be (AmoebaDiskError.Fenced)

  // ---- Writeback scheduling ----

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
      d1 <- acquire(NoRenewals.copy(coalesceWindow = 50.millis))
      _ <- writeUntilCommitted(d1, 0)
    yield
      d1.stats.mapTxCount should be > 0L

  atest("the default coalescing window is one second"):
    Future.successful(AmoebaDiskConfig().coalesceWindow should be (1.second))

  atest("above the soft limit the fullest blocks are written back and the others wait"):
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      d1 <- acquire(NoRenewals.copy(dirtySoftLimit = 16384, coalesceWindow = 10.seconds))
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
      d1 <- acquire(NoRenewals.copy(dirtySoftLimit = 12288, coalesceWindow = 10.seconds))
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

  /** A reader whose first call returns `old`'s bytes at an unknown revision, as a lagging store would */
  private def staleOnce(old: Array[Byte]): RangeReader =
    val first = new java.util.concurrent.atomic.AtomicBoolean(true)
    (reader, ptr, ranges) =>
      reader.readRanges(ptr, ranges).map: states =>
        if first.getAndSet(false) then
          val oldRevision = ObjectRevision(TransactionId(UUID.randomUUID()))
          states.map: s =>
            new DataObjectRangeState(s.pointer, oldRevision, s.refcount, s.timestamp, s.readTimestamp, s.ida,
              s.offset, DataBuffer(old.slice(s.offset, s.offset + s.data.size)), s.objectLength)
        else
          states

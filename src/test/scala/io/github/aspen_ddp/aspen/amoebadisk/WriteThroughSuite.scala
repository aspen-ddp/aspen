package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals

import java.util.Arrays
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable.ListBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

/** A write-through disk acknowledges a change only once it is committed. A crash is a `close`, which drops whatever is
  * only in memory, followed by a new owner
  */
class WriteThroughSuite extends IntegrationTestSuite:

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)
  override def testPoolMaxSliceSize: Option[Int] =
    Some(RandomAccessReedSolomon(5, 3, 4, 64).minSliceSizeFor(16384).toInt)

  private val DiskSize = 65536
  private val BlockSize = 16384
  private val Sector = 4096

  /** A window so long that anything waiting for background writeback times out */
  private val Held = NoRenewals.copy(coalesceWindow = 10.seconds)

  private val opened = ListBuffer[VirtualDisk]()
  private val handles = ListBuffer[DiskHandle]()

  override def subFixtureTeardown(): Unit =
    handles.foreach(_.close())
    handles.clear()
    opened.foreach(_.close())
    opened.clear()

  /** A new disk "d", write-through by default */
  private def createDisk(settings: DiskSettings = DiskSettings()): Future[DiskInfo] =
    client.getStoragePool(Radicle.poolId).flatMap: pool =>
      DiskCatalog.create(client, "d", new PoolObjectAllocator(client, pool), DiskSize, settings = settings)

  private def acquire(): Future[VirtualDisk] =
    VirtualDisk.acquire(client, "d", Held).map: d =>
      opened += d
      d

  private def crash(d: VirtualDisk): Future[VirtualDisk] =
    d.close()
    acquire()

  /** Non-zero bytes, distinct per seed, so a lost or misplaced write never reads back as zeros */
  private def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  private def zeros(len: Int): Array[Byte] = new Array[Byte](len)

  /** An Aspen read, so that a future with nothing left to wait for has completed by the time this has */
  private def settle(info: DiskInfo): Future[Unit] = client.read(info.fencePointer).map(_ => ())

  /** A gate that holds only its call number `held` (from 0) until `release` completes, reporting when it is reached */
  private final class HoldCall(held: Int):
    val started: Promise[Unit] = Promise[Unit]()
    val release: Promise[Unit] = Promise[Unit]()
    private val calls = new AtomicInteger(0)
    val gate: () => Future[Unit] = () =>
      if calls.getAndIncrement() == held then
        started.success(())
        release.future
      else
        Future.unit

  // ---- Durability ----

  atest("an acknowledged write survives a crash"):
    val one = pattern(Sector, 1)
    val two = pattern(2 * Sector, 2)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(Sector, one, fua = false)
      b <- crash(a)
      r1 <- b.read(0, BlockSize)
      // The last sector of block 1, which has no object, and the first of block 2
      _ <- b.write(2 * BlockSize - Sector, two, fua = false)
      c <- crash(b)
      r2 <- c.read(2 * BlockSize - Sector, 2 * Sector)
    yield
      r1 should be (zeros(Sector) ++ one ++ zeros(2 * Sector))
      r2 should be (two)

  atest("an acknowledged whole-block unmap survives a crash"):
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(BlockSize, pattern(BlockSize, 3), fua = true)
      _ <- a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      b <- crash(a)
      r <- b.read(BlockSize, BlockSize)
      mapped <- b.lookupBlock(1)
    yield
      r should be (zeros(BlockSize))
      mapped should be (None)
      b.blockPointer(1) should be (None)

  atest("an acknowledged partial unmap survives a crash"):
    val data = pattern(2 * BlockSize, 4)
    val model = data.clone()
    Arrays.fill(model, BlockSize - Sector, BlockSize + Sector, 0.toByte)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, data, fua = true)
      _ <- a.unmap(List((BlockSize.toLong - Sector, 2L * Sector)))
      b <- crash(a)
      r <- b.read(0, 2 * BlockSize)
    yield
      r should be (model)

  atest("a handle keeps the settings it was opened with"):
    val data = pattern(Sector, 5)
    for
      _ <- createDisk()
      h <- DiskHandle.open(client, "d", Held)
      _ = handles += h
      _ <- DiskCatalog.changeSettings(client, "d", _.copy(writeCache = WriteCache.WriteBack))
      _ <- h.acquire()
      _ <- h.write(0, data, fua = false)
      _ = h.close()
      b <- acquire()
      r <- b.read(0, Sector)
    yield
      b.info.settings.writeCache should be (WriteCache.WriteBack)
      r should be (data)

  // ---- What a command waits for ----

  atest("a partial unmap of a block whose deletion is still running waits for it"):
    val lookup = HoldCall(0)
    for
      info <- createDisk()
      a <- acquire()
      _ <- a.write(BlockSize, pattern(BlockSize, 6), fua = true)
      _ = a.deleteLookupGate = lookup.gate
      whole = a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ <- lookup.started.future
      // The block already reads as zeros and neither queues anything, but a crash now would bring its contents back
      part = a.unmap(List((BlockSize.toLong, Sector.toLong)))
      again = a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ <- settle(info)
      during = List(whole, part, again).map(_.isCompleted)
      _ = lookup.release.success(())
      _ <- Future.sequence(List(part, again, whole))
      b <- crash(a)
      r <- b.read(BlockSize, BlockSize)
    yield
      during should be (List(false, false, false))
      r should be (zeros(BlockSize))

  atest("an unmap whose deletion joins a later write's transaction completes with it"):
    val y = pattern(Sector, 7)
    val creating = HoldCall(0)
    val replacing = HoldCall(1)
    for
      info <- createDisk()
      a <- acquire()
      _ <- a.write(BlockSize, pattern(BlockSize, 8), fua = true)
      _ = a.commitGate = () => creating.gate().flatMap(_ => replacing.gate())
      // The map transaction creating block 3 is held, so block 1's deletion and the write after it form the next one
      other = a.write(3 * BlockSize, pattern(Sector, 9), fua = false)
      _ <- creating.started.future
      unmapped = a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      written = a.write(BlockSize + Sector, y, fua = false)
      _ = creating.release.success(())
      _ <- other
      _ <- replacing.started.future
      _ <- settle(info)
      during = (unmapped.isCompleted, written.isCompleted)
      _ = replacing.release.success(())
      _ <- unmapped
      _ <- written
      b <- crash(a)
      r <- b.read(BlockSize, BlockSize)
    yield
      during should be ((false, false))
      a.stats.deletedObjects should be (1L)
      r should be (zeros(Sector) ++ y ++ zeros(2 * Sector))

  atest("an unmap superseding a create of unknown outcome waits for the deletion of what it created"):
    // Attempt 0 commits and reports failure; attempt 1 is its retry, which finds the create superseded
    val retry = HoldCall(1)
    val lookup = HoldCall(0)
    for
      info <- createDisk()
      a <- acquire()
      _ = a.attemptGate = retry.gate
      _ = a.deleteLookupGate = lookup.gate
      _ = a.failNextCommitAfterSuccess = true
      written = a.write(BlockSize, pattern(BlockSize, 10), fua = false)
      _ <- retry.started.future
      unmapped = a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ = retry.release.success(())
      // The deletion has gone back to the pending ones and is now in a batch of its own
      _ <- lookup.started.future
      _ <- settle(info)
      during = (written.isCompleted, unmapped.isCompleted)
      _ = lookup.release.success(())
      _ <- written
      _ <- unmapped
      b <- crash(a)
      r <- b.read(BlockSize, BlockSize)
    yield
      during should be ((false, false))
      a.stats.deletedObjects should be (1L)
      r should be (zeros(BlockSize))

  atest("zeros of a partial unmap that a whole unmap drops wait for the deletion"):
    val commit = HoldCall(0)
    val lookup = HoldCall(0)
    for
      info <- createDisk()
      a <- acquire()
      _ <- a.write(BlockSize, pattern(BlockSize, 11), fua = true)
      _ = a.commitGate = commit.gate
      _ = a.deleteLookupGate = lookup.gate
      part = a.unmap(List((BlockSize.toLong, Sector.toLong)))
      _ <- commit.started.future
      whole = a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      _ = commit.release.success(())
      _ <- lookup.started.future
      _ <- settle(info)
      during = (part.isCompleted, whole.isCompleted)
      _ = lookup.release.success(())
      _ <- part
      _ <- whole
      b <- crash(a)
      r <- b.read(BlockSize, BlockSize)
    yield
      during should be ((false, false))
      r should be (zeros(BlockSize))

  atest("a write waits only for its own commit"):
    val commit = HoldCall(0)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, pattern(2 * BlockSize, 12), fua = true)
      _ = a.commitGate = commit.gate
      held = a.write(0, pattern(Sector, 13), fua = false)
      _ <- commit.started.future
      _ <- a.write(BlockSize, pattern(Sector, 14), fua = false)
      during = held.isCompleted
      _ = commit.release.success(())
      _ <- held
    yield
      during should be (false)
      a.dirtyBytes should be (0L)

  atest("writes during a block's commit share the next one"):
    val commit = HoldCall(0)
    def dataTxs(d: VirtualDisk): Long = d.stats.rangedTxCount + d.stats.overwriteTxCount
    val model = (0 until 4).toArray.flatMap(i => pattern(Sector, 20 + i))
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, pattern(BlockSize, 15), fua = true)
      before = dataTxs(a)
      _ = a.commitGate = commit.gate
      first = a.write(0, pattern(Sector, 16), fua = false)
      _ <- commit.started.future
      rest = (0 until 4).toList.map(i => a.write(i * Sector, pattern(Sector, 20 + i), fua = false))
      _ = commit.release.success(())
      _ <- Future.sequence(first :: rest)
      after = dataTxs(a)
      b <- crash(a)
      r <- b.read(0, BlockSize)
    yield
      (after - before) should be (2L)
      r should be (model)

  // ---- Write-back ----

  atest("a write-back disk still completes a write from memory"):
    for
      _ <- createDisk(DiskSettings(WriteCache.WriteBack))
      a <- acquire()
      _ <- a.write(BlockSize, pattern(BlockSize, 17), fua = true)
      // Nothing commits any more, so neither change can be waiting for a commit
      _ = a.commitGate = () => Promise[Unit]().future
      _ <- a.write(0, pattern(Sector, 18), fua = false)
      dirty = a.dirtyBytes
      _ <- a.unmap(List((BlockSize.toLong, BlockSize.toLong)))
      b <- crash(a)
      lost <- b.read(0, Sector)
    yield
      dirty should be (Sector.toLong)
      lost should be (zeros(Sector))

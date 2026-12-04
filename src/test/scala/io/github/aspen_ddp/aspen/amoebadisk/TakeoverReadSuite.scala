package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.{StoragePool, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable.ListBuffer
import scala.concurrent.Future
import scala.concurrent.duration.*

/** A new owner sees everything the previous one was told is durable, even while the stores holding it have only voted
  * for the commits and not applied them. The fence is in another pool than the rest of the disk, as it can be in an
  * allocation group: its stores have applied the commits, so nothing delays the takeover itself
  */
class TakeoverReadSuite extends IntegrationTestSuite with LaggingStores:

  private val BlockSize = 16384
  private val DiskSize = 4 * BlockSize
  private val Sector = 4096

  /** A window long enough that writeback never runs before the test flushes */
  private val Held = NoRenewals.copy(coalesceWindow = 10.seconds)

  private val opened = ListBuffer[VirtualDisk]()

  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  override def subFixtureTeardown(): Unit =
    opened.foreach(_.close())
    opened.clear()

  /** Allocates from `pool`, but for the first data object, which is a new disk's fence */
  private final class FenceApart(pool: StoragePool, fencePool: StoragePool) extends PoolObjectAllocator(client, pool):
    private val fenceAllocated = new AtomicBoolean(false)
    override protected[aspen] def createDataObjectPointer()(using Transaction): Future[DataObjectPointer] =
      val from = if fenceAllocated.getAndSet(true) then pool else fencePool
      from.allocationStrategy.createDataObjectPointer(from.poolId)

  /** A new disk "d", and the pool of everything in it but its fence */
  private def createDisk(): Future[PoolId] =
    for
      poolId <- servedPool("blocks", maxSliceSize = Some(BlockSize))
      pool <- client.getStoragePool(poolId)
      fencePool <- client.getStoragePool(Radicle.poolId)
      info <- DiskCatalog.create(client, "d", new FenceApart(pool, fencePool), DiskSize,
        settings = DiskSettings(WriteCache.WriteBack))
      _ <- waitForTransactionsToComplete()
    yield
      info.fencePointer.poolId should be (Radicle.poolId)
      info.configPointer.poolId should be (poolId)
      info.geometry.blockObjectSize should be (BlockSize)
      poolId

  private def acquire(): Future[VirtualDisk] =
    VirtualDisk.acquire(client, "d", Held).map: d =>
      opened += d
      d

  private def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  /** Runs `act` once `change` is acknowledged, but not applied in `pool`: its stores hear the outcome 100 ms later */
  private def whileUnapplied[T](pool: PoolId, change: => Future[Unit])(act: => Future[T]): Future[T] =
    for
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(change, _.poolId == pool)
      facted = act
      _ = client.backgroundTaskManager.schedule(100.millis)(client.clientContext.execute(() => release()))
      acted <- facted
    yield
      acted

  atest("a new owner reads a flushed overwrite that the block's stores have not applied"):
    val x = pattern(BlockSize, 1)
    val y = pattern(Sector, 2)
    for
      pool <- createDisk()
      a <- acquire()
      _ <- a.write(0, x, fua = false)
      _ <- a.flush()
      (b, r) <- whileUnapplied(pool, a.write(0, y, fua = false).flatMap(_ => a.flush())):
        acquire().flatMap(b => b.read(0, 2 * Sector).map(r => (b, r)))
      again <- b.read(0, 2 * Sector)
    yield
      r should be (y ++ x.slice(Sector, 2 * Sector))
      again should be (r)

  atest("a new owner reads a flushed new block whose map entry has not been applied"):
    val x = pattern(BlockSize, 3)
    val y = pattern(BlockSize, 4)
    for
      pool <- createDisk()
      a <- acquire()
      // The map has a node already, so only that node, and not the root in the config, is behind
      _ <- a.write(0, x, fua = false)
      _ <- a.flush()
      r <- whileUnapplied(pool, a.write(BlockSize, y, fua = false).flatMap(_ => a.flush())):
        acquire().flatMap(_.read(BlockSize, BlockSize))
    yield
      r should be (y)

  atest("a new owner reads the disk's first flushed block while the map's root has not been applied"):
    val x = pattern(BlockSize, 5)
    for
      pool <- createDisk()
      a <- acquire()
      r <- whileUnapplied(pool, a.write(0, x, fua = false).flatMap(_ => a.flush())):
        acquire().flatMap(_.read(0, BlockSize))
    yield
      r should be (x)

  atest("a new owner has the size of a grow that has not been applied"):
    for
      pool <- createDisk()
      a <- acquire()
      b <- whileUnapplied(pool, a.grow(2L * DiskSize))(acquire())
    yield
      b.geometry.size should be (2L * DiskSize)

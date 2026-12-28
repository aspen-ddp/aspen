package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*

/** The bootstrap host of the TestNetwork runs on a StoreThreadPool, the default fixed one: its stores run on their
 *  own store threads, and its control work on its control thread, rather than in lockstep with the test. Assertions
 *  are on outcomes only. */
class ThreadedHostSuite extends IntegrationTestSuite:

  override def testThreading: ExecutionContext => HostThreading = _ => new StoreThreadPool(maxThreads = 3)

  override def subFixtureTeardown(): Unit = net.smgr.threading.shutdown()

  /** The client records its own outcomes, as a production client does. It learns a commit from the stores' votes,
   *  before they apply it, so a read straight after one can find the commit's locks on the old revision: only a client
   *  that knows the commit re-reads those stores (awaitCommit) rather than returning the old revision.
   *
   *  A store that lags here misses overwrites for good, as nothing repairs it, so its marks are dropped: writing them
   *  could keep the test waiting for ever (HostOptions.recordMissedUpdates) */
  override def testHostOptions: TestNetwork.HostOptions =
    super.testHostOptions.copy(clientStatusCache = true, recordMissedUpdates = false)

  private val Objects = 20
  private val WritesPerObject = 10

  private def content(obj: Int, write: Int): DataBuffer = DataBuffer(Array[Byte](obj.toByte, write.toByte))

  atest("concurrent transactions commit on store threads"):
    given ExecutionContext = executionContext

    def allocate(): Future[List[DataObjectPointer]] =
      given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
      val key = Key(Array[Byte](15))
      tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))
      for
        pool <- client.getStoragePool(Radicle.poolId)
        ptrs <- Future.sequence((0 until Objects).toList.map(n => pool.allocator.allocateDataObject(content(n, 0))))
        _ <- tx.commit()
      yield ptrs

    // Each object's writes follow one another, each requiring the revision the one before wrote, so they never
    // collide; the 20 objects' chains run concurrently, so up to 20 of the 200 transactions are in flight at once.
    def overwrites(obj: Int, ptr: DataObjectPointer): Future[Unit] =
      (1 to WritesPerObject).foldLeft(client.read(ptr).map(_.revision)): (frev, write) =>
        frev.flatMap: rev =>
          val tx = client.newTransaction()
          tx.overwrite(ptr, rev, content(obj, write))
          tx.commit().map(_ => ObjectRevision(tx.id))
      .map(_ => ())

    for
      ptrs <- allocate()
      _ <- Future.traverse(ptrs.zipWithIndex)((ptr, obj) => overwrites(obj, ptr))
      states <- Future.traverse(ptrs)(ptr => client.read(ptr))
    yield
      // Every store was assigned a store thread: six stores spread over the pool's three
      net.smgr.threading.asInstanceOf[StoreThreadPool].threadCount should be(3)
      states.map(_.data.getByteArray.toList) should be(
        (0 until Objects).toList.map(obj => content(obj, WritesPerObject).getByteArray.toList))

/** ThreadedHostSuite on an adaptive pool that checks every 20 ms over a 200 ms window: it packs the stores the first
 *  three spread over three threads while transactions run, moving them between threads. */
class AdaptiveThreadedHostSuite extends ThreadedHostSuite:
  override def testThreading: ExecutionContext => HostThreading = _ =>
    new StoreThreadPool(maxThreads = 3, Some(StoreThreadPool.Adaptive(minThreads = 3,
      config = StoreBalancer.Config(window = 200.millis, settle = 100.millis),
      checkPeriod = Some(20.millis))))

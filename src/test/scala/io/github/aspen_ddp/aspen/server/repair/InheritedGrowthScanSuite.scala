package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores, TestNetwork}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.MissedUpdate
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.ObjectType
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import scala.concurrent.{ExecutionContext, Future}

/** StoreRepairer.inheritedGrowthScan (Frontend, Inherited growth): what it lists decides which objects a rebuilt
  * store guards against growth, and an object it misses is never guarded */
class InheritedGrowthScanSuite extends IntegrationTestSuite with LaggingStores:

  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  /** Up to `rounds` rounds of handling events, each a hop on the suite's context so `f`'s continuations run too */
  private def pumpUnlessDone(f: Future[?], rounds: Int)(using ExecutionContext): Future[Unit] =
    if rounds == 0 || f.isCompleted then Future.unit
    else Future(handleEvents()).flatMap(_ => pumpUnlessDone(f, rounds - 1))

  atest("the scan lists an entry whose commit preceded it though no store has applied it yet"):
    given ExecutionContext = executionContext
    val storeId = StoreId(PoolId.BootstrapPoolId, 1.toByte)
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      kp <- client.transactUntilSuccessful: tx =>
              given Transaction = tx
              tx.replaySafe("test")
              pool.allocator.allocateKeyValueObject()
      _ <- waitForTransactionsToComplete()
      // A finalizer's mark from before the round: committed, and every store still holds its locks
      release <- undecided(client.missedUpdateMarker.mark(List(
                   MissedUpdate(storeId, kp.id, Some(ObjectType.KeyValue), kp.storePointer, HLCTimestamp.now))))
      scan = StoreRepairer.inheritedGrowthScan(client, storeId, Set())
      // An ordinary read would answer from the stores' state before the mark, and complete without it, by now
      _ <- pumpUnlessDone(scan, 200)
      _ = release()
      found <- scan
    yield
      found should contain(kp.id)

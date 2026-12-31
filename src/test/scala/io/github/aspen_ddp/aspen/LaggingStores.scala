package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.{TxAcceptResponse, TxFinalized, TxMessage, TxResolved}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.store.backend.MapBackend

import scala.concurrent.Future

/** For tests of what one server sees of another's changes while stores have not applied them yet. They need
  * `clientStatusCache` in their host options: servers see their own changes because their client knows what it committed
  */
trait LaggingStores:
  this: IntegrationTestSuite =>

  /** A new pool on the bootstrap device set, as `newPool` makes it, with its stores served. The host of a TestNetwork
    * does not load a new pool's stores by itself, so they are loaded into it here, as in-memory ones
    */
  def servedPool(name: String, ida: IDA = net.ida, maxSliceSize: Option[Int] = None,
                 allocationGroups: List[AllocationGroupId] = Nil): Future[PoolId] =
    for
      poolId <- newPool(name, ida, maxSliceSize, allocationGroups = allocationGroups)
      loads = (0 until ida.width).toList.map: i =>
        net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, i.toByte)), maxSliceSize.map(_.toLong),
          Some(ida))
      _ = handleEvents()
      _ <- Future.sequence(loads)
      _ <- waitForTransactionsToComplete()
    yield
      poolId

  /** Runs `change`, another server's, to its acknowledgement, with the stores of `to` yet to hear its outcome: they
    * hold its locks and, but for its leader, have not applied it. Yields a release that delivers the outcome
    */
  def acknowledgedOnly(change: => Future[Unit], to: StoreId => Boolean = _ => true): Future[() => Unit] =
    holding(change):
      case m @ (_: TxResolved | _: TxFinalized) => to(m.to)
      case _ => false

  /** Runs `change`, another server's, to its acknowledgement, with no store able to decide it, not even its leader. All
    * hold its locks until the release that this yields
    */
  def undecided(change: => Future[Unit]): Future[() => Unit] =
    holding(change):
      case _: TxAcceptResponse | _: TxResolved | _: TxFinalized => true
      case _ => false

  /** All servers of a test share the client. It forgets that it committed `change`, as this server's would not know */
  private def holding(change: => Future[Unit])(holds: TxMessage => Boolean): Future[() => Unit] =
    var held = List[TxMessage]()
    net.dropTxMessage = m =>
      val hold = holds(m)
      if hold then
        held = held :+ m
      hold
    change.map: _ =>
      client.txStatusCache.forgetForTest()
      () =>
        net.dropTxMessage = _ => false
        held.foreach(net.deliverTransactionMessage)

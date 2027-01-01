package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import scribe.Logging

import java.util.UUID
import scala.concurrent.duration.*
import scala.util.control.NonFatal

object TransferUpdateQueue:
  /** How long a bootstrap-pool store waits for a running update. That one may be waiting for a read which only this
   *  store's return completes */
  val BootstrapWait: FiniteDuration = 5.seconds

  /** How long any other store waits for a running update, which is retried for as long as it fails */
  val MaxWait: FiniteDuration = 60.seconds

/** Which of a host's end-of-transfer metadata updates (StoreTransfers.recordTransferIn) runs next. One at a time, in order
 *  of arrival: they write the same objects, so two that run together can split the votes of the stores left, and neither
 *  then ends before it expires (ArrivedStores). A bootstrap-pool store, without which every update has one vote less, goes
 *  first, and waits `maxBootstrapWait` at most. Any other waits `maxWait` at most: a running update is retried for as long
 *  as it fails, and must not keep the host's other stores out of service. A split that follows ends by expiry.
 *
 *  Runs on the control thread. No I/O, and the time is the caller's (System.nanoTime) */
final class TransferUpdateQueue(maxBootstrapWait: FiniteDuration, maxWait: FiniteDuration) extends Logging:

  private final case class Waiting(storeId: StoreId, attempt: UUID, since: Long, run: () => Unit):
    def isBootstrap: Boolean = storeId.poolId == PoolId.BootstrapPoolId
    def isOverdue(nowNanos: Long): Boolean = nowNanos - since >= waitLimit(storeId).toNanos

  /** How long the update of `storeId` waits for a running one at most */
  def waitLimit(storeId: StoreId): FiniteDuration =
    if storeId.poolId == PoolId.BootstrapPoolId then maxBootstrapWait else maxWait

  /** In order of arrival */
  private var waiting: Vector[Waiting] = Vector()
  private var running: Set[(StoreId, UUID)] = Set()

  /** The update of `storeId`'s receive attempt waits for its turn, in place of an earlier attempt's. `startDue` starts it */
  def add(storeId: StoreId, attempt: UUID, nowNanos: Long)(run: () => Unit): Unit =
    waiting = waiting.filterNot(_.storeId == storeId) :+ Waiting(storeId, attempt, nowNanos, run)

  def isWaiting(storeId: StoreId): Boolean = waiting.exists(_.storeId == storeId)

  /** The update of this attempt ended, whatever its outcome */
  def ended(storeId: StoreId, attempt: UUID): Unit = running -= ((storeId, attempt))

  /** Starts what may start. An attempt that is not `current` any more is forgotten */
  def startDue(nowNanos: Long)(current: (StoreId, UUID) => Boolean): Unit =
    waiting = waiting.filter(w => current(w.storeId, w.attempt))
    val startable = if running.isEmpty then waiting else waiting.filter(_.isOverdue(nowNanos))
    startable.find(_.isBootstrap).orElse(startable.headOption).foreach: w =>
      if running.nonEmpty then
        logger.warn(s"Updating the metadata of the transferred store ${w.storeId} beside that of " +
                    s"${running.map(_._1).mkString(", ")}, which has not ended within ${waitLimit(w.storeId)}")
      waiting = waiting.filterNot(_ eq w)
      running += ((w.storeId, w.attempt))
      try w.run()
      catch case NonFatal(t) =>
        logger.error(s"Failed to start the metadata update of the transferred store ${w.storeId}: $t")
        ended(w.storeId, w.attempt)
      startDue(nowNanos)(current)

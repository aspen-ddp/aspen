package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId}
import io.github.aspen_ddp.aspen.common.store.StoreId
import scribe.Logging

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Success

/** Repairs the suspects of one store out of the scan's order: looks up the ErrorTree entry of each, and repairs those
  * that have one at once.
  *
  * One drain loop per store takes the suspects in the order they were reported. It runs only while there are any, and
  * has one lookup outstanding at a time. It goes on to the next lookup as soon as one has ended, without waiting for
  * the repair of an entry found, which has its own limits (RepairPermits). A suspect's cooldown starts once its
  * repair has ended, whatever came of it. The delete of its entry may still wait then, for minutes on a busy tree. If
  * the copy falls behind again meanwhile, the object must not wait for that delete to be looked up again.
  *
  * @param lookups limits the lookups of all of the host's stores
  * @param stopped whether the store has left this host: suspects whose repair has not begun by then are passed over
  * @param repair repairs the object of an entry found, and has the entry deleted. It completes once the repair has
  *   ended and the delete is queued. Its outcome is not looked at
  */
final class SuspectRepairs(storeId: StoreId, val suspects: SuspectSet, lookups: RepairPermits,
                           deadlines: RepairDeadlines,
                           stopped: () => Boolean,
                           lookUp: ObjectId => Future[Option[(Key, ValueState)]],
                           repair: (Key, ValueState) => Future[Any])
                          (using ec: ExecutionContext) extends Logging:

  import SuspectRepairs.*

  /** Whether the drain loop runs, or is about to */
  private val draining = AtomicBoolean(false)

  /** Constant time, whatever the thread: at most hands the start of the drain loop to `ec` */
  def report(id: ObjectId): Unit =
    if suspects.report(id) then startDraining()

  private def startDraining(): Unit =
    if draining.compareAndSet(false, true) then ec.execute(() => drainNext())

  /** Handles the next suspect. Called only by whoever holds `draining` */
  private def drainNext(): Unit = suspects.next() match
    case Some(id) =>
      lookUpWithinLimits(id).onComplete: found =>
        val handled = found match
          case Success(Some((key, value))) =>
            Future.delegate(if stopped() then Future.successful(false) else repair(key, value))
          case _ => Future.unit
        handled.onComplete(_ => suspects.finished(id))
        drainNext()
    case None =>
      draining.set(false)
      // One reported since `next` found `draining` still set, and left its start to this loop
      if suspects.hasWaiting then startDraining()

  /** The suspect's entry. An answer that comes after the deadline is ignored */
  private def lookUpWithinLimits(id: ObjectId): Future[Option[(Key, ValueState)]] =
    // As a scan's: RepairPermits would hold suspects' to half of the limit
    val found = lookups.acquire(suspect = false).flatMap: permit =>
      Future.delegate:
        if stopped() then
          Future.successful(None)
        else
          deadlines.within(SuspectLookupTimeout, s"lookup of the error entry of $id on $storeId")(lookUp(id))
      .andThen(_ => permit.release())
    found.failed.foreach(err => logger.debug(s"No repair of suspect $id on $storeId: its lookup failed: $err"))
    found

object SuspectRepairs:

  /** How long a lookup may take. Each of its reads times out by itself (RepairReads), but it makes several, and the
    * store's other lookups wait for it
    */
  val SuspectLookupTimeout: FiniteDuration = 15.seconds

  /** How many lookups a host runs at once, over all of its stores */
  val MaxSuspectLookups: Int = 16

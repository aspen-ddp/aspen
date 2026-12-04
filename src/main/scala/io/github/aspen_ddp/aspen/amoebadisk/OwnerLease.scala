package io.github.aspen_ddp.aspen.amoebadisk

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.FiniteDuration

/** The time for which a disk's owner may serve reads: `duration` from the start of its takeover, or of the last settled
  * read that showed it still held the fence. Nobody else had taken the disk when such a read began, and a new owner
  * waits out `duration` before it serves anything, so a read completed under the lease is never stale.
  *
  * Times are nanoseconds of one monotonic clock. They may be negative and may wrap, so only their differences are
  * compared. Thread-safe.
  */
final class OwnerLease(duration: FiniteDuration, start: Long, clock: () => Long):

  /** When the lease ends. Once stopped, a time already reached */
  @volatile private var expiry: Long = start + duration.toNanos
  private var renewal: Long = start
  private var stopped: Option[AmoebaDiskError] = None
  private var waiters: List[Promise[Unit]] = Nil

  /** Lock-free, as every read calls it */
  def valid: Boolean = expiry - clock() > 0

  /** When the read of the last successful renewal began, or `start` if there has been none. Kept up to date after the
    * lease has been stopped
    */
  def lastRenewal: Long = synchronized(renewal)

  /** A settled read of the fence that began at `readBegan` showed that this owner held it. The lease runs from then,
    * not from now: another owner may have taken the disk since
    */
  def renewed(readBegan: Long): Unit =
    val ready = synchronized:
      if readBegan - renewal > 0 then
        renewal = readBegan
        if stopped.isEmpty then
          expiry = readBegan + duration.toNanos
      if valid then takeWaiters() else Nil
    ready.foreach(_.success(()))

  /** Completes once the lease is valid, at once if it is now. Fails once the lease is stopped */
  def whenValid: Future[Unit] = synchronized:
    stopped match
      case Some(err) => Future.failed(err)
      case None if valid => Future.unit
      case None =>
        val p = Promise[Unit]()
        waiters = p :: waiters
        p.future

  /** Ends the lease for good. Fails present and later waiters. Only the first call counts */
  def stop(err: AmoebaDiskError): Unit =
    val failed = synchronized:
      if stopped.isEmpty then
        stopped = Some(err)
        val now = clock()
        if expiry - now > 0 then
          expiry = now
      takeWaiters()
    failed.foreach(_.failure(err))

  private def takeWaiters(): List[Promise[Unit]] =
    val taken = waiters
    waiters = Nil
    taken

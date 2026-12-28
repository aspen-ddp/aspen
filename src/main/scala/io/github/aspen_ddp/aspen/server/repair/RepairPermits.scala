package io.github.aspen_ddp.aspen.server.repair

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

/** The host-wide permits to repair objects. A repair can hold whole copies of an object in memory,
  * so every repair of a host, whether of a suspect or of a scan's entry, takes one of these first.
  *
  * A free permit goes to a waiting suspect first, but suspects hold at most half the permits (at
  * least one), so scans always progress. With a limit of one the two kinds alternate while both
  * wait. Each kind is served in the order it asked.
  *
  * Safe from any thread.
  *
  * @param limit the number of permits, read at each grant decision, so a change applies to permits
  *   given from then on. It is called under this object's lock, so it must not take a lock that a
  *   caller of this class may hold.
  */
final class RepairPermits(limit: () => Int):

  import RepairPermits.Permit

  private val waitingSuspects = mutable.Queue.empty[Promise[Permit]]
  private val waitingScans = mutable.Queue.empty[Promise[Permit]]
  private var heldBySuspects = 0
  private var heldByScans = 0
  private var lastGrantWasSuspect = false

  def acquire(suspect: Boolean): Future[Permit] =
    val promise = Promise[Permit]()
    synchronized:
      if suspect then
        waitingSuspects.enqueue(promise)
      else
        waitingScans.enqueue(promise)
    grantWaiting()
    promise.future

  /** Gives waiting requests the permits that a raised limit has made free. */
  def limitChanged(): Unit = grantWaiting()

  /** How many requests wait for a permit */
  private[repair] def testingOnlyWaiting: Int = synchronized(waitingSuspects.size + waitingScans.size)

  private def release(suspect: Boolean): Unit =
    synchronized:
      if suspect then
        heldBySuspects -= 1
      else
        heldByScans -= 1
    grantWaiting()

  /** The promises are completed outside the lock: their callbacks may run on this thread. */
  private def grantWaiting(): Unit =
    val grants = synchronized:
      Iterator.continually(nextGrant()).takeWhile(_.isDefined).flatten.toVector
    grants.foreach((promise, permit) => promise.success(permit))

  private def nextGrant(): Option[(Promise[Permit], Permit)] =
    val max = limit()
    if heldBySuspects + heldByScans >= max then
      None
    else
      val suspectMayGo = waitingSuspects.nonEmpty && heldBySuspects < math.max(1, max / 2)
      // With more than one permit the suspects' cap already leaves room for scans
      val scansTurn = max == 1 && lastGrantWasSuspect && waitingScans.nonEmpty
      if suspectMayGo && !scansTurn then
        heldBySuspects += 1
        lastGrantWasSuspect = true
        Some((waitingSuspects.dequeue(), newPermit(suspect = true)))
      else if waitingScans.nonEmpty then
        heldByScans += 1
        lastGrantWasSuspect = false
        Some((waitingScans.dequeue(), newPermit(suspect = false)))
      else
        None

  private def newPermit(suspect: Boolean): Permit =
    new Permit:
      private val released = AtomicBoolean(false)
      def release(): Unit =
        if released.compareAndSet(false, true) then
          RepairPermits.this.release(suspect)

object RepairPermits:

  /** One repair's permit. Releasing it again does nothing. */
  trait Permit:
    def release(): Unit

package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.ObjectId

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

/** The objects of one store that a repair is working on. Two repairs of one object at one store
  * would displace each other and share a deferral record, so each takes the object's claim first.
  * Their reconciles are safe without it, but DeferralState relies on it: its narrowing of an entry's next pass
  * holds only while the entry's passes run one at a time (repair-process 8.1).
  *
  * Safe from any thread.
  */
final class ObjectClaims:

  import ObjectClaims.Claim

  /** A key is present while its object is claimed. The value holds those waiting for the claim. */
  private val claimed = mutable.Map.empty[ObjectId, mutable.Queue[Promise[Claim]]]

  /** Claims the object if no one holds it. */
  def tryClaim(id: ObjectId): Option[Claim] = synchronized:
    if claimed.contains(id) then
      None
    else
      claimed.update(id, mutable.Queue.empty)
      Some(newClaim(id))

  /** Claims the object, after its holder and those already waiting for it. Do not wait for a claim
    * while holding another: two that did could deadlock.
    */
  def claim(id: ObjectId): Future[Claim] = synchronized:
    claimed.get(id) match
      case Some(waiting) =>
        val promise = Promise[Claim]()
        waiting.enqueue(promise)
        promise.future
      case None =>
        claimed.update(id, mutable.Queue.empty)
        Future.successful(newClaim(id))

  private def release(id: ObjectId): Unit =
    val next = synchronized:
      val waiting = claimed(id)
      if waiting.isEmpty then
        claimed.remove(id)
        None
      else
        Some(waiting.dequeue())
    // Completed outside the lock: its callbacks may run on this thread
    next.foreach(_.success(newClaim(id)))

  private def newClaim(id: ObjectId): Claim =
    new Claim:
      private val released = AtomicBoolean(false)
      def release(): Unit =
        if released.compareAndSet(false, true) then
          ObjectClaims.this.release(id)

object ObjectClaims:

  /** The claim on one object. Releasing it again does nothing. */
  trait Claim:
    def release(): Unit

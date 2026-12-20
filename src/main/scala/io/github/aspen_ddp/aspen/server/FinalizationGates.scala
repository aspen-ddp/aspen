package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.client.FinalizationAction
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateFinalizationAction

import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

/** A host's limits on the finalization actions running at once: at most `perType` actions of each class and key, for
  * the classes that ask for it (`FinalizationAction.limitKey`), or one for those that ask to run one at a time
  * (`FinalizationAction.limitOneAtATime`), the others waiting their turn in arrival order
  * (`RegisteredTransactionFinalizerFactory.Finalizer`). Every other action executes at once.
  *
  * Without them a burst of committed transactions starts every action at once. Actions whose transactions update one
  * shared object (AllocationFinalizationAction's inserts into a pool's allocation tree) then commit one at a time,
  * while each waiting attempt holds its own decoded copies of the shared node, one per store reply: a 1 MiB node is
  * megabytes per action, and a host's heap runs out. Waiting actions hold only their description. The backlog itself is
  * bounded upstream: a transaction keeps its CRL entries until it is finalized, so CRL admission slows new prepares.
  *
  * The limit is per class and key, not one for all, so an action never queues behind another type's, nor behind one
  * writing another pool: CRL admission avoids deadlock only because finalization depends upward (CrlAdmission), and
  * one queue across pools would put an action writing a higher tier behind actions waiting for admission to a lower
  * tier that is full of transactions waiting for it. Only classes that ask are limited: TKVL's split action, one at a
  * time per tree and tier, so its inserts into one upper-tier node no longer abort one another; its join action is
  * not. The missed-update marker is never limited: it runs at once, whatever the other actions do
  * (transaction-recovery 4.4).
  */
final class FinalizationGates(val perType: Int):
  require(perType > 0, s"perType must be positive, not $perType")

  private val gates = new ConcurrentHashMap[(Class[?], Any), FinalizationGates.Gate]()

  /** The gate `action` passes through, or None for the marker */
  def gateOf(action: FinalizationAction): Option[FinalizationGates.Gate] =
    action match
      case _: MissedUpdateFinalizationAction => None
      case _ => action.limitKey.map(key => gates.computeIfAbsent((action.getClass, key), _ =>
        new FinalizationGates.Gate(if action.limitOneAtATime then 1 else perType)))

object FinalizationGates:
  /** The default `perType`: with an allocation action holding about 15 MB at its peak, about 240 MB per pool */
  val DefaultPerType = 16

  /** At most `limit` holders at once; `acquire` completes in arrival order as holders `release` */
  final class Gate(val limit: Int):
    private var held = 0
    private val queue = mutable.Queue[Promise[Unit]]()

    /** Takes a place at once if one is free: true when it did, and the caller must `release` it */
    def tryAcquire(): Boolean = synchronized:
      if held < limit then
        held += 1
        true
      else false

    /** Completes once the caller holds a place, which it must `release` */
    def acquire(): Future[Unit] = synchronized:
      if held < limit then
        held += 1
        Future.unit
      else
        val p = Promise[Unit]()
        queue.enqueue(p)
        p.future

    /** Gives the place up: to the longest waiting caller, if any */
    def release(): Unit =
      val next = synchronized:
        if queue.nonEmpty then Some(queue.dequeue())
        else
          held -= 1
          None
      next.foreach(_.success(()))

    def holding: Int = synchronized(held)

    def waiting: Int = synchronized(queue.size)

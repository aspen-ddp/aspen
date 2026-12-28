package io.github.aspen_ddp.aspen.server.repair

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Deadlines that pass only when the test says so */
class ManualDeadlines extends RepairDeadlines:
  private var pending: List[() => Unit] = Nil
  var limits: List[FiniteDuration] = Nil
  /** Every step begun, latest first: what it does goes on after its deadline */
  var steps: List[Future[Any]] = Nil

  def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T] =
    val p = Promise[T]()
    val step = Future.delegate(f)(using ExecutionContext.parasitic)
    synchronized:
      limits = limit :: limits
      steps = step :: steps
      pending = (() => { p.tryFailure(RepairTimedOut(what, limit)); () }) :: pending
    step.onComplete(p.tryComplete)(using ExecutionContext.parasitic)
    p.future

  /** Passes the deadline of everything not yet complete */
  def expire(): Unit =
    val expiring = synchronized:
      val all = pending
      pending = Nil
      all
    expiring.foreach(_())

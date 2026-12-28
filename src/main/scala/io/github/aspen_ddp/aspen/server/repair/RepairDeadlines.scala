package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.AspenClient

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

/** Bounds how long a step of a repair is waited for, so one that hangs does not hold up the work behind it */
trait RepairDeadlines:
  /** `f`, or a failure with RepairTimedOut once `limit` has passed. What `f` started is not stopped: it may still
    * take effect later
    */
  def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T]

object RepairDeadlines:

  /** Deadlines on the client's timer. A timer runs to its end even when its step completes first */
  def apply(client: AspenClient)(using ec: ExecutionContext): RepairDeadlines =
    new RepairDeadlines:
      def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T] =
        Future.firstCompletedOf(List(
          Future.delegate(f),
          client.after(limit).flatMap(_ => Future.failed(RepairTimedOut(what, limit)))))

/** A step of a repair that did not complete within its deadline. Whether it took effect is unknown */
final case class RepairTimedOut(what: String, limit: FiniteDuration)
  extends Exception(s"repair: $what did not complete within $limit")

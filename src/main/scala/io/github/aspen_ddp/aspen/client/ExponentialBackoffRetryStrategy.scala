package io.github.aspen_ddp.aspen.client

import java.util.concurrent.{ThreadLocalRandom, TimeUnit}

import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager

/** `UnpinnedTransaction`, `BlindKeyValueWrite`, `UnprovenCarriedRevision`, `RefcountSerialNotAdvanced` and
  * `MultipleDurableServices` are programming errors that fail identically on every attempt, so they are never retried
  *
  * Each retry waits a uniformly random delay within a window that starts at `initialRetryDelay` and doubles with every
  * failed attempt, up to `backoffLimit`. After a `TransactionAborted` whose cause is `AbortCause.Stale` the window is
  * capped at `staleBackoffLimit` instead: such an abort lost to a transaction that already committed, so a retry from
  * a fresh read usually succeeds and a long wait only leaves the writer idle. Contenders for one object that each
  * lose in turn (only one commits per round) would otherwise back off further with every loss, the last waiting up to
  * a minute after the others were done. Stale aborts still grow the window up to that cap, so an attempt that keeps
  * failing the same requirement (one built from a read it never refreshes) is not retried in a tight loop.
  *
  * @param timers where the retries are scheduled; None is the client's backgroundTaskManager. A test passes its own to
  *               fire retries without waiting out their real-time delay
  */
class ExponentialBackoffRetryStrategy(client: AspenClient, backoffLimit: Int = 60 * 1000, initialRetryDelay: Int = 16,
                                      timers: Option[BackgroundTaskManager] = None,
                                      staleBackoffLimit: Int = ExponentialBackoffRetryStrategy.DefaultStaleBackoffLimit)
  extends RetryStrategy {

  /** The window of the retry after `retryCount` failed attempts, the last of which failed with `cause` */
  private[client] def window(retryCount: Int, cause: Throwable): Int =
    val limit = cause match
      case TransactionAborted(_, AbortCause.Stale) => math.min(staleBackoffLimit, backoffLimit)
      case _ => backoffLimit
    var window = initialRetryDelay
    var countdown = retryCount
    while countdown > 0 && window < limit do
      window = window * 2
      countdown -= 1
    math.min(window, limit)

  /** The delay before the retry after `retryCount` failed attempts, the last of which failed with `cause`: random
    * within `window`
    */
  private[client] def backoff(retryCount: Int, cause: Throwable): Duration =
    Duration(ThreadLocalRandom.current().nextInt(window(retryCount, cause)), TimeUnit.MILLISECONDS)

  private def scheduler: BackgroundTaskManager = timers.getOrElse(client.backgroundTaskManager)

  private  var exit = false

  def shutdown(): Unit = synchronized { exit = true }

  def retryUntilSuccessful[T](attempt: => Future[T]): Future[T] =
    val p = Promise[T]()

    given ExecutionContext = client.clientContext

    def scheduleNextAttempt(retryCount: Int, cause: Throwable): Unit =
      scheduler.schedule(backoff(retryCount, cause)) {
        retry(retryCount + 1)
      }

    def retry(retryCount: Int): Unit =
      val shouldExit = synchronized { exit }

      if shouldExit then
        return

      def onFail(cause: Throwable): Unit =
        cause match
          case ExponentialBackoffRetryStrategy.NeverRetried(reason) => p.failure(reason)
          case _ => scheduleNextAttempt(retryCount, cause)

      try
        attempt onComplete {
          case Success(result) => p.success(result)

          case Failure(cause) => onFail(cause)
        }
      catch
        case cause: Throwable => onFail(cause)

    retry(1)

    p.future

  def retryUntilSuccessful[T](onAttemptFailure: Throwable => Future[Unit])(attempt: => Future[T]): Future[T] =
    val p = Promise[T]()

    given ExecutionContext = client.clientContext

    def scheduleNextAttempt(retryCount: Int, cause: Throwable): Unit =
      scheduler.schedule(backoff(retryCount, cause)) {
        retry(retryCount + 1)
      }

    def retry(retryCount: Int): Unit =
      val shouldExit = synchronized { exit }

      if shouldExit then
        return

      def onFail(cause: Throwable): Unit =
        cause match
          case ExponentialBackoffRetryStrategy.NeverRetried(reason) => p.failure(reason)
          case _ =>
            try
              onAttemptFailure(cause) onComplete {
                case Success(_) => scheduleNextAttempt(retryCount, cause)
                case Failure(StopRetrying(reason)) => p.failure(reason)
                case Failure(_) => scheduleNextAttempt(retryCount, cause)
              }
            catch
              case StopRetrying(reason) => p.failure(reason)
              case _: Throwable => scheduleNextAttempt(retryCount, cause)

      try
        attempt onComplete {
          case Success(result) => p.success(result)

          case Failure(cause) => onFail(cause)
        }
      catch
        case cause: Throwable => onFail(cause)

    retry(1)

    p.future
}

object ExponentialBackoffRetryStrategy:
  /** The cap of the retry window after a stale abort: a few round trips, enough for the winner's commit to apply */
  val DefaultStaleBackoffLimit: Int = 256

  /** Matches the errors that are never retried, giving the one to fail with: `StopRetrying`'s reason, or the error */
  private[client] object NeverRetried:
    def unapply(cause: Throwable): Option[Throwable] = cause match
      case StopRetrying(reason) => Some(reason)
      case _: UnpinnedTransaction | _: BlindKeyValueWrite | _: UnprovenCarriedRevision | _: RefcountSerialNotAdvanced |
           _: MultipleDurableServices => Some(cause)
      case _ => None

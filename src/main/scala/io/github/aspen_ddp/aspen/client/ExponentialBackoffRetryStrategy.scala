package io.github.aspen_ddp.aspen.client

import java.util.concurrent.{ThreadLocalRandom, TimeUnit}

import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager

/** `UnpinnedTransaction`, `BlindKeyValueWrite`, `UnprovenCarriedRevision` and `RefcountSerialNotAdvanced` are
  * programming errors that fail identically on every attempt, so
  * they are never retried
  *
  * @param timers where the retries are scheduled; None is the client's backgroundTaskManager. A test passes its own to
  *               fire retries without waiting out their real-time delay
  */
class ExponentialBackoffRetryStrategy(client: AspenClient, backoffLimit: Int = 60 * 1000, initialRetryDelay: Int = 16,
                                      timers: Option[BackgroundTaskManager] = None) extends RetryStrategy {

  private def scheduler: BackgroundTaskManager = timers.getOrElse(client.backgroundTaskManager)

  private  var exit = false

  def shutdown(): Unit = synchronized { exit = true }

  def retryUntilSuccessful[T](attempt: => Future[T]): Future[T] =
    val p = Promise[T]()

    given ExecutionContext = client.clientContext

    def scheduleNextAttempt(retryCount: Int): Unit =
      var window = initialRetryDelay

      var countdown = retryCount
      while countdown > 0 && window < backoffLimit do
        window = window * 2
        countdown -= 1

      if window > backoffLimit then
        window = backoffLimit

      val delay = ThreadLocalRandom.current().nextInt(window)

      scheduler.schedule(Duration(delay, TimeUnit.MILLISECONDS)) {
        retry(retryCount + 1)
      }

    def retry(retryCount: Int): Unit =
      val shouldExit = synchronized { exit }

      if shouldExit then
        return

      def onFail(cause: Throwable): Unit =
        cause match
          case StopRetrying(reason) => p.failure(reason)
          case e: UnpinnedTransaction => p.failure(e)
          case e: BlindKeyValueWrite => p.failure(e)
          case e: UnprovenCarriedRevision => p.failure(e)
          case e: RefcountSerialNotAdvanced => p.failure(e)
          case _ => scheduleNextAttempt(retryCount)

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

    def scheduleNextAttempt(retryCount: Int): Unit =
      var window = initialRetryDelay

      var countdown = retryCount
      while countdown > 0 && window < backoffLimit do
        window = window * 2
        countdown -= 1

      if window > backoffLimit then
        window = backoffLimit

      val delay = ThreadLocalRandom.current().nextInt(window)

      scheduler.schedule(Duration(delay, TimeUnit.MILLISECONDS)) {
        retry(retryCount + 1)
      }

    def retry(retryCount: Int): Unit =
      val shouldExit = synchronized { exit }

      if shouldExit then
        return

      def onFail(cause: Throwable): Unit =
        cause match
          case StopRetrying(reason) => p.failure(reason)
          case e: UnpinnedTransaction => p.failure(e)
          case e: BlindKeyValueWrite => p.failure(e)
          case e: UnprovenCarriedRevision => p.failure(e)
          case e: RefcountSerialNotAdvanced => p.failure(e)
          case _ =>
            try
              onAttemptFailure(cause) onComplete {
                case Success(_) => scheduleNextAttempt(retryCount)
                case Failure(StopRetrying(reason)) => p.failure(reason)
                case Failure(_) => scheduleNextAttempt(retryCount)
              }
            catch
              case StopRetrying(reason) => p.failure(reason)
              case cause: Throwable => scheduleNextAttempt(retryCount)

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

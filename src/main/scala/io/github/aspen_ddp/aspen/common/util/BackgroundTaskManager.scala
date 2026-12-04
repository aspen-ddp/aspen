package io.github.aspen_ddp.aspen.common.util

import java.util.concurrent.{ScheduledFuture, ThreadLocalRandom, TimeUnit}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}

/**
 * Spawns a background thread to use for scheduling the execution of the call by name
 * code blocks passed to the various scheduling methods. The ExecutionContext passed to
 * the constructor will be used for executing all of the scheduled functions. The
 * background thread is used purely for scheduling purposes.
 * 
 * Note that "Future.unit.map(_ => fn)" in the class implementation is used to pass the
 * call by name parameter to the given ExecutionContext.
 */
class BackgroundTaskManager(protected val executionContext: ExecutionContext) {
  import BackgroundTaskManager.*

  private  val sched = new java.util.concurrent.ScheduledThreadPoolExecutor(1, DaemonThreads.factory("aspen-bgtask"))
  private  val rand = new java.util.Random

  given ExecutionContext = executionContext

  /** Stops the timers: a task already scheduled but not yet due never runs (a shut-down owner runs no more scheduled
   *  work: a client torn down with its executor would otherwise have a missed-update mark fire into it), later
   *  schedules are dropped (ShutdownTask), and a task already running may finish within `gracefulShutdownDelay` */
  def shutdown(gracefulShutdownDelay: Duration): Boolean = {
    sched.setExecuteExistingDelayedTasksAfterShutdownPolicy(false)
    sched.setContinueExistingPeriodicTasksAfterShutdownPolicy(false)
    sched.shutdown()
    sched.awaitTermination(gracefulShutdownDelay.toMillis, TimeUnit.MILLISECONDS)
    sched.isTerminated
  }

  private case class BGTask[T](sf: ScheduledFuture[T]) extends ScheduledTask {
    override def cancel(): Unit = sf.cancel(false)
  }

  def schedule(delay: Duration)(fn: => Unit): ScheduledTask = synchronized {
    try
      BGTask(sched.schedule( () => Future.unit.map(_ => fn), delay.length, delay.unit))
    catch
      case _: java.util.concurrent.RejectedExecutionException => ShutdownTask
  }

  def scheduleRandomlyWithinWindow(window: Duration)(fn: => Unit): ScheduledTask = synchronized {
    val actualDelay = rand.nextLong(math.max(window.length, 1L))

    try
      BGTask(sched.schedule(() => Future.unit.map(_ => fn), actualDelay, window.unit))
    catch
      case _: java.util.concurrent.RejectedExecutionException => ShutdownTask
  }

  /** initialDelay uses the same units as the period
    *
    * @param callNow Defaults to false. If true, the function will be executed immediately otherwise it waits for the polling period to elapse
    */
  def schedulePeriodic(period: Duration, callNow: Boolean=false)(fn: => Unit): ScheduledTask = synchronized {
    val initialDelay = if (callNow) 0L else period.length
    try
      BGTask(sched.scheduleAtFixedRate(() => Future.unit.map(_ => fn), initialDelay, period.length, period.unit))
    catch
      case _: java.util.concurrent.RejectedExecutionException => ShutdownTask
  }

  /** Schedules a periodic polling task where only one invocation of the supplied
    * Future-returning function runs at a time. If a prior invocation's Future is still
    * outstanding when the period elapses, that tick is ignored. Combines schedulePeriodic
    * with boundedSingleFlight to prevent polling operations from piling up during
    * extended offline periods.
    *
    * @param name       identifies this task in stall reports. It is logged with no other
    *                   context, so make it name the poll rather than the module: an operator
    *                   reading "POLLING TASK STALLED: store-usage-update" should know what
    *                   stopped without grepping.
    * @param callNow    Defaults to false. If true, the function is executed immediately,
    *                   otherwise it waits for the polling period to elapse.
    * @param stallAfter how long a single invocation may stay outstanding before it is
    *                   reported as stalled. Set it well above the slowest legitimate run,
    *                   not just above the period -- a report is an operator's cue that
    *                   something is wrong, so it must not fire for merely slow work.
    * @param maxInFlight see boundedSingleFlight. Leave at 1 unless duplicate concurrent
    *                   invocations of `fn` are harmless.
    */
  def scheduleNonConcurrentPollingTask[T](name: String,
                                          period: Duration,
                                          callNow: Boolean = false,
                                          stallAfter: FiniteDuration = DefaultStallAfter,
                                          maxInFlight: Int = 1)
                                         (fn: => Future[T]): ScheduledTask = synchronized {
    val execute = boundedSingleFlight(name, stallAfter, maxInFlight)(fn)
    schedulePeriodic(period, callNow) { execute() }
  }

  def retryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)(fn: => Boolean): ScheduledTask = {
    RetryWithExponentialBackoff(tryNow, initialDelay, maxDelay)(fn)
  }

  /** Continually retries the function until it returns true */
  protected case class RetryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)(fn: => Boolean) extends ScheduledTask {
    private var task: Option[ScheduledTask] = None
    private var backoffDelay = initialDelay
    private var cancelled = false

    if (tryNow)
      Future.unit.map(_ => attempt())
    else
      reschedule(false)

    /** Runs `fn` without this object's lock. `fn` takes its caller's locks, and the caller may hold those while calling
      * cancel: a read driver does both, so holding the lock here deadlocks the two threads
      */
    private def attempt(): Unit =
      if !synchronized(cancelled) && !fn then
        reschedule(true)

    override def cancel(): Unit = synchronized {
      cancelled = true
      task.foreach(_.cancel())
      task = None
    }

    private def reschedule(backoff: Boolean): Unit = synchronized {
      if cancelled then return

      val thisDelay = if (backoff) {
        backoffDelay = backoffDelay * 2
        if (backoffDelay > maxDelay)
          backoffDelay = maxDelay

        Duration(ThreadLocalRandom.current().nextInt(0, backoffDelay.toMillis.toInt), MILLISECONDS)
      }
      else
        backoffDelay

      task = Some(schedule(thisDelay) { attempt() })
    }
  }
}

object BackgroundTaskManager:

  trait ScheduledTask:
    def cancel(): Unit

  // Sentinel for "no task scheduled yet". cancel() is a no-op.
  object NoTask extends ScheduledTask:
    def cancel(): Unit = ()

  // Not much we can do if the scheduler has been shut down. Most likely the client
  // has been shut down and background finalization tasks are continuing to retry.
  // This object will be returned by the schedule* methods which should allow for
  // a clean shutdown
  object ShutdownTask extends ScheduledTask:
    def cancel(): Unit = ()

  // We'll ust the global execution context as the argument to the base class since
  // we have to provide something. It'll never be used though due to the overridden
  // methods doing nothing
  object NoBackgroundTaskManager extends BackgroundTaskManager(scala.concurrent.ExecutionContext.Implicits.global):

    override def shutdown(gracefulShutdownDelay: Duration): Boolean = true

    override def schedule(delay: Duration)(fn: => Unit): ScheduledTask = ShutdownTask

    override def scheduleRandomlyWithinWindow(window: Duration)(fn: => Unit): ScheduledTask = ShutdownTask

    override def schedulePeriodic(period: Duration, callNow: Boolean)(fn: => Unit): ScheduledTask = ShutdownTask

    override def scheduleNonConcurrentPollingTask[T](name: String,
                                                     period: Duration,
                                                     callNow: Boolean,
                                                     stallAfter: FiniteDuration,
                                                     maxInFlight: Int)
                                                    (fn: => Future[T]): ScheduledTask = ShutdownTask

    override def retryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)(fn: => Boolean): ScheduledTask = ShutdownTask
  

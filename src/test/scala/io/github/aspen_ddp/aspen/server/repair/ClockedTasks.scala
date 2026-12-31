package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager

import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.{Duration, FiniteDuration}

/** Timers that go by a clock only the test moves. Periodic tasks never run */
class ClockedTasks extends BackgroundTaskManager(ExecutionContext.parasitic):
  private final class Task(val due: Long, val delay: Duration, val fn: () => Unit)

  private val millis = AtomicLong(1_000_000L)
  private var tasks: Vector[Task] = Vector()

  def now: Long = millis.get

  override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask = synchronized:
    val task = Task(now + delay.toMillis, delay, () => fn)
    tasks = tasks :+ task
    () => synchronized { tasks = tasks.filterNot(_ eq task) }

  override def schedulePeriodic(period: Duration, callNow: Boolean)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
    BackgroundTaskManager.NoTask

  /** The delays of the tasks still to run */
  def pending: Vector[Duration] = synchronized(tasks.map(_.delay))

  private def take(which: Task => Boolean): Option[Task] = synchronized:
    val next = tasks.filter(which).minByOption(_.due)
    next.foreach(task => tasks = tasks.filterNot(_ eq task))
    next

  /** Moves the clock on by `by`, running each task when it is due */
  def advance(by: FiniteDuration): Unit =
    val until = now + by.toMillis
    Iterator.continually(take(_.due <= until)).takeWhile(_.isDefined).flatten.foreach: task =>
      millis.set(math.max(now, task.due))
      task.fn()
    millis.set(until)

  /** Moves the clock on by `by` without running what is due */
  def skip(by: FiniteDuration): Unit = millis.addAndGet(by.toMillis)

  /** Runs the task due next without moving the clock: a timer that fires early */
  def fireEarly(): Unit = take(_ => true).foreach(_.fn())

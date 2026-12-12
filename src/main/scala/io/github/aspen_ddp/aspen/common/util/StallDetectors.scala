package io.github.aspen_ddp.aspen.common.util

import io.github.aspen_ddp.aspen.common.util.{DaemonThreads, SlowOpPolicy}
import scribe.Logging

import java.lang.management.ManagementFactory
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicBoolean

/** Pure logic of a periodic timer's lateness check. A timer that wakes much later than expected points at a JVM
  * pause (GC, safepoint) or an overloaded scheduler. Used by one thread.
  *
  * @param periodNanos   the timer's period
  * @param reportAtNanos the lateness at or above which a wake is reported
  */
final class PauseMonitor(periodNanos: Long, reportAtNanos: Long):
  /** A report if the wake came `reportAtNanos` or more after it was expected */
  def observe(expectedWake: Long, actualWake: Long): Option[String] =
    val overshoot = actualWake - expectedWake
    if overshoot >= reportAtNanos then
      Some(s"JVM pause, timer overshoot ${overshoot / 1_000_000L}ms (period ${periodNanos / 1_000_000L}ms)")
    else
      None

/** Measures how long a task waits in `executor`'s queue. `probe` is called periodically from any thread and the
  * submitted runnable only reads the clock and maybe logs, so it is safe on any executor, a store's included.
  */
final class ExecutorLagProbe(name: String,
                             executor: Executor,
                             reportAtNanos: Long,
                             minGapNanos: Long,
                             nanoClock: () => Long = System.nanoTime) extends Logging:
  private var lastReport: Long = 0L
  private var reported = false

  /** A shut-down executor (a network's event loop, a store's mailbox) rejects the probe, which is then skipped */
  def probe(): Unit =
    val queuedAt = nanoClock()
    try executor.execute(() => record(queuedAt, nanoClock()).foreach(line => logger.warn(line)))
    catch case _: java.util.concurrent.RejectedExecutionException => ()

  /** A report if the delay is at least the bound and none was reported within `minGapNanos`. Synchronized as the
    * executor's thread calls it
    */
  def record(queuedAt: Long, ranAt: Long): Option[String] = synchronized:
    val delay = ranAt - queuedAt
    if delay < reportAtNanos || (reported && ranAt - lastReport < minGapNanos) then
      None
    else
      reported = true
      lastReport = ranAt
      Some(s"$name queue delay ${delay / 1_000_000L}ms")

/** The lag probes of a changing set of executors (a host's control thread and its loaded stores). `tick` reconciles
  * the set with the executors now present, then probes each. An executor replaced under the same name (a store
  * reloaded onto a new mailbox) gets a fresh probe, a departed one's probe is dropped, and an unchanged one keeps its
  * probe so its report-gap state survives. Used by one thread.
  *
  * @param newProbe builds the probe for a name and executor
  */
final class ExecutorLagProbes(newProbe: (String, Executor) => ExecutorLagProbe):
  private var probes = Map.empty[String, (AnyRef, ExecutorLagProbe)]

  /** `current` is each executor's name, identity token (compared with `eq`) and executor */
  def tick(current: Seq[(String, AnyRef, Executor)]): Unit =
    probes = current.map: (name, token, executor) =>
      name -> (probes.get(name) match
        case Some(existing @ (t, _)) if t eq token => existing
        case _ => (token, newProbe(name, executor)))
    .toMap
    probes.values.foreach((_, probe) => probe.probe())

  private[util] def size: Int = probes.size

object ExecutorLagProbe:
  val MinGapNanos: Long = 5_000_000_000L

  def forPolicy(name: String, executor: Executor, policy: SlowOpPolicy): ExecutorLagProbe =
    new ExecutorLagProbe(name, executor, policy.lagReportAt.toNanos, MinGapNanos)

/** One daemon thread per JVM that sleeps in 50 ms steps and reports oversleeps of `policy.pauseReportAt` or more, at
  * most one line per `MinGapMillis` with the count of those held back
  */
object PauseDetector extends Logging:
  val PeriodNanos: Long = 50_000_000L
  val MinGapMillis: Long = 5_000L
  private val started = new AtomicBoolean(false)

  /** The line to log for a wake at `actualWake`, if it overshot and `limit` lets it through, with the count held back */
  private[util] def report(monitor: PauseMonitor, limit: LogRateLimit, expectedWake: Long,
                           actualWake: Long): Option[String] =
    monitor.observe(expectedWake, actualWake).flatMap(line => limit.admit().map(held => line + LogRateLimit.heldText(held)))

  def ensureStarted(policy: SlowOpPolicy): Unit =
    if policy.enabled && started.compareAndSet(false, true) then
      val monitor = new PauseMonitor(PeriodNanos, policy.pauseReportAt.toNanos)
      val limit = new LogRateLimit(MinGapMillis)
      val t = DaemonThreads.thread("aspen-pause-detector"):
        var expected = System.nanoTime() + PeriodNanos
        while true do
          Thread.sleep(PeriodNanos / 1_000_000L)
          val now = System.nanoTime()
          report(monitor, limit, expected, now).foreach(line => logger.warn(line))
          expected = now + PeriodNanos
      t.start()

/** Logs the JVM's garbage collections that took `policy.pauseReportAt` or longer */
object GcPauseListener extends Logging:
  private val installed = new AtomicBoolean(false)

  def ensureInstalled(policy: SlowOpPolicy): Unit =
    if policy.enabled && installed.compareAndSet(false, true) then
      import javax.management.NotificationEmitter
      import javax.management.openmbean.CompositeData
      import com.sun.management.GarbageCollectionNotificationInfo
      val bound = policy.pauseReportAt.toMillis
      ManagementFactory.getGarbageCollectorMXBeans.forEach:
        // ZGC and Shenandoah "Cycles" beans report concurrent cycle lengths, not pauses
        case e: NotificationEmitter if !e.asInstanceOf[java.lang.management.GarbageCollectorMXBean].getName.endsWith("Cycles") =>
          e.addNotificationListener((n, _) =>
            if n.getType == GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION then
              val info = GarbageCollectionNotificationInfo.from(n.getUserData.asInstanceOf[CompositeData])
              val ms = info.getGcInfo.getDuration
              if ms >= bound then
                logger.warn(s"GC pause: ${info.getGcName} (${info.getGcAction}, ${info.getGcCause}) took ${ms}ms"),
            null, null)
        case _ => ()

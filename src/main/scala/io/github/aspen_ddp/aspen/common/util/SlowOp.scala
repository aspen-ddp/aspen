package io.github.aspen_ddp.aspen.common.util

import scala.concurrent.duration.*

/** Tunes the reporting of operations (reads, transactions, drivers) that have been unfinished for too long.
  *
  * @param enabled       false turns slow-operation reporting off
  * @param threshold     age at which an unfinished operation is first reported
  * @param maxRepeat     longest gap between repeat reports of the same operation
  * @param maxDetailed   most operations described in detail per report. The rest are summarized in one line
  * @param pauseReportAt scheduler pause length above which the pause is itself reported
  * @param lagReportAt   executor queue lag above which the lag is itself reported
  */
final case class SlowOpPolicy(enabled: Boolean = true,
                              threshold: FiniteDuration = FiniteDuration(1, SECONDS),
                              maxRepeat: FiniteDuration = FiniteDuration(30, SECONDS),
                              maxDetailed: Int = 5,
                              pauseReportAt: FiniteDuration = FiniteDuration(200, MILLISECONDS),
                              lagReportAt: FiniteDuration = FiniteDuration(100, MILLISECONDS)):

  /** How often to sweep for slow operations: a quarter of the threshold, clamped to [100 ms, 1 s] */
  def sweepPeriod: FiniteDuration =
    val quarter = threshold.toNanos / 4
    FiniteDuration(math.max(100_000_000L, math.min(1_000_000_000L, quarter)), NANOSECONDS)

object SlowOpPolicy:
  val Default: SlowOpPolicy = SlowOpPolicy()
  val Disabled: SlowOpPolicy = Default.copy(enabled = false)

object SlowOp:
  /** Marks a milestone that has not happened. 0 and negative nanoTime values are real times */
  val Unset: Long = Long.MinValue

  /** "label 12ms, label 950ms, ..." from successive set marks. Unset marks are skipped and each duration is measured
    * from the previous set mark (or `start`)
    */
  def phases(start: Long, marks: Seq[(String, Long)]): String =
    var prev = start
    val parts = marks.flatMap: (label, at) =>
      if at == Unset then None
      else
        val ms = (at - prev) / 1_000_000L
        prev = at
        Some(s"$label ${ms}ms")
    parts.mkString(", ")

/** Owner-thread backoff: due at the threshold, then after gaps of threshold, 2x, 4x ... capped at maxRepeat. Not
  * thread-safe: each owner holds one and calls it from its own thread
  */
final class SlowOpThrottle(startNanos: Long):
  private var lastReport: Option[Long] = None
  private var gap: Long = 0L

  /** Whether to report now. A true answer counts as a report */
  def due(policy: SlowOpPolicy, now: Long): Boolean =
    if !policy.enabled then false
    else
      val isDue = lastReport match
        case None => now - startNanos >= policy.threshold.toNanos
        case Some(last) => now - last >= gap
      if isDue then
        gap = if lastReport.isEmpty then policy.threshold.toNanos else math.min(gap * 2, policy.maxRepeat.toNanos)
        lastReport = Some(now)
      isDue

  /** True once a report has been made */
  def reported: Boolean = lastReport.isDefined

object SlowOpReport:
  /** One slow operation: its age and a deferred rendering, None if it should not be reported after all */
  final case class Candidate(ageNanos: Long, render: () => Option[String])

  /** Oldest first: up to maxDetailed rendered lines (render returning None is skipped), then one
    * "and N more slow <kind>, oldest <ms>ms" line counting the rest, whose oldest is the oldest not shown in detail.
    * Empty input gives Nil
    */
  def lines(policy: SlowOpPolicy, kind: String, candidates: Seq[Candidate]): List[String] =
    val sorted = candidates.sortBy(c => -c.ageNanos).iterator
    val detailed = List.newBuilder[String]
    var shown = 0
    while shown < policy.maxDetailed && sorted.hasNext do
      sorted.next().render().foreach: line =>
        detailed += line
        shown += 1
    val rest = sorted.toList
    val summary = rest.headOption.map: oldest =>
      s"and ${rest.size} more slow $kind, oldest ${oldest.ageNanos / 1_000_000L}ms"
    detailed.result() ++ summary.toList

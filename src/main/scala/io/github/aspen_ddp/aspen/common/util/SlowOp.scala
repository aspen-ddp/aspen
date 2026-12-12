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

  /** "label 12ms, label 950ms, ..." from the set marks in time order (unset marks are dropped; marks set at the same
    * time keep their given order). Each duration is measured from the previous mark, the first from `start`, so marks
    * reached out of their usual order (a vote before the client's prepare, an apply after the backend's commit) never
    * give a negative or misattributed duration
    */
  def phases(start: Long, marks: Seq[(String, Long)]): String =
    var prev = start
    marks.filter(_._2 != Unset).sortBy(_._2).map: (label, at) =>
      val ms = (at - prev) / 1_000_000L
      prev = at
      s"$label ${ms}ms"
    .mkString(", ")

  /** How long a summary of one kind waits before the next: it carries the latest count, so nothing is lost */
  val SummaryEveryNanos: Long = 10_000_000_000L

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

/** The slow-operation report of one kind for one owner (a client's transactions or reads; a store's transactions,
  * drivers or parked reads). Each pass logs at most `policy.maxDetailed` detailed lines, oldest first, then one
  * summary of the rest, at most once per `SlowOp.SummaryEveryNanos`. Owner-thread only
  *
  * @param kind what the summary calls the operations, e.g. "transactions on store S"
  */
final class SlowOpReport(kind: String):
  private var lastSummary: Long = SlowOp.Unset

  /** Oldest first: up to maxDetailed rendered lines (render returning None, a candidate not due, is not shown), then
    * "and N more slow <kind>, oldest <ms>ms" if any candidate was not shown and no summary was given in the last
    * `SlowOp.SummaryEveryNanos`. N counts every candidate not shown in detail this pass, and oldest is the oldest of
    * them. `candidates` must hold every operation of the kind past the threshold
    */
  def lines(policy: SlowOpPolicy, candidates: Seq[SlowOpReport.Candidate], now: Long): List[String] =
    val sorted = candidates.sortBy(c => -c.ageNanos).iterator
    val detailed = List.newBuilder[String]
    var shown = 0
    var oldestNotShown = SlowOp.Unset
    while shown < policy.maxDetailed && sorted.hasNext do
      val c = sorted.next()
      c.render() match
        case Some(line) =>
          detailed += line
          shown += 1
        case None =>
          if oldestNotShown == SlowOp.Unset then oldestNotShown = c.ageNanos
    if sorted.hasNext && oldestNotShown == SlowOp.Unset then oldestNotShown = sorted.next().ageNanos
    val notShown = candidates.size - shown
    val summaryDue = notShown > 0 && (lastSummary == SlowOp.Unset || now - lastSummary >= SlowOp.SummaryEveryNanos)
    if summaryDue then
      lastSummary = now
      detailed += s"and $notShown more slow $kind, oldest ${oldestNotShown / 1_000_000L}ms"
    detailed.result()

object SlowOpReport:
  /** One slow operation: its age and a deferred rendering, None if it should not be reported now */
  final case class Candidate(ageNanos: Long, render: () => Option[String])

/** Caps the "completed slowly" and late-message lines of one owner (a client, or a store) at `policy.maxDetailed` per
  * period (a client sweep, a store heartbeat), so a stall that clears at once does not log one line per operation.
  * The lines held back are counted, and the owner's next summary (`newPeriod`) reports them. Touched only by
  * operations already proven slow, never on the fast path. Thread-safe: client drivers call it under their own locks
  *
  * @param what what the summary calls the held-back lines, e.g. "slow completions on store S"
  */
final class SlowCompletionLimit(policy: SlowOpPolicy, what: String):
  private var admitted: Int = 0
  private var held: Long = 0L
  private var lastSummary: Long = SlowOp.Unset

  /** Whether to log one more line in this period. False counts it as held back */
  def admit(): Boolean = synchronized:
    if admitted < policy.maxDetailed then
      admitted += 1
      true
    else
      held += 1
      false

  /** Starts the next period. Returns "and N more <what> not shown" if lines were held back and no such summary was
    * given in the last `SlowOp.SummaryEveryNanos`; the count carries over until one is
    */
  def newPeriod(now: Long): Option[String] = synchronized:
    admitted = 0
    if held > 0 && (lastSummary == SlowOp.Unset || now - lastSummary >= SlowOp.SummaryEveryNanos) then
      lastSummary = now
      val n = held
      held = 0
      Some(s"and $n more $what not shown")
    else
      None

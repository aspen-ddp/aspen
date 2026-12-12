package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.internal.read.ReadDriver
import io.github.aspen_ddp.aspen.client.internal.transaction.ClientTransactionDriver
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowCompletionLimit, SlowOpPolicy, SlowOpReport}
import scribe.Logging

/** Periodically reports the client's reads and transactions that have been unfinished longer than the policy's
  * threshold. The in-flight collections are copies, taken under their managers' locks and released before the sweeper
  * reads any driver, so the sweeper never holds a manager lock while it takes a driver's. Each sweep also starts a new
  * period of `completions`, the cap on the client's "completed slowly" lines, and reports the ones it held back
  */
final class SlowOpSweeper(policy: SlowOpPolicy,
                          reads: () => Iterable[ReadDriver],
                          txs: () => Iterable[ClientTransactionDriver],
                          completions: SlowCompletionLimit,
                          nanoClock: () => Long = System.nanoTime) extends Logging:
  private val txReport = new SlowOpReport("transactions")
  private val readReport = new SlowOpReport("reads")

  /** The operations at least `threshold` old: an operation younger than that costs only its age check */
  private def candidates[D](ds: Iterable[D], threshold: Long, now: Long)(age: D => Long)
                           (snapshot: D => Option[String]): List[SlowOpReport.Candidate] =
    val b = List.newBuilder[SlowOpReport.Candidate]
    ds.foreach: d =>
      val a = age(d)
      if a >= threshold then b += SlowOpReport.Candidate(a, () => snapshot(d))
    b.result()

  /** The report lines due now: transactions first, then reads, each oldest first and capped by the policy, then the
    * count of completion lines held back, if due
    */
  def sweep(): List[String] =
    val now = nanoClock()
    val threshold = policy.threshold.toNanos
    val txLines = txReport.lines(policy,
      candidates(txs(), threshold, now)(_.ageNanos(now))(_.slowSnapshot(now)), now)
    val readLines = readReport.lines(policy,
      candidates(reads(), threshold, now)(_.ageNanos(now))(_.slowSnapshot(now)), now)
    txLines ++ readLines ++ completions.newPeriod(now).toList

  /** Sweeps every `policy.sweepPeriod`, logging each line at warn. A disabled policy schedules nothing */
  def start(btm: BackgroundTaskManager): BackgroundTaskManager.ScheduledTask =
    if !policy.enabled then BackgroundTaskManager.NoTask
    else
      btm.schedulePeriodic(policy.sweepPeriod):
        try sweep().foreach(line => logger.warn(line))
        catch case e: Exception => logger.error("Slow-operation sweep failed", e)

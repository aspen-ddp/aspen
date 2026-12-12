package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.internal.read.ReadDriver
import io.github.aspen_ddp.aspen.client.internal.transaction.ClientTransactionDriver
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy, SlowOpReport}
import scribe.Logging

/** Periodically reports the client's reads and transactions that have been unfinished longer than the policy's
  * threshold. The in-flight collections are copies, taken under their managers' locks and released before the sweeper
  * reads any driver, so the sweeper never holds a manager lock while it takes a driver's
  */
final class SlowOpSweeper(policy: SlowOpPolicy,
                          reads: () => Iterable[ReadDriver],
                          txs: () => Iterable[ClientTransactionDriver],
                          nanoClock: () => Long = System.nanoTime) extends Logging:

  /** The report lines due now: transactions first, then reads, each oldest first and capped by the policy */
  def sweep(): List[String] =
    val now = nanoClock()
    val threshold = policy.threshold.toNanos
    val txLines = SlowOpReport.lines(policy, "transactions",
      txs().iterator.map(d => SlowOpReport.Candidate(d.ageNanos(now), () => d.slowSnapshot(now)))
        .filter(_.ageNanos >= threshold).toSeq)
    val readLines = SlowOpReport.lines(policy, "reads",
      reads().iterator.map(d => SlowOpReport.Candidate(d.ageNanos(now), () => d.slowSnapshot(now)))
        .filter(_.ageNanos >= threshold).toSeq)
    txLines ++ readLines

  /** Sweeps every `policy.sweepPeriod`, logging each line at warn. A disabled policy schedules nothing */
  def start(btm: BackgroundTaskManager): BackgroundTaskManager.ScheduledTask =
    if !policy.enabled then BackgroundTaskManager.NoTask
    else
      btm.schedulePeriodic(policy.sweepPeriod):
        try sweep().foreach(line => logger.warn(line))
        catch case e: Exception => logger.error("Slow-operation sweep failed", e)

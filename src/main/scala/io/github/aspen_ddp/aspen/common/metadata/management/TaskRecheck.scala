package io.github.aspen_ddp.aspen.common.metadata.management

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}

/** When a task that polls looks again, if it has reason to look sooner than its poll */
private[common] object TaskRecheck:

  /** How soon a task looks again after a message. Its first look may come before the stores have applied the change it
    * was told of, or be dropped because a pass was already running.
    *
    * Also how often a task repeats a start refused with `StartResult.CatchingUp`, which asks again whether the pool's
    * other stores are swept. So it must stay well below the 2 minutes for which a completed sweep counts
    * (`RepairService.SweptFor`), and the 5 minutes after which a request that nobody repeats is dropped
    * (`RequestedSweeps.AbandonedAfter`)
    */
  val DefaultPeriod: FiniteDuration = 5.seconds

  /** The time until that look */
  def soon(recheckPeriod: Duration, pollPeriod: Duration): Duration =
    if recheckPeriod < pollPeriod then recheckPeriod else pollPeriod

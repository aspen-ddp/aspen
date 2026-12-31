package io.github.aspen_ddp.aspen.common.metadata.management

import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}

/** When a task that polls looks again, if it has reason to look sooner than its poll */
private[management] object TaskRecheck:

  /** How soon a task looks again after a message. Its first look may come before the stores have applied the change it
    * was told of, or be dropped because a pass was already running
    */
  val DefaultPeriod: FiniteDuration = 5.seconds

  /** The time until that look */
  def soon(recheckPeriod: Duration, pollPeriod: Duration): Duration =
    if recheckPeriod < pollPeriod then recheckPeriod else pollPeriod

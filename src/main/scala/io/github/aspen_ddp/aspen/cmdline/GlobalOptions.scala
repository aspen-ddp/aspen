package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.common.util.SlowOpPolicy

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.Try

/** Options accepted by every command, anywhere on the command line. See `extract` */
final case class GlobalOptions(log: LogSettings = LogSettings.Default,
                               slowOps: SlowOpPolicy = SlowOpPolicy.Default)

object GlobalOptions:
  /** The options of this process's command line, set by `CommandLineProgram.execute` before the command runs */
  @volatile var current: GlobalOptions = GlobalOptions()

  val LogLevelFlag = "--log-level"
  val SlowOpThresholdFlag = "--slow-op-threshold"
  val NoSlowOpReportsFlag = "--no-slow-op-reports"

  /** Help lines for the flags, without indentation */
  val helpLines: List[(String, String)] = List(
    (s"$LogLevelFlag=[<package>=]<level>", "Log level (trace, debug, info, warn, error), default info. Repeatable"),
    (s"$SlowOpThresholdFlag=<duration>", "Age at which an unfinished operation is reported, e.g. 250ms or 2s"),
    (NoSlowOpReportsFlag, "Turns off reports of slow operations"))

  /** Removes the global flags from `args`, wherever they appear, and returns them with the remaining arguments */
  def extract(args: Seq[String]): Either[String, (GlobalOptions, Seq[String])] =
    val logSpecs = Seq.newBuilder[String]
    val rest = Seq.newBuilder[String]
    var threshold: Either[String, Option[FiniteDuration]] = Right(None)
    var noReports = false
    args.foreach: arg =>
      if arg.startsWith(s"$LogLevelFlag=") then logSpecs += arg.stripPrefix(s"$LogLevelFlag=")
      else if arg.startsWith(s"$SlowOpThresholdFlag=") then
        threshold = parseThreshold(arg.stripPrefix(s"$SlowOpThresholdFlag=")).map(Some(_))
      else if arg == NoSlowOpReportsFlag then noReports = true
      else rest += arg
    for
      log <- LogSettings.parse(logSpecs.result()).left.map(e => s"$LogLevelFlag: $e")
      th <- threshold
    yield
      val base = th.fold(SlowOpPolicy.Default)(d => SlowOpPolicy.Default.copy(threshold = d))
      (GlobalOptions(log, if noReports then base.copy(enabled = false) else base), rest.result())

  private def parseThreshold(text: String): Either[String, FiniteDuration] =
    Try(Duration(text)).toOption match
      case Some(d: FiniteDuration) if d.length > 0 => Right(d)
      case _ => Left(s"$SlowOpThresholdFlag: '$text' is not a positive duration such as 250ms or 2s")

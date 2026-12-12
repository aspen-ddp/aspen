package io.github.aspen_ddp.aspen.cmdline

import scribe.handler.LogHandler

/** Log verbosity: a default level plus per-package overrides, which may be above or below the default.
  *
  * @param default   minimum level for every logger without an override
  * @param overrides package (or class) name prefix to the minimum level for the loggers under it
  */
final case class LogSettings(default: scribe.Level, overrides: Map[String, scribe.Level])

object LogSettings:
  val Default: LogSettings = LogSettings(scribe.Level.Info, Map())

  /** Parses the values of repeated `--log-level` flags: `<LEVEL>` sets the default and `<package>=<LEVEL>` adds an
    * override. The last default wins.
    */
  def parse(specs: Seq[String]): Either[String, LogSettings] =
    specs.foldLeft[Either[String, LogSettings]](Right(Default)): (acc, spec) =>
      acc.flatMap: settings =>
        spec.split("=", 2) match
          case Array(name) =>
            levelNamed(name).map(l => settings.copy(default = l))
          case Array(pkg, name) if pkg.nonEmpty =>
            levelNamed(name).map(l => settings.copy(overrides = settings.overrides.updated(pkg, l)))
          case _ => Left(s"invalid log level spec '$spec'")

  private def levelNamed(name: String): Either[String, scribe.Level] =
    scribe.Level.get(name).toRight(s"unknown log level '$name'")

  /** Sends the root logger's output to the terminal and, when given, `extra`, filtered per `settings` */
  def apply(settings: LogSettings, extra: Option[scribe.writer.Writer]): Unit =
    val terminal = LogHandler(formatter = CommandSupport.logFormat)
    val handlers = terminal :: extra.map(w => LogHandler(formatter = CommandSupport.logFormat, writer = w)).toList
    install(None, settings, handlers.map(h => h: LogHandler))

  /** Applies `settings` to the logger named `rootName` (the root logger when None), sending its output to `handlers`.
    *
    * scribe drops a record at the first logger on its path (class, then enclosing packages, then root) whose level
    * filter rejects it, and does so before the message is evaluated. A level filter on the root therefore cannot be
    * undercut by a package logger beneath it, so each override logger is detached from its parents and given its own
    * level filter and handlers. The default level stays on the root, where a rejected line costs no message
    * evaluation. `rootName` exists so tests can exercise this on a private logger, never the shared root.
    */
  private[cmdline] def install(rootName: Option[String], settings: LogSettings, handlers: List[LogHandler]): Unit =
    val base = rootName.fold(scribe.Logger.root)(scribe.Logger(_))
    handlers.foldLeft(base.clearHandlers().withMinimumLevel(settings.default))(_.withHandler(_)).replace()
    settings.overrides.foreach: (pkg, level) =>
      handlers.foldLeft(scribe.Logger(pkg).clearHandlers().withMinimumLevel(level).orphan())(_.withHandler(_))
        .replace()

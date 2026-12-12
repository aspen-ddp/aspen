package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.LogCapture
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scribe.output.LogOutput
import scribe.output.format.OutputFormat
import scribe.writer.Writer
import scribe.{Level, LogRecord}

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

class LogSettingsSuite extends AnyFunSuite with Matchers:

  private class Collect extends Writer:
    val lines = ConcurrentLinkedQueue[String]()
    def write(record: LogRecord, output: LogOutput, outputFormat: OutputFormat): Unit =
      lines.add(record.messages.map(_.logOutput.plainText).mkString)

  private def handler(c: Collect): scribe.handler.LogHandler =
    scribe.handler.LogHandler(writer = c, formatter = scribe.format.Formatter.simple)

  test("parse default and package overrides"):
    LogSettings.parse(Seq("debug", "io.github.aspen_ddp.aspen.client.internal.read=trace")) shouldBe
      Right(LogSettings(Level.Debug, Map("io.github.aspen_ddp.aspen.client.internal.read" -> Level.Trace)))

  test("parse with no specs is the default"):
    LogSettings.parse(Nil) shouldBe Right(LogSettings.Default)
    LogSettings.Default shouldBe LogSettings(Level.Info, Map())

  test("parse rejects an unknown level"):
    LogSettings.parse(Seq("chatty")).isLeft shouldBe true
    LogSettings.parse(Seq("a.b=chatty")).isLeft shouldBe true

  test("an override lets trace through for its package only, and disabled lines are not evaluated"):
    val base = "io.github.aspen_ddp.aspen.cmdline.logsettings.base"
    val over = s"$base.over"
    val c = Collect()
    // Named, test-only loggers only: the root logger is shared by every suite in this JVM
    LogCapture.synchronized:
      LogSettings.install(Some(base), LogSettings(Level.Info, Map(over -> Level.Trace)), List(handler(c)))
    var evaluated = 0
    def msg(s: String): String =
      evaluated += 1
      s
    scribe.Logger(s"$over.Inside").trace(msg("inside-trace"))
    scribe.Logger(s"$base.other.Outside").trace(msg("outside-trace"))
    scribe.Logger(s"$base.other.Outside").debug(msg("outside-debug"))
    evaluated shouldBe 1
    c.lines.asScala.toList shouldBe List("inside-trace")
    scribe.Logger(s"$base.other.Outside").info("outside-info")
    c.lines.asScala.toList shouldBe List("inside-trace", "outside-info")

  test("an override above the default silences lower levels for its package only"):
    val base = "io.github.aspen_ddp.aspen.cmdline.logsettings.base2"
    val quiet = s"$base.quiet"
    val c = Collect()
    LogCapture.synchronized:
      LogSettings.install(Some(base), LogSettings(Level.Debug, Map(quiet -> Level.Warn)), List(handler(c)))
    scribe.Logger(s"$quiet.A").info("quiet-info")
    scribe.Logger(s"$quiet.A").warn("quiet-warn")
    scribe.Logger(s"$base.B").debug("loud-debug")
    c.lines.asScala.toList shouldBe List("quiet-warn", "loud-debug")

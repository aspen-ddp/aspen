package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.common.util.SlowOpPolicy
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

class GlobalOptionsSuite extends AnyFunSuite with Matchers:

  test("extract removes global flags wherever they appear"):
    GlobalOptions.extract(Seq("host", "--log-level=debug", "/dir", "--slow-op-threshold=250ms")) shouldBe
      Right((GlobalOptions(LogSettings(scribe.Level.Debug, Map()), SlowOpPolicy.Default.copy(threshold = 250.millis)),
        Seq("host", "/dir")))

  test("extract with no global flags returns the defaults and the args unchanged"):
    GlobalOptions.extract(Seq("host", "/dir")) shouldBe Right((GlobalOptions(), Seq("host", "/dir")))

  test("--log-level is repeatable with package overrides"):
    GlobalOptions.extract(Seq("--log-level=warn", "--log-level=a.b=trace", "x")) shouldBe
      Right((GlobalOptions(LogSettings(scribe.Level.Warn, Map("a.b" -> scribe.Level.Trace))), Seq("x")))

  test("--no-slow-op-reports disables the policy"):
    GlobalOptions.extract(Seq("--no-slow-op-reports")).map(_._1.slowOps.enabled) shouldBe Right(false)

  test("a bad duration is an error naming the flag"):
    GlobalOptions.extract(Seq("--slow-op-threshold=soon")).left.map(_.contains("--slow-op-threshold")) shouldBe Left(true)

  test("a bad log level is an error naming the flag"):
    GlobalOptions.extract(Seq("--log-level=chatty")).left.map(_.contains("--log-level")) shouldBe Left(true)

  test("a non-positive threshold is rejected"):
    GlobalOptions.extract(Seq("--slow-op-threshold=0s")).isLeft shouldBe true

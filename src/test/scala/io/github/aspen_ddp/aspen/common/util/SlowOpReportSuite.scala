package io.github.aspen_ddp.aspen.common.util

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SlowOpReportSuite extends AnyFunSuite with Matchers:

  test("caps at maxDetailed, oldest first, and summarizes the rest"):
    val cs = (1 to 8).map(i => SlowOpReport.Candidate(i * 1_000_000_000L, () => Some(s"op$i")))
    SlowOpReport.lines(SlowOpPolicy(maxDetailed = 2), "transactions", cs) shouldBe
      List("op8", "op7", "and 6 more slow transactions, oldest 6000ms")

  test("a candidate rendering None is skipped and not counted"):
    SlowOpReport.lines(SlowOpPolicy(maxDetailed = 5), "reads",
      Seq(SlowOpReport.Candidate(2L, () => None), SlowOpReport.Candidate(1L, () => Some("r")))) shouldBe List("r")

  test("empty input gives Nil"):
    SlowOpReport.lines(SlowOpPolicy.Default, "reads", Nil) shouldBe Nil

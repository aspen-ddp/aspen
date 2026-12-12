package io.github.aspen_ddp.aspen.common.util

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SlowOpReportSuite extends AnyFunSuite with Matchers:
  private val Second = 1_000_000_000L

  private def shown(i: Int) = SlowOpReport.Candidate(i * Second, () => Some(s"op$i"))
  private def notDue(i: Int) = SlowOpReport.Candidate(i * Second, () => None)

  test("caps at maxDetailed, oldest first, and summarizes the rest"):
    val cs = (1 to 8).map(shown)
    SlowOpReport("transactions").lines(SlowOpPolicy(maxDetailed = 2), cs, 0L) shouldBe
      List("op8", "op7", "and 6 more slow transactions, oldest 6000ms")

  test("candidates not due count as not shown, and the oldest of them is the summary's oldest"):
    // op9 and op7 are not due: 9 is the oldest not shown, although 8 and 6 were shown
    val cs = Seq(notDue(9), shown(8), notDue(7), shown(6), shown(5))
    SlowOpReport("reads").lines(SlowOpPolicy(maxDetailed = 5), cs, 0L) shouldBe
      List("op8", "op6", "op5", "and 2 more slow reads, oldest 9000ms")

  test("with the cap reached, the oldest not shown may be an unexamined candidate"):
    val cs = Seq(shown(9), shown(8), shown(3))
    SlowOpReport("reads").lines(SlowOpPolicy(maxDetailed = 2), cs, 0L) shouldBe
      List("op9", "op8", "and 1 more slow reads, oldest 3000ms")

  test("every candidate shown gives no summary"):
    SlowOpReport("reads").lines(SlowOpPolicy(maxDetailed = 5), Seq(shown(2), shown(1)), 0L) shouldBe
      List("op2", "op1")

  test("the summary is given at most once per SummaryEveryNanos, carrying the latest count"):
    val report = SlowOpReport("transactions")
    val p = SlowOpPolicy(maxDetailed = 1)
    report.lines(p, (1 to 3).map(shown), 0L) shouldBe List("op3", "and 2 more slow transactions, oldest 2000ms")
    report.lines(p, (1 to 3).map(shown), 5 * Second) shouldBe List("op3")
    report.lines(p, (1 to 5).map(shown), SlowOp.SummaryEveryNanos) shouldBe
      List("op5", "and 4 more slow transactions, oldest 4000ms")

  test("empty input gives Nil"):
    SlowOpReport("reads").lines(SlowOpPolicy.Default, Nil, 0L) shouldBe Nil

  test("completion limit admits maxDetailed per period and reports the rest at the next period"):
    val limit = SlowCompletionLimit(SlowOpPolicy(maxDetailed = 2), "slow completions")
    (1 to 5).map(_ => limit.admit()) shouldBe List(true, true, false, false, false)
    limit.newPeriod(0L) shouldBe Some("and 3 more slow completions not shown")
    limit.newPeriod(1L) shouldBe None
    (1 to 2).map(_ => limit.admit()) shouldBe List(true, true)

  test("completion limit summaries are rate-limited, and the count carries over until one is given"):
    val limit = SlowCompletionLimit(SlowOpPolicy(maxDetailed = 1), "slow completions")
    limit.admit(); limit.admit()
    limit.newPeriod(0L) shouldBe Some("and 1 more slow completions not shown")
    limit.admit(); limit.admit()
    limit.newPeriod(Second) shouldBe None
    limit.admit(); limit.admit()
    limit.newPeriod(SlowOp.SummaryEveryNanos) shouldBe Some("and 2 more slow completions not shown")

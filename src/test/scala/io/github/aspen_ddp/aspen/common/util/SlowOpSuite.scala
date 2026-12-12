package io.github.aspen_ddp.aspen.common.util

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

class SlowOpSuite extends AnyFunSuite with Matchers:

  test("throttle is due at threshold, then at doubling gaps capped at maxRepeat"):
    val p = SlowOpPolicy(threshold = 1.second, maxRepeat = 4.seconds)
    val t = SlowOpThrottle(0L)
    val s = 1_000_000_000L
    t.reported shouldBe false
    t.due(p, s - 1) shouldBe false
    t.due(p, s) shouldBe true      // report at 1 s
    t.reported shouldBe true
    t.due(p, 2*s - 1) shouldBe false
    t.due(p, 2*s) shouldBe true    // gap 1 s
    t.due(p, 4*s) shouldBe true    // gap 2 s
    t.due(p, 8*s) shouldBe true    // gap 4 s
    t.due(p, 11*s) shouldBe false
    t.due(p, 12*s) shouldBe true   // capped at 4 s

  test("disabled policy is never due"):
    val t = SlowOpThrottle(0L)
    t.due(SlowOpPolicy.Disabled, 100_000_000_000L) shouldBe false
    t.reported shouldBe false

  test("phases skips unset marks and treats 0 and negative times as set"):
    SlowOp.phases(-5_000_000L, Seq("sent" -> 0L, "vote" -> SlowOp.Unset, "done" -> 10_000_000L)) shouldBe
      "sent 5ms, done 10ms"

  test("phases orders marks by time, so marks reached out of their usual order give no negative duration"):
    // The outcome was learned before the vote, and the backend's commit completed before the apply was recorded
    SlowOp.phases(0L, Seq("voted" -> 30_000_000L, "outcome" -> 10_000_000L, "applied" -> 50_000_000L,
      "backend committed" -> 40_000_000L, "never" -> SlowOp.Unset)) shouldBe
      "outcome 10ms, voted 20ms, backend committed 10ms, applied 10ms"

  test("phases keeps the given order of marks reached at the same time"):
    SlowOp.phases(0L, Seq("b" -> 5_000_000L, "a" -> 5_000_000L)) shouldBe "b 5ms, a 0ms"

  test("sweepPeriod clamps"):
    SlowOpPolicy(threshold = 100.millis).sweepPeriod shouldBe 100.millis
    SlowOpPolicy(threshold = 10.seconds).sweepPeriod shouldBe 1.second
    SlowOpPolicy(threshold = 2.seconds).sweepPeriod shouldBe 500.millis

  test("Disabled is the default with enabled off"):
    SlowOpPolicy.Disabled shouldBe SlowOpPolicy.Default.copy(enabled = false)

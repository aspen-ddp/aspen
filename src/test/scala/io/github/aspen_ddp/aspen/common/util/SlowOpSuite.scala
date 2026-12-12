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

  test("sweepPeriod clamps"):
    SlowOpPolicy(threshold = 100.millis).sweepPeriod shouldBe 100.millis
    SlowOpPolicy(threshold = 10.seconds).sweepPeriod shouldBe 1.second
    SlowOpPolicy(threshold = 2.seconds).sweepPeriod shouldBe 500.millis

  test("Disabled is the default with enabled off"):
    SlowOpPolicy.Disabled shouldBe SlowOpPolicy.Default.copy(enabled = false)

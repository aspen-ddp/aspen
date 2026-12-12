package io.github.aspen_ddp.aspen.common.util

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class StallDetectorsSuite extends AnyWordSpec with Matchers:
  "StallDetectors" should:
    "pause monitor reports overshoot at or above the bound only" in:
      val m = PauseMonitor(50_000_000L, 200_000_000L)
      m.observe(0L, 199_000_000L) shouldBe None
      m.observe(0L, 250_000_000L).get should include("250ms")
    "lag probe records once per gap" in:
      val p = ExecutorLagProbe("aspen-control", _.run(), 100_000_000L, 5_000_000_000L, () => 0L)
      p.record(0L, 99_000_000L) shouldBe None
      p.record(0L, 150_000_000L).get should include("aspen-control queue delay 150ms")
      p.record(1_000_000_000L, 1_200_000_000L) shouldBe None
      p.record(6_000_000_000L, 6_200_000_000L).isDefined shouldBe true
    "lag probe submits a runnable to its executor" in:
      var submitted = 0
      val p = ExecutorLagProbe("x", _ => submitted += 1, 1L, 1L, () => 0L)
      p.probe()
      submitted shouldBe 1
    "detectors are no-ops when disabled" in:
      PauseDetector.ensureStarted(SlowOpPolicy.Disabled)
      GcPauseListener.ensureInstalled(SlowOpPolicy.Disabled)

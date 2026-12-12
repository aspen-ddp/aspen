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
    "lag probe of an executor that rejects it is skipped" in:
      val p = ExecutorLagProbe("x", _ => throw new java.util.concurrent.RejectedExecutionException("shut down"), 1L,
        1L, () => 0L)
      noException should be thrownBy p.probe()
    "pause detector reports at most one pause per gap, counting those held back" in:
      var millis = 0L
      val limit = LogRateLimit(PauseDetector.MinGapMillis, () => millis)
      val m = PauseMonitor(50_000_000L, 200_000_000L)
      PauseDetector.report(m, limit, 0L, 300_000_000L).get should startWith("JVM pause, timer overshoot 300ms")
      millis = 1_000L
      PauseDetector.report(m, limit, 0L, 300_000_000L) shouldBe None
      PauseDetector.report(m, limit, 0L, 100_000_000L) shouldBe None // under the bound: not counted
      millis = PauseDetector.MinGapMillis
      PauseDetector.report(m, limit, 0L, 400_000_000L).get should
        (include("400ms") and include("(1 more like it since the last report)"))
    "detectors are no-ops when disabled" in:
      PauseDetector.ensureStarted(SlowOpPolicy.Disabled)
      GcPauseListener.ensureInstalled(SlowOpPolicy.Disabled)

    "lag probes follow a replaced executor, keep an unchanged one and drop a departed one" in:
      val oldRuns, newRuns, otherRuns = new java.util.concurrent.atomic.AtomicInteger(0)
      val oldEx, newEx, otherEx = new Object
      def ex(n: java.util.concurrent.atomic.AtomicInteger): java.util.concurrent.Executor = _ => n.incrementAndGet()
      val built = scala.collection.mutable.ArrayBuffer.empty[ExecutorLagProbe]
      val ps = new ExecutorLagProbes((name, e) =>
        val p = new ExecutorLagProbe(name, e, 1L, 1L, () => 0L)
        built += p
        p)
      ps.tick(Seq(("store a", oldEx, ex(oldRuns)), ("store b", otherEx, ex(otherRuns))))
      ps.tick(Seq(("store a", oldEx, ex(oldRuns)), ("store b", otherEx, ex(otherRuns))))
      built.size shouldBe 2
      oldRuns.get shouldBe 2
      ps.tick(Seq(("store a", newEx, ex(newRuns))))
      built.size shouldBe 3
      newRuns.get shouldBe 1
      oldRuns.get shouldBe 2
      otherRuns.get shouldBe 2
      ps.size shouldBe 1

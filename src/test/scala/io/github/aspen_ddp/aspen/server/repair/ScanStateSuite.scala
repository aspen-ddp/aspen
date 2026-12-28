package io.github.aspen_ddp.aspen.server.repair

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.{Duration, MINUTES, SECONDS}
import scala.util.Random

class ScanStateSuite extends AnyFunSuite with Matchers:

  private def rand = new Random(12345L)
  private val policy = RepairPolicy.Default

  test("a newly admitted store is due within the first floor interval"):
    val r = rand
    (0 until 200).foreach: _ =>
      val s = ScanState.admit(1000L, policy, r)
      s.currentInterval shouldBe policy.scanIntervalFloor
      s.nextDue should be >= 1000L
      s.nextDue should be < 1000L + policy.scanIntervalFloor.toMillis

  test("jitter stays within plus or minus 25 percent"):
    val r = rand
    (0 until 500).foreach: _ =>
      val j = ScanState.jitter(1000L, r)
      j should be >= 750L
      j should be <= 1250L

  test("clean scans double the interval up to the cap and stop there"):
    val r = rand
    var s = ScanState(0L, policy.scanIntervalFloor)
    val intervals = (0 until 8).map: _ =>
      s = ScanState.advance(s, 0L, foundEntries = false, cutOff = false, policy, r)
      s.currentInterval
    intervals.take(5) shouldBe Seq(
      Duration(60, SECONDS), Duration(120, SECONDS), Duration(240, SECONDS),
      Duration(480, SECONDS), Duration(15, MINUTES))
    intervals.drop(5).foreach(_ shouldBe Duration(15, MINUTES))

  test("a scan that finds entries snaps back to the floor"):
    val r = rand
    val backedOff = ScanState(0L, Duration(15, MINUTES))
    val s = ScanState.advance(backedOff, 0L, foundEntries = true, cutOff = false, policy, r)
    s.currentInterval shouldBe policy.scanIntervalFloor

  test("the next due time is the new interval from now, jittered"):
    val r = rand
    val s = ScanState.advance(ScanState(0L, policy.scanIntervalFloor), 5000L,
                              foundEntries = true, cutOff = false, policy, r)
    s.nextDue should be >= 5000L + 22_500L
    s.nextDue should be <= 5000L + 37_500L

  test("a scan cut off after seeing entries is due at once, at the floor"):
    val backedOff = ScanState(0L, Duration(15, MINUTES))
    ScanState.advance(backedOff, 5000L, foundEntries = true, cutOff = true, policy, rand) shouldBe
      ScanState(5000L, policy.scanIntervalFloor)

  test("a scan cut off before seeing any entry backs off"):
    val s = ScanState.advance(ScanState(0L, policy.scanIntervalFloor), 5000L, foundEntries = false, cutOff = true,
                              policy, rand)
    s.currentInterval shouldBe policy.scanIntervalFloor * 2
    s.nextDue should be >= 5000L + 45_000L

  test("an interval below the pool floor is raised to it rather than doubled from"):
    val r = rand
    val stale = ScanState(0L, Duration(1, SECONDS))
    val s = ScanState.advance(stale, 0L, foundEntries = false, cutOff = false, policy, r)
    s.currentInterval shouldBe policy.scanIntervalFloor

  test("a bootstrap store's first sweep is due within the shorter of the floor and the sweep interval"):
    val r = rand
    val fast = policy.copy(bootstrapSweepInterval = Duration(10, SECONDS))
    (0 until 200).foreach: _ =>
      val d = ScanState.admitSweep(1000L, policy, r)
      d should be >= 1000L
      d should be < 1000L + policy.scanIntervalFloor.toMillis
      ScanState.admitSweep(1000L, fast, r) should be < 1000L + 10_000L

  test("a clean sweep is next due one jittered sweep interval later"):
    val r = rand
    val interval = policy.bootstrapSweepInterval.toMillis
    (0 until 200).foreach: _ =>
      val d = ScanState.nextSweep(5000L, needsAnotherPass = false, policy, r)
      d should be >= 5000L + interval * 3 / 4
      d should be <= 5000L + interval * 5 / 4

  test("a sweep that needs another pass retries at the shorter of the floor and the sweep interval"):
    val r = rand
    val floor = policy.scanIntervalFloor.toMillis
    val slow = policy.copy(bootstrapSweepInterval = Duration(10, MINUTES))
    val fast = policy.copy(bootstrapSweepInterval = Duration(10, SECONDS))
    (0 until 200).foreach: _ =>
      ScanState.nextSweep(0L, needsAnotherPass = true, policy, r) should be <= floor * 5 / 4
      ScanState.nextSweep(0L, needsAnotherPass = true, slow, r) should be <= floor * 5 / 4
      ScanState.nextSweep(0L, needsAnotherPass = true, fast, r) should be <= 12_500L

package io.github.aspen_ddp.aspen.amoebafs

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class TimespecSuite extends AnyFunSuite with Matchers:

  test("apply(millis) stores nanoseconds"):
    Timespec(1_234L) should be (Timespec(1, 234_000_000))

  test("millis converts nanoseconds"):
    Timespec(5, 678_999_999).millis should be (5_678L)

  test("millis round trip"):
    for ms <- Seq(0L, 1L, 999L, 1_000L, 1_700_000_000_123L) do
      Timespec(ms).millis should be (ms)

  test("pre-epoch times keep nanoseconds non-negative"):
    Timespec(-1L) should be (Timespec(-1, 999_000_000))
    Timespec(-1_500L).millis should be (-1_500L)

  test("now is within the current second"):
    val before = System.currentTimeMillis()
    val ts = Timespec.now
    val after = System.currentTimeMillis()
    ts.nanoseconds should (be >= 0 and be < 1_000_000_000)
    ts.millis should (be >= before and be <= after)

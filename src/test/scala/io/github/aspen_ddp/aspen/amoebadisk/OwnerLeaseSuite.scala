package io.github.aspen_ddp.aspen.amoebadisk

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Failure

class OwnerLeaseSuite extends AnyFunSuite with Matchers:

  private val Length = 5.seconds.toNanos

  private final class Fx(start: Long = 1000):
    var now: Long = start
    val lease: OwnerLease = OwnerLease(5.seconds, start, () => now)

  private def completed(f: Future[Unit]): Boolean = f.value.exists(_.isSuccess)

  test("a lease is valid until exactly its duration after its start"):
    val fx = Fx()
    import fx.*
    lease.valid should be (true)
    lease.lastRenewal should be (1000L)
    completed(lease.whenValid) should be (true)
    now = 1000 + Length - 1
    lease.valid should be (true)
    now += 1
    lease.valid should be (false)
    lease.whenValid.isCompleted should be (false)

  test("a renewal counts from when its read began"):
    val fx = Fx()
    import fx.*
    now = 1000 + 3.seconds.toNanos
    lease.renewed(1000 + 1.second.toNanos)
    lease.lastRenewal should be (1000 + 1.second.toNanos)
    now = 1000 + 1.second.toNanos + Length - 1
    lease.valid should be (true)
    now += 1
    lease.valid should be (false)

  test("an older renewal arriving late does not shorten the lease"):
    val fx = Fx()
    import fx.*
    now = 1000 + 2.seconds.toNanos
    lease.renewed(now)
    lease.renewed(1000 + 1.second.toNanos)
    lease.lastRenewal should be (now)
    now += Length - 1
    lease.valid should be (true)

  test("a waiter completes on the renewal that makes the lease valid, not on one already expired"):
    val fx = Fx()
    import fx.*
    now = 1000 + 10 * Length
    val waiters = List(lease.whenValid, lease.whenValid)
    lease.renewed(now - Length)
    lease.valid should be (false)
    waiters.map(_.isCompleted) should be (List(false, false))
    lease.renewed(now - Length + 1)
    waiters.map(completed) should be (List(true, true))

  test("stop fails present and later waiters, and no renewal revives the lease"):
    val fx = Fx()
    import fx.*
    now = 1000 + Length
    val waiter = lease.whenValid
    lease.stop(AmoebaDiskError.Fenced)
    lease.renewed(now)
    waiter.value should be (Some(Failure(AmoebaDiskError.Fenced)))
    lease.valid should be (false)
    lease.whenValid.value should be (Some(Failure(AmoebaDiskError.Fenced)))

  test("a stopped lease still records its renewals"):
    val fx = Fx()
    import fx.*
    lease.stop(AmoebaDiskError.DiskFailed("x"))
    now += 10
    lease.renewed(now)
    lease.lastRenewal should be (now)
    lease.valid should be (false)

  test("stop ends a lease that is still valid"):
    val fx = Fx()
    import fx.*
    lease.stop(AmoebaDiskError.Fenced)
    lease.valid should be (false)
    lease.whenValid.value should be (Some(Failure(AmoebaDiskError.Fenced)))

  test("the clock may be negative or wrap"):
    for start <- List(-Length / 2, Long.MaxValue - Length / 2) do
      val fx = Fx(start)
      import fx.*
      now = start + Length - 1
      lease.valid should be (true)
      now += 1
      lease.valid should be (false)
      val waiter = lease.whenValid
      lease.renewed(start + 1)
      completed(waiter) should be (true)
      lease.renewed(start)
      lease.lastRenewal should be (start + 1)
      lease.valid should be (true)

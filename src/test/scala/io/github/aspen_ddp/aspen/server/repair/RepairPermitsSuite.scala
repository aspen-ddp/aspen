package io.github.aspen_ddp.aspen.server.repair

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future

class RepairPermitsSuite extends AnyFunSuite with Matchers:

  private type Waiting = Future[RepairPermits.Permit]

  /** Promises are completed by the calling thread, so a grant shows as soon as the call returns. */
  private def granted(f: Waiting): RepairPermits.Permit =
    f.isCompleted shouldBe true
    f.value.get.get

  private def waits(f: Waiting): Unit =
    f.isCompleted shouldBe false

  private def take(p: RepairPermits, n: Int, suspect: Boolean = false): Vector[RepairPermits.Permit] =
    Vector.fill(n)(granted(p.acquire(suspect)))

  test("no more permits than the limit are given"):
    val p = RepairPermits(() => 3)
    val held = take(p, 3)
    val next = p.acquire(false)
    waits(next)
    held.head.release()
    granted(next)

  test("a freed permit goes to a waiting suspect before an earlier waiting scan"):
    val p = RepairPermits(() => 4)
    val held = take(p, 4)
    val scan = p.acquire(false)
    val suspect = p.acquire(true)
    held.head.release()
    granted(suspect)
    waits(scan)
    held(1).release()
    granted(scan)

  test("suspects hold at most half the permits while scans get the rest"):
    val p = RepairPermits(() => 4)
    val suspects = take(p, 2, suspect = true)
    val third = p.acquire(true)
    waits(third)
    take(p, 2)
    waits(third)
    suspects.head.release()
    granted(third)

  test("a scan is not held back by a suspect waiting at its cap"):
    val p = RepairPermits(() => 4)
    take(p, 2, suspect = true)
    val scans = take(p, 2)
    val suspect = p.acquire(true)
    val scan = p.acquire(false)
    scans.head.release()
    granted(scan)
    waits(suspect)

  test("with a limit of one the two kinds alternate"):
    val p = RepairPermits(() => 1)
    var held = granted(p.acquire(false))
    var waiting = Map(true -> p.acquire(true), false -> p.acquire(false))
    val order = Vector.fill(6):
      held.release()
      val ready = waiting.filter(_._2.isCompleted)
      ready.size shouldBe 1
      val (suspect, f) = ready.head
      held = granted(f)
      waiting = waiting.updated(suspect, p.acquire(suspect))
      suspect
    order shouldBe Vector(true, false, true, false, true, false)

  test("after the limit is lowered nothing is given until use falls below it"):
    var limit = 4
    val p = RepairPermits(() => limit)
    val held = take(p, 4)
    limit = 2
    val next = p.acquire(false)
    p.limitChanged()
    waits(next)
    held(0).release()
    waits(next)
    held(1).release()
    waits(next)
    held(2).release()
    granted(next)

  test("a raised limit gives permits to the waiting at once"):
    var limit = 1
    val p = RepairPermits(() => limit)
    take(p, 1)
    val scans = Vector.fill(2)(p.acquire(false))
    val suspect = p.acquire(true)
    scans.foreach(waits)
    limit = 4
    p.limitChanged()
    scans.foreach(granted)
    granted(suspect)

  test("releasing a permit twice frees one only"):
    val p = RepairPermits(() => 2)
    val held = take(p, 2)
    val first = p.acquire(false)
    val second = p.acquire(false)
    held.head.release()
    held.head.release()
    granted(first)
    waits(second)

  test("releasing a suspect permit twice does not lift the suspect cap"):
    val p = RepairPermits(() => 4)
    val suspects = take(p, 2, suspect = true)
    suspects.head.release()
    suspects.head.release()
    take(p, 1, suspect = true)
    waits(p.acquire(true))

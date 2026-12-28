package io.github.aspen_ddp.aspen.server.repair

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{ExecutionContext, Future, Promise}

/** Runs on the calling thread, so what a call or a completed promise causes has happened when it returns */
class EntrySlotsSuite extends AnyFunSuite with Matchers:

  private given ExecutionContext = ExecutionContext.parasitic

  test("work starts only in a free slot, and the next waits for one"):
    val slots = EntrySlots(2)
    val work = Vector.fill(3)(Promise[Unit]())
    var started = 0
    def start(p: Promise[Unit]): Future[Unit] = slots.start { started += 1; p.future }
    start(work(0)).isCompleted shouldBe true
    start(work(1)).isCompleted shouldBe true
    val third = start(work(2))
    third.isCompleted shouldBe false
    started shouldBe 2
    work(1).success(())
    third.isCompleted shouldBe true
    started shouldBe 3

  test("drained completes once all work has settled, failed and throwing work included"):
    val slots = EntrySlots(3)
    val failing, last = Promise[Unit]()
    slots.start(failing.future)
    slots.start(throw new Exception("boom"))
    slots.start(last.future)
    val drained = slots.drained
    failing.failure(new Exception("boom"))
    drained.isCompleted shouldBe false
    last.success(())
    drained.isCompleted shouldBe true
    slots.drained.isCompleted shouldBe true

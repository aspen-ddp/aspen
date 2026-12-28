package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.ObjectId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{Callable, CyclicBarrier, Executors}
import scala.jdk.CollectionConverters.*

class SuspectSetSuite extends AnyFunSuite with Matchers:

  private def oid(n: Int): ObjectId = ObjectId(new UUID(1, n))

  /** Takes and finishes everything waiting */
  private def handleAll(set: SuspectSet): Unit =
    Iterator.continually(set.next()).takeWhile(_.isDefined).flatten.foreach(set.finished)

  test("suspects are taken in the order they were reported"):
    val set = SuspectSet(() => 0L)
    (1 to 3).foreach(n => set.report(oid(n)) shouldBe true)
    set.hasWaiting shouldBe true
    List.fill(4)(set.next()) shouldBe List(Some(oid(1)), Some(oid(2)), Some(oid(3)), None)
    set.hasWaiting shouldBe false

  test("an object is not added again while it waits, is handled, or cools down for 10 s after that"):
    var now = -5_000L
    val set = SuspectSet(() => now)
    set.report(oid(1)) shouldBe true
    set.report(oid(1)) shouldBe false
    set.next() shouldBe Some(oid(1))
    now = 60_000L
    withClue("handling has no time limit here: ")(set.report(oid(1)) shouldBe false)
    set.finished(oid(1))
    set.report(oid(1)) shouldBe false
    now = 69_999L
    set.report(oid(1)) shouldBe false
    set.next() shouldBe None
    now = 70_000L
    set.report(oid(1)) shouldBe true
    set.next() shouldBe Some(oid(1))
    set.size shouldBe 1

  test("a set of 2,000 distinct objects never exceeds 1,024, and expired cooldowns make room"):
    var now = 0L
    val set = SuspectSet(() => now)
    def report(ns: Range): Int = ns.count: n =>
      val added = set.report(oid(n))
      set.size should be <= 1024
      added
    report(0 until 2000) shouldBe 1024
    handleAll(set)
    withClue("cooling objects still take their place: ")(report(1024 until 2000) shouldBe 0)
    now = 10_000L
    report(1024 until 2000) shouldBe 976
    report(3000 until 4000) shouldBe 48

  test("a report removes at most two expired cooldowns"):
    var now = 0L
    val set = SuspectSet(() => now)
    (0 until 10).foreach(n => set.report(oid(n)))
    handleAll(set)
    now = 10_000L
    set.report(oid(100)) shouldBe true
    set.size shouldBe 9

  test("an object whose expired cooldown was not removed yet is added again, in its own place"):
    var now = 0L
    val set = SuspectSet(() => now)
    (0 until 10).foreach(n => set.report(oid(n)))
    handleAll(set)
    now = 10_000L
    set.report(oid(9)) shouldBe true
    set.size shouldBe 8
    set.next() shouldBe Some(oid(9))
    withClue("its old cooldown does not end its new handling: "):
      (0 until 10).foreach(_ => set.report(oid(9)) shouldBe false)
      set.size shouldBe 1

  test("an object that keeps being reported leaves no trail of old cooldowns"):
    var now = 0L
    val set = SuspectSet(() => now)
    (0 until 1000).foreach: _ =>
      set.report(oid(1)) shouldBe true
      handleAll(set)
      now += 10_000L
    set.testingOnlyCooling should be <= 2

  /** Runs `work` on 8 threads at once, each with its own number, and returns their results */
  private def onThreads[T](work: Int => T): List[T] =
    val pool = Executors.newFixedThreadPool(8)
    val barrier = CyclicBarrier(8)
    val each = List.tabulate[Callable[T]](8)(i => () => { barrier.await(); work(i) })
    try pool.invokeAll(each.asJava).asScala.toList.map(_.get)
    finally pool.shutdown()

  test("concurrent reports of 2,400 distinct objects never exceed 1,024, and leave an exact count"):
    @volatile var now = 0L
    val set = SuspectSet(() => now)

    /** Each thread reports 300 objects of its own, starting from `first` */
    def reportAll(first: Int): (Int, Int) =
      val results = onThreads: i =>
        (0 until 300).map(n => (set.report(oid(first + 300 * i + n)), set.size))
      .flatten
      (results.count(_._1), results.map(_._2).max)

    reportAll(0) shouldBe (1024, 1024)
    set.size shouldBe 1024
    val taken = Iterator.continually(set.next()).takeWhile(_.isDefined).flatten.toList
    taken.distinct.size shouldBe 1024
    taken.foreach(set.finished)
    now = 10_000L
    withClue("with expired cooldowns removed at the same time: "):
      val (added, largest) = reportAll(10_000)
      largest should be <= 1024
      // Every old cooldown and its place is gone once enough reports have come
      (0 until 1024).foreach(_ => set.report(taken.head))
      Iterator.continually(set.next()).takeWhile(_.isDefined).size shouldBe set.size
      added should be > 0

  test("concurrent reports of the same 500 objects count each once"):
    val set = SuspectSet(() => 0L)
    onThreads(_ => (0 until 500).count(n => set.report(oid(n)))).sum shouldBe 500
    set.size shouldBe 500

  test("1,000 reports of one object from several threads add it once"):
    @volatile var now = 0L
    val set = SuspectSet(() => now)

    /** How many of 1,000 simultaneous reports added the object */
    def reportAll(): Int = onThreads(_ => (0 until 125).count(_ => set.report(oid(1)))).sum

    reportAll() shouldBe 1
    set.next() shouldBe Some(oid(1))
    set.next() shouldBe None
    reportAll() shouldBe 0
    set.finished(oid(1))
    reportAll() shouldBe 0
    now = 10_000L
    reportAll() shouldBe 1
    set.size shouldBe 1

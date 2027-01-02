package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.{StopRetrying, UnpinnedTransaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{CancellationException, ConcurrentHashMap, ConcurrentLinkedQueue, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Random, Success, Try}

class AllocationTreeBatcherSuite extends AnyFunSuite with Matchers:
  import AllocationTreeBatcherSuite.*

  test("a lone entry starts at once and completes only when its commit does"):
    val f = new Fixture()
    val a = f.add(1)
    f.running should be(List(List(1)))
    a.complete.isCompleted should be(false)
    f.succeed(1)
    a.complete.value should be(Some(Success(())))
    f.groupings should be(List(List(1)))

  test("the entries arriving during a node's batch form its next ones, 64 at most, oldest first"):
    val f = new Fixture()
    f.add(0)
    val later = (1 to 100).map(f.add(_))
    f.running should be(List(List(0)))
    f.succeed(0)
    f.running should be(List((1 to 64).toList))
    later.exists(_.complete.isCompleted) should be(false)
    f.succeed(1)
    f.running should be(List((65 to 100).toList))
    later.map(_.complete.isCompleted) should be((1 to 100).map(_ <= 64))
    f.succeed(65)
    later.forall(_.complete.value.contains(Success(()))) should be(true)
    f.running should be(Nil)

  test("an arrival does not group again the entries waiting for a node that has a batch running"):
    val f = new Fixture()
    (1 to 3).foreach(f.add(_))
    f.groupings should be(List(List(1), List(2), List(3)))
    f.succeed(1)
    f.groupings.last should be(List(2, 3))

  test("batches of different nodes run side by side, those of one node never do"):
    val f = new Fixture(nodeOf = k => node(k % 2))
    (0 to 5).foreach(f.add(_))
    f.running should be(List(List(0), List(1)))
    f.succeed(1)
    f.running should be(List(List(0), List(3, 5)))
    f.succeed(0)
    f.running should be(List(List(3, 5), List(2, 4)))

  test("an empty tree has one batch at a time"):
    val f = new Fixture(nodeOf = _ => None)
    (1 to 3).foreach(f.add(_))
    f.running should be(List(List(1)))
    f.succeed(1)
    f.running should be(List(List(2, 3)))

  test("at most 16 batches run, and the node with the oldest entry is next"):
    val f = new Fixture(nodeOf = k => node(k % 100))
    (0 until 16).foreach(f.add(_))
    f.running.size should be(16)
    val groupings = f.groupings.size
    List(20, 19, 18, 120).foreach(f.add(_))
    f.running.size should be(16)
    f.groupings.size should be(groupings)
    f.succeed(7)
    f.running.size should be(16)
    f.running.last should be(List(20, 120))
    f.succeed(3)
    f.running.last should be(List(19))

  test("entries that arrive while a grouping runs are grouped after it"):
    val f = new Fixture(manualGrouping = true)
    f.add(1)
    f.add(2)
    f.groupings should be(List(List(1)))
    f.finishGrouping()
    f.running should be(List(List(1)))
    f.groupings should be(List(List(1), List(2)))
    f.finishGrouping()
    f.succeed(1)
    f.finishGrouping()
    f.running should be(List(List(2)))

  test("a batch that ends while a grouping runs is not missed"):
    val f = new Fixture(nodeOf = k => node(k % 2), manualGrouping = true)
    f.add(0)
    f.finishGrouping()
    f.add(2)
    f.finishGrouping() // 2 waits for 0's batch
    f.add(1)
    f.succeed(0) // the grouping that now runs does not hold 2
    f.finishGrouping()
    f.running should be(List(List(2), List(1)))

  test("a batch that ends while a grouping runs leaves its node's oldest entries first in line"):
    val f = new Fixture(manualGrouping = true)
    f.add(0)
    f.finishGrouping()
    (1 to 10).foreach: k =>
      f.add(k)
      f.finishGrouping()
    f.add(100)
    f.succeed(0)
    f.finishGrouping()
    f.running should be(List((1 to 10).toList :+ 100))

  test("a node freed while a grouping runs is next if its entry is the oldest, when one slot is left"):
    val f = new Fixture(nodeOf = k => node(k % 10), manualGrouping = true, maxNodes = 2)
    f.add(0)
    f.finishGrouping()
    f.add(10)
    f.finishGrouping() // 10 waits for 0's batch
    List(1, 2, 3).foreach(f.add(_))
    f.finishGrouping() // 1 starts and takes the last slot
    f.running should be(List(List(0), List(1)))
    f.succeed(1)
    f.succeed(0) // the grouping that now runs holds 2 and 3, not 10
    f.finishGrouping()
    f.running should be(List(List(10), List(2)))

  test("a failed batch is retried in batches half its size after a backoff that does not delay new entries"):
    val f = new Fixture()
    f.add(0)
    val entries = (1 to 8).map(f.add(_))
    f.succeed(0)
    f.fail(1)
    f.running should be(Nil)
    f.backoffs should be(List((1, Boom)))
    f.add(100)
    f.running should be(List(List(100)))
    f.runTimers()
    f.succeed(100)
    f.running should be(List(List(1, 2, 3, 4)))
    f.succeed(1)
    f.running should be(List(List(5, 6, 7, 8)))
    entries.map(_.complete.isCompleted) should be((1 to 8).map(_ <= 4))
    f.succeed(5)
    entries.forall(_.complete.isCompleted) should be(true)

  test("an entry joins no batch larger than it may be tried in, and holds no newer entry to that size"):
    val f = new Fixture()
    f.add(0)
    (1 to 4).foreach(f.add(_))
    f.succeed(0)
    f.fail(1)
    f.add(10)
    (11 to 15).foreach(f.add(_))
    f.runTimers()
    f.succeed(10)
    f.running should be(List(List(1, 2)))
    f.succeed(1)
    f.running should be(List(List(3, 4)))
    f.succeed(3)
    f.running should be(List((11 to 15).toList))

  test("an entry that always fails ends alone, after six failures, and the others are recorded without it"):
    val f = new Fixture()
    f.add(0)
    val entries = (1 to 64).map(k => k -> f.add(k)).toMap
    f.succeed(0)
    var failures = 0
    while !f.running.contains(List(40)) do
      f.running match
        case Nil => f.runTimers()
        case List(batch) if batch.contains(40) =>
          failures += 1
          f.fail(batch.head)
        case batches => f.succeed(batches.head.head)
    failures should be(6)
    f.fail(40)
    f.runTimers()
    f.running should be(List(List(40)))
    entries.filterNot(_._2.complete.isCompleted).keySet should be(Set(40))

  test("an entry's fifth failure and later ones are logged with their cause, once a minute at most"):
    val f = new Fixture()
    def failOnce(cause: Throwable = Boom): List[String] = f.warnings:
      f.fail(1, cause)
      f.runTimers()
    f.add(1)
    (1 to 4).flatMap(_ => failOnce()) shouldBe empty
    val List(first) = failOnce(new Exception("no room")): @unchecked
    first should (include (f.name) and include (Key(1).toString) and include ("5 times") and include ("no room"))
    first should not include "boom"
    f.now += 1.minute.toMillis - 1
    failOnce() shouldBe empty
    f.now += 1
    val List(second) = failOnce(): @unchecked
    second should (include ("7 times") and include ("boom") and include ("1 more"))
    f.now += 1.hour.toMillis
    f.warnings(f.succeed(1)) shouldBe empty

  test("one warning covers all the entries that failed together"):
    val f = new Fixture()
    (0 to 3).foreach(f.add(_))
    f.groupingError = Some(Boom)
    val lines = f.warnings:
      f.succeed(0)
      (1 to 4).foreach(_ => f.runTimers())
    lines.size should be(1)
    lines.head should (include ("3 failed") and include (Key(1).toString))

  test("a commit that throws fails its batch"):
    val f = new Fixture()
    f.commitThrows = true
    val a = f.add(1)
    f.backoffs should be(List((1, Boom)))
    f.commitThrows = false
    f.runTimers()
    f.succeed(1)
    a.complete.value should be(Some(Success(())))

  test("the entries a commit did not record go back alone, and their next batch is no smaller for it"):
    val f = new Fixture()
    f.add(0)
    val entries = (1 to 4).map(f.add(_))
    f.succeed(0)
    f.succeed(1, unrecorded = Map(2 -> Boom, 3 -> Boom))
    entries.map(_.complete.isCompleted) should be(List(true, false, false, true))
    f.add(10)
    (11 to 14).foreach(f.add(_))
    f.runTimers()
    f.succeed(10)
    f.running should be(List(List(2, 3, 11, 12, 13, 14)))

  test("an error that is never retried splits a batch, and fails the entry that gets it alone"):
    val reason = new Exception("reason")
    for (error, expected) <- List(StopRetrying(reason) -> reason, unpinned -> unpinned) do
      val f = new Fixture()
      f.add(0)
      val List(a, b) = List(1, 2).map(f.add(_)): @unchecked
      f.succeed(0)
      f.fail(1, error)
      a.complete.isCompleted should be(false)
      f.runTimers()
      f.fail(1, error)
      a.complete.value should be(Some(Failure(expected)))
      f.succeed(2)
      b.complete.value should be(Some(Success(())))

  test("an error that is never retried, reported for one entry of a batch, fails that entry only"):
    val f = new Fixture()
    f.add(0)
    val List(a, b) = List(1, 2).map(f.add(_)): @unchecked
    f.succeed(0)
    f.succeed(1, unrecorded = Map(2 -> StopRetrying(Boom)))
    a.complete.value should be(Some(Success(())))
    b.complete.value should be(Some(Failure(Boom)))
    f.timers should be(Nil)

  test("entries with one key share its place in a batch and complete with it"):
    val f = new Fixture(maxBatch = 2)
    f.add(0)
    val entries = List(1, 1, 2, 1, 3).map(f.add(_))
    f.succeed(0)
    f.running should be(List(List(1, 2)))
    f.succeed(1)
    entries.map(_.complete.isCompleted) should be(List(true, true, true, true, false))

  test("cancelling one of two entries with one key leaves the other"):
    val f = new Fixture()
    f.add(0)
    val List(a, b) = List(1, 1).map(f.add(_)): @unchecked
    a.cancel()
    wasCancelled(a) should be(true)
    f.succeed(0)
    f.succeed(1)
    b.complete.value should be(Some(Success(())))

  test("an entry cancelled while it waits, is grouped or is in backoff leaves the queue and fails"):
    val f = new Fixture(manualGrouping = true)
    def cancelled(e: AllocationTreeBatcher.Pending): Unit =
      e.cancel()
      wasCancelled(e) should be(true)
      e.cancel()

    cancelled(f.add(1)) // during its grouping
    f.finishGrouping()
    f.running should be(Nil)

    val inBackoff = f.add(2)
    f.finishGrouping()
    f.fail(2)
    cancelled(inBackoff)
    f.runTimers()
    f.groupings should be(List(List(1), List(2)))

    f.add(3)
    f.finishGrouping()
    val waiting = f.add(4)
    f.finishGrouping()
    cancelled(waiting)
    f.succeed(3)
    f.running should be(Nil)
    f.groupings.size should be(4)

  test("an entry cancelled in a batch runs to its end: it completes if recorded, and is not retried if not"):
    val f = new Fixture()
    val a = f.add(1)
    a.cancel()
    a.complete.isCompleted should be(false)
    f.succeed(1)
    a.complete.value should be(Some(Success(())))

    val b = f.add(2)
    b.cancel()
    f.fail(2)
    wasCancelled(b) should be(true)
    f.timers should be(Nil)

  test("a grouping that fails or throws is retried after a backoff, loses no entry and delays no new one"):
    for throws <- List(false, true) do
      val f = new Fixture(nodeOf = node(_))
      f.groupingError = Some(Boom)
      f.groupingThrows = throws
      val a = f.add(1)
      f.running should be(Nil)
      f.backoffs should be(List((1, Boom)))
      f.groupingError = None
      f.add(2)
      f.running should be(List(List(2)))
      f.runTimers()
      f.succeed(1)
      a.complete.value should be(Some(Success(())))

  test("a key that a grouping omits is retried after a backoff, and the others go on"):
    val f = new Fixture(manualGrouping = true)
    f.add(0)
    val List(a, b) = List(1, 2).map(f.add(_)): @unchecked
    f.finishGrouping()
    f.finishGrouping(omit = Set(1))
    f.succeed(0)
    f.finishGrouping()
    f.succeed(2)
    b.complete.isCompleted should be(true)
    f.runTimers()
    f.finishGrouping()
    f.succeed(1)
    a.complete.value should be(Some(Success(())))

  test("once stopped, no grouping or batch starts, and a batch that ends still completes its entries"):
    val f = new Fixture(nodeOf = k => node(k % 2), manualGrouping = true)
    val List(a, waiting) = List(0, 2).map: k =>
      val e = f.add(k)
      f.finishGrouping()
      e
    : @unchecked
    val grouped = f.add(1)
    f.stopped = true
    f.finishGrouping() // it began before the stop
    f.running should be(List(List(0)))
    f.succeed(0)
    a.complete.value should be(Some(Success(())))
    val late = f.add(3)
    f.running should be(Nil)
    f.groupings should be(List(List(0), List(2), List(1)))
    List(waiting, grouped, late).exists(_.complete.isCompleted) should be(false)

  test("once stopped, the entries of a batch that fails are not tried again"):
    val f = new Fixture()
    f.add(1)
    f.stopped = true
    f.fail(1)
    f.runTimers()
    f.groupings should be(List(List(1)))
    f.running should be(Nil)

  test("randomized: every entry completes only with its commit, none is lost or overtaken, and the limits hold"):
    for seed <- 1 to 300 do
      withClue(s"seed $seed: "):
        randomRun(new Random(seed))

  /** Random additions, cancels, failures and orders of completion, then a run to the end. A model of every entry says
    * what each grouping and batch must hold and how each entry must stand after each step
    */
  private def randomRun(rand: Random): Unit =
    val maxBatch = 1 + rand.nextInt(8)
    val maxNodes = 1 + rand.nextInt(4)
    val nodes = 1 + rand.nextInt(8)

    enum Stands:
      case Waiting, InBatch, BackingOff, Recorded, GaveUp, Cancelled

    final class Entry(val key: Key, val id: Int):
      var pending: Option[AllocationTreeBatcher.Pending] = None
      var stands = Stands.Waiting
      var node: Option[Option[ObjectId]] = None
      var limit: Int = maxBatch
      var failures = 0
      var cancelled = false
      /** Why it backs off, until its timer is scheduled. An omitted key's cause is the batcher's own */
      var unscheduled: Option[Option[Throwable]] = None

      def backOff(cause: Option[Throwable]): Unit =
        if cancelled then stands = Stands.Cancelled
        else
          stands = Stands.BackingOff
          failures += 1
          unscheduled = Some(cause)

    final class Batch(val members: List[Entry], val node: Option[ObjectId]):
      val promise: Promise[Map[Key, Throwable]] = Promise()
      val keys: Set[Key] = members.map(_.key).toSet
    final class Grouping(val members: List[Entry]):
      val promise: Promise[Map[Option[ObjectId], List[Key]]] = Promise()

    val entries = mutable.ArrayBuffer[Entry]()
    val grouping = mutable.ListBuffer[Grouping]()
    val batches = mutable.ListBuffer[Batch]()
    val timers = mutable.ListBuffer[(List[Entry], () => Unit)]()
    var lastBackoff: (Int, Throwable) = (0, Boom)
    // The batcher retries whatever its functions throw, so a failed check is kept for the test to throw
    val violations = mutable.ListBuffer[Throwable]()

    def checked[T](body: => T): T =
      try body
      catch case t: Throwable =>
        violations += t
        throw t

    def waiting: List[Entry] = entries.filter(_.stands == Stands.Waiting).toList
    def busy(e: Entry): Boolean = e.node.exists(n => batches.exists(_.node == n))

    val batcher = new AllocationTreeBatcher[Int](
      "Entries",
      keys => checked:
        grouping should be(empty)
        batches.size should be < maxNodes
        val g = new Grouping(waiting.filterNot(busy))
        keys should be(g.members.map(_.key).distinct)
        grouping += g
        g.promise.future,
      content => checked:
        // The batch is of the free node with the oldest entry, and passes over none of its entries that may join
        val free = waiting.filter(e => e.node.isDefined && !busy(e))
        val node = free.head.node
        val limit = free.head.limit
        val candidates = free.filter(e => e.node == node && e.limit >= limit)
        val keys = candidates.map(_.key).distinct.take(limit).toSet
        val batch = new Batch(candidates.filter(e => keys(e.key)), node.get)
        content should be(batch.members.distinctBy(_.key).map(e => e.key -> e.id))
        content.size should be <= maxBatch
        batch.members.foreach(e => content.size should be <= e.limit)
        batch.members.foreach(_.stands = Stands.InBatch)
        batches += batch
        batches.size should be <= maxNodes
        batch.promise.future,
      (failures, cause) =>
        lastBackoff = (failures, cause)
        Duration.Zero,
      (_, fn) =>
        val (failures, cause) = lastBackoff
        val returning = entries.filter: e =>
          e.failures == failures && e.unscheduled.exists(_.forall(_ eq cause))
        returning.foreach(_.unscheduled = None)
        timers += returning.toList -> fn,
      maxBatch = maxBatch, maxNodes = maxNodes)(using ExecutionContext.parasitic)

    def check(): Unit =
      violations.headOption.foreach(throw _)
      entries.foreach: e =>
        withClue(s"entry ${e.id}: "):
          e.unscheduled should be(None)
          e.stands match
            case Stands.Recorded => e.pending.get.complete.value should be(Some(Success(())))
            case Stands.GaveUp => e.pending.get.complete.value should be(Some(Failure(Boom)))
            case Stands.Cancelled => wasCancelled(e.pending.get) should be(true)
            case _ => e.pending.get.complete.isCompleted should be(false)
      if grouping.isEmpty && batches.size < maxNodes then
        withClue("could start: ")(waiting.filterNot(busy).map(_.id) should be(Nil))

    def take[T](from: mutable.ListBuffer[T]): T = from.remove(rand.nextInt(from.size))

    def add(): Unit =
      val e = new Entry(Key(rand.nextInt(60)), entries.size)
      entries += e
      e.pending = Some(batcher.add(e.key, e.id))

    def cancel(e: Entry): Unit =
      e.stands match
        case Stands.Waiting | Stands.BackingOff => e.stands = Stands.Cancelled
        case Stands.InBatch => e.cancelled = true
        case _ =>
      e.pending.get.cancel()

    def group(faults: Boolean): Unit =
      val g = take(grouping)
      val present = g.members.filter(_.stands == Stands.Waiting)
      if faults && rand.nextInt(5) == 0 then
        present.foreach(_.backOff(Some(Boom)))
        g.promise.failure(Boom)
      else
        val named = g.members.map(_.key).distinct
          .filterNot(_ => faults && rand.nextInt(10) == 0)
          .map(_ -> node(rand.nextInt(nodes)).filter(_ => rand.nextInt(nodes) > 0)).toMap
        present.foreach: e =>
          named.get(e.key) match
            case None => e.backOff(None)
            case found => e.node = found
        g.promise.success(named.keys.toList.groupBy(named))

    def finish(faults: Boolean): Unit =
      val b = take(batches)
      def error(): Throwable = if rand.nextInt(4) == 0 then StopRetrying(Boom) else new Exception("not recorded")
      if faults && rand.nextInt(3) == 0 then
        val cause = error()
        b.members.foreach: e =>
          e.limit = math.max(1, b.keys.size / 2)
          if b.keys.size == 1 && cause.isInstanceOf[StopRetrying] then e.stands = Stands.GaveUp
          else e.backOff(Some(cause))
        b.promise.failure(cause)
      else
        val unrecorded = b.keys.filter(_ => faults && rand.nextInt(4) == 0).map(_ -> error()).toMap
        b.members.foreach: e =>
          unrecorded.get(e.key) match
            case None => e.stands = Stands.Recorded
            case Some(_: StopRetrying) => e.stands = Stands.GaveUp
            case cause => e.backOff(cause)
        b.promise.success(unrecorded)

    def fireTimer(): Unit =
      val (returning, fn) = take(timers)
      returning.filter(_.stands == Stands.BackingOff).foreach(_.stands = Stands.Waiting)
      fn()

    for _ <- 1 to 150 do
      rand.nextInt(8) match
        case 0 | 1 | 2 => add()
        case 3 if entries.nonEmpty => cancel(entries(rand.nextInt(entries.size)))
        case 4 | 5 if grouping.nonEmpty => group(faults = true)
        case 6 if batches.nonEmpty => finish(faults = true)
        case 7 if timers.nonEmpty => fireTimer()
        case _ =>
      check()

    while grouping.nonEmpty || batches.nonEmpty || timers.nonEmpty do
      if grouping.nonEmpty then group(faults = false)
      else if batches.nonEmpty then finish(faults = false)
      else fireTimer()
      check()
    entries.count(!_.pending.get.complete.isCompleted) should be(0)

  test("many threads add, cancel, group and commit at once"):
    val threads = Executors.newFixedThreadPool(8)
    given ExecutionContext = ExecutionContext.fromExecutor(threads)
    try
      val maxNodes = 3
      val problems = new ConcurrentLinkedQueue[String]()
      val recorded = ConcurrentHashMap.newKeySet[Key]()
      val runningNodes = ConcurrentHashMap.newKeySet[Long]()
      val batches = new AtomicInteger()
      val attempts = new AtomicInteger()
      def nodeOf(key: Key): Long = key.longValue % 5

      val batcher = new AllocationTreeBatcher[Unit](
        "Entries",
        keys => Future:
          if attempts.incrementAndGet() % 7 == 0 then throw Boom
          keys.groupBy(k => Option(ObjectId(new UUID(0, nodeOf(k))))),
        entries =>
          val keys = entries.map(_._1)
          val n = nodeOf(keys.head)
          if batches.incrementAndGet() > maxNodes then problems.add("too many batches")
          if !runningNodes.add(n) then problems.add(s"two batches of node $n")
          if keys.size > 16 then problems.add(s"a batch of ${keys.size}")
          Future:
            val fails = attempts.incrementAndGet() % 5 == 0
            if !fails then keys.foreach(recorded.add)
            runningNodes.remove(n)
            batches.decrementAndGet()
            if fails then throw Boom
            Map(),
        (_, _) => Duration.Zero,
        (_, fn) => threads.execute(() => fn()),
        maxBatch = 16, maxNodes = maxNodes)

      val adders = (0 until 8).map: t =>
        Future:
          (0 until 1000).map: i =>
            val key = Key(t * 1000L + i)
            val pending = batcher.add(key, ())
            if i % 10 == 0 then pending.cancel()
            pending.complete.transform: result =>
              // Seen as soon as the entry completes: its commit must come first
              Success((i, result, recorded.contains(key)))
      val outcomes = Await.result(Future.sequence(adders).flatMap(a => Future.sequence(a.flatten)), 30.seconds)

      problems.toArray should be(empty)
      outcomes.size should be(8000)
      outcomes.foreach:
        case (_, Success(_), wasRecorded) => wasRecorded should be(true)
        case (i, Failure(_: CancellationException), wasRecorded) =>
          i % 10 should be(0)
          wasRecorded should be(false)
        case (_, Failure(other), _) => fail(other)
    finally
      threads.shutdownNow()
      threads.awaitTermination(10, TimeUnit.SECONDS)

object AllocationTreeBatcherSuite:
  private object Boom extends Exception("boom")

  private val unpinned = UnpinnedTransaction(TransactionId(new UUID(0, 1)))

  private def node(n: Int): Option[ObjectId] = Some(ObjectId(new UUID(0, n)))

  private def wasCancelled(entry: AllocationTreeBatcher.Pending): Boolean =
    entry.complete.value.exists(_.failed.toOption.exists(_.isInstanceOf[CancellationException]))

  /** A batcher over stand-ins for the tree, its commits and the timers, all run by the test on its own thread. Batches
    * are named by their first key
    */
  private class Fixture(nodeOf: Int => Option[ObjectId] = _ => node(0),
                        manualGrouping: Boolean = false,
                        maxBatch: Int = AllocationTreeBatcher.MaxBatch,
                        maxNodes: Int = AllocationTreeBatcher.MaxNodes):
    private final class Batch(val keys: List[Int]):
      val promise: Promise[Map[Key, Throwable]] = Promise()

    private var batches = List[Batch]()
    private var mismatched = List[(Key, Int)]()
    private var openGrouping: Option[(List[Key], Promise[Map[Option[ObjectId], List[Key]]])] = None

    var groupings: List[List[Int]] = Nil
    var groupingError: Option[Throwable] = None
    var groupingThrows = false
    var commitThrows = false
    var stopped = false
    var backoffs: List[(Int, Throwable)] = Nil
    var timers: List[() => Unit] = Nil
    var now = 1_000_000L

    /** Unlike any other batcher's, as suites that run in parallel log too */
    val name: String = s"Entries of ${UUID.randomUUID()}"

    private val batcher = new AllocationTreeBatcher[Int](
      name,
      keys =>
        groupings = groupings :+ keys.map(_.intValue)
        val p = Promise[Map[Option[ObjectId], List[Key]]]()
        openGrouping = Some((keys, p))
        groupingError match
          case Some(err) if groupingThrows => throw err
          case Some(err) => p.failure(err)
          case None => if !manualGrouping then finishGrouping()
        p.future,
      entries =>
        if commitThrows then throw Boom
        // Kept for `running` to report: the batcher would take a throw here for a failed commit
        mismatched = mismatched ++ entries.filter((k, v) => k.intValue != v)
        val batch = new Batch(entries.map(_._2))
        batches = batches :+ batch
        batch.promise.future,
      (failures, cause) =>
        backoffs = backoffs :+ (failures, cause)
        Duration.Zero,
      (_, fn) => timers = timers :+ fn,
      stopped = () => stopped,
      maxBatch = maxBatch, maxNodes = maxNodes,
      wallClockMillis = () => now)(using ExecutionContext.parasitic)

    /** What the batcher logs while `f` runs */
    def warnings(f: => Unit): List[String] =
      var lines = List[String]()
      val handler = scribe.handler.LogHandler(scribe.Level.Warn): r =>
        val text = r.logOutput.plainText
        if text.contains(name) then lines = lines :+ text
      LogCapture.during(LogCapture.Aspen, handler)(f)
      lines

    def add(key: Int): AllocationTreeBatcher.Pending = batcher.add(Key(key), key)

    /** The keys of the batches whose commits have not ended, in the order they started */
    def running: List[List[Int]] =
      if mismatched.nonEmpty then throw new AssertionError(s"keys with another's value: $mismatched")
      batches.map(_.keys)

    def finishGrouping(omit: Set[Int] = Set()): Unit =
      val (keys, p) = openGrouping.get
      openGrouping = None
      p.success(keys.filterNot(k => omit(k.intValue)).groupBy(k => nodeOf(k.intValue)))

    def succeed(first: Int, unrecorded: Map[Int, Throwable] = Map()): Unit =
      end(first, Success(unrecorded.map((k, err) => Key(k) -> err)))

    def fail(first: Int, cause: Throwable = Boom): Unit = end(first, Failure(cause))

    private def end(first: Int, result: Try[Map[Key, Throwable]]): Unit =
      val started = running
      val batch = batches.find(_.keys.head == first).getOrElse(
        throw new AssertionError(s"no batch starts with $first: $started"))
      batches = batches.filterNot(_ eq batch)
      batch.promise.complete(result)

    def runTimers(): Unit =
      val due = timers
      timers = Nil
      due.foreach(_())

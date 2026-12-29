package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{ReadTimeout, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.{Assertion, ParallelTestExecution}

import java.util.UUID
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Random, Success}

class EntryDeleterSuite extends IntegrationTestSuite with ParallelTestExecution:

  private type Entry = (Key, ObjectRevision)

  /** A deleter over a scripted store. It runs on the calling thread, so what a call or a completed promise causes has
    * happened when it returns. Every batch, single delete and lookup stays open until the test completes it, unless
    * `onBatch`, `onSingle` or `onLookup` is replaced.
    */
  private class Script(maxPerBatch: Int = EntryDeleter.MaxDeletesPerBatch):
    val deadlines = ManualDeadlines()
    private val deleter = EntryDeleter(deadlines, maxPerBatch)(using ExecutionContext.parasitic)

    var ownershipChecks = 0
    var batches: Vector[(List[Entry], Promise[Unit])] = Vector.empty
    var singles: Vector[(Entry, Promise[Unit])] = Vector.empty

    var lookups: Vector[(List[Key], Promise[Map[Key, ObjectRevision]])] = Vector.empty

    var onOwned: () => Future[Boolean] = () => Future.successful(true)
    var onBatch: Promise[Unit] => Future[Unit] = _.future
    var onSingle: Promise[Unit] => Future[Unit] = _.future
    var onLookup: List[Key] => Option[Future[Map[Key, ObjectRevision]]] = _ => None

    def delete(e: Entry): Future[Boolean] =
      deleter.delete(e._1, e._2,
        () => { ownershipChecks += 1; onOwned() },
        es => { val p = Promise[Unit](); batches = batches :+ (es, p); onBatch(p) },
        (k, r) => { val p = Promise[Unit](); singles = singles :+ ((k, r), p); onSingle(p) },
        ks =>
          val p = Promise[Map[Key, ObjectRevision]]()
          lookups = lookups :+ (ks, p)
          onLookup(ks).getOrElse(p.future))

    def batchSizes: Vector[Int] = batches.map(_._1.size)

    /** Queues `n` entries behind an open batch holding only entry 0, and yields the futures of all, entry 0's first */
    def queueBehindOpenBatch(n: Int): Vector[Future[Boolean]] =
      val all = entries(n + 1).map(delete)
      batchSizes shouldBe Vector(1)
      all

  private def entries(n: Int): Vector[Entry] =
    Vector.tabulate(n)(i => Key(i) -> ObjectRevision(TransactionId(new UUID(0, i))))

  private val boom = new Exception("boom")

  private def allAre(fs: Seq[Future[Boolean]], value: Boolean): Assertion =
    fs.map(_.value) shouldBe fs.map(_ => Some(Success(value)))

  private def allFailWith(fs: Seq[Future[Boolean]], err: Throwable): Assertion =
    fs.map(_.value) shouldBe fs.map(_ => Some(Failure(err)))

  private def allTimedOut(fs: Seq[Future[Boolean]]): Assertion =
    fs.map(_.value).collect { case Some(Failure(_: RepairTimedOut)) => () }.size shouldBe fs.size

  /** Entry `i` at a revision other than that of `entries` */
  private def rewritten(i: Int): Entry = Key(i) -> ObjectRevision(TransactionId(new UUID(2, i)))

  private def refuse(batch: (List[Entry], Promise[Unit])): Unit =
    batch._2.failure(KeyNotAtRevision(batch._1.head._1, batch._1.head._2))

  /** A delete after everything the test did still gets its turn, so the deleter is not stuck */
  private def stillWorks(s: Script): Assertion =
    s.onOwned = () => Future.successful(true)
    s.onBatch = _ => Future.unit
    val key = Key(1000)
    val f = s.delete(key -> ObjectRevision(TransactionId(new UUID(1, 0))))
    allAre(List(f), true)
    s.batches.last._1.map(_._1) shouldBe List(key)

  // ---- Queueing ----

  test("entries queued behind an open batch go in full batches, one batch at a time"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(100)
    s.batches(0)._2.success(())
    allAre(fs.take(1), true)
    s.batchSizes shouldBe Vector(1, 64)
    fs.tail.exists(_.isCompleted) shouldBe false
    s.batches(1)._2.success(())
    allAre(fs.take(65), true)
    s.batchSizes shouldBe Vector(1, 64, 36)
    fs.drop(65).exists(_.isCompleted) shouldBe false
    s.batches(2)._2.success(())
    allAre(fs, true)
    s.batches.flatMap(_._1) shouldBe entries(101)
    s.singles shouldBe empty
    s.ownershipChecks shouldBe 3
    stillWorks(s)

  // ---- Ownership ----

  test("no entry is deleted once the store is owned elsewhere"):
    val s = Script()
    val check = Promise[Boolean]()
    s.onOwned = () => check.future
    val fs = entries(100).map(s.delete)
    fs.exists(_.isCompleted) shouldBe false
    check.success(false)
    allAre(fs, false)
    s.batches shouldBe empty
    s.singles shouldBe empty

  test("an ownership check that fails or throws fails its entries, and the next batch checks again"):
    for check <- List[() => Future[Boolean]](() => Future.failed(boom), () => throw boom) do
      val s = Script()
      s.onOwned = check
      allFailWith(entries(3).map(s.delete), boom)
      s.batches shouldBe empty
      stillWorks(s)
    succeed

  test("an ownership check that never completes is given up"):
    val s = Script()
    s.onOwned = () => Promise[Boolean]().future
    val f = s.delete(entries(1).head)
    s.deadlines.expire()
    allTimedOut(List(f))
    s.batches shouldBe empty
    stillWorks(s)

  // ---- A failed batch ----

  test("the entries of a failed batch are deleted singly, one at a time, before the next batch"):
    val s = Script(maxPerBatch = 3)
    val fs = s.queueBehindOpenBatch(4)
    s.batches(0)._2.success(())
    s.batches(1)._2.failure(boom)
    s.ownershipChecks shouldBe 3
    s.singles.map(_._1) shouldBe entries(5).slice(1, 2)
    s.singles(0)._2.success(())
    allAre(fs.slice(1, 2), true)
    s.singles.size shouldBe 2
    s.singles(1)._2.failure(boom)
    allFailWith(fs.slice(2, 3), boom)
    s.singles.size shouldBe 3
    s.batches.size shouldBe 2
    s.singles(2)._2.success(())
    allAre(fs.slice(3, 4), true)
    s.batchSizes shouldBe Vector(1, 3, 1)
    s.batches(2)._2.success(())
    allAre(fs.drop(4), true)

  test("a throwing batch falls back to single deletes, and a throwing single delete fails its entry only"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(2)
    s.onBatch = _ => throw boom
    s.onSingle = _ => if s.singles.size == 1 then throw boom else Future.unit
    s.batches(0)._2.success(())
    allFailWith(fs.slice(1, 2), boom)
    allAre(fs.drop(2), true)
    stillWorks(s)

  test("a store owned elsewhere by the time its batch failed deletes nothing singly"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(0)
    s.onOwned = () => Future.successful(false)
    s.batches(0)._2.failure(boom)
    allAre(fs, false)
    s.singles shouldBe empty
    stillWorks(s)

  test("an ownership check that fails after its batch failed fails the entries"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(0)
    val checkFailed = new Exception("check failed")
    s.onOwned = () => Future.failed(checkFailed)
    s.batches(0)._2.failure(boom)
    allFailWith(fs, checkFailed)
    s.singles shouldBe empty
    stillWorks(s)

  // ---- Rewritten and vanished entries ----

  test("a batch refused for stale entries goes again without them, and nothing is deleted singly"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(8)
    val es = entries(9)
    s.batches(0)._2.success(())
    refuse(s.batches(1))
    s.lookups.map(_._1) shouldBe Vector(es.tail.map(_._1).toList)
    fs.tail.exists(_.isCompleted) shouldBe false
    // 2 and 5 were rewritten, and 7 is gone
    s.lookups(0)._2.success((es.toMap ++ List(rewritten(2), rewritten(5))) - Key(7))
    fs(2).value shouldBe Some(Failure(KeyNotAtRevision(Key(2), es(2)._2)))
    fs(5).value shouldBe Some(Failure(KeyNotAtRevision(Key(5), es(5)._2)))
    fs(7).value shouldBe Some(Failure(RepairEntryGone(Key(7))))
    s.batches.size shouldBe 3
    s.batches(2)._1 shouldBe List(1, 3, 4, 6, 8).map(es)
    s.ownershipChecks shouldBe 3
    s.batches(2)._2.success(())
    allAre(List(1, 3, 4, 6, 8).map(fs), true)
    s.singles shouldBe empty
    stillWorks(s)

  test("a refused batch of stale entries alone ends with its lookup"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(1)
    s.batches(0)._2.success(())
    refuse(s.batches(1))
    s.lookups(0)._2.success(Map())
    allFailWith(fs.tail, RepairEntryGone(Key(1)))
    s.batches.size shouldBe 2
    s.singles shouldBe empty
    stillWorks(s)

  test("entries rewritten again between attempts go singly after MaxBatchAttempts batches"):
    val s = Script()
    val n = EntryDeleter.MaxBatchAttempts
    val fs = s.queueBehindOpenBatch(n + 1)
    val es = entries(n + 2)
    var held = es.toMap
    s.onLookup = _ => Some(Future.successful(held))
    s.batches(0)._2.success(())
    // Each attempt but the last leaves out the one entry rewritten before it
    for attempt <- 1 to n do
      held = held + rewritten(attempt)
      s.batchSizes.last shouldBe n + 2 - attempt
      refuse(s.batches.last)
    s.batches.size shouldBe n + 1
    s.lookups.size shouldBe n - 1
    for i <- 1 until n do fs(i).value shouldBe Some(Failure(KeyNotAtRevision(Key(i), es(i)._2)))
    s.singles.map(_._1) shouldBe Vector(es(n))
    s.singles(0)._2.failure(boom)
    s.singles(1)._2.success(())
    allFailWith(List(fs(n)), boom)
    allAre(List(fs(n + 1)), true)
    stillWorks(s)

  test("a lookup that never answers gives up its batch, and the next batch runs"):
    val s = Script(maxPerBatch = 3)
    val fs = s.queueBehindOpenBatch(4)
    s.batches(0)._2.success(())
    refuse(s.batches(1))
    s.lookups.size shouldBe 1
    s.deadlines.limits.distinct shouldBe List(StoreRepairer.RepairDeadline)
    s.deadlines.expire()
    allTimedOut(fs.slice(1, 4))
    s.batchSizes shouldBe Vector(1, 3, 1)
    // Its late answer starts nothing
    s.lookups(0)._2.success(entries(5).toMap)
    s.batchSizes shouldBe Vector(1, 3, 1)
    s.singles shouldBe empty
    s.batches(2)._2.success(())
    allAre(fs.drop(4), true)

  test("a lookup whose read times out gives up its batch: the tree is probably unavailable"):
    val s = Script()
    val timeout = new ReadTimeout(KeyValueObjectPointer(io.github.aspen_ddp.aspen.common.objects.ObjectId(new UUID(3, 3)),
      PoolId.BootstrapPoolId))
    s.onLookup = _ => Some(Future.failed(timeout))
    val fs = s.queueBehindOpenBatch(3)
    s.batches(0)._2.success(())
    refuse(s.batches(1))
    allFailWith(fs.drop(1), timeout)
    s.singles shouldBe empty

  test("a lookup that fails or throws leaves its batch to single deletes"):
    for lookup <- List[() => Future[Map[Key, ObjectRevision]]](() => Future.failed(boom), () => throw boom) do
      val s = Script()
      val fs = s.queueBehindOpenBatch(2)
      s.onLookup = _ => Some(lookup())
      s.onSingle = _ => Future.unit
      s.batches(0)._2.success(())
      refuse(s.batches(1))
      s.lookups.size shouldBe 1
      allAre(fs, true)
      s.singles.map(_._1) shouldBe entries(3).tail
      stillWorks(s)
    succeed

  test("a store owned elsewhere by the time its stale entries are known deletes nothing more"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(2)
    s.batches(0)._2.success(())
    refuse(s.batches(1))
    s.onOwned = () => Future.successful(false)
    s.lookups(0)._2.success(entries(3).toMap - Key(1))
    allFailWith(fs.slice(1, 2), RepairEntryGone(Key(1)))
    allAre(fs.drop(2), false)
    s.batches.size shouldBe 2
    s.singles shouldBe empty
    stillWorks(s)

  // ---- One waiting delete per key ----

  test("a newer request for a waiting key takes its place, and the older settles as not deleted"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(3)
    val newer = s.delete(rewritten(1))
    allAre(fs.slice(1, 2), false)
    newer.isCompleted shouldBe false
    s.batches(0)._2.success(())
    s.batches(1)._1 shouldBe List(rewritten(1), entries(4)(2), entries(4)(3))
    s.batches(1)._2.success(())
    allAre(newer +: fs.drop(2), true)
    s.batches.size shouldBe 2
    stillWorks(s)

  test("requests for a waiting key at the same revision share its delete and its outcome"):
    for outcome <- List(Success(()), Failure(boom)) do
      val s = Script()
      val fs = s.queueBehindOpenBatch(1)
      val again = s.delete(entries(2)(1))
      s.onSingle = _ => Future.failed(boom)
      s.batches(0)._2.success(())
      s.batches(1)._1 shouldBe List(entries(2)(1))
      List(fs(1), again).exists(_.isCompleted) shouldBe false
      s.batches(1)._2.complete(outcome)
      s.batches.size shouldBe 2
      if outcome.isSuccess then allAre(List(fs(1), again), true) else allFailWith(List(fs(1), again), boom)
      stillWorks(s)
    succeed

  test("a request for a key whose delete is under way waits for a delete of its own"):
    // The delete under way may have committed before the new request's repair read the object
    val s = Script()
    val fs = s.queueBehindOpenBatch(0)
    val again = s.delete(entries(1).head)
    s.batches(0)._2.success(())
    allAre(fs, true)
    again.isCompleted shouldBe false
    refuse(s.batches(1))
    s.lookups(0)._2.success(Map())
    allFailWith(List(again), RepairEntryGone(Key(0)))
    stillWorks(s)

  // ---- Deadlines ----

  test("a batch that never completes is given up after RepairDeadline, and the next batch runs"):
    val s = Script()
    val fs = s.queueBehindOpenBatch(2)
    s.deadlines.limits.distinct shouldBe List(StoreRepairer.RepairDeadline)
    s.deadlines.expire()
    allTimedOut(fs.take(1))
    // It may still commit, so its entry is not tried again
    s.singles shouldBe empty
    s.batchSizes shouldBe Vector(1, 2)
    // Its late commit changes nothing and starts nothing
    s.batches(0)._2.success(())
    allTimedOut(fs.take(1))
    s.batchSizes shouldBe Vector(1, 2)
    s.batches(1)._2.success(())
    allAre(fs.tail, true)

  test("a single delete that never completes gives up the rest of its batch, and the next batch runs"):
    val s = Script(maxPerBatch = 3)
    val fs = s.queueBehindOpenBatch(4)
    s.batches(0)._2.success(())
    s.batches(1)._2.failure(boom)
    s.singles(0)._2.success(())
    s.deadlines.expire()
    allAre(fs.slice(1, 2), true)
    allTimedOut(fs.slice(2, 4))
    s.singles.size shouldBe 2
    s.batchSizes shouldBe Vector(1, 3, 1)
    s.batches(2)._2.success(())
    allAre(fs.drop(4), true)

  test("deadlines built on a client pass results through and fail with RepairTimedOut"):
    val deadlines = RepairDeadlines(client)
    val limit = FiniteDuration(1, "hour")
    val none = FiniteDuration(0, "seconds")
    for
      done <- deadlines.within(limit, "done")(Future.successful(1))
      failed <- deadlines.within(limit, "failed")(Future.failed(boom)).failed
      threw <- deadlines.within(limit, "threw")(throw boom).failed
      hung <- deadlines.within(none, "hung")(Promise[Unit]().future).failed
    yield
      done shouldBe 1
      failed shouldBe boom
      threw shouldBe boom
      hung shouldBe RepairTimedOut("hung", none)

  // ---- Against a real ErrorTree ----

  private val storeId = StoreId(PoolId.BootstrapPoolId, 0.toByte)

  private def errorTree: Future[TieredKeyValueList] =
    client.getStoragePool(PoolId.BootstrapPoolId).map(_.errorTree)

  private def treeKey(i: Int): Key = Key(Array[Byte](0, i.toByte))

  private def put(tree: TieredKeyValueList, keys: Seq[Key], valueSize: Int): Future[Unit] =
    val tx = client.newRepairTransaction()
    tx.replaySafe("test")
    for
      _ <- tree.prepareUpdates(keys.toList.map(k => TKVLInsert(k, Value(new Array[Byte](valueSize)))), Nil)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield ()

  private def scanned(tree: TieredKeyValueList, keys: Seq[Key]): Future[Vector[Entry]] =
    Future.sequence(keys.toVector.map(k => tree.get(k).map(vs => k -> vs.get.revision)))

  private def deleteAll(repairer: StoreRepairer, tree: TieredKeyValueList, es: Vector[Entry],
                        entryPool: PoolId = PoolId.BootstrapPoolId): Vector[Future[Boolean]] =
    val deleter = EntryDeleter(RepairDeadlines(client))
    es.map: (key, revision) =>
      deleter.delete(key, revision, () => Future.successful(true),
        repairer.deleteEntriesIfUnchanged(entryPool, tree, _),
        (k, r) => repairer.deleteEntryIfUnchanged(entryPool, tree, r, k),
        repairer.entryRevisions(tree, _))

  private def repairer(seam: (PoolId, Transaction) => Unit = (_, _) => ()): StoreRepairer =
    StoreRepairer(client, NoStores, testingOnlyBeforeEntryDelete = seam)

  /** Entry deletes never reach the target */
  private object NoStores extends RepairTarget:
    import io.github.aspen_ddp.aspen.client.ObjectState
    import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ObjectPointer}
    import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}
    def repairableStoreIds: List[StoreId] = Nil
    def isRepairable(storeId: StoreId): Boolean = false
    def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
    def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit = ()
    def reconcile(sid: StoreId, s: RepairSnapshot, os: ObjectState, p: Promise[ReconcileResult]): Unit = ()
    def repairDelete(sid: StoreId, oid: ObjectId, sp: Array[Byte], completion: Promise[Unit]): Unit = ()

  atest("a batch with one rewritten entry keeps that entry and deletes the others"):
    val keys = (0 until 6).map(treeKey)
    var deletes = 0
    for
      tree <- errorTree
      _ <- put(tree, keys, 10)
      es <- scanned(tree, keys)
      _ <- put(tree, keys.slice(3, 4), 11)
      // The first entry goes alone, the other five together, then those of them not rewritten
      results <- Future.sequence(deleteAll(repairer((_, _) => deletes += 1), tree, es).map(_.transform(Success(_))))
      left <- Future.sequence(keys.map(tree.get))
    yield
      results.map(_.toOption) shouldBe Vector(Some(true), Some(true), Some(true), None, Some(true), Some(true))
      left.map(_.isDefined) shouldBe Vector(false, false, false, true, false, false)
      // One batch of one, then one of four. The refused batch is aborted before its commit
      deletes shouldBe 2

  atest("an entry already gone fails with RepairEntryGone, one rewritten does not, and the rest of the batch goes"):
    val keys = (0 until 4).map(treeKey)
    val r = repairer()
    for
      tree <- errorTree
      _ <- put(tree, keys, 10)
      es <- scanned(tree, keys)
      _ <- put(tree, keys.slice(2, 3), 11)
      _ <- r.deleteEntryIfUnchanged(PoolId.BootstrapPoolId, tree, es(1)._2, keys(1))
      _ <- waitForTransactionsToComplete()
      goneSingly <- r.deleteEntryIfUnchanged(PoolId.BootstrapPoolId, tree, es(1)._2, keys(1)).failed
      rewrittenSingly <- r.deleteEntryIfUnchanged(PoolId.BootstrapPoolId, tree, es(2)._2, keys(2)).failed
      results <- Future.sequence(deleteAll(r, tree, es).map(_.transform(Success(_))))
      left <- Future.sequence(keys.map(tree.get))
    yield
      goneSingly shouldBe RepairEntryGone(keys(1))
      rewrittenSingly should not be a [RepairEntryGone]
      results(0) shouldBe Success(true)
      results(1).failed.get shouldBe RepairEntryGone(keys(1))
      results(2).failed.get should not be a [RepairEntryGone]
      results(3) shouldBe Success(true)
      left.map(_.isDefined) shouldBe Vector(false, false, true, false)

  atest("a batch about another pool is tracked, and one in the bootstrap pool's own trees is not"):
    val keys = (0 until 4).map(treeKey)
    var tracked: Vector[(PoolId, Boolean)] = Vector.empty
    val r = repairer((pool, tx) => tracked = tracked :+ (pool, tx.missedUpdateTrackingEnabled))
    val other = PoolId(new UUID(7, 7))
    for
      tree <- errorTree
      _ <- put(tree, keys, 10)
      es <- scanned(tree, keys)
      _ <- r.deleteEntriesIfUnchanged(other, tree, es.take(2).toList)
      _ <- r.deleteEntriesIfUnchanged(PoolId.BootstrapPoolId, tree, es.drop(2).toList)
      left <- Future.sequence(keys.map(tree.get))
    yield
      tracked shouldBe Vector(other -> true, PoolId.BootstrapPoolId -> false)
      left.flatten shouldBe empty

  /** Tier 0's nodes in order, with how many entries each holds */
  private def leafSizes(tree: TieredKeyValueList): Future[Vector[Int]] =
    var leaves: Vector[KeyValueObjectPointer] = Vector.empty
    for
      walk <- tree.foreachNode: (tier, ptr) =>
        if tier == 0 then leaves = leaves :+ ptr
        Future.unit
      states <- Future.sequence(leaves.map(client.read(_)))
    yield
      walk.complete shouldBe true
      states.map(_.contents.size)

  atest("deleting every entry of a tree of several nodes leaves no empty node but the head"):
    val keys = (0 until 120).map(treeKey)
    for
      tree <- errorTree
      _ <- put(tree, keys, 30 * 1024)
      before <- leafSizes(tree)
      es <- scanned(tree, keys)
      // Shuffled, so that a node's entries are spread over the batches
      results <- Future.sequence(deleteAll(repairer(), tree, Random(1).shuffle(es)))
      _ <- waitForTransactionsToComplete()
      after <- leafSizes(tree)
    yield
      before.size should be > 3
      before should not contain 0
      results.distinct shouldBe Vector(true)
      after shouldBe Vector(0)

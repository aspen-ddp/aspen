package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.client.{ObjectAllocator, Transaction, TransactionAborted, UnpinnedTransaction}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon}
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceSetId
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, KeyOrdering, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.store.backend.{MapBackend, RocksDBConfig}
import org.scalatest.Assertion

import scala.collection.immutable.TreeMap
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.util.Random

/** Helpers for the batch update (`prepareUpdates`) suites */
abstract class TKVLBatchSuiteSupport extends TreeKindSuiteBase:

  protected def inserts(ks: List[Key], mustNotExist: Boolean = false): List[TKVLInsert] =
    ks.map(k => TKVLInsert(k, value(k.bytes.last), mustNotExist))

  /** One batch in a transaction of its own. Finalization is not waited for. */
  protected def batch(tree: Tree, ins: List[TKVLInsert], dels: List[Key]): Future[Unit] =
    inTransaction(tx => tree.prepareUpdates(ins, dels)(using tx))

  /** `batch`, then every split, join and removal it started is finalized, for tests that look at the tree's shape */
  protected def batchAndFinalize(tree: Tree, ins: List[TKVLInsert], dels: List[Key]): Future[Unit] =
    batch(tree, ins, dels).flatMap(_ => waitForTransactionsToComplete())

  /** Tier-0 nodes left empty, other than the head of the tier, which is never removed */
  protected def emptyNodes(nodes: List[ListNode]): List[ListNode] = nodes.drop(1).filter(_.entries.isEmpty)

  /** The nodes below the top tier that no entry of the tier above names, from `allTiers` */
  protected def unindexed(tiers: List[List[ListNode]]): List[ListNode] =
    tiers.sliding(2).toList.flatMap:
      case List(upper, lower) =>
        val named = upper.flatMap(_.entries.map((_, v) => ObjectPointer(v.bytes).id)).toSet
        lower.filterNot(n => named.contains(n.pointer.id))
      case _ => Nil

/** Batch updates whose outcome depends on node sizes, and so on the pool's IDA: splits, joins and removals, run against
  * both tree kinds once per IDA (see the subclasses below)
  */
abstract class TKVLBatchSuiteBase extends TKVLBatchSuiteSupport:

  import TreeKindSuiteBase.Op

  for kind <- TreeKind.values do

    atest(s"$kind: a batch on an empty tree too large for one node builds a list of nodes and the tiers above it"):
      val all = keys(1 to 60)
      for
        (tree, rm) <- newTree(kind)
        _ <- batchAndFinalize(tree, inserts(all), Nil)
        tiers <- allTiers(kind, rm)
        entries <- tree.entries()
        values <- Future.sequence(all.map(tree.get))
      yield
        assert(tiers.size >= 2)
        assert(tiers.last.size > 5)
        assert(ofKind(kind, tiers.flatten))
        assert(entries == expectedEntries(all))
        assert(values == all.map(k => Some(value(k.bytes.last).bytes.toList)))

    atest(s"$kind: one batch inserts, overwrites and deletes across many nodes and tiers"):
      val initial = keys(1 to 40)
      val added = keys(41 to 90)
      val overwritten = keys(2 to 40 by 3)
      val deleted = keys(3 to 40 by 6) ++ keys(200 to 203)
      for
        (tree, rm) <- newTree(kind)
        _ <- batchAndFinalize(tree, inserts(initial), Nil)
        nodesBefore <- tier0Nodes(kind, rm)
        _ <- batchAndFinalize(tree, inserts(added) ++ overwritten.map(k => TKVLInsert(k, value(99))), deleted)
        nodesAfter <- tier0Nodes(kind, rm)
        entries <- tree.entries()
        n <- numTiers(rm)
      yield
        val expected = TreeMap.from(expectedEntries(initial ++ added))(using ordering) ++
          overwritten.map(k => k -> value(99).bytes.toList) -- deleted
        assert(entries == expected.toList)
        assert(nodesBefore.size > 3)
        assert(nodesAfter.size > nodesBefore.size)
        assert(n >= 1)

    atest(s"$kind: a batch emptying adjacent nodes leaves none of them in the list"):
      val all = keys(1 to 40)
      val middle = keys(5 to 32)
      for
        (tree, rm) <- newTree(kind)
        _ <- batchAndFinalize(tree, inserts(all), Nil)
        nodesBefore <- tier0Nodes(kind, rm)
        _ <- batchAndFinalize(tree, Nil, middle)
        nodesAfter <- tier0Nodes(kind, rm)
        entries <- tree.entries()
      yield
        assert(nodesAfter.size < nodesBefore.size)
        assert(emptyNodes(nodesAfter).isEmpty)
        assert(entries == expectedEntries(all.filterNot(middle.contains)))

    // Each batch of the ascending inserts splits the last tier-0 node into several, whose split finalization actions
    // insert into one upper-tier node in parallel and so can leave it over the node size; the deletes then run join,
    // tail-removal and root-reduction actions concurrently, all the way down. Idle, each finalization takes under a
    // second; in a full run under heavy CPU load it took up to 28 s, so the limits only catch a hang
    atest(s"$kind: batches growing a tree past tier 2 index every node, and deleting every key reduces it to tier 0"):
      val all = keys(1 to 500)
      def inBatches(update: (List[Key], Transaction) => Future[Unit]): Future[Unit] =
        all.grouped(50).foldLeft(Future.unit)((prev, group) => prev.flatMap(_ => inTransaction(update(group, _))))
      for
        (tree, rm) <- newTree(kind)
        _ <- inBatches((ks, tx) => tree.prepareUpdates(inserts(ks), Nil)(using tx))
        _ <- within(120.seconds, "finalization of the inserts")(waitForTransactionsToComplete())
        grown <- allTiers(kind, rm)
        _ <- inBatches((ks, tx) => tree.prepareUpdates(Nil, ks)(using tx))
        _ <- within(120.seconds, "finalization of the deletes")(waitForTransactionsToComplete())
        emptied <- allTiers(kind, rm)
      yield
        assert(grown.size > 2)
        assert(unindexed(grown).isEmpty)
        assert(emptied.map(_.size) == List(1))
        assert(emptied.head.head.entries.isEmpty)

  for kind <- TreeKind.values do
    atest(s"$kind: random batches match a TreeMap model"):
      val rand = new Random(0xba7c4)
      val batchKeySpace = 160

      def randomBatch(setPercent: Int): (List[TKVLInsert], List[Key]) =
        val ops = randomOps(rand, 1 + rand.nextInt(if rand.nextInt(4) == 0 then 60 else 10), batchKeySpace, setPercent)
          .groupBy { case Op.Set(k, _) => k; case Op.Delete(k) => k }.values.map(_.head).toList
        (ops.collect { case Op.Set(k, v) => TKVLInsert(k, v) }, ops.collect { case Op.Delete(k) => k })

      // A batch can collide with a finalization action still rewriting one of its nodes and abort, having changed
      // nothing. Callers retry, as this does.
      def retried(tree: Tree, ins: List[TKVLInsert], dels: List[Key], attempts: Int = 10): Future[Unit] =
        batch(tree, ins, dels).recoverWith:
          case _: TransactionAborted if attempts > 1 => retried(tree, ins, dels, attempts - 1)

      // `count` batches, one transaction each, without waiting for finalization in between (a descent tolerates upper
      // tiers that finalization has not caught up with). Then everything is finalized and the tree checked.
      def phase(tree: Tree, rm: RootManager, model: TreeMap[Key, List[Byte]], count: Int,
                setPercent: Int): Future[(TreeMap[Key, List[Byte]], Int)] =
        val batches = List.fill(count)(randomBatch(setPercent))
        val next = batches.foldLeft(model)((m, b) => m ++ b._1.map(i => i.key -> i.value.bytes.toList) -- b._2)
        for
          _ <- batches.foldLeft(Future.unit)((prev, b) => prev.flatMap(_ => retried(tree, b._1, b._2)))
          _ <- waitForTransactionsToComplete()
          entries <- tree.entries()
          nodes <- tier0Nodes(kind, rm)
        yield
          assert(entries == next.toList)
          (next, nodes.size)

      for
        (tree, rm) <- newTree(kind)
        // Growing batches, then mostly deleting ones, so that nodes both split and empty
        (grown, grownNodes) <- phase(tree, rm, TreeMap.empty(using ordering), 12, 60)
        (model, shrunkNodes) <- phase(tree, rm, grown, 8, 15)
        _ <- readsMatch(tree, model, batchKeySpace)
      yield
        assert(grownNodes > 3)
        assert(shrunkNodes < grownNodes)
        assert(model.nonEmpty)

/** Every node is a whole copy of its object */
class TKVLBatchSuite extends TKVLBatchSuiteBase:
  def nodeSize(kind: TreeKind): Int = kind match
    case TreeKind.KeyValueObjects => 400
    case TreeKind.DataObjects => 200

/** Classic Reed-Solomon, as `ReedSolomonTreeKindParitySuite` */
class ReedSolomonTKVLBatchSuite extends TKVLBatchSuiteBase:
  override def testIda: IDA = ReedSolomon(5, 3, 4)

  def nodeSize(kind: TreeKind): Int = kind match
    case TreeKind.KeyValueObjects => 200
    case TreeKind.DataObjects => 200

/** Batch requirement and validation checks, which do not depend on the pool's IDA */
class TKVLBatchRequirementSuite extends TKVLBatchSuiteSupport:
  def nodeSize(kind: TreeKind): Int = kind match
    case TreeKind.KeyValueObjects => 400
    case TreeKind.DataObjects => 200

  for kind <- TreeKind.values do

    atest(s"$kind: a batch changes several keys of one node in one transaction"):
      for
        (tree, rm) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        _ <- batch(tree, inserts(List(Key(4))) :+ TKVLInsert(Key(2), value(77)), List(Key(1), Key(3)))
        nodes <- tier0Nodes(kind, rm)
        entries <- tree.entries()
      yield
        assert(nodes.size == 1)
        assert(entries == List(Key(2) -> value(77).bytes.toList, Key(4) -> value(4).bytes.toList))

    atest(s"$kind: a batch rejects a key inserted twice or both inserted and deleted, staging nothing"):
      for
        (tree, _) <- newTree(kind)
        tx = client.newTransaction()
        twice <- tree.prepareUpdates(inserts(List(Key(5), Key(5))), Nil)(using tx).failed
        both <- tree.prepareUpdates(inserts(List(Key(5))), List(Key(5)))(using tx).failed
      yield
        assert(twice.isInstanceOf[IllegalArgumentException])
        assert(both.isInstanceOf[IllegalArgumentException])
        assert(tx.isEmpty)

    atest(s"$kind: an insert requiring its key not to exist fails the batch if the key exists, or was inserted since"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        // The key is in the node the batch reads
        tx = client.newTransaction()
        err <- tree.prepareUpdates(inserts(List(Key(9))) ++ inserts(List(Key(2)), mustNotExist = true), Nil)(using tx)
          .failed
        aborted <- tx.result.failed
        // The key is inserted between the batch's read and its commit
        raced = TestTransactions.replaySafe(client.newTransaction())
        _ <- tree.prepareUpdates(inserts(List(Key(5)), mustNotExist = true), Nil)(using raced)
        _ <- inTransaction(rtx => tree.set(Key(5), value(55))(using rtx))
        racedFailed <- raced.commit().map(_ => false).recover(_ => true)
        entries <- tree.entries()
      yield
        assert(err.isInstanceOf[KeyAlreadyExists])
        assert(aborted.isInstanceOf[KeyAlreadyExists])
        assert(racedFailed)
        assert(entries == expectedEntries(keys(1 to 3)) :+ (Key(5) -> value(55).bytes.toList))

    atest(s"$kind: retrying an allocate-and-insert whose key must not exist inserts it exactly once"):
      // Each attempt allocates an object and stores its pointer, as callers storing new objects in a tree do. A
      // retry of an attempt that did commit fails rather than storing a second pointer.
      def attempt(tree: Tree): Future[Option[ObjectPointer]] =
        val tx = TestTransactions.replaySafe(client.newTransaction())
        val f = for
          pool <- client.getStoragePool(Radicle.poolId)
          ptr <- pool.allocator.allocateDataObject(io.github.aspen_ddp.aspen.common.DataBuffer(Array[Byte](1)))(using tx)
          _ <- tree.prepareUpdates(List(TKVLInsert(Key(7), Value(ptr.toArray), requireDoesNotExist = true)), Nil)(using tx)
          _ <- tx.commit()
        yield
          Some(ptr)
        f.recover { case _: KeyAlreadyExists => None }
      for
        (tree, _) <- newTree(kind)
        first <- attempt(tree)
        second <- attempt(tree)
        stored <- tree.get(Key(7))
      yield
        assert(first.isDefined)
        assert(second.isEmpty)
        assert(stored == first.map(_.toArray.toList))

    /** Puts `k` -> `v` through the client's retry loop. The first attempt stages its put, then lets `race` commit a
      * competing write of `k` before committing. Returns the first attempt's failure and the number of attempts.
      */
    def racedPut(tree: Tree, k: Key, v: Value, race: () => Future[Unit]): Future[(Option[Throwable], Int)] =
      var attempts = 0
      var firstFailure: Option[Throwable] = None
      client.retryStrategy.retryUntilSuccessful:
        attempts += 1
        val first = attempts == 1
        val tx = TestTransactions.replaySafe(client.newTransaction())
        val f = for
          _ <- tree.set(k, v)(using tx)
          _ <- if first then race() else Future.unit
          _ <- tx.commit()
        yield ()
        f.recoverWith:
          case e if first =>
            firstFailure = Some(e)
            Future.failed(e)
      .map(_ => (firstFailure, attempts))

    atest(s"$kind: a Checked put that loses a race to another writer of the key aborts and succeeds on retry"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        (failure, attempts) <- racedPut(tree, Key(2), value(22),
          () => inTransaction(rtx => tree.set(Key(2), value(21))(using rtx)))
        stored <- tree.get(Key(2))
      yield
        assert(failure.isDefined)
        assert(!failure.get.isInstanceOf[KeyAlreadyExists])
        assert(attempts == 2)
        assert(stored == Some(value(22).bytes.toList))

    atest(s"$kind: a Checked put racing a concurrent insert of the same absent key retries, never KeyAlreadyExists"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        (failure, attempts) <- racedPut(tree, Key(5), value(52),
          () => inTransaction(rtx => tree.set(Key(5), value(51))(using rtx)))
        stored <- tree.get(Key(5))
      yield
        assert(failure.isDefined)
        assert(!failure.get.isInstanceOf[KeyAlreadyExists])
        assert(attempts == 2)
        assert(stored == Some(value(52).bytes.toList))

    /** True if `v`'s last byte is below `b`, as a conditional insert's predicate */
    // Replaces a held value below `b` with value(b), the insert's own value in every use
    def below(b: Int)(held: Value): Option[Value] = Option.when(held.bytes.last < b)(value(b))

    atest(s"$kind: a conditional insert replaces a held value only where its function accepts it"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        _ <- batch(tree, List(TKVLInsert(Key(1), value(11), replaces = Some(below(11))),
                              TKVLInsert(Key(2), value(0), replaces = Some(below(0))),
                              TKVLInsert(Key(5), value(5), replaces = Some(_ => None))), Nil)
        entries <- tree.entries()
      yield
        assert(entries == List(Key(1) -> value(11).bytes.toList, Key(2) -> value(2).bytes.toList,
                               Key(3) -> value(3).bytes.toList, Key(5) -> value(5).bytes.toList))

    atest(s"$kind: a conditional insert writes the value its function chooses for a held key"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        _ <- batch(tree, List(TKVLInsert(Key(2), value(9), replaces = Some(_ => Some(value(7)))),
                              TKVLInsert(Key(5), value(5), replaces = Some(_ => Some(value(8))))), Nil)
        entries <- tree.entries()
      yield
        withClue("a held key takes the chosen value, an absent one the insert's own: "):
          assert(entries == List(Key(1) -> value(1).bytes.toList, Key(2) -> value(7).bytes.toList,
                                 Key(3) -> value(3).bytes.toList, Key(5) -> value(5).bytes.toList))

    atest(s"$kind: a batch whose conditional inserts all decline stages nothing"):
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        tx = client.newTransaction()
        _ <- tree.prepareUpdates(List(TKVLInsert(Key(2), value(9), replaces = Some(_ => None))), Nil)(using tx)
      yield
        assert(tx.isEmpty)

    atest(s"$kind: a conditional insert that loses a race to another writer of the key aborts, and its retry decides again"):
      var attempts = 0
      var firstFailed = false
      for
        (tree, _) <- newTree(kind)
        _ <- batch(tree, inserts(keys(1 to 3)), Nil)
        _ <- client.retryStrategy.retryUntilSuccessful:
          attempts += 1
          val tx = TestTransactions.replaySafe(client.newTransaction())
          for
            _ <- tree.prepareUpdates(List(TKVLInsert(Key(2), value(30), replaces = Some(below(30)))), Nil)(using tx)
            _ <- if attempts == 1 then inTransaction(rtx => tree.set(Key(2), value(40))(using rtx)) else Future.unit
            _ <- if tx.isEmpty then Future.unit
                 else tx.commit().map(_ => ()).recoverWith:
                   case e =>
                     firstFailed = attempts == 1
                     Future.failed(e)
          yield ()
        stored <- tree.get(Key(2))
      yield
        assert(firstFailed)
        assert(attempts == 2)
        assert(stored == Some(value(40).bytes.toList))

  test("a conditional insert takes no other requirement"):
    assertThrows[IllegalArgumentException](
      TKVLInsert(Key(1), value(1), requireDoesNotExist = true, replaces = Some(Some(_))))

  atest("KeyValueObjects: a delete at a revision deletes only the key as read, else aborts with KeyNotAtRevision"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(1 to 3)), Nil)(using tx))
      vs1 <- t.get(Key(1)).map(_.get)
      vs2 <- t.get(Key(2)).map(_.get)
      // Key 2 changes after it was read
      _ <- inTransaction(tx => t.set(Key(2), value(22))(using tx))
      stale = client.newTransaction()
      err <- t.prepareUpdates(inserts(List(Key(9))), Nil, List(Key(2) -> vs2.revision))(using stale).failed
      aborted <- stale.result.failed
      // Key 1 goes after it was read
      _ <- inTransaction(tx => t.delete(Key(1))(using tx))
      gone = client.newTransaction()
      goneErr <- t.prepareUpdates(Nil, Nil, List(Key(1) -> vs1.revision))(using gone).failed
      // At the revision as read: deleted
      vs3 <- t.get(Key(3)).map(_.get)
      _ <- inTransaction(tx => t.prepareUpdates(Nil, Nil, List(Key(3) -> vs3.revision))(using tx))
      rejected <- t.prepareUpdates(Nil, List(Key(2)), List(Key(2) -> vs2.revision))(using client.newTransaction())
        .failed
      entries <- t.get(Key(2)).map(_.map(_.value.bytes.toList))
      left <- Future.sequence(List(Key(1), Key(3), Key(9)).map(t.get))
    yield
      assert(err.isInstanceOf[KeyNotAtRevision])
      assert(aborted.isInstanceOf[KeyNotAtRevision])
      assert(goneErr.isInstanceOf[KeyNotAtRevision])
      assert(rejected.isInstanceOf[IllegalArgumentException])
      assert(entries == Some(value(22).bytes.toList))
      assert(left == List(None, None, None))

  atest("KeyValueObjects: a revision check writes nothing and commits only while every key is still as read"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(1 to 3)), Nil)(using tx))
      vs1 <- t.get(Key(1)).map(_.get)
      vs2 <- t.get(Key(2)).map(_.get)
      // Unchanged: commits, writing nothing
      ok = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareRequireRevisions(List(Key(1) -> vs1.revision, Key(2) -> vs2.revision))(using ok)
      _ <- ok.commit()
      after <- t.get(Key(1)).map(_.get)
      // Changed between the check and its commit: the commit fails
      raced = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareRequireRevisions(List(Key(1) -> vs1.revision, Key(2) -> vs2.revision))(using raced)
      _ <- inTransaction(tx => t.set(Key(2), value(22))(using tx))
      racedFailed <- raced.commit().map(_ => false).recover(_ => true)
      // Changed before the check: fails at once
      stale = client.newTransaction()
      err <- t.prepareRequireRevisions(List(Key(2) -> vs2.revision))(using stale).failed
    yield
      assert(after.revision == vs1.revision)
      assert(racedFailed)
      assert(err.isInstanceOf[KeyNotAtRevision])

  /** A KeyValue-object tree holding keys 1 to 3, all in one node */
  private def kvTreeOf123(): Future[TieredKeyValueList] =
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(1 to 3)), Nil)(using tx))
    yield
      t

  atest("KeyValueObjects: a batch requiring a key at a revision commits, with writes to its node, while it is unchanged"):
    for
      t <- kvTreeOf123()
      vs2 <- t.get(Key(2)).map(_.get)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(List(Key(5))), Nil,
             requireAtRevision = List(Key(2) -> vs2.revision))(using tx))
      added <- t.get(Key(5))
      after <- t.get(Key(2)).map(_.get)
    yield
      assert(added.map(_.value.bytes.toList) == Some(value(5).bytes.toList))
      assert(after.revision == vs2.revision)

  atest("KeyValueObjects: a batch requiring a key at a revision fails after a competing write of the key"):
    for
      t <- kvTreeOf123()
      vs2 <- t.get(Key(2)).map(_.get)
      // Written between the check and its commit: the commit fails
      raced = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(inserts(List(Key(5))), Nil, requireAtRevision = List(Key(2) -> vs2.revision))(using raced)
      _ <- inTransaction(tx => t.set(Key(2), value(22))(using tx))
      racedErr <- raced.commit().failed
      // Written before the check: fails at once
      stale = client.newTransaction()
      staleErr <- t.prepareUpdates(inserts(List(Key(6))), Nil,
                    requireAtRevision = List(Key(2) -> vs2.revision))(using stale).failed
      staleAborted <- stale.result.failed
      left <- Future.sequence(List(Key(5), Key(6)).map(t.get))
    yield
      assert(racedErr.isInstanceOf[TransactionAborted])
      assert(staleErr == KeyNotAtRevision(Key(2), vs2.revision))
      assert(staleAborted == KeyNotAtRevision(Key(2), vs2.revision))
      assert(left == List(None, None))

  atest("KeyValueObjects: a batch requiring a key absent fails when the key appears"):
    for
      t <- kvTreeOf123()
      raced = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(inserts(List(Key(5))), Nil, requireAbsent = List(Key(4)))(using raced)
      _ <- inTransaction(tx => t.set(Key(4), value(4))(using tx))
      racedErr <- raced.commit().failed
      stale = client.newTransaction()
      staleErr <- t.prepareUpdates(inserts(List(Key(5))), Nil, requireAbsent = List(Key(4)))(using stale).failed
      added <- t.get(Key(5))
    yield
      assert(racedErr.isInstanceOf[TransactionAborted])
      assert(staleErr == KeyNotAbsent(Key(4)))
      assert(added.isEmpty)

  atest("KeyValueObjects: a batch of requirements only is no pin and commits only when marked replay-safe"):
    for
      t <- kvTreeOf123()
      vs1 <- t.get(Key(1)).map(_.get)
      marked = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(Nil, Nil, requireAtRevision = List(Key(1) -> vs1.revision),
             requireAbsent = List(Key(4)))(using marked)
      _ <- marked.commit()
      unmarked = client.newTransaction()
      _ <- t.prepareUpdates(Nil, Nil, requireAtRevision = List(Key(1) -> vs1.revision),
             requireAbsent = List(Key(4)))(using unmarked)
      err <- unmarked.commit().failed
      after <- t.get(Key(1)).map(_.get)
    yield
      assert(err.isInstanceOf[UnpinnedTransaction])
      assert(after.revision == vs1.revision)

  atest("KeyValueObjects: on an empty tree a key required at a revision fails with KeyNotAtRevision"):
    val rev = io.github.aspen_ddp.aspen.common.objects.ObjectRevision.Null
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      err <- t.prepareUpdates(inserts(List(Key(1))), Nil, requireAtRevision = List(Key(2) -> rev))(
               using client.newTransaction()).failed
      entries <- t.get(Key(1))
    yield
      assert(err == KeyNotAtRevision(Key(2), rev))
      assert(entries.isEmpty)

  atest("DataObjects: a batch requirement fails with UnsupportedRequirement"):
    for
      (tree, rm) <- newTree(TreeKind.DataObjects)
      _ <- batch(tree, inserts(keys(1 to 3)), Nil)
      err <- new TierEngine(client, rm).prepareUpdates(List(BatchOp.Require(Key(4), None)))(
               using client.newTransaction()).failed
    yield
      assert(err.isInstanceOf[UnsupportedRequirement])

  // ---------------------------------------------------------------------------------------------------------------
  // prepareUpdatesReporting: the batch reports what each insert's tier-0 node held

  atest("KeyValueObjects: prepareUpdatesReporting reports held and absent keys"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(List(Key(1), Key(3))), Nil)(using tx))
      held1 <- t.get(Key(1))
      held3 <- t.get(Key(3))
      tx = TestTransactions.replaySafe(client.newTransaction())
      reported <- t.prepareUpdatesReporting(keys(1 to 3).map(k => TKVLInsert(k, value(10 + k.bytes.last))), Nil)(
                    using tx)
      _ <- tx.commit()
      after <- Future.sequence(keys(1 to 3).map(t.get))
    yield
      assert(held1.isDefined && held3.isDefined)
      assert(reported == Map(Key(1) -> held1, Key(2) -> None, Key(3) -> held3))
      assert(after.map(_.map(_.value.bytes.toList)) == List(11, 12, 13).map(i => Some(value(i).bytes.toList)))

  atest("KeyValueObjects: prepareUpdatesReporting reports a key whose conditional insert declines"):
    for
      t <- kvTreeOf123()
      held2 <- t.get(Key(2))
      tx = client.newTransaction()
      reported <- t.prepareUpdatesReporting(List(TKVLInsert(Key(2), value(9), replaces = Some(_ => None))), Nil)(
                    using tx)
    yield
      assert(held2.isDefined)
      assert(reported == Map(Key(2) -> held2))
      assert(tx.isEmpty)

  atest("KeyValueObjects: prepareUpdatesReporting stages the requirements of prepareUpdates"):
    for
      t <- kvTreeOf123()
      raced = TestTransactions.replaySafe(client.newTransaction())
      reported <- t.prepareUpdatesReporting(List(TKVLInsert(Key(2), value(20))), Nil)(using raced)
      _ <- inTransaction(tx => t.set(Key(2), value(22))(using tx))
      racedErr <- raced.commit().failed
      after <- t.get(Key(2))
    yield
      assert(reported(Key(2)).isDefined)
      assert(racedErr.isInstanceOf[TransactionAborted])
      assert(after.map(_.value.bytes.toList) == Some(value(22).bytes.toList))

  atest("KeyValueObjects: prepareUpdatesReporting on an empty tree reports every key absent"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      tx = TestTransactions.replaySafe(client.newTransaction())
      reported <- t.prepareUpdatesReporting(inserts(List(Key(1), Key(2))), List(Key(3)))(using tx)
      _ <- tx.commit()
      after <- Future.sequence(List(Key(1), Key(2)).map(t.get))
    yield
      assert(reported == Map(Key(1) -> None, Key(2) -> None))
      assert(after.map(_.map(_.value.bytes.toList)) == List(1, 2).map(i => Some(value(i).bytes.toList)))

  atest("DataObjects: prepareUpdatesReporting fails with UnsupportedRequirement and stages nothing"):
    for
      (tree, rm) <- newTree(TreeKind.DataObjects)
      _ <- batch(tree, inserts(keys(1 to 3)), Nil)
      t = new TieredKeyValueList(client, rm)
      tx = client.newTransaction()
      err <- t.prepareUpdatesReporting(inserts(List(Key(5))), Nil)(using tx).failed
    yield
      assert(err.isInstanceOf[UnsupportedRequirement])
      assert(tx.isEmpty)

  // ---------------------------------------------------------------------------------------------------------------
  // Batches on an empty tree (no root node): requirements are kept, never dropped

  atest("KeyValueObjects: on an empty tree an AtRevision put fails with KeyNotAtRevision, writing nothing"):
    val rev = io.github.aspen_ddp.aspen.common.objects.ObjectRevision.Null
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      tx = client.newTransaction()
      err <- t.prepareUpdates(inserts(List(Key(1))) :+ TKVLInsert(Key(2), value(2), requiredRevision = Some(rev)),
               Nil)(using tx).failed
      aborted <- tx.result.failed
      root <- rm.getRoot()
    yield
      assert(err == KeyNotAtRevision(Key(2), rev))
      assert(aborted == err)
      assert(root.orootObject.isEmpty)

  atest("KeyValueObjects: on an empty tree a delete at a revision fails with KeyNotAtRevision"):
    val rev = io.github.aspen_ddp.aspen.common.objects.ObjectRevision.Null
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      tx = client.newTransaction()
      err <- t.prepareUpdates(inserts(List(Key(1))), Nil, deletesAtRevision = List(Key(2) -> rev))(using tx).failed
      aborted <- tx.result.failed
      root <- rm.getRoot()
    yield
      assert(err == KeyNotAtRevision(Key(2), rev))
      assert(aborted == err)
      assert(root.orootObject.isEmpty)

  atest("KeyValueObjects: on an empty tree a requireAbsent batch without puts aborts when another transaction creates the first node holding the key"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      raced = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(Nil, List(Key(7)), requireAbsent = List(Key(4)))(using raced)
      staged = !raced.isEmpty
      _ <- inTransaction(tx => t.set(Key(4), value(4))(using tx))
      racedErr <- raced.commit().failed
      held <- t.get(Key(4))
    yield
      assert(staged)
      assert(racedErr.isInstanceOf[TransactionAborted])
      assert(held.map(_.value.bytes.toList) == Some(value(4).bytes.toList))

  atest("KeyValueObjects: on an empty tree a requireAbsent batch without puts commits while the tree stays empty, and is no pin"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      marked = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(Nil, Nil, requireAbsent = List(Key(4)))(using marked)
      _ <- marked.commit()
      unmarked = client.newTransaction()
      _ <- t.prepareUpdates(Nil, Nil, requireAbsent = List(Key(4)))(using unmarked)
      err <- unmarked.commit().failed
      root <- rm.getRoot()
    yield
      assert(err.isInstanceOf[UnpinnedTransaction])
      assert(root.orootObject.isEmpty)

  atest("KeyValueObjects: a requireAbsent batch without puts that finds the tree no longer empty is planned against its node"):
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.set(Key(1), value(1))(using tx))
      // The batch's descent sees the tree as it was before the first insert
      stale = new StaleEmptyRootManager(rm)
      tx = TestTransactions.replaySafe(client.newTransaction())
      err <- new TierEngine(client, stale).prepareUpdates(List(BatchOp.Require(Key(1), None)))(using tx).failed
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- new TierEngine(client, new StaleEmptyRootManager(rm)).prepareUpdates(
             List(BatchOp.Require(Key(4), None)))(using tx2)
      _ <- tx2.commit()
    yield
      assert(err == KeyNotAbsent(Key(1)))

  for kind <- TreeKind.values do
    atest(s"$kind: of two batches creating the first node of an empty tree, exactly one commits"):
      for
        (tree, _) <- newTree(kind)
        tx1 = TestTransactions.replaySafe(client.newTransaction())
        tx2 = TestTransactions.replaySafe(client.newTransaction())
        _ <- tree.prepareUpdates(inserts(List(Key(1))), Nil)(using tx1)
        _ <- tree.prepareUpdates(inserts(List(Key(2))), Nil)(using tx2)
        _ <- tx1.commit()
        err <- tx2.commit().failed
        entries <- tree.entries()
      yield
        assert(err.isInstanceOf[TransactionAborted])
        assert(entries == expectedEntries(List(Key(1))))

  atest("DataObjects: on an empty tree a requirement, a delete at a revision or an AtRevision put fails with UnsupportedRequirement"):
    val rev = io.github.aspen_ddp.aspen.common.objects.ObjectRevision.Null
    for
      (_, rm) <- newTree(TreeKind.DataObjects)
      engine = new TierEngine(client, rm)
      tx = client.newTransaction()
      absent <- engine.prepareUpdates(List(BatchOp.Require(Key(4), None)))(using tx).failed
      atRev <- engine.prepareUpdates(List(BatchOp.Require(Key(4), Some(rev))))(using tx).failed
      remove <- engine.prepareUpdates(List(BatchOp.Remove(Key(4), Some(rev))))(using tx).failed
      put <- engine.prepareUpdates(List(BatchOp.Put(Key(4), value(4), PutRequirement.AtRevision(rev))))(using tx)
               .failed
    yield
      assert(List(absent, atRev, remove, put).forall(_.isInstanceOf[UnsupportedRequirement]))
      assert(tx.isEmpty)

  test("planEmptyTree keeps every requirement of a batch on an empty tree"):
    import ListBatch.EmptyTreePlan
    val rev = io.github.aspen_ddp.aspen.common.objects.ObjectRevision.Null
    val kv = TreeKind.KeyValueObjects
    // Value compares by identity, so the plans' contents are compared against these instances
    val (v1, v2) = (value(1), value(2))
    val put = BatchOp.Put(Key(1), v1, PutRequirement.Checked)
    val newPut = BatchOp.Put(Key(2), v2, PutRequirement.MustNotExist)
    val plan = ListBatch.planEmptyTree
    assert(plan(kv, List(put, newPut, BatchOp.Remove(Key(3)), BatchOp.Require(Key(4), None))) ==
      EmptyTreePlan.CreateInitialNode(Map(Key(1) -> v1, Key(2) -> v2)))
    assert(plan(kv, List(put, BatchOp.Put(Key(5), value(5), PutRequirement.AtRevision(rev)))) ==
      EmptyTreePlan.Fail(KeyNotAtRevision(Key(5), rev)))
    assert(plan(kv, List(put, BatchOp.Remove(Key(5), Some(rev)))) == EmptyTreePlan.Fail(KeyNotAtRevision(Key(5), rev)))
    assert(plan(kv, List(BatchOp.Require(Key(5), Some(rev)))) == EmptyTreePlan.Fail(KeyNotAtRevision(Key(5), rev)))
    assert(plan(kv, List(BatchOp.Remove(Key(3)), BatchOp.Require(Key(4), None))) == EmptyTreePlan.RequireEmpty)
    assert(plan(kv, List(BatchOp.Require(Key(4), None))) == EmptyTreePlan.RequireEmpty)
    assert(plan(kv, List(BatchOp.Remove(Key(3)))) == EmptyTreePlan.Unchanged)
    for op <- List(BatchOp.Require(Key(4), None), BatchOp.Require(Key(4), Some(rev)), BatchOp.Remove(Key(4), Some(rev)),
                   BatchOp.Put(Key(4), value(4), PutRequirement.AtRevision(rev))) do
      plan(TreeKind.DataObjects, List(put, op)) match
        case EmptyTreePlan.Fail(_: UnsupportedRequirement) =>
        case other => fail(s"$op on an empty DataObjects tree planned as $other")
    assert(plan(TreeKind.DataObjects, List(put, newPut)) ==
      EmptyTreePlan.CreateInitialNode(Map(Key(1) -> v1, Key(2) -> v2)))

  /** `real`, except that the first root node read for a write reports an empty tree, as a read from before the
    * tree's first insert would
    */
  private class StaleEmptyRootManager(real: RootManager) extends RootManager:
    private var served = false
    def cache: TierCache = NoCache
    def getRoot(): Future[Root] = real.getRoot()
    def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getFreshRootNode()
    def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
      if served then
        real.getFreshRootNode()
      else
        served = true
        real.getRoot().map(r => (0, r.ordering, None))
    def readStoredRoot(): Future[Root] = real.readStoredRoot()
    def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
      real.createInitialNode(contents)
    override def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] = real.prepareRequireEmpty()
    def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = real.getAllocatorForTier(tier)
    def getMaxNodeSize(tier: Int): Future[Int] = real.getMaxNodeSize(tier)
    def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                         (using tx: Transaction): Future[Unit] =
      real.prepareRootUpdate(from, newTier, onewRoot)
    def encode(): Array[Byte] = real.encode()
    def typeId: RootManagerTypeId = real.typeId

  atest("DataObjects: a batch after a change to the same node in the transaction fails with NodeAlreadyModified"):
    for
      (tree, _) <- newTree(TreeKind.DataObjects)
      _ <- batch(tree, inserts(keys(1 to 3)), Nil)
      tx = client.newTransaction()
      _ <- tree.set(Key(4), value(4))(using tx)
      err <- tree.prepareUpdates(inserts(List(Key(5))), Nil)(using tx).failed
    yield
      assert(err.isInstanceOf[NodeAlreadyModified])

  // -----------------------------------------------------------------------------------------------------------------
  // Key revisions survive moves: splits, multi-splits, joins and splitTree carry each moved key's revision, so a lock
  // recorded before the move still holds after it. A KeyValue-object node of this suite holds five entries.

  /** The ways to check a key at a recorded revision */
  private enum RevisionCheck:
    case RequireRevisions, RequireAtRevision, AtRevisionPut, DeleteAtRevision

  /** Commits `check` of `k` at `rev` in a transaction of its own and confirms its effect */
  private def commitCheck(t: TieredKeyValueList, k: Key, rev: ObjectRevision, check: RevisionCheck): Future[Unit] =
    val staged = inTransaction: tx =>
      given Transaction = tx
      check match
        case RevisionCheck.RequireRevisions => t.prepareRequireRevisions(List(k -> rev))
        case RevisionCheck.RequireAtRevision => t.prepareUpdates(Nil, Nil, requireAtRevision = List(k -> rev))
        case RevisionCheck.AtRevisionPut =>
          t.prepareUpdates(List(TKVLInsert(k, value(99), requiredRevision = Some(rev))), Nil)
        case RevisionCheck.DeleteAtRevision => t.prepareUpdates(Nil, Nil, deletesAtRevision = List(k -> rev))
    for
      _ <- staged
      after <- t.get(k)
    yield check match
      case RevisionCheck.AtRevisionPut => assert(after.map(_.value.bytes.toList) == Some(value(99).bytes.toList))
      case RevisionCheck.DeleteAtRevision => assert(after.isEmpty)
      case _ => assert(after.map(_.revision) == Some(rev))

  /** Runs every check, each against a fresh `moved()`: the tree to check, a key moved by then and its revision as
    * recorded before the move
    */
  private def everyCheckCommits(moved: () => Future[(TieredKeyValueList, Key, ObjectRevision)]): Future[Assertion] =
    RevisionCheck.values.toList.foldLeft(Future.unit): (prev, check) =>
      prev.flatMap(_ => moved().flatMap((t, k, rev) => commitCheck(t, k, rev, check)))
    .map(_ => succeed)

  private def containingNode(t: TieredKeyValueList, k: Key): Future[java.util.UUID] =
    t.getContainingNode(k).map(_.get.nodeUUID)

  /** A one-node tree holding keys 1, 2 and 50; key 50's revision recorded; then one batch inserts `added`, all below
    * 50, so that 50 moves to a new node unchanged. The batch runs through `through(rm)`.
    */
  private def movedBySplit(added: List[Key], expectedNodes: Int => Boolean,
                           through: KVObjectRootManager => RootManager = rm => rm)
      : Future[(TieredKeyValueList, Key, ObjectRevision)] =
    val k = Key(50)
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(List(Key(1), Key(2), k)), Nil)(using tx))
      rev <- t.get(k).map(_.get.revision)
      before <- containingNode(t, k)
      _ <- inTransaction(tx => new TieredKeyValueList(client, through(rm)).prepareUpdates(inserts(added), Nil)(using tx))
      _ <- waitForTransactionsToComplete()
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      after <- containingNode(t, k)
    yield
      assert(expectedNodes(nodes.size), s"tier 0 has ${nodes.size} nodes")
      assert(after != before)
      (t, k, rev)

  atest("KeyValueObjects: a revision recorded before a split still holds after it"):
    everyCheckCommits(() => movedBySplit(keys(3 to 5), _ == 2))

  atest("KeyValueObjects: a revision recorded before a multi-split still holds after it"):
    everyCheckCommits(() => movedBySplit(keys(3 to 10), _ >= 3))

  atest("KeyValueObjects: a revision recorded before a join still holds after it"):
    everyCheckCommits: () =>
      val k = Key(6)
      for
        (_, rm) <- newTree(TreeKind.KeyValueObjects)
        t = new TieredKeyValueList(client, rm)
        // Two nodes: 1 to 3 and 4 to 6
        _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(1 to 6)), Nil)(using tx))
        _ <- waitForTransactionsToComplete()
        rev <- t.get(k).map(_.get.revision)
        before <- tier0Nodes(TreeKind.KeyValueObjects, rm)
        // Emptied, the head node absorbs its right neighbour
        _ <- inTransaction(tx => t.prepareUpdates(Nil, before.head.entries.map(_._1))(using tx))
        _ <- waitForTransactionsToComplete()
        after <- tier0Nodes(TreeKind.KeyValueObjects, rm)
        holder <- containingNode(t, k)
      yield
        assert(before.size == 2)
        assert(before(1).entries.exists(_._1 == k))
        assert(after.size == 1)
        assert(holder == before.head.pointer.id.uuid)
        (t, k, rev)

  atest("KeyValueObjects: a revision recorded before splitTree still holds after it, in the new tree"):
    everyCheckCommits: () =>
      val k = Key(3)
      for
        (_, rm) <- newTree(TreeKind.KeyValueObjects)
        t = new TieredKeyValueList(client, rm)
        _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(1 to 3)), Nil)(using tx))
        rev <- t.get(k).map(_.get.revision)
        before <- containingNode(t, k)
        tx = client.newTransaction()
        newRoot <- t.splitTree(Key(2))(using tx)
        fnewRm = KVObjectRootManager.setNewRoot(client, rm.pointer, Key(Array[Byte](1)), newRoot)(using tx)
        _ <- tx.commit()
        _ <- waitForTransactionsToComplete()
        newRm <- fnewRm
        right = new TieredKeyValueList(client, newRm)
        after <- containingNode(right, k)
        left <- t.get(k)
      yield
        assert(after != before)
        assert(left.isEmpty)
        (right, k, rev)

  atest("KeyValueObjects: a write before the split still fails the lock"):
    val k = Key(50)
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(List(Key(1), Key(2), k)), Nil)(using tx))
      rev <- t.get(k).map(_.get.revision)
      before <- containingNode(t, k)
      _ <- inTransaction(tx => t.set(k, value(77))(using tx))
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(3 to 5)), Nil)(using tx))
      _ <- waitForTransactionsToComplete()
      after <- containingNode(t, k)
      tx = TestTransactions.replaySafe(client.newTransaction())
      err <- t.prepareUpdates(Nil, Nil, requireAtRevision = List(k -> rev))(using tx).failed
      aborted <- tx.result.failed
    yield
      assert(after != before)
      assert(err == KeyNotAtRevision(k, rev))
      assert(aborted == KeyNotAtRevision(k, rev))

  /** A second pool with the bootstrap pool's IDA and slice limit, its stores loaded into the harness's host */
  private def createSecondPool(): Future[PoolId] =
    for
      bootstrap <- client.getStoragePool(Radicle.poolId)
      poolId <- client.createNewStoragePool(s"tkvl-${java.util.UUID.randomUUID()}", bootstrap.ida,
                  bootstrap.maxSliceSize, RocksDBConfig(), StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      loads = (0 until bootstrap.ida.width).toList.map: i =>
        net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, i.toByte)), None)
      _ = handleEvents()
      _ <- Future.sequence(loads)
      _ <- waitForTransactionsToComplete()
    yield poolId

  /** `real`, except that new tier-0 nodes are allocated in `pool` */
  private class LeavesIn(real: RootManager, pool: PoolId) extends RootManager:
    def cache: TierCache = NoCache
    def getRoot(): Future[Root] = real.getRoot()
    def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = real.getFreshRootNode()
    def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = real.getFreshRootNode()
    def readStoredRoot(): Future[Root] = real.readStoredRoot()
    def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
      real.createInitialNode(contents)
    def getAllocatorForTier(tier: Int): Future[ObjectAllocator] =
      if tier == 0 then client.getStoragePool(pool).map(_.allocator) else real.getAllocatorForTier(tier)
    def getMaxNodeSize(tier: Int): Future[Int] = real.getMaxNodeSize(tier)
    def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                         (using tx: Transaction): Future[Unit] =
      real.prepareRootUpdate(from, newTier, onewRoot)
    def encode(): Array[Byte] = real.encode()
    def typeId: RootManagerTypeId = real.typeId

  atest("KeyValueObjects: a revision recorded before a cross-pool split still holds after it"):
    for
      second <- createSecondPool()
      _ <- everyCheckCommits: () =>
        movedBySplit(keys(3 to 5), _ == 2, rm => new LeavesIn(rm, second)).flatMap: (t, k, rev) =>
          // The split node stays in the bootstrap pool; the node it moved key 50 to is in the second
          tier0Nodes(TreeKind.KeyValueObjects, t.rootManager).map: nodes =>
            assert(nodes.map(_.pointer.poolId) == List(Radicle.poolId, second))
            (t, k, rev)
    yield succeed

package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{IntegerKeyOrdering, Key, ObjectPointer, Value}

import scala.concurrent.Future

/** The descent through an upper-tier node that joins have left with no entry at or below the target.
  *
  * Deleting keys in ascending order empties the leftmost tier-0 node again and again, and each join absorbs the
  * node to its right and removes that node's entry from the tier above. Once the absorbed node is the first child of
  * an upper-tier node B that has other children, B keeps its minimum but its first entry is above that minimum. A
  * descent for a key in that gap picks B from the tier above and finds nothing in B to descend into, so it has to
  * fall back to B's left neighbour and scan right from there.
  */
class TierEngineDescentSuite extends IntegrationTestSuite:

  private val ordering = IntegerKeyOrdering

  private def value(i: Int): Value = Value(Array.fill[Byte](40)(i.toByte))

  /** The operations under test, for either facade. Values come back as bytes, since Value compares by identity. */
  private trait Tree:
    def get(k: Key): Future[Option[List[Byte]]]
    def set(k: Key, v: Value)(using Transaction): Future[Unit]
    def delete(k: Key)(using Transaction): Future[Unit]
    def prepareUpdates(inserts: List[TKVLInsert], deletes: List[Key])(using Transaction): Future[Unit]

  private def newTree(kind: TreeKind, maxNodeSize: Int): Future[(Tree, KVObjectRootManager)] =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      host <- pool.allocator.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId, maxNodeSize)
      tx = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, host, Key(Array[Byte](0)), ordering, nodeAllocator, Map(),
        kind)(using tx)
      _ <- tx.commit()
      rm <- froot
    yield
      val tree = kind match
        case TreeKind.KeyValueObjects =>
          val t = new TieredKeyValueList(client, rm)
          new Tree:
            def get(k: Key) = t.get(k).map(_.map(_.value.bytes.toList))
            def set(k: Key, v: Value)(using Transaction) = t.set(k, v)
            def delete(k: Key)(using Transaction) = t.delete(k)
            def prepareUpdates(inserts: List[TKVLInsert], deletes: List[Key])(using Transaction) =
              t.prepareUpdates(inserts, deletes)
        case TreeKind.DataObjects =>
          val t = new DataObjectTKVL(client, rm)
          new Tree:
            def get(k: Key) = t.get(k).map(_.map(_.bytes.toList))
            def set(k: Key, v: Value)(using Transaction) = t.set(k, v)
            def delete(k: Key)(using Transaction) = t.delete(k)
            def prepareUpdates(inserts: List[TKVLInsert], deletes: List[Key])(using Transaction) =
              t.prepareUpdates(inserts, deletes)
      (tree, rm)

  /** One transaction per update, in order, without waiting for finalization in between. Everything is finalized
    * before this completes.
    */
  private def sequentially(ks: List[Key])(update: (Key, Transaction) => Future[Unit]): Future[Unit] =
    ks.foldLeft(Future.unit): (prev, k) =>
      prev.flatMap: _ =>
        val tx = TestTransactions.replaySafe(client.newTransaction())
        for
          _ <- update(k, tx)
          _ <- tx.commit()
        yield
          ()
    .flatMap(_ => waitForTransactionsToComplete())

  /** Every tier's nodes, top tier first. A node's minimum is its entry key in the tier above, or its link minimum. */
  private def allTiers(kind: TreeKind, rm: RootManager): Future[List[List[ListNode]]] =
    val encoding = NodeEncoding(kind)
    def read(ptr: ObjectPointer, minimum: Key) = encoding.read(client, ptr, minimum, ordering, "test read")
    def tierNodes(head: ListNode): Future[List[ListNode]] = head.link match
      case None => Future.successful(head :: Nil)
      case Some(l) => read(l.pointer, l.minimum).flatMap(tierNodes).map(head :: _)
    def down(tier: Int, head: ListNode): Future[List[List[ListNode]]] =
      tierNodes(head).flatMap: nodes =>
        if tier == 0 then
          Future.successful(nodes :: Nil)
        else
          read(ObjectPointer(head.get(Key.AbsoluteMinimum).get.bytes), Key.AbsoluteMinimum)
            .flatMap(down(tier - 1, _)).map(nodes :: _)
    rm.getFreshRootNode().flatMap: (tier, _, oroot) =>
      down(tier, oroot.get)

  /** The second node of tier 1 */
  private def secondTier1Node(kind: TreeKind, rm: RootManager): Future[ListNode] =
    allTiers(kind, rm).map(tiers => tiers(tiers.size - 2)(1))

  private def lookupsInTheGap(kind: TreeKind, maxNodeSize: Int, numKeys: Int): Future[org.scalatest.Assertion] =
    val all = (1 to numKeys).toList.map(i => Key(i))
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- sequentially(all)((k, tx) => tree.set(k, value(k.bytes.last))(using tx))
      tiers <- allTiers(kind, rm)
      b <- secondTier1Node(kind, rm)
      m = b.minimum
      m2 = b.entries(1)._1
      // Ascending deletes up to m: the last one joins the tier-0 node holding m into the leftmost node
      _ <- sequentially(all.filter(k => ordering.compare(k, m) < 0)):
             (k, tx) => tree.delete(k)(using tx)
      emptied <- secondTier1Node(kind, rm)

      vm <- tree.get(m)
      _ <- sequentially(List(m))((k, tx) => tree.delete(k)(using tx))
      vmDeleted <- tree.get(m)
      _ <- sequentially(List(m))((k, tx) => tree.set(k, value(99))(using tx))
      vmSet <- tree.get(m)
      above <- Future.sequence(all.filter(k => ordering.compare(k, m) > 0).map(tree.get))
    yield
      // The premise: a tree of at least three tiers whose second tier-1 node now starts above its minimum
      assert(tiers.size >= 3)
      assert(b.entries.size >= 2 && b.entries.head._1 == m)
      assert(emptied.pointer == b.pointer && emptied.minimum == m && emptied.entries.head._1 == m2)
      assert(ordering.compare(m, m2) < 0)

      assert(vm == Some(value(m.bytes.last).bytes.toList))
      assert(vmDeleted.isEmpty)
      assert(vmSet == Some(value(99).bytes.toList))
      assert(above.forall(_.isDefined))

  atest("a KeyValue-object tree finds, deletes and inserts keys below an upper-tier node's first entry"):
    lookupsInTheGap(TreeKind.KeyValueObjects, 500, 60)

  atest("a DataObject tree finds, deletes and inserts keys below an upper-tier node's first entry"):
    lookupsInTheGap(TreeKind.DataObjects, 200, 24)

  /** As `lookupsInTheGap`, but one batch changes the key in the gap and every key above it. The batch's descent
    * splits its ops among many tier-1 entries; the group for the gap finds nothing to descend into below the second
    * tier-1 node and falls back to the node to its left, from which its scan reaches nodes other groups also reach.
    */
  private def batchThroughTheGap(kind: TreeKind, maxNodeSize: Int, numKeys: Int): Future[org.scalatest.Assertion] =
    val all = (1 to numKeys).toList.map(i => Key(i))
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- sequentially(all)((k, tx) => tree.set(k, value(k.bytes.last))(using tx))
      b <- secondTier1Node(kind, rm)
      m = b.minimum
      _ <- sequentially(all.filter(k => ordering.compare(k, m) < 0))((k, tx) => tree.delete(k)(using tx))
      above = all.filter(k => ordering.compare(k, m) > 0)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.prepareUpdates(above.map(k => TKVLInsert(k, value(99))), List(m))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      vm <- tree.get(m)
      values <- Future.sequence(above.map(tree.get))
    yield
      assert(vm.isEmpty)
      assert(values.forall(_ == Some(value(99).bytes.toList)))

  atest("a KeyValue-object tree applies a batch reaching below an upper-tier node's first entry"):
    batchThroughTheGap(TreeKind.KeyValueObjects, 500, 60)

  atest("a DataObject tree applies a batch reaching below an upper-tier node's first entry"):
    batchThroughTheGap(TreeKind.DataObjects, 200, 24)

  /** Deleting all but the last key joins every node away except an emptied rightmost node at each tier. Removing
    * those empty tail nodes lets the tree give up all of its upper tiers.
    */
  private def reduceToTierZero(kind: TreeKind, maxNodeSize: Int, numKeys: Int): Future[org.scalatest.Assertion] =
    val all = (1 to numKeys).toList.map(i => Key(i))
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- sequentially(all)((k, tx) => tree.set(k, value(k.bytes.last))(using tx))
      tiersBefore <- allTiers(kind, rm)
      _ <- sequentially(all.init)((k, tx) => tree.delete(k)(using tx))
      (rootTier, _, _) <- rm.getFreshRootNode()
      tiersAfter <- allTiers(kind, rm)
      last <- tree.get(all.last)
      // The shrunken tree still takes inserts above and below what is left
      _ <- sequentially(List(Key(0), Key(numKeys + 1)))((k, tx) => tree.set(k, value(77))(using tx))
      above <- tree.get(Key(numKeys + 1))
      below <- tree.get(Key(0))
    yield
      assert(tiersBefore.size >= 3)
      assert(rootTier == 0)
      assert(above == Some(value(77).bytes.toList) && below == Some(value(77).bytes.toList))
      assert(tiersAfter.size == 1 && tiersAfter.head.size == 1)
      assert(last == Some(value(all.last.bytes.last).bytes.toList))

  atest("a KeyValue-object tree drops every upper tier once its nodes have joined away"):
    reduceToTierZero(TreeKind.KeyValueObjects, 500, 60)

  atest("a DataObject tree drops every upper tier once its nodes have joined away"):
    reduceToTierZero(TreeKind.DataObjects, 200, 24)

  /** For every node below the root that is not the head of its tier, the search through the upper tiers finds the node
    * just before it. A node nothing links to, here the node before the one searched for, yields None.
    */
  private def checkPredecessors(kind: TreeKind, rm: RootManager): Future[org.scalatest.Assertion] =
    for
      tiers <- allTiers(kind, rm)
      (rootTier, _, oroot) <- rm.getFreshRootNode()
      found <- Future.sequence(
        for
          (nodes, i) <- tiers.zipWithIndex
          nodeTier = rootTier - i
          if nodeTier < rootTier
          j <- 1 until nodes.size
        yield
          for
            pred <- TierEngine.fetchPredecessor(client, rootTier, nodeTier, ordering, nodes(j).minimum,
              nodes(j).pointer.id, oroot.get)
            none <- TierEngine.fetchPredecessor(client, rootTier, nodeTier, ordering, nodes(j).minimum,
              nodes(j - 1).pointer.id, oroot.get)
          yield
            (pred.toOption.flatten.map(_.pointer.id), nodes(j - 1).pointer.id, none.toOption.flatten))
    yield
      assert(tiers.size >= 3)
      assert(found.nonEmpty)
      assert(found.forall((p, expected, none) => p.contains(expected) && none.isEmpty))

  private def predecessorsOfWideTree(kind: TreeKind, maxNodeSize: Int, numKeys: Int) =
    val all = (1 to numKeys).toList.map(i => Key(i))
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- sequentially(all)((k, tx) => tree.set(k, value(k.bytes.last))(using tx))
      result <- checkPredecessors(kind, rm)
    yield result

  // Ascending deletes leave the second tier-1 node's first entry above its minimum, as in lookupsInTheGap
  private def predecessorsInTheGap(kind: TreeKind, maxNodeSize: Int, numKeys: Int) =
    val all = (1 to numKeys).toList.map(i => Key(i))
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- sequentially(all)((k, tx) => tree.set(k, value(k.bytes.last))(using tx))
      b <- secondTier1Node(kind, rm)
      _ <- sequentially(all.filter(k => ordering.compare(k, b.minimum) < 0))((k, tx) => tree.delete(k)(using tx))
      result <- checkPredecessors(kind, rm)
    yield result

  atest("a KeyValue-object tree finds the node to the left of any non-head node through its upper tiers"):
    predecessorsOfWideTree(TreeKind.KeyValueObjects, 500, 60)

  atest("a DataObject tree finds the node to the left of any non-head node through its upper tiers"):
    predecessorsOfWideTree(TreeKind.DataObjects, 200, 24)

  atest("a KeyValue-object tree finds left neighbors past an upper-tier node whose first entry is above its minimum"):
    predecessorsInTheGap(TreeKind.KeyValueObjects, 500, 60)

  atest("a DataObject tree finds left neighbors past an upper-tier node whose first entry is above its minimum"):
    predecessorsInTheGap(TreeKind.DataObjects, 200, 24)

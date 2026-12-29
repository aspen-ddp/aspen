package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{TestTransactions, Transaction}
import io.github.aspen_ddp.aspen.common.network.Read
import io.github.aspen_ddp.aspen.common.objects.{FullObject, Key, ObjectId}

import scala.concurrent.Future

/** `TieredKeyValueList.deleteByKeyRead`: removals that read their key instead of its node, unless the node is small */
class TKVLOneKeyDeleteSuite extends TreeKindSuiteBase:

  def nodeSize(kind: TreeKind): Int = 400

  private val kind = TreeKind.KeyValueObjects

  /** Small enough that every node of these trees holding three entries counts as large */
  private val Small = 150

  private val initial = (1 to 20).toList.map(i => Key(i * 10))

  private def fixture(ks: List[Key], maxNodeSize: Int = nodeSize(kind)): Future[(TieredKeyValueList, KVObjectRootManager)] =
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- setAll(tree, ks)
    yield (new TieredKeyValueList(client, rm), rm)

  private def entriesOf(rm: RootManager): Future[List[Key]] = open(kind, rm).entries().map(_.map(_._1))

  /** Runs `f`; the objects the client read whole meanwhile */
  private def fullReads[T](f: => Future[T]): Future[(T, Set[ObjectId])] =
    var ids = Set[ObjectId]()
    net.observeRead = (r: Read) =>
      if r.readType == FullObject() then net.synchronized { ids += r.objectPointer.id }
    f.map(t => (t, net.synchronized(ids))).andThen(_ => net.observeRead = _ => ())

  private def remove(tree: TieredKeyValueList, key: Key, smallNode: Int = Small): Future[Unit] =
    inTransaction(tx => tree.deleteByKeyRead(key, smallNode)(using tx))

  atest("a removal from a large node below upper tiers reads no tier-0 node whole"):
    for
      (tree, rm) <- fixture(initial)
      leaves <- tier0Nodes(kind, rm)
      target = leaves.find(_.size >= 3).get.entries(1)._1
      (_, full) <- fullReads(remove(tree, target))
      _ <- waitForTransactionsToComplete()
      left <- entriesOf(rm)
    yield
      leaves.size should be > 1
      full.intersect(leaves.map(_.pointer.id).toSet) shouldBe empty
      left should be (initial.filterNot(_ == target))

  atest("a removal from a large root node does not read it whole"):
    val ks = initial.take(5)
    for
      (tree, rm) <- fixture(ks, 4000)
      leaves <- tier0Nodes(kind, rm)
      (_, full) <- fullReads(remove(tree, Key(30)))
      _ <- waitForTransactionsToComplete()
      left <- entriesOf(rm)
    yield
      leaves should have size 1
      full should not contain leaves.head.pointer.id
      left should be (ks.filterNot(_ == Key(30)))

  atest("removing every key, in turn, empties the tree and reduces it as delete does"):
    for
      (tree, rm) <- fixture(initial)
      _ <- initial.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => remove(tree, k)))
      _ <- waitForTransactionsToComplete()
      left <- entriesOf(rm)
      tiers <- allTiers(kind, rm)
      (deleted, drm) <- fixture(initial)
      _ <- initial.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => inTransaction(tx => deleted.delete(k)(using tx))))
      _ <- waitForTransactionsToComplete()
      expected <- allTiers(kind, drm)
    yield
      left shouldBe empty
      tiers.map(_.size) should be (expected.map(_.size))

  atest("the only key of a node, and any key of a small one, is removed by delete"):
    for
      (tree, rm) <- fixture(List(Key(1)))
      leaves <- tier0Nodes(kind, rm)
      (_, full) <- fullReads(remove(tree, Key(1), TieredKeyValueList.SmallNode))
      left <- entriesOf(rm)
    yield
      full should contain (leaves.head.pointer.id)
      left shouldBe empty

  atest("an absent key stages nothing"):
    for
      (tree, rm) <- fixture(initial)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.deleteByKeyRead(Key(15), Small)(using tx)
      left <- entriesOf(rm)
    yield
      tx.isEmpty shouldBe true
      left should be (initial)

  atest("a tree with no root node stages nothing"):
    for
      (tree, _) <- fixture(Nil)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.deleteByKeyRead(Key(15), Small)(using tx)
    yield
      tx.isEmpty shouldBe true

  /** Stages the removal of `key`, runs `change`, then commits: the commit must fail, and a second removal succeed */
  private def overtaken(key: Key, tree: TieredKeyValueList)(change: => Future[Unit]): Future[Unit] =
    val tx = client.newTransaction()
    for
      _ <- tree.deleteByKeyRead(key, Small)(using tx)
      _ <- change
      _ <- waitForTransactionsToComplete()
      failed <- tx.commit().map(_ => false).recover { case _ => true }
      _ = failed shouldBe true
      _ <- remove(tree, key)
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("a removal overtaken by a split that moves its key fails, and its retry removes the key"):
    for
      (tree, rm) <- fixture(initial)
      leaves <- tier0Nodes(kind, rm)
      node = leaves.find(_.size >= 3).get
      target = node.entries.last._1
      low = new java.math.BigInteger(target.bytes).intValue
      _ <- overtaken(target, tree)(setAll(open(kind, rm), (1 to 9).toList.map(i => Key(low - i))))
      after <- tier0Nodes(kind, rm)
      left <- entriesOf(rm)
    yield
      after.size should be > leaves.size
      left should not contain target
      left should contain allElementsOf initial.filterNot(_ == target)

  atest("a removal overtaken by a join that absorbs its node fails, and its retry removes the key"):
    for
      (tree, rm) <- fixture(initial)
      leaves <- tier0Nodes(kind, rm)
      i = (1 until leaves.size).find(j => leaves(j).size >= 3).get
      target = leaves(i).entries.last._1
      emptied = leaves(i - 1).entries.map(_._1)
      _ <- overtaken(target, tree)(deleteAll(open(kind, rm), emptied))
      gone <- exists(leaves(i).pointer)
      left <- entriesOf(rm)
    yield
      gone shouldBe false
      left should be (initial.filterNot(k => k == target || emptied.contains(k)))

  atest("two removals of one key at once both finish"):
    for
      (tree, rm) <- fixture(initial)
      retry = () => client.retryStrategy.retryUntilSuccessful(remove(tree, Key(50)))
      _ <- Future.sequence(List(retry(), retry()))
      _ <- waitForTransactionsToComplete()
      left <- entriesOf(rm)
    yield left should be (initial.filterNot(_ == Key(50)))

  atest("a removal through a stale cached upper tier finds the key"):
    for
      (tree, rm) <- fixture(initial)
      _ <- tree.get(Key(200)) // fills the cache
      other = new KVObjectRootManager(client, rm.treeKey, rm.pointer)
      gaps = initial.flatMap(k => (1 to 9).map(i => Key(new java.math.BigInteger(k.bytes).intValue - i))).take(60)
      _ <- setAll(open(kind, other), gaps)
      _ <- Future.sequence(gaps.take(3).map(k => client.retryStrategy.retryUntilSuccessful(remove(tree, k))))
      _ <- waitForTransactionsToComplete()
      left <- entriesOf(other)
    yield left.toSet should be ((initial ++ gaps.drop(3)).toSet)

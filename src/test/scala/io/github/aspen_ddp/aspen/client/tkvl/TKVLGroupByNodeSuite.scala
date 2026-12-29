package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.common.network.Read
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId}

import scala.concurrent.Future

/** `TieredKeyValueList.groupByNode`: keys by the tier-0 node each belongs to, reading none of those nodes */
class TKVLGroupByNodeSuite extends TreeKindSuiteBase:

  def nodeSize(kind: TreeKind): Int = 400

  private val kind = TreeKind.KeyValueObjects

  private val initial = (1 to 20).toList.map(i => Key(i * 10))

  private def fixture(ks: List[Key], maxNodeSize: Int = nodeSize(kind)): Future[(TieredKeyValueList, KVObjectRootManager)] =
    for
      (tree, rm) <- newTree(kind, maxNodeSize)
      _ <- if ks.isEmpty then Future.unit else setAll(tree, ks)
      _ <- waitForTransactionsToComplete()
    yield (new TieredKeyValueList(client, rm), rm)

  /** Runs `f`; every object the client read meanwhile, in whole or in part */
  private def reads[T](f: => Future[T]): Future[(T, Set[ObjectId])] =
    var ids = Set[ObjectId]()
    net.observeRead = (r: Read) => net.synchronized { ids += r.objectPointer.id }
    f.map(t => (t, net.synchronized(ids))).andThen(_ => net.observeRead = _ => ())

  private def sorted(groups: Map[Option[ObjectId], List[Key]]): Map[Option[ObjectId], Set[Key]] =
    groups.map((id, ks) => id -> ks.toSet)

  atest("no keys give no groups"):
    for
      (tree, _) <- fixture(initial)
      groups <- tree.groupByNode(Nil)
    yield groups shouldBe empty

  atest("an empty tree gives one group, of no node"):
    for
      (tree, _) <- fixture(Nil)
      groups <- tree.groupByNode(List(Key(2), Key(1)))
    yield sorted(groups) should be (Map(None -> Set(Key(1), Key(2))))

  atest("a tier-0 root is the node of every key, and is not read"):
    for
      (tree, rm) <- fixture(initial.take(5), 4000)
      leaves <- tier0Nodes(kind, rm)
      (groups, read) <- reads(tree.groupByNode(List(Key(999), Key(10), Key(5))))
    yield
      leaves should have size 1
      sorted(groups) should be (Map(Some(leaves.head.pointer.id) -> Set(Key(999), Key(10), Key(5))))
      read should not contain leaves.head.pointer.id

  atest("keys below upper tiers group by their node, held or not, reading no tier-0 node"):
    for
      (tree, rm) <- fixture(initial)
      leaves <- tier0Nodes(kind, rm)
      asked = scala.util.Random(7).shuffle(initial ++ initial.map(k => Key(new java.math.BigInteger(k.bytes).intValue + 1)))
      (groups, read) <- reads(tree.groupByNode(asked))
    yield
      leaves.size should be > 2
      sorted(groups) should be (
        asked.groupBy(k => Option(leaves.find(_.keyInRange(k)).get.pointer.id)).map((id, ks) => id -> ks.toSet))
      read.intersect(leaves.map(_.pointer.id).toSet) shouldBe empty

  atest("a stale cached upper tier still places every key once"):
    for
      (tree, rm) <- fixture(initial)
      _ <- tree.get(Key(200)) // fills the cache
      other = new KVObjectRootManager(client, rm.treeKey, rm.pointer)
      gaps = initial.flatMap(k => (1 to 9).map(i => Key(new java.math.BigInteger(k.bytes).intValue - i))).take(60)
      _ <- setAll(open(kind, other), gaps)
      _ <- waitForTransactionsToComplete()
      groups <- tree.groupByNode(initial ++ gaps)
    yield
      groups.keySet should not contain None
      groups.values.flatten.toList should contain theSameElementsAs (initial ++ gaps)

  atest("many keys over a deep tree each land with their node"):
    val ks = (1 to 200).toList.map(Key(_))
    for
      (tree, rm) <- fixture(ks)
      root <- rm.readStoredRoot()
      leaves <- tier0Nodes(kind, rm)
      groups <- tree.groupByNode(ks)
    yield
      root.tier should be > 1
      sorted(groups) should be (
        ks.groupBy(k => Option(leaves.find(_.keyInRange(k)).get.pointer.id)).map((id, g) => id -> g.toSet))

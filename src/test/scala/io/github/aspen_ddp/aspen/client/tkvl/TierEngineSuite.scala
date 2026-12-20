package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import java.util.UUID

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{InvalidObject, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import scala.concurrent.Future
import scala.util.{Failure, Success}

class TierEngineSuite extends IntegrationTestSuite:

  private val poolId = PoolId(new UUID(0, 5))
  private val theKey = Key(Array[Byte](1))
  private val theValue = Value(Array[Byte](2))

  /** A tier-0 node with no right link, so a descent to it reads nothing */
  private class StubNode(val pointer: ObjectPointer) extends ListNode:
    def reader: ObjectReader = client
    def minimum: Key = Key.AbsoluteMinimum
    def maximum: Option[Key] = None
    def link: Option[NodeLink] = None
    def ordering: KeyOrdering = ByteArrayKeyOrdering
    def revision: ObjectRevision = ObjectRevision.Null
    def refcount: ObjectRefcount = ObjectRefcount(0, 1)
    def entries: List[(Key, Value)] = List(theKey -> theValue)
    def get(k: Key): Option[Value] = entries.toMap.get(k)
    def size: Int = entries.size
    def keyInRange(k: Key): Boolean = true

  /** Serves `node` as a tier-0 root. Nothing else is used by the reads below. */
  private class StubRootManager(node: ListNode) extends RootManager:
    def cache: TierCache = NoCache
    def getRoot(): Future[Root] = Future.failed(new NotImplementedError)
    def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
      Future.successful((0, node.ordering, Some(node)))
    def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getRootNode()
    def readStoredRoot(): Future[Root] = Future.failed(new NotImplementedError)
    def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
      Future.failed(new NotImplementedError)
    def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = Future.failed(new NotImplementedError)
    def getMaxNodeSize(tier: Int): Future[Int] = Future.failed(new NotImplementedError)
    def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                         (using tx: Transaction): Future[Unit] =
      Future.failed(new NotImplementedError)
    def encode(): Array[Byte] = Array()
    def typeId: RootManagerTypeId = RootManagerTypeId(new UUID(0, 0))

  test("TreeKind.of maps each pointer type to its tree kind"):
    assert(TreeKind.of(KeyValueObjectPointer(ObjectId(new UUID(1, 2)), poolId)) == TreeKind.KeyValueObjects)
    assert(TreeKind.of(DataObjectPointer(ObjectId(new UUID(1, 2)), poolId)) == TreeKind.DataObjects)

  atest("TierEngine uses the encoding of a KeyValueObjects root"):
    val stub = new StubNode(KeyValueObjectPointer(ObjectId(new UUID(1, 2)), poolId))
    new TierEngine(client, new StubRootManager(stub)).get(theKey).map: v =>
      assert(v.map(_.bytes.toList) == Some(theValue.bytes.toList))

  test("TierEngine picks the encoding from a node's tree kind"):
    val kvStub = new StubNode(KeyValueObjectPointer(ObjectId(new UUID(1, 2)), poolId))
    val doStub = new StubNode(DataObjectPointer(ObjectId(new UUID(1, 2)), poolId))
    assert(TierEngine.encodingFor(kvStub) eq KeyValueNodeEncoding)
    assert(TierEngine.encodingFor(doStub) eq DataObjectNodeEncoding)

  atest("TierEngine.get serves a single-node DataObjects root without reading any node"):
    val stub = new StubNode(DataObjectPointer(ObjectId(new UUID(1, 2)), poolId))
    new TierEngine(client, new StubRootManager(stub)).get(theKey).map: v =>
      assert(v.map(_.bytes.toList) == Some(theValue.bytes.toList))

  /** A KeyValueObjects tree holding keys 1 to 30 in nodes small enough to need more than one tier */
  private def multiTierTree(): Future[KVObjectRootManager] =
    val treeKey = Key(Array[Byte](0))
    def insert(tree: TieredKeyValueList, i: Int): Future[Unit] =
      val tx = TestTransactions.replaySafe(client.newTransaction())
      tree.set(Key(i), Value(new Array[Byte](100)))(using tx).flatMap(_ => tx.commit().map(_ => ()))

    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- pool.allocator.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId, 500)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator,
        Map())(using tx1)
      _ <- tx1.commit()
      root <- froot
      tree <- root.getTree()
      _ <- (1 to 30).foldLeft(Future.unit)((f, i) => f.flatMap(_ => insert(tree, i)))
      _ <- waitForTransactionsToComplete()
      (numTiers, _, _) <- root.getFreshRootNode()
    yield
      assert(numTiers > 0)
      root

  atest("TierEngine.get descends a multi-tier KeyValueObjects tree"):
    for
      root <- multiTierTree()
      engine = new TierEngine(client, root)
      found <- Future.sequence((1 to 30).map(i => engine.get(Key(i))))
      missing <- engine.get(Key(99))
    yield
      assert(found.forall(_.isDefined))
      assert(missing.isEmpty)

  atest("TierEngine.deleteTree hands only the leftmost tier-0 node to deleteDataList"):
    var handed: List[ListNode] = Nil
    for
      root <- multiTierTree()
      engine = new TierEngine(client, root)
      leftmost <- engine.getContainingNode(Key.AbsoluteMinimum)
      _ <- engine.deleteTree: node =>
        handed = node :: handed
        NodeEncoding(TreeKind.KeyValueObjects).deleteList(client, NodeLink(Key.AbsoluteMinimum, node.pointer),
          node.ordering, None)
      (numTiers, _, oroot) <- root.getFreshRootNode()
      upperRoot <- root.readStoredRoot()
    yield
      assert(handed.map(_.pointer.id) == leftmost.map(_.pointer.id).toList)
      assert(numTiers == 0)
      assert(oroot.isEmpty)
      assert(upperRoot.orootObject.isEmpty)

  // A reduction committed after the deletion read the root points the stored root at a node the deletion deletes: the
  // restart reads that node as deleted, and must still clear the stored root
  atest("deleteTree racing a root reduction clears the stored root"):
    for
      root <- multiTierTree()
      (_, _, orootNode) <- root.getFreshRootNode()
      child = KeyValueObjectPointer(orootNode.get.get(Key.AbsoluteMinimum).get.bytes)
      reduce = () =>
        val tx = client.newTransaction()
        for
          old <- root.readStoredRoot()
          _ <- root.prepareRootUpdate(RootId(old.tier, old.orootObject), old.tier - 1, Some(child))(using tx)
          _ <- tx.commit()
          _ <- waitForTransactionsToComplete()
        yield ()
      engine = new TierEngine(client, new RacingRootManager(root, reduce))
      _ <- engine.deleteTree: node =>
        NodeEncoding(TreeKind.KeyValueObjects).deleteList(client, NodeLink(Key.AbsoluteMinimum, node.pointer),
          node.ordering, None)
      _ <- waitForTransactionsToComplete()
      stored <- root.readStoredRoot()
    yield
      assert(stored.orootObject.isEmpty)

  // The root update of a deletion names the root it read; a growth committed after that read makes it start over
  // from the grown root, which it then deletes too, rather than clear the root and leave the grown one allocated
  atest("deleteTree racing a root growth starts over and leaves the tree empty"):
    var grown: Option[KeyValueObjectPointer] = None
    for
      root <- multiTierTree()
      grow = () =>
        val tx = client.newTransaction()
        for
          // The stored root, not the root node: the deletion has deleted that by now
          old <- root.readStoredRoot()
          alloc <- root.getAllocatorForTier(old.tier + 1)
          g <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> Value(old.orootObject.get.toArray)))(using tx)
          _ = grown = Some(g)
          _ <- root.prepareRootUpdate(RootId(old.tier, old.orootObject), old.tier + 1, Some(g))(using tx)
          _ <- tx.commit()
          _ <- waitForTransactionsToComplete()
        yield ()
      engine = new TierEngine(client, new RacingRootManager(root, grow))
      _ <- engine.deleteTree: node =>
        NodeEncoding(TreeKind.KeyValueObjects).deleteList(client, NodeLink(Key.AbsoluteMinimum, node.pointer),
          node.ordering, None)
      _ <- waitForTransactionsToComplete()
      (numTiers, _, oroot) <- root.getFreshRootNode()
      stored <- root.readStoredRoot()
      grownRead <- client.read(grown.get).transform(Success(_))
    yield
      assert(numTiers == 0)
      assert(oroot.isEmpty)
      assert(stored.orootObject.isEmpty)
      grownRead match
        case Failure(e: InvalidObject) => assert(e.provesDeletion)
        case other => fail(s"the grown root reads as $other, not deleted")

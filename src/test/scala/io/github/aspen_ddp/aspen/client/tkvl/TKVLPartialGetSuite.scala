package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AppendPosition, AspenClient, DataObjectRangeState, DataObjectState, KeyValueObjectState, MetadataObjectState, ObjectReader, RangedWrite, RangedWriteState, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectId, ObjectPointer, Value}

import scala.concurrent.Future

/** `TieredKeyValueList.get` reads its tier-0 node with `readKeys` (a partial node). Every lookup is checked against
  * the full read of the containing node, revision included.
  */
class TKVLPartialGetSuite extends TreeKindSuiteBase:

  def nodeSize(kind: TreeKind): Int = 400

  private val kind = TreeKind.KeyValueObjects

  /** Keys 10, 20, ... 200: several tier-0 nodes under a tier >= 1 root, with gaps to insert into */
  private val initial = (1 to 20).toList.map(i => Key(i * 10))

  /** Counts, per object, the full reads and the `readKeys` reads made through it */
  private class CountingReader(val client: AspenClient) extends ObjectReader:
    private var fullReads = Map[ObjectId, Int]()
    private var keyReads = Map[ObjectId, Int]()

    def full(id: ObjectId): Int = synchronized(fullReads.getOrElse(id, 0))
    def keys(id: ObjectId): Int = synchronized(keyReads.getOrElse(id, 0))

    def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] = client.read(pointer, comment)
    def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] =
      synchronized { fullReads = fullReads.updated(pointer.id, full(pointer.id) + 1) }
      client.read(pointer, comment)
    def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
      synchronized { keyReads = keyReads.updated(pointer.id, this.keys(pointer.id) + 1) }
      client.readKeys(pointer, keys, comment)
    def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                     comment: String): Future[KeyValueObjectState] =
      client.readKeyRange(pointer, startKey, endKey, ordering, comment)
    def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
      client.readMetadata(pointer, comment)
    def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int],
                  comment: String): Future[DataObjectRangeState] = client.readRange(pointer, offset, length, comment)
    def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)],
                   comment: String): Future[List[DataObjectRangeState]] = client.readRanges(pointer, ranges, comment)
    def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite],
                             comment: String): Future[RangedWriteState] =
      client.readRangedWriteState(pointer, writes, comment)
    def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
      client.readAppendPosition(pointer, comment)

  /** A tree holding `initial` with at least two tiers, and its root manager */
  private def fixture(): Future[(TieredKeyValueList, KVObjectRootManager)] =
    for
      (tree, rm) <- newTree(kind)
      _ <- setAll(tree, initial)
      tiers <- allTiers(kind, rm)
    yield
      assert(tiers.size >= 2 && tiers.last.size >= 3)
      (new TieredKeyValueList(client, rm), rm)

  /** The full-read value of `key`: the containing node read whole */
  private def fullValue(tree: TieredKeyValueList, key: Key): Future[Option[ValueState]] =
    tree.getContainingNode(key).map(_.flatMap(_.get(key)))

  private def sameAsFull(tree: TieredKeyValueList, key: Key): Future[Option[ValueState]] =
    for
      partial <- tree.get(key)
      full <- fullValue(tree, key)
    yield
      partial shouldBe full
      partial.map(_.revision) shouldBe full.map(_.revision)
      partial

  atest("get of an absent key returns None") {
    for
      (tree, _) <- fixture()
      v <- sameAsFull(tree, Key(15))
    yield
      v shouldBe None
  }

  atest("get of a tier-0 node's minimum key") {
    for
      (tree, rm) <- fixture()
      leaves <- tier0Nodes(kind, rm)
      key = leaves(1).minimum
      v <- sameAsFull(tree, key)
    yield
      initial should contain (key)
      v.map(_.value.bytes.toList) shouldBe Some(value(key.bytes.last).bytes.toList)
  }

  atest("get of a node's last key") {
    for
      (tree, rm) <- fixture()
      leaves <- tier0Nodes(kind, rm)
      key = leaves.head.entries.last._1
      v <- sameAsFull(tree, key)
    yield
      leaves.head.maximum.isDefined shouldBe true
      v.map(_.value.bytes.toList) shouldBe Some(value(key.bytes.last).bytes.toList)
  }

  atest("get of a key above the last node's maximum returns None") {
    for
      (tree, _) <- fixture()
      v <- sameAsFull(tree, Key(1000))
    yield
      v shouldBe None
  }

  atest("get after a split moved the key right through a stale root") {
    for
      (tree, rm) <- fixture()
      (rootTier, _, oroot) <- rm.getFreshRootNode()
      staleRoot = oroot.get
      leaves <- tier0Nodes(kind, rm)
      first = leaves.head
      target = first.entries.last._1
      // Fill the gap below target until the first node splits and target moves right
      targetInt = (1 to 20).map(_ * 10).find(i => Key(i) == target).get
      gap = (1 to 9).toList.map(i => Key(targetInt - i))
      _ <- setAll(open(kind, rm), gap)
      after <- tier0Nodes(kind, rm)
      staleTree = new TieredKeyValueList(client, new StaleOnceRootManager(rm, staleRoot, rootTier))
      v <- staleTree.get(target)
      full <- fullValue(tree, target)
    yield
      rootTier should be >= 1
      after.find(_.keyInRange(target)).get.pointer.id should not be first.pointer.id
      v shouldBe full
      v.map(_.value.bytes.toList) shouldBe Some(value(target.bytes.last).bytes.toList)
  }

  atest("get reads tier-0 nodes with KeySet") {
    for
      (_, created) <- fixture()
      leaves <- tier0Nodes(kind, created)
      counting = new CountingReader(client)
      rm = new KVObjectRootManager(client, created.treeKey, created.pointer, TierCache.default(), Some(counting))
      tree = new TieredKeyValueList(client, rm)
      key = leaves(1).entries.head._1
      v <- tree.get(key)
    yield
      v.map(_.value.bytes.toList) shouldBe Some(value(key.bytes.last).bytes.toList)
      counting.keys(leaves(1).pointer.id) shouldBe 1
      counting.full(leaves(1).pointer.id) shouldBe 0
  }

  atest("a partial tier-0 node is never cached") {
    for
      (tree, rm) <- fixture()
      leaves <- tier0Nodes(kind, rm)
      _ <- Future.sequence(leaves.map(n => tree.get(n.entries.head._1)))
    yield
      leaves.map(n => rm.cache.node(0, n.pointer.id)).flatten shouldBe empty
  }

  /** Hands out `stale` as the root node on the first getRootNode call, then defers to `real` */
  private class StaleOnceRootManager(real: RootManager, stale: ListNode, staleTier: Int) extends RootManager:
    private var served = false
    def cache: TierCache = real.cache
    def getRoot(): Future[Root] = real.getRoot()
    def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = real.getFreshRootNode()
    def readStoredRoot(): Future[Root] = real.readStoredRoot()
    def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = synchronized:
      if served then
        real.getRootNode()
      else
        served = true
        Future.successful((staleTier, stale.ordering, Some(stale)))
    def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
      real.createInitialNode(contents)
    def getAllocatorForTier(tier: Int): Future[io.github.aspen_ddp.aspen.client.ObjectAllocator] =
      real.getAllocatorForTier(tier)
    def getMaxNodeSize(tier: Int): Future[Int] = real.getMaxNodeSize(tier)
    def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                         (using tx: Transaction): Future[Unit] = real.prepareRootUpdate(from, newTier, onewRoot)
    def encode(): Array[Byte] = real.encode()
    def typeId: RootManagerTypeId = real.typeId

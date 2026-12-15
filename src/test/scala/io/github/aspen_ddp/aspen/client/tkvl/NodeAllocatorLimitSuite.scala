package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{AspenClient, GroupObjectAllocatorId, ObjectAllocator, ObjectAllocatorId, ObjectReader, PoolObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, IDAPolicy}
import io.github.aspen_ddp.aspen.common.{Radicle, SizeLimits}
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState}
import org.scalatest.compatible.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

object NodeAllocatorLimitSuite:
  val sliceLimit: Int = 4096

  /** Resolves `f` to the NodeSizeExceedsAllocatorLimit it fails with, or fails the test */
  def limitError(f: Future[Any])(using ExecutionContext): Future[NodeSizeExceedsAllocatorLimit] =
    f.transform:
      case Failure(e: NodeSizeExceedsAllocatorLimit) => Success(e)
      case other => Failure(new Exception(s"Expected NodeSizeExceedsAllocatorLimit, got $other"))

  /** An allocator whose reported limit can be changed, standing in for one whose limit overstates or understates
    * the pools it allocates from. Objects are created through `delegate`.
    */
  class StubAllocator(val delegate: ObjectAllocator, var limit: Option[Int]) extends ObjectAllocator:
    val client: AspenClient = delegate.client
    val allocatorId: ObjectAllocatorId = delegate.allocatorId
    def maxObjectSize: Option[Int] = limit
    protected[client] def createDataObjectPointer()(using t: Transaction): Future[DataObjectPointer] =
      delegate.createDataObjectPointer()
    protected[client] def createKeyValueObjectPointer()(using t: Transaction): Future[KeyValueObjectPointer] =
      delegate.createKeyValueObjectPointer()

  /** A NodeAllocator whose single tier allocates through `stub` */
  class StubNodeAllocator(client: AspenClient, stub: StubAllocator, maxNodeSize: Int)
    extends NodeAllocator(client, List((stub.allocatorId, maxNodeSize))):
    override protected def lookupAllocator(allocatorId: ObjectAllocatorId): Future[ObjectAllocator] =
      Future.successful(stub)


/** Fills a single node to the node code's own limit with tiny entries and checks every insert commits (the
  * stores vote abort on any KeyValue growth above `IDA.maxKVSliceSize(sliceLimit)`, which `nodeLimit` is) and that
  * the stored slice stays within the limit.
  */
trait NodeFillBehaviour:
  this: IntegrationTestSuite =>

  import NodeAllocatorLimitSuite.sliceLimit

  override def testPoolMaxSliceSize: Option[Int] = Some(sliceLimit)
  override def testStoreMaxSliceSize: Option[Long] = Some(sliceLimit.toLong)

  /** The KeyValue node size limit of the test pool: the KeyValue slice limit its IDA sets (IDA.maxKVSliceSize) */
  def nodeLimit: Int = NodeAllocator.nodeSizeLimit(testIda, Some(sliceLimit)).get

  def fillNode(minKey: Key, tailKey: Key, entryKeyPrefix: Array[Byte]): Future[Assertion] =
    given ExecutionContext = executionContext

    val nodeAllocator = new NodeAllocator(client, List((PoolObjectAllocatorId(Radicle.poolId), nodeLimit)))
    val tail = KeyValueListPointer(tailKey, radicle)

    def entryKey(i: Int): Key = Key(entryKeyPrefix ++ Array[Byte]((i >> 8).toByte, i.toByte))

    /** Inserts entry i; true if it committed in place, false if the node code chose to split instead */
    def insertOnce(alloc: ObjectAllocator, ptr: KeyValueObjectPointer, i: Int): Future[Boolean] =
      var split = false
      val tx = TestTransactions.replaySafe(client.newTransaction())
      for
        kvos <- client.read(ptr)
        node = KeyValueListNode(client, KeyValueListPointer(minKey, ptr), ByteArrayKeyOrdering, kvos)
        _ <- node.insert(entryKey(i), Value(Array[Byte]()), nodeLimit, alloc,
          (_, _) => { split = true; Future.unit })(using tx)
        committed <-
          if split then
            tx.abort(new Exception("split not wanted"))
            Future.successful(false)
          else
            tx.commit().map(_ => true)
      yield committed

    def fill(alloc: ObjectAllocator, ptr: KeyValueObjectPointer, i: Int): Future[Int] =
      insertOnce(alloc, ptr, i).flatMap: inPlace =>
        if inPlace then
          fill(alloc, ptr, i + 1)
        else
          Future.successful(i)

    for
      _ <- nodeAllocator.validate()
      alloc <- nodeAllocator.getAllocatorForTier(0)
      tx0 = client.newTransaction()
      kvos0 <- client.read(radicle)
      _ = tx0.bumpVersion(radicle, kvos0.revision)
      ptr <- alloc.allocateKeyValueObject(Map(), Some(minKey), Some(tailKey), None, Some(Value(tail.toArray)))(using tx0)
      _ <- tx0.commit()
      inserted <- fill(alloc, ptr, 0)
      kvos <- client.read(ptr)
    yield
      val contents = kvos.contents.map((k, vs) => k -> new ValueState(vs.value, vs.revision, vs.timestamp))
      val storedSlice = KVObjectState.encodedSizeIDA(kvos.ida, kvos.minimum, kvos.maximum, kvos.left, kvos.right,
        contents)
      inserted should be > 1
      kvos.contents.size should be (inserted)
      storedSlice should be <= nodeLimit


class NodeAllocatorLimitSuite extends IntegrationTestSuite with NodeFillBehaviour:
  import NodeAllocatorLimitSuite.*

  private val poolTier = PoolObjectAllocatorId(Radicle.poolId)

  private def allocator(sizes: Int*): NodeAllocator =
    new NodeAllocator(client, sizes.map(sz => (poolTier, sz)).toList)

  atest("a tier whose maxNodeSize equals the allocator limit validates"):
    allocator(nodeLimit).validate().map(_ => succeed)

  atest("a tier one byte above the limit fails naming the tier, requested size and limit"):
    limitError(allocator(nodeLimit, nodeLimit + 1).validate()).map: err =>
      err.tier should be (1)
      err.requested should be (nodeLimit + 1)
      err.limit should be (nodeLimit)

  atest("Root.create rejects a node size above the limit"):
    given tx: Transaction = client.newTransaction()
    for
      empty <- limitError(Root.create(client, ByteArrayKeyOrdering, allocator(nodeLimit + 1)))
      nonEmpty <- limitError(Root.create(client, ByteArrayKeyOrdering, allocator(nodeLimit, nodeLimit + 1),
        Map(Key(Array[Byte](1)) -> Value(Array[Byte](2)))))
    yield
      empty.tier should be (0)
      nonEmpty.tier should be (1)

  atest("Root.create accepts a node size at the limit"):
    given tx: Transaction = client.newTransaction()
    Root.create(client, ByteArrayKeyOrdering, allocator(nodeLimit)).map: root =>
      root.nodeAllocator.getMaxNodeSize(0) should be (nodeLimit)

  atest("a decoded root with a bad node size fails when it allocates a node"):
    val decoded = Root(client, Root(0, ByteArrayKeyOrdering, None, allocator(nodeLimit, nodeLimit + 1)).encode())
    for
      v <- limitError(decoded.nodeAllocator.validate())
      t0 <- decoded.nodeAllocator.getAllocatorForTier(0)
      t1 <- limitError(decoded.nodeAllocator.getAllocatorForTier(1))
      t3 <- limitError(decoded.nodeAllocator.getAllocatorForTier(3))
    yield
      v.tier should be (1)
      t1.tier should be (1)
      // Tiers above the configured ones reuse the last tier's configuration and are checked as themselves
      t3.tier should be (3)
      t3.requested should be (nodeLimit + 1)

  atest("node allocation re-checks the allocator's current limit"):
    for
      pool <- client.getStoragePool(Radicle.poolId)
      stub = new StubAllocator(pool.allocator, Some(nodeLimit))
      na = new StubNodeAllocator(client, stub, nodeLimit)
      _ <- na.validate()
      _ = stub.limit = Some(1024)
      err <- limitError(na.getAllocatorForTier(0))
    yield
      err.tier should be (0)
      err.requested should be (nodeLimit)
      err.limit should be (1024)

  atest("an allocator reporting a stale limit fails where the node lands"):
    given tx: Transaction = client.newTransaction()
    for
      pool <- client.getStoragePool(Radicle.poolId)
      stub = new StubAllocator(pool.allocator, None)
      na = new StubNodeAllocator(client, stub, nodeLimit * 2)
      _ <- na.validate()
      alloc <- na.getAllocatorForTier(0)
      err <- limitError(alloc.allocateKeyValueObject(Map()))
    yield
      err.tier should be (0)
      err.requested should be (nodeLimit * 2)
      err.limit should be (nodeLimit)

  atest("a split finalization whose upper tier exceeds its limit still completes"):
    val treeKey = Key(Array[Byte](9))
    // Tier 0 is valid, tier 1 is not. setNewRoot does not validate, standing in for a root written before the
    // guard or decoded from storage.
    val na = allocator(nodeLimit, nodeLimit + 1)
    for
      pool <- client.getStoragePool(Radicle.poolId)
      tx0 = client.newTransaction()
      host <- pool.allocator.allocateKeyValueObject(Map())(using tx0)
      rootNode <- pool.allocator.allocateKeyValueObject(Map())(using tx0)
      newNode <- pool.allocator.allocateKeyValueObject(Map())(using tx0)
      kvos0 <- client.read(radicle)
      _ = tx0.bumpVersion(radicle, kvos0.revision)
      _ <- tx0.commit()
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      frm = KVObjectRootManager.setNewRoot(client, host, treeKey,
        Root(0, ByteArrayKeyOrdering, Some(rootNode), na))(using tx1)
      _ <- tx1.commit()
      rootManager <- frm
      action = new SplitFinalizationAction(client, null, rootManager, 1, Key(Array[Byte](5)), newNode)
      _ = action.execute()
      // Creating the tier-1 root fails NodeSizeExceedsAllocatorLimit; the action must still complete successfully
      _ <- action.complete
      root <- rootManager.getRoot()
    yield
      root.tier should be (0)

  atest("a node filled to the node code's limit with tiny entries and long bounds fits in a slice"):
    fillNode(Key(Array.fill[Byte](200)(1)), Key(Array.fill[Byte](200)(0x7f)), Array[Byte](2))


class NodeAllocatorUnlimitedSuite extends IntegrationTestSuite:
  atest("a pool with no declared limit still limits nodes to what the global object cap allows"):
    val limit = NodeAllocator.nodeSizeLimit(testIda, Some(SizeLimits.clampSliceSize(testIda, None))).get
    for
      _ <- new NodeAllocator(client, List((PoolObjectAllocatorId(Radicle.poolId), limit))).validate()
      err <- new NodeAllocator(client, List((PoolObjectAllocatorId(Radicle.poolId), limit + 1))).validate()
        .map(_ => None).recover { case e: NodeSizeExceedsAllocatorLimit => Some(e) }
    yield
      err should be (Some(NodeSizeExceedsAllocatorLimit(0, limit + 1, limit)))

  atest("an unlimited group with an IDA rejects a node size above the cap-derived KeyValue limit"):
    val kvLimit = NodeAllocator.nodeSizeLimit(testIda, Some(SizeLimits.clampSliceSize(testIda, None))).get
    for
      groupId <- client.createAllocationGroup("unlimited-group", 0, None, IDAPolicy.ExactMatch, Some(testIda))
      _ <- new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), kvLimit))).validate()
      err <- new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), kvLimit + 1))).validate()
        .map(_ => None).recover { case e: NodeSizeExceedsAllocatorLimit => Some(e) }
    yield
      err should be (Some(NodeSizeExceedsAllocatorLimit(0, kvLimit + 1, kvLimit)))

  atest("an AllowAll group bounds DataObject nodes by the global object cap and leaves KeyValue nodes to the stores"):
    val cap = SizeLimits.MaxObjectBytes
    for
      groupId <- client.createAllocationGroup("allow-all-group", 0, None, IDAPolicy.AllowAll, None)
      _ <- new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), cap))).validate(TreeKind.DataObjects)
      err <- new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), cap + 1))).validate(TreeKind.DataObjects)
        .map(_ => None).recover { case e: NodeSizeExceedsAllocatorLimit => Some(e) }
      // No bound holds for KeyValue nodes across every member IDA: any size validates
      _ <- new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), Int.MaxValue))).validate()
    yield
      err should be (Some(NodeSizeExceedsAllocatorLimit(0, cap + 1, cap)))


/** Kind-aware node size limits. ReedSolomon(5, 3, 4) gives an object limit about three times the slice limit, so
  * the KeyValue-object limit (slice bytes) and the DataObject limit (object bytes) differ.
  */
class NodeAllocatorKindLimitSuite extends IntegrationTestSuite:
  import NodeAllocatorLimitSuite.*

  override def testIda: IDA = ReedSolomon(5, 3, 4)
  override def testPoolMaxSliceSize: Option[Int] = Some(sliceLimit)
  override def testStoreMaxSliceSize: Option[Long] = Some(sliceLimit.toLong)

  private val dataLimit: Int = testIda.maxObjectSize(sliceLimit.toLong)

  /** The KeyValue node limit: the KeyValue slice limit the IDA sets (IDA.maxKVSliceSize) */
  private val kvLimit: Int = testIda.maxKVSliceSize(sliceLimit.toLong).toInt

  private def allocator(sizes: Int*): NodeAllocator =
    new NodeAllocator(client, sizes.map(sz => (PoolObjectAllocatorId(Radicle.poolId), sz)).toList)

  test("the DataObject limit is the pool's object limit and the KeyValue limit its KeyValue slice limit"):
    assert(dataLimit > sliceLimit)
    assert(kvLimit < sliceLimit)
    assert(NodeAllocator.nodeSizeLimit(testIda, Some(sliceLimit), TreeKind.DataObjects) == Some(dataLimit))
    assert(NodeAllocator.nodeSizeLimit(testIda, Some(sliceLimit), TreeKind.KeyValueObjects) == Some(kvLimit))
    assert(NodeAllocator.nodeSizeLimit(testIda, Some(sliceLimit)) == Some(kvLimit))
    assert(NodeAllocator.nodeSizeLimit(testIda, None, TreeKind.DataObjects) == None)

  atest("a tier at the DataObject limit validates for DataObjects but not for KeyValue objects"):
    for
      _ <- allocator(dataLimit).validate(TreeKind.DataObjects)
      kv <- limitError(allocator(dataLimit).validate(TreeKind.KeyValueObjects))
      kvDefault <- limitError(allocator(dataLimit).validate())
    yield
      assert(kv == NodeSizeExceedsAllocatorLimit(0, dataLimit, kvLimit))
      assert(kvDefault == kv)

  atest("for each kind a tier above the pool limit fails validate and getAllocatorForTier"):
    for
      data <- limitError(allocator(dataLimit, dataLimit + 1).validate(TreeKind.DataObjects))
      dataTier <- limitError(allocator(dataLimit, dataLimit + 1).getAllocatorForTier(1, TreeKind.DataObjects))
      kv <- limitError(allocator(kvLimit, kvLimit + 1).validate(TreeKind.KeyValueObjects))
      kvTier <- limitError(allocator(kvLimit, kvLimit + 1).getAllocatorForTier(1, TreeKind.KeyValueObjects))
    yield
      assert(data == NodeSizeExceedsAllocatorLimit(1, dataLimit + 1, dataLimit))
      assert(dataTier == data)
      assert(kv == NodeSizeExceedsAllocatorLimit(1, kvLimit + 1, kvLimit))
      assert(kvTier == kv)

  atest("Root.create and createNewTree validate the node allocator for the tree's kind"):
    val content = Map(Key(Array[Byte](1)) -> Value(Array[Byte](1)))
    given tx: Transaction = client.newTransaction()
    for
      pool <- client.getStoragePool(Radicle.poolId)
      host <- pool.allocator.allocateKeyValueObject()
      root <- Root.create(client, ByteArrayKeyOrdering, allocator(dataLimit), content, TreeKind.DataObjects)
      kv <- limitError(Root.create(client, ByteArrayKeyOrdering, allocator(dataLimit), content))
      _ <- KVObjectRootManager.createNewTree(client, host, Key(Array[Byte](1)), ByteArrayKeyOrdering,
        allocator(dataLimit), content, TreeKind.DataObjects)
      kvTree <- limitError(KVObjectRootManager.createNewTree(client, host, Key(Array[Byte](2)), ByteArrayKeyOrdering,
        allocator(dataLimit), content))
      data <- limitError(KVObjectRootManager.createNewTree(client, host, Key(Array[Byte](3)), ByteArrayKeyOrdering,
        allocator(dataLimit + 1), Map(), TreeKind.DataObjects))
    yield
      assert(root.kind == TreeKind.DataObjects)
      assert(root.orootObject.exists(_.isInstanceOf[DataObjectPointer]))
      assert(kv == NodeSizeExceedsAllocatorLimit(0, dataLimit, kvLimit))
      assert(kvTree == kv)
      assert(data == NodeSizeExceedsAllocatorLimit(0, dataLimit + 1, dataLimit))

  atest("a group tier is fully checked against the group's slice limit and IDA for each kind"):
    for
      groupId <- client.createAllocationGroup("node-limit-group", level = 0, maxSliceSize = Some(sliceLimit),
        ida = Some(testIda))
      _ <- AllocationGroupState.addPool(client, Radicle.poolId, groupId)
      groupTier = (sz: Int) => new NodeAllocator(client, List((GroupObjectAllocatorId(groupId), sz)))
      _ <- groupTier(dataLimit).validate(TreeKind.DataObjects)
      _ <- groupTier(kvLimit).validate(TreeKind.KeyValueObjects)
      kv <- limitError(groupTier(dataLimit).validate(TreeKind.KeyValueObjects))
      data <- limitError(groupTier(dataLimit + 1).validate(TreeKind.DataObjects))
    yield
      assert(kv == NodeSizeExceedsAllocatorLimit(0, dataLimit, kvLimit))
      assert(data == NodeSizeExceedsAllocatorLimit(0, dataLimit + 1, dataLimit))

  atest("a DataObject node allocated in a pool below the tier's node size fails where the node lands"):
    given tx: Transaction = client.newTransaction()
    for
      pool <- client.getStoragePool(Radicle.poolId)
      stub = new StubAllocator(pool.allocator, None)
      na = new StubNodeAllocator(client, stub, dataLimit + 1)
      _ <- na.validate(TreeKind.DataObjects)
      alloc <- na.getAllocatorForTier(0, TreeKind.DataObjects)
      err <- limitError(alloc.allocateDataObject())
    yield
      assert(err == NodeSizeExceedsAllocatorLimit(0, dataLimit + 1, dataLimit))

  atest("a DataObject node at the pool limit allocates"):
    given tx: Transaction = client.newTransaction()
    for
      pool <- client.getStoragePool(Radicle.poolId)
      stub = new StubAllocator(pool.allocator, None)
      na = new StubNodeAllocator(client, stub, dataLimit)
      alloc <- na.getAllocatorForTier(0, TreeKind.DataObjects)
      ptr <- alloc.allocateDataObject()
    yield
      assert(ptr.poolId == Radicle.poolId)


/** `KeyValueNodeEncoding` delegates to the `KeyValueListNode` statics */
class KeyValueNodeEncodingSuite extends IntegrationTestSuite:

  private def key(i: Int): Key = Key(Array[Byte](i.toByte))
  private def value(i: Int): Value = Value(Array[Byte](i.toByte, i.toByte))

  /** Entries as (key, value) numbers: Key and Value compare by reference */
  private def bytes(node: ListNode): List[(Int, Int)] =
    node.entries.map((k, v) => (k.bytes.head.toInt, v.bytes.head.toInt))

  test("NodeEncoding selects the KeyValue encoding and it uses the KeyValue node size limit"):
    val enc = NodeEncoding(TreeKind.KeyValueObjects)
    assert(enc eq KeyValueNodeEncoding)
    assert(enc.kind == TreeKind.KeyValueObjects)
    assert(enc.nodeSizeLimit(ReedSolomon(5, 3, 4), Some(4096)) ==
      NodeAllocator.nodeSizeLimit(ReedSolomon(5, 3, 4), Some(4096), TreeKind.KeyValueObjects))

  atest("allocate, insert, read and delete through the encoding"):
    val enc = KeyValueNodeEncoding
    val noSplit: (Key, ObjectPointer) => Future[Unit] = (_, _) => Future.failed(new Exception("no split expected"))
    val noJoin: (Key, ObjectPointer) => Future[Unit] = (_, _) => Future.failed(new Exception("no join expected"))
    for
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx0 = client.newTransaction()
      kvos0 <- client.read(radicle)
      _ = tx0.bumpVersion(radicle, kvos0.revision)
      ptr <- enc.allocate(alloc, ByteArrayKeyOrdering, Map(key(1) -> value(1)))(using tx0)
      _ <- tx0.commit()
      n0 <- enc.read(client, ptr, Key.AbsoluteMinimum, ByteArrayKeyOrdering, "test read")
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      _ <- enc.insert(n0, key(2), value(2), 4096, alloc, noSplit, PutRequirement.Checked)(using tx1)
      _ <- tx1.commit()
      n1 <- enc.read(client, ptr, Key.AbsoluteMinimum, ByteArrayKeyOrdering, "test read")
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- enc.delete(n1, key(1), 4096, noJoin)(using tx2)
      _ <- tx2.commit()
      n2 <- enc.read(client, ptr, Key.AbsoluteMinimum, ByteArrayKeyOrdering, "test read")
    yield
      assert(n0.pointer == ptr)
      assert(bytes(n0) == List(1 -> 1))
      assert(bytes(n1) == List(1 -> 1, 2 -> 2))
      assert(bytes(n2) == List(2 -> 2))

  atest("a node that is not a KeyValueListNode is rejected"):
    val other = new ListNode:
      def reader: ObjectReader = client
      def pointer: ObjectPointer = radicle
      def minimum: Key = Key.AbsoluteMinimum
      def maximum: Option[Key] = None
      def link: Option[NodeLink] = None
      def ordering: KeyOrdering = ByteArrayKeyOrdering
      def revision: ObjectRevision = ObjectRevision.Null
      def refcount: ObjectRefcount = ObjectRefcount(0, 1)
      def entries: List[(Key, Value)] = Nil
      def get(key: Key): Option[Value] = None
      def size: Int = 0
      def keyInRange(key: Key): Boolean = true
    given tx: Transaction = client.newTransaction()
    val err = intercept[IllegalArgumentException]:
      KeyValueNodeEncoding.delete(other, key(1), 4096, (_, _) => Future.unit)
    Future.successful(assert(err.getMessage.contains("KeyValueListNode")))


/** RandomAccessReedSolomon slices hold whole cells, so a short right pointer occupies a full cell of every slice */
class NodeAllocatorRandomAccessFillSuite extends IntegrationTestSuite with NodeFillBehaviour:
  override def testIda: IDA = RandomAccessReedSolomon(3, 2, 2, 256)

  atest("a node filled to the node code's limit fits in an random-access reed-solomon slice"):
    fillNode(Key(Array[Byte](1)), Key(Array[Byte](0x7f)), Array[Byte](2))


/** The node code's accounting against the store's measure, for every IDA, without a network */
class NodeOverheadSuite extends AnyFunSuite with Matchers:

  private val ptr = KeyValueObjectPointer(io.github.aspen_ddp.aspen.common.objects.ObjectId(new UUID(1, 2)),
    io.github.aspen_ddp.aspen.common.pool.PoolId(new UUID(3, 4)))

  private val idas: List[IDA] = List(Replication(3, 2), ReedSolomon(5, 3, 4), RandomAccessReedSolomon(3, 2, 2, 256))

  test("a node filled to maxNodeSize less the node overhead never exceeds maxNodeSize as the store measures it"):
    for
      ida <- idas
      boundLen <- List(0, 1, 127, 128, 300)
      withTail <- List(false, true)
      valueLen <- List(0, 1, 100)
    do
      val maxNodeSize = 1 << 16
      val minimum = Key(Array.fill[Byte](boundLen)(1))
      val tail = if withTail then Some(KeyValueListPointer(Key(Array.fill[Byte](boundLen)(0x7f)), ptr)) else None
      val value = Value(Array.fill[Byte](valueLen)(5))
      var contents = Map[Key, ValueState]()
      var used = 0
      var i = 0
      var full = false
      while !full do
        val key = Key(Array[Byte](2, (i >> 16).toByte, (i >> 8).toByte, i.toByte))
        val pair = KVObjectState.idaEncodedPairSize(ida, key, value)
        val capacity = maxNodeSize - KeyValueListNode.nodeOverhead(ida, minimum, tail.map(_.minimum), tail,
          contents.size)
        if used + pair < capacity then
          contents += key -> new ValueState(value, ObjectRevision.Null, HLCTimestamp.Zero)
          used += pair
          i += 1
        else
          full = true
      val stored = KVObjectState.encodedSizeIDA(ida, Some(minimum), tail.map(_.minimum), None,
        tail.map(p => Value(p.toArray)), contents)
      withClue(s"$ida bounds=$boundLen tail=$withTail value=$valueLen entries=${contents.size}: "):
        stored should be <= maxNodeSize
        stored should be > maxNodeSize - 2 * KVObjectState.idaEncodedPairSize(ida, Key(Array[Byte](2, 0, 0, 0)), value)

package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{InterceptingReader, InvalidObject, ObjectState, ReadTimeout, TestTransactions}

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future
import scala.util.{Failure, Success}

/** Root manager behavior and the tree-level edge cases that the larger TKVL suites leave out: insert requirements,
  * deletes of absent keys, deletes with requirements, the empty key, and nodes handed out by `getContainingNode`.
  */
class KVObjectRootManagerSuite extends IntegrationTestSuite with org.scalatest.ParallelTestExecution:

  private val treeKey = Key(Array[Byte](0))

  private def value(i: Int): Value = Value(Array.fill[Byte](10)(i.toByte))

  private def bytes(ovs: Option[io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState]): Option[List[Byte]] =
    ovs.map(_.value.bytes.toList)

  private def rootHost(): Future[KeyValueObjectPointer] =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- pool.allocator.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()
    yield
      ptr

  private def newTree(host: KeyValueObjectPointer, maxNodeSize: Int = 4096): Future[KVObjectRootManager] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    for
      froot <- KVObjectRootManager.createNewTree(client, host, treeKey, ByteArrayKeyOrdering,
        new SinglePoolNodeAllocator(client, Radicle.poolId, maxNodeSize), Map())(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      rm <- froot
    yield
      rm

  private def newTree(): Future[KVObjectRootManager] = rootHost().flatMap(newTree(_))

  private def inTx(update: Transaction => Future[Unit]): Future[Unit] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    update(tx).flatMap(_ => tx.commit()).flatMap(_ => waitForTransactionsToComplete())

  /** A tree of tier >= 1: small nodes and enough keys to split the root */
  private def multiTierTree(): Future[KVObjectRootManager] =
    for
      host <- rootHost()
      rm <- newTree(host, 256)
      tree <- rm.getTree()
      _ <- (0 until 40).foldLeft(Future.unit): (f, i) =>
        f.flatMap(_ => inTx(tx => tree.set(Key(i), value(i))(using tx)))
      (tier, _, _) <- rm.getFreshRootNode()
      _ = assert(tier >= 1)
    yield
      rm

  atest("a warm multi-tier root is served without reads"):
    for
      rm <- multiTierTree()
      _ <- rm.getRootNode()
      _ <- waitForTransactionsToComplete()
      (_, rootNodeReads) <- net.countReads(rm.getRootNode())
      (_, rootReads) <- net.countReads(rm.getRoot())
      (_, sizeReads) <- net.countReads(rm.getMaxNodeSize(0))
      (_, allocReads) <- net.countReads(rm.getAllocatorForTier(0))
    yield
      assert(rootNodeReads.isEmpty)
      assert(rootReads.isEmpty)
      assert(sizeReads.isEmpty)
      assert(allocReads.isEmpty)

  atest("a tier-0 root is always read"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      (_, _, onode) <- rm.getRootNode()
      _ <- waitForTransactionsToComplete()
      (_, reads) <- net.countReads(rm.getRootNode())
    yield
      assert(reads.contains(rm.pointer.id))
      assert(reads.contains(onode.get.pointer.id))

  atest("getFreshRootNode bypasses and refreshes the cache"):
    for
      a <- multiTierTree()
      b = new KVObjectRootManager(client, a.treeKey, a.pointer)
      (tier, _, _) <- a.getRootNode()
      root <- a.getRoot()
      before = a.cache.root
      // Changes the revision of the root entry behind a's back
      _ <- inTx(tx => b.prepareRootUpdate(RootId(tier, root.orootObject), tier, root.orootObject)(using tx))
      (_, reads) <- net.countReads(a.getFreshRootNode())
    yield
      assert(before.isDefined)
      assert(reads.contains(a.pointer.id))
      assert(a.cache.root.get.revision != before.get.revision)
      assert(a.cache.root.get.root.tier >= 1)

  atest("root writes read fresh"):
    for
      a <- multiTierTree()
      b = new KVObjectRootManager(client, a.treeKey, a.pointer)
      (tier, _, _) <- a.getRootNode()
      root <- a.getRoot()
      _ = assert(a.cache.root.isDefined)
      _ <- inTx(tx => b.prepareRootUpdate(RootId(tier, root.orootObject), tier, root.orootObject)(using tx))
      // a's cached revision of the root entry is now stale
      _ <- inTx(tx => a.prepareRootUpdate(RootId(tier, root.orootObject), tier, root.orootObject)(using tx))
    yield
      succeed

  atest("encode and createRootManager round-trip to a manager for the same tree"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(7), value(7))(using tx))
      copy = KVObjectRootManager.createRootManager(client, rm.encode())
      v <- new TieredKeyValueList(client, copy).get(Key(7))
    yield
      assert(copy.treeKey == rm.treeKey)
      assert(copy.pointer == rm.pointer)
      assert(copy.typeId == rm.typeId)
      assert(bytes(v) == Some(value(7).bytes.toList))

  atest("a missing tree key fails with InvalidRoot"):
    for
      rm <- newTree()
      missing = new KVObjectRootManager(client, Key(Array[Byte](9)), rm.pointer)
      err <- missing.getRoot().failed
      err2 <- missing.getRootNode().failed
    yield
      assert(err.isInstanceOf[InvalidRoot])
      assert(err2.isInstanceOf[InvalidRoot])

  atest("a corrupt root entry fails with InvalidRoot"):
    for
      rm <- newTree()
      _ <- inTx(tx => Future.successful(tx.update(rm.pointer, None, None,
        List(KeyValueUpdate.Exists(treeKey)), List(Insert(treeKey, Array[Byte](1, 2, 3))))))
      err <- rm.getRoot().failed
    yield
      assert(err.isInstanceOf[InvalidRoot])

  atest("createNewTree over an existing tree key fails and leaves the tree alone"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- KVObjectRootManager.createNewTree(client, rm.pointer, treeKey, ByteArrayKeyOrdering,
        new SinglePoolNodeAllocator(client, Radicle.poolId), Map())(using tx)
      err <- tx.commit().failed
      v <- tree.get(Key(1))
    yield
      assert(err != null)
      assert(bytes(v) == Some(value(1).bytes.toList))

  atest("a root whose node object was deleted reads as an empty tree"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      root <- rm.getRoot()
      // The state of a deleteTree that removed the nodes but not yet updated the root
      _ <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum,
        root.orootObject.get.asInstanceOf[KeyValueObjectPointer]), ByteArrayKeyOrdering, None)
      (tier, _, onode) <- rm.getRootNode()
      v <- tree.get(Key(1))
    yield
      assert(tier == 0)
      assert(onode.isEmpty)
      assert(v.isEmpty)

  /** Deletes the object hosting `rm`'s root */
  private def deleteHost(rm: KVObjectRootManager): Future[Unit] =
    for
      host <- client.read(rm.pointer)
      _ <- inTx(tx => Future.successful(tx.setRefcount(rm.pointer, host.refcount, host.refcount.update(0))))
      gone <- client.readOptional(rm.pointer)
    yield
      assert(gone.isEmpty)

  atest("a tree whose host object was deleted reads as an empty, uncached tree that allocates nothing"):
    for
      rm <- multiTierTree()
      _ <- deleteHost(rm)
      fresh = new KVObjectRootManager(client, treeKey, rm.pointer)
      (tier, _, onode) <- fresh.getRootNode()
      (freshTier, _, freshNode) <- fresh.getFreshRootNode()
      v <- new TieredKeyValueList(client, fresh).get(Key(1))
      allocErr <- fresh.getAllocatorForTier(0).failed
      sizeErr <- fresh.getMaxNodeSize(0).failed
    yield
      assert(tier == 0 && onode.isEmpty)
      assert(freshTier == 0 && freshNode.isEmpty)
      assert(fresh.cache.root.isEmpty)
      assert(v.isEmpty)
      allocErr shouldBe a [TreeHostDeleted]
      sizeErr shouldBe a [TreeHostDeleted]

  atest("writes to a tree whose host object was deleted fail with TreeHostDeleted, aborting"):
    for
      rm <- newTree()
      _ <- deleteHost(rm)
      tree <- rm.getTree()
      setTx = client.newTransaction()
      setErr <- tree.set(Key(1), value(1))(using setTx).failed
      requireTx = client.newTransaction()
      requireErr <- tree.prepareUpdates(Nil, Nil, requireAbsent = List(Key(1)))(using requireTx).failed
      guardTx = client.newTransaction()
      guardErr <- tree.prepareUpdates(Nil, Nil, guardAbsent = List(Key(1)))(using guardTx).failed
      rootTx = client.newTransaction()
      rootErr <- rm.prepareRootUpdate(RootId(0, None), 0, None)(using rootTx).failed
    yield
      setErr shouldBe a [TreeHostDeleted]
      requireErr shouldBe a [TreeHostDeleted]
      guardErr shouldBe a [TreeHostDeleted]
      rootErr shouldBe a [TreeHostDeleted]

  atest("a host read failing with InvalidObject that does not prove deletion fails the root read"):
    for
      rm <- newTree()
      rrm = readingWith(rm, InterceptingReader(client, p =>
        if p == rm.pointer then Some(Future.failed[ObjectState](new InvalidObject(p, provesDeletion = false)))
        else None))
      err <- rrm.getFreshRootNode().failed
    yield
      err shouldBe a [InvalidObject]

  atest("split, join and tail removal actions on a tree whose host object was deleted complete"):
    for
      rm <- multiTierTree()
      (_, _, onode) <- rm.getFreshRootNode()
      node = onode.get.pointer
      _ <- deleteHost(rm)
      decoded = KVObjectRootManager.createRootManager(client, rm.encode())
      split = new SplitFinalizationAction(client, null, decoded, 1, Key(100), node)
      join = new JoinFinalizationAction(client, null, decoded, 1, Key(100), node)
      tail = new TailRemovalFinalizationAction(client, null, decoded, 1, Key(100), node)
      _ = List(split, join, tail).foreach(_.execute())
      _ <- within(scala.concurrent.duration.DurationInt(10).seconds, "the finalization actions"):
        Future.sequence(List(split.complete, join.complete, tail.complete))
    yield
      succeed

  /** A manager for `rm`'s tree that reads through `reader` and caches nothing */
  private def readingWith(rm: KVObjectRootManager, reader: InterceptingReader): KVObjectRootManager =
    new KVObjectRootManager(client, treeKey, rm.pointer, NoCache, Some(reader))

  /** A tree holding Key(1) and a manager for it whose root node reads fail with `err` */
  private def failingRootNode(err: ObjectPointer => Throwable): Future[KVObjectRootManager] =
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      root <- rm.getRoot()
      rootPtr = root.orootObject.get
    yield
      readingWith(rm, InterceptingReader(client, p =>
        if p == rootPtr then Some(Future.failed[ObjectState](err(p))) else None))

  atest("a root node read that times out fails the root read rather than reading as an empty tree"):
    for
      rm <- failingRootNode(p => new ReadTimeout(p))
      rootErr <- rm.getFreshRootNode().failed
      getErr <- new TieredKeyValueList(client, rm).get(Key(1)).failed
    yield
      rootErr shouldBe a [ReadTimeout]
      getErr shouldBe a [ReadTimeout]

  atest("a root node read failing with InvalidObject that does not prove deletion fails the root read"):
    for
      rm <- failingRootNode(p => new InvalidObject(p, provesDeletion = false))
      err <- rm.getFreshRootNode().failed
    yield
      err shouldBe a [InvalidObject]

  atest("a root node deleted by a root change between the host and node reads is followed to the new root"):
    for
      host <- rootHost()
      rm <- newTree(host)
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      stale <- client.read(host)
      oldRoot <- rm.getRoot()
      oldPtr = oldRoot.orootObject.get.asInstanceOf[KeyValueObjectPointer]
      alloc <- rm.getAllocatorForTier(0)
      // What a root reduction does: the host names a new root node and the old one is deleted
      tx = TestTransactions.replaySafe(client.newTransaction())
      newPtr <- alloc.allocateKeyValueObject(Map(Key(1) -> value(1)))(using tx)
      _ <- rm.prepareRootUpdate(RootId(0, Some(oldPtr)), 0, Some(newPtr))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      _ <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, oldPtr),
        ByteArrayKeyOrdering, None)
      // The first host read predates the change, so the node it names is gone by the time it is read
      firstHostRead = new AtomicBoolean(true)
      rrm = readingWith(rm, InterceptingReader(client, p =>
        if p == host && firstHostRead.getAndSet(false) then Some(Future.successful(stale)) else None))
      (tier, _, onode) <- rrm.getFreshRootNode()
      v <- new TieredKeyValueList(client, rrm).get(Key(1))
    yield
      assert(!firstHostRead.get)
      assert(tier == 0)
      assert(onode.map(_.pointer) == Some(newPtr))
      assert(bytes(v) == Some(value(1).bytes.toList))

  atest("prepareRootUpdate fails the transaction when the root changed after it was read"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      tx = client.newTransaction()
      _ <- rm.prepareRootUpdate(RootId(0, None), 0, None)(using tx)
      // The first insert replaces the root entry, so the revision the staged update requires is stale
      _ <- inTx(t => tree.set(Key(1), value(1))(using t))
      err <- tx.commit().failed
      root <- rm.getRoot()
      v <- tree.get(Key(1))
    yield
      assert(err != null)
      assert(root.orootObject.isDefined)
      assert(bytes(v) == Some(value(1).bytes.toList))

  atest("prepareRootUpdate refuses a root other than the one decided from, staging nothing"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      before <- rm.readStoredRoot()
      tx = client.newTransaction()
      // Decided from an empty tree, which the tree no longer is
      staged <- rm.prepareRootUpdate(RootId(0, None), 0, None)(using tx).transform(Success(_))
      after <- rm.readStoredRoot()
    yield
      staged shouldBe Failure(RootChanged(RootId(0, None), RootId(0, before.orootObject)))
      // Aborted: never committed, its result fails at once
      tx.result.value.flatMap(_.failed.toOption).exists(_.isInstanceOf[RootChanged]) shouldBe true
      assert(tx.isEmpty)
      assert(before.orootObject.isDefined)
      after.orootObject.map(_.id) shouldBe before.orootObject.map(_.id)

  atest("the allocator and node size for a tier come from the root's node allocator"):
    for
      host <- rootHost()
      rm <- newTree(host, 2048)
      size0 <- rm.getMaxNodeSize(0)
      size1 <- rm.getMaxNodeSize(1)
      alloc <- rm.getAllocatorForTier(0)
    yield
      assert(size0 == 2048)
      assert(size1 == 2048)
      assert(alloc != null)

  atest("an insert requiring the key not exist succeeds on an empty tree and fails on an existing key"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1), PutRequirement.MustNotExist)(using tx))
      tx = client.newTransaction()
      err <- tree.set(Key(1), value(2), PutRequirement.MustNotExist)(using tx).failed
      v <- tree.get(Key(1))
    yield
      assert(err.isInstanceOf[KeyAlreadyExists])
      assert(bytes(v) == Some(value(1).bytes.toList))

  atest("an insert requiring a revision succeeds with the current revision and fails with a stale one"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      v1 <- tree.get(Key(1))
      _ <- inTx(tx => tree.set(Key(1), value(2), PutRequirement.AtRevision(v1.get.revision))(using tx))
      tx = client.newTransaction()
      _ <- tree.set(Key(1), value(3), PutRequirement.AtRevision(v1.get.revision))(using tx)
      err <- tx.commit().failed
      v <- tree.get(Key(1))
    yield
      assert(err != null)
      assert(bytes(v) == Some(value(2).bytes.toList))

  atest("deleting an absent key stages nothing in an empty tree and in a single node tree"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      emptyTx = client.newTransaction()
      _ <- tree.delete(Key(5))(using emptyTx)
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      oneTx = client.newTransaction()
      _ <- tree.delete(Key(5))(using oneTx)
    yield
      assert(emptyTx.isEmpty)
      assert(oneTx.isEmpty)

  atest("a delete with a stale revision requirement fails and the key stays"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      _ <- inTx(tx => tree.set(Key(2), value(2))(using tx))
      v1 <- tree.get(Key(1))
      _ <- inTx(tx => tree.set(Key(1), value(9))(using tx))
      tx = client.newTransaction()
      _ <- tree.delete(Key(1), None, List(KeyValueUpdate.KeyRevision(Key(1), v1.get.revision)))(using tx)
      err <- tx.commit().failed
      v <- tree.get(Key(1))
    yield
      assert(err != null)
      assert(bytes(v) == Some(value(9).bytes.toList))

  atest("a delete with a current revision requirement removes the key"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      _ <- inTx(tx => tree.set(Key(2), value(2))(using tx))
      v1 <- tree.get(Key(1))
      _ <- inTx(tx => tree.delete(Key(1), None, List(KeyValueUpdate.KeyRevision(Key(1), v1.get.revision)))(using tx))
      v <- tree.get(Key(1))
      v2 <- tree.get(Key(2))
    yield
      assert(v.isEmpty)
      assert(v2.isDefined)

  atest("the empty key is an ordinary key, through splits and deletes"):
    // Small nodes so the empty key lives in the head node of a tree that has split several times
    val keys = Key.AbsoluteMinimum :: (1 to 25).map(i => Key(i)).toList
    for
      host <- rootHost()
      rm <- newTree(host, 500)
      tree <- rm.getTree()
      _ <- keys.foldLeft(Future.unit)((f, k) =>
        f.flatMap(_ => inTx(tx => tree.set(k, Value(new Array[Byte](60)))(using tx))))
      (tier, _, _) <- rm.getRootNode()
      found <- Future.sequence(keys.map(tree.get))
      seen <- {
        var visited = List[Key]()
        tree.foreach((_, k, _) => { visited = k :: visited; Future.unit }).map(_ => visited.reverse)
      }
      _ <- inTx(tx => tree.delete(Key.AbsoluteMinimum)(using tx))
      gone <- tree.get(Key.AbsoluteMinimum)
      stillThere <- tree.get(Key(1))
    yield
      assert(tier > 0)
      assert(found.forall(_.isDefined))
      assert(seen == keys)
      assert(gone.isEmpty)
      assert(stillThere.isDefined)

  atest("TieredKeyValueListNode set, delete and rename act on the containing node"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      _ <- inTx(tx => tree.set(Key(1), value(1))(using tx))
      _ <- inTx(tx => tree.set(Key(2), value(2))(using tx))
      onode <- tree.getContainingNode(Key(1))
      node = onode.get
      _ <- inTx(tx => node.set(Key(3), value(3))(using tx))
      _ <- inTx(tx => node.rename(Key(2), Key(20))(using tx))
      _ <- inTx(tx => node.delete(Key(1))(using tx))
      v1 <- tree.get(Key(1))
      v2 <- tree.get(Key(2))
      v20 <- tree.get(Key(20))
      v3 <- tree.get(Key(3))
    yield
      assert(node.contains(Key(1)) && node.keys.size == 2)
      assert(v1.isEmpty)
      assert(v2.isEmpty)
      assert(bytes(v20) == Some(value(2).bytes.toList))
      assert(bytes(v3) == Some(value(3).bytes.toList))

  atest("getContainingNode of an empty tree is None"):
    for
      rm <- newTree()
      tree <- rm.getTree()
      node <- tree.getContainingNode(Key(1))
      v <- tree.get(Key(1))
    yield
      assert(node.isEmpty)
      assert(v.isEmpty)

  /** Forwards to the client's settled reader, counting the reads */
  private final class CountingReader extends io.github.aspen_ddp.aspen.client.ObjectReader:
    import io.github.aspen_ddp.aspen.client.*
    import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyOrdering}
    val reads = new java.util.concurrent.atomic.AtomicInteger(0)
    private def r = { reads.incrementAndGet(); client.settledReader }
    def client: AspenClient = KVObjectRootManagerSuite.this.client
    def read(p: DataObjectPointer, c: String): Future[DataObjectState] = r.read(p, c)
    def read(p: KeyValueObjectPointer, c: String): Future[KeyValueObjectState] = r.read(p, c)
    def readKeys(p: KeyValueObjectPointer, keys: List[Key], c: String): Future[KeyValueObjectState] =
      r.readKeys(p, keys, c)
    def readKeyRange(p: KeyValueObjectPointer, s: Key, e: Key, o: KeyOrdering, c: String): Future[KeyValueObjectState] =
      r.readKeyRange(p, s, e, o, c)
    def readMetadata(p: ObjectPointer, c: String): Future[MetadataObjectState] = r.readMetadata(p, c)
    def readRange(p: DataObjectPointer, o: Int, l: Option[Int], c: String): Future[DataObjectRangeState] =
      r.readRange(p, o, l, c)
    def readRanges(p: DataObjectPointer, rs: List[(Int, Int)], c: String): Future[List[DataObjectRangeState]] =
      r.readRanges(p, rs, c)
    def readRangedWriteState(p: DataObjectPointer, ws: List[RangedWrite], c: String): Future[RangedWriteState] =
      r.readRangedWriteState(p, ws, c)
    def readAppendPosition(p: DataObjectPointer, c: String): Future[AppendPosition] = r.readAppendPosition(p, c)

  atest("a tree reading with a settled reader writes with the client"):
    val counting = new CountingReader
    for
      plain <- multiTierTree()
      rm = new KVObjectRootManager(client, treeKey, plain.pointer, readWith = Some(counting))
      tree = new TieredKeyValueList(client, rm)
      v0 <- tree.get(Key(0))
      readsByGet = counting.reads.getAndSet(0)
      // Inserts that split nodes, deletes that empty and join them, a pinned set, a delete and a revision check
      _ <- inTx(tx => tree.prepareUpdates((40 until 60).toList.map(i => TKVLInsert(Key(i), value(i))),
             (0 until 20).toList.map(Key(_)))(using tx))
      _ <- inTx(tx => tree.prepareSetPinned(Key(70), value(70), PutRequirement.Checked)(using tx))
      _ <- inTx(tx => tree.delete(Key(20))(using tx))
      v21 <- plain.getTree().flatMap(_.get(Key(21))).map(_.get)
      _ <- inTx(tx => tree.prepareRequireRevisions(List(Key(21) -> v21.revision))(using tx))
      readsByWrites = counting.reads.get
      keys <- plain.getTree().flatMap(_.foldLeft(Set[Key]())((acc, c) => acc ++ c.keys))
    yield
      assert(v0.isDefined)
      assert(readsByGet > 0)
      assert(readsByWrites == 0)
      assert(keys == ((21 until 60).map(Key(_)).toSet + Key(70)))

  atest("foreachNode reads with the tree's reader"):
    val counting = new CountingReader
    for
      plain <- multiTierTree()
      tree = new TieredKeyValueList(client, new KVObjectRootManager(client, treeKey, plain.pointer, readWith = Some(counting)))
      walk <- tree.foreachNode((_, _) => Future.unit)
    yield
      assert(walk.complete)
      // Every node, and the root's host object
      assert(counting.reads.get == walk.visited + 1)

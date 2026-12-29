package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectSizeLimitExceeded, RegisteredTypeFactory, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceSetId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.DoesNotExist
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.util.{byte2int, byte2uuid}
import io.github.aspen_ddp.aspen.compute.{DurableTaskPointer, ServiceEntry, SteppedDurableTask}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskServiceState}
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, FsifConfig, MapBackend, RocksDBConfig}

import scala.concurrent.{ExecutionContext, Future}

class FsifIndexAllocationStrategySuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] = List(FsifIndexAllocationStrategy)

  private given ExecutionContext = executionContext

  private val ida = Replication(3, 2)

  /** A new ordinary pool on the bootstrap device set, with its stores served.
    *
    * The TestNetwork's host (`smgr`) never picks a new pool's stores up by itself: its host directory is `os.root`,
    * which holds no device directories, so it has no LocalStorageDeviceState and its device check has nothing to
    * reconcile. The stores are loaded into it directly, as in-memory MapBackends, which is all a store on the
    * bootstrap device is in this harness.
    */
  private def createServedPool(): Future[PoolId] =
    for
      poolId <- client.createNewStoragePool(s"fsif-strategy-${java.util.UUID.randomUUID()}", ida, None, RocksDBConfig(),
                  StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      loads = (0 until ida.width).toList.map: i =>
        net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, i.toByte)), None)
      _ = handleEvents()
      _ <- Future.sequence(loads)
      _ <- waitForTransactionsToComplete()
    yield poolId

  /** Allocates the zeroed bitmaps and points the pool at the strategy, in one transaction. Returns a fresh allocator
    * and the bitmap pointers.
    */
  private def installStrategy(poolId: PoolId, indexCount: Int, bitmaps: Int = 1)
                             : Future[(PoolObjectAllocator, List[KeyValueObjectPointer])] =
    for
      poolPtr <- client.getStoragePoolPointer(poolId)
      radiclePool <- client.getStoragePool(Radicle.poolId)
      tx = TestTransactions.replaySafe(client.newTransaction())
      entries <- FsifIndexAllocationStrategy.prepareBitmaps(indexCount, bitmaps, radiclePool.allocator)(using tx)
      _ = tx.update(poolPtr, None, None, entries.keys.toList.map(DoesNotExist(_)),
            entries.toList.map((k, v) => Insert(k, v.bytes)))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      _ = client.dropCachedStoragePool(poolId)
      pool <- client.getStoragePool(poolId)
    yield
      val (_, pointers) = FsifIndexAllocationStrategy.decodeConfig(
        entries(StoragePoolState.AllocationStrategyConfigKey).bytes)
      (new PoolObjectAllocator(client, pool), pointers)

  /** A pool with a single bitmap */
  private def install(indexCount: Int): Future[(PoolId, PoolObjectAllocator, KeyValueObjectPointer)] =
    installSplit(indexCount, 1).map(p => (p.poolId, p.allocator, p.bitmaps.head))

  private case class SplitPool(poolId: PoolId, allocator: PoolObjectAllocator, bitmaps: List[KeyValueObjectPointer],
                               strategy: FsifIndexAllocationStrategy.Strategy):
    def partition: FsifIndexPartition = strategy.partition

    /** Every index whose bit is set in any bitmap, read fresh */
    def setBits(): Future[Set[Int]] =
      Future.sequence(bitmaps.zipWithIndex.map: (ptr, b) =>
        FsifIndexAllocationStrategySuite.this.setBits(ptr).map(_.map(_ + partition.start(b))))
      .map(_.flatten.toSet)

    /** The revision of each bitmap's first key: the transaction that last wrote it */
    def firstKeyRevisions(): Future[List[ObjectRevision]] =
      Future.sequence(bitmaps.map(client.read(_)))
        .map(_.map(_.contents(FsifIndexBitmap.segmentKey(0)).revision))

  private def installSplit(indexCount: Int, bitmaps: Int): Future[SplitPool] =
    for
      poolId <- createServedPool()
      (allocator, pointers) <- installStrategy(poolId, indexCount, bitmaps)
      pool <- client.getStoragePool(poolId)
    yield SplitPool(poolId, allocator, pointers,
      pool.allocationStrategy.asInstanceOf[FsifIndexAllocationStrategy.Strategy])

  private def allocateMany(allocator: PoolObjectAllocator, count: Int): Future[List[ObjectPointer]] =
    (1 to count).foldLeft(Future.successful(List.empty[ObjectPointer])): (prev, _) =>
      prev.flatMap(acc => allocateOne(allocator).map(_ :: acc))

  /** Every index whose bit is set in one bitmap, relative to its range, read fresh */
  private def setBits(bitmap: KeyValueObjectPointer): Future[Set[Int]] =
    client.read(bitmap).map: kvos =>
      kvos.contents.toList.flatMap: (key, vs) =>
        val segment = byte2int(key.bytes)
        (0 until FsifIndexBitmap.SegmentBits).filter(b => FsifIndexBitmap.isSet(vs.value.bytes, b))
          .map(b => FsifIndexBitmap.index(segment, b))
      .toSet

  private def indexOf(ptr: ObjectPointer): Int = byte2int(ptr.storePointer)

  private def allocateOne(allocator: PoolObjectAllocator): Future[ObjectPointer] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    for
      ptr <- allocator.allocateDataObject(DataBuffer(Array[Byte](1)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield ptr

  private def delete(ptr: ObjectPointer): Future[Unit] =
    for
      meta <- client.readMetadata(ptr)
      tx = client.newTransaction()
      _ = tx.setRefcount(ptr, meta.refcount, meta.refcount.decrement())
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield ()

  /** Every enrolled system task's state object, read fresh */
  private def systemTasks(): Future[List[KeyValueObjectState]] =
    val services = TieredKeyValueList(client, KVObjectRootManager(client, Radicle.ServicesTreeKey, Radicle.pointer))
    for
      vs <- services.get(Key(SystemTaskExecutorService.ServiceUUID))
      enrolled <- SystemTaskServiceState.scan(client, ServiceEntry.decode(vs.get.value.bytes).statePointer)
      tasks <- Future.sequence(enrolled.map((_, ptr) => client.read(ptr)))
    yield tasks

  private def releaseTasks(): Future[List[KeyValueObjectState]] =
    systemTasks().map(_.filter: kvos =>
      byte2uuid(kvos.contents(SimpleTaskExecutor.TaskTypeKey).value.bytes) == FsifReleaseIndicesTask.typeUUID)

  /** Runs one enrolled task to completion in this client. No host claims the SystemTaskExecutorService here, so
    * nothing else runs it.
    */
  private def runTask(kvos: KeyValueObjectState): Future[Unit] =
    // createTask ignores the TaskExecutor
    val task = FsifReleaseIndicesTask.createTask(client, DurableTaskPointer(kvos.pointer), kvos.revision,
      kvos.contents, null)
    task.start()
    for
      _ <- task.completed
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("allocations get distinct 4-byte indices and set exactly their bits"):
    for
      (_, allocator, bitmap) <- install(3000)
      tx = client.newTransaction()
      dos <- Future.sequence((1 to 5).map(i => allocator.allocateDataObject(DataBuffer(Array[Byte](i.toByte)))(using tx)))
      kvs <- Future.sequence((1 to 2).map(_ => allocator.allocateKeyValueObject(Map())(using tx)))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      bits <- setBits(bitmap)
    yield
      val ptrs: List[ObjectPointer] = dos.toList ++ kvs.toList
      ptrs.foreach(_.storePointer.length should be(4))
      val indices = ptrs.map(indexOf)
      indices.distinct.size should be(7)
      indices.foreach(i => i should (be >= 0 and be < 3000))
      bits should be(indices.toSet)

  atest("allocations in one transaction stay in one segment until it is full"):
    // Only pointers are taken: segment choice happens when a pointer is created, and committing 1030 allocations
    // (each with its AllocationTree finalization action) would add nothing to what this checks
    for
      (_, allocator, _) <- install(2048)
      tx = client.newTransaction()
      ptrs <- Future.sequence((1 to 1030).map(_ => allocator.createDataObjectPointer()(using tx)))
    yield
      val bySegment = ptrs.map(indexOf).groupBy(i => FsifIndexBitmap.locate(i)._1).view.mapValues(_.size).toMap
      bySegment.values.toList.sorted should be(List(6, 1024))
      ptrs.map(indexOf).distinct.size should be(1030)

  atest("an aborted allocation leaves the bitmap unchanged"):
    for
      (_, allocator, bitmap) <- install(64)
      tx = client.newTransaction()
      _ <- allocator.allocateDataObject(DataBuffer(Array[Byte](1)))(using tx)
      _ = tx.update(radicle, None, None, List(DoesNotExist(Radicle.SystemIdKey)), Nil)
      failure <- tx.commit().failed
      _ <- waitForTransactionsToComplete()
      bits <- setBits(bitmap)
    yield
      failure shouldBe a[TransactionAborted]
      bits should be(Set())

  atest("a pointer created but never staged sets no bit"):
    for
      (_, allocator, bitmap) <- install(64)
      tx = client.newTransaction()
      unstaged <- allocator.createDataObjectPointer()(using tx)
      staged <- allocator.allocateDataObject(DataBuffer(Array[Byte](1)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      bits <- setBits(bitmap)
    yield
      indexOf(unstaged) should not be indexOf(staged)
      bits should be(Set(indexOf(staged)))

  atest("deleting an object clears its bit in the same transaction and the index can be reused"):
    for
      (_, allocator, bitmap) <- install(1)
      first <- allocateOne(allocator)
      afterAlloc <- setBits(bitmap)
      _ <- delete(first)
      afterDelete <- setBits(bitmap)
      second <- allocateOne(allocator)
      bits <- setBits(bitmap)
    yield
      afterAlloc should be(Set(0))
      afterDelete should be(Set())
      indexOf(second) should be(0)
      bits should be(Set(0))

  atest("a delete whose bitmap view predates its object's allocation aborts and leaves the bit set"):
    for
      (_, allocator, bitmap) <- install(16)
      tx = client.newTransaction()
      // Reads tx's view of the bitmap before o's allocation commits
      _ <- allocator.createDataObjectPointer()(using tx)
      o <- allocateOne(allocator)
      meta <- client.readMetadata(o)
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      failure <- tx.commit().failed
      _ <- waitForTransactionsToComplete()
      afterAbort <- setBits(bitmap)
      stillThere <- client.readMetadataOptional(o)
      // A fresh delete reads the current bitmap and clears the bit
      _ <- delete(o)
      afterRetry <- setBits(bitmap)
    yield
      failure shouldBe a[TransactionAborted]
      afterAbort should be(Set(indexOf(o)))
      stillThere.isDefined should be(true)
      afterRetry should be(Set())

  atest("a task release whose bitmap view predates the index's allocation aborts and leaves the bit set"):
    // FsifReleaseIndicesTask's step clears its bits through prepareRelease; a step commit that aborts is retried
    for
      (poolId, allocator, bitmap) <- install(16)
      pool <- client.getStoragePool(poolId)
      strategy = pool.allocationStrategy.asInstanceOf[FsifIndexAllocationStrategy.Strategy]
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- allocator.createDataObjectPointer()(using tx)
      o <- allocateOne(allocator)
      _ <- strategy.prepareRelease(poolId, Seq(indexOf(o)))(using tx)
      failure <- tx.commit().failed
      _ <- waitForTransactionsToComplete()
      afterAbort <- setBits(bitmap)
      retry = client.newTransaction()
      _ <- strategy.prepareRelease(poolId, Seq(indexOf(o)))(using retry)
      _ <- retry.commit()
      _ <- waitForTransactionsToComplete()
      afterRetry <- setBits(bitmap)
    yield
      failure shouldBe a[TransactionAborted]
      afterAbort should be(Set(indexOf(o)))
      afterRetry should be(Set())

  atest("one bitmap update can set bits in two segments"):
    // 1025 indices: segment 0 holds 0-1023, segment 1 holds only 1024. With 0-1022 pre-set, each segment has one free
    // index, so two allocations in one transaction take one from each, whichever segment is chosen first
    for
      (_, allocator, bitmap) <- install(1025)
      kvos <- client.read(bitmap)
      key0 = FsifIndexBitmap.segmentKey(0)
      filled = (0 until 1023).foldLeft(kvos.contents(key0).value.bytes)((bytes, b) =>
                 FsifIndexBitmap.withBit(bytes, b, true))
      fill = client.newTransaction()
      _ = fill.update(bitmap, None, None, List(KeyValueUpdate.KeyRevision(key0, kvos.contents(key0).revision)),
            List(Insert(key0, filled)))
      _ <- fill.commit()
      _ <- waitForTransactionsToComplete()
      tx = client.newTransaction()
      p1 <- allocator.allocateDataObject(DataBuffer(Array[Byte](1)))(using tx)
      p2 <- allocator.allocateDataObject(DataBuffer(Array[Byte](2)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      bits <- setBits(bitmap)
    yield
      Set(indexOf(p1), indexOf(p2)) should be(Set(1023, 1024))
      bits should be((0 to 1024).toSet)

  atest("an index freed in a transaction is not reallocated in it"):
    for
      (poolId, allocator, bitmap) <- install(1)
      o <- allocateOne(allocator)
      meta <- client.readMetadata(o)
      tx = client.newTransaction()
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      failure <- allocator.allocateDataObject(DataBuffer(Array[Byte](2)))(using tx).failed
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      afterDelete <- setBits(bitmap)
      next <- allocateOne(allocator)
    yield
      failure should be(FsifIndexAllocationStrategy.IndicesExhausted(poolId))
      afterDelete should be(Set())
      indexOf(next) should be(0)

  atest("a full pool fails allocation with IndicesExhausted"):
    for
      (poolId, allocator, bitmap) <- install(3)
      ptrs <- (1 to 3).foldLeft(Future.successful(List.empty[ObjectPointer])): (prev, _) =>
                prev.flatMap(acc => allocateOne(allocator).map(_ :: acc))
      tx = client.newTransaction()
      failure <- allocator.allocateDataObject(DataBuffer(Array[Byte](4)))(using tx).failed
      bits <- setBits(bitmap)
    yield
      ptrs.map(indexOf).toSet should be(Set(0, 1, 2))
      failure should be(FsifIndexAllocationStrategy.IndicesExhausted(poolId))
      bits should be(Set(0, 1, 2))

  atest("concurrent allocations in one segment: the second to commit aborts"):
    for
      (_, allocator, bitmap) <- install(64)
      tx1 = client.newTransaction()
      tx2 = client.newTransaction()
      p1 <- allocator.allocateDataObject(DataBuffer(Array[Byte](1)))(using tx1)
      _ <- allocator.allocateDataObject(DataBuffer(Array[Byte](2)))(using tx2)
      _ <- tx1.commit()
      failure <- tx2.commit().failed
      _ <- waitForTransactionsToComplete()
      bits <- setBits(bitmap)
    yield
      failure shouldBe a[TransactionAborted]
      bits should be(Set(indexOf(p1)))

  atest("deleting an object whose storePointer is not a valid index fails the transaction"):
    for
      poolId <- createServedPool()
      plain <- client.getStoragePool(poolId)
      legacy <- allocateOne(new PoolObjectAllocator(client, plain))
      _ <- installStrategy(poolId, 64)
      failure <- delete(legacy).failed
      _ <- waitForTransactionsToComplete()
      remaining <- client.readMetadataOptional(legacy)
    yield
      legacy.storePointer.isEmpty should be(true)
      failure shouldBe an[IllegalArgumentException]
      remaining.isDefined should be(true)

  atest("a deferred release keeps the bit set and enrolls one task that clears it"):
    for
      (_, allocator, bitmap) <- install(16)
      o <- allocateOne(allocator)
      before <- systemTasks()
      meta <- client.readMetadata(o)
      tx = client.newTransaction()
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      _ = tx.deferAllocationRelease()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      afterDelete <- setBits(bitmap)
      all <- systemTasks()
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTask <- setBits(bitmap)
    yield
      afterDelete should be(Set(indexOf(o)))
      all.size should be(before.size + 1)
      tasks.size should be(1)
      afterTask should be(Set())

  /** Deletes `ptr` in a deferring transaction; `fail` adds a requirement that aborts it */
  private def deferredDelete(ptr: ObjectPointer, fail: Boolean): Future[Unit] =
    for
      meta <- client.readMetadata(ptr)
      tx = client.newTransaction()
      _ = tx.setRefcount(ptr, meta.refcount, meta.refcount.decrement())
      _ = tx.deferAllocationRelease()
      _ = if fail then tx.update(radicle, None, None, List(DoesNotExist(Radicle.SystemIdKey)), Nil)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("an aborted deferred delete enrolls no task"):
    for
      (_, allocator, bitmap) <- install(16)
      o <- allocateOne(allocator)
      before <- systemTasks()
      failure <- deferredDelete(o, fail = true).failed
      _ <- waitForTransactionsToComplete()
      afterAbort <- systemTasks()
      bits <- setBits(bitmap)
      // The same transaction without the failing requirement does enroll one, so the abort is what prevented it
      _ <- deferredDelete(o, fail = false)
      afterCommit <- releaseTasks()
    yield
      failure shouldBe a[TransactionAborted]
      afterAbort.size should be(before.size)
      bits should be(Set(indexOf(o)))
      afterCommit.size should be(1)

  atest("deferring in a transaction that also allocates still sets the new bit in the transaction"):
    for
      (_, allocator, bitmap) <- install(16)
      o <- allocateOne(allocator)
      meta <- client.readMetadata(o)
      tx = client.newTransaction()
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      _ = tx.deferAllocationRelease()
      p <- allocator.allocateDataObject(DataBuffer(Array[Byte](2)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      afterCommit <- setBits(bitmap)
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTask <- setBits(bitmap)
    yield
      indexOf(p) should not be indexOf(o)
      afterCommit should be(Set(indexOf(o), indexOf(p)))
      tasks.size should be(1)
      afterTask should be(Set(indexOf(p)))

  atest("a deferring transaction that also allocates in the bootstrap pool commits and enrolls the task"):
    // The bootstrap pool's Default strategy needs no commit hook, so the task-state allocation the FSIF hook adds
    // there never counts as growth of an already-prepared pool, whatever order the hooks would run in
    for
      (_, allocator, bitmap) <- install(16)
      o <- allocateOne(allocator)
      radiclePool <- client.getStoragePool(Radicle.poolId)
      meta <- client.readMetadata(o)
      tx = client.newTransaction()
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      _ = tx.deferAllocationRelease()
      other <- radiclePool.allocator.allocateDataObject(DataBuffer(Array[Byte](3)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      otherMeta <- client.readMetadataOptional(other)
      afterCommit <- setBits(bitmap)
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTask <- setBits(bitmap)
    yield
      otherMeta.isDefined should be(true)
      afterCommit should be(Set(indexOf(o)))
      tasks.size should be(1)
      afterTask should be(Set())

  atest("deferred deletions in two FSIF pools enroll one task that clears both"):
    for
      (_, allocatorA, bitmapA) <- install(16)
      (_, allocatorB, bitmapB) <- install(16)
      a <- allocateOne(allocatorA)
      a2 <- allocateOne(allocatorA)
      b <- allocateOne(allocatorB)
      before <- systemTasks()
      metaA <- client.readMetadata(a)
      metaA2 <- client.readMetadata(a2)
      metaB <- client.readMetadata(b)
      tx = client.newTransaction()
      _ = tx.setRefcount(a, metaA.refcount, metaA.refcount.decrement())
      _ = tx.setRefcount(b, metaB.refcount, metaB.refcount.decrement())
      _ = tx.setRefcount(a2, metaA2.refcount, metaA2.refcount.decrement())
      _ = tx.deferAllocationRelease()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      afterDeleteA <- setBits(bitmapA)
      afterDeleteB <- setBits(bitmapB)
      all <- systemTasks()
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTaskA <- setBits(bitmapA)
      afterTaskB <- setBits(bitmapB)
    yield
      afterDeleteA should be(Set(indexOf(a), indexOf(a2)))
      afterDeleteB should be(Set(indexOf(b)))
      all.size should be(before.size + 1)
      tasks.size should be(1)
      afterTaskA should be(Set())
      afterTaskB should be(Set())

  atest("a deferred release task covers only the FSIF pools the transaction deletes from"):
    for
      (_, allocator, bitmap) <- install(16)
      o <- allocateOne(allocator)
      radiclePool <- client.getStoragePool(Radicle.poolId)
      other <- allocateOne(new PoolObjectAllocator(client, radiclePool))
      meta <- client.readMetadata(o)
      otherMeta <- client.readMetadata(other)
      tx = client.newTransaction()
      _ = tx.setRefcount(o, meta.refcount, meta.refcount.decrement())
      _ = tx.setRefcount(other, otherMeta.refcount, otherMeta.refcount.decrement())
      _ = tx.deferAllocationRelease()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      otherAfter <- client.readMetadataOptional(other)
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTask <- setBits(bitmap)
    yield
      otherAfter shouldBe None
      tasks.size should be(1)
      afterTask should be(Set())

  private def readPoolState(poolId: PoolId): Future[KeyValueObjectState] =
    client.getStoragePoolPointer(poolId).flatMap(client.read(_))

  atest("allocations in one transaction stay in one bitmap until it is full"):
    for
      p <- installSplit(50, 5)
      tx = client.newTransaction()
      ptrs <- Future.sequence((1 to 10).map(_ => p.allocator.createDataObjectPointer()(using tx)))
      readFirst = p.strategy.bitmapsRead(p.poolId)(using tx)
      next <- p.allocator.createDataObjectPointer()(using tx)
      readAfter = p.strategy.bitmapsRead(p.poolId)(using tx)
    yield
      ptrs.map(indexOf).distinct.size should be(10)
      ptrs.map(ptr => p.partition.bitmapOf(indexOf(ptr))).toSet should be(readFirst)
      readFirst.size should be(1)
      readAfter should be(readFirst + p.partition.bitmapOf(indexOf(next)))
      readAfter.size should be(2)

  atest("concurrent allocations of one transaction that find a bitmap full skip none"):
    for
      p <- installSplit(6, 3)
      tx = client.newTransaction()
      ptrs <- Future.sequence((1 to 6).map(_ => p.allocator.createDataObjectPointer()(using tx)))
    yield
      ptrs.map(indexOf).toSet should be((0 until 6).toSet)

  atest("a pool with one free index is still allocated from"):
    for
      p <- installSplit(6, 3)
      ptrs <- allocateMany(p.allocator, 6)
      full <- p.setBits()
      _ <- delete(ptrs.head)
      next <- allocateOne(p.allocator)
      bits <- p.setBits()
    yield
      ptrs.map(indexOf).toSet should be((0 until 6).toSet)
      full should be((0 until 6).toSet)
      indexOf(next) should be(indexOf(ptrs.head))
      bits should be((0 until 6).toSet)

  atest("exhaustion is reported only after every bitmap was read"):
    for
      p <- installSplit(3, 2)
      _ <- allocateMany(p.allocator, 3)
      tx = client.newTransaction()
      failure <- p.allocator.createDataObjectPointer()(using tx).failed
      again <- p.allocator.createDataObjectPointer()(using tx).failed
    yield
      failure should be(FsifIndexAllocationStrategy.IndicesExhausted(p.poolId))
      again should be(FsifIndexAllocationStrategy.IndicesExhausted(p.poolId))
      p.strategy.bitmapsRead(p.poolId)(using tx) should be(Set(0, 1))

  /** Stages the deletion of every object in one new transaction */
  private def stageDeletes(ptrs: List[ObjectPointer]): Future[Transaction] =
    Future.sequence(ptrs.map(client.readMetadata(_))).map: metas =>
      val tx = client.newTransaction()
      ptrs.zip(metas).foreach((ptr, meta) => tx.setRefcount(ptr, meta.refcount, meta.refcount.decrement()))
      tx

  atest("a deletion over two bitmaps is one transaction"):
    for
      p <- installSplit(2, 2)
      ptrs <- allocateMany(p.allocator, 2)
      before <- p.setBits()
      tx <- stageDeletes(ptrs)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      after <- p.setBits()
      revisions <- p.firstKeyRevisions()
    yield
      before should be(Set(0, 1))
      after should be(Set())
      revisions.distinct.size should be(1)

  atest("an aborted transaction over two bitmaps changes neither"):
    for
      p <- installSplit(2, 2)
      ptrs <- allocateMany(p.allocator, 2)
      tx <- stageDeletes(ptrs)
      _ = tx.update(radicle, None, None, List(DoesNotExist(Radicle.SystemIdKey)), Nil)
      failure <- tx.commit().failed
      _ <- waitForTransactionsToComplete()
      after <- p.setBits()
    yield
      failure shouldBe a[TransactionAborted]
      after should be(Set(0, 1))

  atest("concurrent transactions on different bitmaps both commit"):
    for
      p <- installSplit(2, 2)
      ptrs <- allocateMany(p.allocator, 2)
      tx1 <- stageDeletes(ptrs.take(1))
      tx2 <- stageDeletes(ptrs.drop(1))
      commits = List(tx1.commit(), tx2.commit())
      _ <- Future.sequence(commits)
      _ <- waitForTransactionsToComplete()
      after <- p.setBits()
    yield
      after should be(Set())

  atest("a deferred release over two bitmaps frees each in its own transaction"):
    for
      p <- installSplit(2, 2)
      ptrs <- allocateMany(p.allocator, 2)
      tx <- stageDeletes(ptrs)
      _ = tx.deferAllocationRelease()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      afterDelete <- p.setBits()
      tasks <- releaseTasks()
      _ <- runTask(tasks.head)
      afterTask <- p.setBits()
      revisions <- p.firstKeyRevisions()
    yield
      afterDelete should be(Set(0, 1))
      tasks.size should be(1)
      afterTask should be(Set())
      revisions.distinct.size should be(2)

  atest("a release task resumes at its recorded step"):
    // As if the task had stopped after its first step's commit. The first entry's bit is still set, so a repeat of
    // that step would show
    val stepKey = SteppedDurableTask.StepStateKey
    for
      p <- installSplit(2, 2)
      ptrs <- allocateMany(p.allocator, 2)
      tx <- stageDeletes(ptrs)
      _ = tx.deferAllocationRelease()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      tasks <- releaseTasks()
      vs = tasks.head.contents(stepKey)
      (step, state) = Codec.decodeSteppedDurableTaskState(vs.value.bytes)
      advance = client.newTransaction()
      _ = advance.update(tasks.head.pointer, None, None, List(KeyValueUpdate.KeyRevision(stepKey, vs.revision)),
            List(Insert(stepKey, Codec.encodeSteppedDurableTaskState(1, state))))
      _ <- advance.commit()
      _ <- waitForTransactionsToComplete()
      advanced <- client.read(tasks.head.pointer)
      _ <- runTask(advanced)
      bits <- p.setBits()
    yield
      step should be(0)
      state.size should be(2)
      bits should be(Set(0))

  atest("the config round-trips"):
    val ptrs = List(
      KeyValueObjectPointer(ObjectId(java.util.UUID.randomUUID()), Radicle.poolId),
      KeyValueObjectPointer(ObjectId(java.util.UUID.randomUUID()), Radicle.poolId, Array[Byte](1, 2, 3, 4)),
      KeyValueObjectPointer(ObjectId(java.util.UUID.randomUUID()), Radicle.poolId))
    val (indexCount, decoded) = FsifIndexAllocationStrategy.decodeConfig(
      FsifIndexAllocationStrategy.encodeConfig(3000, ptrs))
    Future.successful:
      indexCount should be(3000)
      decoded should be(ptrs)
      decoded.map(_.storePointer.toList) should be(ptrs.map(_.storePointer.toList))

  atest("a new FSIF pool records the strategy and its zeroed bitmaps in its metadata group"):
    for
      poolId <- client.createNewStoragePool(s"fsif-new-${java.util.UUID.randomUUID()}", ida, None,
                  FsifConfig.forObjectSize(ida, 4096, 3000), StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      _ <- waitForTransactionsToComplete()
      kvos <- readPoolState(poolId)
      (indexCount, pointers) = FsifIndexAllocationStrategy.decodeConfig(
        kvos.contents(StoragePoolState.AllocationStrategyConfigKey).value.bytes)
      bitmaps <- Future.sequence(pointers.map(client.read(_)))
      groupId <- client.getDefaultMetadataGroupId()
      group <- client.getAllocationGroupState(groupId)
      pool <- client.getStoragePool(poolId)
    yield
      byte2uuid(kvos.contents(StoragePoolState.AllocationStrategyKey).value.bytes) should be(
        FsifIndexAllocationStrategy.typeUUID)
      indexCount should be(3000)
      pointers.map(_.id).distinct.size should be(25)
      pointers.foreach(ptr => group.members.exists(_.uuid == ptr.poolId.uuid) should be(true))
      // 120 indices each, so one key
      bitmaps.foreach: bitmap =>
        bitmap.contents.keySet should be(Set(FsifIndexBitmap.segmentKey(0)))
        bitmap.contents.values.foreach: vs =>
          vs.value.bytes.foreach(_ should be(0.toByte))
      pool.allocationStrategy shouldBe a[FsifIndexAllocationStrategy.Strategy]

  private def createPool(name: String, backend: BackendConfig, allocationBitmaps: Option[Int]): Future[PoolId] =
    client.createNewStoragePool(name, ida, None, backend, StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L,
      allocationBitmaps = allocationBitmaps)

  private def bitmapCount(poolId: PoolId): Future[Int] =
    readPoolState(poolId).map: kvos =>
      FsifIndexAllocationStrategy.decodeConfig(
        kvos.contents(StoragePoolState.AllocationStrategyConfigKey).value.bytes)._2.size

  atest("a new FSIF pool has the bitmaps asked for, but no more than indices"):
    for
      asked <- createPool("fsif-asked", FsifConfig.forObjectSize(ida, 4096, 3000), Some(4))
      small <- createPool("fsif-small", FsifConfig.forObjectSize(ida, 4096, 3), None)
      askedCount <- bitmapCount(asked)
      smallCount <- bitmapCount(small)
    yield
      askedCount should be(4)
      smallCount should be(3)

  atest("a number of bitmaps that is out of range or not for FSIF is refused before anything is created"):
    val fsif = FsifConfig.forObjectSize(ida, 4096, 3000)
    for
      zero <- createPool("fsif-refused", fsif, Some(0)).failed
      tooMany <- createPool("fsif-refused", fsif, Some(257)).failed
      rocks <- createPool("fsif-refused", RocksDBConfig(), Some(4)).failed
      created <- createPool("fsif-refused", fsif, Some(1))
      count <- bitmapCount(created)
    yield
      List(zero, tooMany, rocks).foreach(_ shouldBe an[IllegalArgumentException])
      count should be(1)

  atest("a new RocksDB pool has no allocation strategy"):
    for
      poolId <- client.createNewStoragePool(s"rocks-new-${java.util.UUID.randomUUID()}", ida, None, RocksDBConfig(),
                  StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      kvos <- readPoolState(poolId)
    yield
      kvos.contents.contains(StoragePoolState.AllocationStrategyKey) should be(false)

  atest("createNewMetadataPool refuses FSIF"):
    client.createNewMetadataPool(s"fsif-meta-${java.util.UUID.randomUUID()}", ida, None,
      FsifConfig.forObjectSize(ida, 4096, 3000), StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L).failed.map: e =>
      e shouldBe an[IllegalArgumentException]

class FsifBitmapSizeLimitSuite extends IntegrationTestSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(1024)

  private given ExecutionContext = executionContext

  atest("a bitmap larger than its allocator's object limit fails with ObjectSizeLimitExceeded"):
    for
      radiclePool <- client.getStoragePool(Radicle.poolId)
      tx = TestTransactions.replaySafe(client.newTransaction())
      failure <- FsifIndexAllocationStrategy.prepareBitmaps(64 * 1024, 1, radiclePool.allocator)(using tx)
        .flatMap(_ => tx.commit()).failed
    yield
      failure shouldBe an[ObjectSizeLimitExceeded]

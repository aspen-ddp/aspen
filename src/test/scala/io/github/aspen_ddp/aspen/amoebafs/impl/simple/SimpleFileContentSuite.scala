package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.amoebafs.{Directory, FileInode, FilePointer, FileSystem, Inode}
import io.github.aspen_ddp.aspen.client.{InvalidObject, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, TransactionId}
import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, TaskExecutor}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.language.implicitConversions

class SimpleFileContentSuite extends FilesSystemTestSuite:

  // Test-only extension to expose enqueueOp for testing aborted operations
  class TestSimpleFile(pointer: FilePointer,
                       cachedInodeRevision: ObjectRevision,
                       initialInode: FileInode,
                       fs: FileSystem,
                       dataIDA: IDA,
                       osegmentSize: Option[Int]=None)
      extends SimpleFile(pointer, cachedInodeRevision, initialInode, fs, dataIDA, osegmentSize):
    def testEnqueueOp(op: SimpleBaseFile.FileOperation): Future[Unit] = enqueueOp(op)

    /** Preparation attempts of every op enqueued through this file, the first included */
    val opAttempts = new java.util.concurrent.atomic.AtomicInteger(0)

    override protected def enqueueOp(op: SimpleBaseFile.FileOperation): Future[Unit] =
      val counted = new SimpleBaseFile.FileOperation:
        def prepareTransaction(pointer: DataObjectPointer, revision: ObjectRevision, inode: Inode)
                              (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
          opAttempts.incrementAndGet()
          op.prepareTransaction(pointer, revision, inode)
      counted.result.onComplete(op.promise.complete)
      super.enqueueOp(counted)

  def boot(osegmentSize: Option[Int]=None,
           filesystem: => Future[FileSystem]=bootstrap()): Future[TestSimpleFile] = for
    fs <- filesystem

    rootDir <- fs.loadRoot()

    newFilePointer <- rootDir.createFile("foo", mode=0, uid=1, gid=2)

    (newInode, _, revision) <- fs.readInode(newFilePointer)
  yield
    new TestSimpleFile(newFilePointer, revision, newInode.asInstanceOf[FileInode], fs, net.ida, osegmentSize)

  def readFully(file: SimpleFile): Future[Array[Byte]] =
    for
      _ <- waitForTransactionsToComplete()
      arr <- file.debugReadFully()
    yield arr

  atest("Read empty File"):
    for
      file <- boot()
      a <- readFully(file)
    yield
      a.length should be (0)

  atest("Read write empty file"):
    val w = Array[Byte](5)
    for
      file <- boot()
      (remainingOffset, remainingData) <- file.write(0, w)
      a <- readFully(file)
    yield
      file.inode.size should be (w.length)
      remainingOffset should be (1)
      remainingData should be (Nil)
      a should be (w)

  atest("The first write to a file is one transaction"):
    for
      file <- boot()
      audit = new PinAudit(client)
      _ <- file.write(0, Array[Byte](5))
      first = audit.touching(file.pointer.pointer).size
      fresh <- foreignFile(file.fs, file.pointer)
      a <- readFully(fresh)
      _ = audit.stop()
    yield
      first should be (1)
      a should be (Array[Byte](5))

  atest("Read past end of file returns empty DataBuffer"):
    val w = Array[Byte](5)
    for
      file <- boot()
      (remainingOffset, remainingData) <- file.write(0, w)
      a <- readFully(file)
      b <- file.read(6,6)
    yield
      file.inode.size should be(w.length)
      remainingOffset should be(1)
      remainingData should be(Nil)
      a should be(w)
      b.get should be (DataBuffer.Empty)

  atest("Read write empty file with hole"):
    val w = Array[Byte](5)
    val e = Array[Byte](0,0,5)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(2, w)
      a <- readFully(file)
    yield
      file.inode.size should be (3)
      remainingOffset should be (3)
      remainingData should be (Nil)
      a should be (e)

  atest("Read write empty file with hole, multi-segment"):
    val w = Array[Byte](5)
    val e = Array[Byte](0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(12, w)
      a <- readFully(file)
    yield
      file.inode.size should be(13)
      remainingOffset should be(13)
      remainingData should be(Nil)
      a should be(e)

  atest("Read write into empty segment mid file"):
    val w = Array[Byte](5)
    val e = Array[Byte](0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5)
    val f = Array[Byte](0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(12, w)
      a <- readFully(file)
      (remainingOffset2, remainingData2) <- file.write(2, w)
      b <- readFully(file)
    yield
      file.inode.size should be(13)
      remainingOffset should be(13)
      remainingOffset2 should be(3)
      remainingData should be(Nil)
      remainingData2 should be(Nil)
      a should be(e)
      b should be(f)

  atest("Read write empty file with full segment hole"):
    val w = Array[Byte](5)
    val e = Array[Byte](0,0,0,0,0,0,5)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(6, w)
      a <- readFully(file)
    yield
      file.inode.size should be (7)
      remainingOffset should be (7)
      remainingData should be (Nil)
      a should be (e)

  atest("Write past single segment"):
    val w = Array[Byte](1,2,3,4,5,6,7,8,9)
    val e = Array[Byte](1,2,3,4,5)
    val r = Array[Byte](6,7,8,9)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(0, w)
      _ <- waitForTransactionsToComplete()
      a <- file.read(0,5)
    yield
      file.inode.size should be (5)
      remainingOffset should be (file.inode.size)
      remainingData should not be (Nil)
      remainingData.head.getByteArray should be (r)
      a.get.getByteArray should be (e)

  atest("Resume write"):
    val w = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(0, w)
      (remainingOffset2, remainingData2) <- file.write(remainingOffset, remainingData.head)
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 100)
    yield
      file.inode.size should be(w.length)
      a.get.getByteArray should be(w)

  atest("Overwrite segment - head"):
    val w = Array[Byte](1, 2, 3, 4, 5)
    val x = Array[Byte](9)
    val r = Array[Byte](9, 2, 3, 4, 5)
    for
      file <- boot(Some(5))
      _ <- file.write(0, w)
      _ <- file.write(0, x)
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 100)
    yield
      file.inode.size should be(w.length)
      a.get.getByteArray should be(r)

  atest("Overwrite segment - middle"):
    val w = Array[Byte](1, 2, 3, 4, 5)
    val x = Array[Byte](9)
    val r = Array[Byte](1, 9, 3, 4, 5)
    for
      file <- boot(Some(5))
      _ <- file.write(0, w)
      _ <- file.write(1, x)
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 100)
    yield
      file.inode.size should be(w.length)
      a.get.getByteArray should be(r)

  atest("Overwrite segment - end"):
    val w = Array[Byte](1, 2, 3, 4, 5)
    val x = Array[Byte](9)
    val r = Array[Byte](1, 2, 3, 4, 9)
    for
      file <- boot(Some(5))
      _ <- file.write(0, w)
      _ <- file.write(4, x)
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 100)
    yield
      file.inode.size should be(w.length)
      a.get.getByteArray should be(r)

  atest("Truncate empty file"):
    for
      file <- boot(Some(5))
      fcomplete <- file.truncate(0)
      a <- readFully(file)
      _ <- fcomplete
    yield
      file.inode.size should be(0)

  atest("Truncate extends file"):
    for
      file <- boot(Some(5))
      fcomplete <- file.truncate(6)
      a <- readFully(file)
      _ <- fcomplete
    yield
      file.inode.size should be(6)
      a should be(Array[Byte](0, 0, 0, 0, 0, 0))

  atest("Truncate extending a file with no content tree commits on its first attempt"):
    for
      file <- boot(Some(5))
      fcomplete <- file.truncate(6)
      _ <- fcomplete
      a <- readFully(file)
    yield
      file.opAttempts.get should be(1)
      file.inode.size should be(6)
      a should be(Array[Byte](0, 0, 0, 0, 0, 0))

  atest("Truncate extending a file does not write the segment holding the new end"):
    for
      file <- boot(Some(5))
      _ <- file.write(0, Array[Byte](1, 2))
      _ <- waitForTransactionsToComplete()
      tree = new TieredKeyValueList(client, new SimpleFileRootManager(client, file.pointer.pointer))
      ovs <- tree.get(Key(0L))
      segment = DataObjectPointer(ovs.get.value.bytes)
      before <- client.read(segment)
      fcomplete <- file.truncate(4)
      _ <- fcomplete
      _ <- waitForTransactionsToComplete()
      after <- client.read(segment)
      a <- file.read(0, 100)
    yield
      after.revision should be(before.revision)
      file.inode.size should be(4)
      a.get.getByteArray should be(Array[Byte](1, 2, 0, 0))

  atest("A file extended with no content tree can be shortened"):
    for
      file <- boot(Some(5))
      fc1 <- file.truncate(12)
      _ <- fc1
      fc2 <- file.truncate(7)
      _ <- fc2
      a <- readFully(file)
    yield
      file.inode.contents.orootObject should be(None)
      file.inode.size should be(7)
      a should be(new Array[Byte](7))

  atest("A write into a file extended with no content tree is read back after its zeros were read"):
    for
      file <- boot(Some(5))
      fcomplete <- file.truncate(12)
      _ <- fcomplete
      zeros <- readFully(file)
      _ <- file.write(6, Array[Byte](1, 2))
      a <- readFully(file)
    yield
      zeros should be(new Array[Byte](12))
      a should be(Array[Byte](0, 0, 0, 0, 0, 0, 1, 2, 0, 0, 0, 0))

  atest("Truncate shortens segment"):
    val w = Array[Byte](1, 2, 3, 4, 5)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(0, w)
      fcomplete <- file.truncate(3)
      a <- readFully(file)
      _ <- fcomplete
      a <- file.debugReadFully()
    yield
      file.inode.size should be(3)
      a should be(Array[Byte](1,2,3))

  atest("Truncate deletes segments"):
    val w = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
    for
      file <- boot(Some(5))
      (remainingOffset, remainingData) <- file.write(0, w)
      _ <- file.write(remainingOffset, remainingData)
      fcomplete <- file.truncate(3)
      a <- readFully(file)
      _ <- fcomplete
      a <- file.debugReadFully()
    yield
      file.inode.size should be(3)
      a should be(Array[Byte](1, 2, 3))

  atest("a truncate whose content delete fails reports the failure rather than hanging"):
    case class DeleteFailure() extends Exception("content delete failed")

    /** Runs tasks as `base` does, but reports each content delete failed once it has run */
    class FailingTaskExecutor(base: TaskExecutor) extends TaskExecutor:
      def prepareTask(taskType: DurableTaskFactory, initialState: List[(Key, Array[Byte])])
                     (using tx: Transaction): Future[Future[Option[AnyRef]]] =
        base.prepareTask(taskType, initialState).map: fcomplete =>
          if taskType == SimpleFileContent.DeleteFileContentTask then
            fcomplete.flatMap(_ => Future.failed(DeleteFailure()))
          else
            fcomplete

    def failingDeletes(): Future[FileSystem] =
      for
        rootPool <- client.getStoragePool(radicle.poolId)
        alloc = new PoolObjectAllocator(client, rootPool)
        (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
        _ <- waitForTransactionsToComplete()
        base <- SimpleFileSystem.load(client, fsRoot)
        kvos <- client.read(fsRoot)
      yield
        new SimpleFileSystem(client, kvos, new FailingTaskExecutor(base.taskExecutor))

    for
      file <- boot(Some(5), failingDeletes())
      _ <- file.write(0, Array[Byte](1, 2, 3, 4, 5))
      fcomplete <- file.truncate(3)
      err <- fcomplete.failed
    yield
      err shouldBe a[DeleteFailure]
      file.inode.size should be(3)

  atest("Truncate then extend reads zeros, not cached truncated segments"):
    val w = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)
    for
      file <- boot(Some(5))
      (o1, d1) <- file.write(0, w)
      (o2, d2) <- file.write(o1, d1)
      _ <- file.write(o2, d2)
      _ <- waitForTransactionsToComplete()
      before <- file.read(0, 100) // caches all three segments
      fc1 <- file.truncate(3)
      _ <- fc1
      fc2 <- file.truncate(15)
      _ <- fc2
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 100)
    yield
      before.get.getByteArray should be(w)
      file.inode.size should be(15)
      a.get.getByteArray should be(Array[Byte](1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))

  private def segmentPointer(file: SimpleFile, offset: Long): Future[DataObjectPointer] =
    new TieredKeyValueList(client, new SimpleFileRootManager(client, file.pointer.pointer)).get(Key(offset))
      .map(ovs => DataObjectPointer(ovs.get.value.bytes))

  atest("Writes into an existing segment send only the bytes written"):
    val size = 100_000
    for
      file <- boot()
      _ <- file.write(0, new Array[Byte](size))
      segment <- segmentPointer(file, 0)
      audit = new PinAudit(client)
      _ <- file.write(size, Array[Byte](1, 2, 3)) // extends it
      _ <- file.write(10, Array[Byte](4, 5, 6)) // overwrites some of it
      _ = audit.stop()
      tail <- file.read(size - 1, 10)
      head <- file.read(9, 5)
    yield
      val operations = audit.touching(segment).flatMap(_.description.requirements).collect:
        case du: DataUpdate if du.objectPointer.id == segment.id => du.operation
      operations.size should be (2)
      operations should not contain DataUpdateOperation.Overwrite
      tail.get.getByteArray should be (Array[Byte](0, 1, 2, 3))
      head.get.getByteArray should be (Array[Byte](0, 4, 5, 6, 0))

  atest("A small read fetches a page, not the segment"):
    val data = Array.tabulate[Byte](1_000_000)(i => (i % 251).toByte)
    for
      file <- boot()
      cache = file.fs.asInstanceOf[SimpleFileSystem].contentCache
      _ <- file.write(0, data)
      fresh <- foreignFile(file.fs, file.pointer)
      before = cache.heldBytes
      small <- fresh.read(300_000, 10)
      held = cache.heldBytes - before
      large <- fresh.read(200_000, 700_000)
    yield
      small.get.getByteArray should be (data.slice(300_000, 300_010))
      held should be (SimpleFileContent.PreferredPageSize.toLong)
      large.get.getByteArray should be (data.slice(200_000, 900_000))

  test("Pages with little or no data count against the content cache's bound"):
    val cache = new ContentCache(100_000)
    val part = new cache.FilePart
    val empty = ContentCache.Page(ObjectRevision(TransactionId(java.util.UUID.randomUUID())), DataBuffer.Empty)
    (1 to 10_000).foreach(i => part.put(i, empty))
    (1 to 10_000).count(i => part.get(i).isDefined) should (be > 0 and be < 1000)

  atest("The content cached for all files together is bounded"):
    def writeAndRead(root: Directory, name: String): Future[List[Byte]] =
      for
        fptr <- root.createFile(name, mode=0, uid=1, gid=2)
        file <- root.fs.loadFile(fptr)
        _ <- file.write(0, Array.fill[Byte](100)(name.length.toByte))
        data <- file.read(0, 100)
      yield
        data.get.getByteArray.toList
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot)
      kvos <- client.read(fsRoot)
      small = new SimpleFileSystem(client, kvos, base.taskExecutor, contentCacheBytes = 2000)
      root <- small.loadRoot()
      contents <- Future.sequence((1 to 8).map(i => writeAndRead(root, "f" * i)))
    yield
      contents.toList should be ((1 to 8).map(i => List.fill(100)(i.toByte)).toList)
      small.contentCache.heldBytes should (be > 0L and be < 800L)

  atest("A read racing a write does not cache the segment from before the write"):
    val w1 = Array[Byte](1, 2, 3, 4, 5)
    val w2 = Array[Byte](6, 7, 8, 9, 10)
    val reached = Promise[Unit]()
    val release = Promise[Unit]()
    for
      file <- boot(Some(5))
      _ <- file.write(0, w1)
      _ <- waitForTransactionsToComplete()
      _ = file.sfc.invalidateSegmentCache()
      // Hold the next segment read after it has fetched w1 but before it caches it
      _ = file.sfc.beforeSegmentCachePut = () =>
        file.sfc.beforeSegmentCachePut = () => Future.unit
        reached.success(())
        release.future
      fread = file.read(0, 5)
      _ <- reached.future
      _ <- file.write(0, w2)
      _ = release.success(())
      _ <- fread
      _ <- waitForTransactionsToComplete()
      a <- file.read(0, 5)
    yield
      a.get.getByteArray should be(w2)

  /** Holds every fetch of pages once it has read them. Yields how many there were */
  private def holdFetches(file: SimpleFile, release: Future[Unit]): java.util.concurrent.atomic.AtomicInteger =
    val fetches = new java.util.concurrent.atomic.AtomicInteger(0)
    file.sfc.beforeSegmentCachePut = () =>
      fetches.incrementAndGet()
      release
    fetches

  atest("Concurrent reads of an uncached page fetch it once"):
    val data = Array.tabulate[Byte](12)(_.toByte)
    val release = Promise[Unit]()
    for
      written <- boot()
      _ <- written.write(0, data)
      file = new SimpleFile(written.pointer, written.revision, written.inode, written.fs, net.ida, opageSize = Some(4))
      fetches = holdFetches(file, release.future)
      first = file.read(0, 8)
      same = file.read(0, 8)
      overlapping = file.read(5, 7) // shares the page at 4, fetches the one at 8
      _ <- waitForTransactionsToComplete()
      _ = release.success(())
      a <- first
      b <- same
      c <- overlapping
    yield
      a.get.getByteArray should be (data.take(8))
      b.get.getByteArray should be (data.take(8))
      c.get.getByteArray should be (data.drop(5))
      fetches.get should be (2)

  atest("A read after a write does not share a fetch from before it"):
    val release = Promise[Unit]()
    for
      file <- boot(Some(5))
      _ <- file.write(0, Array[Byte](1, 2, 3))
      fetches = holdFetches(file, release.future)
      before = file.read(0, 3)
      _ <- file.write(0, Array[Byte](4, 5, 6))
      after = file.read(0, 3)
      _ = release.success(())
      _ <- before
      a <- after
    yield
      a.get.getByteArray should be (Array[Byte](4, 5, 6))
      fetches.get should be (2)

  atest("a read whose segment read fails fails rather than hanging"):
    val w = Array[Byte](1, 2, 3, 4, 5)
    for
      file <- boot(Some(4))
      // A write fills at most one segment
      (offset, remaining) <- file.write(0, w)
      _ <- file.write(offset, remaining.head)
      _ <- waitForTransactionsToComplete()
      // Delete the second segment's object behind the content tree's back
      tree = new TieredKeyValueList(client, new SimpleFileRootManager(client, file.pointer.pointer))
      ovs <- tree.get(Key(4L))
      segment = DataObjectPointer(ovs.get.value.bytes)
      meta <- client.readMetadata(segment)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ = tx.setRefcount(segment, meta.refcount, meta.refcount.decrement())
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      // A fresh File, so the segment is not served from the first one's segment cache
      (inode, _, revision) <- file.fs.readInode(file.pointer)
      fresh = new TestSimpleFile(file.pointer, revision, inode.asInstanceOf[FileInode], file.fs, net.ida, Some(4))
      err <- fresh.read(0, w.length).failed
    yield
      err shouldBe an [InvalidObject]

  atest("aborted file operation fails rather than reporting success"):
    case class TestAbortException(msg: String) extends Exception(msg)

    case class AbortingOp() extends SimpleBaseFile.FileOperation:
      override def prepareTransaction(pointer: DataObjectPointer,
                                      revision: ObjectRevision,
                                      inode: Inode)
                                     (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
        // Abort the transaction but return normally. The old isEmpty-based short-circuit
        // would bypass commit() and report success; the fixed version calls commit() which
        // returns the stored failure.
        tx.abort(StopRetrying(TestAbortException("test abort")))
        Future.successful((inode, () => Future.unit))

    val testResult = for
      file <- boot()
      fresult = file.testEnqueueOp(AbortingOp())
      result <- fresult.failed
    yield
      result shouldBe a[TestAbortException]
      result.getMessage should be("test abort")

    testResult


  atest("a failed file operation does not block the operations queued behind it"):
    case class TestFailure(msg: String) extends Exception(msg)

    case class FailingOp() extends SimpleBaseFile.FileOperation:
      override def prepareTransaction(pointer: DataObjectPointer,
                                      revision: ObjectRevision,
                                      inode: Inode)
                                     (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
        Future.failed(StopRetrying(TestFailure("prepare failed")))

    for
      file <- boot()
      ffailed = file.testEnqueueOp(FailingOp())
      fset = file.setUID(42)
      err <- ffailed.failed
      _ <- fset
    yield
      err shouldBe a[TestFailure]
      file.inode.uid should be (42)

  atest("a failed post-commit step fails the operation and does not block later operations"):
    case class TestFailure(msg: String) extends Exception(msg)

    case class FailingPostCommitOp() extends SimpleBaseFile.FileOperation:
      override def prepareTransaction(pointer: DataObjectPointer,
                                      revision: ObjectRevision,
                                      inode: Inode)
                                     (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
        val updated = inode.update(gid = Some(7))
        tx.overwrite(pointer, revision, updated.toDataBuffer)
        Future.successful((updated, () => Future.failed(TestFailure("post-commit failed"))))

    for
      file <- boot()
      ffailed = file.testEnqueueOp(FailingPostCommitOp())
      fset = file.setUID(42)
      err <- ffailed.failed
      _ <- fset
    yield
      err shouldBe a[TestFailure]
      file.inode.gid should be (7)
      file.inode.uid should be (42)

package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, Inode, InodePointer}
import io.github.aspen_ddp.aspen.amoebafs.error.CorruptedInode
import io.github.aspen_ddp.aspen.client.{ReadTimeout, TestTransactions}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.compute.SimpleTaskExecutorSuite
import org.scalatest.Assertion

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.util.Failure

/** Inode loads complete, failed or not. FileSystem.doLoad shares one in-flight load per inode, and a finished load,
  * failed or not, must stop being shared.
  */
class FileSystemLoadSuite extends FilesSystemTestSuite:

  atest("a failed inode load does not fail later loads of the same inode"):
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot)
      kvos <- client.read(fsRoot)
      reads = new AtomicInteger(0)
      // The same filesystem, whose first inode read times out
      flaky = new SimpleFileSystem(client, kvos, base.taskExecutor):
        override def readInode(iptr: InodePointer, settled: Boolean): Future[(Inode, InodePointer, ObjectRevision)] =
          if reads.getAndIncrement() == 0 then
            Future.failed(new ReadTimeout(iptr.pointer))
          else
            super.readInode(iptr, settled)
      _ = fs = flaky
      err <- flaky.loadRoot().failed
      root <- flaky.loadRoot()
    yield
      err shouldBe a [ReadTimeout]
      root.pointer.number should be(1)
      reads.get should be(2)

  atest("an inode that cannot be decoded fails the read with CorruptedInode"):
    for
      base <- bootstrap()
      _ = fs = base
      rootPool <- client.getStoragePool(radicle.poolId)
      // Far too short to decode as an inode
      tx = TestTransactions.replaySafe(client.newTransaction())
      dp <- rootPool.allocator.allocateDataObject(Array[Byte](0, 0, 0, 0))(using tx)
      _ <- tx.commit()
      err <- base.readInode(new FilePointer(99, dp)).failed
    yield
      err shouldBe a [CorruptedInode]
      err.getCause should not be null

  /** Polls until `ptr` is deleted, failing after a 30 s deadline */
  private def awaitDeleted(ptr: DataObjectPointer, until: Long = System.nanoTime() + 30_000_000_000L): Future[Unit] =
    client.readOptional(ptr).flatMap:
      case None => Future.unit
      case _ if System.nanoTime() > until => Future.failed(new AssertionError(s"object ${ptr.id} was never deleted"))
      case _ =>
        Future(Thread.sleep(10))(using scala.concurrent.ExecutionContext.global)
          .flatMap(_ => waitForTransactionsToComplete())
          .flatMap(_ => awaitDeleted(ptr, until))

  atest("a task left pending in the filesystem's executor is resumed when the filesystem loads"):
    pendingDeletionIsRun(loadedBefore = false)

  atest("a task that a server left pending when it died is taken over by one already running"):
    pendingDeletionIsRun(loadedBefore = true)

  /** @param loadedBefore whether the server that is to run the task loads the filesystem before the task is enrolled */
  private def pendingDeletionIsRun(loadedBefore: Boolean): Future[Assertion] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      first <- SimpleFileSystem.load(client, fsRoot)
      rootDir <- first.loadRoot()
      filePtr <- rootDir.createFile("f", mode = 0, uid = 1, gid = 2)
      _ <- foreignWrite(first, filePtr, 0, "abc")
      (inode, _, _) <- first.readInode(filePtr)
      contents = inode.asInstanceOf[FileInode].contents
      tree <- client.read(contents.orootObject.get.asInstanceOf[KeyValueObjectPointer])
      segment = DataObjectPointer(tree.contents.head._2.value.bytes)
      before <- client.readOptional(segment)
      _ <-
        if loadedBefore then
          SimpleFileSystem.load(client, fsRoot, takeOverPeriod = Duration(20, MILLISECONDS))
        else
          Future.unit
      // A deletion of the file's content a crashed process enrolled but never ran
      kvos <- client.read(fsRoot)
      executorRoot = KeyValueObjectPointer(kvos.contents(SimpleFileSystem.TaskExecutorRootKey).value.bytes)
      _ <- SimpleTaskExecutorSuite.enrollPending(client, alloc, executorRoot, SimpleFileContent.DeleteFileContentTask,
        List(SimpleFileContent.DeleteFileContentTask.RootPointerKey -> contents.encode()))
      _ <- waitForTransactionsToComplete()
      _ <- if loadedBefore then Future.unit else SimpleFileSystem.load(client, fsRoot)
      _ <- awaitDeleted(segment)
    yield
      before should not be None

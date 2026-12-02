package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.amoebafs.{FilePointer, Inode, InodePointer}
import org.aspen_ddp.aspen.amoebafs.error.CorruptedInode
import org.aspen_ddp.aspen.client.{ReadTimeout, TestTransactions}
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.amoebafs.error.InvalidInode
import org.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.common.util.uuid2byte
import org.aspen_ddp.aspen.compute.{SimpleTaskExecutorSuite, SteppedDurableTask}

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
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
      base <- SimpleFileSystem.load(client, fsRoot, 1)
      kvos <- client.read(fsRoot)
      reads = new AtomicInteger(0)
      // The same filesystem, whose first inode read times out
      flaky = new SimpleFileSystem(client, kvos, base.ida, alloc, base.taskExecutor, 1):
        override def readInode(iptr: InodePointer): Future[(Inode, InodePointer, ObjectRevision)] =
          if reads.getAndIncrement() == 0 then
            Future.failed(new ReadTimeout(iptr.pointer))
          else
            super.readInode(iptr)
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

  /** Polls until reading `iptr` fails with InvalidInode, failing after a 30 s deadline */
  private def awaitInodeGone(f: org.aspen_ddp.aspen.amoebafs.FileSystem, iptr: InodePointer,
                             until: Long = System.nanoTime() + 30_000_000_000L): Future[Unit] =
    f.readInode(iptr).transformWith:
      case Failure(_: InvalidInode) => Future.unit
      case _ if System.nanoTime() > until => Future.failed(new AssertionError(s"inode ${iptr.number} was never deleted"))
      case _ =>
        Future(Thread.sleep(10))(using scala.concurrent.ExecutionContext.global)
          .flatMap(_ => waitForTransactionsToComplete())
          .flatMap(_ => awaitInodeGone(f, iptr, until))

  atest("a task left pending in the filesystem's executor is resumed when the filesystem loads"):
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (fsUUID, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      first <- SimpleFileSystem.load(client, fsRoot, 1)
      rootDir <- first.loadRoot()
      filePtr <- rootDir.createFile("f", mode = 0, uid = 1, gid = 2)
      _ <- waitForTransactionsToComplete()
      // An unlink of the file a crashed process enrolled but never ran
      kvos <- client.read(fsRoot)
      executorRoot = KeyValueObjectPointer(kvos.contents(SimpleFileSystem.TaskExecutorRootKey).value.bytes)
      _ <- SimpleTaskExecutorSuite.enrollPending(client, alloc, executorRoot, UnlinkFileTask, List(
        SteppedDurableTask.StepStateKey -> SteppedDurableTask.getInitialContent(Map.empty)._2.bytes,
        UnlinkFileTask.FileSystemUUIDKey -> uuid2byte(fsUUID),
        UnlinkFileTask.InodePointerKey -> filePtr.toArray))
      _ <- waitForTransactionsToComplete()
      restarted <- SimpleFileSystem.load(client, fsRoot, 1)
      _ = fs = restarted
      _ <- awaitInodeGone(restarted, filePtr)
    yield
      succeed

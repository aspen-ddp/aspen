package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.amoebafs.{FilePointer, Inode, InodePointer}
import org.aspen_ddp.aspen.amoebafs.error.CorruptedInode
import org.aspen_ddp.aspen.client.{ReadTimeout, TestTransactions}
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.common.objects.ObjectRevision

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future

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

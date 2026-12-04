package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.client.{PoolObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.common.objects.IntegerKeyOrdering
import io.github.aspen_ddp.aspen.amoebafs.{DirectoryInode, DirectoryPointer, FileInode, FileType}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, SinglePoolNodeAllocator}

import scala.concurrent.Future

class SimpleFileSystemTestSuite extends FilesSystemTestSuite {

  def async_sleep(msec: Int): Future[Unit] = Future {Thread.sleep(msec)}

  atest("Load root directory pointer") {
    for {
      fs <- bootstrap()
      (rootInode, _, _) <- fs.readInode(1)
    } yield {
      rootInode.fileType should be (FileType.Directory)
    }
  }

  atest("Change file uid") {
    for {
      fs <- bootstrap()
      (rootInode, rootPointer, rootRevision) <- fs.readInode(1)
      dir = new SimpleDirectory(rootPointer.asInstanceOf[DirectoryPointer],
        rootRevision, rootInode.asInstanceOf[DirectoryInode], fs)
      originalUid = dir.uid
      _ <- dir.setUID(2)
      newUid = dir.uid
    } yield {
      rootInode.fileType should be (FileType.Directory)
      originalUid should be (0)
      newUid should be (2)
    }
  }

  atest("Change file gid") {
    for {
      fs <- bootstrap()
      (rootInode, rootPointer, rootRevision) <- fs.readInode(1)
      dir = new SimpleDirectory(rootPointer.asInstanceOf[DirectoryPointer],
        rootRevision, rootInode.asInstanceOf[DirectoryInode], fs)
      originalGid = dir.gid
      _ <- dir.setGID(2)
      newGid = dir.gid
    } yield {
      rootInode.fileType should be (FileType.Directory)
      originalGid should be (0)
      newGid should be (2)
    }
  }

  atest("Create File") {
    for {
      fs <- bootstrap()
      root = Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(fs.client, radicle.poolId))
      initInode = FileInode.init(SimpleImplementations.RegularFile.typeUUID, 0, 0, 1, root,
        PoolObjectAllocatorId(radicle.poolId), 4096)
      (rootInode, rootPointer, rootRevision) <- fs.readInode(1)
      dir = new SimpleDirectory(rootPointer.asInstanceOf[DirectoryPointer],
        rootRevision, rootInode.asInstanceOf[DirectoryInode], fs)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- dir.prepareCreateInode("foo", initInode)(using tx)
      _ <- tx.commit()
      ofile <- dir.getEntry("foo")
      (file, _, _) <- fs.readInode(ofile.get)
    } yield {
      rootInode.fileType should be (FileType.Directory)
      file.fileType should be (FileType.File)
    }
  }

  atest("Rename File") {
    for {
      fs <- bootstrap()
      root = Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(fs.client, radicle.poolId))
      initInode = FileInode.init(SimpleImplementations.RegularFile.typeUUID, 0, 0, 1, root,
        PoolObjectAllocatorId(radicle.poolId), 4096)
      (rootInode, rootPointer, rootRevision) <- fs.readInode(1)
      dir = new SimpleDirectory(rootPointer.asInstanceOf[DirectoryPointer],
        rootRevision, rootInode.asInstanceOf[DirectoryInode], fs)

      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- dir.prepareCreateInode("foo", initInode)(using tx)
      _ <- tx.commit()

      tx = client.newTransaction()
      _ <- dir.prepareRename("foo", "bar")(using tx)
      _ <- tx.commit()

      ofile1 <- dir.getEntry("foo")
      ofile2 <- dir.getEntry("bar")
      (file, _, _) <- fs.readInode(ofile2.get)
    } yield {
      rootInode.fileType should be (FileType.Directory)
      file.fileType should be (FileType.File)
      ofile1.isEmpty should be (true)
    }
  }
}

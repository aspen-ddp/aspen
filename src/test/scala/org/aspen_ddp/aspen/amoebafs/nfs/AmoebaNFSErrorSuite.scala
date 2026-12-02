package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.{FileSystem, Inode, InodePointer}
import org.aspen_ddp.aspen.amoebafs.error.{CorruptedInode, InvalidInode}
import org.aspen_ddp.aspen.amoebafs.impl.simple.{FilesSystemTestSuite, SimpleFileSystem}
import org.aspen_ddp.aspen.client.ReadTimeout
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.dcache.nfs.status.{DelayException, StaleException}

import java.io.IOException
import scala.concurrent.Future

/** FileSystem.lookup(Long) reports a missing inode as None and fails on anything else, and the NFS layer maps a
  * deleted inode to NFS4ERR_STALE and a transient read failure to NFS4ERR_DELAY rather than ENOENT.
  */
class AmoebaNFSErrorSuite extends FilesSystemTestSuite:

  /** The bootstrapped filesystem, reloaded so that every inode read fails with `failure` */
  private def failingReads(failure: InodePointer => Throwable): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot, 1)
      kvos <- client.read(fsRoot)
    yield
      val failing = new SimpleFileSystem(client, kvos, base.ida, alloc, base.taskExecutor, 1):
        override def readInode(iptr: InodePointer): Future[(Inode, InodePointer, ObjectRevision)] =
          Future.failed(failure(iptr))
      fs = failing
      failing

  atest("an inode number the inode table does not hold looks up as None"):
    for
      f <- bootstrap()
      _ = fs = f
      missing <- f.lookup(999_999L)
    yield
      missing should be (None)

  atest("a deleted inode looks up as None"):
    for
      f <- failingReads(iptr => InvalidInode(iptr.number))
      root <- f.lookup(1L)
    yield
      root should be (None)

  atest("a transient read failure fails the lookup instead of reporting the inode missing"):
    for
      f <- failingReads(iptr => new ReadTimeout(iptr.pointer))
      err <- f.lookup(1L).failed
    yield
      err shouldBe a [ReadTimeout]

  atest("blockingCall maps deleted, corrupted and unreadable inodes to STALE, IO and DELAY"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
    yield
      an [StaleException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(InvalidInode(5)))
      an [IOException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(CorruptedInode(5, new Exception)))
      an [DelayException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(new ReadTimeout(root.pointer.pointer)))

  atest("a listing leaves out an entry whose inode was deleted after the directory was read"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      _ <- root.createFile("a", mode = 0, uid = 1, gid = 2)
      _ <- root.createFile("b", mode = 0, uid = 1, gid = 2)
      _ <- root.createFile("c", mode = 0, uid = 1, gid = 2)
      contents <- root.getContents()
      unlinked <- root.delete("b")
      _ <- unlinked
      _ <- waitForTransactionsToComplete()
      listed <- AmoebaNFS.listEntries(f, AmoebaNFS.cookieEntries(contents.map(e => e.name -> e.pointer)))
    yield
      contents.map(_.name).toSet should be (Set("a", "b", "c"))
      listed.map(_.getName).toSet should be (Set("a", "c"))
      listed.map(_.getCookie) should be (listed.map(_.getCookie).sorted)

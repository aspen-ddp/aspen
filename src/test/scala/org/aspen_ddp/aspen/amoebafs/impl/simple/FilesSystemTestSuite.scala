package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.IntegrationTestSuite
import org.aspen_ddp.aspen.client.RegisteredTypeFactory
import org.aspen_ddp.aspen.amoebafs.impl.StaticTypeRegistry
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.client.TestTransactions
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, FileSystem, Inode, InodePointer}

import scala.concurrent.{Future, Promise}
import scala.language.implicitConversions

object FilesSystemTestSuite:
  /** Every content write waits for `gate`; a failed gate fails the write. */
  class GatedFile(pointer: FilePointer, revision: ObjectRevision, inode: FileInode, fs: FileSystem,
                  val gate: Promise[Unit]) extends SimpleFile(pointer, revision, inode, fs):
    override def write(offset: Long, buffers: List[DataBuffer]): Future[(Long, List[DataBuffer])] =
      gate.future.flatMap(_ => super.write(offset, buffers))(using fs.executionContext)

class FilesSystemTestSuite  extends IntegrationTestSuite {
  import FilesSystemTestSuite.GatedFile

  var fs: FileSystem = scala.compiletime.uninitialized

  override def userTypeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  // Each test gets a fresh TestNetwork from IntegrationTestSuite.withFixture, so a fixed name
  // cannot collide across tests. The parameter is here for tests that want more than one.
  def bootstrap(fsName: String = "test-fs"): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, rootPool)
      fs <- SimpleFileSystem.bootstrap(client, allocator, fsName)
    yield
      fs

  /** A new filesystem whose inode reads fail with `fault(iptr)` when it is defined. Becomes `fs`. */
  def faultyInodeReads(fault: InodePointer => Option[Throwable]): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot, 1)
      kvos <- client.read(fsRoot)
    yield
      val faulty = new SimpleFileSystem(client, kvos, base.ida, alloc, base.taskExecutor, 1):
        override def readInode(iptr: InodePointer): Future[(Inode, InodePointer, ObjectRevision)] =
          fault(iptr) match
            case Some(err) => Future.failed(err)
            case None => super.readInode(iptr)
      fs = faulty
      faulty

  /** An object for the file that bypasses the filesystem's cache, as another server's would be */
  def foreignFile(f: FileSystem, fptr: FilePointer): Future[SimpleFile] =
    f.readInode(fptr).map((inode, _, revision) => new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f))

  /** Writes `data` at `offset` through a foreign object (foreignFile), leaving the cached object's inode stale */
  def foreignWrite(f: FileSystem, fptr: FilePointer, offset: Long, data: String): Future[Unit] =
    for
      remote <- foreignFile(f, fptr)
      h = new SimpleFileHandle(remote, 0)
      _ <- h.write(offset, List(DataBuffer(data.getBytes("UTF-8"))))
      _ <- h.flush()
    yield
      ()

  def bootGatedHandle(writeBufferSize: Int, gate: Promise[Unit]): Future[SimpleFileHandle] = for
    fs <- bootstrap()
    rootDir <- fs.loadRoot()
    tx = TestTransactions.replaySafe(fs.client.newTransaction())
    fdir <- rootDir.prepareCreateFile("testfile", mode=0, uid=1, gid=2)(using tx)
    _ <- tx.commit()
    newFilePointer <- fdir
    (newInode, _, revision) <- fs.readInode(newFilePointer)
  yield
    new SimpleFileHandle(new GatedFile(newFilePointer, revision, newInode.asInstanceOf[FileInode], fs, gate),
      writeBufferSize)

  override def subFixtureTeardown(): Unit = {
    if (fs != null)
      fs.shutdown()
    fs = null
  }
}

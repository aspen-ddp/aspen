package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.IntegrationTestSuite
import org.aspen_ddp.aspen.client.RegisteredTypeFactory
import org.aspen_ddp.aspen.amoebafs.impl.StaticTypeRegistry
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.client.TestTransactions
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, FileSystem}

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

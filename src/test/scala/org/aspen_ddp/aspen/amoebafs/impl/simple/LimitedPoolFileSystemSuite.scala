package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.TestTransactions

import org.aspen_ddp.aspen.amoebafs.{DirectoryPointer, FileInode, FilePointer}
import org.aspen_ddp.aspen.client.{Transaction, TransactionCreationError}
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.amoebafs.Directory

import scala.concurrent.Future

/** A file system on a pool whose slice limit is far below the 1 MiB default TKVL node size. New directories and
  * files must get node sizes that fit the pool, or their first write fails with NodeSizeExceedsAllocatorLimit.
  */
class LimitedPoolFileSystemSuite extends FilesSystemTestSuite:
  override def testPoolMaxSliceSize: Option[Int] = Some(4096)
  override def testStoreMaxSliceSize: Option[Long] = Some(4096L)

  private def mkdir(dir: Directory, name: String): Future[DirectoryPointer] =
    given tx: Transaction = TestTransactions.replaySafe(dir.fs.client.newTransaction())
    val fprep = dir.prepareCreateDirectory(name, mode = 0, uid = 1, gid = 2)
    fprep.foreach(_ => tx.commit())
    fprep.flatMap(fresult => fresult)

  private def mkfile(dir: Directory, name: String): Future[FilePointer] =
    given tx: Transaction = TestTransactions.replaySafe(dir.fs.client.newTransaction())
    val fprep = dir.prepareCreateFile(name, mode = 0, uid = 1, gid = 2)
    fprep.foreach(_ => tx.commit())
    fprep.flatMap(fresult => fresult)

  /** Writes until nothing remains; a single write call may stop part way, as in the "Resume write" test */
  private def writeAll(file: SimpleFile, offset: Long, data: List[DataBuffer]): Future[Unit] =
    file.write(offset, data).flatMap: (remainingOffset, remainingData) =>
      if remainingData.isEmpty then
        Future.unit
      else
        writeAll(file, remainingOffset, remainingData)

  atest("a new subdirectory and a new file can be created and written on a limited pool"):
    val data = Array.tabulate[Byte](3000)(i => (i % 251).toByte)
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      subPtr <- mkdir(rootDir, "sub")
      sub <- fs.loadDirectory(subPtr)
      // Both of these write the new subdirectory's own entry tree
      nestedPtr <- mkdir(sub, "nested")
      filePtr <- mkfile(sub, "file")
      subContents <- sub.getContents()
      (inode, _, revision) <- fs.readInode(filePtr)
      // Small segments keep each data object within the pool limit, so the write inserts several entries
      // into the new file's segment tree
      file = new SimpleFile(filePtr, revision, inode.asInstanceOf[FileInode], fs, Some(1024))
      _ <- writeAll(file, 0, List(DataBuffer(data)))
      _ <- waitForTransactionsToComplete()
      readBack <- file.debugReadFully()
    yield
      subContents.map(_.name).toSet should be (Set("nested", "file"))
      readBack should be (data)

  atest("a file using the default segment size can be written past the pool's maxObjectSize"):
    val data = Array.tabulate[Byte](10000)(i => (i % 251).toByte)
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- mkfile(rootDir, "default-segments")
      (inode, _, revision) <- fs.readInode(filePtr)
      // No explicit segment size: the file system's default must be fitted to the pool
      file = new SimpleFile(filePtr, revision, inode.asInstanceOf[FileInode], fs)
      _ <- writeAll(file, 0, List(DataBuffer(data)))
      _ <- waitForTransactionsToComplete()
      readBack <- file.debugReadFully()
    yield
      readBack should be (data)

  atest("a write that can never commit fails, and later operations on the file still run"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- mkfile(rootDir, "oversized-segments")
      (inode, _, revision) <- fs.readInode(filePtr)
      // Segments twice the pool's slice limit: the write's transaction can never be built
      file = new SimpleFile(filePtr, revision, inode.asInstanceOf[FileInode], fs, osegmentSize = Some(8192))
      err <- file.write(0, List(DataBuffer(Array.fill[Byte](8192)(1)))).failed
      _ <- file.setUID(42)
    yield
      err shouldBe a[TransactionCreationError]
      file.inode.uid should be (42)

  // A directory's nodes on this pool hold about 2.7 KB, so 255-byte names split them every few inserts, and the upper
  // tier holds such names as node minimums
  atest("names of the maximum length fit a directory on a limited pool"):
    val names = (1 to 40).map(i => f"$i%03d" + "x" * 252).toList
    def fill(d: Directory, names: List[String]): Future[Unit] = names match
      case Nil => Future.unit
      case n :: rest => mkfile(d, n).flatMap(_ => fill(d, rest))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      subPtr <- mkdir(rootDir, "sub")
      sub <- fs.loadDirectory(subPtr)
      _ <- fill(sub, names)
      _ <- waitForTransactionsToComplete()
      contents <- sub.getContents()
    yield
      contents.map(_.name).toSet should be (names.toSet)

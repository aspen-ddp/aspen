package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.{FileSystem, InodePointer}
import org.aspen_ddp.aspen.amoebafs.error.{CorruptedInode, InvalidInode, WriteFailed}
import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.aspen_ddp.aspen.client.{CorruptedObject, ReadTimeout}
import org.dcache.nfs.status.{DelayException, NameTooLongException, StaleException}
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.{DirectoryEntry, Inode, Stat, VirtualFileSystem}

import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** FileSystem.lookup(Long) reports a missing inode as None and fails on anything else, and the NFS layer maps a
  * deleted inode to NFS4ERR_STALE and a transient read failure to NFS4ERR_DELAY rather than ENOENT.
  */
class AmoebaNFSErrorSuite extends FilesSystemTestSuite:

  /** A filesystem whose every inode read fails with `failure` */
  private def failingReads(failure: InodePointer => Throwable): Future[FileSystem] =
    faultyInodeReads(iptr => Some(failure(iptr)))

  atest("an inode number the inode table does not hold looks up as None"):
    for
      f <- bootstrap()
      _ = fs = f
      missing <- f.lookup(999_999L)
    yield
      missing should be (None)

  atest("a file handle whose file id is not exactly 8 bytes is STALE"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      rootId = AmoebaNFS.long2inode(1L).getFileId
      // The longer ids start with the root's, so truncating them would alias the root
      malformed = List(Array.emptyByteArray, rootId.take(7), rootId :+ 0.toByte, rootId ++ rootId)
      errs <- nfs { malformed.map(id => Try(vfs.getattr(Inode.forFile(id)))) }
      rootStat <- nfs { vfs.getattr(Inode.forFile(rootId)) }
    yield
      errs.foreach(_.failed.get shouldBe a [StaleException])
      rootStat.getIno should be (1L)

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

  atest("blockingCall maps deleted, corrupted and unreadable inodes, and failed writes, to STALE, IO and DELAY"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
    yield
      an [StaleException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(InvalidInode(5)))
      an [StaleException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(WriteFailed(InvalidInode(5))))
      an [IOException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(WriteFailed(new RuntimeException)))
      an [IOException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(CorruptedInode(5, new Exception)))
      an [DelayException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(new ReadTimeout(root.pointer.pointer)))

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  atest("WRITE, COMMIT and READ through the cached handle of a removed file report STALE"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0x1a4, uid = 1, gid = 2)
      inode = AmoebaNFS.long2inode(fptr.number)
      // Caches the file's handle
      _ <- nfs { vfs.write(inode, ByteBuffer.wrap(Array[Byte](1, 2, 3)), 0, VirtualFileSystem.StabilityLevel.FILE_SYNC) }
      _ <- nfs { vfs.remove(vfs.getRootInode, "f") }
      // REMOVE returns once the entry is gone; the unlink task frees the inode after it
      _ <- awaitDeleted(f, fptr.number)
      // UNSTABLE returns before the write is attempted; its failure surfaces at COMMIT
      _ <- nfs { vfs.write(inode, ByteBuffer.wrap(Array[Byte](4)), 0, VirtualFileSystem.StabilityLevel.UNSTABLE) }
      commitErr <- nfs { vfs.commit(inode, 0, 1) }.failed
      writeErr <- nfs { vfs.write(inode, ByteBuffer.wrap(Array[Byte](5)), 0, VirtualFileSystem.StabilityLevel.FILE_SYNC) }.failed
      readErr <- nfs { vfs.read(inode, ByteBuffer.allocate(3), 0) }.failed
    yield
      commitErr shouldBe a [StaleException]
      writeErr shouldBe a [StaleException]
      readErr shouldBe a [StaleException]

  /** A filesystem whose inode reads fail with CorruptedObject while `armed`, and a file "f" in its root, its handle
    * cached by a write and its cached inode left stale by a foreign write: its next write through NFS collides, fails
    * to refresh the inode, and fails the handle.
    */
  private def failingHandle(armed: AtomicBoolean): Future[(AmoebaNFS, Inode)] =
    for
      f <- faultyInodeReads(iptr => if armed.get then Some(new CorruptedObject(iptr.pointer)) else None)
      vfs = new AmoebaNFS(f, f.executionContext)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0x1a4, uid = 1, gid = 2)
      inode = AmoebaNFS.long2inode(fptr.number)
      _ <- nfs { vfs.write(inode, ByteBuffer.wrap(Array[Byte](1, 2, 3)), 0, VirtualFileSystem.StabilityLevel.FILE_SYNC) }
      _ <- foreignWrite(f, fptr, 0, "abc")
      _ = armed.set(true)
    yield
      (vfs, inode)

  private def write(vfs: AmoebaNFS, inode: Inode, b: Byte, level: VirtualFileSystem.StabilityLevel): Future[Unit] =
    nfs { vfs.write(inode, ByteBuffer.wrap(Array[Byte](b)), 0, level) }.map(_ => ())

  atest("COMMIT reports a failed handle once, and later writes go through a new handle"):
    val armed = new AtomicBoolean(false)
    for
      (vfs, inode) <- failingHandle(armed)
      _ <- write(vfs, inode, 4, VirtualFileSystem.StabilityLevel.UNSTABLE)
      commitErr <- nfs { vfs.commit(inode, 0, 1) }.failed
      _ = armed.set(false)
      _ <- write(vfs, inode, 5, VirtualFileSystem.StabilityLevel.UNSTABLE)
      _ <- nfs { vfs.commit(inode, 0, 1) }
      buf = new Array[Byte](3)
      n <- nfs { vfs.read(inode, buf, 0, 3) }
    yield
      commitErr shouldBe an [IOException]
      n should be (3)
      buf.toList should be (List[Byte](5, 'b', 'c'))

  atest("A WRITE replaces a failed handle, and the next COMMIT reports the failure once"):
    val armed = new AtomicBoolean(false)
    for
      (vfs, inode) <- failingHandle(armed)
      writeErr <- write(vfs, inode, 4, VirtualFileSystem.StabilityLevel.FILE_SYNC).failed
      _ = armed.set(false)
      _ <- write(vfs, inode, 5, VirtualFileSystem.StabilityLevel.UNSTABLE)
      commitErr <- nfs { vfs.commit(inode, 0, 1) }.failed
      _ <- nfs { vfs.commit(inode, 0, 1) }
      _ <- write(vfs, inode, 6, VirtualFileSystem.StabilityLevel.FILE_SYNC)
    yield
      writeErr shouldBe an [IOException]
      commitErr shouldBe an [IOException]

  private def awaitDeleted(f: FileSystem, inodeNumber: Long): Future[Unit] =
    f.lookup(inodeNumber).flatMap:
      case None => Future.unit
      case Some(_) => Future(blocking(Thread.sleep(5)))(using ExecutionContext.global).flatMap(_ => awaitDeleted(f, inodeNumber))

  atest("a listing leaves out an entry whose inode was deleted after the directory was read"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      _ <- root.createFile("a", mode = 0, uid = 1, gid = 2)
      _ <- root.createFile("b", mode = 0, uid = 1, gid = 2)
      _ <- root.createFile("c", mode = 0, uid = 1, gid = 2)
      contents <- root.listAfter(0, Int.MaxValue)
      unlinked <- root.delete("b")
      _ <- unlinked
      _ <- waitForTransactionsToComplete()
      listed <- AmoebaNFS.listEntries(f, contents)
    yield
      contents.map(_._2).toSet should be (Set("a", "b", "c"))
      listed.map(_.getName).toSet should be (Set("a", "c"))
      listed.map(_.getCookie) should be (listed.map(_.getCookie).sorted)

  /** A root directory holding `n` files, as (cookie, name, pointer) in cookie order */
  private def directoryOf(n: Int): Future[List[(Long, String, InodePointer)]] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      _ <- Future.sequence((0 until n).map(i => root.createFile(s"f$i", mode = 0, uid = 1, gid = 2)))
      contents <- root.listAfter(0, Int.MaxValue)
    yield
      contents

  /** Entries for `batch` with attributes; `omit` names are left out, as deleted entries are */
  private def statted(batch: List[(Long, String, InodePointer)], omit: Set[String] = Set()): List[DirectoryEntry] =
    batch.filterNot(e => omit.contains(e._2)).map((c, name, iptr) => new DirectoryEntry(name, AmoebaNFS.long2inode(iptr.number), new Stat, c))

  /** A fetch over `entries`, as Directory.listAfter answers it, recording each call's starting cookie */
  private class Fetch(entries: List[(Long, String, InodePointer)]):
    val starts = scala.collection.mutable.ListBuffer[Long]()
    def apply(after: Long, max: Int): List[(Long, String, InodePointer)] =
      starts += after
      entries.filter(_._1 > after).take(max)

  atest("a listing fetches and reads entries one batch at a time as it is iterated"):
    directoryOf(10).map: entries =>
      val fetch = Fetch(entries)
      val batches = scala.collection.mutable.ListBuffer[List[String]]()
      val stream = AmoebaNFS.lazyDirectoryStream(0L, batchSize = 3)(fetch(_, _)) { batch =>
        batches += batch.map(_._2)
        statted(batch)
      }
      val it = stream.iterator()
      val firstFour = (1 to 4).map(_ => it.next().getName).toList
      firstFour should be (entries.take(4).map(_._2))
      batches.map(_.size).toList should be (List(3, 3))
      while it.hasNext do it.next()
      batches.map(_.size).toList should be (List(3, 3, 3, 1))
      batches.flatten.toList should be (entries.map(_._2))
      // Each fetch continues from the last cookie of the one before, and a short batch ends the listing
      fetch.starts.toList should be (List(0L, entries(2)._1, entries(5)._1, entries(8)._1))

  atest("a listing continues past a batch whose entries were all deleted"):
    directoryOf(6).map: entries =>
      val gone = entries.slice(2, 4).map(_._2).toSet
      val stream = AmoebaNFS.lazyDirectoryStream(0L, batchSize = 2)(Fetch(entries)(_, _))(batch => statted(batch, gone))
      stream.iterator().asScala.map(_.getName).toList should be (entries.map(_._2).filterNot(gone.contains))

  atest("a listing from a cookie, or a tail of one, starts after it and stays lazy"):
    directoryOf(6).map: entries =>
      var read = 0
      def readCounted(batch: List[(Long, String, InodePointer)]): List[DirectoryEntry] =
        read += batch.size
        statted(batch)
      val fromCookie = AmoebaNFS.lazyDirectoryStream(entries(1)._1, batchSize = 2)(Fetch(entries)(_, _))(readCounted)
      fromCookie.iterator().asScala.map(_.getName).toList should be (entries.drop(2).map(_._2))
      read = 0
      val tail = AmoebaNFS.lazyDirectoryStream(0L, batchSize = 2)(Fetch(entries)(_, _))(readCounted).tail(entries(2)._1)
      read should be (0)
      val it = tail.iterator()
      it.next().getName should be (entries(3)._2)
      read should be (2)
      it.asScala.map(_.getName).toList should be (entries.drop(4).map(_._2))

  atest("CREATE, MKDIR, LINK and RENAME to a name over 255 bytes fail with NAMETOOLONG"):
    val subject = UnixSubjects.toSubject(1, 2)
    val tooLong = "n" * 256
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      root = vfs.getRootInode
      file <- nfs { vfs.create(root, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      errs <- Future.sequence(List(
        nfs { vfs.create(root, Stat.Type.REGULAR, tooLong, subject, 0x1a4) }.failed,
        nfs { vfs.mkdir(root, tooLong, subject, 0x1ed) }.failed,
        nfs { vfs.link(root, file, tooLong, subject) }.failed,
        nfs { vfs.move(root, "f", root, tooLong) }.failed))
    yield
      all (errs) shouldBe a [NameTooLongException]

package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.amoebafs.{BaseFile, File, FileHandle, FileInode, Inode, PendingChanges, Timespec}
import io.github.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.{FilesSystemTestSuite, SimpleFile}
import org.dcache.nfs.vfs.Stat
import org.dcache.nfs.vfs.VirtualFileSystem.StabilityLevel

import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future, Promise, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

object AmoebaNFSStabilitySuite:
  /** A handle that failed with `cause` */
  class FailedHandle(cause: Throwable) extends FileHandle:
    val file: File = null
    def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]] = Future.failed(cause)
    def write(offset: Long, buffers: List[DataBuffer]): Future[Unit] = Future.failed(cause)
    def truncate(offset: Long): Future[Future[Unit]] = Future.failed(cause)
    def flush(): Future[Unit] = Future.failed(cause)
    def pendingChanges: Option[PendingChanges] = None
    def failed: Boolean = true

class AmoebaNFSStabilitySuite extends FilesSystemTestSuite:
  import AmoebaNFSStabilitySuite.FailedHandle

  private val data = Array[Byte](1, 2, 3)

  atest("An UNSTABLE write returns while its data is still buffered"):
    val gate = Promise[Unit]()
    for
      handle <- bootGatedHandle(writeBufferSize = 1024, gate)
      fwrite = AmoebaNFS.stableWrite(handle, 0, data, StabilityLevel.UNSTABLE)
      unstableDone = fwrite.isCompleted
      flushDone = handle.flush().isCompleted
      _ = gate.success(())
      _ <- handle.flush()
      content <- handle.read(0, 3)
    yield
      unstableDone should be (true)
      flushDone should be (false)
      content.map(_.getByteArray.toList) should be (Some(data.toList))

  for level <- List(StabilityLevel.DATA_SYNC, StabilityLevel.FILE_SYNC) do
    atest(s"A $level write completes only once its data is durable"):
      val gate = Promise[Unit]()
      for
        handle <- bootGatedHandle(writeBufferSize = 1024, gate)
        fwrite = AmoebaNFS.stableWrite(handle, 0, data, level)
        doneBeforeCommit = fwrite.isCompleted
        _ = gate.success(())
        _ <- fwrite
        flushDone = handle.flush().isCompleted
        content <- handle.read(0, 3)
      yield
        doneBeforeCommit should be (false)
        flushDone should be (true)
        content.map(_.getByteArray.toList) should be (Some(data.toList))

  atest("COMMIT waits for the handle's buffered writes and reports their failure"):
    val gate = Promise[Unit]()
    val cause = new RuntimeException("injected write failure")
    for
      handle <- bootGatedHandle(writeBufferSize = 1024, gate)
      _ <- AmoebaNFS.stableWrite(handle, 0, data, StabilityLevel.UNSTABLE)
      fcommit = AmoebaNFS.commitHandle(handle, Future.unit)
      doneBeforeFailure = fcommit.isCompleted
      _ = gate.failure(cause)
      err <- recoverToExceptionIf[WriteFailed](fcommit)
    yield
      doneBeforeFailure should be (false)
      err.cause should be (cause)

  atest("COMMIT waits for and reports evicted handles' flushes"):
    val gate = Promise[Unit]()
    val evicted = Promise[Unit]()
    val cause = new RuntimeException("evicted flush failed")
    for
      handle <- bootGatedHandle(writeBufferSize = 1024, gate)
      _ = gate.success(())
      fcommit = AmoebaNFS.commitHandle(handle, evicted.future)
      doneBeforeEvicted = fcommit.isCompleted
      _ = evicted.failure(cause)
      err <- recoverToExceptionIf[RuntimeException](fcommit)
    yield
      doneBeforeEvicted should be (false)
      err should be (cause)

  atest("EvictedFlushes forgets successes and keeps failures until drained"):
    val ok = Promise[Unit]()
    val bad = Promise[Unit]()
    val cause = new RuntimeException("evicted flush failed")
    val ef = new EvictedFlushes()
    ef.add(1, ok.future)
    ef.add(2, bad.future)
    val fdrain1 = ef.drain(1)
    val drain1Waits = !fdrain1.isCompleted
    ok.success(())
    bad.failure(cause)
    for
      _ <- fdrain1
      err <- recoverToExceptionIf[RuntimeException](ef.drain(2))
      _ <- ef.drain(2) // reported once, then forgotten
    yield
      drain1Waits should be (true)
      err should be (cause)
      ef.isEmpty should be (true)

  atest("EvictedFlushes drops a completed success without a drain"):
    val ef = new EvictedFlushes()
    ef.add(1, Future.unit)
    for
      _ <- Future.unit
    yield
      ef.isEmpty should be (true)

  atest("EvictedFlushes forgets a flush that failed because the inode was deleted"):
    val ef = new EvictedFlushes()
    ef.add(1, Future.failed(WriteFailed(InvalidInode(1))))
    for
      _ <- Future.unit
    yield
      ef.isEmpty should be (true)

  atest("EvictedFlushes keeps an undrained failure until its retention has passed"):
    val cause = new RuntimeException("evicted flush failed")
    var now = 0L
    val ef = new EvictedFlushes(failureRetention = 1.hour, ticker = () => now)
    ef.add(1, Future.failed(cause))
    ef.add(2, Future.failed(cause))
    for
      _ <- Future.unit
      _ = now += 59.minutes.toNanos
      err <- recoverToExceptionIf[RuntimeException](ef.drain(1))
      keptBefore = !ef.isEmpty
      _ = now += 2.minutes.toNanos
      emptyAfter = ef.isEmpty
      _ <- ef.drain(2)
    yield
      err should be (cause)
      keptBefore should be (true)
      emptyAfter should be (true)

  atest("EvictedFlushes never expires a flush that is still in progress"):
    val cause = new RuntimeException("evicted flush failed")
    val flush = Promise[Unit]()
    var now = 0L
    val ef = new EvictedFlushes(failureRetention = 1.hour, ticker = () => now)
    ef.add(1, flush.future)
    now += 2.hours.toNanos
    flush.failure(cause)
    for
      err <- recoverToExceptionIf[RuntimeException](ef.drain(1))
    yield
      err should be (cause)

  atest("COMMIT records a handle failure that came after its own flush succeeded"):
    val cause = WriteFailed(new RuntimeException("write failed after the COMMIT's flush"))
    val fh = new FailedHandle(cause)
    val handles = TrieMap[Long, FileHandle](1L -> fh)
    val ef = new EvictedFlushes()
    AmoebaNFS.releaseCommittedHandle(1, fh, Future.unit, handles, ef)
    for
      err <- recoverToExceptionIf[WriteFailed](ef.drain(1))
    yield
      handles.isEmpty should be (true)
      err should be (cause)

  atest("COMMIT records a handle failure when it failed before its own flush completed"):
    val cause = WriteFailed(new RuntimeException("injected"))
    val fh = new FailedHandle(cause)
    val handles = TrieMap[Long, FileHandle](1L -> fh)
    val ef = new EvictedFlushes()
    AmoebaNFS.releaseCommittedHandle(1, fh, Promise[Unit]().future, handles, ef)
    for
      err <- recoverToExceptionIf[WriteFailed](ef.drain(1))
    yield
      handles.isEmpty should be (true)
      err should be (cause)

  atest("COMMIT does not record a handle failure it reported itself"):
    val cause = WriteFailed(new RuntimeException("injected"))
    val fh = new FailedHandle(cause)
    val handles = TrieMap[Long, FileHandle](1L -> fh)
    val ef = new EvictedFlushes()
    AmoebaNFS.releaseCommittedHandle(1, fh, fh.flush(), handles, ef)
    for
      _ <- Future.unit
    yield
      handles.isEmpty should be (true)
      ef.isEmpty should be (true)

  atest("a READ sees an UNSTABLE write still buffered when it arrives"):
    val gate = Promise[Unit]()
    for
      handle <- bootGatedHandle(writeBufferSize = 1024, gate)
      _ <- AmoebaNFS.stableWrite(handle, 0, data, StabilityLevel.UNSTABLE)
      buffer = new Array[Byte](3)
      fread = AmoebaNFS.readHandle(handle, buffer, 0, 3, size = 3)
      _ = gate.success(())
      n <- fread
    yield
      n should be (3)
      buffer should be (data)

  atest("a read behind a failed buffered write is served what the file holds"):
    val gate = Promise[Unit]()
    for
      handle <- bootGatedHandle(writeBufferSize = 1024, gate)
      _ <- AmoebaNFS.stableWrite(handle, 0, data, StabilityLevel.UNSTABLE)
      fread = handle.read(0, 3)
      _ = gate.failure(new Exception("write failed"))
      read <- fread
      _ <- handle.flush().failed
    yield
      read.map(_.size) should be (Some(0))

  /** A vfs, the inode of a file holding "abcdef" at mtime 5 s, and the file, whose handle applies writes once `gate`
    * completes */
  private def gatedVfs(gate: Promise[Unit]): Future[(AmoebaNFS, org.dcache.nfs.vfs.Inode, File)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0x1a4, uid = 1, gid = 2)
      _ <- foreignWrite(f, fptr, 0, "abcdef")
      (inode, _, revision) <- f.readInode(fptr)
      gated = new FilesSystemTestSuite.GatedFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida, gate)
      _ <- gated.setMtime(Timespec(5000L))
    yield
      val vfs = new AmoebaNFS(f, f.executionContext):
        override def load(inode: Long): BaseFile = gated
      (vfs, AmoebaNFS.long2inode(fptr.number), gated)

  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  atest("GETATTR includes the buffered writes: size, mtime, ctime and a new change attribute each time"):
    val gate = Promise[Unit]()
    for
      (vfs, inode, file) <- gatedVfs(gate)
      before <- nfs(vfs.getattr(inode))
      _ <- file.open().write(4, DataBuffer(data))
      extended <- nfs(vfs.getattr(inode))
      _ <- file.open().write(0, DataBuffer(data))
      overwritten <- nfs(vfs.getattr(inode))
      ftruncate = file.open().truncate(2)
      truncated <- nfs(vfs.getattr(inode))
      _ = gate.success(())
      _ <- ftruncate
      after <- nfs(vfs.getattr(inode))
    yield
      before.getSize should be (6)
      before.getMTime should be (5000L)
      extended.getSize should be (7)
      extended.getMTime should be > 5000L
      extended.getCTime should be >= before.getCTime
      overwritten.getSize should be (7)
      truncated.getSize should be (2)
      after.getSize should be (2)
      List(before, extended, overwritten, truncated).map(_.getGeneration).distinct.size should be (4)
      after.getGeneration should be (truncated.getGeneration)

  // An NFS client takes a change attribute it has not seen for another client's change, and drops the file's cached data
  atest("the change attribute does not move when accepted writes are applied, whatever else changes the file"):
    val gate = Promise[Unit]()
    for
      (vfs, inode, file) <- gatedVfs(gate)
      _ <- file.open().write(0, DataBuffer(data))
      _ <- file.open().write(10, DataBuffer(data))
      accepted <- nfs(vfs.getattr(inode))
      _ <- file.setMode(0x1ff)
      modeSet <- nfs(vfs.getattr(inode))
      _ <- foreignWrite(file.fs, file.pointer, 4, "xyz")
      _ <- file.refresh()
      foreignWritten <- nfs(vfs.getattr(inode))
      _ = gate.success(())
      _ <- file.open().flush()
      applied <- nfs(vfs.getattr(inode))
      reloaded <- foreignFile(file.fs, file.pointer)
    yield
      List(accepted, modeSet, foreignWritten).map(_.getGeneration).distinct.size should be (3)
      applied.getGeneration should be (foreignWritten.getGeneration)
      AmoebaNFS.nfsStat(reloaded).getGeneration should be (applied.getGeneration)

  atest("a write applied by several transactions moves the change attribute once here, and each time for other servers"):
    val here, elsewhere = new java.util.concurrent.ConcurrentLinkedQueue[Long]()
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0x1a4, uid = 1, gid = 2)
      (inode, _, revision) <- f.readInode(fptr)
      file = new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida, osegmentSize = Some(8)):
        override private[amoebafs] def installCommitted(requiredRevision: ObjectRevision, newInode: Inode,
                                                        newRevision: ObjectRevision): Boolean =
          val installed = super.installCommitted(requiredRevision, newInode, newRevision)
          here.add(AmoebaNFS.nfsStat(this).getGeneration)
          val other = new SimpleFile(fptr, newRevision, newInode.asInstanceOf[FileInode], f, net.ida)
          elsewhere.add(AmoebaNFS.nfsStat(other).getGeneration)
          installed
      before = AmoebaNFS.nfsStat(file).getGeneration
      _ <- file.open().write(0, DataBuffer(new Array[Byte](20)))
      _ <- file.open().flush()
      after = AmoebaNFS.nfsStat(file).getGeneration
    yield
      after should not be before
      here.asScala.toList should be (List(after, after, after))
      elsewhere.asScala.toList.distinct.size should be (3)
      elsewhere.asScala.last should be (after)

  atest("a write made again because the outcome of the first attempt was unknown moves the change attribute once"):
    val gate = Promise[Unit]()
    for
      (vfs, inode, file) <- gatedVfs(gate)
      _ <- file.open().write(0, DataBuffer(data))
      accepted <- nfs(vfs.getattr(inode))
      _ = net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == file.pointer.pointer.id))
      _ = gate.success(())
      _ <- file.open().flush()
      applied <- nfs(vfs.getattr(inode))
    yield
      net.pendingUnknownCommits should be (0)
      applied.getGeneration should be (accepted.getGeneration)

  atest("an mtime set after an UNSTABLE write was acknowledged stays when the write is applied"):
    val gate = Promise[Unit]()
    for
      (vfs, inode, file) <- gatedVfs(gate)
      _ <- file.open().write(0, DataBuffer(data))
      stat = new Stat
      _ = stat.setMTime(9000L)
      fset = nfs(vfs.setattr(inode, stat))
      _ = gate.success(())
      _ <- fset
      _ <- file.open().flush()
      after <- nfs(vfs.getattr(inode))
    yield
      after.getMTime should be (9000L)

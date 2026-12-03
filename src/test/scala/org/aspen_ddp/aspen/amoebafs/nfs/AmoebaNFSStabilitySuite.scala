package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.{File, FileHandle}
import org.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.vfs.VirtualFileSystem.StabilityLevel

import scala.collection.concurrent.TrieMap
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

object AmoebaNFSStabilitySuite:
  /** A handle that failed with `cause` */
  class FailedHandle(cause: Throwable) extends FileHandle:
    val file: File = null
    def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]] = Future.failed(cause)
    def write(offset: Long, buffers: List[DataBuffer]): Future[Unit] = Future.failed(cause)
    def truncate(offset: Long): Future[Future[Unit]] = Future.failed(cause)
    def flush(): Future[Unit] = Future.failed(cause)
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

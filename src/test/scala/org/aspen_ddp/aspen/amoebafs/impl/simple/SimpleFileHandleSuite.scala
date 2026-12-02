package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.TestTransactions

import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, FileSystem}
import org.aspen_ddp.aspen.amoebafs.error.WriteFailed
import org.aspen_ddp.aspen.common.objects.ObjectRevision

import scala.concurrent.{Future, Promise}
import scala.language.implicitConversions

class SimpleFileHandleSuite extends FilesSystemTestSuite:
  def bootFileHandle(writeBufferSize: Int = 1024, osegmentSize: Option[Int] = None): Future[SimpleFileHandle] = for
    fs <- bootstrap()

    rootDir <- fs.loadRoot()

    tx = TestTransactions.replaySafe(fs.client.newTransaction())

    fdir <- rootDir.prepareCreateFile("testfile", mode=0, uid=1, gid=2)(using tx)

    _ <- tx.commit()

    newFilePointer <- fdir

    (newInode, _, revision) <- fs.readInode(newFilePointer)

    file = new SimpleFile(newFilePointer, revision, newInode.asInstanceOf[FileInode], fs, osegmentSize)
  yield
    new SimpleFileHandle(file, writeBufferSize)

  def readFileContent(handle: SimpleFileHandle, offset: Long = 0, nbytes: Int = 1024): Future[Array[Byte]] =
    for
      //_ <- waitForTransactionsToComplete()
      odata <- handle.read(offset, nbytes)
    yield
      odata.map(_.getByteArray).getOrElse(Array.empty[Byte])

  atest("Write consecutive data blocks"):
    val data1 = Array[Byte](1, 2, 3, 4, 5)
    val data2 = Array[Byte](6, 7, 8, 9, 10)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10)

    for
      handle <- bootFileHandle(writeBufferSize = 0) // Direct I/O for immediate completion
      _ <- handle.write(0, List(DataBuffer(data1)))
      _ <- handle.write(5, List(DataBuffer(data2)))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 10)
    yield
      content should be (expected)

  atest("Write consecutive data blocks with buffering"):
    val data1 = Array[Byte](1, 2, 3)
    val data2 = Array[Byte](4, 5, 6)
    val data3 = Array[Byte](7, 8, 9)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9)

    for
      handle <- bootFileHandle(writeBufferSize = 100) // Allow buffering
      f1 <- handle.write(0, List(DataBuffer(data1)))
      f2 <- handle.write(3, List(DataBuffer(data2)))
      f3 <- handle.write(6, List(DataBuffer(data3)))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 9)
    yield
      content should be (expected)

  atest("Write out-of-order data blocks direct-io"):
    val data1 = Array[Byte](1, 2, 3)    // offset 0
    val data2 = Array[Byte](7, 8, 9)    // offset 6
    val data3 = Array[Byte](4, 5, 6)    // offset 3 (fills gap)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9)

    for
      handle <- bootFileHandle(writeBufferSize = 0) // Direct I/O
      _ <- handle.write(0, List(DataBuffer(data1)))
      _ <- handle.write(6, List(DataBuffer(data2)))
      _ <- handle.write(3, List(DataBuffer(data3)))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 9)
    yield
      content should be (expected)

  atest("Write out-of-order data blocks with buffering"):
    val data1 = Array[Byte](1, 2, 3) // offset 0
    val data2 = Array[Byte](7, 8, 9) // offset 6
    val data3 = Array[Byte](4, 5, 6) // offset 3 (fills gap)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9)

    for
      handle <- bootFileHandle(writeBufferSize = 100) // Direct I/O
      _ <- handle.write(0, List(DataBuffer(data1)))
      _ <- handle.write(6, List(DataBuffer(data2)))
      _ <- handle.write(3, List(DataBuffer(data3)))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 9)
    yield
      content should be(expected)

  atest("Write out-of-order with gaps"):
    val data1 = Array[Byte](1, 2)       // offset 0
    val data2 = Array[Byte](7, 8)       // offset 6 (creates gap 2-5)
    val expected = Array[Byte](1, 2, 0, 0, 0, 0, 7, 8) // zeros fill gaps

    for
      handle <- bootFileHandle(writeBufferSize = 0)
      _ <- handle.write(0, List(DataBuffer(data1)))
      _ <- handle.write(6, List(DataBuffer(data2)))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 8)
    yield
      content should be (expected)

  atest("Buffered writes return same promise for consecutive operations"):
    val data1 = Array[Byte](1, 2, 3)
    val data2 = Array[Byte](4, 5, 6)

    for
      handle <- bootFileHandle(writeBufferSize = 100) // Enable buffering
      f1 = handle.write(0, List(DataBuffer(data1)))
      f2 = handle.write(3, List(DataBuffer(data2)))  // Should merge with previous write
      _ <- f1
      _ <- f2
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 6)
    yield {
      f1.eq(f2) should be (true)
      // Both futures should complete successfully
      content should be (Array[Byte](1, 2, 3, 4, 5, 6))
    }

  atest("Large write exceeding buffer size returns completion future"):
    val largeData = Array.fill[Byte](200)(42) // Larger than buffer

    for
      handle <- bootFileHandle(writeBufferSize = 100)
      f1 = handle.write(0, List(DataBuffer(largeData)))
      _ <- f1 // Should wait for actual completion
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 200)
    yield
      content should be (largeData)

  atest("Write with prepend merging (out-of-order that prepends to existing write)"):
    val data1 = Array[Byte](4, 5, 6)    // offset 3
    val data2 = Array[Byte](1, 2, 3)    // offset 0 (should prepend to first write)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6)

    for
      handle <- bootFileHandle(writeBufferSize = 100) // Enable buffering for merging
      f1 <- handle.write(3, List(DataBuffer(data1)))
      f2 <- handle.write(0, List(DataBuffer(data2)))  // Should merge as prepend
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 6)
    yield
      content should be (expected)

  atest("Write with append merging (consecutive writes that append)"):
    val data1 = Array[Byte](1, 2, 3)    // offset 0
    val data2 = Array[Byte](4, 5, 6)    // offset 3 (should append to first write)
    val expected = Array[Byte](1, 2, 3, 4, 5, 6)

    for
      handle <- bootFileHandle(writeBufferSize = 100) // Enable buffering for merging
      f1 <- handle.write(0, List(DataBuffer(data1)))
      f2 <- handle.write(3, List(DataBuffer(data2)))  // Should merge as append
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 6)
    yield
      content should be (expected)

  atest("Multiple data buffers in single write"):
    val buf1 = DataBuffer(Array[Byte](1, 2))
    val buf2 = DataBuffer(Array[Byte](3, 4))
    val buf3 = DataBuffer(Array[Byte](5, 6))
    val expected = Array[Byte](1, 2, 3, 4, 5, 6)

    for
      handle <- bootFileHandle(writeBufferSize = 0)
      _ <- handle.write(0, List(buf1, buf2, buf3))
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 6)
    yield
      content should be (expected)

  atest("Complex interleaved writes with different buffer configurations"):
    val writeBufferSize = 50

    for
      handle <- bootFileHandle(writeBufferSize = writeBufferSize)

      // Write some data at offset 10
      f1 <- handle.write(10, List(DataBuffer(Array[Byte](10, 11, 12))))

      // Write data at offset 0 (separate write)
      f2 <- handle.write(0, List(DataBuffer(Array[Byte](0, 1, 2))))

      // Write data that connects offset 3 to offset 10 (should create new write)
      f3 <- handle.write(3, List(DataBuffer(Array[Byte](3, 4, 5, 6, 7, 8, 9))))

      // Write data that extends the first write
      f4 <- handle.write(13, List(DataBuffer(Array[Byte](13, 14, 15))))

      _ <- handle.flush()
      content <- readFileContent(handle, 0, 16)
    yield
      val expected = Array[Byte](0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)
      content should be (expected)

  atest("Flush waits for all pending writes to complete"):
    val data1 = Array[Byte](1, 2, 3)
    val data2 = Array[Byte](4, 5, 6)

    for
      handle <- bootFileHandle(writeBufferSize = 100)
      f1 = handle.write(0, List(DataBuffer(data1)))
      f2 = handle.write(10, List(DataBuffer(data2))) // Non-consecutive, separate write
      flushFuture = handle.flush()
      _ <- flushFuture
      content1 <- readFileContent(handle, 0, 3)
      content2 <- readFileContent(handle, 10, 3)
    yield
      content1 should be (data1)
      content2 should be (data2)

  atest("Read caching works correctly after writes"):
    val data = Array[Byte](1, 2, 3, 4, 5, 6, 7, 8, 9, 10)

    for
      handle <- bootFileHandle(writeBufferSize = 0)
      _ <- handle.write(0, List(DataBuffer(data)))
      _ <- handle.flush()

      // First read should cache the data
      content1 <- readFileContent(handle, 0, 5)

      // Second read should use cache
      content2 <- readFileContent(handle, 2, 3)

      // Read beyond cached range should trigger new read
      content3 <- readFileContent(handle, 8, 2)
    yield
      content1 should be (Array[Byte](1, 2, 3, 4, 5))
      content2 should be (Array[Byte](3, 4, 5))
      content3 should be (Array[Byte](9, 10))

  atest("Write invalidates read cache"):
    val data1 = Array[Byte](1, 2, 3, 4, 5)
    val data2 = Array[Byte](10, 20, 30)

    for
      handle <- bootFileHandle(writeBufferSize = 0)
      _ <- handle.write(0, List(DataBuffer(data1)))
      _ <- handle.flush()

      // Read to populate cache
      _ <- readFileContent(handle, 0, 5)

      // Write should invalidate cache
      _ <- handle.write(1, List(DataBuffer(data2)))
      _ <- handle.flush()

      // Read should get updated content
      content <- readFileContent(handle, 0, 5)
    yield
      val expected = Array[Byte](1, 10, 20, 30, 5)
      content should be (expected)

  atest("A write abutting an older queued write is not applied before a newer overlapping one"):
    val gate = Promise[Unit]()

    for
      handle <- bootGatedHandle(writeBufferSize = 100, gate)
      // In flight (held by the gate), so the next writes stay queued
      _ <- handle.write(50, List(DataBuffer(Array[Byte](9))))
      _ <- handle.write(0, List(DataBuffer(Array.fill[Byte](10)(1))))   // A: 0-10
      _ <- handle.write(5, List(DataBuffer(Array.fill[Byte](15)(2))))   // B: 5-20
      _ <- handle.write(10, List(DataBuffer(Array.fill[Byte](10)(3))))  // C: 10-20, abuts A
      _ = gate.success(())
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 20)
    yield
      content should be (Array.fill[Byte](5)(1) ++ Array.fill[Byte](5)(2) ++ Array.fill[Byte](10)(3))

  atest("A failed buffered write fails queued writes, flush and later writes"):
    val gate = Promise[Unit]()
    val cause = new RuntimeException("injected write failure")

    for
      handle <- bootGatedHandle(writeBufferSize = 100, gate)
      // Both acknowledged immediately: the first is in flight, the second (non-adjacent) is queued
      _ <- handle.write(0, List(DataBuffer(Array[Byte](1, 2, 3))))
      _ <- handle.write(10, List(DataBuffer(Array[Byte](4, 5, 6))))
      fflush = handle.flush()
      _ = gate.failure(cause)
      flushErr <- recoverToExceptionIf[WriteFailed](fflush)
      laterFlushErr <- recoverToExceptionIf[WriteFailed](handle.flush())
      laterWriteErr <- recoverToExceptionIf[WriteFailed](handle.write(20, List(DataBuffer(Array[Byte](7)))))
    yield
      flushErr.cause should be (cause)
      laterFlushErr.cause should be (cause)
      laterWriteErr.cause should be (cause)

  atest("A failed unbuffered write fails the write itself"):
    val gate = Promise[Unit]()
    val cause = new RuntimeException("injected write failure")

    for
      handle <- bootGatedHandle(writeBufferSize = 0, gate)
      fwrite = handle.write(0, List(DataBuffer(Array[Byte](1, 2, 3))))
      _ = gate.failure(cause)
      writeErr <- recoverToExceptionIf[WriteFailed](fwrite)
      flushErr <- recoverToExceptionIf[WriteFailed](handle.flush())
    yield
      writeErr.cause should be (cause)
      flushErr.cause should be (cause)

  atest("Truncate is applied after earlier buffered writes"):
    val gate = Promise[Unit]()

    for
      handle <- bootGatedHandle(writeBufferSize = 1000, gate)
      _ <- handle.write(0, List(DataBuffer(Array.fill[Byte](100)(1))))  // held in flight by the gate
      ftruncate = handle.truncate(0)
      _ = gate.success(())
      fdelete <- ftruncate
      _ <- fdelete
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 100)
    yield
      content should be (Array.empty[Byte])

  atest("Writes issued after a truncate are applied after it"):
    val gate = Promise[Unit]()

    for
      handle <- bootGatedHandle(writeBufferSize = 1000, gate)
      _ <- handle.write(0, List(DataBuffer(Array.fill[Byte](100)(1))))  // held in flight by the gate
      ftruncate = handle.truncate(0)
      _ <- handle.write(0, List(DataBuffer(Array[Byte](5, 6))))
      _ = gate.success(())
      fdelete <- ftruncate
      _ <- fdelete
      _ <- handle.flush()
      content <- readFileContent(handle, 0, 100)
    yield
      content should be (Array[Byte](5, 6))

  atest("A zero-length write past end of file changes nothing"):
    for
      handle <- bootFileHandle(writeBufferSize = 0)
      _ <- handle.write(0, List(DataBuffer(Array[Byte](1, 2, 3))))
      _ <- handle.flush()
      (inodeBefore, revisionBefore) = handle.file.asInstanceOf[SimpleFile].inodeState
      _ <- handle.write(100, List(DataBuffer.Empty))
      _ <- handle.flush()
      (inodeAfter, revisionAfter) = handle.file.asInstanceOf[SimpleFile].inodeState
    yield
      inodeAfter.size should be (3)
      inodeAfter.mtime should be (inodeBefore.mtime)
      revisionAfter should be (revisionBefore)

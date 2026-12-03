package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.amoebafs.error.{UnknownAllocator, UnsuitableDataAllocator}
import org.aspen_ddp.aspen.amoebafs.{Directory, FileInode, FilePointer, FileSystem}
import org.aspen_ddp.aspen.client.tkvl.{Root, SinglePoolNodeAllocator}
import org.aspen_ddp.aspen.client.{AllocationError, GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import org.aspen_ddp.aspen.common.metadata.IDAPolicy
import org.aspen_ddp.aspen.common.objects.IntegerKeyOrdering
import org.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** A file's segments come from the data allocator its inode names, in the segment size it names */
class FileDataAllocatorSuite extends FilesSystemTestSuite:

  private val SegmentSize = 1000

  /** A new empty file with this data allocator. Its index is in the filesystem's pool */
  private def newFile(dir: Directory, dataAllocator: ObjectAllocatorId): Future[FilePointer] =
    val tree = Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(client, dir.pointer.pointer.poolId))
    insertInode(dir, "f", FileInode.init(SimpleImplementations.RegularFile.typeUUID, 0, 1, 2, tree, dataAllocator,
      SegmentSize)).map(_.asInstanceOf[FilePointer])

  private def loadFile(f: FileSystem, ptr: FilePointer): Future[SimpleFile] =
    f.loadFile(ptr).map(_.asInstanceOf[SimpleFile])

  /** Writes until nothing remains: one write call ends at its segment's end */
  private def writeAll(file: SimpleFile, offset: Long, data: List[DataBuffer]): Future[Unit] =
    file.write(offset, data).flatMap: (remainingOffset, remaining) =>
      if remaining.isEmpty then
        Future.unit
      else
        writeAll(file, remainingOffset, remaining)

  private def bytes(size: Int, seed: Int): Array[Byte] = Array.tabulate(size)(i => (i * 7 + seed).toByte)

  for ida <- List(Replication(3, 2), ReedSolomon(5, 3, 4), RandomAccessReedSolomon(5, 3, 4, 8)) do
    atest(s"a file's data is kept in its own data allocator's pool with $ida"):
      var model = Array[Byte]()
      def write(file: SimpleFile, offset: Int, data: Array[Byte]): Future[Unit] =
        model = model.padTo(offset, 0.toByte).patch(offset, data, data.length)
        writeAll(file, offset, List(DataBuffer(data)))
      def check(file: SimpleFile): Future[Unit] =
        file.debugReadFully().map: content =>
          content.toList should be (model.toList)
          ()
      for
        f <- bootstrap()
        _ = fs = f
        otherPool <- servedPool("other", ida)
        root <- f.loadRoot()
        ptr <- newFile(root, PoolObjectAllocatorId(otherPool))
        file <- loadFile(f, ptr)
        _ <- write(file, 0, bytes(2500, 1))
        _ <- check(file)
        written <- segments(f, ptr)
        _ <- write(file, 995, bytes(10, 2))
        _ <- check(file)
        _ <- file.truncate(1500).flatten
        _ = model = model.take(1500)
        _ <- check(file)
        _ <- write(file, 1590, bytes(10, 3))
        _ <- check(file)
        _ <- waitForTransactionsToComplete()
        remaining <- segments(f, ptr)
        second <- SimpleFileSystem.load(client, "test-fs")
        reloaded <- loadFile(second, ptr)
        _ <- check(reloaded)
      yield
        ptr.pointer.poolId should be (radicle.poolId)
        written.size should be (3)
        written.map(_.poolId).toSet should be (Set(otherPool))
        remaining.size should be (2)
        remaining.map(_.poolId).toSet should be (Set(otherPool))
        reloaded.inode.size should be (1600)

  atest("a new file records the filesystem's pool and a segment size that fits it"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      file <- loadFile(f, ptr)
    yield
      file.inode.dataAllocator should be (PoolObjectAllocatorId(radicle.poolId))
      file.inode.segmentSize should be (4 * 1024 * 1024)

  atest("a segment size fits the allocator's pool"):
    for
      f <- bootstrap()
      _ = fs = f
      poolId <- servedPool("small", maxSliceSize = Some(4096))
      pool <- client.getStoragePool(poolId)
      size <- f.segmentSizeFor(PoolObjectAllocatorId(poolId))
    yield
      size should be (pool.maxObjectSize.get)

  atest("a write to a file whose data allocator does not exist fails"):
    val missing = PoolObjectAllocatorId(PoolId(new UUID(1, 2)))
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root, missing)
      loadErr <- f.loadFile(ptr).failed
      // Loaded while the allocator could still be found
      (inode, _, revision) <- f.readInode(ptr)
      file = new SimpleFile(ptr, revision, inode.asInstanceOf[FileInode], f, odataIDA = Some(net.ida))
      writeErr <- file.write(0, List(DataBuffer(bytes(10, 1)))).failed
      _ <- file.setUID(42)
    yield
      loadErr should be (UnknownAllocator(missing))
      writeErr should be (UnknownAllocator(missing))
      file.inode.uid should be (42)

  atest("a write to a file whose data allocator is an empty group fails"):
    for
      f <- bootstrap()
      _ = fs = f
      groupId <- client.createAllocationGroup("empty", level = 0, ida = Some(net.ida))
      root <- f.loadRoot()
      ptr <- newFile(root, GroupObjectAllocatorId(groupId))
      file <- loadFile(f, ptr)
      err <- file.write(0, List(DataBuffer(bytes(10, 1)))).failed
      _ <- file.setUID(42)
    yield
      err shouldBe an [AllocationError]
      file.inode.uid should be (42)

  atest("a group's fixed IDA is that of its data"):
    val ida = ReedSolomon(5, 3, 4)
    for
      f <- bootstrap()
      _ = fs = f
      groupId <- client.createAllocationGroup("fixed", level = 0, ida = Some(ida))
      found <- f.dataIDA(GroupObjectAllocatorId(groupId))
    yield
      found should be (ida)

  atest("a group without a fixed IDA cannot hold file data"):
    for
      f <- bootstrap()
      _ = fs = f
      groupId <- client.createAllocationGroup("any", level = 0, idaPolicy = IDAPolicy.AllowAll)
      err <- f.dataIDA(GroupObjectAllocatorId(groupId)).failed
    yield
      err should be (UnsuitableDataAllocator(GroupObjectAllocatorId(groupId)))

  atest("a file object for another data allocator needs its IDA"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root, PoolObjectAllocatorId(PoolId.InitialMetadataPoolId))
      (inode, _, revision) <- f.readInode(ptr)
    yield
      an [IllegalArgumentException] should be thrownBy
        new SimpleFile(ptr, revision, inode.asInstanceOf[FileInode], f)

  // The segment's stores can be behind the inode's, which are another pool's. A truncate that took the segment to be
  // shorter than it is would leave the truncated bytes in it
  for ida <- List(Replication(3, 2), ReedSolomon(5, 3, 4)) do
    atest(s"a truncate removes what another server wrote before the data's stores applied it, with $ida"):
      for
        f <- bootstrap()
        _ = fs = f
        otherPool <- servedPool("other", ida)
        root <- f.loadRoot()
        ptr <- newFile(root, PoolObjectAllocatorId(otherPool))
        file <- loadFile(f, ptr)
        second <- SimpleFileSystem.load(client, "test-fs")
        foreign <- loadFile(second, ptr)
        _ <- foreign.write(0, List(DataBuffer(bytes(100, 1))))
        _ <- waitForTransactionsToComplete()
        release <- acknowledgedOnly(foreign.write(100, List(DataBuffer(bytes(400, 2)))).map(_ => ()),
          _.poolId == otherPool)
        _ <- file.refresh()
        sizeSeen = file.inode.size
        ftruncated = file.truncate(200)
        _ = client.backgroundTaskManager.schedule(100.millis)(f.executionContext.execute(() => release()))
        _ <- ftruncated.flatten
        _ <- file.truncate(500).flatten
        content <- file.debugReadFully()
      yield
        sizeSeen should be (500)
        content.toList should be ((bytes(100, 1) ++ bytes(100, 2) ++ new Array[Byte](300)).toList)

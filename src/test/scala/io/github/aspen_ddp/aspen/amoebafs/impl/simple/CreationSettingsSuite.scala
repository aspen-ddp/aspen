package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.amoebafs.error.{CircularAncestors, CorruptedInode, UnknownAllocator,
  UnsuitableDataAllocator, UnusableImplementation}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.FileImplementationSuite.{OtherDirectory, OtherDirectoryImplementation,
  OtherFile, OtherFileImplementation}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root}
import io.github.aspen_ddp.aspen.client.{AllocationError, GroupObjectAllocatorId, ObjectAllocator, ObjectAllocatorId,
  PoolObjectAllocatorId, RegisteredTypeFactory}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, IDAPolicy}
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.util.runSequentially

import java.util.UUID
import scala.concurrent.Future

/** What is created in a directory is made as the settings that apply there say */
class CreationSettingsSuite extends FilesSystemTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] =
    super.userTypeFactories ++ List(OtherFileImplementation, OtherDirectoryImplementation)

  /** Gives segments of a few KB */
  private val SmallSlices = Some(4096)

  private def bootstrapped(): Future[(FileSystem, Directory)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
    yield
      (f, root)

  private def mkdir(parent: Directory, name: String): Future[Directory] =
    parent.createDirectory(name, mode = 0, uid = 1, gid = 2).flatMap(parent.fs.loadDirectory)

  private def mkfile(parent: Directory, name: String): Future[File] =
    parent.createFile(name, mode = 0, uid = 1, gid = 2).flatMap(parent.fs.loadFile)

  private def allocators(inode: Option[ObjectAllocatorId] = None, directory: Option[ObjectAllocatorId] = None,
                         data: Option[ObjectAllocatorId] = None): SettingsChange =
    SettingsChange(inode.map(Some(_)), directory.map(Some(_)), data.map(Some(_)))

  private def pool(id: PoolId): Option[ObjectAllocatorId] = Some(PoolObjectAllocatorId(id))

  private def group(id: AllocationGroupId): Option[ObjectAllocatorId] = Some(GroupObjectAllocatorId(id))

  private def bytes(size: Int): Array[Byte] = Array.tabulate(size)(i => (i % 251).toByte)

  /** Writes until nothing remains: one write call ends at its segment's end */
  private def writeAll(file: File, offset: Long, data: List[DataBuffer]): Future[Unit] =
    file.write(offset, data).flatMap: (remainingOffset, remaining) =>
      if remaining.isEmpty then
        Future.unit
      else
        writeAll(file, remainingOffset, remaining)

  private def write(file: File, offset: Long, data: Array[Byte]): Future[Unit] =
    writeAll(file, offset, List(DataBuffer(data)))

  private def content(pointer: InodePointer): Future[Root] =
    fs.readInode(pointer, settled = true).map: (inode, _, _) =>
      inode match
        case d: DirectoryInode => d.contents
        case f: FileInode => f.contents
        case _ => fail(s"$pointer has no content tree")

  private def treePool(pointer: InodePointer): Future[PoolId] = content(pointer).map(_.orootObject.get.poolId)

  private def segmentPools(file: File): Future[Set[PoolId]] = segments(fs, file.pointer).map(_.map(_.poolId).toSet)

  /** Stores `settings` as another server could have, which can use what this one cannot */
  private def storeSettings(directory: Directory, settings: DirectorySettings): Future[Unit] =
    for
      (inode, revision) <- directory.getInode()
      _ <- client.transact: tx =>
        val changed = inode.setSettings(settings)
        Future.successful(tx.overwrite(directory.pointer.pointer, revision, changed.toDataBuffer))
      _ <- directory.refresh()
    yield
      directory.fs.settingsCache.invalidate(directory.pointer.pointer.id)

  atest("inodes, trees and data go to the pools set, each setting on its own"):
    for
      (_, root) <- bootstrapped()
      a <- servedPool("a")
      b <- servedPool("b")
      c <- servedPool("c")
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(pool(a), pool(b), pool(c)))
      sub <- mkdir(d, "sub")
      file <- mkfile(sub, "file")
      dir <- mkdir(sub, "dir")
      link <- sub.createSymlink("link", mode = 0, uid = 1, gid = 2, link = "target")
      _ <- write(file, 0, bytes(100))
      _ <- mkfile(dir, "entry")
      outside <- mkdir(root, "outside")
      outsideFile <- mkfile(outside, "file")
      _ <- write(outsideFile, 0, bytes(100))
      trees <- Future.traverse(List(sub, dir, file))(f => treePool(f.pointer))
      data <- segmentPools(file)
      outsideTrees <- Future.traverse(List(d, outside, outsideFile))(f => treePool(f.pointer))
      outsideData <- segmentPools(outsideFile)
    yield
      List(sub.pointer, file.pointer, dir.pointer, link).map(_.pointer.poolId).toSet should be (Set(a))
      trees.toSet should be (Set(b))
      data should be (Set(c))
      List(d, outside, outsideFile).map(_.pointer.pointer.poolId).toSet should be (Set(radicle.poolId))
      outsideTrees.toSet should be (Set(radicle.poolId))
      outsideData should be (Set(radicle.poolId))

  atest("the nearest ancestor wins"):
    for
      (_, root) <- bootstrapped()
      a <- servedPool("a")
      b <- servedPool("b")
      _ <- root.changeSettings(allocators(inode = pool(a), data = pool(a)))
      outer <- mkdir(root, "outer")
      _ <- outer.changeSettings(allocators(inode = pool(b)))
      inner <- mkdir(outer, "inner")
      below <- mkfile(inner, "file")
      beside <- mkfile(root, "file")
      _ <- write(below, 0, bytes(100))
      data <- segmentPools(below)
      _ <- outer.changeSettings(SettingsChange(inodeAllocator = Some(None)))
      chained <- mkfile(inner, "chained")
    yield
      outer.pointer.pointer.poolId should be (a)
      inner.pointer.pointer.poolId should be (b)
      below.pointer.pointer.poolId should be (b)
      beside.pointer.pointer.poolId should be (a)
      data should be (Set(a))
      chained.pointer.pointer.poolId should be (a)

  atest("a file keeps its data allocator when the setting changes"):
    val data = bytes(20000)
    for
      (_, root) <- bootstrapped()
      a <- servedPool("a")
      c <- servedPool("c", maxSliceSize = SmallSlices)
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(data = pool(c)))
      file <- mkfile(d, "file")
      _ <- write(file, 0, data.take(100))
      _ <- d.changeSettings(allocators(data = pool(a)))
      _ <- write(file, 100, data.slice(100, 10000))
      second <- SimpleFileSystem.load(client, "test-fs")
      theirs <- second.loadFile(file.pointer)
      _ <- write(theirs, 10000, data.drop(10000))
      _ <- waitForTransactionsToComplete()
      kept <- segments(fs, file.pointer)
      _ <- file.refresh()
      readBack <- file.debugReadFully()
      later <- mkfile(d, "later")
      _ <- write(later, 0, data.take(100))
      laterData <- segmentPools(later)
    yield
      kept.size should be > 2
      kept.map(_.poolId).toSet should be (Set(c))
      readBack should be (data)
      laterData should be (Set(a))

  atest("a group can be the inode and directory allocator"):
    val metadata = group(AllocationGroupId.DefaultMetadataGroupId)
    for
      (_, root) <- bootstrapped()
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(inode = metadata, directory = metadata))
      sub <- mkdir(d, "sub")
      file <- mkfile(sub, "file")
      _ <- write(file, 0, bytes(100))
      trees <- Future.traverse(List(sub, file))(f => treePool(f.pointer))
      second <- SimpleFileSystem.load(client, "test-fs")
      theirs <- second.loadDirectory(sub.pointer)
      found <- theirs.lookup("file")
      theirFile <- second.loadFile(found.get.asInstanceOf[FilePointer])
      readBack <- theirFile.debugReadFully()
    yield
      List(sub, file).map(_.pointer.pointer.poolId).toSet should be (Set(PoolId.InitialMetadataPoolId))
      trees.toSet should be (Set(PoolId.InitialMetadataPoolId))
      readBack should be (bytes(100))

  atest("a group with a fixed IDA can be the data allocator"):
    val data = bytes(20000)
    for
      (_, root) <- bootstrapped()
      c <- servedPool("c", maxSliceSize = SmallSlices)
      groupId <- client.createAllocationGroup("data", level = 0, maxSliceSize = SmallSlices, ida = Some(net.ida))
      _ <- AllocationGroupState.addPool(client, c, groupId)
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(data = group(groupId)))
      file <- mkfile(d, "file")
      _ <- write(file, 0, data)
      _ <- waitForTransactionsToComplete()
      written <- segments(fs, file.pointer)
      second <- SimpleFileSystem.load(client, "test-fs")
      theirs <- second.loadFile(file.pointer)
      readBack <- theirs.debugReadFully()
    yield
      written.size should be > 1
      written.map(_.poolId).toSet should be (Set(c))
      readBack should be (data)

  atest("node and segment sizes fit the pools set"):
    val names = (1 to 40).map(i => f"$i%03d" + "x" * 252).toList
    val data = bytes(20 * 1024)
    for
      (_, root) <- bootstrapped()
      small <- servedPool("small", maxSliceSize = SmallSlices)
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(pool(small), pool(small), pool(small)))
      sub <- mkdir(d, "sub")
      _ <- names.foldLeft(Future.unit)((done, name) => done.flatMap(_ => mkfile(sub, name).map(_ => ())))
      file <- mkfile(d, "file")
      _ <- write(file, 0, data)
      _ <- waitForTransactionsToComplete()
      listed <- sub.getContents()
      readBack <- file.debugReadFully()
      trees <- Future.traverse(List(sub, file))(f => content(f.pointer))
      outside <- content(root.pointer)
    yield
      val limit = NodeAllocator.nodeSizeLimit(net.ida, SmallSlices).get
      listed.map(_.name) should contain theSameElementsAs names
      readBack should be (data)
      trees.map(_.nodeAllocator.getMaxNodeSize(0)) should be (List(limit, limit))
      outside.nodeAllocator.getMaxNodeSize(0) should be (FileSystem.NamespaceNodeSize)

  atest("new files and directories are of the implementation set, other types stay Simple"):
    for
      (_, root) <- bootstrapped()
      d <- mkdir(root, "d")
      _ <- d.changeSettings(SettingsChange(fileImplementation = Some(Some(OtherFileImplementation.typeUUID))))
      file <- mkfile(d, "file")
      simpleDir <- mkdir(d, "simple")
      _ <- d.changeSettings(SettingsChange(
        directoryImplementation = Some(Some(OtherDirectoryImplementation.typeUUID))))
      otherDir <- mkdir(d, "other")
      below <- mkfile(otherDir, "file")
      link <- d.createSymlink("link", mode = 0, uid = 1, gid = 2, link = "target")
      socket <- d.createUnixSocket("socket", mode = 0, uid = 1, gid = 2)
      fifo <- d.createFIFO("fifo", mode = 0, uid = 1, gid = 2)
      char <- d.createCharacterDevice("char", mode = 0, uid = 1, gid = 2, rdev = 3)
      block <- d.createBlockDevice("block", mode = 0, uid = 1, gid = 2, rdev = 3)
      others = List(link, socket, fifo, char, block)
      inodes <- Future.traverse(others)(fs.readInode(_).map(_._1))
      outside <- mkfile(root, "file")
    yield
      file shouldBe an [OtherFile]
      simpleDir.getClass should be (classOf[SimpleDirectory])
      otherDir shouldBe an [OtherDirectory]
      below shouldBe an [OtherFile]
      inodes.map(_.typeUUID) should be (inodes.map(i => SimpleImplementations.of(i.fileType).typeUUID))
      outside.getClass should be (classOf[SimpleFile])

  atest("a creation whose setting cannot be used fails, and creates nothing"):
    val unregistered = new UUID(1, 2)
    val missing = PoolObjectAllocatorId(PoolId(new UUID(3, 4)))
    for
      (_, root) <- bootstrapped()
      groupId <- client.createAllocationGroup("empty", level = 0, idaPolicy = IDAPolicy.AllowAll)
      d <- mkdir(root, "d")

      _ <- d.changeSettings(allocators(inode = group(groupId)))
      inodeErrs <- Future.sequence(List(mkfile(d, "x").failed, mkdir(d, "x").failed,
        d.createSymlink("x", mode = 0, uid = 1, gid = 2, link = "target").failed))

      // The tree of a new directory has no node before its first entry
      _ <- d.changeSettings(SettingsChange(Some(None), Some(group(groupId))))
      sub <- mkdir(d, "sub")
      treeErr <- mkfile(sub, "x").failed
      _ <- mkfile(root, "plain")
      moveErr <- Directory.move(root, "plain", sub, "x").failed
      subContents <- sub.getContents()
      subTree <- content(sub.pointer)

      _ <- storeSettings(d, DirectorySettings(
        fileImplementation = Some(unregistered), directoryImplementation = Some(unregistered)))
      fileErr <- mkfile(d, "x").failed
      directoryErr <- mkdir(d, "x").failed

      _ <- storeSettings(d, DirectorySettings(inodeAllocator = Some(missing)))
      missingErr <- mkfile(d, "x").failed

      contents <- d.getContents()
      rootContents <- root.getContents()
    yield
      inodeErrs.foreach(_ shouldBe an [AllocationError])
      treeErr shouldBe an [AllocationError]
      moveErr shouldBe an [AllocationError]
      subContents should be (Nil)
      subTree.orootObject should be (None)
      fileErr should be (UnusableImplementation(unregistered, FileType.File))
      directoryErr should be (UnusableImplementation(unregistered, FileType.Directory))
      missingErr should be (UnknownAllocator(missing))
      contents.map(_.name) should be (List("sub"))
      rootContents.map(_.name) should contain theSameElementsAs List("d", "plain")

  atest("creations fail if the root lacks an allocator"):
    for
      (_, root) <- bootstrapped()
      _ <- storeSettings(root, DirectorySettings())
      errs <- Future.sequence(List(mkfile(root, "x").failed, mkdir(root, "x").failed))
    yield
      errs.foreach:
        case CorruptedInode(number, _) => number should be (1)
        case err => fail(s"unexpected $err")
      succeed

  atest("a creation in a directory that is its own ancestor fails"):
    for
      (_, root) <- bootstrapped()
      outer <- mkdir(root, "outer")
      inner <- mkdir(outer, "inner")
      _ <- outer.refresh()
      _ <- client.transact: tx =>
        Future.successful(outer.prepareSetParentDirectory(inner)(using tx))
      second <- SimpleFileSystem.load(client, "test-fs")
      theirs <- second.loadDirectory(inner.pointer)
      err <- mkfile(theirs, "x").failed
      contents <- theirs.getContents()
    yield
      err shouldBe a [CircularAncestors]
      contents should be (Nil)

  atest("a write to a file whose data group is empty fails"):
    for
      (_, root) <- bootstrapped()
      groupId <- client.createAllocationGroup("empty", level = 0, ida = Some(net.ida))
      d <- mkdir(root, "d")
      _ <- d.changeSettings(allocators(data = group(groupId)))
      file <- mkfile(d, "file")
      err <- write(file, 0, bytes(100)).failed
      _ <- file.refresh()
    yield
      err shouldBe an [AllocationError]
      file.inode.size should be (0)

  private def allocator(id: PoolId): Future[ObjectAllocator] = client.getAllocator(PoolObjectAllocatorId(id))

  private def readBack(file: File): Future[List[Byte]] =
    file.asInstanceOf[SimpleFile].debugReadFully().map(_.toList)

  private def executorObject(fsRoot: KeyValueObjectPointer): Future[KeyValueObjectPointer] =
    client.read(fsRoot).map: kvos =>
      KeyValueObjectPointer(kvos.contents(SimpleFileSystem.TaskExecutorRootKey).value.bytes)

  /** The pools of the filesystem's root object, its task executor and the inode table's root node */
  private def ownPools(fsRoot: KeyValueObjectPointer): Future[Set[PoolId]] =
    for
      kvos <- client.read(fsRoot)
      executor <- executorObject(fsRoot)
    yield
      val table = Root(client, kvos.contents(SimpleFileSystem.InodeTableRootKey).value.bytes)
      Set(fsRoot.poolId, executor.poolId, table.orootObject.get.poolId)

  for (inode, directory, data) <- List((false, false, false), (true, false, false), (false, true, false),
                                       (false, false, true), (true, true, true)) do
    atest(s"a filesystem is created with its own allocators: inode $inode, directory $directory, data $data"):
      for
        main <- servedPool("main")
        i <- servedPool("i")
        d <- servedPool("d")
        c <- servedPool("c")
        mainAllocator <- allocator(main)
        inodeAllocator <- allocator(i)
        directoryAllocator <- allocator(d)
        dataAllocator <- allocator(c)
        (_, fsRoot) <- SimpleFileSystem.create(client, mainAllocator, "test-fs", Option.when(inode)(inodeAllocator),
          Option.when(directory)(directoryAllocator), Option.when(data)(dataAllocator))
        _ <- waitForTransactionsToComplete()
        own <- ownPools(fsRoot)
        f <- SimpleFileSystem.load(client, "test-fs")
        _ = fs = f
        root <- f.loadRoot()
        (rootInode, _) <- root.getInode()
        file <- mkfile(root, "file")
        sub <- mkdir(root, "sub")
        _ <- mkfile(sub, "entry")
        _ <- write(file, 0, bytes(100))
        trees <- Future.traverse(List(root, sub, file))(x => treePool(x.pointer))
        segments <- segmentPools(file)
      yield
        val inodePool = if inode then i else main
        val directoryPool = if directory then d else main
        val dataPool = if data then c else main
        own should be (Set(main))
        rootInode.settings should be (DirectorySettings(pool(inodePool), pool(directoryPool), pool(dataPool)))
        List(root, file, sub).map(_.pointer.pointer.poolId).toSet should be (Set(inodePool))
        trees.toSet should be (Set(directoryPool))
        segments should be (Set(dataPool))

  atest("a filesystem on a group of two pools is written, loaded again, read and deleted from"):
    val names = (0 until 20).map(i => s"file$i").toList
    for
      a <- servedPool("a")
      b <- servedPool("b")
      groupId <- client.createAllocationGroup("both", level = 0, ida = Some(net.ida))
      _ <- AllocationGroupState.addPool(client, a, groupId)
      _ <- AllocationGroupState.addPool(client, b, groupId)
      groupAllocator <- client.getAllocator(GroupObjectAllocatorId(groupId))
      (_, fsRoot) <- SimpleFileSystem.create(client, groupAllocator, "test-fs")
      _ <- waitForTransactionsToComplete()
      own <- ownPools(fsRoot)
      first <- SimpleFileSystem.load(client, "test-fs")
      firstRoot <- first.loadRoot()
      (rootInode, _) <- firstRoot.getInode()
      _ <- runSequentially(names)(name => mkfile(firstRoot, name).flatMap(write(_, 0, bytes(100))))

      second <- SimpleFileSystem.load(client, "test-fs")
      _ = fs = second
      root <- second.loadRoot()
      contents <- root.getContents()
      files <- Future.traverse(contents)(e => second.loadFile(e.pointer.asInstanceOf[FilePointer]))
      read <- Future.traverse(files)(readBack)
      pointer <- root.lookup(names.head)
      written <- segments(second, pointer.get.asInstanceOf[FilePointer])
      _ <- root.delete(names.head).flatten
      _ <- waitForTransactionsToComplete()
      deleted <- Future.traverse(written)(client.readOptional(_))
      executor <- executorObject(fsRoot)
      tasks <- client.read(executor).map(_.contents.values.map(v => KeyValueObjectPointer(v.value.bytes)).toList)
    yield
      rootInode.settings should be (DirectorySettings(group(groupId), group(groupId), group(groupId)))
      (own -- Set(a, b)) shouldBe empty
      contents.map(_.name) should contain theSameElementsAs names
      (contents.map(_.pointer.pointer.poolId).toSet -- Set(a, b)) shouldBe empty
      read.toSet should be (Set(bytes(100).toList))
      written should not be empty
      deleted.flatten shouldBe empty
      tasks should not be empty
      (tasks.map(_.poolId).toSet -- Set(a, b)) shouldBe empty

  atest("a group without a fixed IDA needs another allocator for data"):
    for
      a <- servedPool("a")
      groupId <- client.createAllocationGroup("any", level = 0, idaPolicy = IDAPolicy.AllowAll)
      _ <- AllocationGroupState.addPool(client, a, groupId)
      groupAllocator <- client.getAllocator(GroupObjectAllocatorId(groupId))
      err <- SimpleFileSystem.create(client, groupAllocator, "test-fs").failed
      _ <- waitForTransactionsToComplete()
      names <- client.listRegisteredIds(FileSystem.RegistryNamespace)
      dataAllocator <- allocator(a)
      _ <- SimpleFileSystem.create(client, groupAllocator, "test-fs", dataAllocator = Some(dataAllocator))
      _ <- waitForTransactionsToComplete()
      f <- SimpleFileSystem.load(client, "test-fs")
      _ = fs = f
      root <- f.loadRoot()
      file <- mkfile(root, "file")
      _ <- write(file, 0, bytes(100))
      read <- readBack(file)
    yield
      err should be (UnsuitableDataAllocator(GroupObjectAllocatorId(groupId)))
      names shouldBe empty
      read should be (bytes(100).toList)

  atest("a filesystem cannot be created with an empty group as any of its allocators"):
    for
      a <- servedPool("a")
      usable <- allocator(a)
      groupId <- client.createAllocationGroup("no-pools", level = 0, ida = Some(net.ida))
      emptyGroup <- client.getAllocator(GroupObjectAllocatorId(groupId))
      errs <- runSequentially(List(
        () => SimpleFileSystem.create(client, emptyGroup, "test-fs"),
        () => SimpleFileSystem.create(client, emptyGroup, "test-fs", Some(usable), Some(usable), Some(usable)),
        () => SimpleFileSystem.create(client, usable, "test-fs", inodeAllocator = Some(emptyGroup)),
        () => SimpleFileSystem.create(client, usable, "test-fs", directoryAllocator = Some(emptyGroup)),
        () => SimpleFileSystem.create(client, usable, "test-fs", dataAllocator = Some(emptyGroup))
      ))(create => create().failed.flatMap(err => waitForTransactionsToComplete().map(_ => err)))
      names <- client.listRegisteredIds(FileSystem.RegistryNamespace)
    yield
      errs.foreach: err =>
        err shouldBe an [AllocationError]
        err.getMessage should include ("no-pools")
      names shouldBe empty

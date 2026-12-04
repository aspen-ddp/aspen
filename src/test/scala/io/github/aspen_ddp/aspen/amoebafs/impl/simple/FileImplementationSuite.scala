package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.amoebafs.error.UnknownFileImplementation
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.{Root, SinglePoolNodeAllocator}
import io.github.aspen_ddp.aspen.client.{PoolObjectAllocatorId, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, IntegerKeyOrdering, KeyValueObjectPointer, ObjectRevision}

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.Future

object FileImplementationSuite:
  class OtherFile(pointer: FilePointer, revision: ObjectRevision, inode: FileInode, fs: FileSystem, dataIDA: IDA)
    extends SimpleFile(pointer, revision, inode, fs, dataIDA):
    override protected def newHandle(): FileHandle = new OtherHandle(this)

  class OtherHandle(file: File) extends SimpleFileHandle(file, 0)

  class OtherDirectory(pointer: DirectoryPointer, revision: ObjectRevision, inode: DirectoryInode, fs: FileSystem)
    extends SimpleDirectory(pointer, revision, inode, fs)

  private def emptyFileTree(fs: FileSystem, parent: DirectoryPointer): Root =
    Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(fs.client, parent.pointer.poolId))

  private def emptyDirectoryTree(fs: FileSystem, parent: DirectoryPointer): Root =
    Root(0, DirectoryKey.ordering, None, new SinglePoolNodeAllocator(fs.client, parent.pointer.poolId))

  /** Keeps the numbers of the inodes whose content it deleted. Those are random, so tests can share it */
  trait RecordsDeletions:
    val deleted: java.util.Set[Long] = ConcurrentHashMap.newKeySet[Long]()

  object OtherFileImplementation extends RegularFileImplementation with RecordsDeletions:
    val typeUUID: UUID = UUID.fromString("121384c5-b183-4564-9d59-ea8d8a61e362")

    def load(fs: FileSystem, pointer: FilePointer, inode: FileInode, revision: ObjectRevision): Future[File] =
      fs.dataIDA(inode.dataAllocator).map(new OtherFile(pointer, revision, inode, fs, _))(using fs.executionContext)

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FileInode] =
      Future.successful(
        FileInode.init(typeUUID, mode, uid, gid, emptyFileTree(fs, parent),
          PoolObjectAllocatorId(parent.pointer.poolId), 4096))

    override def prepareContentDeletion(fs: FileSystem, inode: FileInode)
                                       (using tx: Transaction): Future[Future[Unit]] =
      deleted.add(inode.inodeNumber)
      SimpleImplementations.RegularFile.prepareContentDeletion(fs, inode)

  object OtherDirectoryImplementation extends DirectoryImplementation with RecordsDeletions:
    val typeUUID: UUID = UUID.fromString("27b93852-f474-4138-9717-1cbdf792549b")

    def load(fs: FileSystem, pointer: DirectoryPointer, inode: DirectoryInode,
             revision: ObjectRevision): Future[Directory] =
      Future.successful(new OtherDirectory(pointer, revision, inode, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[DirectoryInode] =
      Future.successful(
        DirectoryInode.init(typeUUID, mode, uid, gid, Some(parent), None, emptyDirectoryTree(fs, parent)))

    override def prepareContentDeletion(fs: FileSystem, inode: DirectoryInode)
                                       (using tx: Transaction): Future[Future[Unit]] =
      deleted.add(inode.inodeNumber)
      SimpleImplementations.Directory.prepareContentDeletion(fs, inode)

/** Inodes are loaded and deleted by the implementation they name, and a filesystem can mix several */
class FileImplementationSuite extends FilesSystemTestSuite:
  import FileImplementationSuite.*

  private val unregistered = new UUID(1, 2)

  override def userTypeFactories: List[RegisteredTypeFactory] =
    super.userTypeFactories ++ List(OtherFileImplementation, OtherDirectoryImplementation)

  /** Whether `mixedFileSystem` creates files and directories of the Other implementations */
  @volatile private var other = false

  /** A new filesystem, "test-fs", whose new files and directories are of the implementation `other` says.
    * Becomes `fs`
    */
  private def mixedFileSystem(): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot)
      kvos <- client.read(fsRoot)
    yield
      other = false
      fs = new SimpleFileSystem(client, kvos, base.taskExecutor):
        override private[amoebafs] def newInodeImplementation(directory: Directory, fileType: FileType.Value) =
          fileType match
            case FileType.File if other => Future.successful(OtherFileImplementation)
            case FileType.Directory if other => Future.successful(OtherDirectoryImplementation)
            case _ => super.newInodeImplementation(directory, fileType)
      fs

  /** Creates a file of each implementation in `dir`, "s" and "o" */
  private def createFiles(dir: Directory): Future[(FilePointer, FilePointer)] =
    for
      _ <- Future { other = false }
      s <- dir.createFile("s", mode = 0, uid = 1, gid = 2)
      _ = other = true
      o <- dir.createFile("o", mode = 0, uid = 1, gid = 2)
    yield
      (s, o)

  /** Creates a directory of each implementation in `dir`, "sd" and "od" */
  private def createDirectories(dir: Directory): Future[(DirectoryPointer, DirectoryPointer)] =
    for
      _ <- Future { other = false }
      sd <- dir.createDirectory("sd", mode = 0, uid = 1, gid = 2)
      _ = other = true
      od <- dir.createDirectory("od", mode = 0, uid = 1, gid = 2)
    yield
      (sd, od)

  private def fileOf(typeUUID: UUID, dir: Directory): FileInode =
    FileInode.init(typeUUID, 0, 1, 2, emptyFileTree(dir.fs, dir.pointer),
      PoolObjectAllocatorId(dir.pointer.pointer.poolId), 4096)

  atest("two implementations share a filesystem, and every server loads each inode as its own"):
    def classes(f: FileSystem, dirs: List[DirectoryPointer], files: List[FilePointer]): Future[List[Class[?]]] =
      for
        ds <- Future.traverse(dirs)(f.loadDirectory)
        fs <- Future.traverse(files)(f.loadFile)
      yield
        ds.map(_.getClass) ++ fs.map(_.getClass)
    for
      f <- mixedFileSystem()
      root <- f.loadRoot()
      (sdPtr, odPtr) <- createDirectories(root)
      sd <- f.loadDirectory(sdPtr)
      od <- f.loadDirectory(odPtr)
      (ss, so) <- createFiles(sd)
      (os, oo) <- createFiles(od)
      here <- classes(f, List(sdPtr, odPtr), List(ss, so, os, oo))
      second <- SimpleFileSystem.load(client, "test-fs")
      there <- classes(second, List(sdPtr, odPtr), List(ss, so, os, oo))
    yield
      val expected = List(classOf[SimpleDirectory], classOf[OtherDirectory],
        classOf[SimpleFile], classOf[OtherFile], classOf[SimpleFile], classOf[OtherFile])
      here should be (expected)
      there should be (expected)

  atest("the content of a deleted inode is deleted by its own implementation"):
    def segment(f: FileSystem, ptr: FilePointer): Future[DataObjectPointer] =
      for
        (inode, _, _) <- f.readInode(ptr)
        tree <- client.read(inode.asInstanceOf[FileInode].contents.orootObject.get.asInstanceOf[KeyValueObjectPointer])
      yield
        DataObjectPointer(tree.contents.head._2.value.bytes)
    for
      f <- mixedFileSystem()
      root <- f.loadRoot()
      (sPtr, oPtr) <- createFiles(root)
      (sdPtr, odPtr) <- createDirectories(root)
      _ <- foreignWrite(f, sPtr, 0, "abc")
      _ <- foreignWrite(f, oPtr, 0, "abc")
      sSegment <- segment(f, sPtr)
      oSegment <- segment(f, oPtr)
      _ <- root.delete("s").flatten
      _ <- root.delete("o").flatten
      _ <- root.delete("sd").flatten
      _ <- root.delete("od").flatten
      _ <- waitForTransactionsToComplete()
      sSegmentAfter <- client.readOptional(sSegment)
      oSegmentAfter <- client.readOptional(oSegment)
    yield
      OtherFileImplementation.deleted.contains(oPtr.number) should be (true)
      OtherFileImplementation.deleted.contains(sPtr.number) should be (false)
      OtherDirectoryImplementation.deleted.contains(odPtr.number) should be (true)
      OtherDirectoryImplementation.deleted.contains(sdPtr.number) should be (false)
      sSegmentAfter should be (None)
      oSegmentAfter should be (None)

  atest("an inode whose UUID is not that of an implementation of its file type does not load"):
    // Not registered, an implementation of another file type, and no implementation at all
    val uuids = List(unregistered, SimpleImplementations.Symlink.typeUUID, SimpleFileRootManager.typeUUID)
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      a <- insertInode(root, "a", fileOf(uuids(0), root))
      b <- insertInode(root, "b", fileOf(uuids(1), root))
      c <- insertInode(root, "c", fileOf(uuids(2), root))
      ptrs = List(a, b, c)
      errs <- Future.traverse(ptrs)(ptr => f.loadFile(ptr.asInstanceOf[FilePointer]).failed)
    yield
      errs should be (ptrs.zip(uuids).map((ptr, uuid) => UnknownFileImplementation(ptr.number, uuid)))

  atest("the last link to an inode of unknown implementation cannot be removed, another one can"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      plainPtr <- root.createFile("plain", mode = 0, uid = 1, gid = 2)
      ptr <- insertInode(root, "u", fileOf(unregistered, root))
      _ <- root.insert("u2", ptr)
      _ <- root.delete("u2").flatten
      err <- root.delete("u").failed
      renameErr <- root.rename("plain", "u").failed
      u <- root.getEntry("u")
      u2 <- root.getEntry("u2")
      plain <- root.getEntry("plain")
      (inode, _, _) <- f.readInode(ptr)
    yield
      err shouldBe an [UnknownFileImplementation]
      renameErr shouldBe an [UnknownFileImplementation]
      u2 should be (None)
      u.map(_.number) should be (Some(ptr.number))
      plain.map(_.number) should be (Some(plainPtr.number))
      inode.links should be (1)

  atest("a directory of unknown implementation cannot be removed"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- insertInode(root, "d", DirectoryInode.init(unregistered, 0, 1, 2, Some(root.pointer), None,
        emptyDirectoryTree(f, root.pointer)))
      err <- root.delete("d").failed
      d <- root.getEntry("d")
      (inode, _, _) <- f.readInode(ptr)
    yield
      err shouldBe an [UnknownFileImplementation]
      d.map(_.number) should be (Some(ptr.number))
      inode.typeUUID should be (unregistered)

  atest("a file is opened with its own implementation's handle"):
    for
      f <- mixedFileSystem()
      root <- f.loadRoot()
      (sPtr, oPtr) <- createFiles(root)
      s <- f.loadFile(sPtr)
      o <- f.loadFile(oPtr)
    yield
      s.open().getClass should be (classOf[SimpleFileHandle])
      s.open().asInstanceOf[SimpleFileHandle].writeBufferSize should be (1024 * 1024)
      o.open().getClass should be (classOf[OtherHandle])
      o.open() should be theSameInstanceAs o.open()

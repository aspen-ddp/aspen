package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root, SinglePoolNodeAllocator, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{IntegerKeyOrdering, KeyOrdering, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The default implementation of every file type */
object SimpleImplementations:

  object RegularFile extends RegularFileImplementation:
    val typeUUID: UUID = UUID.fromString("74351f38-444d-4277-aea1-3244d6bfb1d0")

    def load(fs: FileSystem, pointer: FilePointer, inode: FileInode, revision: ObjectRevision): Future[File] =
      given ExecutionContext = fs.executionContext
      fs.dataIDA(inode.dataAllocator).map: ida =>
        new SimpleFile(pointer, revision, inode, fs, ida)

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FileInode] =
      given ExecutionContext = fs.executionContext
      for
        settings <- fs.effectiveSettings(parent)
        dataAllocator = settings.dataAllocator.value
        treeAllocator <- fs.allocator(settings.directoryAllocator.value)
        root = newTree(fs.client, treeAllocator, IntegerKeyOrdering, SinglePoolNodeAllocator.DefaultMaxNodeSize)
        segmentSize <- fs.segmentSizeFor(dataAllocator)
      yield
        FileInode.init(typeUUID, mode, uid, gid, root, dataAllocator, segmentSize)

    /** Enrolls the task that deletes the content tree */
    override def prepareContentDeletion(fs: FileSystem, inode: FileInode)
                                       (using tx: Transaction): Future[Future[Unit]] =
      given ExecutionContext = fs.executionContext
      if inode.contents.orootObject.isDefined then
        SimpleFileContent.DeleteFileContentTask.prepareTask(fs, inode.contents)
      else
        Future.successful(Future.unit)

  object Directory extends DirectoryImplementation:
    val typeUUID: UUID = UUID.fromString("dc5f19da-5eea-492d-a5da-59e469abbb98")

    def load(fs: FileSystem, pointer: DirectoryPointer, inode: DirectoryInode,
             revision: ObjectRevision): Future[Directory] =
      Future.successful(new SimpleDirectory(pointer, revision, inode, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[DirectoryInode] =
      given ExecutionContext = fs.executionContext
      for
        settings <- fs.effectiveSettings(parent)
        treeAllocator <- fs.allocator(settings.directoryAllocator.value)
        root = newTree(fs.client, treeAllocator, DirectoryKey.ordering, FileSystem.NamespaceNodeSize)
      yield
        DirectoryInode.init(typeUUID, mode, uid, gid, Some(parent), None, root)

    /** Enrolls the task that deletes the content tree */
    override def prepareContentDeletion(fs: FileSystem, inode: DirectoryInode)
                                       (using tx: Transaction): Future[Future[Unit]] =
      given ExecutionContext = fs.executionContext
      if inode.contents.orootObject.isDefined then
        SimpleDirectory.DeleteDirectoryContentTask.prepareTask(fs, inode.contents)
      else
        Future.successful(Future.unit)

  object Symlink extends SymlinkImplementation:
    val typeUUID: UUID = UUID.fromString("9739e8ec-9937-4b50-921b-0895ef6d5624")

    def load(fs: FileSystem, pointer: SymlinkPointer, inode: SymlinkInode, revision: ObjectRevision): Future[Symlink] =
      Future.successful(new SimpleSymlink(pointer, inode, revision, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, link: String):
      Future[SymlinkInode] =
      Future.successful(SymlinkInode.init(typeUUID, mode, uid, gid, link))

  object UnixSocket extends UnixSocketImplementation:
    val typeUUID: UUID = UUID.fromString("61bd98d9-dd1b-4bd5-b673-cfb856987b45")

    def load(fs: FileSystem, pointer: UnixSocketPointer, inode: UnixSocketInode,
             revision: ObjectRevision): Future[UnixSocket] =
      Future.successful(new SimpleUnixSocket(pointer, inode, revision, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[UnixSocketInode] =
      Future.successful(UnixSocketInode.init(typeUUID, mode, uid, gid))

  object FIFO extends FIFOImplementation:
    val typeUUID: UUID = UUID.fromString("0f02b3ce-9d75-4d54-adac-7389382380d8")

    def load(fs: FileSystem, pointer: FIFOPointer, inode: FIFOInode, revision: ObjectRevision): Future[FIFO] =
      Future.successful(new SimpleFIFO(pointer, inode, revision, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FIFOInode] =
      Future.successful(FIFOInode.init(typeUUID, mode, uid, gid))

  object CharacterDevice extends CharacterDeviceImplementation:
    val typeUUID: UUID = UUID.fromString("28805152-4023-4e1a-80cf-b2012d9cf7ef")

    def load(fs: FileSystem, pointer: CharacterDevicePointer, inode: CharacterDeviceInode,
             revision: ObjectRevision): Future[CharacterDevice] =
      Future.successful(new SimpleCharacterDevice(pointer, inode, revision, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, rdev: Int):
      Future[CharacterDeviceInode] =
      Future.successful(CharacterDeviceInode.init(typeUUID, mode, uid, gid, rdev))

  object BlockDevice extends BlockDeviceImplementation:
    val typeUUID: UUID = UUID.fromString("a492d241-310f-4bf2-b66e-31735b112c66")

    def load(fs: FileSystem, pointer: BlockDevicePointer, inode: BlockDeviceInode,
             revision: ObjectRevision): Future[BlockDevice] =
      Future.successful(new SimpleBlockDevice(pointer, inode, revision, fs))

    def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, rdev: Int):
      Future[BlockDeviceInode] =
      Future.successful(BlockDeviceInode.init(typeUUID, mode, uid, gid, rdev))

  val all: List[FileImplementation[?, ?, ?]] =
    List(RegularFile, Directory, Symlink, UnixSocket, FIFO, CharacterDevice, BlockDevice)

  def of(fileType: FileType.Value): FileImplementation[?, ?, ?] = all.find(_.fileType == fileType).get

  /** An empty tree with all its nodes from `allocator`, of `preferredNodeSize`, or the allocator's limit when that is
    * smaller. Allocates nothing: the first entry does
    */
  def newTree(client: AspenClient, allocator: ObjectAllocator, ordering: KeyOrdering, preferredNodeSize: Int): Root =
    val nodeSize = NodeAllocator.fittingNodeSize(preferredNodeSize,
      NodeAllocator.nodeSizeLimit(allocator, TreeKind.KeyValueObjects))
    Root(0, ordering, None, new NodeAllocator(client, List(allocator.allocatorId -> nodeSize)))

package io.github.aspen_ddp.aspen.amoebafs

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, IntegerKeyOrdering, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.util.UUID

class InodeSuite extends AnyFunSuite with Matchers:

  private val typeUUID = new UUID(-9, 10)
  private val poolId = PoolId(new UUID(1, 2))
  private val kvPointer = KeyValueObjectPointer(ObjectId(new UUID(-3, 4)), poolId, Array[Byte](5, 6))
  private val parent = new DirectoryPointer(Long.MinValue, DataObjectPointer(ObjectId(new UUID(7, -8)), poolId))
  private val allocator = new NodeAllocator(null, Seq((PoolObjectAllocatorId(poolId), 4096)))
  private val emptyRoot = Root(0, IntegerKeyOrdering, None, allocator)
  private val dataAllocator = GroupObjectAllocatorId(AllocationGroupId(new UUID(11, -12)))
  private val fullRoot = Root(3, IntegerKeyOrdering, Some(kvPointer), allocator)

  private val ctime = Timespec(-1, 999_999_999)
  private val mtime = Timespec(Long.MaxValue, 0)
  private val atime = Timespec(Long.MinValue, 1)

  // uid -2 is nobody, 4294967294 unsigned
  private def file(root: Root = fullRoot, xattrs: Option[KeyValueObjectPointer] = Some(kvPointer)): FileInode =
    new FileInode(typeUUID, Long.MinValue, FileMode.S_IFREG | 0xfff, -2, Int.MinValue, Int.MaxValue, ctime, mtime,
      atime, xattrs, Long.MaxValue, Long.MinValue, -1, root, dataAllocator, 12345)

  private val settings = DirectorySettings(
    inodeAllocator = Some(PoolObjectAllocatorId(PoolId(new UUID(13, -14)))),
    directoryAllocator = Some(GroupObjectAllocatorId(AllocationGroupId(new UUID(-15, 16)))),
    dataAllocator = Some(PoolObjectAllocatorId(PoolId(new UUID(17, 18)))),
    fileImplementation = Some(new UUID(-19, 20)),
    directoryImplementation = Some(new UUID(21, -22)))

  private def directory(oparent: Option[DirectoryPointer], root: Root,
                        settings: DirectorySettings = DirectorySettings()): DirectoryInode =
    new DirectoryInode(typeUUID, -1, FileMode.S_IFDIR | 0x1ed, 0, 0, 1, ctime, mtime, atime, None, oparent, root,
      settings)

  private def symlink(target: Array[Byte]): SymlinkInode =
    new SymlinkInode(typeUUID, 1, FileMode.S_IFLNK, 1, 2, 1, ctime, mtime, atime, None, target)

  private val inodes: Seq[Inode] = Seq(
    file(), file(emptyRoot, None),
    directory(Some(parent), fullRoot), directory(None, emptyRoot), directory(Some(parent), fullRoot, settings),
    symlink("target".getBytes), symlink(Array[Byte](-1, 0, -128)), symlink(Array.emptyByteArray),
    UnixSocketInode.init(typeUUID, 0x1ff, 1, 2),
    FIFOInode.init(typeUUID, 0, 0, 0),
    CharacterDeviceInode.init(typeUUID, 0x1b6, 1, 2, -1),
    BlockDeviceInode.init(typeUUID, 0x1b6, 1, 2, 0x801))

  private def typeFields(inode: Inode): Any = inode match
    case f: FileInode => (f.size, f.version, f.lastStep, f.contents.encode().toSeq, f.dataAllocator, f.segmentSize)
    case d: DirectoryInode => (d.oparent.map(_.toArray.toSeq), d.contents.encode().toSeq, d.settings)
    case s: SymlinkInode => s.content.toSeq
    case c: CharacterDeviceInode => c.rdev
    case b: BlockDeviceInode => b.rdev
    case _: UnixSocketInode | _: FIFOInode => ()

  private def fields(i: Inode): Any =
    (i.getClass, i.typeUUID, i.inodeNumber, i.mode, i.uid, i.gid, i.links, i.ctime, i.mtime, i.atime, i.oxattrs,
      typeFields(i))

  private def decode(m: codec.Inode): Inode = Inode(null, DataBuffer(m.toByteArray))

  test("every inode type survives a round trip"):
    for inode <- inodes do
      fields(Inode(null, inode.toDataBuffer)) should be (fields(inode))

  test("an inode is decoded from the position of its buffer"):
    val bytes = file().toArray
    val bb = ByteBuffer.wrap(Array[Byte](9, 9, 9) ++ bytes ++ Array[Byte](9))
    bb.position(3).limit(3 + bytes.length)
    fields(Inode(null, DataBuffer(bb))) should be (fields(file()))

  test("decoding as a specific type returns that type and rejects every other"):
    fields(FileInode(null, file().toDataBuffer)) should be (fields(file()))
    val dir = directory(Some(parent), fullRoot)
    fields(DirectoryInode(null, dir.toDataBuffer)) should be (fields(dir))
    an [Exception] should be thrownBy FileInode(null, dir.toDataBuffer)
    an [Exception] should be thrownBy DirectoryInode(null, file().toDataBuffer)

  test("an inode cut short anywhere is rejected"):
    for
      inode <- inodes
      bytes = inode.toArray
      length <- bytes.indices
    do
      withClue(s"${inode.fileType}, $length of ${bytes.length} bytes: "):
        an [Exception] should be thrownBy Inode(null, DataBuffer(bytes.take(length)))

  test("the old format, which began with a zero byte, is rejected"):
    an [Exception] should be thrownBy Inode(null, DataBuffer(Array[Byte](0) ++ file().toArray))

  test("a missing required part is rejected"):
    val f = codec.Inode.parseFrom(file().toArray)
    val d = codec.Inode.parseFrom(directory(None, emptyRoot).toArray)
    an [Exception] should be thrownBy decode(f.clearCtime)
    an [Exception] should be thrownBy decode(f.clearMtime)
    an [Exception] should be thrownBy decode(f.clearAtime)
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.EMPTY))
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.copyFrom(new Array[Byte](15))))
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.copyFrom(new Array[Byte](17))))
    an [Exception] should be thrownBy decode(f.withContent(codec.Inode.Content.Empty))
    an [Exception] should be thrownBy decode(f.withFile(f.getFile.withRoot(ByteString.EMPTY)))
    an [Exception] should be thrownBy decode(d.withDirectory(d.getDirectory.withRoot(ByteString.EMPTY)))

  test("a file without a valid data allocator and segment size is rejected"):
    def broken(f: codec.FileContent => codec.FileContent) =
      val m = codec.Inode.parseFrom(file().toArray)
      m.copy(content = codec.Inode.Content.File(f(m.content.file.get)))
    an [Exception] should be thrownBy decode(broken(_.copy(dataAllocator = ByteString.EMPTY)))
    an [Exception] should be thrownBy decode(broken(_.copy(dataAllocator = ByteString.copyFrom(new Array[Byte](16)))))
    an [Exception] should be thrownBy decode(broken(_.copy(segmentSize = 0)))
    an [Exception] should be thrownBy decode(broken(_.copy(segmentSize = -1)))

  test("every update of a file keeps its data allocator and segment size"):
    val updated = Seq(
      file().setContentTree(emptyRoot),
      file().updateContent(9, ContentChange(), complete = true),
      file().updateContent(9, ContentChange(), complete = false),
      file().update(mode = Some(0x1ff | FileMode.S_IFREG), links = Some(2), inodeNumber = Some(5)))
    for case inode: FileInode <- updated do
      inode.dataAllocator should be (dataAllocator)
      inode.segmentSize should be (12345)

  test("each setting of a directory survives a round trip on its own"):
    val single = Seq(
      DirectorySettings(inodeAllocator = settings.inodeAllocator),
      DirectorySettings(directoryAllocator = settings.directoryAllocator),
      DirectorySettings(dataAllocator = settings.dataAllocator),
      DirectorySettings(fileImplementation = settings.fileImplementation),
      DirectorySettings(directoryImplementation = settings.directoryImplementation))
    for s <- single do
      DirectoryInode(null, directory(None, emptyRoot, s).toDataBuffer).settings should be (s)

  test("every other update of a directory keeps its settings"):
    val dir = directory(Some(parent), fullRoot, settings)
    val updated = Seq(
      dir.setParentDirectory(None),
      dir.setContentTree(emptyRoot),
      dir.update(mode = Some(0x1ff | FileMode.S_IFDIR), uid = Some(2), inodeNumber = Some(5)))
    for case inode: DirectoryInode <- updated do
      inode.settings should be (settings)

  test("setting a directory's settings changes nothing else"):
    val dir = directory(Some(parent), fullRoot)
    fields(dir.setSettings(settings)) should be (fields(directory(Some(parent), fullRoot, settings)))
    fields(dir.setSettings(settings).setSettings(DirectorySettings())) should be (fields(dir))

  test("a directory setting of the wrong length is rejected"):
    val m = codec.Inode.parseFrom(directory(None, emptyRoot, settings).toArray)
    def rejects(length: Int)(set: (codec.DirectoryContent, ByteString) => codec.DirectoryContent): Unit =
      withClue(s"$length bytes: "):
        val bytes = ByteString.copyFrom(new Array[Byte](length))
        an [Exception] should be thrownBy decode(m.withDirectory(set(m.getDirectory, bytes)))
    for length <- Seq(0, 16, 18) do
      rejects(length)(_.withInodeAllocator(_))
      rejects(length)(_.withDirectoryAllocator(_))
      rejects(length)(_.withDataAllocator(_))
    for length <- Seq(0, 15, 17) do
      rejects(length)(_.withFileImplementation(_))
      rejects(length)(_.withDirectoryImplementation(_))

  test("content that does not match the mode's file type is rejected"):
    val messages = inodes.map(i => codec.Inode.parseFrom(i.toArray))
    for
      m <- messages
      other <- messages
      if FileType.fromMode(m.mode) != FileType.fromMode(other.mode)
    do
      an [Exception] should be thrownBy decode(m.withMode(other.mode))
    an [Exception] should be thrownBy decode(messages.head.withMode(0))

  test("every update keeps the implementation"):
    val dir = directory(Some(parent), fullRoot)
    val updated = inodes.map(_.update(mode = Some(0x1ff | FileMode.S_IFREG), links = Some(2), inodeNumber = Some(5))) ++
      Seq(
        dir.setParentDirectory(None), dir.setContentTree(emptyRoot),
        file().setContentTree(emptyRoot), file().updateContent(9, ContentChange(), complete = true),
        symlink(Array[Byte](1)).setContents(Array[Byte](2)),
        CharacterDeviceInode.init(typeUUID, 0, 1, 2, 3).setDeviceType(4),
        BlockDeviceInode.init(typeUUID, 0, 1, 2, 3).setDeviceType(4))
    for inode <- updated do
      inode.typeUUID should be (typeUUID)

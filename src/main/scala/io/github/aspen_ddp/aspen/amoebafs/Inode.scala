package io.github.aspen_ddp.aspen.amoebafs

import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.ThreadLocalRandom

import com.google.protobuf.{ByteString, CodedInputStream, InvalidProtocolBufferException}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocatorId}
import io.github.aspen_ddp.aspen.client.tkvl.Root
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import scribe.Logging

object Inode:

  /** Decodes an inode. Fails if a part of it is missing, which Protocol Buffers would replace with a default, or if its
    * content is not that of its mode's file type.
    */
  def apply(client: AspenClient, content: DataBuffer): Inode =
    import codec.Inode.Content

    val m = codec.Inode.parseFrom(CodedInputStream.newInstance(content.asReadOnlyBuffer()))

    val typeUUID = decodeTypeUUID(m.typeUuid)
    val ctime = decodeTime("ctime", m.ctime)
    val mtime = decodeTime("mtime", m.mtime)
    val atime = decodeTime("atime", m.atime)
    val oxattrs = m.xattrs.map(p => KeyValueObjectPointer(p.toByteArray))

    val (contentType, inode) = m.content match
      case Content.File(c) =>
        (FileType.File, new FileInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime, mtime, atime,
          oxattrs, c.size, c.version, c.lastStep, Root(client, c.root.toByteArray),
          ObjectAllocatorId(c.dataAllocator.toByteArray), decodeSegmentSize(c.segmentSize)))

      case Content.Directory(c) =>
        val oparent = c.parent.map(p => InodePointer(p.toByteArray).asInstanceOf[DirectoryPointer])
        (FileType.Directory, new DirectoryInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime, mtime,
          atime, oxattrs, oparent, Root(client, c.root.toByteArray), decodeSettings(c)))

      case Content.Symlink(c) =>
        (FileType.Symlink, new SymlinkInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime, mtime,
          atime, oxattrs, c.target.toByteArray))

      case Content.UnixSocket(_) =>
        (FileType.UnixSocket, new UnixSocketInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime, mtime,
          atime, oxattrs))

      case Content.CharacterDevice(c) =>
        (FileType.CharacterDevice, new CharacterDeviceInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links,
          ctime, mtime, atime, oxattrs, c.rdev))

      case Content.BlockDevice(c) =>
        (FileType.BlockDevice, new BlockDeviceInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime,
          mtime, atime, oxattrs, c.rdev))

      case Content.Fifo(_) =>
        (FileType.FIFO, new FIFOInode(typeUUID, m.inodeNumber, m.mode, m.uid, m.gid, m.links, ctime, mtime, atime,
          oxattrs))

      case Content.Empty =>
        throw new InvalidProtocolBufferException("Inode has no content")

    if inode.fileType != contentType then
      throw wrongType(inode.fileType, contentType)

    inode

  private[amoebafs] def wrongType(expected: FileType.Value, actual: FileType.Value): InvalidProtocolBufferException =
    new InvalidProtocolBufferException(s"Expected the inode of a $expected, found that of a $actual")

  private def decodeTypeUUID(bytes: ByteString): UUID =
    if bytes.size != 16 then
      throw new InvalidProtocolBufferException(s"Inode has a type UUID of ${bytes.size} bytes")
    byte2uuid(bytes.toByteArray)

  private def decodeSettings(c: codec.DirectoryContent): DirectorySettings =
    DirectorySettings(
      inodeAllocator = c.inodeAllocator.map(b => ObjectAllocatorId(b.toByteArray)),
      directoryAllocator = c.directoryAllocator.map(b => ObjectAllocatorId(b.toByteArray)),
      dataAllocator = c.dataAllocator.map(b => ObjectAllocatorId(b.toByteArray)),
      fileImplementation = c.fileImplementation.map(decodeTypeUUID),
      directoryImplementation = c.directoryImplementation.map(decodeTypeUUID))

  private def decodeSegmentSize(size: Int): Int =
    if size <= 0 then
      throw new InvalidProtocolBufferException(s"Inode has a segment size of $size")
    size

  private def decodeTime(name: String, otime: Option[codec.Timespec]): Timespec = otime match
    case Some(t) => Timespec(t.seconds, t.nanoseconds)
    case None => throw new InvalidProtocolBufferException(s"Inode has no $name")

  private def encodeTime(t: Timespec): Option[codec.Timespec] = Some(codec.Timespec(t.seconds, t.nanoseconds))

/** @param typeUUID the FileImplementation of the inode, which no update here changes */
sealed abstract class Inode(val typeUUID: UUID,
                            val inodeNumber: Long,
                            val mode: Int,
                            val uid: Int,
                            val gid: Int,
                            val links: Int,
                            val ctime: Timespec,
                            val mtime: Timespec,
                            val atime: Timespec,
                            val oxattrs: Option[KeyValueObjectPointer]
                           ) {

  def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None, links: Option[Int] = None,
             ctime: Option[Timespec] = None, mtime: Option[Timespec] = None, atime: Option[Timespec] = None,
             oxattrs: Option[Option[KeyValueObjectPointer]] = None, inodeNumber: Option[Long] = None): Inode

  def fileType: FileType.Value = FileType.fromMode(mode)

  /** The part of the encoded inode that is specific to its file type */
  protected def encodedContent: codec.Inode.Content

  final def toArray: Array[Byte] =
    codec.Inode(
      inodeNumber = inodeNumber,
      mode = mode,
      uid = uid,
      gid = gid,
      links = links,
      ctime = Inode.encodeTime(ctime),
      mtime = Inode.encodeTime(mtime),
      atime = Inode.encodeTime(atime),
      xattrs = oxattrs.map(p => ByteString.copyFrom(p.toArray)),
      typeUuid = ByteString.copyFrom(uuid2byte(typeUUID)),
      content = encodedContent
    ).toByteArray

  def toDataBuffer: DataBuffer = DataBuffer(toArray)
}

object DirectoryInode {

  /** A directory's link count is always 1, as on btrfs: subdirectories add nothing to their parent's count (their
    * ".." entries are not counted), nothing hard-links a directory (HardLinkToDirectory), and a move keeps the
    * inode's links. rmdir relies on it: removing the entry deletes the directory in the same transaction. NFS clients,
    * GNU find and ls read nlink 1 on a directory as "unknown subdirectory count".
    */
  def init(typeUUID: UUID, mode: Int, uid: Int,
           gid: Int,
           parentDirectory: Option[DirectoryPointer],
           oinodeNumber: Option[Long],
           contents: Root,
           settings: DirectorySettings = DirectorySettings()): DirectoryInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.Directory)
    new DirectoryInode(typeUUID, oinodeNumber.getOrElse(0), correctedMode, uid, gid, 1, now, now, now, None,
      parentDirectory, contents, settings)
  }

  def apply(client: AspenClient, content: DataBuffer): DirectoryInode = Inode(client, content) match
    case inode: DirectoryInode => inode
    case other => throw Inode.wrongType(FileType.Directory, other.fileType)
}

/** @param settings what the directory itself sets for what is created in and below it. They do not apply to
  *                 the directory's own inode and tree
  */
class DirectoryInode(typeUUID: UUID,
                     inodeNumber: Long,
                     mode: Int,
                     uid: Int,
                     gid: Int,
                     links: Int,
                     ctime: Timespec,
                     mtime: Timespec,
                     atime: Timespec,
                     oxattrs: Option[KeyValueObjectPointer],
                     val oparent: Option[DirectoryPointer],
                     val contents: Root,
                     val settings: DirectorySettings = DirectorySettings()) extends Inode(typeUUID, inodeNumber,
  mode, uid, gid, links, ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new DirectoryInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode),
      uid.getOrElse(this.uid), gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs), this.oparent, this.contents, settings)
  }

  def setParentDirectory(newParent: Option[DirectoryPointer]): DirectoryInode = {
    new DirectoryInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, newParent, contents,
      settings)
  }

  def setContentTree(newContents: Root): DirectoryInode = {
    new DirectoryInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, oparent, newContents,
      settings)
  }

  def setSettings(newSettings: DirectorySettings): DirectoryInode =
    new DirectoryInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, oparent, contents,
      newSettings)

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.Directory(codec.DirectoryContent(
      parent = oparent.map(p => ByteString.copyFrom(p.toArray)),
      root = ByteString.copyFrom(contents.encode()),
      inodeAllocator = settings.inodeAllocator.map(a => ByteString.copyFrom(a.toArray)),
      directoryAllocator = settings.directoryAllocator.map(a => ByteString.copyFrom(a.toArray)),
      dataAllocator = settings.dataAllocator.map(a => ByteString.copyFrom(a.toArray)),
      fileImplementation = settings.fileImplementation.map(u => ByteString.copyFrom(uuid2byte(u))),
      directoryImplementation = settings.directoryImplementation.map(u => ByteString.copyFrom(uuid2byte(u)))))
}

object FileInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int, contents: Root, dataAllocator: ObjectAllocatorId,
           segmentSize: Int): FileInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.File)
    new FileInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None, 0, newStep(), 0, contents,
      dataAllocator, segmentSize)
  }

  def apply(client: AspenClient, content: DataBuffer): FileInode = Inode(client, content) match
    case inode: FileInode => inode
    case other => throw Inode.wrongType(FileType.File, other.fileType)

  private[amoebafs] def newStep(): Long = ThreadLocalRandom.current().nextLong()
}

/** @param version the file's NFS change attribute. Every change of the file adds a random step to it, so that it has
  *                a different value for every different history of the file. A content change is given its step when
  *                it is accepted (ContentChange), and the attribute has moved by then: applying the change must not move it
  *                again. The inode's revision would, and so cannot serve
  * @param lastStep the step of the last content change, which tells whether the version includes a change
  * @param dataAllocator allocates the file's segments, all of one IDA. No update here changes it
  * @param segmentSize the part of the file each segment covers. The content tree's keys are multiples of it, so no
  *                    update here changes it
  */
class FileInode(typeUUID: UUID,
                inodeNumber: Long,
                mode: Int,
                uid: Int,
                gid: Int,
                links: Int,
                ctime: Timespec,
                mtime: Timespec,
                atime: Timespec,
                oxattrs: Option[KeyValueObjectPointer],
                val size: Long,
                val version: Long,
                val lastStep: Long,
                val contents: Root,
                val dataAllocator: ObjectAllocatorId,
                val segmentSize: Int) extends Inode(typeUUID, inodeNumber, mode, uid, gid, links,
  ctime, mtime, atime, oxattrs) with Logging {

  //logger.info(s"Created FileInode with ocontents ${ocontents.map(dp => dp.uuid)}")

  /** Not a change of the file itself, so the version stays */
  def setContentTree(newContents: Root): FileInode =
    new FileInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, size, version, lastStep,
      newContents, dataAllocator, segmentSize)

  /** Applies a content change (write, truncate), or the next part of one that is not `complete` with it. It updates both
    * the mtime and the ctime. It may be applied after a later change of the attributes, whose ctime stays. Applied again,
    * after an outcome that was unknown, it does not move the version again
    */
  def updateContent(newSize: Long, change: ContentChange, complete: Boolean): FileInode =
    val step = if complete then change.step else change.partStep
    val newVersion = if step == lastStep then version else version + step
    new FileInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime.max(change.time), change.time, atime, oxattrs,
      newSize, newVersion, step, contents, dataAllocator, segmentSize)

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new FileInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode), uid.getOrElse(this.uid),
      gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs), size,
      version + FileInode.newStep(), lastStep, contents, dataAllocator, segmentSize)
  }

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.File(codec.FileContent(size, version, lastStep, ByteString.copyFrom(contents.encode()),
      ByteString.copyFrom(dataAllocator.toArray), segmentSize))
}

object SymlinkInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int, content: String): SymlinkInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.Symlink)
    new SymlinkInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None,
      content.getBytes(StandardCharsets.UTF_8))
  }
}

class SymlinkInode(typeUUID: UUID,
                   inodeNumber: Long,
                   mode: Int,
                   uid: Int,
                   gid: Int,
                   links: Int,
                   ctime: Timespec,
                   mtime: Timespec,
                   atime: Timespec,
                   oxattrs: Option[KeyValueObjectPointer],
                   val content: Array[Byte]) extends Inode(typeUUID, inodeNumber, mode, uid, gid, links,
  ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new SymlinkInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode),
      uid.getOrElse(this.uid), gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime), atime.getOrElse(this.atime),
      oxattrs.getOrElse(this.oxattrs), content)
  }

  def setContents(newContents: Array[Byte]): SymlinkInode = {
    new SymlinkInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, newContents)
  }

  def size: Int = content.length

  def asString: String = new String(content, StandardCharsets.UTF_8)

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.Symlink(codec.SymlinkContent(ByteString.copyFrom(content)))
}


object UnixSocketInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int): UnixSocketInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.UnixSocket)
    new UnixSocketInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None)
  }
}

class UnixSocketInode(typeUUID: UUID,
                      inodeNumber: Long,
                      mode: Int,
                      uid: Int,
                      gid: Int,
                      links: Int,
                      ctime: Timespec,
                      mtime: Timespec,
                      atime: Timespec,
                      oxattrs: Option[KeyValueObjectPointer]) extends Inode(typeUUID, inodeNumber, mode, uid, gid,
  links, ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new UnixSocketInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode),
      uid.getOrElse(this.uid), gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs))
  }

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.UnixSocket(codec.UnixSocketContent())
}


object FIFOInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int): FIFOInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.FIFO)
    new FIFOInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None)
  }
}

class FIFOInode(typeUUID: UUID,
                inodeNumber: Long,
                mode: Int,
                uid: Int,
                gid: Int,
                links: Int,
                ctime: Timespec,
                mtime: Timespec,
                atime: Timespec,
                oxattrs: Option[KeyValueObjectPointer]) extends Inode(typeUUID, inodeNumber, mode, uid, gid, links,
  ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new FIFOInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode), uid.getOrElse(this.uid),
      gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs))
  }

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.Fifo(codec.FIFOContent())
}

object CharacterDeviceInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int, rdev: Int): CharacterDeviceInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.CharacterDevice)
    new CharacterDeviceInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None, rdev)
  }
}

class CharacterDeviceInode(typeUUID: UUID,
                           inodeNumber: Long,
                           mode: Int,
                           uid: Int,
                           gid: Int,
                           links: Int,
                           ctime: Timespec,
                           mtime: Timespec,
                           atime: Timespec,
                           oxattrs: Option[KeyValueObjectPointer],
                           val rdev: Int) extends Inode(typeUUID, inodeNumber, mode, uid, gid, links,
  ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new CharacterDeviceInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode),
      uid.getOrElse(this.uid), gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs), rdev)
  }

  def setDeviceType(newrdev: Int): CharacterDeviceInode = {
    new CharacterDeviceInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, newrdev)
  }

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.CharacterDevice(codec.DeviceContent(rdev))
}


object BlockDeviceInode {

  def init(typeUUID: UUID, mode: Int, uid: Int, gid: Int, rdev: Int): BlockDeviceInode = {
    val now = Timespec.now
    val correctedMode = FileType.ensureModeFileType(mode, FileType.BlockDevice)
    new BlockDeviceInode(typeUUID, 0, correctedMode, uid, gid, 1, now, now, now, None, rdev)
  }
}

class BlockDeviceInode(typeUUID: UUID,
                       inodeNumber: Long,
                       mode: Int,
                       uid: Int,
                       gid: Int,
                       links: Int,
                       ctime: Timespec,
                       mtime: Timespec,
                       atime: Timespec,
                       oxattrs: Option[KeyValueObjectPointer],
                       val rdev: Int) extends Inode(typeUUID, inodeNumber, mode, uid, gid, links,
  ctime, mtime, atime, oxattrs) {

  override def update(mode: Option[Int] = None, uid: Option[Int] = None, gid: Option[Int] = None,
                      links: Option[Int] = None, ctime: Option[Timespec] = None, mtime: Option[Timespec] = None,
                      atime: Option[Timespec] = None, oxattrs: Option[Option[KeyValueObjectPointer]] = None,
                      inodeNumber: Option[Long] = None): Inode = {
    new BlockDeviceInode(typeUUID, inodeNumber.getOrElse(this.inodeNumber), mode.getOrElse(this.mode),
      uid.getOrElse(this.uid), gid.getOrElse(this.gid),
      links.getOrElse(this.links), ctime.getOrElse(this.ctime), mtime.getOrElse(this.mtime),
      atime.getOrElse(this.atime), oxattrs.getOrElse(this.oxattrs), rdev)
  }

  def setDeviceType(newrdev: Int): BlockDeviceInode = {
    new BlockDeviceInode(typeUUID, inodeNumber, mode, uid, gid, links, ctime, mtime, atime, oxattrs, newrdev)
  }

  override protected def encodedContent: codec.Inode.Content =
    codec.Inode.Content.BlockDevice(codec.DeviceContent(rdev))
}

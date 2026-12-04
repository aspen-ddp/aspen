package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.client.{RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import scala.concurrent.Future

/** An implementation of one file type. Each inode holds the `typeUUID` of its own, so a filesystem can mix several.
  * Every server of a filesystem must have an implementation registered before any creates inodes with it.
  *
  * Extended through the trait of its file type, which also has a `createInode`: it yields the initial inode of a new
  * file in the directory `parent`. The inode holds this `typeUUID` and is numbered when it is allocated. Its content
  * goes to the allocators that `FileSystem.effectiveSettings` yields for `parent`.
  */
sealed trait FileImplementation[P <: InodePointer, I <: Inode, F <: BaseFile] extends RegisteredTypeFactory:
  val fileType: FileType.Value

  /** The live object of an inode that was read */
  def load(fs: FileSystem, pointer: P, inode: I, revision: ObjectRevision): Future[F]

  /** Stages the deletion of the content `inode` owns, in the transaction that deletes the inode. The outer future
    * completes once staged, the inner one when the content is freed in this process
    */
  def prepareContentDeletion(fs: FileSystem, inode: I)(using tx: Transaction): Future[Future[Unit]] =
    Future.successful(Future.unit)

trait RegularFileImplementation extends FileImplementation[FilePointer, FileInode, File]:
  final val fileType: FileType.Value = FileType.File
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FileInode]

trait DirectoryImplementation extends FileImplementation[DirectoryPointer, DirectoryInode, Directory]:
  final val fileType: FileType.Value = FileType.Directory
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[DirectoryInode]

trait SymlinkImplementation extends FileImplementation[SymlinkPointer, SymlinkInode, Symlink]:
  final val fileType: FileType.Value = FileType.Symlink
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, link: String):
    Future[SymlinkInode]

trait UnixSocketImplementation extends FileImplementation[UnixSocketPointer, UnixSocketInode, UnixSocket]:
  final val fileType: FileType.Value = FileType.UnixSocket
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[UnixSocketInode]

trait FIFOImplementation extends FileImplementation[FIFOPointer, FIFOInode, FIFO]:
  final val fileType: FileType.Value = FileType.FIFO
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FIFOInode]

trait CharacterDeviceImplementation
  extends FileImplementation[CharacterDevicePointer, CharacterDeviceInode, CharacterDevice]:
  final val fileType: FileType.Value = FileType.CharacterDevice
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, rdev: Int):
    Future[CharacterDeviceInode]

trait BlockDeviceImplementation extends FileImplementation[BlockDevicePointer, BlockDeviceInode, BlockDevice]:
  final val fileType: FileType.Value = FileType.BlockDevice
  def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int, rdev: Int):
    Future[BlockDeviceInode]

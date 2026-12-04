package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import scala.concurrent.Future

trait BaseFile {
  val pointer: InodePointer
  val fs: FileSystem

  def inode: Inode
  def revision: ObjectRevision

  /** The cached inode and its revision, read together. Pair an inode with a revision only through this */
  def inodeState: (Inode, ObjectRevision)

  def inodeNumber: Long = pointer.number

  def refresh(): Future[Unit]

  /** Caches `newInode`, written at `newRevision` by a transaction that has committed and required the inode at
    * `requiredRevision`, unless the cached inode is no longer at that revision: a refresh has then already read this
    * change, or a later one that it must not replace. True if cached.
    */
  private[amoebafs] def installCommitted(requiredRevision: ObjectRevision, newInode: Inode, newRevision: ObjectRevision): Boolean

  /** Holds up this object's operations. Completes once those queued before have finished. Those queued after wait
    * until `until` completes, so it must always complete, and not wait for an operation of this file.
    */
  private[amoebafs] def holdOperations(until: Future[Unit]): Future[Unit]

  def mode: Int
  def uid: Int
  def gid: Int
  def ctime: Timespec
  def mtime: Timespec
  def atime: Timespec
  /** Always 1 for a directory (see DirectoryInode.init) */
  def links: Int

  def setMode(newMode: Int): Future[Unit]

  def setUID(uid: Int): Future[Unit]

  def setGID(gid: Int): Future[Unit]

  def setCtime(ts: Timespec): Future[Unit]

  def setMtime(ts: Timespec): Future[Unit]

  def setAtime(ts: Timespec): Future[Unit]

  def flush(): Future[Unit]

  /** Applies every given attribute in one transaction. rdev may be given only for a block or character device. */
  def setattr(attrs: SetAttributes): Future[Unit]
}

/** The attributes one setattr changes; None leaves an attribute as it is. Only the permission bits of mode are set:
  * the file type never changes.
  */
case class SetAttributes(uid: Option[Int] = None,
                         gid: Option[Int] = None,
                         mode: Option[Int] = None,
                         rdev: Option[Int] = None,
                         atime: Option[Timespec] = None,
                         mtime: Option[Timespec] = None,
                         ctime: Option[Timespec] = None):
  def isEmpty: Boolean = this == SetAttributes()


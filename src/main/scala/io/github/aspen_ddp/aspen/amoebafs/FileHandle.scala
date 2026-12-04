package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.DataBuffer

import scala.concurrent.Future

/** What the writes and truncates a handle has accepted, but not yet applied to its file, will leave the file with.
  * They are part of the file to every reader (POSIX): only a crash may lose them.
  *
  * @param changes the changes, in the order they are applied in
  * @param lastChange when the latest of them was accepted: the mtime the file has now and once they are applied
  * @param sizeAfter the file's size once they are applied, from its size without them. Applying a change that is
  *                  already part of that size again makes no difference
  */
case class PendingChanges(changes: List[ContentChange], lastChange: Timespec, sizeAfter: Long => Long):
  /** The file's version once they are applied to `inode`, which may already include some of them */
  def versionAfter(inode: FileInode): Long =
    val applied = changes.lastIndexWhere(c => c.isLastIn(inode) || c.isPartIn(inode))
    val left = changes.drop(applied + 1)
    val partlyApplied = changes.lift(applied).filter(_.isPartIn(inode)).map(_.rest)
    inode.version + (partlyApplied.toList ++ left).map(_.step).sum

trait FileHandle {
  val file: File

  /** Reads the file including every write and truncate accepted before the read */
  def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]]

  def write(offset: Long, buffers: List[DataBuffer]): Future[Unit]

  def write(offset: Long, buffer: DataBuffer): Future[Unit] = write(offset, List(buffer))

  /** Outer future completes when the Inode and index have been updated to the new size. Inner future completes
    * when the background data deletion operation is done
    */
  def truncate(offset: Long): Future[Future[Unit]]

  def flush(): Future[Unit]

  /** The accepted changes not yet applied to the file, if any. Read this before the file's inode: a change is dropped
    * here only once the cached inode includes it.
    */
  def pendingChanges: Option[PendingChanges]

  /** True once a write failed. A failed handle fails every later operation and holds no queued writes. */
  def failed: Boolean
}

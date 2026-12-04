package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.DataBuffer

import scala.concurrent.{ExecutionContext, Future}

/** A write or truncate, as the file's attributes show it.
  *
  * @param time when it was made: the mtime it gives the file, however much later it is applied
  * @param step what it adds to the file's version (see FileInode)
  */
case class ContentChange(time: Timespec = Timespec.now, step: Long = FileInode.newStep()):
  /** The step of a transaction that applies only part of the change: a write too large for one. Other servers see the
    * file in between, so it needs a version of its own. Derived, so that `isPartIn` can tell
    */
  def partStep: Long = step * 0x9E3779B97F4A7C15L

  /** What is left to apply after that transaction: together they add `step` */
  def rest: ContentChange = copy(step = step - partStep)

  /** Whether `inode` includes the change, and nothing after it */
  def isLastIn(inode: FileInode): Boolean = inode.lastStep == step

  /** Whether `inode` includes the part that the change's first transaction applied, and nothing after it */
  def isPartIn(inode: FileInode): Boolean = inode.lastStep == partStep

trait File extends BaseFile {
  val pointer: FilePointer

  def inode: FileInode

  def size: Long = inode.size

  /** Whatever of the `nbytes` at `offset` the file holds */
  def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]]

  /** Writes as much of `buffers` as one transaction can, and yields the offset and the buffers left to write. Those are
    * written as `change.rest`
    */
  def write(offset: Long,
            buffers: List[DataBuffer],
            change: ContentChange = ContentChange()): Future[(Long, List[DataBuffer])]

  /** Outer future completes when the Inode and index have been updated to the new size. Inner future completes
    * when the background data deletion operation is done, and fails if that fails
    */
  def truncate(offset: Long, change: ContentChange = ContentChange()): Future[Future[Unit]]

  def write(offset: Long,
            buffer: DataBuffer): Future[(Long, List[DataBuffer])] = {
    write(offset, List(buffer))
  }

  def debugReadFully(): Future[Array[Byte]]

  private var handle: Option[FileHandle] = None

  private def openedHandle: Option[FileHandle] = synchronized { handle }

  /** The changes the file's handle has accepted but not yet applied (see FileHandle.pendingChanges) */
  def pendingChanges: Option[PendingChanges] = openedHandle.flatMap(_.pendingChanges)

  /** Completes when every change the file's handle has accepted so far is applied. Fails if a write failed. */
  def flushHandle(): Future[Unit] = openedHandle match
    case Some(fh) => fh.flush()
    case None => Future.unit

  /** A new handle for this file. Only `open` uses it, which shares one handle per file */
  protected def newHandle(): FileHandle

  /** The file's handle. Every caller shares one, so all buffered writes to the file go through one queue and are
    * applied in the order they were issued. A failed handle is replaced: it holds no queued writes (a failure drops
    * them all), so the new one cannot reorder anything, and its error has already been reported to its callers.
    */
  def open(): FileHandle = synchronized {
    handle match
      case Some(fh) if !fh.failed => fh
      case _ =>
        val fh = newHandle()
        handle = Some(fh)
        fh
  }

}

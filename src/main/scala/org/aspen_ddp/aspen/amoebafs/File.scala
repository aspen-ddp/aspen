package org.aspen_ddp.aspen.amoebafs

import org.aspen_ddp.aspen.common.DataBuffer

import scala.concurrent.{ExecutionContext, Future}

trait File extends BaseFile {
  val pointer: FilePointer

  def inode: FileInode

  def size: Long = inode.size

  def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]] = read(offset, nbytes, nbytes)

  /** Reads `nbytes`, and up to `maxBytes` (at least `nbytes`) as read-ahead: returns whatever of the `maxBytes` the file
    * holds. Only the `nbytes` decide how current the file's size must be.
    */
  def read(offset: Long, nbytes: Int, maxBytes: Int): Future[Option[DataBuffer]]

  def write(offset: Long,
            buffers: List[DataBuffer]): Future[(Long, List[DataBuffer])]

  /** Outer future completes when the Inode and index have been updated to the new size. Inner future completes
    * when the background data deletion operation is done, and fails if that fails
    */
  def truncate(offset: Long): Future[Future[Unit]]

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

  /** The file's handle. Every caller shares one, so all buffered writes to the file go through one queue and are
    * applied in the order they were issued. A failed handle is replaced: it holds no queued writes (a failure drops
    * them all), so the new one cannot reorder anything, and its error has already been reported to its callers.
    */
  def open(): FileHandle = synchronized {
    handle match
      case Some(fh) if !fh.failed => fh
      case _ =>
        val fh = fs.openFileHandle(this)
        handle = Some(fh)
        fh
  }

}

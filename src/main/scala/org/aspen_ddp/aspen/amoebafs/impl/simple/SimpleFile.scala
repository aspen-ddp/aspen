package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.Transaction
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleBaseFile.FileOperation
import org.aspen_ddp.aspen.amoebafs.{File, FileInode, FilePointer, FileSystem, Inode, Timespec}

import scala.concurrent.{ExecutionContext, Future, Promise}

class SimpleFile(override val pointer: FilePointer,
                 cachedInodeRevision: ObjectRevision,
                 initialInode: FileInode,
                 fs: FileSystem,
                 osegmentSize: Option[Int]=None,
                 otierNodeSize: Option[Int]=None) extends SimpleBaseFile(pointer, cachedInodeRevision, initialInode, fs) with File:

  import SimpleFile._

  private[simple] val sfc: SimpleFileContent = new SimpleFileContent(this, osegmentSize)

  override def inode: FileInode = super.inode.asInstanceOf[FileInode]

  override def inodeState: (FileInode, ObjectRevision) =
    val t = super.inodeState
    (t._1.asInstanceOf[FileInode], t._2)

  def debugReadFully(): Future[Array[Byte]] = sfc.debugReadFully()

  /** A read of `nbytes` that passes the cached end of file first re-reads the inode: another client or server may have
    * extended the file. Reads within the cached size use the cached inode, whatever their read-ahead; other foreign
    * changes are picked up by the next refresh, which every lookup does (NFS getattr, so close-to-open consistency
    * holds), or by the content they deleted: a read that finds its objects gone refreshes and reads once more, so a
    * deleted file fails with InvalidInode and a truncated one is read at its new size.
    */
  def read(offset: Long, nbytes: Int, maxBytes: Int): Future[Option[DataBuffer]] =
    def refreshAndRead(): Future[DataBuffer] = refresh().flatMap(_ => sfc.read(offset, maxBytes))
    val fdata =
      if offset + nbytes > size then
        refreshAndRead()
      else
        sfc.read(offset, maxBytes).recoverWith:
          case err if SimpleBaseFile.isUnreadableObject(err) => refreshAndRead()
    fdata.map(Some(_))

  /** Another writer changes the inode in the same transaction as the segments and the content tree, so cached segments
    * and tree nodes may be stale
    */
  override protected def onForeignUpdate(): Unit = sfc.invalidateForeignUpdate()

  /** A zero-byte write changes nothing (RFC 1813), not even the size or mtime. Truncate-extend calls
    * SimpleFileContent.write directly and is unaffected.
    */
  def write(offset: Long,
            buffers: List[DataBuffer]): Future[(Long, List[DataBuffer])] =
    if buffers.forall(_.size == 0) then
      Future.successful((offset, Nil))
    else
      sfc.initializeContentTree().flatMap: _ =>
        val op = Write(this, offset, buffers)
        enqueueOp(op).map(_ => op.remaining)

  /** An extension writes a segment, so, as for write, the content tree is created first in its own transaction.
    * Created inside the Truncate op, it would change the inode under the op and collide with it once.
    */
  def truncate(offset: Long): Future[Future[Unit]] =
    val finit = if offset > inode.size then sfc.initializeContentTree().map(_ => ()) else Future.unit
    finit.flatMap: _ =>
      val op = Truncate(this, offset)
      enqueueOp(op).map(_ => op.deleteComplete)


object SimpleFile:
  case class Truncate(file: SimpleFile, offset: Long) extends FileOperation:

    private val p = Promise[Unit]()

    def deleteComplete: Future[Unit] = p.future

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
      file.sfc.truncate(offset).map: fdeleteComplete =>

        tx.result.foreach: _ =>
          p.completeWith(fdeleteComplete)

        val updatedInode = inode.asInstanceOf[FileInode].updateContent(offset, Timespec.now)
        tx.overwrite(pointer, revision, updatedInode.toDataBuffer)

        // Runs before the op completes, so no later read or write sees a truncated segment
        (updatedInode, () => Future.successful(file.sfc.invalidateSegmentCache()))

  case class Write(file: SimpleFile, offset: Long, buffers: List[DataBuffer]) extends FileOperation:
    /** Set by each attempt's preparation. Attempts run one at a time, so once the op completes this holds the
      * committed attempt's (remainingOffset, remainingData)
      */
    @volatile private var oremaining: Option[(Long, List[DataBuffer])] = None

    def remaining: (Long, List[DataBuffer]) = oremaining.get

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =

      val finode = inode.asInstanceOf[FileInode]

      val totalSize = buffers.foldLeft(0)((sz, db) => sz + db.size)

      file.sfc.write(offset, buffers).map: result =>
        val updatedInode = inode.asInstanceOf[FileInode].updateContent(result.newFileSize, Timespec.now)

        tx.overwrite(pointer, revision, updatedInode.toDataBuffer)

        oremaining = Some((result.remainingOffset, result.remainingData))

        (updatedInode, result.postCommitOp)





package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.SimpleBaseFile.FileOperation
import io.github.aspen_ddp.aspen.amoebafs.{ContentChange, File, FileHandle, FileInode, FilePointer, FileSystem, Inode}

import scala.concurrent.{ExecutionContext, Future, Promise}

/** @param osegmentSize replaces the inode's segment size. For tests
  * @param dataIDA the IDA of the inode's data allocator (FileSystem.dataIDA)
  */
class SimpleFile(override val pointer: FilePointer,
                 cachedInodeRevision: ObjectRevision,
                 initialInode: FileInode,
                 fs: FileSystem,
                 dataIDA: IDA,
                 osegmentSize: Option[Int]=None,
                 opageSize: Option[Int]=None)
  extends SimpleBaseFile(pointer, cachedInodeRevision, initialInode, fs) with File:

  import SimpleFile._

  private[simple] val sfc: SimpleFileContent = new SimpleFileContent(this, dataIDA, osegmentSize, opageSize)

  override def inode: FileInode = super.inode.asInstanceOf[FileInode]

  override def inodeState: (FileInode, ObjectRevision) =
    val t = super.inodeState
    (t._1.asInstanceOf[FileInode], t._2)

  override protected def newHandle(): FileHandle =
    new SimpleFileHandle(this, fs.asInstanceOf[SimpleFileSystem].writeBufferSize)

  def debugReadFully(): Future[Array[Byte]] = sfc.debugReadFully()

  /** A read of `nbytes` that passes the cached end of file first re-reads the inode: another client or server may have
    * extended the file. Reads within the cached size use the cached inode; other foreign
    * changes are picked up by the next refresh, which every lookup does (NFS getattr, so close-to-open consistency
    * holds), or by the content they deleted: a read that finds its objects gone refreshes and reads once more, so a
    * deleted file fails with InvalidInode and a truncated one is read at its new size.
    */
  def read(offset: Long, nbytes: Int): Future[Option[DataBuffer]] =
    val frefreshed = if offset + nbytes > size then refresh() else Future.unit
    val fdata = frefreshed.flatMap(_ => sfc.read(offset, nbytes)).recoverWith:
      // Settled: the inode's stores can be behind those of the objects deleted. If the inode is not, what was found in
      // the index was out of date, so it is dropped even if the inode is unchanged
      case err if SimpleBaseFile.isUnreadableObject(err) =>
        refresh(settled = true).flatMap: _ =>
          sfc.invalidateForeignUpdate()
          sfc.read(offset, nbytes)
    fdata.map(Some(_))

  /** Another writer changes the inode in the same transaction as the segments and the content tree, so cached segments
    * and tree nodes may be stale
    */
  override protected def onForeignUpdate(): Unit = sfc.invalidateForeignUpdate()

  /** A zero-byte write changes nothing (RFC 1813), not even the size or mtime */
  def write(offset: Long,
            buffers: List[DataBuffer],
            change: ContentChange = ContentChange()): Future[(Long, List[DataBuffer])] =
    if buffers.forall(_.size == 0) then
      Future.successful((offset, Nil))
    else
      val op = Write(this, offset, buffers, change)
      enqueueOp(op).map(_ => op.remaining)

  def truncate(offset: Long, change: ContentChange = ContentChange()): Future[Future[Unit]] =
    val op = Truncate(this, offset, change)
    enqueueOp(op).map(_ => op.deleteComplete)


object SimpleFile:
  case class Truncate(file: SimpleFile, offset: Long, change: ContentChange) extends FileOperation:

    private val p = Promise[Unit]()

    def deleteComplete: Future[Unit] = p.future

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
      file.sfc.truncate(offset).map: fdeleteComplete =>

        tx.result.foreach: _ =>
          p.completeWith(fdeleteComplete)

        val updatedInode = inode.asInstanceOf[FileInode].updateContent(offset, change, complete = true)
        tx.overwrite(pointer, revision, updatedInode.toDataBuffer)

        // Runs before the op completes, so no later read or write sees a truncated segment
        (updatedInode, () => Future.successful(file.sfc.invalidateSegmentCache()))

  case class Write(file: SimpleFile, offset: Long, buffers: List[DataBuffer], change: ContentChange) extends FileOperation:
    /** Set by each attempt's preparation. Attempts run one at a time, so once the op completes this holds the
      * committed attempt's (remainingOffset, remainingData)
      */
    @volatile private var oremaining: Option[(Long, List[DataBuffer])] = None

    def remaining: (Long, List[DataBuffer]) = oremaining.get

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =

      file.sfc.write(offset, buffers).map: result =>
        val resized = inode.asInstanceOf[FileInode].
          updateContent(result.newFileSize, change, complete = result.remainingData.isEmpty)
        val updatedInode = result.onewRoot.fold(resized)(resized.setContentTree)

        tx.overwrite(pointer, revision, updatedInode.toDataBuffer)

        oremaining = Some((result.remainingOffset, result.remainingData))

        (updatedInode, () => Future.successful(result.postCommitOp()))





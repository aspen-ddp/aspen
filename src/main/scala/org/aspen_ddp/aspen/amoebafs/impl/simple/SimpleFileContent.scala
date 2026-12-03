package org.aspen_ddp.aspen.amoebafs.impl.simple

import java.nio.ByteBuffer
import java.util.UUID
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import org.aspen_ddp.aspen.client.{AspenClient, DataObjectState, KeyValueObjectState, StopRetrying, Transaction}
import org.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRefcount, ObjectRevision, Value}
import org.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskEnrollment, TaskExecutor, TaskSuperseded}
import org.aspen_ddp.aspen.amoebafs.FileSystem
import scribe.Logging
import org.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import org.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, Root, TieredKeyValueList}

import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.language.implicitConversions
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

class SimpleFileContent(file: SimpleFile,
                        osegmentSize: Option[Int]=None) extends Logging:

  import SimpleFileContent.*

  private val fs = file.fs.asInstanceOf[SimpleFileSystem]

  private val dosCache: Cache[Long, DataObjectState] = Scaffeine().
    maximumSize(5).
    expireAfterAccess(10.seconds).
    build[Long, DataObjectState]()

  // Bumped by invalidateSegmentCache and by every committed write's cache update. A segment read that started under an
  // older generation may hold content from before a truncate or write and must not be cached. Guarded by this.
  private var cacheGeneration: Long = 0

  /** Runs after a segment read completes and before its result may be cached. For tests that race a write against it */
  @volatile private[simple] var beforeSegmentCachePut: () => Future[Unit] = () => Future.unit

  /** Drops every cached segment. A committed truncate moves all segments past the truncation
   *  point to a deleted tree, so invalidating only the truncated segment is not enough: a later
   *  extension would otherwise read the old segments back instead of zeros.
   */
  def invalidateSegmentCache(): Unit = synchronized:
    cacheGeneration += 1
    dosCache.invalidateAll()

  /** Drops every cached segment and the content tree's cached nodes. Called when a refresh finds the inode changed by
   *  another client: its truncate may have split the tree, and a warm TierCache would then still lead to the segments
   *  moved out of the file. A truncate through this object needs no clear: `splitTree` suspends this tree's cache
   *  until its transaction resolves, then clears it.
   */
  def invalidateForeignUpdate(): Unit =
    invalidateSegmentCache()
    rootManager.cache.clear()

  private val segmentSize = osegmentSize.getOrElse(fs.defaultSegmentSize)

  // One root manager, and so one TierCache, for the file object's life (see invalidateForeignUpdate)
  private val rootManager = new SimpleFileRootManager(fs.client, file.pointer.pointer)

  private val contentTree: TieredKeyValueList = new TieredKeyValueList(fs.client, rootManager)

  /** Changes on every clear of the content tree's cache. For tests */
  private[simple] def contentTreeCacheGeneration: Long = rootManager.cache.generation

  /** If the root node has already been created, immediately return the tree.
   *  Otherwise, use a new transaction to create the root node and then
   *  refresh the file to update the cached inode state. This prevents
   *  duplicated attempts to update the inode object on the first write. Once
   *  for creating the root node and once for updating the inode mtime
   */
  def initializeContentTree()(using ec: ExecutionContext): Future[TieredKeyValueList] =
    file.inode.contents.orootObject match
      case Some(_) => Future.successful(contentTree)
      case None =>
        // The inode revision the latest attempt prepared against. Attempts run one at a time
        @volatile var attemptRevision = file.revision

        // Stops once the file is deleted or unreadable, as the file's operations do
        val fsuccess = fs.client.transactUntilSuccessfulWithRecovery(file.refreshForRetry(_, attemptRevision)): tx =>

          tx.result.failed.foreach: cause =>
            logger.info(s"initializeContentTree transaction failed, retrying: $cause")

          for
            _ <- file.refresh()
            _ = attemptRevision = file.revision
            _ <- file.inode.contents.orootObject match
              case Some(_) => Future.unit
              case None => rootManager.createInitialNode(Map())(using tx).map(_ => ())
          yield
            ()

        fsuccess.flatMap: _ =>
          file.refresh().map: _ =>
            contentTree

  def getSegmentOffset(offset: Long): SegmentOffset = 
    val offsetWithinSegment = (offset % segmentSize).toInt
    SegmentOffset(offset - offsetWithinSegment, offsetWithinSegment)

  private def readSegment(segmentOffset: Long)
                         (using ec: ExecutionContext): Future[Option[DataObjectState]] =
    val generation = synchronized(cacheGeneration)
    dosCache.getIfPresent(segmentOffset) match
      case Some(dos) => Future.successful(Some(dos))
      case None => contentTree.get(Key(segmentOffset)).flatMap:
        case None => Future.successful(None)
        case Some(vs) => fs.client.read(DataObjectPointer(vs.value.bytes)).flatMap: dos =>
          beforeSegmentCachePut().map: _ =>
            synchronized:
              if generation == cacheGeneration then
                dosCache.put(segmentOffset, dos)
            Some(dos)

  def read(offset: Long, nbytes: Int)(using ec: ExecutionContext): Future[DataBuffer] =
    val fileSize = file.inode.size

    if offset >= fileSize then
      Future.successful(DataBuffer.Empty)
    else
      val nread = if offset + nbytes > fileSize then
        (fileSize - offset).toInt
      else
        nbytes
        
      val rbuff = ByteBuffer.allocate(nread)

      def writeBuff(so: SegmentOffset, db: DataBuffer, nput: Int): Int =
        val maxWrite = segmentSize - so.offsetWithinSegment
        val nwrite =  if nput <= maxWrite then nput else maxWrite
        val putDb = db.zappend(so.offsetWithinSegment + nwrite).slice(so.offsetWithinSegment)
        
        rbuff.put(putDb.slice(0, nwrite).asReadOnlyBuffer())
        
        nwrite

      // Reads the segments one at a time. Any failure, of the tree lookup or of a segment
      // read, fails the returned future.
      def readFrom(so: SegmentOffset, numRemaining: Int): Future[Unit] =
        if numRemaining == 0 then
          Future.unit
        else
          Future.delegate(readSegment(so.segmentBeginOffset)).flatMap: odos =>
            val db = odos match
              case None => DataBuffer.Empty
              case Some(dos) => dos.data
            val nwrite = if numRemaining > segmentSize then segmentSize else numRemaining
            val nwritten = writeBuff(so, db, nwrite)
            readFrom(getSegmentOffset(so.segmentBeginOffset + segmentSize), numRemaining - nwritten)

      readFrom(getSegmentOffset(offset), nread).map: _ =>
        rbuff.position(0)
        DataBuffer(rbuff)

  def debugReadFully()(using ec: ExecutionContext): Future[Array[Byte]] = 
    read(0, file.inode.size.toInt).map(_.getByteArray)

  /** Outer promise completes when the Inode is ready to be updated with
   *  the new size. Inner future completes when the file truncation task
   *  is complete. The caller must call invalidateSegmentCache() once the
   *  transaction commits; a failed transaction invalidates it here.
   */
  def truncate(endOffset: Long)
              (using tx: Transaction, ec: ExecutionContext): Future[Future[Unit]] =
    val inode = file.inode

    // Only a shortened file has content to change. An extension is the new size alone: no segment holds data past the
    // end of file, and reads and writes zero-fill past a short or missing one. So a file can have a size and no tree.
    if endOffset >= inode.size || inode.contents.orootObject.isEmpty then
      Future.successful(Future.unit)

    else
      tx.result.failed.foreach(_ => invalidateSegmentCache())
      val segment = getSegmentOffset(endOffset)
      for
        odos <- readSegment(segment.segmentBeginOffset)
        _ = odos.map: dos =>
            val newDb = if dos.data.size >= segment.offsetWithinSegment then
              dos.data.slice(0, segment.offsetWithinSegment)
            else
              dos.data.zappend(segment.offsetWithinSegment)
            tx.overwrite(dos.pointer, dos.revision, newDb)
            dosCache.invalidate(segment.segmentBeginOffset)
        newRoot <- contentTree.splitTree(Key(segment.segmentBeginOffset), true)
        fcomplete <- DeleteFileContentTask.prepareTask(fs, newRoot)
      yield
        fcomplete
        
  def write(offset: Long,
            buffers: List[DataBuffer])
           (using tx: Transaction, ec: ExecutionContext): Future[WriteResult] =

    val fileSize = file.inode.size
    val nbytes = buffers.foldLeft(0)((sz, db) => sz + db.size)
    val segment = getSegmentOffset(offset)
    val maxWrite = segmentSize - segment.offsetWithinSegment
    val nwrite = if nbytes <= maxWrite then nbytes else maxWrite

    def updateExistingSegment(dos: DataObjectState): Future[(DataObjectState,List[DataBuffer])] =
      val bbSize = if dos.data.size >= segment.offsetWithinSegment + nwrite then
        dos.data.size
      else
        segment.offsetWithinSegment + nwrite

      val bb = ByteBuffer.allocate(bbSize)

      bb.put(dos.data)
      bb.position(segment.offsetWithinSegment)
      val remaining = rfill(bb, buffers)

      bb.position(0)
      val db = DataBuffer(bb)

      val newDos = new DataObjectState(
        dos.pointer,
        tx.revision,
        ObjectRefcount(0, 1),
        HLCTimestamp.now,
        HLCTimestamp.now,
        dos.ida,
        dos.ida.calculateEncodedSegmentLength(db.size),
        db)

      tx.overwrite(dos.pointer, dos.revision, db)

      Future.successful(newDos, remaining)

    def allocateNewSegment(): Future[(DataObjectState,List[DataBuffer])] =
      val bb = ByteBuffer.allocate(segment.offsetWithinSegment + nwrite)
      bb.position(segment.offsetWithinSegment)
      val remaining = rfill(bb, buffers)
      bb.position(0)
      val db = DataBuffer(bb)

      for
        tree <- initializeContentTree()
        alloc <- fs.defaultSegmentAllocator()
        ptr <- alloc.allocateDataObject(db)
        _ <- tree.set(
          Key(segment.segmentBeginOffset),
          Value(ptr.toArray),
          PutRequirement.MustNotExist)
      yield
        val dos = new DataObjectState(
          ptr,
          tx.revision,
          ObjectRefcount(0, 1),
          HLCTimestamp.now,
          HLCTimestamp.now,
          fs.ida,
          fs.ida.calculateEncodedSegmentLength(db.size),
          db)

        (dos, remaining)

    tx.result.failed.foreach: _ =>
      dosCache.invalidate(segment.segmentBeginOffset)

    for
      odos <- readSegment(segment.segmentBeginOffset)
      (dos, remaining) <- odos match
        case None => allocateNewSegment()
        case Some(dos) => updateExistingSegment(dos)
    yield
      // Bumping the generation stops a read that fetched the segment before this commit from caching it over this state
      def updateSegmentCache(): Unit = synchronized:
        cacheGeneration += 1
        dosCache.put(segment.segmentBeginOffset, dos)

      val newFileSize = if offset + nwrite > file.inode.size then
        offset + nwrite
      else
        file.inode.size

      WriteResult(newFileSize, offset + nwrite, remaining, updateSegmentCache)


object SimpleFileContent:

  case class WriteResult(newFileSize: Long,
                         remainingOffset: Long,
                         remainingData: List[DataBuffer],
                         postCommitOp: () => Unit)

  case class SegmentOffset(segmentBeginOffset: Long, offsetWithinSegment: Int)

  @tailrec
  def rfill(bb: ByteBuffer, buffs: List[DataBuffer]): List[DataBuffer] =
    if buffs.isEmpty then
      Nil
    else if bb.remaining == 0 then
      buffs
    else if buffs.head.size > bb.remaining then
      val (toWrite, remaining) = buffs.head.split(bb.remaining)
      bb.put(toWrite)
      rfill(bb, remaining :: buffs.tail)
    else
      bb.put(buffs.head)
      rfill(bb, buffs.tail)

  object DeleteFileContentTask extends DurableTaskFactory:
    private val RootPointerKey: Key = Key(1)

    val typeUUID: UUID = UUID.fromString("6f1c2a9e-3b7d-4e58-9a41-d2c0b8e7f310")

    override def createTask(client: AspenClient,
                            pointer: DurableTaskPointer,
                            revision: ObjectRevision,
                            state: Map[Key, KeyValueObjectState.ValueState],
                            taskExecutor: TaskExecutor): DurableTask =
      new DeleteFileContentTask(client, pointer, revision, state)
  
    /** Returns a Future that completes then the task creation is prepared for commit of the transaction. The inner future
      * completes when the index completion task finishes
      */
    def prepareTask(fs: FileSystem,
                    root: Root)
                   (using tx: Transaction, ec: ExecutionContext): Future[Future[Unit]] =
      fs.taskExecutor.prepareTask(
        DeleteFileContentTask,
        List(DeleteFileContentTask.RootPointerKey -> root.encode())
      ).map: fcomplete => 
        fcomplete.map(_ => ()) 
  
  /** Deletes an index. Note this this implementation is NOT for indicies with shared data. That would require
    *  exactly-once reference count decrements which this implementation does not currently enforce.
    */
  class DeleteFileContentTask private(client: AspenClient,
                                      val taskPointer: DurableTaskPointer,
                                      revision: ObjectRevision,
                                      initialState: Map[Key, KeyValueObjectState.ValueState]
                                ) extends DurableTask:

    import DeleteFileContentTask.*

    given ExecutionContext = client.clientContext

    private val promise = Promise[Option[AnyRef]]()

    private val enrollment = TaskEnrollment(client, taskPointer, initialState)

    def completed: Future[Option[AnyRef]] = promise.future

    resume()

    def resume(): Unit =

      def deleteDataSegment(key: Key, vs: ValueState): Future[Unit] =
        val segmentPointer = DataObjectPointer(vs.value.bytes)

        client.retryStrategy.retryUntilSuccessful:
          client.readOptional(segmentPointer).flatMap:
            case None => Future.unit
            case Some(dos) =>
              given tx: Transaction = client.newTransaction()
              tx.setRefcount(dos.pointer, dos.refcount, dos.refcount.decrement())
              tx.commit().map(_ => ())

      // Superseded: another server ran the task too and finished it
      client.retryStrategy.retryUntilSuccessful(_ => enrollment.requireCurrent()
        .recover { case e: TaskSuperseded => throw StopRetrying(e) }):
        val contentTree = new TieredKeyValueList(
          client,
          KVObjectRootManager(client, RootPointerKey, taskPointer.kvPointer))

        contentTree.deleteTree(Some(deleteDataSegment))
      .onComplete:
        case Success(_) | Failure(_: TaskSuperseded) => promise.success(None)
        case Failure(err) => promise.failure(err)

  


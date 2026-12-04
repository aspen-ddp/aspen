package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import java.nio.ByteBuffer
import java.util.UUID
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, RangedWrite, RangedWriteState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.ida.{AppendableIDA, IDA}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskEnrollment, TaskExecutor, TaskSuperseded}
import io.github.aspen_ddp.aspen.amoebafs.FileSystem
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.ContentCache.Page
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, Root, TieredKeyValueList}

import scala.annotation.tailrec
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.language.implicitConversions
import scala.util.{Failure, Success}

/** A file's content: data objects (segments) of up to `segmentSize` bytes, found by their file offset in a tree. A
  * segment may be shorter than the part of the file it covers, or missing: the rest is zeros.
  *
  * Content is read and cached in pages. Where the IDA of the segments supports ranged I/O, a read fetches only the
  * pages it needs and a write sends only its own bytes. Classic Reed-Solomon has whole-object I/O only, so there a page
  * is a segment.
  *
  * What is cached includes every change of the content by this server, and the latest change the cached inode shows, as
  * each writes the inode too (FileSystem.readInode). It can lack one by another server before that, if the stores of
  * the content had not applied it either, until the next change. This object's changes drop what they replace before they
  * complete, and a refresh that finds another writer's change drops everything. A transaction prepared from what is
  * cached requires both the inode's and the segment's revision.
  *
  * @param dataIDA the IDA of the file's data allocator, and so of every segment
  */
class SimpleFileContent(file: SimpleFile,
                        dataIDA: IDA,
                        osegmentSize: Option[Int]=None,
                        opageSize: Option[Int]=None):

  import SimpleFileContent.*

  private val fs = file.fs.asInstanceOf[SimpleFileSystem]

  private val rangedIO: Boolean = dataIDA.isInstanceOf[AppendableIDA]

  private val pages = new fs.contentCache.FilePart

  /** Segments by file offset. Saves a tree lookup per read, and a read of the revision and length per append */
  private val segments: Cache[Long, Segment] = Scaffeine().maximumSize(256).executor(_.run()).build[Long, Segment]()

  // Bumped by invalidateSegmentCache and by every committed write's cache update. A read that started under an
  // older generation may hold content from before a truncate or write and must not be cached. Guarded by this.
  private var cacheGeneration: Long = 0

  // The pages being read under the current generation. Reads of one share its fetch. Guarded by this.
  private var fetching: Map[Long, Future[Option[Page]]] = Map()

  private def newGeneration(): Unit = synchronized:
    cacheGeneration += 1
    fetching = Map()

  /** Runs after a read of pages completes and before its result may be cached. For tests that race a write against it */
  @volatile private[simple] var beforeSegmentCachePut: () => Future[Unit] = () => Future.unit

  /** Drops all cached content. A committed truncate moves all segments past the truncation
   *  point to a deleted tree, so invalidating only the truncated segment is not enough: a later
   *  extension would otherwise read the old segments back instead of zeros.
   */
  def invalidateSegmentCache(): Unit = synchronized:
    newGeneration()
    segments.invalidateAll()
    pages.invalidateAll()

  /** Drops every cached segment and the content trees' cached nodes. Called when a refresh finds the inode changed by
   *  another client: its truncate may have split the tree, and a warm TierCache would then still lead to the segments
   *  moved out of the file. A truncate through this object needs no clear: it suspends the trees' caches until its
   *  transaction resolves, which then clears them.
   */
  def invalidateForeignUpdate(): Unit =
    invalidateSegmentCache()
    trees.clear()

  private val segmentSize = osegmentSize.getOrElse(file.inode.segmentSize)

  private val pageSize = if rangedIO then math.min(opageSize.getOrElse(PreferredPageSize), segmentSize) else segmentSize

  // One for the file object's life, with its caches (see invalidateForeignUpdate)
  private[simple] val trees = new ContentTrees(fs.client,
    (cache, readWith) => new SimpleFileRootManager(fs.client, file.pointer.pointer, cache, readWith))

  /** Changes on every clear of the content tree's cache. For tests */
  private[simple] def contentTreeCacheGeneration: Long = trees.generation

  def getSegmentOffset(offset: Long): SegmentOffset = 
    val offsetWithinSegment = (offset % segmentSize).toInt
    SegmentOffset(offset - offsetWithinSegment, offsetWithinSegment)

  /** The segment at `segmentOffset`, or None if the file has none there (a hole). `forChange` if the caller writes the
    * segment, or the index in place of a hole (see Segment.forChanges)
    */
  private def findSegment(segmentOffset: Long, forChange: Boolean)(using ExecutionContext): Future[Option[Segment]] =
    val generation = synchronized(cacheGeneration)
    segments.getIfPresent(segmentOffset).filter(_.forChanges || !forChange) match
      case Some(segment) => Future.successful(Some(segment))
      case None if file.inode.contents.orootObject.isEmpty => Future.successful(None)
      case None =>
        val tree = if forChange then trees.lookups else trees.reads
        tree.get(Key(segmentOffset)).map(_.map: vs =>
          val segment = Segment(DataObjectPointer(vs.value.bytes), None, forChanges = forChange)
          synchronized:
            if generation == cacheGeneration then
              segments.put(segmentOffset, segment)
          segment)

  /** The pages at `offsets`, all of the segment at `segmentOffset`, in order: cached, being fetched by another read, or
    * fetched here in one read. None for a hole.
    */
  private def readPages(segmentOffset: Long, offsets: List[Long])(using ExecutionContext): Future[List[Option[Page]]] =
    val fetched = Promise[Map[Long, Page]]()
    val (generation, missing, fpages) = synchronized:
      val found = offsets.map(offset => pages.get(offset).map(p => Future.successful(Some(p))).orElse(fetching.get(offset)))
      val missing = offsets.zip(found).collect { case (offset, None) => offset }
      val started = missing.map(offset => offset -> fetched.future.map(_.get(offset))).toMap
      fetching ++= started
      (cacheGeneration, missing, offsets.zip(found).map((offset, ofpage) => ofpage.getOrElse(started(offset))))

    if missing.nonEmpty then
      fetchPages(segmentOffset, missing).onComplete: result =>
        synchronized:
          // Under a newer generation, `fetching` and the cache are no longer this fetch's to change
          if generation == cacheGeneration then
            fetching --= missing
            result.foreach(_.foreach(pages.put))
        fetched.complete(result)

    Future.sequence(fpages)

  /** Reads the pages at `offsets`, all of the segment at `segmentOffset`. Empty for a hole */
  private def fetchPages(segmentOffset: Long, offsets: List[Long])(using ExecutionContext): Future[Map[Long, Page]] =
    Future.delegate(findSegment(segmentOffset, forChange = false)).flatMap:
      case None => Future.successful(Map())
      case Some(segment) =>
        for
          fetched <- fetchPages(segment.pointer, offsets.map(offset => (offset - segmentOffset).toInt))
          _ <- beforeSegmentCachePut()
        yield
          offsets.zip(fetched).toMap

  /** Reads the pages at `offsets` within the object */
  private def fetchPages(pointer: DataObjectPointer, offsets: List[Int])(using ExecutionContext): Future[List[Page]] =
    if rangedIO then
      fs.client.readRanges(pointer, offsets.map((_, pageSize))).map(_.map(range => Page(range.revision, range.data)))
    else
      fs.client.read(pointer).map(dos => List(Page(dos.revision, dos.data)))

  def read(offset: Long, nbytes: Int)(using ec: ExecutionContext): Future[DataBuffer] =
    val fileSize = file.inode.size

    if offset >= fileSize || nbytes == 0 then
      Future.successful(DataBuffer.Empty)
    else
      val end = math.min(offset + nbytes, fileSize)
      val result = new Array[Byte]((end - offset).toInt)

      def copyOverlap(pageOffset: Long, page: Page): Unit =
        val from = math.max(offset, pageOffset)
        val until = math.min(end, pageOffset + page.data.size)
        if from < until then
          page.data.slice((from - pageOffset).toInt, (until - from).toInt).asReadOnlyBuffer()
            .get(result, (from - offset).toInt, (until - from).toInt)

      val segmentOffsets = (getSegmentOffset(offset).segmentBeginOffset until end by segmentSize).toList
      val fpages = Future.traverse(segmentOffsets): segmentOffset =>
        // Pages start at multiples of the page size within their segment
        val from = math.max(offset - segmentOffset, 0L)
        val until = math.min(end - segmentOffset, segmentSize.toLong)
        val offsets = (from - from % pageSize until until by pageSize).map(segmentOffset + _).toList
        readPages(segmentOffset, offsets).map: opages =>
          for (opage, pageOffset) <- opages.zip(offsets); page <- opage do copyOverlap(pageOffset, page)

      fpages.map(_ => DataBuffer(result))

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

      // A segment that ends before the new size stays as it is: zeros follow its end. Nothing then requires its
      // revision, so the read is settled: in another pool than the inode, it could otherwise seem shorter than it is
      def shorten(pointer: DataObjectPointer): Future[Unit] =
        val keep = segment.offsetWithinSegment
        val fkept =
          if rangedIO then
            fs.client.settledReader.readRange(pointer, 0, Some(keep)).map(range => (range.revision, range.data))
          else
            fs.client.settledReader.read(pointer).map: dos =>
              (dos.revision, dos.data.slice(0, math.min(keep, dos.data.size)))
        fkept.map: (revision, kept) =>
          if kept.size == keep then
            tx.overwrite(pointer, revision, kept)

      for
        osegment <- findSegment(segment.segmentBeginOffset, forChange = true)
        _ <- osegment.fold(Future.unit)(s => shorten(s.pointer))
        _ = trees.suspendLookupsUntil(tx.result)
        newRoot <- trees.writes.splitTree(Key(segment.segmentBeginOffset), true)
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

    val writeEnd = segment.offsetWithinSegment + nwrite

    /** Copies the written bytes to `bb`'s position, and rewinds it. Yields those beyond this segment */
    def fill(bb: ByteBuffer): List[DataBuffer] =
      val remaining = rfill(bb, buffers)
      bb.position(0)
      remaining

    /** Yields the segment's length after the write */
    def updateExistingSegment(existing: Segment): Future[(Int, List[DataBuffer])] =
      if rangedIO then
        val data = new Array[Byte](nwrite)
        val remaining = fill(ByteBuffer.wrap(data))
        val write = RangedWrite(segment.offsetWithinSegment, data)
        existing.stored match
          case Some((revision, length)) if write.offset == 0 && nwrite >= length =>
            tx.overwrite(existing.pointer, revision, DataBuffer(data))
            Future.successful((nwrite, remaining))
          case stored =>
            val fstate = stored match
              // Replaces no bytes, so none are needed to compute the stores' deltas
              case Some((revision, length)) if write.offset >= length =>
                Future.successful(RangedWriteState.fromRanges(existing.pointer, revision, length, Nil))
              case _ => fs.client.readRangedWriteState(existing.pointer, List(write))
            fstate.map: state =>
              tx.rangedWrite(state, write, zeroFill = true)
              (math.max(state.length, writeEnd), remaining)
      else
        // A page is the whole segment
        readPages(segment.segmentBeginOffset, List(segment.segmentBeginOffset)).map: content =>
          // A segment found a moment ago but not now was truncated by another writer: the next attempt sees that
          val page = content.head.getOrElse(throw new IllegalStateException(s"No segment at ${segment.segmentBeginOffset}"))
          val bb = ByteBuffer.allocate(math.max(page.data.size, writeEnd))
          bb.put(page.data)
          bb.position(segment.offsetWithinSegment)
          val remaining = fill(bb)
          tx.overwrite(existing.pointer, page.revision, DataBuffer(bb))
          (bb.capacity, remaining)

    /** Also yields the content tree's new root if this is the file's first segment. The inode names it, and is written by
      * the caller, as a transaction writes an object only once
      */
    def allocateNewSegment(): Future[(DataObjectPointer, Option[Root], List[DataBuffer])] =
      val key = Key(segment.segmentBeginOffset)
      val root = file.inode.contents
      val bb = ByteBuffer.allocate(writeEnd)
      bb.position(segment.offsetWithinSegment)
      val remaining = fill(bb)

      for
        alloc <- fs.allocator(file.inode.dataAllocator)
        ptr <- alloc.allocateDataObject(DataBuffer(bb))
        onewRoot <- root.orootObject match
          case Some(_) => trees.writes.set(key, Value(ptr.toArray), PutRequirement.MustNotExist).map(_ => None)
          case None =>
            for
              nodeAlloc <- root.nodeAllocator.getAllocatorForTier(0)
              node <- nodeAlloc.allocateKeyValueObject(Map(key -> Value(ptr.toArray)))
            yield
              Some(root.copy(tier = 0, orootObject = Some(node)))
      yield
        (ptr, onewRoot, remaining)

    // The outcome may be unknown, or the segment not as cached
    tx.result.failed.foreach(_ => dropWritten(None))

    /** Replaces what is cached of the segment, and drops the pages written. The new generation stops a read that fetched
      * them before this commit from caching them over it
      */
    def dropWritten(written: Option[Segment]): Unit = synchronized:
      newGeneration()
      written match
        case Some(s) => segments.put(segment.segmentBeginOffset, s)
        case None => segments.invalidate(segment.segmentBeginOffset)
      val firstPage = segment.offsetWithinSegment - segment.offsetWithinSegment % pageSize
      (firstPage until writeEnd by pageSize).foreach(p => pages.invalidate(segment.segmentBeginOffset + p))

    for
      osegment <- findSegment(segment.segmentBeginOffset, forChange = true)
      (pointer, length, onewRoot, remaining) <- osegment match
        case None => allocateNewSegment().map((ptr, onewRoot, remaining) => (ptr, writeEnd, onewRoot, remaining))
        case Some(s) => updateExistingSegment(s).map((length, remaining) => (s.pointer, length, None, remaining))
    yield
      val newFileSize = math.max(offset + nwrite, file.inode.size)

      WriteResult(newFileSize, onewRoot, offset + nwrite, remaining,
        () => dropWritten(Some(Segment(pointer, Some((tx.revision, length)), forChanges = true))))


object SimpleFileContent:

  /** Small enough for random reads of a few KiB, large enough that a sequential reader of small pieces reads ahead */
  val PreferredPageSize: Int = 128 * 1024

  /** @param stored the object's revision and length, once a write through this object has set them
    * @param forChanges whether a write may use it: a settled lookup found it, or a write through this object stored it.
    *                   One that a read found can have been cut off by another server's truncate, and not yet deleted. A
    *                   write would commit to it, and be lost
    */
  private case class Segment(pointer: DataObjectPointer, stored: Option[(ObjectRevision, Int)], forChanges: Boolean)

  /** @param onewRoot the root the inode must name from now on, if the write created the content tree */
  case class WriteResult(newFileSize: Long,
                         onewRoot: Option[Root],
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
    private[simple] val RootPointerKey: Key = Key(1)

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
          client.readMetadata(segmentPointer).map(Some(_)).recover { case _: InvalidObject => None }.flatMap:
            case None => Future.unit
            case Some(segment) =>
              val tx = client.newTransaction()
              tx.setRefcount(segmentPointer, segment.refcount, segment.refcount.decrement())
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

  


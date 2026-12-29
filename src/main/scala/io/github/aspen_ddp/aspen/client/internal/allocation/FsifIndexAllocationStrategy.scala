package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, RegisteredTypeFactory, StoragePool, StoragePoolAllocationStrategy, Transaction}
import io.github.aspen_ddp.aspen.common.metadata.StoragePoolState
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectId, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.{int2byte, uuid2byte}

import scribe.Logging

import java.nio.ByteBuffer
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Random

/** The allocation strategy of FSIF pools. Each pointer's storePointer is a 4-byte external index in
  * `[0, indexCount)`. The allocated indices are tracked outside the pool in several bitmap KeyValue objects, each
  * covering one contiguous range of the indices (FsifIndexPartition) in the format of FsifIndexBitmap. There are
  * several because stores persist the commits to one object one at a time, whatever keys they touch.
  *
  * A transaction's allocations come from one randomly chosen bitmap, and within it from one randomly chosen segment
  * (key), until that is full. It reads only the bitmaps it allocates from or frees in, each once. At commit, one
  * update to each of them sets the bits of its staged allocations and clears those of its deletions, guarded by the
  * revision of every segment key it touches, so a concurrent change to one of those segments, or a view older than a
  * deleted object's allocation, aborts the transaction. A deletion cannot choose its bitmap, so a transaction deleting
  * many objects may update many.
  *
  * A transaction that called `deferAllocationRelease()` leaves its deletions' bits set and instead enrolls one system
  * FsifReleaseIndicesTask, covering every FSIF pool it deletes from, that clears them later. The task exists iff the
  * delete commits, so no index leaks or is freed twice, but the indices stay unavailable until it runs.
  */
object FsifIndexAllocationStrategy extends StoragePoolAllocationStrategy.Factory with RegisteredTypeFactory:
  override val typeUUID: UUID = UUID.fromString("c3a8e5d1-4b7f-4f29-8e06-91d2b7a4f35c")

  final case class IndicesExhausted(poolId: PoolId) extends Exception(s"FSIF pool $poolId has no free index")

  /** [indexCount:4][bitmapCount:4], then [length:4][pointer] of each bitmap in the order of their ranges */
  def encodeConfig(indexCount: Int, bitmaps: List[KeyValueObjectPointer]): Array[Byte] =
    bitmaps.map(_.toArray).foldLeft(int2byte(indexCount) ++ int2byte(bitmaps.size)): (acc, ptr) =>
      acc ++ int2byte(ptr.length) ++ ptr

  def decodeConfig(bytes: Array[Byte]): (Int, List[KeyValueObjectPointer]) =
    val bb = ByteBuffer.wrap(bytes)
    val indexCount = bb.getInt()
    val bitmaps = List.fill(bb.getInt()):
      val ptr = new Array[Byte](bb.getInt())
      bb.get(ptr)
      KeyValueObjectPointer(ptr)
    (indexCount, bitmaps)

  /** Allocates the zeroed bitmaps for `indexCount` indices from `allocator`, as many as FsifIndexPartition.forRequested
    * gives for `requested`, and returns the pool-state entries that select this strategy and name them.
    */
  def prepareBitmaps(indexCount: Int, requested: Int, allocator: ObjectAllocator)
                    (using t: Transaction): Future[Map[Key, Value]] =
    given ExecutionContext = allocator.client.clientContext
    val partition = FsifIndexPartition.forRequested(indexCount, requested)
    Future.traverse((0 until partition.bitmapCount).toList): b =>
      allocator.allocateKeyValueObject(FsifIndexBitmap.zeroedContent(partition.size(b)))
    .map: bitmaps =>
      Map(StoragePoolState.AllocationStrategyKey -> Value(uuid2byte(typeUUID)),
          StoragePoolState.AllocationStrategyConfigKey -> Value(encodeConfig(indexCount, bitmaps)))

  override def createStrategy(client: AspenClient,
                              pool: StoragePool,
                              configData: Option[Array[Byte]]): StoragePoolAllocationStrategy =
    configData match
      case None => throw new IllegalArgumentException(s"FSIF pool ${pool.poolId} has no allocation strategy config")
      case Some(bytes) =>
        val (indexCount, bitmaps) = decodeConfig(bytes)
        new Strategy(client, indexCount, bitmaps.toVector)

  /** Transaction attachment key, shared by every Strategy instance, for the transaction's one deferred release */
  private object DeferredReleaseKey

  /** The deferred indices of each FSIF pool, as enrolled in the transaction's one FsifReleaseIndicesTask */
  private final class DeferredRelease(val covered: Future[Map[PoolId, Set[Int]]])

  /** One transaction's view of one pool's bitmaps. Guarded by its own monitor. */
  private final class TxState(bitmaps: Vector[KeyValueObjectPointer]):
    /** The order in which this transaction tries the bitmaps */
    val order: Vector[Int] = Random.shuffle(bitmaps.indices.toVector)
    /** Position in `order` of the bitmap allocations are currently taken from. Those before it are full */
    var position = 0
    /** The segment of that bitmap allocations are currently taken from */
    var segment: Option[Int] = None
    /** Indices handed out by this transaction, staged or not */
    var reserved: Set[Int] = Set()
    /** True once updateBits has added the transaction's updates to the bitmaps */
    var bitmapsUpdated = false
    private var reads: Map[Int, Promise[KeyValueObjectState]] = Map()

    def bitmapsRead: Set[Int] = synchronized(reads.keySet)

    /** The transaction's read of one bitmap, started on the first call. The read is issued outside every lock. */
    def read(client: AspenClient, bitmap: Int): Future[KeyValueObjectState] =
      val (promise, start) = synchronized:
        reads.get(bitmap) match
          case Some(p) => (p, false)
          case None =>
            val p = Promise[KeyValueObjectState]()
            reads += bitmap -> p
            (p, true)
      if start then
        promise.completeWith(client.read(bitmaps(bitmap), "FSIF allocation bitmap"))
      promise.future

  class Strategy(client: AspenClient, val indexCount: Int, val bitmaps: Vector[KeyValueObjectPointer])
    extends StoragePoolAllocationStrategy with Logging:

    private given ExecutionContext = client.clientContext

    val partition: FsifIndexPartition = FsifIndexPartition(indexCount, bitmaps.size)

    private def state(poolId: PoolId)(using t: Transaction): TxState =
      t.attachment((typeUUID, poolId))(new TxState(bitmaps))

    /** The bitmaps the transaction has read so far. For tests */
    private[allocation] def bitmapsRead(poolId: PoolId)(using t: Transaction): Set[Int] = state(poolId).bitmapsRead

    private def segmentBytes(kvos: KeyValueObjectState, segment: Int): Array[Byte] =
      kvos.contents(FsifIndexBitmap.segmentKey(segment)).value.bytes

    /** A free index in `segment` of `bitmap` that this transaction has not handed out */
    private def freeIndex(st: TxState, kvos: KeyValueObjectState, bitmap: Int, segment: Int): Option[Int] =
      val start = partition.start(bitmap)
      FsifIndexBitmap.freeBit(segmentBytes(kvos, segment), FsifIndexBitmap.usableBits(segment, partition.size(bitmap)),
        b => st.reserved.contains(start + FsifIndexBitmap.index(segment, b)))
        .map(b => start + FsifIndexBitmap.index(segment, b))

    private def reserve(poolId: PoolId)(using t: Transaction): Future[Array[Byte]] =
      val st = state(poolId)

      def attempt(): Future[Array[Byte]] =
        val position = st.synchronized(st.position)
        if position >= st.order.size then
          Future.failed(IndicesExhausted(poolId))
        else
          val bitmap = st.order(position)
          st.read(client, bitmap).flatMap: kvos =>
            val reserved = st.synchronized:
              // Another allocation of the transaction may have found this bitmap full meanwhile
              if st.position != position then
                None
              else
                val index = takeFrom(st, kvos, bitmap)
                if index.isEmpty then
                  st.position += 1
                  st.segment = None
                index
            reserved match
              case Some(index) => Future.successful(FsifIndexBitmap.storePointer(index))
              case None => attempt()

      attempt()

    /** Hands out a free index of `bitmap`, if it has one. Runs under the state's monitor */
    private def takeFrom(st: TxState, kvos: KeyValueObjectState, bitmap: Int): Option[Int] =
      val index = st.segment.flatMap(s => freeIndex(st, kvos, bitmap, s)).orElse:
        Random.shuffle((0 until FsifIndexBitmap.segmentsFor(partition.size(bitmap))).toList).iterator
          .flatMap(s => freeIndex(st, kvos, bitmap, s).map(i => (s, i)))
          .nextOption()
          .map: (s, i) =>
            st.segment = Some(s)
            i
      index.foreach(i => st.reserved += i)
      index

    override def createDataObjectPointer(poolId: PoolId)(using t: Transaction): Future[DataObjectPointer] =
      reserve(poolId).map(sp => new DataObjectPointer(ObjectId(UUID.randomUUID()), poolId, sp))

    override def createKeyValueObjectPointer(poolId: PoolId)(using t: Transaction): Future[KeyValueObjectPointer] =
      reserve(poolId).map(sp => new KeyValueObjectPointer(ObjectId(UUID.randomUUID()), poolId, sp))

    override def prepareCommit(poolId: PoolId, allocated: List[ObjectPointer], deleted: List[ObjectPointer],
                               deferRelease: Boolean)(using t: Transaction): Future[Unit] =
      // The indices are taken here so a bad pointer fails the transaction even when its release is deferred
      Future(deleted.map(p => FsifIndexBitmap.indexOf(p.storePointer, indexCount))).flatMap: deletedIndices =>
        if deferRelease && deletedIndices.nonEmpty then
          // The first FSIF hook enrolls one task for every FSIF pool: each enrollment updates the shared system task
          // registry, which a transaction may update only once
          val release = t.attachment(DeferredReleaseKey)(new DeferredRelease(enrollRelease()))
          release.covered.flatMap: covered =>
            if covered.get(poolId).contains(deletedIndices.toSet) then
              updateBits(poolId, allocated, Nil)
            else
              Future.failed(new IllegalStateException(s"FSIF pool $poolId: transaction ${t.id.uuid} gained " +
                s"deferred deletions after its release task was enrolled (covered: ${covered.get(poolId)}, " +
                s"deleted: ${deletedIndices.sorted})"))
        else
          updateBits(poolId, allocated, deletedIndices)

    /** Enrolls one FsifReleaseIndicesTask for the deletions of every FSIF pool the transaction deletes from and
      * returns the indices it covers, by pool. Runs outside the transaction's monitor.
      */
    private def enrollRelease()(using t: Transaction): Future[Map[PoolId, Set[Int]]] =
      Future.unit.flatMap: _ =>
        Future.sequence(t.deletedObjects.groupBy(_.poolId).toList.map: (pid, ptrs) =>
          client.getStoragePool(pid).map: pool =>
            pool.allocationStrategy match
              case s: Strategy =>
                val indices = ptrs.map(p => FsifIndexBitmap.indexOf(p.storePointer, s.indexCount))
                Some((pid, indices, indices.groupBy(s.partition.bitmapOf)))
              case _ => None)
        .flatMap: entries =>
          val pools = entries.flatten
          val release = pools.flatMap((pid, _, byBitmap) => byBitmap.map((b, indices) => (pid, b) -> indices)).toMap
          FsifReleaseIndicesTask.prepare(client, release)
            .map(_ => pools.map((pid, indices, _) => pid -> indices.toSet).toMap)

    /** Clears the bits of `indices` within the transaction, in one guarded update per bitmap they are in. Used by
      * FsifReleaseIndicesTask.
      */
    def prepareRelease(poolId: PoolId, indices: Seq[Int])(using t: Transaction): Future[Unit] =
      updateBits(poolId, Nil, indices)

    /** Reads the transaction's view of every bitmap that tracks one of the indices, sets the bits of `allocated` and
      * clears those of `released`, and adds one update to each bitmap, guarded by the revision of every segment key it
      * touches, changed or not. An already-set bit for an allocation throws IllegalStateException, failing the
      * transaction. An already-clear bit for a release is logged and skipped, but its segment stays guarded: a deleted
      * object exists at commit, so its allocation committed and set the bit, and a clear bit means this view may
      * predate that. The guard then aborts the transaction rather than leaking the index. Adds nothing when there is
      * nothing to allocate or release.
      */
    private def updateBits(poolId: PoolId, allocated: List[ObjectPointer], released: Seq[Int])
                          (using t: Transaction): Future[Unit] =
      if allocated.isEmpty && released.isEmpty then
        Future.unit
      else
        val st = state(poolId)
        Future:
          val allocatedIn = allocated.map(ptr => ptr -> FsifIndexBitmap.indexOf(ptr.storePointer, indexCount))
            .groupBy((_, index) => partition.bitmapOf(index))
          val releasedIn = released.groupBy(partition.bitmapOf)
          (allocatedIn, releasedIn)
        .flatMap: (allocatedIn, releasedIn) =>
          Future.traverse((allocatedIn.keySet ++ releasedIn.keySet).toList.sorted): bitmap =>
            st.read(client, bitmap).map: kvos =>
              bitmapUpdate(poolId, bitmap, kvos, allocatedIn.getOrElse(bitmap, Nil), releasedIn.getOrElse(bitmap, Nil))
        .map: updates =>
          st.synchronized:
            if st.bitmapsUpdated then
              throw new IllegalStateException(s"FSIF pool $poolId: bitmaps updated twice in transaction ${t.id.uuid}")
            st.bitmapsUpdated = true
          updates.foreach(u => t.update(bitmaps(u.bitmap), None, None, u.requirements, u.operations))

    private case class BitmapUpdate(bitmap: Int, requirements: List[KeyValueUpdate.KeyRevision],
                                    operations: List[Insert])

    /** The one update of `bitmap` for these allocations and releases, all of which it tracks. See updateBits */
    private def bitmapUpdate(poolId: PoolId, bitmap: Int, kvos: KeyValueObjectState,
                             allocated: List[(ObjectPointer, Int)], released: Seq[Int]): BitmapUpdate =
      val start = partition.start(bitmap)
      var guarded = Set[Int]()
      var changed = Map[Int, Array[Byte]]()
      def current(segment: Int): Array[Byte] = changed.getOrElse(segment, segmentBytes(kvos, segment))

      allocated.foreach: (ptr, index) =>
        val (segment, bit) = FsifIndexBitmap.locate(index - start)
        val bytes = current(segment)
        if FsifIndexBitmap.isSet(bytes, bit) then
          throw new IllegalStateException(s"FSIF pool $poolId: index $index of ${ptr.id} is already allocated")
        guarded += segment
        changed += segment -> FsifIndexBitmap.withBit(bytes, bit, true)

      released.foreach: index =>
        val (segment, bit) = FsifIndexBitmap.locate(index - start)
        val bytes = current(segment)
        guarded += segment
        if FsifIndexBitmap.isSet(bytes, bit) then
          changed += segment -> FsifIndexBitmap.withBit(bytes, bit, false)
        else
          logger.warn(s"FSIF pool $poolId: released index $index is clear in this transaction's view")

      val keys = guarded.toList.sorted.map(FsifIndexBitmap.segmentKey)
      BitmapUpdate(bitmap,
        keys.map(k => KeyValueUpdate.KeyRevision(k, kvos.contents(k).revision)),
        changed.toList.sortBy(_._1).map((s, bytes) => Insert(FsifIndexBitmap.segmentKey(s), bytes)))

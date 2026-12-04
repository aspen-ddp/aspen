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
  * `[0, indexCount)`, and the allocated indices are tracked in a bitmap KeyValue object (see FsifIndexBitmap) outside
  * the pool.
  *
  * A transaction reads the bitmap once per pool, on its first allocation or at commit. Its allocations take free
  * bits from one randomly chosen segment until that segment is full. At commit, one update to the bitmap sets the
  * bits of its staged allocations and clears those of its deletions, guarded by the revision of every segment key it
  * touches, so a concurrent change to one of those segments, or a view older than a deleted object's allocation,
  * aborts the transaction.
  *
  * A transaction that called `deferAllocationRelease()` leaves its deletions' bits set and instead enrolls one system
  * FsifReleaseIndicesTask, covering every FSIF pool it deletes from, that clears them later. The task exists iff the
  * delete commits, so no index leaks or is freed twice, but the indices stay unavailable until it runs.
  */
object FsifIndexAllocationStrategy extends StoragePoolAllocationStrategy.Factory with RegisteredTypeFactory:
  override val typeUUID: UUID = UUID.fromString("c3a8e5d1-4b7f-4f29-8e06-91d2b7a4f35c")

  final case class IndicesExhausted(poolId: PoolId) extends Exception(s"FSIF pool $poolId has no free index")

  /** [indexCount:4][bitmap pointer] */
  def encodeConfig(indexCount: Int, bitmap: KeyValueObjectPointer): Array[Byte] =
    int2byte(indexCount) ++ bitmap.toArray

  def decodeConfig(bytes: Array[Byte]): (Int, KeyValueObjectPointer) =
    val bb = ByteBuffer.wrap(bytes)
    val indexCount = bb.getInt()
    (indexCount, KeyValueObjectPointer(bb))

  /** Allocates a zeroed bitmap for `indexCount` indices from `allocator` and returns the pool-state entries that
    * select this strategy and name the bitmap.
    */
  def prepareBitmap(indexCount: Int, allocator: ObjectAllocator)(using t: Transaction): Future[Map[Key, Value]] =
    given ExecutionContext = allocator.client.clientContext
    allocator.allocateKeyValueObject(FsifIndexBitmap.zeroedContent(indexCount)).map: bitmap =>
      Map(StoragePoolState.AllocationStrategyKey -> Value(uuid2byte(typeUUID)),
          StoragePoolState.AllocationStrategyConfigKey -> Value(encodeConfig(indexCount, bitmap)))

  override def createStrategy(client: AspenClient,
                              pool: StoragePool,
                              configData: Option[Array[Byte]]): StoragePoolAllocationStrategy =
    configData match
      case None => throw new IllegalArgumentException(s"FSIF pool ${pool.poolId} has no allocation strategy config")
      case Some(bytes) =>
        val (indexCount, bitmap) = decodeConfig(bytes)
        new Strategy(client, indexCount, bitmap)

  /** Transaction attachment key, shared by every Strategy instance, for the transaction's one deferred release */
  private object DeferredReleaseKey

  /** The deferred indices of each FSIF pool, as enrolled in the transaction's one FsifReleaseIndicesTask */
  private final class DeferredRelease(val covered: Future[Map[PoolId, Set[Int]]])

  /** One transaction's view of one pool's bitmap. Guarded by its own monitor. */
  private final class TxState:
    private val readPromise = Promise[KeyValueObjectState]()
    private var readStarted = false
    /** The segment allocations are currently taken from */
    var segment: Option[Int] = None
    /** Indices handed out by this transaction, staged or not */
    var reserved: Set[Int] = Set()
    /** True once updateBits has added the transaction's one update to the bitmap */
    var bitmapUpdated = false

    /** The transaction's read of the bitmap, started on the first call. The read is issued outside every lock. */
    def read(client: AspenClient, bitmap: KeyValueObjectPointer): Future[KeyValueObjectState] =
      val start = synchronized:
        val first = !readStarted
        readStarted = true
        first
      if start then
        readPromise.completeWith(client.read(bitmap, "FSIF allocation bitmap"))
      readPromise.future

  class Strategy(client: AspenClient, val indexCount: Int, val bitmap: KeyValueObjectPointer)
    extends StoragePoolAllocationStrategy with Logging:

    private given ExecutionContext = client.clientContext

    private val segmentCount = FsifIndexBitmap.segmentsFor(indexCount)

    private def state(poolId: PoolId)(using t: Transaction): TxState =
      t.attachment((typeUUID, poolId))(new TxState)

    private def segmentBytes(kvos: KeyValueObjectState, segment: Int): Array[Byte] =
      kvos.contents(FsifIndexBitmap.segmentKey(segment)).value.bytes

    /** A free index of `segment` that this transaction has not handed out */
    private def freeIndex(st: TxState, kvos: KeyValueObjectState, segment: Int): Option[Int] =
      FsifIndexBitmap.freeBit(segmentBytes(kvos, segment), FsifIndexBitmap.usableBits(segment, indexCount),
        b => st.reserved.contains(FsifIndexBitmap.index(segment, b)))
        .map(b => FsifIndexBitmap.index(segment, b))

    private def reserve(poolId: PoolId)(using t: Transaction): Future[Array[Byte]] =
      val st = state(poolId)
      st.read(client, bitmap).map: kvos =>
        st.synchronized:
          val current = st.segment.flatMap(s => freeIndex(st, kvos, s))
          val index = current.orElse:
            Random.shuffle((0 until segmentCount).toList).iterator
              .flatMap(s => freeIndex(st, kvos, s).map(i => (s, i)))
              .nextOption()
              .map: (s, i) =>
                st.segment = Some(s)
                i
          index match
            case None => throw IndicesExhausted(poolId)
            case Some(i) =>
              st.reserved += i
              FsifIndexBitmap.storePointer(i)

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
              case s: Strategy => Some(pid -> ptrs.map(p => FsifIndexBitmap.indexOf(p.storePointer, s.indexCount)))
              case _ => None)
        .flatMap: entries =>
          val release = entries.flatten.toMap
          FsifReleaseIndicesTask.prepare(client, release).map(_ => release.map((pid, is) => pid -> is.toSet))

    /** Clears the bits of `indices` in one guarded update to the bitmap within the transaction. Used by
      * FsifReleaseIndicesTask.
      */
    def prepareRelease(poolId: PoolId, indices: Seq[Int])(using t: Transaction): Future[Unit] =
      updateBits(poolId, Nil, indices)

    /** Reads the transaction's view of the bitmap, sets the bits of `allocated` and clears those of `released`, and
      * adds one update guarded by the revision of every segment key it touches, changed or not. An already-set bit
      * for an allocation throws IllegalStateException, failing the transaction. An already-clear bit for a release
      * is logged and skipped, but its segment stays guarded: a deleted object exists at commit, so its allocation
      * committed and set the bit, and a clear bit means this view may predate that. The guard then aborts the
      * transaction rather than leaking the index. Adds nothing when there is nothing to allocate or release.
      */
    private def updateBits(poolId: PoolId, allocated: List[ObjectPointer], released: Seq[Int])
                          (using t: Transaction): Future[Unit] =
      if allocated.isEmpty && released.isEmpty then
        Future.unit
      else
        val st = state(poolId)
        st.read(client, bitmap).map: kvos =>
          st.synchronized:
            if st.bitmapUpdated then
              throw new IllegalStateException(s"FSIF pool $poolId: bitmap updated twice in transaction ${t.id.uuid}")
            st.bitmapUpdated = true
          var guarded = Set[Int]()
          var changed = Map[Int, Array[Byte]]()
          def current(segment: Int): Array[Byte] = changed.getOrElse(segment, segmentBytes(kvos, segment))

          allocated.foreach: ptr =>
            val index = FsifIndexBitmap.indexOf(ptr.storePointer, indexCount)
            val (segment, bit) = FsifIndexBitmap.locate(index)
            val bytes = current(segment)
            if FsifIndexBitmap.isSet(bytes, bit) then
              throw new IllegalStateException(s"FSIF pool $poolId: index $index of ${ptr.id} is already allocated")
            guarded += segment
            changed += segment -> FsifIndexBitmap.withBit(bytes, bit, true)

          released.foreach: index =>
            val (segment, bit) = FsifIndexBitmap.locate(index)
            val bytes = current(segment)
            guarded += segment
            if FsifIndexBitmap.isSet(bytes, bit) then
              changed += segment -> FsifIndexBitmap.withBit(bytes, bit, false)
            else
              logger.warn(s"FSIF pool $poolId: released index $index is clear in this transaction's view")

          val keys = guarded.toList.sorted.map(FsifIndexBitmap.segmentKey)
          t.update(bitmap, None, None,
            keys.map(k => KeyValueUpdate.KeyRevision(k, kvos.contents(k).revision)),
            changed.toList.sortBy(_._1).map((s, bytes) => Insert(FsifIndexBitmap.segmentKey(s), bytes)))

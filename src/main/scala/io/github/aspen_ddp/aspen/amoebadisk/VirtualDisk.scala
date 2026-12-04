package io.github.aspen_ddp.aspen.amoebadisk

import java.util.{Arrays, UUID}

import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectRangeState, DataObjectState, InvalidObject, ObjectAllocator,
  ObjectReader, RangedWrite, StopRetrying}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, LruTierCache, TierCache}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager.ScheduledTask
import io.github.aspen_ddp.aspen.amoebadisk.BlockCommitter.{DataCommit, DataInput, MapEntry, MapResult, PendingDelete}
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskError.*

import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** A virtual disk served by its single owner, write-through or write-back (`DiskSettings.writeCache`).
  *
  * On a write-through disk a write or unmap completes once everything it changed is committed. Each write is treated
  * as FUA, so it commits at once, and those arriving during a block's commit share the next one. The rest of this
  * describes a write-back disk, whose mechanisms a write-through one shares.
  *
  * Writes complete once they are in `BlockState.dirty`. Background writeback commits each block's dirty data after
  * `coalesceWindow`, or at once for FLUSH, FUA and a block dirty from end to end. When the waiting blocks hold more
  * than `dirtySoftLimit`, the fullest are written back early. A FLUSH hurries only the blocks it waits for. Each block
  * has at most one commit in flight and blocks commit in parallel. Blocks without an object are created by map
  * transactions, one at a time per disk, each batching every such block waiting at the time. Every commit shared-locks
  * the fence at the revision this owner took ownership at.
  *
  * All state is guarded by this object's monitor, except that `state` is read without it. Aspen calls and promise
  * completions are collected while holding it (see `locked`) and run after it is released. In-flight commit data stays
  * in `BlockState.dirty` until the commit succeeds, so a read's overlay is just the dirty pieces in its range.
  *
  * Committed bytes are held in a bounded `CleanCache`, always at the block's known revision. Reads fetch only what
  * neither cache holds. A read that `SequentialDetector` finds continuing a stream adds readahead, within the same
  * block object, to the same fetch.
  *
  * A block's revision is learned with a settled read, since an ordinary one can miss what the previous owner flushed
  * just before the takeover (see `acquire`). Fetches after that are ordinary and checked against the known revision.
  *
  * A failed commit is resolved before the block's next transaction is built. If the fence has moved, another owner
  * has taken the disk and it is `Fenced`. Otherwise the block's current revision shows whether the transaction
  * committed after all; if it didn't, the commit is retried with the client's backoff. A block at any other revision
  * than these two fails the disk, unless its known revision was only learned from a read. A failed map transaction
  * is retried, adopting the object of any block that an earlier attempt did add. Once the disk is no longer
  * `Serving`, every pending and later request fails with the stop error, and no transaction is started.
  *
  * UNMAP drops the dirty data of each block it covers entirely and makes it read as zeros at once. Its object, if it
  * has one, and its map entry are deleted by a later map transaction, once any commit in flight on the block has
  * ended: a data commit the unmap supersedes is not retried, and an object a superseded map attempt created is deleted
  * too. A block written again first gets a new object in the same transaction that deletes the old one. FLUSH waits
  * for the deletions, and so does a FUA or FLUSH that was waiting on a write the unmap dropped. A piece of a block
  * that UNMAP covers only in part is zeroed by an ordinary dirty write, unless the block already reads as zeros.
  *
  * Writes wait only while the dirty total is at `dirtyHardLimit`, until writeback brings it below.
  *
  * Reads complete only under the `OwnerLease`, checked once all their bytes are there. One that finds it expired waits
  * for a renewal. `renewLease` runs every `leaseRenewInterval`, so it is also how an idle owner learns that it was
  * fenced. An owner of an alua disk that has not renewed it for `stepDownAfter` gives the disk up, so that its
  * initiators turn to another host. Writes need no lease: their commits lock the fence.
  *
  * A disk that has failed goes on reading its fence, as it may still be the owner. It becomes `Fenced` as a serving one
  * would, but never serves again.
  */
final class VirtualDisk private (val client: AspenClient,
                                 val info: DiskInfo,
                                 private[amoebadisk] val takeover: DiskCatalog.Takeover,
                                 blockMap: BlockMap,
                                 allocator: ObjectAllocator,
                                 config: AmoebaDiskConfig,
                                 leaseStart: Long) extends BlockDevice:
  import VirtualDisk.*

  private given ExecutionContext = client.clientContext

  private val fenceRevision = takeover.revision
  private val writeThrough = info.settings.writeCache == WriteCache.WriteThrough

  @volatile private var currentGeometry: DiskGeometry = info.geometry

  def geometry: DiskGeometry = currentGeometry

  private val blocks = mutable.HashMap[Long, BlockState]()
  private var nextSeq = 0L
  /** Sum of every block's dirty bytes */
  private var dirtyTotal = 0L
  /** Sum of the dirty bytes of the blocks whose timer is set, kept by `countWaiting` */
  private var waitingTotal = 0L
  /** Written under the monitor. Volatile for `state`, which each command of an alua disk reads on its ring's thread */
  @volatile private var stopped: Option[AmoebaDiskError] = None
  private var mapTxRunning = false
  /** Set under the monitor to start a map transaction once the current monitor section is done, so that every
    * block it makes ready joins one batch
    */
  private var mapKickRequested = false
  /** Blocks without an object whose dirty data waits for the next map transaction */
  private val awaitingMap = mutable.TreeSet[Long]()
  /** Mapped blocks waiting for a free data transaction slot */
  private val awaitingData = mutable.LinkedHashSet[Long]()
  private var dataTxRunning = 0
  private var counters = Stats(0, 0, 0, 0, 0, 0, 0, 0, 0)
  private val cleanCache = CleanCache(config.cleanCacheBytes)
  private val detector =
    SequentialDetector(initialWindow = 4 * info.geometry.logicalBlockSize, maxWindow = config.maxReadahead)
  private var fetches = 0L
  /** Reads waiting on I/O. Stopping the disk fails them */
  private val pendingReads = mutable.HashSet[Promise[Array[Byte]]]()
  /** Unmapped blocks whose map entry, if they have one, waits for a map transaction to delete it with its object */
  private val pendingDeletes = mutable.TreeMap[Long, PendingDelete]()
  private var nextDeleteSeq = 0L
  /** Seqs of the deletions not yet done, whether pending or in the running map transaction */
  private val outstandingDeletes = mutable.TreeSet[Long]()
  /** FLUSHes, write-through unmaps and superseded writes waiting for every deletion up to a seq */
  private val deleteWaiters = ListBuffer[(Long, Promise[Unit])]()
  /** Writes waiting for the dirty total to drop below `dirtyHardLimit` */
  private val throttled = ListBuffer[Promise[Unit]]()
  private val lease = OwnerLease(config.leaseDuration, leaseStart, config.nanoTime)
  private var renewalTimer: Option[ScheduledTask] = None
  /** The renewal in progress */
  private var renewing: Option[Future[Unit]] = None
  /** The lease was logged as lapsed, and no renewal has succeeded since. Under the monitor */
  private var lapseLogged = false

  private[amoebadisk] def dirtyBytes: Long = synchronized(dirtyTotal)
  private[amoebadisk] def waitingBytes: Long = synchronized(waitingTotal)
  private[amoebadisk] def mapTxInFlight: Boolean = synchronized(mapTxRunning)
  private[amoebadisk] def stats: Stats = synchronized(counters)
  /** Number of `readRanges` calls made by reads */
  private[amoebadisk] def fetchCount: Long = synchronized(fetches)
  private[amoebadisk] def cleanBytes(index: Long): Long = synchronized(cleanCache.get(index).map(_.bytes).getOrElse(0L))
  private[amoebadisk] def dropClean(index: Long): Unit = synchronized(cleanCache.invalidate(index))
  /** Performs every read fetch, with the given reader. Tests replace it to simulate a store serving an older revision */
  @volatile private[amoebadisk] var rangeReader: RangeReader = (reader, ptr, ranges) => reader.readRanges(ptr, ranges)
  /** Performs each lease renewal's read of the fence, with the given reader. Tests replace it to fail or hold one */
  @volatile private[amoebadisk] var fenceReader: ObjectReader => Future[DataObjectState] =
    _.read(info.fencePointer, s"Lease of virtual disk ${info.name}")
  /** Called as each map or data transaction starts, which proceeds once the result completes. Tests use it to
    * hold commits in flight and to see them start
    */
  @volatile private[amoebadisk] var commitGate: () => Future[Unit] = () => Future.unit
  /** Called as each data or map commit attempt starts, before it resolves anything. Tests use it to hold a retry */
  @volatile private[amoebadisk] var attemptGate: () => Future[Unit] = () => Future.unit
  /** Called before a map attempt looks up the object a deletion removes. Tests use it to hold a batch */
  @volatile private[amoebadisk] var deleteLookupGate: () => Future[Unit] = () => Future.unit
  /** Called by each read that needs I/O, once its overlay is taken. Tests use it to hold a read */
  @volatile private[amoebadisk] var readGate: () => Future[Unit] = () => Future.unit
  /** Makes the next successful data or map transaction report a failure, as a commit whose outcome was lost would */
  @volatile private[amoebadisk] var failNextCommitAfterSuccess: Boolean = false
  private[amoebadisk] def blockPointer(index: Long): Option[DataObjectPointer] =
    synchronized(blocks.get(index).flatMap(_.pointer))
  /** The block's map entry, as this owner's map knows it */
  private[amoebadisk] def lookupBlock(index: Long): Future[Option[DataObjectPointer]] = blockMap.lookup(index)

  /** Lock-free */
  def state: DiskState =
    stopped match
      case None => DiskState.Serving
      case Some(Fenced) => DiskState.Fenced
      case Some(DiskFailed(reason)) => DiskState.Failed(reason)
      case Some(other) => DiskState.Failed(other.getMessage)

  // ---- BlockDevice ----

  def read(offset: Long, length: Int): Future[Array[Byte]] =
    val geom = currentGeometry
    geom.validate(offset, length) match
      case Some(err) => Future.failed(err)
      case None =>
        val readahead = if length == 0 then 0 else synchronized(detector.onRead(offset, length))
        // The readahead stays within the block object holding the request's end, and within the disk
        def fetchEnd(seg: BlockSegment): Int =
          val end = seg.offsetInBlock + seg.length
          if seg.offsetInRequest + seg.length < length || readahead == 0 then
            end
          else
            val blockEnd = math.min(geom.blockObjectSize.toLong, geom.size - seg.blockIndex * geom.blockObjectSize)
            math.min(end.toLong + readahead, blockEnd).toInt
        val bytes = geom.segments(offset, length) match
          case Nil => Future.successful(Array.emptyByteArray)
          case seg :: Nil => readSegment(seg, fetchEnd(seg))
          case segs =>
            val result = new Array[Byte](length)
            Future.sequence(segs.map: seg =>
              readSegment(seg, fetchEnd(seg)).map: bytes =>
                System.arraycopy(bytes, 0, result, seg.offsetInRequest, seg.length)
            ).map(_ => result)
        leased(bytes)

  /** Completes with the read's bytes once the lease is valid, which is checked only when they are all there */
  private def leased(bytes: Future[Array[Byte]]): Future[Array[Byte]] =
    if bytes.isCompleted && lease.valid then
      bytes
    else
      // The check runs on the thread that completes the read
      bytes.flatMap(_ => if lease.valid then bytes else lease.whenValid.flatMap(_ => bytes))(
        using ExecutionContext.parasitic)

  def write(offset: Long, data: Array[Byte], fua: Boolean): Future[Unit] =
    val geom = currentGeometry
    geom.validate(offset, data.length) match
      case Some(err) => Future.failed(err)
      case None => locked:
        stopped match
          case Some(err) => Future.failed(err)
          case None =>
            val durable = fua || writeThrough
            nextSeq += 1
            val seq = nextSeq
            val segs = geom.segments(offset, data.length)
            val waits = segs.map: seg =>
              // put copies the bytes, so a single segment can hand over the caller's array
              val bytes =
                if segs.size == 1 then data
                else Arrays.copyOfRange(data, seg.offsetInRequest, seg.offsetInRequest + seg.length)
              putDirty(seg.blockIndex, block(seg.blockIndex), seg.offsetInBlock, bytes, seq, durable)
            val throttle = throttleWrite()
            if durable then Future.sequence(waits).flatMap(_ => throttle) else throttle

  def flush(): Future[Unit] = locked:
    stopped match
      case Some(err) => Future.failed(err)
      case None =>
        // dirty keeps an in-flight commit's pieces (or newer ones over them), so its maxSeq covers that commit too
        val targets = blocks.toList.filter((_, st) => !st.dirty.isEmpty)
        val deletes = awaitDeletes(nextDeleteSeq)
        if targets.isEmpty && deletes.isEmpty then
          Future.unit
        else
          val waits = targets.map((_, st) => st.awaitCommitted(st.dirty.maxSeq)) ++ deletes
          targets.foreach((b, st) => kick(b, st))
          if pendingDeletes.nonEmpty then
            mapKickRequested = true
          Future.sequence(waits).map(_ => ())

  /** Every covered byte reads as zero once this completes, and on a write-through disk stays so after a crash. Each
    * block the ranges cover entirely is unmapped: its object is deleted by a later map transaction, which FLUSH waits
    * for. Each other covered piece is zeroed by a write, as a non-FUA `write` would, unless its block holds nothing
    * that could read as non-zero. Blocks with such a piece whose map entry is not yet known are looked up first, and
    * everything is then applied in one monitor section. Such an unmap therefore takes effect only after that lookup,
    * so a write that overlaps it in time may be applied before it; SCSI does not order overlapping commands, so either
    * outcome is allowed.
    */
  def unmap(ranges: List[(Long, Long)]): Future[Unit] =
    val geom = currentGeometry
    ranges.view.flatMap((offset, length) => geom.validate(offset, length)).headOption match
      case Some(err) => Future.failed(err)
      case None =>
        val toLookUp = synchronized:
          if stopped.isEmpty then
            val whole = fullyCovered(geom, ranges).toSet
            partialPieces(geom, ranges).map(_.blockIndex).distinct.filter(b => !whole.contains(b))
              .map(b => (b, block(b))).filter((_, st) => !st.lookedUp)
          else
            Nil
        if toLookUp.isEmpty then
          locked(applyUnmap(ranges))
        else
          Future.sequence(toLookUp.map((b, st) => Future.delegate(ensureLookedUp(b, st)))).transformWith:
            case Success(_) => locked(applyUnmap(ranges))
            case Failure(e) => locked:
              fail(s"map lookup for unmap failed: $e")
              Future.failed(stopped.get)

  /** Commits the new size to the disk's config, then serves it. The config is re-read first: when its size already
    * equals `newSize` (a grow committed earlier whose reply was lost, or one done through `DiskCatalog.grow`), that
    * size is adopted without a commit. A stored size larger than `newSize` fails with `InvalidGeometry`. Requests in
    * progress are unaffected
    */
  def grow(newSize: Long): Future[Unit] =
    synchronized(stopped) match
      case Some(err) => Future.failed(err)
      case None =>
        DiskCatalog.grow(client, info.name, newSize).map(grown => adoptSize(grown.geometry.size))

  /** Serves `size`, which the disk's config already has, unless it is smaller than the size served now */
  private[amoebadisk] def adoptSize(size: Long): Unit = synchronized:
    if size > currentGeometry.size then
      currentGeometry = currentGeometry.copy(size = size)

  def close(): Unit = locked(stop(Fenced))

  // ---- Monitor helpers ----

  /** Work collected under the monitor and run once it is released */
  private final class Deferred:
    private val actions = ListBuffer[() => Unit]()
    def add(f: => Unit): Unit = actions += (() => f)
    def run(): Unit = actions.foreach(_())

  private def locked[A](f: Deferred ?=> A): A =
    val d = Deferred()
    val r = synchronized:
      val r = f(using d)
      if mapKickRequested then
        mapKickRequested = false
        kickMap()(using d)
      r
    d.run()
    r

  private def later(f: => Unit)(using d: Deferred): Unit = d.add(f)

  /** Starts Aspen work after the monitor is released, on the client's context rather than the caller's thread, so
    * that a write's acknowledgment never waits on building a transaction
    */
  private def launch(f: => Unit)(using Deferred): Unit = later(summon[ExecutionContext].execute(() => f))

  private def block(index: Long): BlockState = blocks.getOrElseUpdate(index, BlockState())

  /** Whether the disk may still own its fence, as far as it knows: it serves, or has failed. Under the monitor */
  private def mayOwnFence: Boolean = !stopped.contains(Fenced)

  /** A disk that has failed can still become `Fenced`, but nothing else changes then: it has no requests left */
  private def stop(err: AmoebaDiskError)(using Deferred): Unit =
    val first = stopped.isEmpty
    if first || err == Fenced then
      stopped = Some(err)
    if !mayOwnFence then
      renewalTimer.foreach(_.cancel())
      renewalTimer = None
    if first then
      later(lease.stop(err))
      blocks.values.foreach: st =>
        st.timer.foreach(_.cancel())
        st.timer = None
        countWaiting(st)
        st.takeAllWaiters().foreach(p => later(p.failure(err)))
      blocks.clear()
      pendingReads.foreach(p => later(p.tryFailure(err)))
      pendingReads.clear()
      cleanCache.clear()
      awaitingMap.clear()
      awaitingData.clear()
      dirtyTotal = 0
      throttled.foreach(p => later(p.tryFailure(err)))
      throttled.clear()
      deleteWaiters.foreach((_, p) => later(p.tryFailure(err)))
      deleteWaiters.clear()
      pendingDeletes.clear()
      outstandingDeletes.clear()

  /** A failed writeback lookup stops the disk */
  private def fail(reason: String)(using Deferred): Unit = stop(DiskFailed(reason))

  // ---- Writeback scheduling (all under the monitor) ----

  /** A commit, lookup or queued map/data transaction will reschedule the block when it completes */
  private def busy(b: Long, st: BlockState): Boolean =
    st.inFlight.nonEmpty || st.lookupInFlight || awaitingMap.contains(b) || awaitingData.contains(b)

  private def urgent(st: BlockState): Boolean =
    // Dirty pieces do not overlap, so this many bytes cover the whole block
    val full = st.dirty.bytes >= currentGeometry.blockObjectSize
    config.coalesceWindow.length == 0 || st.hasWaiters || full || dirtyTotal >= config.dirtyHardLimit

  /** The block has new dirty data. Its map lookup, if still needed, comes before the coalescing window */
  private def dirtied(b: Long, st: BlockState, urgent: Boolean)(using Deferred): Unit =
    if !st.lookedUp then
      startLookup(b, st)
    else if urgent || this.urgent(st) then
      kick(b, st)
    else
      armTimer(b, st)
      if waitingTotal > config.dirtySoftLimit then
        relieveWaiting()

  /** Writes back the waiting blocks with the most dirty data, whose transactions carry the most, until the rest hold
    * at most 3/4 of the soft limit. Stopping at the limit itself would scan the blocks again a write or two later
    */
  private def relieveWaiting()(using Deferred): Unit =
    val target = config.dirtySoftLimit / 4 * 3
    val fullestFirst = blocks.toVector.filter((_, st) => st.timer.nonEmpty).sortBy((_, st) => -st.dirty.bytes)
    fullestFirst.iterator.takeWhile(_ => waitingTotal > target).foreach((b, st) => kick(b, st))

  /** Looks the block up, then treats its dirty data as new. FUA and flush waiters keep it urgent meanwhile */
  private def startLookup(b: Long, st: BlockState)(using Deferred): Unit =
    if !st.lookupInFlight then
      st.lookupInFlight = true
      launch:
        Future.delegate(ensureLookedUp(b, st)).onComplete: r =>
          locked:
            st.lookupInFlight = false
            if stopped.isEmpty then
              r match
                case Success(_) => if !st.dirty.isEmpty then dirtied(b, st, urgent = false)
                case Failure(e) => fail(s"map lookup of block $b failed: $e")

  /** Brings the block's share of `waitingTotal` up to date. Called after any change to its timer, or to its dirty data
    * while the timer may be set. Under the monitor
    */
  private def countWaiting(st: BlockState): Unit =
    val now = if st.timer.nonEmpty then st.dirty.bytes else 0L
    waitingTotal += now - st.waiting
    st.waiting = now

  private def armTimer(b: Long, st: BlockState)(using Deferred): Unit =
    if st.timer.isEmpty && !busy(b, st) then
      st.timerSeq += 1
      val mine = st.timerSeq
      val task = client.backgroundTaskManager.schedule(config.coalesceWindow) {
        locked:
          if st.timerSeq == mine && st.timer.nonEmpty then
            st.timer = None
            countWaiting(st)
            kick(b, st)
      }
      st.timer = Some(task)
    countWaiting(st)

  /** Starts writing the block back now, unless something already in progress will */
  private def kick(b: Long, st: BlockState)(using Deferred): Unit =
    st.timer.foreach(_.cancel())
    st.timer = None
    countWaiting(st)
    if stopped.isEmpty && !busy(b, st) && !st.dirty.isEmpty then
      if !st.lookedUp then
        startLookup(b, st)
      else if st.pointer.isEmpty then
        awaitingMap += b
        mapKickRequested = true
      else if dataTxRunning < config.maxInFlightDataTx then
        startDataTx(b, st)
      else
        awaitingData += b

  private def ensureLookedUp(b: Long, st: BlockState): Future[Unit] =
    if synchronized(st.lookedUp) then
      Future.unit
    else
      blockMap.lookup(b).map: ptr =>
        synchronized:
          if !st.lookedUp then
            st.lookedUp = true
            st.pointer = ptr

  /** The commit of `snap` succeeded */
  private def committed(b: Long, st: BlockState, snap: SegmentSnapshot)(using Deferred): Unit =
    val before = st.dirty.bytes
    st.dirty.removeUpTo(snap.maxSeq)
    dirtyTotal -= before - st.dirty.bytes
    st.committedSeq = math.max(st.committedSeq, snap.maxSeq)
    st.generation += 1
    st.inFlight = None
    st.takeSatisfied().foreach(p => later(p.success(())))
    releaseThrottled()
    if !st.dirty.isEmpty then
      dirtied(b, st, urgent = false)

  /** Adds a write's piece to the block's dirty data. With `fua`, completes once it is committed. Under the monitor */
  private def putDirty(b: Long, st: BlockState, offsetInBlock: Int, bytes: Array[Byte], seq: Long, fua: Boolean)
                      (using Deferred): Future[Unit] =
    if st.inFlight.nonEmpty then
      counters = counters.copy(writesDuringCommit = counters.writesDuringCommit + 1)
    val before = st.dirty.bytes
    st.dirty.put(offsetInBlock, bytes, seq)
    dirtyTotal += st.dirty.bytes - before
    val wait = if fua then st.awaitCommitted(seq) else Future.unit
    dirtied(b, st, urgent = fua)
    wait

  /** Completes once the dirty total is below `dirtyHardLimit`. Under the monitor */
  private def throttleWrite()(using Deferred): Future[Unit] =
    if dirtyTotal >= config.dirtyHardLimit then
      val p = Promise[Unit]()
      throttled += p
      // Writeback has to make room now, so no block waits out its coalescing window
      blocks.foreach((b, st) => if st.timer.nonEmpty then kick(b, st))
      p.future
    else
      Future.unit

  private def releaseThrottled()(using Deferred): Unit =
    if throttled.nonEmpty && dirtyTotal < config.dirtyHardLimit then
      throttled.foreach(p => later(p.trySuccess(())))
      throttled.clear()

  // ---- UNMAP ----

  /** Unmaps the whole blocks and zeroes the other pieces. On a write-through disk, completes once the zeros are
    * committed and the deletions done. Under the monitor
    */
  private def applyUnmap(ranges: List[(Long, Long)])(using Deferred): Future[Unit] =
    stopped match
      case Some(err) => Future.failed(err)
      case None =>
        // The size as of now: after a grow since validation, an old short last block is no longer whole
        val current = currentGeometry
        val whole = fullyCovered(current, ranges)
        whole.foreach(unmapBlock)
        val wholeSet = whole.toSet
        nextSeq += 1
        val seq = nextSeq
        // A block with no object, no dirty data and no commit that could create one already reads as zeros. One
        // whose map entry is still unknown is zeroed all the same
        val zeroed = partialPieces(current, ranges).filter: seg =>
          val st = block(seg.blockIndex)
          !wholeSet.contains(seg.blockIndex) &&
            !(st.lookedUp && st.pointer.isEmpty && st.dirty.isEmpty && st.inFlight.isEmpty)
        val waits = zeroed.map: seg =>
          putDirty(seg.blockIndex, block(seg.blockIndex), seg.offsetInBlock, new Array[Byte](seg.length), seq,
            fua = writeThrough)
        releaseThrottled()
        val throttle = if zeroed.nonEmpty then throttleWrite() else Future.unit
        if writeThrough then
          // Even when this queued no deletion: a block that already reads as zeros may owe it to an earlier unmap whose
          // deletion is still pending or in a running map transaction. Every later deletion has a higher seq
          Future.sequence(waits ++ awaitDeletes(nextDeleteSeq)).flatMap(_ => throttle)
        else
          throttle

  /** Every block entirely covered by one of the ranges, each once */
  private def fullyCovered(geom: DiskGeometry, ranges: List[(Long, Long)]): List[Long] =
    ranges.flatMap((offset, length) => geom.blocksFullyCovered(offset, length)).distinct

  /** The first and last segments of each range. Every segment between them covers its block entirely */
  private def partialPieces(geom: DiskGeometry, ranges: List[(Long, Long)]): List[BlockSegment] =
    val bos = geom.blockObjectSize
    ranges.flatMap: (offset, length) =>
      if length == 0 then
        Nil
      else
        val end = offset + length
        val headEnd = math.min(end, (offset / bos + 1) * bos)
        val tailStart = math.max(headEnd, (end - 1) / bos * bos)
        val head = geom.segments(offset, (headEnd - offset).toInt)
        val tail = if tailStart < end then geom.segments(tailStart, (end - tailStart).toInt) else Nil
        head ++ tail

  /** Drops the block's dirty data and makes it read as zeros. Unless it is known to have no object, the next map
    * transaction that can deletes the one in the map, waiting for a commit in flight on the block to end first. Its
    * FUA and FLUSH waiters complete once the deletions are done. Under the monitor
    */
  private def unmapBlock(b: Long)(using Deferred): Unit =
    val st = block(b)
    st.unmaps += 1
    st.timer.foreach(_.cancel())
    st.timer = None
    dirtyTotal -= st.dirty.bytes
    st.dirty.removeUpTo(Long.MaxValue)
    countWaiting(st)
    // Its writes are superseded and will never be committed
    st.committedSeq = math.max(st.committedSeq, nextSeq)
    val superseded = st.takeSatisfied()
    awaitingMap.remove(b)
    awaitingData.remove(b)
    // A commit in flight may yet create or change an object, which then has to be deleted too
    val mayBeMapped = !st.lookedUp || st.pointer.nonEmpty || st.inFlight.nonEmpty
    st.lookedUp = true
    st.pointer = None
    forgetRevision(b, st)
    // A fetch in progress caches nothing
    st.generation += 1
    if mayBeMapped && !pendingDeletes.contains(b) then
      queueDelete(b, refresh = false)
    if pendingDeletes.contains(b) then
      mapKickRequested = true
    // The superseded writes are durable only once the block's old object is gone: until then a crash would leave it
    // reading its earlier contents. Waiting for every outstanding deletion covers one already in a map transaction
    if superseded.nonEmpty then
      awaitDeletes(nextDeleteSeq) match
        case None => superseded.foreach(p => later(p.success(())))
        case Some(deleted) => superseded.foreach(p => later(p.completeWith(deleted)))

  private def queueDelete(b: Long, refresh: Boolean): Unit =
    nextDeleteSeq += 1
    pendingDeletes(b) = PendingDelete(nextDeleteSeq, refresh)
    outstandingDeletes += nextDeleteSeq

  /** Completes once every deletion up to `seq` is done, or None if they all are */
  private def awaitDeletes(seq: Long): Option[Future[Unit]] =
    if outstandingDeletes.headOption.exists(_ <= seq) then
      val p = Promise[Unit]()
      deleteWaiters += ((seq, p))
      Some(p.future)
    else
      None

  private def deleteDone(pd: PendingDelete)(using Deferred): Unit =
    outstandingDeletes -= pd.seq
    val first = outstandingDeletes.headOption
    val (done, waiting) = deleteWaiters.partition((seq, _) => first.forall(_ > seq))
    done.foreach((_, p) => later(p.trySuccess(())))
    deleteWaiters.clear()
    deleteWaiters ++= waiting

  /** A map entry superseded by an unmap leaves its batch. An attempt may have created an object for it, so its
    * deletion goes back to the pending ones, reading the map entry again. Under the monitor
    */
  private def requeueDelete(e: MapEntry): Unit =
    pendingDeletes.get(e.index).toList ++ e.delete match
      case Nil => queueDelete(e.index, refresh = true)
      case ds =>
        val seq = ds.map(_.seq).min
        ds.foreach(d => if d.seq != seq then outstandingDeletes -= d.seq)
        pendingDeletes(e.index) = PendingDelete(seq, refresh = true)

  /** Succeeds while this owner still holds the fence. Once another owner has taken it, the disk stops and this fails
    * with StopRetrying(Fenced). A failed read of the fence fails with that read's error
    */
  private def fenceHeld(): Future[Unit] =
    client.read(info.fencePointer).flatMap: fence =>
      if fence.revision != fenceRevision then
        locked(stop(Fenced))
        Future.failed(StopRetrying(Fenced))
      else
        Future.unit

  /** Forgets a revision learned from a read, and what was cached at it, so the block learns it again. Under the
    * monitor
    */
  private def forgetRevision(b: Long, st: BlockState): Unit =
    st.revision = None
    st.length = None
    st.revisionLearned = false
    cleanCache.invalidate(b)

  // ---- Lease ----

  /** Renews the lease with a settled read of the fence, or joins the renewal in progress. Never fails. If the fence has
    * moved or is gone, the disk stops with `Fenced`. A read that fails leaves the lease as it was. Does nothing
    * once the disk is `Fenced`
    */
  private[amoebadisk] def renewLease(): Future[Unit] =
    val done = Promise[Unit]()
    val running = locked:
      if !mayOwnFence then
        Some(Future.unit)
      else
        val current = renewing
        if current.isEmpty then
          renewing = Some(done.future)
          renewalTimer.foreach(_.cancel())
          renewalTimer = None
        current
    running.getOrElse:
      // Read before the fence is: another owner may take the disk at any time after that
      val began = config.nanoTime()
      Future.delegate(fenceReader(client.settledReaderBy(RenewalTimeout.fromNow))).onComplete: r =>
        locked:
          renewing = None
          r match
            case Success(fence) if fence.revision == fenceRevision =>
              logRenewed(began)
              later(lease.renewed(began))
            case Success(_) | Failure(_: InvalidObject) => stop(Fenced)
            case Failure(e) =>
              stepDownIfDue(e)
              logIfLapsed(e)
          scheduleRenewal(began)
          later(done.success(()))
      done.future

  /** Under the monitor */
  private def stepDownIfDue(cause: Throwable)(using Deferred): Unit =
    val since = config.nanoTime() - lease.lastRenewal
    if mayOwnFence && info.settings.access == DiskAccess.Alua && since > config.stepDownAfter.toNanos then
      scribe.warn(s"virtual disk ${info.name}: giving the disk up, as its lease was last renewed " +
        s"${since.nanos.toSeconds} s ago. The last attempt failed: $cause")
      stop(Fenced)

  /** A renewal failed. Says once why the disk's reads are held. Under the monitor */
  private def logIfLapsed(cause: Throwable): Unit =
    if stopped.isEmpty && !lapseLogged && !lease.valid then
      lapseLogged = true
      scribe.warn(s"virtual disk ${info.name}: its lease has lapsed, so reads wait until it is renewed. The last " +
        s"attempt failed: $cause")

  /** The renewal begun at `began` succeeded. Called before the lease knows of it. Under the monitor */
  private def logRenewed(began: Long): Unit =
    if lapseLogged then
      lapseLogged = false
      if stopped.isEmpty then
        scribe.info(s"virtual disk ${info.name}: its lease is renewed, " +
          s"${(began - lease.lastRenewal).nanos.toSeconds} s after the renewal before")

  /** Schedules the renewal that follows one begun at `began`, at once if it is already due. Under the monitor */
  private def scheduleRenewal(began: Long): Unit =
    if mayOwnFence then
      val delay = math.max(0L, config.leaseRenewInterval.toNanos - (config.nanoTime() - began))
      renewalTimer = Some(client.backgroundTaskManager.schedule(delay.nanos)(renewLease()))

  // ---- Data transactions ----

  private def startDataTx(b: Long, st: BlockState)(using Deferred): Unit =
    // Marks the block busy until the commit loop is done. Each attempt takes its own snapshot
    st.inFlight = Some(st.dirty.snapshot)
    dataTxRunning += 1
    counters = counters.copy(maxConcurrentDataTx = math.max(counters.maxConcurrentDataTx, dataTxRunning))
    launch(committer.commitBlock(b, st, st.unmaps))

  /** What an attempt commits and the block state it is built on, unless the block has been unmapped since `epoch`.
    * That ends the commit loop. Under the monitor
    */
  private def dataInput(b: Long, st: BlockState, epoch: Long)(using Deferred): Option[DataInput] =
    if st.unmaps != epoch then
      dataSuperseded(b, st)
      None
    else
      val snap = st.dirty.snapshot
      st.inFlight = Some(snap)
      Some(DataInput(st.pointer.get, st.revision, st.length, cleanPieces(b), snap,
        learned = st.revision.isEmpty || st.revisionLearned, epoch))

  /** The block's commit of `input` succeeded, which ends its commit loop */
  private def dataCommitted(b: Long, st: BlockState, input: DataInput, c: DataCommit)(using Deferred): Unit =
    dataTxRunning -= 1
    if stopped.isEmpty then
      counters =
        if c.overwrote then counters.copy(overwriteTxCount = counters.overwriteTxCount + 1)
        else counters.copy(rangedTxCount = counters.rangedTxCount + 1)
      if st.unmaps == input.epoch then
        // Clean bytes are only known to be at the revision the commit replaced when that is the revision they were
        // held at
        if !st.revision.contains(c.base) then
          cleanCache.invalidate(b)
        st.revision = Some(c.revision)
        st.length = Some(c.length)
        st.revisionLearned = false
        cleanCache.mergeAll(b, input.snap.pieces)
      else
        // Unmapped during the commit: the object's deletion was waiting for it
        mapKickRequested = true
      committed(b, st, input.snap)
    startQueued()

  /** The block's commit loop ended without committing, since the block was unmapped */
  private def dataSuperseded(b: Long, st: BlockState)(using Deferred): Unit =
    dataTxRunning -= 1
    st.inFlight = None
    st.generation += 1
    if stopped.isEmpty then
      mapKickRequested = true
      if !st.dirty.isEmpty then
        dirtied(b, st, urgent = false)
      startQueued()

  private def startQueued()(using Deferred): Unit =
    while stopped.isEmpty && dataTxRunning < config.maxInFlightDataTx && awaitingData.nonEmpty do
      val b = awaitingData.head
      awaitingData.remove(b)
      blocks.get(b).foreach(st => kick(b, st))

  // ---- Map transactions ----

  /** Starts a map transaction for the waiting blocks, in index order, and for the pending deletions of blocks with
    * no commit in flight, unless one is already running. A waiting block with a pending deletion replaces its
    * object
    */
  private def kickMap()(using Deferred): Unit =
    if stopped.isEmpty && !mapTxRunning && (awaitingMap.nonEmpty || pendingDeletes.nonEmpty) then
      val batch = ListBuffer[(Long, BlockState, SegmentSnapshot)]()
      var bytes = 0L
      val it = awaitingMap.iterator
      var full = false
      while it.hasNext && !full do
        val b = it.next()
        val st = blocks(b)
        val snap = st.dirty.snapshot
        if batch.nonEmpty && bytes + snap.end > config.maxMapTxBytes then
          full = true
        else
          batch += ((b, st, snap))
          bytes += snap.end
      val creates = batch.toList.map: (b, st, snap) =>
        awaitingMap.remove(b)
        st.inFlight = Some(snap)
        MapEntry(b, st, st.unmaps, create = true, pendingDeletes.remove(b))
      // A block waiting for a map transaction it did not fit in replaces its object in a later one
      val deletes = pendingDeletes.iterator
        .filter((b, _) => blocks(b).inFlight.isEmpty && !awaitingMap.contains(b))
        .take(MaxMapTxDeletes)
        .toList
        .map: (b, pd) =>
          pendingDeletes.remove(b)
          MapEntry(b, blocks(b), blocks(b).unmaps, create = false, Some(pd))
      if creates.nonEmpty || deletes.nonEmpty then
        mapTxRunning = true
        launch(committer.commitMap(creates ++ deletes))

  /** The map transaction has nothing left to do. Under the monitor */
  private def mapDone(): Unit =
    mapTxRunning = false
    mapKickRequested = true

  private def mapCommitted(result: MapResult)(using Deferred): Unit =
    if stopped.isEmpty then
      counters = counters.copy(mapTxCount = counters.mapTxCount + 1,
        deletedObjects = counters.deletedObjects + result.deletedObjects)
      blockMap.recordCommitted(result.created.map((c, ptr) => (c.entry.index, ptr)), result.deleted.map(_.index))
      result.created.foreach: (c, ptr) =>
        val b = c.entry.index
        val st = c.entry.st
        // A block unmapped meanwhile keeps reading as zeros, and the deletion that queued waits for this object
        if st.unmaps == c.entry.epoch then
          st.pointer = Some(ptr)
          st.revision = Some(result.revision)
          st.length = Some(c.snap.end)
          st.revisionLearned = false
          cleanCache.merge(b, 0, c.content)
        c.entry.delete.foreach(deleteDone)
        committed(b, st, c.snap)
      result.deleted.foreach(_.delete.foreach(deleteDone))

  /** A failed map attempt did create or replace the block's object, so the block adopts it and its dirty data goes
    * through a data transaction. One unmapped meanwhile instead waits for the object's deletion
    */
  private def adopted(e: MapEntry, ptr: DataObjectPointer, s: DataObjectRangeState)(using Deferred): Unit =
    if stopped.isEmpty then
      val st = e.st
      e.delete.foreach(deleteDone)
      st.inFlight = None
      if st.unmaps == e.epoch then
        counters = counters.copy(adoptedBlocks = counters.adoptedBlocks + 1)
        st.pointer = Some(ptr)
        st.revision = Some(s.revision)
        st.length = s.objectLength
        st.revisionLearned = true
        cleanCache.invalidate(e.index)
        kick(e.index, st)
      else
        mapKickRequested = true
        if !st.dirty.isEmpty then
          dirtied(e.index, st, urgent = false)

  /** A create superseded by an unmap leaves its batch. Under the monitor */
  private def supersede(e: MapEntry)(using Deferred): Unit =
    e.st.inFlight = None
    if stopped.isEmpty then
      requeueDelete(e)
      if !e.st.dirty.isEmpty then
        dirtied(e.index, e.st, urgent = false)

  private object host extends BlockCommitter.Host:
    def checkServing(): Unit = synchronized(stopped).foreach(err => throw StopRetrying(err))
    def fenceHeld(): Future[Unit] = VirtualDisk.this.fenceHeld()
    def commitGate(): Future[Unit] = VirtualDisk.this.commitGate()
    def attemptGate(): Future[Unit] = VirtualDisk.this.attemptGate()
    def deleteLookupGate(): Future[Unit] = VirtualDisk.this.deleteLookupGate()
    def takeInjectedFailure(): Boolean = VirtualDisk.this.synchronized:
      val f = failNextCommitAfterSuccess
      failNextCommitAfterSuccess = false
      f
    def blockObjectSize: Int = currentGeometry.blockObjectSize
    def preImageRead(): Unit = VirtualDisk.this.synchronized:
      counters = counters.copy(preImageReads = counters.preImageReads + 1)
    def superseded(st: BlockState, epoch: Long): Boolean = VirtualDisk.this.synchronized(st.unmaps != epoch)
    def dataInput(b: Long, st: BlockState, epoch: Long): Option[DataInput] =
      locked(VirtualDisk.this.dataInput(b, st, epoch))
    def dataCommitted(b: Long, st: BlockState, input: DataInput, c: DataCommit, recovered: Boolean): Unit =
      locked:
        if recovered then
          counters = counters.copy(recoveredCommits = counters.recoveredCommits + 1)
        VirtualDisk.this.dataCommitted(b, st, input, c)
    def forgetRevision(b: Long, st: BlockState): Unit = VirtualDisk.this.synchronized:
      VirtualDisk.this.forgetRevision(b, st)
    def dataFailed(err: AmoebaDiskError): Unit = locked:
      dataTxRunning -= 1
      stop(err)
    def dropSuperseded(batch: List[MapEntry]): List[MapEntry] = locked:
      val (superseded, kept) = batch.partition(e => e.create && e.st.unmaps != e.epoch)
      superseded.foreach(supersede)
      kept
    def mapInputs(creates: List[MapEntry]): List[Option[SegmentSnapshot]] = locked:
      // The epoch is checked as the snapshot is taken, so a snapshot only ever holds writes from before any unmap
      // that supersedes it, and its commit can never complete a later write
      creates.map: e =>
        if e.st.unmaps != e.epoch then
          supersede(e)
          None
        else
          val snap = e.st.dirty.snapshot
          e.st.inFlight = Some(snap)
          Some(snap)
    def mapCommitted(result: MapResult): Unit = locked(VirtualDisk.this.mapCommitted(result))
    def adopted(e: MapEntry, ptr: DataObjectPointer, s: DataObjectRangeState): Unit =
      locked(VirtualDisk.this.adopted(e, ptr, s))
    def mapEntryDone(e: MapEntry): Unit = locked:
      if stopped.isEmpty then
        blockMap.recordCommitted(Nil, List(e.index))
        e.delete.foreach(deleteDone)
    def mapDone(): Unit = locked(VirtualDisk.this.mapDone())
    def mapFailed(err: AmoebaDiskError): Unit = locked:
      mapTxRunning = false
      stop(err)

  private val committer = BlockCommitter(client, info, fenceRevision, blockMap, allocator, host)

  // ---- Reads ----

  /** The block's clean pieces. Under the monitor, they are at `revision` */
  private def cleanPieces(b: Long): Vector[(Int, Array[Byte])] =
    cleanCache.get(b).map(_.pieces).getOrElse(Vector.empty)

  /** Bytes of one segment: the dirty overlay over committed content, which comes from the clean cache or a ranged
    * read. The overlay is taken before any I/O, so every write completed before the read is reflected. A fetch also
    * reads `[segment end, fetchEnd)` ahead into the clean cache. The overlay holds only the dirty pieces up to
    * `fetchEnd`, since the gaps to fetch are computed that far
    */
  private def readSegment(seg: BlockSegment, fetchEnd: Int): Future[Array[Byte]] =
    val from = seg.offsetInBlock
    val to = from + seg.length
    val b = seg.blockIndex
    val start: Either[Future[Array[Byte]], (BlockState, SegmentSnapshot, Promise[Array[Byte]])] = synchronized:
      stopped match
        case Some(err) => Left(Future.failed(err))
        case None =>
          val st = block(b)
          val overlay = st.dirty.slice(from, fetchEnd)
          if covers(overlay.pieces, from, to) then
            Left(Future.successful(assemble(seg, Vector.empty, Nil, overlay)))
          else
            val p = Promise[Array[Byte]]()
            pendingReads += p
            Right((st, overlay, p))
    start match
      case Left(result) => result
      case Right((st, overlay, p)) =>
        Future.delegate(readGate().flatMap(_ => ensureLookedUp(b, st)).flatMap(_ =>
          fetchSegment(seg, st, overlay, fetchEnd))).onComplete: r =>
          synchronized(pendingReads -= p)
          r match
            case Success(bytes) => p.trySuccess(bytes)
            case Failure(e: AmoebaDiskError) => p.tryFailure(e)
            case Failure(e) => p.tryFailure(DiskFailed(s"read of block $b failed: $e"))
        p.future

  /** Fetches what the segment needs. A fetch at another revision than the known one is retried with the client's
    * backoff, unless the fence shows that another owner has taken the disk: the read then fails with `Fenced` and
    * the disk stops
    */
  private def fetchSegment(seg: BlockSegment,
                           st: BlockState,
                           overlay: SegmentSnapshot,
                           fetchEnd: Int): Future[Array[Byte]] =
    client.retryStrategy.retryUntilSuccessful:
      fetchOnce(seg, st, overlay, fetchEnd).recoverWith:
        case StaleFetch =>
          fenceHeld().transform:
            case Success(_) => Failure(StaleFetch)
            case Failure(e: StopRetrying) => Failure(e)
            case Failure(e) => Failure(StopRetrying(e))
        case e: StopRetrying => Future.failed(e)
        case e => Future.failed(StopRetrying(e))

  private def fetchOnce(seg: BlockSegment,
                        st: BlockState,
                        overlay: SegmentSnapshot,
                        fetchEnd: Int): Future[Array[Byte]] =
    val b = seg.blockIndex
    val from = seg.offsetInBlock
    val to = from + seg.length
    val (pointer, revision, length, clean, generation) =
      synchronized((st.pointer, st.revision, st.length, cleanPieces(b), st.generation))
    pointer match
      case None => Future.successful(assemble(seg, Vector.empty, Nil, overlay))
      case Some(ptr) =>
        // Bytes beyond the object's length are zeros. When the length is unknown a read past it comes back short
        def needed(end: Int): List[(Int, Int)] = gaps(from, end, clean, overlay.pieces).flatMap: (a, e) =>
          length match
            case Some(len) => if a < len then Some((a, math.min(e, len))) else None
            case None => Some((a, e))
        if needed(to).isEmpty then
          Future.successful(assemble(seg, clean, Nil, overlay))
        else
          // Readahead joins a fetch the request needs anyway, so a read served from the caches costs no I/O
          val ranges = needed(fetchEnd)
          synchronized:
            fetches += 1
          // A known revision exposes a stale fetch. Without one only a settled read is sure to show everything flushed
          val reader = if revision.isEmpty then client.settledReader else client
          rangeReader(reader, ptr, ranges.map((a, e) => (a, e - a))).flatMap: states =>
            val fetchRevision = states.head.revision
            val fetched = states.map(s => (s.offset, s.data.getByteArray)).filter(_._2.nonEmpty)
            val outcome: Either[AmoebaDiskError, Boolean] = synchronized:
              stopped match
                case Some(err) => Left(err)
                case None =>
                  val current = st.revision
                  // The owner is the only writer, so a known revision is authoritative. Bytes from any other
                  // revision (a store still serving an older state) are neither cached nor returned. An unknown
                  // revision is learned only while no commit is in flight, since that commit's pre-image may be at
                  // another revision
                  val cacheable = current match
                    case Some(r) => r == fetchRevision
                    case None => st.inFlight.isEmpty
                  if st.generation == generation && cacheable then
                    if current.isEmpty then
                      st.revision = Some(fetchRevision)
                      st.revisionLearned = true
                    if st.length.isEmpty then
                      st.length = states.flatMap(_.objectLength).headOption
                    // In the order of the gaps, so sorted and non-overlapping
                    cleanCache.mergeAll(b, fetched.toVector)
                  else if current.exists(_ != fetchRevision) && st.revisionLearned && st.inFlight.isEmpty then
                    // Not expected, as settled reads learn the current revision. Still, only this owner's commits are
                    // authoritative, so forget it and what was cached at it, and learn the block again
                    forgetRevision(b, st)
                  // A commit completed during the fetch is covered by the overlay or newer than the read
                  Right(revision.exists(_ != fetchRevision) && !current.contains(fetchRevision))
            outcome match
              case Left(err) => Future.failed(StopRetrying(err))
              case Right(true) => Future.failed(StaleFetch)
              case Right(false) => Future.successful(assemble(seg, clean, fetched, overlay))

/** Whether a disk is served. Once it is not, it never is again: a new owner has to acquire the disk. A failed disk
  * becomes `Fenced` when it finds that its fence has moved, when it steps down, or when it is closed
  */
enum DiskState:
  case Serving
  /** Another owner has taken the disk, or it was closed */
  case Fenced
  /** A commit could not be resolved, or an invariant broke */
  case Failed(reason: String)

object VirtualDisk:

  /** Test introspection */
  private[amoebadisk] final case class Stats(mapTxCount: Long,
                                        rangedTxCount: Long,
                                        overwriteTxCount: Long,
                                        maxConcurrentDataTx: Int,
                                        writesDuringCommit: Long,
                                        preImageReads: Long,
                                        recoveredCommits: Long,
                                        adoptedBlocks: Long,
                                        deletedObjects: Long)

  private[amoebadisk] type RangeReader =
    (ObjectReader, DataObjectPointer, List[(Int, Int)]) => Future[List[DataObjectRangeState]]

  /** Most deletions a single map transaction makes */
  private val MaxMapTxDeletes = 256

  /** Bound on a lease renewal's read of the fence */
  private val RenewalTimeout = 2.seconds

  /** A fetch returned another revision than the block's known one */
  private object StaleFetch extends Exception("fetch returned a revision other than the known one"):
    override def fillInStackTrace(): Throwable = this

  /** Loads the disk and takes ownership of it for the host with `portGroup`, fencing any previous owner.
    * `beforeOverwrite` can stop the takeover (see `DiskCatalog.takeOwnership`). The disk is served with `settings`, or
    * with its stored ones if None. If `takeover.mayBeLeased`, the caller must wait out the previous owner's lease
    * before it passes the disk any request, as `DiskHandle` does. The disk renews its own lease meanwhile.
    *
    * A flush is acknowledged once the stores have voted for its commits, before they apply them, and an ordinary read by
    * another client can return what such a commit replaces. So the size, the map and each block's first fetch are read
    * with settled reads, which show every transaction committed before they began. That covers all of the previous
    * owner's: each has a shared lock on the fence, so none can commit once the takeover has. Settled reads wait for the
    * transactions holding write locks, since any of them may have been flushed.
    */
  def acquire(client: AspenClient, name: String, config: AmoebaDiskConfig = AmoebaDiskConfig(),
              portGroup: Int = 0,
              settings: Option[DiskSettings] = None,
              beforeOverwrite: () => Future[Unit] = () => Future.unit): Future[VirtualDisk] =
    given ExecutionContext = client.clientContext

    for
      info <- DiskCatalog.load(client, name, settled = true)
      // The lease runs from before the takeover: another owner may take the disk as soon as it has committed
      leaseStart = config.nanoTime()
      served = info.copy(settings = settings.getOrElse(info.settings))
      takeover <- DiskCatalog.takeOwnership(client, info, UUID.randomUUID(), portGroup, served.settings.access,
        beforeOverwrite)
      // The owner is the map's only writer and BlockMap remembers its changes, so any root can be cached
      tree <- KVObjectRootManager(client, DiskConfig.MapRootKey, info.configPointer,
        LruTierCache(TierCache.DefaultNodesPerTier, anyRoot = true), Some(client.settledReader)).getDataObjectTree()
      allocator <- client.getAllocator(info.allocatorId)
    yield
      val disk = new VirtualDisk(client, served, takeover, BlockMap(tree), allocator, config, leaseStart)
      disk.synchronized(disk.scheduleRenewal(leaseStart))
      disk

  /** Sub-ranges of [from, to) that no piece covers. `pieces` are sorted by offset and do not overlap, as a
    * CleanBlock's and a SegmentSnapshot's are. Only the pieces overlapping the range are looked at, the first found by
    * binary search: a block held as many small pieces (random writes, 4 KiB fetches) is read once per request and
    * checked once per committed write, so a pass over all its pieces made those cost O(pieces) each
    */
  private[amoebadisk] def gaps(from: Int, to: Int, pieces: IndexedSeq[(Int, Array[Byte])]): List[(Int, Int)] =
    val result = ListBuffer[(Int, Int)]()
    var pos = from
    var i = firstEndingAfter(pieces, from)
    var more = true
    while more && i < pieces.length do
      val (s, bytes) = pieces(i)
      if s >= to then
        more = false
      else
        if s > pos then
          result += ((pos, s))
        pos = math.max(pos, s + bytes.length)
        i += 1
    if pos < to then
      result += ((pos, to))
    result.toList

  /** The index of the first of the sorted, non-overlapping `pieces` that ends after `pos`, else their count. Their
    * ends rise with their offsets, so a binary search finds it
    */
  private def firstEndingAfter(pieces: IndexedSeq[(Int, Array[Byte])], pos: Int): Int =
    var lo = 0
    var hi = pieces.length
    while lo < hi do
      val mid = (lo + hi) >>> 1
      val (o, bytes) = pieces(mid)
      if o + bytes.length <= pos then lo = mid + 1 else hi = mid
    lo

  /** Sub-ranges of [from, to) that neither `a` nor `b` covers. Each is sorted and non-overlapping (see `gaps`); they
    * may overlap each other
    */
  private[amoebadisk] def gaps(from: Int, to: Int, a: IndexedSeq[(Int, Array[Byte])],
                          b: IndexedSeq[(Int, Array[Byte])]): List[(Int, Int)] =
    gaps(from, to, a).flatMap((s, e) => gaps(s, e, b))

  /** The pieces that overlap any of the writes, each once. Both are sorted and non-overlapping, so one walk over the
    * two finds them
    */
  private[amoebadisk] def overlapping(pieces: IndexedSeq[(Int, Array[Byte])],
                                 writes: Seq[RangedWrite]): Vector[(Int, Array[Byte])] =
    val result = Vector.newBuilder[(Int, Array[Byte])]
    var remaining = writes.toList
    var i = remaining.headOption.map(w => firstEndingAfter(pieces, w.offset)).getOrElse(pieces.length)
    while i < pieces.length && remaining.nonEmpty do
      val piece = pieces(i)
      val (o, bytes) = piece
      val w = remaining.head
      if w.end <= o then
        remaining = remaining.tail
      else
        if w.offset < o + bytes.length then
          result += piece
        i += 1
    result.result()

  private[amoebadisk] def covers(pieces: IndexedSeq[(Int, Array[Byte])], from: Int, to: Int): Boolean =
    gaps(from, to, pieces).isEmpty

  /** The segment's bytes: zeros, then the committed content, then the overlay on top. The committed content is
    * `clean` (sorted and non-overlapping, see `gaps`; only the pieces under the segment are looked at) and `fetched`,
    * which overlaps neither it nor itself
    */
  private[amoebadisk] def assemble(seg: BlockSegment,
                              clean: IndexedSeq[(Int, Array[Byte])],
                              fetched: Seq[(Int, Array[Byte])],
                              overlay: SegmentSnapshot): Array[Byte] =
    val from = seg.offsetInBlock
    val to = from + seg.length
    val buf = new Array[Byte](seg.length)
    def copy(o: Int, bytes: Array[Byte]): Unit =
      val s = math.max(o, from)
      val e = math.min(o + bytes.length, to)
      if s < e then
        System.arraycopy(bytes, s - o, buf, s - from, e - s)
    var i = firstEndingAfter(clean, from)
    while i < clean.length && clean(i)._1 < to do
      val (o, bytes) = clean(i)
      copy(o, bytes)
      i += 1
    fetched.foreach(copy)
    overlay.overlay(buf, from)
    buf

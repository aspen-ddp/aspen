package io.github.aspen_ddp.aspen.server.store.backend.fsif

import java.io.IOException
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.{Executors, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import io.github.aspen_ddp.aspen.server.host.DeviceIo
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Metadata, ObjectId, ObjectPointer, ObjectType, ReadError}
import io.github.aspen_ddp.aspen.common.store.{ReadState, StoreId}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.FileStat
import io.github.aspen_ddp.aspen.server.store.backend.{Backend, BackendTiming, Commit, CommitError, CommitState, CompletionHandler, Read,
  RebuildSequence, RepairSlotOccupied, RetryScheduler, SharedRetryScheduler, UpdateForm}

/** A store backend that keeps every object slice in a fixed-size segment of one flat `data` file, located through an
  * in-memory index map that is journaled and checkpointed. See docs/superpowers/specs/2026-10-29-fsif-backend-design.md.
  *
  * Threading: every interface method only posts to `serial`, which owns all state below. I/O runs on `io`, and its
  * results are posted back to `serial`. Completions are delivered to the handler from `serial`. The constructor runs
  * recovery synchronously.
  *
  * Write paths (all journal records for an external index X are appended in commit order):
  *  - journaled: the commit's Delta (preceded by `Mapping(X, f, id)` when X gets a slot) is appended; the commit
  *    completes when that batch is forced, and the Delta is then written in place in the background. It stays
  *    pending (overlaid on reads, holding back checkpoints, counted by backpressure) until a force of `data` issued
  *    after that write succeeds. Reads overlay pending Deltas, so they never wait for the in-place write.
  *  - copy-on-write (Full and larger than `cowThreshold`): the whole segment is written to the lowest free slot f and
  *    `data` is forced; only then is `Mapping(X, f, id)` appended (durable-before-map). Operations on X that arrive
  *    meanwhile wait until that Mapping is appended, then target f.
  *
  * Every journal record goes to the device journal (FsifDeviceJournal, spec 4.3) under this open's attachment, a fresh
  * UUID: the constructor writes index s+1 naming the journal, the attachment and the journal's tail serial (the
  * attach index), then attaches. A commit completes once its batch is durable in the device journal.
  *
  * Checkpoints (s to s+1, one at a time; started when the journal asks (pressure), when an operation waits for journal
  * room while records are uncovered, by `rebuildFlush`, by `close` (the detach), or by `checkpointNow`), each step
  * re-runnable from its start (DESIGN.md 2.7, Ruling R8):
  *  1. Draining: the map as of the last record appended is index s+1's content. Appends made meanwhile wait in order
  *     until that last append is durable, its batch serial `S`, so every later record has a serial above S.
  *  2. Applying: every Delta appended before the snapshot is forced in place (a data force covering its write has
  *     succeeded) or cancelled. Barrier: everything appended so far (which includes any record that cancelled one) is
  *     durable.
  *  3. Index s+1, covering S (detached for a close), is written into the other index file and forced; index s is
  *     emptied. The journal is then told S is covered (or, for a detach, that the attachment is released).
  *
  * Tail compaction (Compaction.scala): after every serial task, free tail slots are truncated away and, if no move
  * is outstanding, the occupant of the highest used slot is moved into the lowest free slot below it.
  *
  * Out of space (ENOSPC from any write, force or truncate) freezes writes instead of failing the store: the failed
  * operation and everything queued behind it are held, never completed with an error, and their I/O is retried every
  * `tuning.enospcRetry` on `scheduler` until it succeeds. A failed force of `data` is never simply retried: Linux
  * marks the failed pages clean, so every data write not yet covered by a successful force is issued again first
  * (`dataLost`). Commits are still accepted, reads go on (overlaying pending
  * Deltas), and checkpoints, compaction and in-place writes pause and later resume where they stood. Any other I/O
  * error is fail-stop: commits complete with IOFailure, reads with CorruptedObject, and `onFatal` is called once.
  * Backpressure: a commit that arrives while unapplied Delta bytes exceed `tuning.unappliedBound` is acknowledged only
  * once they no longer do.
  *
  * Journal room: a commit, repair, repairDelete or rebuildFlush chunk reserves room for what it may append in the device
  * journal before it runs (`admitted`); one that does not fit is held, neither completed nor failed, until the
  * journal reports room. So every issued append fits and is written (DESIGN.md 2.9).
  */
class FsifBackend(val storeId: StoreId,
                  val path: os.Path,
                  layout: FsifLayout,
                  rawFiles: FsifFiles,
                  io: ExecutionContext,
                  journal: FsifDeviceJournal,
                  tuning: FsifTuning = FsifTuning(),
                  onFatal: Throwable => Unit = _ => (),
                  scheduler: RetryScheduler = SharedRetryScheduler,
                  serialEc: Option[ExecutionContext] = None,
                  readGate: Option[DeviceIo] = None) extends Backend:
  import FsifBackend.*

  /** Each disk read task submitted to `io` is counted on the device (`beginRead`) until it has run (`endRead`), so the
    * count is the device's queued plus running reads */
  override def readsOverBound: Boolean = readGate.exists(_.readsOverBound)

  private type Reply = Either[Unit, CommitError.Value] => Unit

  /** Drains run apart from the blocking I/O: on `serialEc`, else on `sharedSerial` for a store on `sharedIo` (so one
    * hung device's fsyncs cannot starve every store's serial work), else on `io` itself (tests: one deterministic EC)
    */
  private val serial = new SerialExecutor(serialEc.getOrElse(if io eq FsifBackend.sharedIo then sharedSerial else io))
  private val journalId = journal.sizing.journalId
  private val opened =
    FsifRecovery.openDirectory(rawFiles, layout, journalId, a => !journal.needsReplay(a))
  if !fitsJournal(layout, journal.sizing) then
    throw new IOException(s"FSIF store $storeId: a commit of a ${layout.segmentPayloadSize}-byte slice needs " +
      s"${appendBound(layout.segmentPayloadSize) + MappingAppendSize} bytes of a device journal file, which holds " +
      s"${journal.sizing.fileSize - DeviceJournalFormat.HeaderSize} (file size ${journal.sizing.fileSize})")
  /** This open's attachment to the device journal (spec 4.2): records are matched to this directory only by it */
  private val attachment = UUID.randomUUID()
  /** The attach index's covered serial: no record of this attachment is at or below it */
  private val attachCovered = journal.tailSerial
  /** Every file of the store is opened and sized through this, so estimateSize does no I/O (SizeTrackedFiles) */
  private val files = new SizeTrackedFiles(rawFiles)
  private val dataFile = files.open(FsifRecovery.DataFile)

  /** Callbacks from the device journal, which makes them on its caller's thread: each is posted to `serial` */
  private val owner: FsifDeviceJournal.Owner = new FsifDeviceJournal.Owner:
    def complete(task: Runnable): Unit = serial.execute(task)
    /** The epilogue's releaseCapHeld admits held operations */
    def roomAvailable(): Unit = post(())
    def checkpointRequested(): Unit = post { checkpointAsked = true }
    def journalFailed(t: Throwable): Unit = post(failStop(t))

  // ---- State, owned by serial ----
  private val index: IndexMap = opened.index
  @volatile private var slotTotal: Int = opened.slotCount
  /** Slots that are mapped, reserved (copy-on-write or rebuild targets) or waiting for the slot-freeing rule */
  private val used = new java.util.BitSet
  index.slots.foreach(s => if s >= 0 then used.set(s))
  private val slotStates = mutable.HashMap[Int, SlotState]()
  /** slot -> the ext mapped to it, for every mapped slot */
  private val slotOwner = mutable.HashMap[Int, Int]()
  for x <- index.slots.indices do
    if index.slots(x) >= 0 then slotOwner(index.slots(x)) = x
  /** Exts with a copy-on-write in progress, holding the operations that arrived meanwhile, in order */
  private val gated = mutable.HashMap[Int, mutable.ArrayDeque[() => Unit]]()
  private var readsInFlight = 0
  private var writesInFlight = 0
  private var unappliedCount = 0
  private var unappliedBytes = 0L
  /** Volatile so `hasFailed` can be read from any thread */
  @volatile private var fatal: Option[Throwable] = None
  private val quiescers = mutable.ArrayBuffer[Promise[Unit]]()
  /** Copy-on-write targets that grew the slot count and are not yet forced. Recovery bounds every slot by
    * max(forced data size / stride, 1 + highest indexed slot) + the Mappings it replays (DESIGN.md 3.6), and
    * such a slot is counted by none of these until its force. So a journaled allocation into any higher slot (whose
    * data is not forced) waits for it before appending its Mapping (`afterTailCows`).
    */
  private val tailCows = mutable.TreeSet[Int]()
  private val awaitingTail = mutable.ArrayBuffer[(Int, () => Unit)]()
  /** The pending Map(X, -1) of each X unmapped by a delete whose record is not yet durable */
  private val unmapping = mutable.HashMap[Int, Future[Long]]()
  /** Rebuild writes whose Mapping is appended by the next rebuildFlush: ext -> (slot, id) */
  private val rebuildMaps = mutable.LinkedHashMap[Int, (Int, ObjectId)]()
  /** Runs rebuildWrite / rebuildFlush one at a time, in call order */
  private val rebuildSequence = new RebuildSequence

  // ---- Out-of-space freeze and backpressure, owned by serial ----
  /** Some operation's I/O failed with ENOSPC and has not yet succeeded on a retry */
  @volatile private var frozen = false
  /** Operations held by ENOSPC, waiting for the next retry round, in the order they failed */
  private val heldOps = mutable.LinkedHashMap[AnyRef, HeldOp]()
  /** Held operations whose retry is in flight */
  private val retryingOps = mutable.LinkedHashMap[AnyRef, HeldOp]()
  private var retryScheduled = false
  /** Promises that fail with out-of-space as soon as the store freezes (rebuildFlush waits on them) */
  private val freezeWaiters = mutable.ArrayBuffer[Promise[Unit]]()
  /** Test counter: holds by kind of I/O */
  private val holdCounts = mutable.HashMap[String, Int]()
  /** Successful commit replies held by backpressure, in order */
  private val throttled = mutable.ArrayBuffer[Reply]()

  // ---- Data forces, owned by serial ----
  //
  // A failed fsync on Linux marks the failed pages clean, so retrying it succeeds without writing them. Every force
  // of `data` therefore goes through `forceData`, which runs one at a time: a successful force with id k covers
  // exactly the writes whose completion was seen on serial before it was issued (tag <= k). When one fails with
  // ENOSPC (`dataLost`), every write not yet covered is treated as lost and issued again before anything relies on
  // it: in-place Deltas written but unforced go back to their slot's queue, a move re-queues its writes into f, and a
  // copy-on-write rewrites its segment. A write still in flight then is lost too (its issue epoch is stale).
  /** The id the next data force gets; a write completing now is covered by that force */
  private var nextForceId = 0L
  private var dataForceInFlight = false
  /** Callbacks for the next data force, with the io kind of the first (tests hold forces back by kind) */
  private val dataForceWaiters = mutable.ArrayBuffer[(IoKind, Try[Unit] => Unit)]()
  /** Bumped by every data force that fails with ENOSPC: a write issued in an older epoch may have been lost */
  private var dataEpoch = 0L
  /** In-place Deltas written but not forced, in completion order (so tags are nondecreasing); stale entries (the
    * Delta re-queued, rewritten or cancelled since) are skipped
    */
  private val unforced = mutable.ArrayDeque[Unforced]()
  private var unforcedCount = 0
  private var unforcedBytes = 0L
  /** A force started by `maybeForceData` is outstanding */
  private var backgroundForce = false
  /** Copy-on-write segment writes in flight */
  private var cowIo = 0
  /** Compaction io tasks (move read, write or truncate-free I/O run through `runIo`) in flight */
  private var compactionIo = 0

  // ---- Close, owned by serial ----
  /** close() has been called */
  private var closing = false
  /** Closing while frozen: held I/O is abandoned as in a crash (DESIGN.md 2.10). Nothing new is issued, held operations
    * are never retried or completed, and the store stays frozen; close waits only for io already in flight.
    */
  private var abandoned = false
  /** A data force failed with rebuild writes not yet mapped by a rebuildFlush: they may be lost, so this incarnation
    * accepts no more rebuild writes or flushes (the rebuild resumes from its checkpoint in a new one)
    */
  @volatile private var rebuildLost = false

  // ---- Checkpoint state, owned by serial ----
  /** The index file holding index `currentSeq`: the attach index, written at the end of the constructor */
  private var activeIndex: String = FsifRecovery.IndexFiles.find(_ != opened.activeIndex).get
  @volatile private var currentSeq: Long = opened.seq + 1
  /** The checkpoint epoch new Deltas belong to: `currentSeq`, or `currentSeq + 1` once a checkpoint has taken its
    * snapshot
    */
  private var appendSeq: Long = currentSeq
  private var checkpoint: Option[Checkpoint] = None
  /** Appends made while a checkpoint drains (Ruling R8): held in order until the snapshot's last append is durable,
    * so none of them shares its batch and every one has a serial above the covered serial S. Each belongs to an
    * admitted operation holding its reservation.
    */
  private val drainBuffer = mutable.ArrayBuffer[(List[JournalRecord], Promise[Long])]()
  /** The Future of the most recent append, completing with its batch serial. One attachment's appends complete in
    * order, so it completing means every earlier append is durable.
    */
  private var lastAppend: Future[Long] = Future.successful(attachCovered)
  /** `lastAppend` when the latest checkpoint took its snapshot: an append since is not covered by it */
  private var snapshotTail: Future[Long] = lastAppend
  /** Checkpoint epoch -> Deltas appended in that epoch and neither applied in place nor cancelled */
  private val unappliedBySeq = mutable.HashMap[Long, Int]()
  /** The journal asked for a checkpoint (Owner.checkpointRequested) and none has started since */
  private var checkpointAsked = false
  /** A close's checkpoint wrote a detached index and released the attachment: nothing more is written */
  @volatile private var detached = false

  // ---- Journal room, owned by serial ----
  //
  // Every commit, repair, repairDelete and rebuildFlush chunk reserves an upper bound on what it may append in the
  // device journal (`admitted`, FsifDeviceJournal.tryReserve) before it touches any state. One that does not fit is
  // held in `capHeld`, in arrival order, neither completed nor failed; the journal asks for checkpoints and reports
  // room (Owner.roomAvailable). Held operations have mutated nothing and appended nothing, so no checkpoint step ever
  // waits for one (rebuildFlush's chunks are the one exception, safe for the reasons given there). An admitted
  // operation's appends therefore always fit, and every checkpoint's Barrier completes. A copy-on-write's Mapping is
  // covered by its commit's reservation; a compaction move reserves one Mapping itself (`journalHasRoomForMove`).
  /** Operations waiting for journal room, in arrival order. None of them has run. */
  private val capHeld = mutable.ArrayDeque[CapHeld]()
  /** Sum of the bounds reserved by admitted operations that have not yet replied */
  private var capOutstanding = 0L
  /** Mappings per rebuildFlush append: RebuildMappingsPerAppend, or fewer so one append's reservation fits a journal
    * file (a batch adds 20 bytes of framing to its records)
    */
  private val rebuildMappingsPerAppend: Int =
    val room = journal.sizing.fileSize - DeviceJournalFormat.HeaderSize - 20
    math.max(1L, math.min(RebuildMappingsPerAppend.toLong, room / MappingAppendSize)).toInt

  @volatile private var handler: Option[CompletionHandler] = None

  private val compaction = new Compaction(new Compaction.Host:
    def fatal: Boolean = FsifBackend.this.fatal.isDefined
    def frozen: Boolean = FsifBackend.this.frozen
    def journalHasRoomForMove: Boolean =
      capHeld.isEmpty && journal.tryReserve(attachment, MappingAppendSize)
    def moveEnded(): Unit = journal.unreserve(attachment, MappingAppendSize)
    def hold(key: AnyRef, kind: String, retry: () => Unit, abort: () => Unit): Unit =
      FsifBackend.this.hold(key, kind, retry, abort)
    def released(key: AnyRef): Unit = FsifBackend.this.released(key)
    def used: java.util.BitSet = FsifBackend.this.used
    def slotCount: Int = slotTotal
    def setSlotCount(n: Int): Unit = slotTotal = n
    def dataFile: FsifFile = FsifBackend.this.dataFile
    def movable(slot: Int): Option[(Int, ObjectId)] =
      slotOwner.get(slot).filter: x =>
        index.slots(x) == slot && !gated.contains(x) && !rebuildMaps.contains(x) &&
          !slotStates.get(slot).exists(_.dead)
      .map(x => (x, index.ids(x)))
    def maps(x: Int, slot: Int, id: ObjectId): Boolean = index.slots(x) == slot && index.ids(x) == id
    def slotState(slot: Int): SlotState = FsifBackend.this.slotState(slot)
    def readDone(st: SlotState): Unit =
      st.prune()
      if st.dead then tryFree(st) else dropIfUnused(st)
    def runIo[A](kind: IoKind)(work: => A)(done: Try[A] => Unit): Unit =
      compactionIo += 1
      try io.execute(new IoTask(kind, () => {
        val r = Try(work)
        post {
          compactionIo -= 1
          done(r)
        }
      }))
      catch
        case NonFatal(t) =>
          compactionIo -= 1
          done(Failure(t))
    def failStop(t: Throwable): Unit =
      logger.error(s"FSIF store $storeId: compaction I/O failed: $t")
      FsifBackend.this.failStop(t)
    def warn(msg: String): Unit = logger.warn(s"FSIF store $storeId: $msg")
    def schedule(delay: FiniteDuration)(f: => Unit): Unit = scheduler.schedule(delay, () => post(f))
    def closing: Boolean = FsifBackend.this.closing
    def forceData(kind: IoKind)(done: Try[Unit] => Unit): Unit = FsifBackend.this.forceData(kind)(done)
    def dataEpoch: Long = FsifBackend.this.dataEpoch
    def commitMove(x: Int, id: ObjectId, from: Int, to: Int)(done: Try[Unit] => Unit): Unit =
      assign(x, to, id)
      val dead = kill(from)
      onDurable(appendRecords(List(JournalRecord.Mapping(x, to, id)))): r =>
        journal.unreserve(attachment, MappingAppendSize) // its Mapping is written
        if r.isSuccess then unmapDurable(dead)
        done(r)
  , layout, tuning.moveRetryDelays)

  // Attach (spec 4.2), now that every field is set (the journal may call `owner` at once): index s+1 naming the
  // journal, the attachment and the tail serial, forced; index s emptied; then the attachment. Compaction then resumes
  // without waiting for the first operation. An undetached index naming this journal passed openDirectory only
  // because its attachment needs no replay (a frozen close's, or a failed open's): it is released first, which
  // returns the reservations of operations that close abandoned (Ruling R13(a)).
  try
    if !opened.meta.detached && opened.meta.journalId == journalId then
      journal.release(opened.meta.attachment)
    withFile(activeIndex): f =>
      f.truncate(0)
      f.write(0, IndexFile.encode(currentSeq, IndexMeta(journalId, attachment, attachCovered, detached = false), index))
      f.force()
    withFile(opened.activeIndex): f =>
      f.truncate(0)
      f.force()
    journal.attach(attachment, path, owner)
  catch
    case NonFatal(t) =>
      Try(dataFile.close())
      throw t
  post(())

  // ---- Backend interface ----

  /** Writes are frozen by a full device: held I/O is retried every `tuning.enospcRetry` while reads go on */
  override def isWriteFrozen: Boolean = frozen

  /** The store has failed-stop on an I/O error (and `onFatal` has been, or is about to be, called) */
  override def hasFailed: Boolean = fatal.isDefined

  /** Slots the data file is laid out for: every occupied or reserved slot is below it */
  def slotCount: Int = slotTotal

  private[fsif] def compactionStats: CompactionStats = compaction.stats

  /** Test hooks: a checkpoint / a compaction move is outstanding. Unsynchronized reads of serial-owned state, so only
    * valid while no serial task can run concurrently (a single-threaded test io EC).
    */
  private[fsif] def checkpointRunning: Boolean = checkpoint.isDefined
  private[fsif] def moveRunning: Boolean = !compaction.idle

  /** Test hook: (operations waiting for journal room, bytes the admitted ones have reserved) */
  private[fsif] def capState: Future[(Int, Long)] =
    val p = Promise[(Int, Long)]()
    post(p.success((capHeld.size, capOutstanding)))
    p.future

  /** Test hook: how many times each kind of I/O has been held by ENOSPC */
  private[fsif] def holdStats: Map[String, Int] = holdCounts.synchronized(holdCounts.toMap)

  override def setCompletionHandler(h: CompletionHandler): Unit = handler = Some(h)

  /** Completes when no journal batch, in-place write, copy-on-write, read, commit, checkpoint or compaction move is
    * outstanding and the store is not frozen. Moves start after every completion while one is possible, so afterwards
    * none is possible and the free tail slots are truncated away. After a fatal error, held work no longer counts
    * (io still in flight does).
    */
  def quiesce(): Future[Unit] =
    val p = Promise[Unit]()
    post(quiescers += p)
    p.future

  /** Test hook: (slot, ObjectId) that ext x maps to (-1 and the zero id when unmapped) */
  private[fsif] def mapping(x: Int): Future[(Int, ObjectId)] =
    val p = Promise[(Int, ObjectId)]()
    post(p.success((index.slots(x), index.ids(x))))
    p.future

  /** Sequence of the newest durable index */
  def indexSeq: Long = currentSeq

  /** The attachment this open appends under */
  private[fsif] def attachmentId: UUID = attachment

  /** Test hook: a close wrote a detached index and released the attachment */
  private[aspen] def detachedForTest: Boolean = detached

  override def closedAttached: Boolean = !detached

  /** Test hook: fail-stops the store as a fatal I/O error does (onFatal, no detach) */
  private[aspen] def failStopForTest(t: Throwable): Unit = post(failStop(t))

  /** Test hook: starts a checkpoint, or returns the running one's Future */
  private[fsif] def checkpointNow(): Future[Unit] =
    val p = Promise[Unit]()
    post(p.completeWith(startCheckpoint()))
    p.future

  /** Completes once nothing is outstanding (as `quiesce`), then detaches (spec 4.6), then closes the files. The detach
    * is a checkpoint covering every append whose index is marked detached, after which the attachment is released:
    * the directory then holds its whole state and needs nothing from the journal. A store frozen by ENOSPC (or that
    * freezes while closing) does not wait for space (DESIGN.md 2.10) and does not detach: its held I/O is abandoned
    * exactly as a crash would abandon it, and the close waits only for io already in flight. That is safe: held
    * commits were never acknowledged (Tx keeps their data in the CRL), acknowledged Deltas are durable in the journal
    * and replay at the next device load, and a held checkpoint, copy-on-write or move step re-runs or is moot then. A
    * failed store does not detach either. Abandoned commits, repairs and repairDeletes never complete: after a close
    * the host no longer routes this store's completions, and a late one could reach a store reloaded under the same id.
    */
  override def close(): Future[Unit] =
    val quiesced = Promise[Unit]()
    post {
      closing = true
      if frozen && fatal.isEmpty then
        abandonHeld()
      quiescers += quiesced
    }
    val detachDone = quiesced.future.flatMap(_ => onSerialDetach())(using ExecutionContext.parasitic)
    // The channel close runs on `io` (the device's data pool in production), never on the serial thread that
    // completed the quiesce
    detachDone.transform { r =>
      r.failed.foreach(t => logger.warn(s"FSIF store $storeId: closing without a detach: $t"))
      Try(dataFile.close())
    }(using io)

  /** A close's detach, run on serial once quiesced: a checkpoint covering every append whose index is detached, then
    * the release (`finish`). None when failed, frozen or abandoned: the attachment stays live, its records in the
    * journal for the next device load
    */
  private def detach(): Future[Unit] =
    if fatal.isDefined || frozen || abandoned || detached then
      Future.unit
    else
      checkpoint match
        case Some(cp) if cp.phase != CheckpointPhase.Finishing && (cp.oldTail eq lastAppend) =>
          cp.detach = true
          cp.done.future
        case Some(cp) => cp.done.future.transformWith(_ => onSerialDetach())(using ExecutionContext.parasitic)
        case None => startCheckpoint(detach = true)

  /** `detach` in a guarded serial task, so its checkpoint advances in the epilogue */
  private def onSerialDetach(): Future[Unit] =
    val d = Promise[Unit]()
    post(d.completeWith(detach()))
    d.future

  /** The sum of the store's files' sizes, tracked in memory (SizeTrackedFiles): it runs on the store's executor, which
    * never does device I/O */
  override def estimateSize(): Long = FsifRecovery.AllFiles.map(files.size).sum

  override def bootstrapAllocate(objectId: ObjectId, objectType: ObjectType.Value, metadata: Metadata,
                                 data: DataBuffer): Unit =
    throw new UnsupportedOperationException("FSIF stores cannot be bootstrap stores")

  override def bootstrapOverwrite(objectId: ObjectId, data: DataBuffer): Unit =
    throw new UnsupportedOperationException("FSIF stores cannot be bootstrap stores")

  override def read(pointer: ObjectPointer): Unit = post(startRead(pointer, tuning.readRetryDelays.toList))

  override def commit(state: CommitState, transactionId: TransactionId): Unit =
    val id = state.objectId
    post(admitted(admissionBound(state)): release =>
      update(state, repairing = false,
        timed("fsif commit", r => handler.foreach(_.complete(Commit(storeId, id, transactionId, r)))), release))

  override def repair(state: CommitState, complete: Promise[Unit]): Unit =
    post(admitted(admissionBound(state)): release =>
      // A foreign occupant of the slot fails the repair with RepairSlotOccupied, naming it, so the repairer can drop it
      var occupiedBy = Option.empty[ObjectId]
      val generic = promiseReply(complete, s"repair of ${state.objectId}")
      val reply: Reply =
        case Right(CommitError.ObjectMismatch) if occupiedBy.isDefined =>
          complete.tryFailure(new RepairSlotOccupied(state.objectId, occupiedBy.get))
        case r => generic(r)
      update(state, repairing = true, reply, release, occupant => occupiedBy = Some(occupant)))

  /** A commit's or repair's reservation. An oversized slice replies SliceTooLarge without appending (`update`), so it
    * reserves no more than the largest slice: a bound for its own size might never fit and would hold it, and every
    * operation behind it, forever (Ruling R13(b))
    */
  private def admissionBound(state: CommitState): Long =
    appendBound(math.min(state.data.size, layout.segmentPayloadSize))

  override def repairDelete(objectId: ObjectId, storePointer: Array[Byte], complete: Promise[Unit]): Unit =
    post(admitted(MappingAppendSize): release =>
      val reply = promiseReply(complete, s"repairDelete of $objectId")
      startRepairDelete(objectId, storePointer, r =>
        release()
        reply(r)))

  /** Rebuild only: the store is not live, so nothing else touches X's slot. Takes the slot on serial, writes the
    * segment in place on `io` (IoKind.RebuildWrite) and buffers the Mapping for `rebuildFlush`; the Future completes
    * once the write has returned (unforced). Fails with IllegalArgumentException on an invalid pointer or a slice
    * larger than a segment, and with an out-of-space IOException while writes are frozen or if the write itself hits
    * ENOSPC (DESIGN.md 2.12: RebuildingStore handles it; the store does not wait for space). Rebuild writes and
    * flushes run one at a time in call order (`rebuildSequence`).
    */
  override def rebuildWrite(pointer: ObjectPointer, objectType: ObjectType.Value, metadata: Metadata,
                            data: DataBuffer): Future[Unit] =
    try
      val x = decodeStorePointer(pointer.storePointer, layout.segmentCount).getOrElse:
        throw new IllegalArgumentException(s"invalid FSIF store pointer in $pointer")
      if data.size > layout.segmentPayloadSize then
        throw new IllegalArgumentException(
          s"slice of ${data.size} bytes exceeds the segment payload size ${layout.segmentPayloadSize}")
      val header = SegmentHeader.forSlice(objectType, pointer.id, x, metadata, data)
      val segment = SegmentHeader.encode(header) ++ data.getByteArray
      rebuildSequence.next(() => startRebuildWrite(x, pointer.id, segment))
    catch case NonFatal(t) => Future.failed(t)

  private def startRebuildWrite(x: Int, id: ObjectId, segment: Array[Byte]): Future[Unit] =
    if rebuildLost then
      Future.failed(rebuildLostError())
    else
      val done = Promise[Unit]()
      serial.execute: () =>
        val claimed = Try:
          throwIfFatal()
          throwIfFrozen()
          compaction.cancel(x) // the segment is written to X's slot directly, bypassing a move's copy
          rebuildMaps.get(x) match
            case Some((s, _)) =>
              rebuildMaps(x) = (s, id)
              (s, false)
            case None =>
              val mapped = index.slots(x) >= 0
              val s = if mapped then index.slots(x) else allocateSlot()
              rebuildMaps(x) = (s, id)
              (s, !mapped)
        claimed match
          case Failure(t) => done.failure(t)
          case Success((slot, fresh)) =>
            // A slot taken for this write alone is released, so the next flush never maps an unwritten segment.
            // Otherwise the slot holds an earlier or mapped copy of X that the resumed rebuild writes again.
            def failed(t: Throwable): Unit =
              if fresh then
                serial.execute: () =>
                  if rebuildMaps.get(x).exists(_._1 == slot) then
                    rebuildMaps.remove(x)
                    used.clear(slot)
                  done.failure(t)
              else
                done.failure(t)
            try
              io.execute(new IoTask(IoKind.RebuildWrite, () =>
                try
                  dataFile.write(layout.slotOffset(slot), segment)
                  done.success(())
                catch case NonFatal(t) => failed(t)))
            catch case NonFatal(t) => failed(t)
      done.future

  /** Forces `data`, then appends and forces the buffered Mappings (durable-before-map), then checkpoints, each step
    * chained on serial and `io` (no caller waits). Fails with an out-of-space IOException if `data`'s force hits
    * ENOSPC, or if the store is frozen before the Mappings are durable or the checkpoint has finished (DESIGN.md
    * 2.12). Mappings already appended then stay held and land once space returns. A force failure may have dropped
    * rebuild writes not yet mapped, so after one this incarnation fails every later rebuildWrite and rebuildFlush.
    * Covers every rebuildWrite called before it (`rebuildSequence`).
    */
  override def rebuildFlush(): Future[Unit] = rebuildSequence.next(() => startRebuildFlush())

  private def startRebuildFlush(): Future[Unit] =
    given ExecutionContext = ExecutionContext.parasitic
    if rebuildLost then
      Future.failed(rebuildLostError())
    else
      val forced = Promise[Unit]()
      onSerial:
        throwIfFatal()
        forceData(IoKind.DataForce)(r => forced.tryComplete(r))
      // A failure with ENOSPC set rebuildLost (dataLost) if any rebuild write was waiting for this force
      .flatMap(_ => forced.future)
      .flatMap: _ =>
        val appended = Promise[Unit]()
        onSerial:
          throwIfFatal()
          throwIfFrozen()
          addFreezeWaiter(appended)
          val maps = rebuildMaps.toList
          rebuildMaps.clear()
          maps.foreach:
            case (x, (slot, id)) =>
              compaction.cancel(x)
              assign(x, slot, id)
          if maps.isEmpty then
            appended.success(())
          else
            // In chunks, each admitted for journal room; they land in order, so the last one durable
            // means all are. The one exception to "a held operation has mutated nothing": the assigns above run
            // before the chunks are admitted. That is safe: the store is not live, data was forced before any assign
            // (durable-before-map holds for any index snapshot), no Delta's cancellation depends on these Mappings,
            // and a checkpoint's Barrier waits only on real appends.
            val chunks = maps.map { case (x, (slot, id)) => JournalRecord.Mapping(x, slot, id) }
              .grouped(rebuildMappingsPerAppend).toList
            val done = chunks.map: records =>
              val p = Promise[Unit]()
              admitted(records.size.toLong * MappingAppendSize): release =>
                if fatal.isDefined then
                  release()
                  p.tryFailure(new IOException(s"FSIF store $storeId has failed", fatal.get))
                else
                  onDurable(appendRecords(records)): r =>
                    release()
                    p.tryComplete(r)
              p.future
            // A freeze may have failed it first
            Future.sequence(done).onComplete(r => appended.tryComplete(r.map(_ => ())))
        // Completes when durable, on fail-stop, or with out-of-space when the store freezes
        .flatMap(_ => appended.future)
      .flatMap: _ =>
        val checkpointed = Promise[Unit]()
        onSerial:
          throwIfFatal()
          throwIfFrozen()
          addFreezeWaiter(checkpointed)
          startCheckpoint().onComplete(r => checkpointed.tryComplete(r))
        .flatMap(_ => checkpointed.future)

  // ---- Serial plumbing ----

  private def post(f: => Unit): Unit = serial.execute(() => guarded(f))

  private def guarded(f: => Unit): Unit =
    try f
    catch
      case NonFatal(t) =>
        logger.error(s"FSIF store $storeId: internal error: $t")
        failStop(t)
    finally
      try
        advanceCheckpoint()
        maybeCheckpoint()
        releaseCapHeld()
      catch
        case NonFatal(t) =>
          logger.error(s"FSIF store $storeId: internal error in a checkpoint: $t")
          failStop(t)
          advanceCheckpoint()
      try compaction.drive()
      catch
        case NonFatal(t) =>
          logger.error(s"FSIF store $storeId: compaction failed: $t")
          failStop(t)
          compaction.drive()
      releaseThrottled()
      maybeForceData()
      checkQuiesce()

  /** Runs `f` on serial (outside `guarded`, as a caller's bookkeeping); the Future carries its result or throw */
  private def onSerial[A](f: => A): Future[A] =
    val p = Promise[A]()
    serial.execute(() => p.complete(Try(f)))
    p.future

  private def throwIfFatal(): Unit =
    fatal.foreach(t => throw new IOException(s"FSIF store $storeId has failed", t))

  private def throwIfFrozen(): Unit =
    if frozen then
      throw outOfSpace()

  private def rebuildLostError(): IOException =
    new IOException(s"No space left on device: a force of FSIF store $storeId's data failed, so rebuild " +
      "writes since the last rebuildFlush may be lost; reopen the store to resume the rebuild")

  /** Matches FsifIo.isOutOfSpace and RebuildingStore's out-of-space test */
  private def outOfSpace(): IOException =
    new IOException(s"No space left on device: FSIF store $storeId has frozen writes")

  /** Runs `op` now, or after the copy-on-write in progress for `x` has appended its Mapping */
  private def withExt(x: Int)(op: => Unit): Unit =
    gated.get(x) match
      case Some(q) => q.append(() => guarded(op))
      case None => op

  /** Runs the operations held behind x's copy-on-write, in order, until one starts another copy-on-write */
  private def releaseExt(x: Int): Unit =
    val q = gated.remove(x).getOrElse(mutable.ArrayDeque())
    while q.nonEmpty && !gated.contains(x) do
      q.removeHead()()
    if q.nonEmpty then
      gated(x).prependAll(q)

  /** Runs `append` (which appends a Mapping to `slot`) once no unforced tail copy-on-write slot lies below `slot` */
  private def afterTailCows(slot: Int)(append: => Unit): Unit =
    if tailCows.headOption.exists(_ < slot) then
      awaitingTail += ((slot, () => guarded(append)))
    else
      append

  private def tailCowDone(f: Int): Unit =
    tailCows -= f
    val ready = awaitingTail.filter((slot, _) => !tailCows.headOption.exists(_ < slot)).toList
    awaitingTail.filterInPlace((slot, _) => tailCows.headOption.exists(_ < slot))
    ready.foreach((_, run) => run())

  /** Replies IOFailure if `f` throws, then rethrows so the caller's `guarded` fail-stops */
  private def replyOnError(reply: Reply)(f: => Unit): Unit =
    try f
    catch
      case NonFatal(t) =>
        reply(Right(CommitError.IOFailure))
        throw t

  private def promiseReply(p: Promise[Unit], what: String): Reply = {
    case Left(_) => p.trySuccess(())
    case Right(err) => p.tryFailure(new FsifBackend.OperationFailed(s"$what on store $storeId failed: $err"))
  }

  private def onDurable(f: Future[?])(body: Try[Unit] => Unit): Unit =
    f.onComplete(r => guarded(body(r.map(_ => ()))))(using ExecutionContext.parasitic)

  private def checkQuiesce(): Unit =
    if quiescers.nonEmpty && idle then
      val ps = quiescers.toList
      quiescers.clear()
      ps.foreach(_.trySuccess(()))

  /** After a fatal error, held work no longer counts, but io still in flight does, so `close` never closes a file
    * under it (the device journal's writes touch none of the store's files). After an abandoning close only io in
    * flight counts.
    */
  private def idle: Boolean =
    if abandoned then
      !ioInFlight
    else
      gated.isEmpty && writesInFlight == 0 && readsInFlight == 0 && checkpoint.isEmpty && compaction.idle &&
        !dataForceInFlight && cowIo == 0 &&
        (fatal.isDefined ||
          (!frozen && throttled.isEmpty && lastAppend.isCompleted && unappliedCount == 0 && capHeld.isEmpty))

  /** An io task of this store may still touch its files */
  private def ioInFlight: Boolean =
    writesInFlight > 0 || readsInFlight > 0 || cowIo > 0 || compactionIo > 0 || dataForceInFlight ||
      checkpoint.exists(_.ioInFlight)

  /** A close of a frozen store (DESIGN.md 2.10) abandons everything held. Called on serial once both hold. */
  private def abandonHeld(): Unit =
    if !abandoned then
      logger.warn(s"FSIF store $storeId: closing while out of space; abandoning ${heldOps.size + retryingOps.size} " +
        "held operations as a crash would (acknowledged commits are durable in the journal)")
      abandoned = true
      heldOps.clear()
      retryingOps.clear()
      capHeld.clear()
      // Appends waiting for a drain never issue, and the checkpoint never finishes: close waits for neither
      drainBuffer.clear()
      checkpoint.foreach(_.done.tryFailure(outOfSpace()))
      val waiters = freezeWaiters.toList
      freezeWaiters.clear()
      waiters.foreach(_.tryFailure(outOfSpace()))
  // ---- Failure handling ----
  //
  // Out of space freezes writes. Every I/O source (copy-on-write write/force, in-place
  // write, checkpoint step, compaction write/force and truncation) that fails with ENOSPC calls `hold` with a key, a
  // `retry` that re-issues exactly the failed I/O (each such step is re-runnable from its start) and an `abort` for
  // fail-stop. Nothing held completes, with an error or otherwise. While any operation is held the store is frozen:
  // in-place writes, checkpoint steps, compaction moves and truncation start nothing new (their own held retries
  // excepted), commits are still accepted and journaled, and reads go on,
  // overlaying pending Deltas. Every `tuning.enospcRetry` a retry round re-issues every held operation; one that
  // succeeds calls `released`, one that hits ENOSPC again is held again. When none is held or retrying, the store
  // unfreezes and the paused work resumes. Any other I/O error, including one during a retry, is fail-stop.

  /** Holds an operation whose I/O hit ENOSPC, freezing the store; `retry` runs in the next retry round */
  private def hold(key: AnyRef, kind: String, retry: () => Unit, abort: () => Unit): Unit =
    if fatal.isEmpty && !abandoned then
      holdCounts.synchronized(holdCounts(kind) = holdCounts.getOrElse(kind, 0) + 1)
      retryingOps.remove(key)
      heldOps(key) = new HeldOp(retry, abort)
      if !frozen then
        logger.warn(s"FSIF store $storeId: out of space; writes frozen, retrying every ${tuning.enospcRetry}")
        frozen = true
        val waiters = freezeWaiters.toList
        freezeWaiters.clear()
        waiters.foreach(_.tryFailure(outOfSpace()))
      if closing then
        abandonHeld()
        // Not every caller is guarded: the waiting close re-checks idle
        // in a guarded task's epilogue
        post(())
      else
        scheduleRetry()

  /** The held operation `key` succeeded (or became moot); the last one to do so unfreezes the store. No effect if
    * `key` is not held.
    */
  private def released(key: AnyRef): Unit =
    if retryingOps.remove(key).isDefined || heldOps.remove(key).isDefined then
      if frozen && !abandoned && heldOps.isEmpty && retryingOps.isEmpty then
        logger.info(s"FSIF store $storeId: space is available again; writes resume")
        frozen = false
        // Paused in-place writes restart now; checkpoints, compaction and backpressure resume in a guarded task's
        // epilogue (not every caller is guarded)
        slotStates.values.toList.foreach(st => kick(st))
        post(())

  private def scheduleRetry(): Unit =
    if !retryScheduled then
      retryScheduled = true
      scheduler.schedule(tuning.enospcRetry, () => post(retryRound()))

  /** Re-issues every held operation's I/O */
  private def retryRound(): Unit =
    retryScheduled = false
    if fatal.isEmpty && !abandoned && heldOps.nonEmpty then
      val round = heldOps.toList
      heldOps.clear()
      // The whole round counts as retrying before any retry runs: one that releases synchronously must not find
      // both maps empty and unfreeze while later ops of the round are still unretried
      round.foreach((key, op) => retryingOps(key) = op)
      round.foreach: (key, op) =>
        // A retry earlier in this round may have fail-stopped, which aborted the rest
        if fatal.isEmpty && retryingOps.contains(key) then
          op.retry()

  private def addFreezeWaiter(p: Promise[Unit]): Unit =
    freezeWaiters.filterInPlace(!_.isCompleted)
    freezeWaiters += p

  /** Stops accepting writes: pending commits complete with IOFailure (appends waiting for a drain, held operations'
    * aborts; appends already issued complete as the journal writes or fails them), later commits likewise, and reads
    * with CorruptedObject. ENOSPC retries stop. Calls onFatal once. The attachment stays live (no detach): its
    * records stay in the journal until the copy's move out of replay's scope releases it.
    */
  private def failStop(t: Throwable): Unit =
    if fatal.isEmpty then
      logger.error(s"FSIF store $storeId: fatal I/O error, failing the store: $t")
      fatal = Some(t)
      frozen = false
      val buffered = drainBuffer.toList
      drainBuffer.clear()
      buffered.foreach((_, p) => p.tryFailure(t))
      // Each sees `fatal` and fails with IOFailure
      val capped = capHeld.toList
      capHeld.clear()
      capped.foreach(startHeld(_, reserved = false))
      val held = (heldOps.values ++ retryingOps.values).toList
      heldOps.clear()
      retryingOps.clear()
      held.foreach: op =>
        try op.abort()
        catch case NonFatal(e) => logger.error(s"FSIF store $storeId: aborting a held operation threw $e")
      val acks = throttled.toList
      throttled.clear()
      acks.foreach(_(Right(CommitError.IOFailure)))
      try onFatal(t)
      catch case NonFatal(e) => logger.error(s"FSIF store $storeId: onFatal threw $e")

  /** `reply`, recording the time from now until it's called */
  private def timed(stage: String, reply: Reply): Reply =
    val start = System.nanoTime()
    r =>
      BackendTiming.report.record(stage, System.nanoTime() - start)
      reply(r)

  /** Backpressure: a successful reply of a commit that arrived while unapplied Delta bytes exceeded
    * `tuning.unappliedBound` waits until they no longer do
    */
  private def ack(reply: Reply, wasThrottled: Boolean): Unit =
    if wasThrottled && unappliedBytes > tuning.unappliedBound then
      throttled += timed("fsif backpressure", reply)
    else
      reply(Left(()))

  /** Run after every serial task */
  private def releaseThrottled(): Unit =
    if throttled.nonEmpty && unappliedBytes <= tuning.unappliedBound then
      val acks = throttled.toList
      throttled.clear()
      acks.foreach(_(Left(())))

  // ---- Slot allocation and freeing ----

  /** Maps ext x to `slot` (-1: unmapped) as occupant `id`, keeping `slotOwner` in step */
  private def assign(x: Int, slot: Int, id: ObjectId): Unit =
    val old = index.slots(x)
    if old >= 0 && slotOwner.get(old).contains(x) then slotOwner.remove(old)
    index.slots(x) = slot
    index.ids(x) = id
    if slot >= 0 then slotOwner(slot) = x

  /** The lowest free slot, always: recovery bounds slots by assuming that allocation never skips one */
  private def allocateSlot(): Int =
    val s = used.nextClearBit(0)
    if s > slotTotal then
      throw new IllegalStateException(s"lowest free slot $s is above the slot count $slotTotal")
    used.set(s)
    if s == slotTotal then
      slotTotal += 1
    s

  private def slotState(slot: Int): SlotState = slotStates.getOrElseUpdate(slot, new SlotState(slot))

  private def dropIfUnused(st: SlotState): Unit =
    if st.unused && slotStates.get(st.slot).contains(st) then
      slotStates.remove(st.slot)

  private def cancelQueued(st: SlotState): Unit =
    val dropped = st.cancelQueued()
    st.version += 1
    dropped.foreach(finishDelta)

  /** A dead occupant's written but unforced Deltas are cancelled: never forced, never rewritten */
  private def cancelWritten(st: SlotState): Unit =
    for i <- st.forced until st.applied do
      val pd = st.deltas(i)
      if !pd.done then
        dropUnforced(pd)
        finishDelta(pd)
    st.forced = st.applied

  /** A data force failed: `st`'s written but unforced Deltas may not be on disk, so they are queued again */
  private def requeueWritten(st: SlotState): Unit =
    for i <- st.forced until st.applied do
      dropUnforced(st.deltas(i))
    st.applied = st.forced
    st.version += 1

  private def dropUnforced(pd: PendingDelta): Unit =
    if pd.tag >= 0 then
      pd.tag = -1
      unforcedCount -= 1
      unforcedBytes -= pd.bytes

  /** A Delta is forced in place or cancelled: it no longer counts as unapplied or holds back a checkpoint */
  private def finishDelta(pd: PendingDelta): Unit =
    if !pd.done then
      pd.done = true
      unappliedCount -= 1
      unappliedBytes -= pd.bytes
      resolved(pd)

  /** The occupant of `slot` is dead (deleted, replaced by copy-on-write): its queued in-place writes are cancelled,
    * and the slot is freed once the unmapping record is durable (`unmapDurable`) and nothing is in flight on it.
    */
  private def kill(slot: Int): SlotState =
    val st = slotState(slot)
    cancelQueued(st)
    cancelWritten(st)
    st.dead = true
    st.prune()
    released(st) // a held in-place write of the dead occupant was just cancelled
    st

  private def unmapDurable(st: SlotState): Unit =
    st.unmapDurable = true
    tryFree(st)

  private def tryFree(st: SlotState): Unit =
    if st.dead && st.unmapDurable && st.reads == 0 && st.writing == 0 && slotStates.get(st.slot).contains(st) then
      slotStates.remove(st.slot)
      used.clear(st.slot)

  // ---- In-place writes ----

  /** A Delta was forced in place or cancelled: it no longer holds back a checkpoint of its journal */
  private def resolved(pd: PendingDelta): Unit =
    val left = unappliedBySeq.getOrElse(pd.journalSeq, 0) - 1
    if left > 0 then unappliedBySeq(pd.journalSeq) = left else unappliedBySeq.remove(pd.journalSeq)

  private def addDelta(slot: Int, d: JournalRecord.Delta): PendingDelta =
    val pd = new PendingDelta(d.header, d.ranges)
    pd.journalSeq = appendSeq
    unappliedBySeq(appendSeq) = unappliedBySeq.getOrElse(appendSeq, 0) + 1
    val st = slotState(slot)
    st.deltas += pd
    st.version += 1
    unappliedCount += 1
    unappliedBytes += pd.bytes
    compaction.onDelta(slot, pd)
    pd

  /** Starts the next coalesced in-place write for `st` if none is in flight. Physical writes per slot are serial.
    * While frozen, only a retry of `st`'s own held write starts one. Returns whether a write was started.
    */
  private def kick(st: SlotState, retrying: Boolean = false): Boolean =
    if fatal.isEmpty && (!frozen || retrying) && !st.dead && slotStates.get(st.slot).contains(st) then
      val batch = st.nextWritable()
      if batch.isEmpty then
        false
      else
        st.writing = batch.size
        writesInFlight += 1
        val base = layout.slotOffset(st.slot)
        val header = SegmentHeader.encode(batch.last.header)
        val epoch = dataEpoch
        st.version += 1
        try
          io.execute(new IoTask(IoKind.InPlace, () => {
            val r = Try {
              batch.foreach(_.ranges.foreach(r => dataFile.write(base + SegmentHeader.Size + r.offset, r.bytes)))
              dataFile.write(base, header)
            }
            post(inPlaceDone(st, batch, epoch, r))
          }))
        catch
          case NonFatal(t) => inPlaceDone(st, batch, epoch, Failure(t))
        true
    else
      false

  /** A held in-place write's retry; the write is moot if its occupant died or its Deltas went meanwhile */
  private def retryInPlace(st: SlotState): Unit =
    if !kick(st, retrying = true) then
      released(st)

  /** A write is written but unforced: it waits in `unforced` for a data force that covers it */
  private def inPlaceDone(st: SlotState, batch: List[PendingDelta], epoch: Long, r: Try[Unit]): Unit =
    writesInFlight -= 1
    st.version += 1
    // A data force failed while this write was in flight: the slot's written run (left alone by dataLost while the
    // write was in flight) and this batch may both be lost, so both are queued again
    val lost = epoch != dataEpoch && !st.dead
    if lost then
      requeueWritten(st)
    r match
      case Failure(t) if fatal.isEmpty && FsifIo.isOutOfSpace(t) =>
        // The batch stays in the slot's list, queued again, so reads keep overlaying it until it lands
        logger.warn(s"FSIF store $storeId: in-place write to slot ${st.slot} is out of space; holding it")
        st.writing = 0
        if st.dead then
          // The occupant died while this write was in flight, so kill() could not cancel the batch: cancel it now
          cancelQueued(st)
          tryFree(st)
          released(st)
        else
          hold(st, "in-place", () => retryInPlace(st), () => tryFree(st))
      case Failure(t) =>
        logger.error(s"FSIF store $storeId: in-place write to slot ${st.slot} failed: $t")
        st.writing = 0
        failStop(t)
        tryFree(st)
      case Success(_) =>
        st.writing = 0
        if st.dead then
          // The occupant died while this write was in flight: the batch is cancelled like the rest of its Deltas
          st.applied += batch.size
          st.forced = st.applied
          batch.foreach(finishDelta)
        else if !lost then
          val tag = nextForceId
          batch.foreach: pd =>
            pd.tag = tag
            unforced += Unforced(st, pd, tag)
            unforcedCount += 1
            unforcedBytes += pd.bytes
          st.applied += batch.size
        released(st)
        st.prune()
        if st.dead then
          tryFree(st)
        else
          kick(st)
          dropIfUnused(st)

  // ---- Data forces ----

  /** Forces `data`; `done` runs on serial once a force issued after this call completes. Forces run one at a time,
    * so a success covers every write completed before the call. On ENOSPC every waiter fails, including those for
    * the next force, since a write they rely on may have been dropped (see `dataLost`); on any other failure the
    * store fail-stops and every waiter fails.
    */
  private def forceData(kind: IoKind)(done: Try[Unit] => Unit): Unit =
    dataForceWaiters += ((kind, done))
    startDataForce()

  private def startDataForce(): Unit =
    if !dataForceInFlight && dataForceWaiters.nonEmpty then
      val waiters = dataForceWaiters.toList
      dataForceWaiters.clear()
      fatal match
        case Some(t) =>
          val err = new IOException(s"FSIF store $storeId has failed", t)
          waiters.foreach((_, cb) => cb(Failure(err)))
        case None if abandoned => () // nothing new is issued, and abandoned work never completes
        case None =>
          val id = nextForceId
          nextForceId += 1
          dataForceInFlight = true
          try
            io.execute(new IoTask(waiters.head._1, () => {
              val forceStart = System.nanoTime()
              val r = Try(dataFile.force())
              BackendTiming.report.record("fsif data force", System.nanoTime() - forceStart)
              post(dataForceDone(id, waiters, r))
            }))
          catch
            case NonFatal(t) => dataForceDone(id, waiters, Failure(t))

  private def dataForceDone(id: Long, waiters: List[(IoKind, Try[Unit] => Unit)], r: Try[Unit]): Unit =
    dataForceInFlight = false
    r match
      case Success(_) =>
        forcedUpTo(id)
        waiters.foreach((_, cb) => cb(r))
      case Failure(t) =>
        if fatal.isEmpty && FsifIo.isOutOfSpace(t) then
          logger.warn(s"FSIF store $storeId: a force of the data file is out of space; re-issuing every write it " +
            "may have dropped before forcing again")
          dataLost()
        else
          logger.error(s"FSIF store $storeId: a force of the data file failed: $t")
          failStop(t)
        val all = waiters ++ dataForceWaiters
        dataForceWaiters.clear()
        all.foreach((_, cb) => cb(Failure(t)))
    startDataForce()

  /** Data force `id` succeeded: every in-place Delta written before it was issued is forced */
  private def forcedUpTo(id: Long): Unit =
    val touched = mutable.LinkedHashSet[SlotState]()
    while unforced.nonEmpty && unforced.head.tag <= id do
      val u = unforced.removeHead()
      if u.pd.tag == u.tag && !u.pd.done then
        dropUnforced(u.pd)
        finishDelta(u.pd)
        touched += u.st
    touched.foreach: st =>
      while st.forced < st.applied && st.deltas(st.forced).done do
        st.forced += 1
      st.prune()
      if st.dead then tryFree(st) else dropIfUnused(st)

  /** A data force failed with ENOSPC, so any write not yet covered by a successful force may be gone: in-place Deltas
    * written since are queued again (those with a write in flight when it completes), a move re-queues its writes
    * into f, a copy-on-write in progress rewrites its segment (through its own hold), and unmapped rebuild writes
    * make this incarnation refuse further rebuild work. Re-queued Deltas freeze the store, and the retry round rewrites
    * them.
    */
  private def dataLost(): Unit =
    dataEpoch += 1
    var requeued = false
    slotStates.values.foreach: st =>
      if !st.dead && st.writing == 0 && st.applied > st.forced then
        requeueWritten(st)
        requeued = true
      else if !st.dead && st.writing > 0 then
        // Its written run is queued again once the write in flight completes (inPlaceDone); until then no force may
        // count it as forced, since a force issued meanwhile would succeed without the dropped bytes
        for i <- st.forced until st.applied do
          dropUnforced(st.deltas(i))
    compaction.dataLost()
    if rebuildMaps.nonEmpty then
      rebuildLost = true
    // A move or copy-on-write waiting for this force holds itself; Deltas written in place are rewritten by this hold
    if requeued then
      hold(DataLostHold, "data-force", () => {
        slotStates.values.toList.foreach(st => kick(st, retrying = true))
        released(DataLostHold)
      }, () => ())

  /** Run after every serial task: forces `data` when written but unforced Deltas are what something waits for (a
    * quiesce, a throttled reply, a checkpoint's step 2) or exceed half of `tuning.unappliedBound`
    */
  private def maybeForceData(): Unit =
    if fatal.isEmpty && !frozen && !backgroundForce && unforcedCount > 0 &&
      (quiescers.nonEmpty || throttled.nonEmpty || unforcedBytes * 2 >= tuning.unappliedBound ||
        checkpoint.exists(_.phase == CheckpointPhase.Applying))
    then
      backgroundForce = true
      forceData(IoKind.DataForce)(_ => backgroundForce = false)

  // ---- Journal appends and checkpoints ----

  /** Every journal append goes through here, so one store's records reach the device journal in order (DESIGN.md
    * 3.3). While a checkpoint drains, appends wait in `drainBuffer`, in order (Ruling R8).
    */
  private def appendRecords(records: List[JournalRecord]): Future[Long] =
    val f =
      if checkpoint.exists(_.phase == CheckpointPhase.Draining) then
        val p = Promise[Long]()
        drainBuffer += ((records, p))
        p.future
      else
        journal.append(attachment, records)
    lastAppend = f
    f

  /** The trigger, run after every serial task: the journal asked for one (its records pin the ring's oldest file), or
    * an operation waits for journal room while records are uncovered. Never while frozen (the held operations wait for
    * space like everything else) or once detached. A closing store still checkpoints: its quiesce waits for its held
    * operations, whose room may return only once it does, and its detach comes only after that quiesce.
    */
  private def maybeCheckpoint(): Unit =
    if checkpoint.isEmpty && fatal.isEmpty && !frozen && !detached &&
      (checkpointAsked || capHeld.nonEmpty && (lastAppend ne snapshotTail))
    then
      startCheckpoint()

  /** Runs `op` now if the journal reserves `bound` bytes for it and nothing is held before it, else holds it until
    * the journal reports room. `op` receives a release, which it calls once when it replies (its appends are then
    * written) or never appends: the reservation goes back.
    */
  private def admitted(bound: Long)(op: (() => Unit) => Unit): Unit =
    val h = new CapHeld(bound, op)
    if capHeld.isEmpty && fatal.isDefined then
      startHeld(h, reserved = false)
    else if capHeld.isEmpty && journal.tryReserve(attachment, bound) then
      startHeld(h, reserved = true)
    else
      if capHeld.isEmpty then
        logger.warn(s"FSIF store $storeId: the device journal has no room for $bound bytes; holding writes until " +
          "checkpoints free it")
      capHeld += h
      post(()) // the epilogue starts the checkpoint, also for a caller outside a guarded task (rebuildFlush)

  private def startHeld(h: CapHeld, reserved: Boolean): Unit =
    if reserved then
      capOutstanding += h.bound
    var released = false
    h.op { () =>
      if !released then
        released = true
        if reserved then
          capOutstanding -= h.bound
          journal.unreserve(attachment, h.bound)
    }

  /** Run after every serial task: admits held operations, in order, while the journal reserves room for them */
  private def releaseCapHeld(): Unit =
    var more = true
    while more && capHeld.nonEmpty && !abandoned do
      if fatal.isDefined then
        startHeld(capHeld.removeHead(), reserved = false)
      else if journal.tryReserve(attachment, capHeld.head.bound) then
        startHeld(capHeld.removeHead(), reserved = true)
      else
        more = false

  /** Step 1 begins: the map as of the last record appended is index s+1's content; later appends wait until that
    * last one is durable. `detach`: the index is written detached and the attachment released (a close).
    */
  private def startCheckpoint(detach: Boolean = false): Future[Unit] =
    checkpoint match
      case Some(cp) => cp.done.future
      case None =>
        fatal match
          case Some(t) => Future.failed(new IOException(s"FSIF store $storeId has failed", t))
          case None if detached => Future.failed(new IOException(s"FSIF store $storeId is closed"))
          case None =>
            val cp = new Checkpoint(currentSeq + 1, index.copy(), lastAppend)
            cp.detach = detach
            checkpoint = Some(cp)
            checkpointAsked = false
            appendSeq = cp.seq
            snapshotTail = lastAppend
            wake(cp.oldTail)
            cp.done.future

  /** Re-runs advanceCheckpoint once `f` completes */
  private def wake(f: Future[?]): Unit = f.onComplete(_ => post(()))(using ExecutionContext.parasitic)

  /** Moves the running checkpoint forward as far as its conditions allow. Called after every serial task. */
  private def advanceCheckpoint(): Unit =
    checkpoint.foreach: cp =>
      if fatal.isDefined then
        if !cp.ioInFlight then
          abandon(cp)
      else if abandoned then
        () // a frozen close: the checkpoint never finishes
      else
        if cp.phase == CheckpointPhase.Draining then
          // No I/O, so it runs while frozen too: commits made meanwhile are not held behind it
          cp.oldTail.value.foreach:
            case Failure(t) =>
              failStop(t)
              if !cp.ioInFlight then abandon(cp)
            case Success(serial) =>
              cp.covered = serial
              cp.phase = CheckpointPhase.Applying
              val buffered = drainBuffer.toList
              drainBuffer.clear()
              buffered.foreach((records, p) => p.completeWith(journal.append(attachment, records)))
        if fatal.isEmpty && !frozen then
          cp.phase match
            case CheckpointPhase.Applying =>
              // Every Delta of the snapshot's epoch is forced in place (maybeForceData forces the written ones) or
              // cancelled. A cancelled one's slot may still be mapped in the snapshot, so the record that cancelled it
              // (appended after the snapshot) must be durable too: wait for everything appended so far.
              if !unappliedBySeq.keysIterator.exists(_ < cp.seq) then
                cp.phase = CheckpointPhase.Barrier
                cp.barrier = lastAppend
                if cp.barrier.isCompleted then finish(cp) else wake(cp.barrier)
            case CheckpointPhase.Barrier =>
              if cp.barrier.isCompleted then
                finish(cp)
            case CheckpointPhase.Draining | CheckpointPhase.Finishing => ()

  /** Step 3: index s+1 (covering S, detached for a close) into the other index file, forced, then index s emptied.
    * Idempotent, so it can be re-run from its start. Step 2's force of `data` is already done: a Delta counts as
    * applied only once a data force covering its in-place write has succeeded. Then the journal is told: S is covered,
    * or the attachment is released.
    */
  private def finish(cp: Checkpoint): Unit =
    cp.phase = CheckpointPhase.Finishing
    val oldIndex = activeIndex
    val newIndex = FsifRecovery.IndexFiles.find(_ != oldIndex).get
    val meta = IndexMeta(journalId, attachment, cp.covered, detached = cp.detach)
    checkpointIo(cp) {
      withFile(newIndex): f =>
        f.truncate(0)
        f.write(0, IndexFile.encode(cp.seq, meta, cp.snapshot))
        f.force()
      withFile(oldIndex): f =>
        f.truncate(0)
        f.force()
    } { _ =>
      activeIndex = newIndex
      currentSeq = cp.seq
      checkpoint = None
      if cp.detach then
        detached = true
        journal.release(attachment)
      else
        journal.covered(attachment, cp.covered)
      cp.done.success(())
    }

  private def abandon(cp: Checkpoint): Unit =
    checkpoint = None
    cp.done.tryFailure(new IOException(s"FSIF store $storeId has failed", fatal.orNull))

  private def withFile(name: String)(f: FsifFile => Unit): Unit =
    val file = files.open(name)
    try f(file)
    finally file.close()

  /** Runs one checkpoint step on io, then `next` on serial. ENOSPC holds the step, which the retry round re-runs
    * from its start; any other failure is fail-stop (DESIGN.md 2.11). A success that arrives after a fatal error is
    * discarded.
    */
  private def checkpointIo[A](cp: Checkpoint)(work: => A)(next: A => Unit): Unit =
    val step = () => work
    def run(): Unit =
      cp.ioInFlight = true
      def done(r: Try[A]): Unit =
        cp.ioInFlight = false
        r match
          case Failure(t) if fatal.isEmpty && FsifIo.isOutOfSpace(t) =>
            logger.warn(s"FSIF store $storeId: checkpoint to seq ${cp.seq} is out of space; holding it")
            hold(cp, "checkpoint", () => run(), () => ())
          case Failure(t) =>
            logger.error(s"FSIF store $storeId: checkpoint to seq ${cp.seq} failed: $t")
            failStop(t)
          case Success(a) =>
            released(cp)
            if fatal.isEmpty && !abandoned then next(a)
      try
        io.execute(new IoTask(IoKind.Checkpoint, () => {
          val r = Try(step())
          post(done(r))
        }))
      catch
        case NonFatal(t) => done(Failure(t))
    run()

  // ---- Commit and repair ----

  /** `release` is called with the first reply: the commit's journal reservation goes back */
  private def update(state: CommitState, repairing: Boolean, reply0: Reply, release: () => Unit,
                     onForeignOccupant: ObjectId => Unit = _ => ()): Unit =
    var replied = false
    val wasThrottled = unappliedBytes > tuning.unappliedBound
    val reply: Reply = r =>
      if !replied then
        replied = true
        release()
        r match
          case Left(_) => ack(reply0, wasThrottled)
          case Right(_) => reply0(r)
    try
      if fatal.isDefined then
        reply(Right(CommitError.IOFailure))
      else
        decodeStorePointer(state.pointer.storePointer, layout.segmentCount) match
          case None => reply(Right(CommitError.InvalidPointer))
          case Some(x) =>
            if state.data.size > layout.segmentPayloadSize then
              reply(Right(CommitError.SliceTooLarge))
            else
              withExt(x)(replyOnError(reply)(updateExt(x, state, repairing, reply, onForeignOccupant)))
    catch
      case NonFatal(t) =>
        reply(Right(CommitError.IOFailure))
        throw t

  /** The commit decision table, run once X has no copy-on-write in progress */
  private def updateExt(x: Int, state: CommitState, repairing: Boolean, reply: Reply,
                        onForeignOccupant: ObjectId => Unit): Unit =
    val id = state.objectId
    val slot = index.slots(x)
    val occupant = index.ids(x)
    // Frontend repairs a missed allocation with allocating = false, so a repair allocates an unmapped X.
    // A repair never overwrites a different occupant: it reports the occupant (RepairSlotOccupied), and the repairer
    // drops it through repairDelete once the allocation tree no longer lists it and the repaired object is shown
    // still live (StoreRepairer.dropOccupant).
    val allocating = if repairing then slot < 0 else state.allocating
    if abandoned then
      () // released from behind a gate after an abandoning close: never completes, as if the store had crashed
    else if fatal.isDefined then
      reply(Right(CommitError.IOFailure))
    else if state.metadata.refcount.count == 0 then
      if slot >= 0 && occupant != id then
        logger.warn(s"FSIF store $storeId: delete of $id at ext $x, which holds $occupant; not deleting it")
        reply(Right(CommitError.ObjectMismatch))
      else
        deleteExt(x, reply)
    else if !allocating && (slot < 0 || occupant != id) then
      if repairing && slot >= 0 then onForeignOccupant(occupant)
      reply(Right(CommitError.ObjectMismatch))
    else
      if allocating && slot >= 0 && occupant != id then
        logger.warn(s"FSIF store $storeId: allocating $id at ext $x over $occupant (a missed delete); overwriting it")
      val header = SegmentHeader.forSlice(state.objectType, id, x, state.metadata, state.data)
      val bytes = state.data.getByteArray
      if state.form == UpdateForm.Full && bytes.length > tuning.cowThreshold then
        copyOnWrite(x, id, header, bytes, timed("fsif copy-on-write", reply))
      else
        journaled(x, id, header, bytes, state.form, timed("fsif journaled", reply))

  private def journaled(x: Int, id: ObjectId, header: SegmentHeader, bytes: Array[Byte], form: UpdateForm,
                        reply: Reply): Unit =
    val slot = index.slots(x)
    if slot < 0 || index.ids(x) != id then
      // A new occupant: into the lowest free slot, or over a missed delete's occupant in place. Map and the full
      // Delta go in one append, so in one batch; replay drops everything for X before the Map.
      val target = if slot < 0 then allocateSlot() else slot
      def install(): Unit =
        if slot >= 0 then
          compaction.cancel(x)
          cancelQueued(slotState(slot))
        assign(x, target, id)
        val d: JournalRecord.Delta = JournalRecord.Delta(x, target, header, List(DeltaRange(0, bytes)))
        appendDelta(target, List(JournalRecord.Mapping(x, target, id), d), d, reply)
      if slot < 0 && tailCows.headOption.exists(_ < target) then
        // X waits, like behind a copy-on-write, so its later records still follow this Mapping
        gated(x) = mutable.ArrayDeque()
        afterTailCows(target):
          try
            if fatal.isDefined then reply(Right(CommitError.IOFailure)) else replyOnError(reply)(install())
          finally releaseExt(x)
      else
        install()
    else
      val d: JournalRecord.Delta = JournalRecord.Delta(x, slot, header, rangesOf(bytes, form))
      appendDelta(slot, List(d), d, reply)

  private def rangesOf(bytes: Array[Byte], form: UpdateForm): List[DeltaRange] =
    val full = List(DeltaRange(0, bytes))
    form match
      case UpdateForm.Full => full
      case UpdateForm.MetadataOnly => Nil
      case UpdateForm.Ranges(_, spans) =>
        val valid = spans.forall((o, l) => o >= 0 && l >= 0 && o.toLong + l <= bytes.length)
        if !valid then
          logger.warn(s"FSIF store $storeId: update spans $spans do not fit a ${bytes.length} byte slice; " +
            "journaling the whole slice")
          full
        else if spans.iterator.map((_, l) => JournalFormat.RangeOverhead.toLong + l).sum >
          JournalFormat.RangeOverhead + bytes.length
        then
          full // never encodes larger than the whole slice, so appendBound holds
        else
          spans.map((o, l) => DeltaRange(o, java.util.Arrays.copyOfRange(bytes, o, o + l)))

  private def appendDelta(slot: Int, records: List[JournalRecord], d: JournalRecord.Delta, reply: Reply): Unit =
    val pd = addDelta(slot, d)
    onDurable(appendRecords(records)):
      case Success(_) =>
        pd.durable = true
        slotStates.get(slot).foreach(st => kick(st))
        reply(Left(()))
      case Failure(_) =>
        reply(Right(CommitError.IOFailure))

  /** Unmaps X. An already unmapped X appends nothing: it completes at once, or once the record that unmapped it is
    * durable, so the acknowledgement never precedes the delete it relies on.
    */
  private def deleteExt(x: Int, reply: Reply): Unit =
    val slot = index.slots(x)
    if slot < 0 then
      unmapping.get(x) match
        case Some(f) => onDurable(f)(r => reply(if r.isSuccess then Left(()) else Right(CommitError.IOFailure)))
        case None => reply(Left(()))
    else
      compaction.cancel(x)
      assign(x, -1, Zero)
      val dead = kill(slot)
      val f = appendRecords(List(JournalRecord.Mapping(x, -1, Zero)))
      unmapping(x) = f
      onDurable(f):
        case Success(_) =>
          if unmapping.get(x).contains(f) then unmapping.remove(x)
          unmapDurable(dead)
          reply(Left(()))
        case Failure(_) =>
          reply(Right(CommitError.IOFailure))

  /** Durable-before-map: the whole segment is written to a free slot f and forced before Mapping(X, f) is appended.
    * X is gated meanwhile, so every later record for X follows the Mapping and targets f.
    */
  private def copyOnWrite(x: Int, id: ObjectId, header: SegmentHeader, bytes: Array[Byte], reply: Reply): Unit =
    compaction.cancel(x)
    val before = slotTotal
    val f = allocateSlot()
    if f == before then
      tailCows += f
    gated(x) = mutable.ArrayDeque()
    val segment = SegmentHeader.encode(header) ++ bytes
    val key = new Object
    def issue(): Unit =
      val epoch = dataEpoch
      cowIo += 1
      try
        io.execute(new IoTask(IoKind.Cow, () => {
          val r = Try(dataFile.write(layout.slotOffset(f), segment))
          post(segmentWritten(epoch, r))
        }))
      catch
        // A rejected task fails like a failed write: fail-stop, reply, and release the gate and tail slot
        case NonFatal(t) => segmentWritten(epoch, Failure(t))
    def segmentWritten(epoch: Long, r: Try[Unit]): Unit =
      cowIo -= 1
      r match
        case Success(_) if epoch != dataEpoch =>
          // A data force failed while the segment was being written, so it may be lost: held, then rewritten
          cowWritten(key, () => issue(), x, id, f, Failure(new IOException("No space left on device: a data force " +
            "failed during the copy-on-write")), reply)
        case Success(_) =>
          forceData(IoKind.Cow)(fr => cowWritten(key, () => issue(), x, id, f, fr, reply))
        case Failure(_) =>
          cowWritten(key, () => issue(), x, id, f, r, reply)
    issue()

  /** ENOSPC on the segment's write or force (including a data force that failed for another write: every waiter
    * fails then) holds the copy-on-write with X still gated and f reserved; the retry rewrites and forces the segment,
    * which the failed force may have dropped
    */
  private def cowWritten(key: AnyRef, reissue: () => Unit, x: Int, id: ObjectId, f: Int, r: Try[Unit],
                         reply: Reply): Unit =
    r match
      case Failure(t) if fatal.isEmpty && FsifIo.isOutOfSpace(t) =>
        logger.warn(s"FSIF store $storeId: copy-on-write to slot $f is out of space; holding it")
        hold(key, "copy-on-write", reissue,
          () => cowWritten(key, reissue, x, id, f, Failure(fatal.getOrElse(t)), reply))
      case _ =>
        released(key)
        try
          r match
            case Failure(t) =>
              logger.error(s"FSIF store $storeId: copy-on-write to slot $f failed: $t")
              failStop(t)
              reply(Right(CommitError.IOFailure))
              releaseExt(x)
            case Success(_) =>
              // No wait for lower tail slots: forcing f made the durable data size reach past f and any gap below it
              cowMap(x, id, f, reply)
        finally tailCowDone(f)

  /** Appends Mapping(X, f) for a forced copy-on-write segment, then lets X's held operations run */
  private def cowMap(x: Int, id: ObjectId, f: Int, reply: Reply): Unit =
    try
      if fatal.isDefined then
        reply(Right(CommitError.IOFailure))
      else
        replyOnError(reply):
          val old = index.slots(x)
          assign(x, f, id)
          val dead = if old >= 0 then Some(kill(old)) else None
          onDurable(appendRecords(List(JournalRecord.Mapping(x, f, id)))):
            case Success(_) =>
              dead.foreach(unmapDurable)
              reply(Left(()))
            case Failure(_) =>
              reply(Right(CommitError.IOFailure))
    finally releaseExt(x)

  private def startRepairDelete(objectId: ObjectId, storePointer: Array[Byte], reply: Reply): Unit =
    if fatal.isDefined then
      reply(Right(CommitError.IOFailure))
    else if storePointer.isEmpty then
      logger.warn(s"FSIF store $storeId: repairDelete of $objectId without a store pointer; nothing to delete")
      reply(Left(()))
    else
      decodeStorePointer(storePointer, layout.segmentCount) match
        case None =>
          logger.warn(s"FSIF store $storeId: repairDelete of $objectId with an invalid store pointer")
          reply(Left(()))
        case Some(x) =>
          withExt(x)(replyOnError(reply):
            if abandoned then
              ()
            else if fatal.isDefined then
              reply(Right(CommitError.IOFailure))
            else if index.slots(x) >= 0 && index.ids(x) == objectId then
              deleteExt(x, reply)
            else
              reply(Left(())))

  // ---- Reads ----

  private def completeRead(id: ObjectId, result: Either[ReadState, ReadError.Value]): Unit =
    handler.foreach(_.complete(Read(storeId, id, result)))

  /** `retries`: the delays left before a read failing without evidence of damage reports `CorruptedObject` */
  private def startRead(pointer: ObjectPointer, retries: List[FiniteDuration]): Unit =
    if fatal.isDefined then
      completeRead(pointer.id, Right(ReadError.CorruptedObject))
    else
      decodeStorePointer(pointer.storePointer, layout.segmentCount) match
        case None => completeRead(pointer.id, Right(ReadError.ObjectNotFound))
        case Some(x) =>
          // Not behind X's gate: while X is gated its index entry is unchanged (the gated operation assigns it in the
          // task that releases the gate), and a copy-on-write held by ENOSPC must not hold reads
          try readExt(pointer, x, retries)
          catch
            case NonFatal(t) => readFailed(pointer, retries, t)

  /** A read failed without evidence of damage (an I/O error, a rejected io task, an internal exception): retry it
    * after the next delay, or report `CorruptedObject` once none is left, the backend has failed or it is closing (a
    * retry never touches closed files). A recovered commit vote fail-stops the store on that report (systemic-loss
    * D7), so one transient host condition must not cause it.
    */
  private def readFailed(pointer: ObjectPointer, retries: List[FiniteDuration], t: Throwable): Unit =
    retries match
      case delay :: rest if fatal.isEmpty && !closing =>
        logger.warn(s"FSIF store $storeId: read of ${pointer.id} failed, retrying in $delay: $t")
        scheduler.schedule(delay, () => post(
          if closing then
            completeRead(pointer.id, Right(ReadError.CorruptedObject))
          else
            startRead(pointer, rest)))
      case _ =>
        val tried = tuning.readRetryDelays.size - retries.size
        logger.error(s"FSIF store $storeId: read of ${pointer.id} failed after $tried retries: $t")
        completeRead(pointer.id, Right(ReadError.CorruptedObject))

  private def readExt(pointer: ObjectPointer, x: Int, retries: List[FiniteDuration]): Unit =
    val slot = index.slots(x)
    if fatal.isDefined then
      completeRead(pointer.id, Right(ReadError.CorruptedObject))
    else if slot < 0 || index.ids(x) != pointer.id then
      completeRead(pointer.id, Right(ReadError.ObjectNotFound))
    else
      val st = slotState(slot)
      st.reads += 1
      readsInFlight += 1
      // Any Delta that grows the slice past this length arrives later, so stays in the list until this read ends
      val issueLength = st.newestHeader.map(_.sliceLength).getOrElse(-1)
      val issueVersion = st.version
      val base = layout.slotOffset(slot)
      readGate.foreach(_.beginRead())
      try
        io.execute(new IoTask(IoKind.Read, () => {
          val r =
            try
              Try {
                val disk = SegmentHeader.decode(dataFile.read(base, SegmentHeader.Size))
                  .filter(h => h.sliceLength >= 0 && h.sliceLength <= layout.segmentPayloadSize)
                val length = math.max(issueLength, disk.map(_.sliceLength).getOrElse(0))
                (disk, if length > 0 then dataFile.read(base + SegmentHeader.Size, length) else Array.emptyByteArray)
              }
            finally readGate.foreach(_.endRead())
          post(finishRead(pointer, x, st, issueVersion, retries, r))
        }))
      catch
        case NonFatal(t) =>
          readGate.foreach(_.endRead()) // the task was rejected, so it never runs
          finishRead(pointer, x, st, issueVersion, retries, Failure(t))

  private def finishRead(pointer: ObjectPointer, x: Int, st: SlotState, issueVersion: Long,
                         retries: List[FiniteDuration], r: Try[(Option[SegmentHeader], Array[Byte])]): Unit =
    st.reads -= 1
    readsInFlight -= 1
    val moved = index.slots(x) != st.slot || index.ids(x) != pointer.id || !slotStates.get(st.slot).contains(st)
    val outcome: ReadOutcome =
      if fatal.isDefined then
        ReadOutcome.Done(Right(ReadError.CorruptedObject))
      else if moved then
        ReadOutcome.Again
      else
        r.flatMap(disk => Try(assemble(pointer.id, x, st, disk))) match
          case Failure(t) => ReadOutcome.Failed(t)
          case Success(res) =>
            // A disk read racing an in-place write can tear the header (pread/pwrite are not atomic), e.g. its length
            // when no Delta was pending at issue. If the slot changed meanwhile, the failure may be that race: retry.
            if res == Right(ReadError.CorruptedObject) && st.version != issueVersion then
              ReadOutcome.Again
            else
              ReadOutcome.Done(res)
    st.prune()
    if st.dead then
      tryFree(st)
    else
      dropIfUnused(st)
    outcome match
      case ReadOutcome.Done(res) => completeRead(pointer.id, res)
      case ReadOutcome.Again => startRead(pointer, retries) // X moved or changed meanwhile, or raced a write
      case ReadOutcome.Failed(t) => readFailed(pointer, retries, t)

  /** Reports `CorruptedObject` only on evidence of damage: no valid header, or a CRC mismatch */
  private def assemble(id: ObjectId, x: Int, st: SlotState,
                       read: (Option[SegmentHeader], Array[Byte])): Either[ReadState, ReadError.Value] =
    val (disk, slice) = read
    st.newestHeader.orElse(disk) match
      case None =>
        logger.error(s"FSIF store $storeId: slot ${st.slot} holding $id has no valid header")
        Right(ReadError.CorruptedObject)
      case Some(h) if h.sliceLength < 0 || h.sliceLength > layout.segmentPayloadSize =>
        Right(ReadError.CorruptedObject)
      case Some(h) =>
        val buf = SlotState.overlay(h, slice, st.deltas)
        if !SegmentHeader.verify(h, buf) then
          logger.error(s"FSIF store $storeId: CRC mismatch reading $id from slot ${st.slot}")
          Right(ReadError.CorruptedObject)
        else if h.objectId != id || h.externalIndex != x then
          Right(ReadError.ObjectNotFound)
        else
          Left(ReadState(id, h.metadata, h.objectType, DataBuffer(buf), Set()))

object FsifBackend:
  private val Zero = ObjectId(new UUID(0, 0))

  /** Draining: later appends buffered, waiting for the snapshot's last append. Applying: waiting for the snapshot
    * epoch's Deltas. Barrier: waiting for the records appended so far. Finishing: the index io.
    */
  private enum CheckpointPhase:
    case Draining, Applying, Barrier, Finishing

  /** A checkpoint from index seq - 1 to seq. `oldTail` is the snapshot's last append; `covered` its batch serial S */
  private final class Checkpoint(val seq: Long, val snapshot: IndexMap, val oldTail: Future[Long]):
    val done: Promise[Unit] = Promise()
    var phase: CheckpointPhase = CheckpointPhase.Draining
    var ioInFlight = false
    var barrier: Future[Long] = Future.successful(0L)
    var covered = -1L
    /** A close's: the index is written detached and the attachment released */
    var detach = false

  /** How a finished disk read ends: completed, issued again at once (the slot moved or the read raced a write), or
    * failed without evidence of damage (retried after a delay)
    */
  private enum ReadOutcome:
    case Done(result: Either[ReadState, ReadError.Value])
    case Again
    case Failed(t: Throwable)

  /** An operation held by ENOSPC: `retry` re-issues its I/O, `abort` ends it on fail-stop */
  private final class HeldOp(val retry: () => Unit, val abort: () => Unit)

  /** An operation admitted only once the device journal reserves `bound` bytes; `op` is given its release */
  private final class CapHeld(val bound: Long, val op: (() => Unit) => Unit)

  /** Device journal bytes (DeviceJournalFormat.taggedRecordSize) of one Mapping: a compaction move's or a
    * repairDelete's reservation
    */
  val MappingAppendSize: Long = DeviceJournalFormat.AttachmentTagSize + JournalFormat.MappingRecordSize

  /** Upper bound on the device journal bytes (tagged records) one commit or repair of a `sliceSize`-byte slice appends,
    * whatever path it takes: a Mapping plus a Delta whose ranges never encode larger than the whole slice (`rangesOf`).
    * A delete or copy-on-write appends less.
    */
  def appendBound(sliceSize: Int): Long =
    2L * DeviceJournalFormat.AttachmentTagSize + JournalFormat.MappingRecordSize + JournalFormat.DeltaRecordOverhead +
      JournalFormat.RangeOverhead + sliceSize.toLong

  /** A store's largest commit plus a compaction Mapping fits one file of the journal (Global Constraints): checked at
    * create (IllegalArgumentException) and open (IOException)
    */
  def fitsJournal(layout: FsifLayout, sizing: JournalSizing): Boolean =
    appendBound(layout.segmentPayloadSize) + MappingAppendSize <= sizing.fileSize - DeviceJournalFormat.HeaderSize

  /** rebuildFlush appends its Mappings in appends of at most this many (about 180 KiB), fewer when a journal file
    * holds less (`rebuildMappingsPerAppend`)
    */
  val RebuildMappingsPerAppend = 4096

  /** Hold key of the in-place Deltas re-queued by a data force that failed with ENOSPC */
  private object DataLostHold

  /** An in-place Delta of `st` written but unforced; covered by data force `tag` (stale once `pd.tag` differs) */
  private final case class Unforced(st: SlotState, pd: PendingDelta, tag: Long)

  /** A repair or repairDelete that could not be applied */
  final class OperationFailed(msg: String) extends Exception(msg)

  private[fsif] enum IoKind:
    /** Journal: the device journal's writes, when a test runs them on `io` */
    case Read, InPlace, Cow, Journal, Checkpoint, MoveRead, MoveWrite, MoveForce, DataForce, RebuildWrite

  /** Test counters: moves started, moves whose Map(X, f) is durable, and moves cancelled */
  private[fsif] final case class CompactionStats(started: Int, mapped: Int, cancelled: Int, readFailures: Int)

  /** An io task, labelled so tests can hold one kind back */
  private[fsif] final class IoTask(val kind: IoKind, body: () => Unit) extends Runnable:
    def run(): Unit = body()

  /** Tests only (production stores run on their device's DeviceIo pools). Host-wide I/O pool: max(4, availableProcessors) daemon threads named fsif-io-N */
  private[aspen] lazy val sharedIo: ExecutionContext =
    val counter = new AtomicInteger(0)
    val factory: ThreadFactory = r =>
      val t = new Thread(r, s"fsif-io-${counter.getAndIncrement()}")
      t.setDaemon(true)
      t
    ExecutionContext.fromExecutorService(
      Executors.newFixedThreadPool(math.max(4, Runtime.getRuntime.availableProcessors), factory))

  /** Host-wide pool the serial executors of stores on `sharedIo` drain on: max(2, availableProcessors) daemon threads
    * named fsif-serial-N. Serial tasks leave reads, writes and forces to `sharedIo` (compaction's truncate of free tail
    * slots is the one call made inline), so a device hung in an fsync ties up io threads, not every store's serial work.
    */
  private[aspen] lazy val sharedSerial: ExecutionContext =
    val counter = new AtomicInteger(0)
    val factory: ThreadFactory = r =>
      val t = new Thread(r, s"fsif-serial-${counter.getAndIncrement()}")
      t.setDaemon(true)
      t
    ExecutionContext.fromExecutorService(
      Executors.newFixedThreadPool(math.max(2, Runtime.getRuntime.availableProcessors), factory))

  /** The external index: exactly 4 bytes, a big-endian Int in [0, segmentCount) */
  def decodeStorePointer(sp: Array[Byte], segmentCount: Int): Option[Int] =
    if sp == null || sp.length != 4 then
      None
    else
      val x = ByteBuffer.wrap(sp).getInt
      if x >= 0 && x < segmentCount then Some(x) else None

  /** Initializes a fresh, empty store in `path` (created if missing). Runs inside StoreCreation's scratch directory,
    * which is renamed into place only once this has returned and the tree is forced, so a store path never holds a
    * partly initialized store. A failure part way through leaves the files empty where it can
    * (FsifRecovery.initialize), and StoreCreation discards the scratch copy either way.
    */
  def initializeStore(path: os.Path, layout: FsifLayout): Unit =
    os.makeDir.all(path)
    FsifRecovery.initialize(new NioFsifFiles(path), layout)

  /** Initializes a new store in place and opens it against `journal`. Tests only: the host creates stores through
    * StoreCreation
    */
  private[aspen] def create(storeId: StoreId, path: os.Path, layout: FsifLayout, io: ExecutionContext,
                            journal: FsifDeviceJournal, onFatal: Throwable => Unit): FsifBackend =
    initializeStore(path, layout)
    new FsifBackend(storeId, path, layout, new NioFsifFiles(path), io, journal, FsifTuning(), onFatal)

  /** Opens the existing store in `path`. Never creates: a store directory exists only once its store was created
    * (StoreCreation), so a missing directory, or one whose FSIF files are all absent or empty (FsifRecovery.isBlank),
    * lost its store and throws StoreLost (systemic-loss-protection 4.1, row D5), with nothing written. Only a known
    * absence is: a stat that fails throws its IOException (server.FileStat), an I/O error the host's load retries.
    *
    * @throws FsifRecovery.StoreLost if the store's acknowledged state cannot be recovered
    * @throws java.io.IOException    on an I/O error, including running out of space (FsifIo.isOutOfSpace); when the
    *                                 layout does not fit `journal`'s file size; or when the newest index is attached
    *                                 to `journal` and still needs a replay
    *                                 (load retries, never a loss)
    */
  def open(storeId: StoreId, path: os.Path, layout: FsifLayout, io: ExecutionContext, journal: FsifDeviceJournal,
           onFatal: Throwable => Unit, tuning: FsifTuning = FsifTuning(),
           serialEc: Option[ExecutionContext] = None, readGate: Option[DeviceIo] = None): FsifBackend =
    if !FileStat.isDir(path) then
      throw new FsifRecovery.StoreLost(s"FSIF store $storeId: its directory $path is missing")
    val files = new NioFsifFiles(path)
    if FsifRecovery.isBlank(files) then
      throw new FsifRecovery.StoreLost(s"FSIF store $storeId at $path has no FSIF data: its files are absent or empty")
    new FsifBackend(storeId, path, layout, files, io, journal, tuning, onFatal, serialEc = serialEc,
      readGate = readGate)

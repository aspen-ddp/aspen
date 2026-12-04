package io.github.aspen_ddp.aspen.server.store.backend.fsif

import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success, Try}

import io.github.aspen_ddp.aspen.common.objects.ObjectId

/** Tail compaction for one FsifBackend: moves the occupant of the highest used slot into the lowest free slot below
  * it, one move at a time, and truncates `data` whenever the tail slots are free. Owned by the backend's serial
  * executor: every method runs there. Passive: `drive()` runs after every serial task.
  *
  * One move of ext X from slot t to the lowest free slot f < t (spec "Tail compaction" steps 1-6):
  *  1. `start`: reserve f in `used` (so no allocation can take it) and read slot t raw (header plus the whole
  *     payload area), registered as a read on t's SlotState so none of its pending Deltas is pruned meanwhile.
  *  2-3. `copied`: the copy is that raw image with every Delta in t's list overlaid in order (the same assembly as
  *     a read). It is exact even if in-place writes to t raced the raw read, since such a write only writes bytes
  *     of Deltas still in the list. It is written to f.
  *  4. Deltas for X appended to t after the copy was assembled (`onDelta`) are also written to f, in order and one
  *     write task at a time. Their records are journaled with target t and acknowledged normally.
  *  5. Once no write into f is in flight or queued, `data` is forced. Map(X, f) is appended only when no write into
  *     f was issued after that force started; otherwise another force follows (durable-before-map). Every write into
  *     f (the copy included) is kept until a force covers it: a data force that fails with ENOSPC may have dropped
  *     it (Linux marks the pages clean), so it is queued again (`dataLost`).
  *  6. Appending the Map kills t (cancelling its queued in-place writes, which f already holds) in the same serial
  *     task, and t is freed once the Map is durable, under the slot-freeing rule.
  *
  * A copy-on-write overwrite, a delete or any re-occupation of X before the Map is appended cancels the move
  * (`cancel`). f was never mapped, so it is released once the move's io in flight has finished.
  *
  * A failed read of t (an I/O error, a rejected io task) abandons the move the same way: nothing has been written
  * into f, so the failure says nothing about the store's state and is no cause to fail-stop it. No move starts until
  * the next of `moveRetryDelays` has passed (consecutive failures step through them, the last repeating; a successful
  * read starts over). A damaged slot reads successfully and is copied as it is: a client read of f reports the damage
  * as a read of t would. A write or force into f that fails other than with ENOSPC fail-stops the store.
  *
  * Truncation runs inline on serial, so no allocation can interleave with it: the slot count is lowered to
  * (highest used slot + 1), or 0 when nothing is used, and a longer `data` is cut to that many strides (never
  * grown). A used slot is mapped, reserved (copy-on-write, rebuild or move target) or waiting for the slot-freeing
  * rule, so every slot cut away has its unmap durable, no read and no pending write, and no record that recovery
  * would replay still maps it. It is not forced: the next force of `data` covers it, and recovery is correct whether
  * a crash keeps it or not.
  *
  * Out of space: while the backend is frozen, nothing new starts (no truncation, no move, no write or force into f).
  * A move write or force, or a truncation, that hits ENOSPC is held through `host.hold` and re-issued by the retry
  * round; once the store unfreezes, `drive` resumes a paused move where it stands. Every step re-runs from its start.
  *
  * A move starts only once the device journal reserves room for its Map (`journalHasRoomForMove`), so that Map is
  * never held; the reservation goes back once the Map is written or the move ends without one.
  *
  * Moves run concurrently with checkpoints. Deltas to t keep being applied to t in place, so a checkpoint's wait
  * for journal-s Deltas is unaffected; the Deltas that kill(t) cancels are cancelled by Map(X, f) in the same serial
  * task, which the checkpoint's Barrier makes durable before index s+1 (taken with X -> t) is written; and f was
  * forced holding them before that Map.
  */
private[fsif] final class Compaction(host: Compaction.Host, layout: FsifLayout,
                                     moveRetryDelays: Seq[FiniteDuration]):
  import Compaction.*
  import FsifBackend.IoKind

  private var move: Option[Move] = None
  private var checkSize = true
  @volatile private var started = 0
  @volatile private var mapped = 0
  @volatile private var cancelled = 0
  @volatile private var readFailures = 0
  /** Move reads failed since the last successful one */
  private var consecutiveReadFailures = 0
  /** A move read failed and its retry delay has not yet passed: no move starts */
  private var backingOff = false

  def stats: FsifBackend.CompactionStats = FsifBackend.CompactionStats(started, mapped, cancelled, readFailures)

  /** No move outstanding */
  def idle: Boolean = move.isEmpty

  /** Run after every serial task: truncate free tail slots, then resume or start a move. Paused while frozen; no
    * move starts while closing or backing off after a failed move read.
    */
  def drive(): Unit =
    if host.fatal then
      move.foreach(finishIfDone)
    else if !host.frozen then
      move.foreach(m => pump(m))
      if truncate() && move.isEmpty && !backingOff && !host.closing then
        start()

  /** X's occupant is about to change (copy-on-write, delete, re-allocation, rebuild): a move of X that has not yet
    * appended its Map is cancelled
    */
  def cancel(x: Int): Unit =
    move.foreach: m =>
      if m.x == x && !m.mapAppended && !m.cancelled then
        m.cancelled = true
        cancelled += 1
        m.queue.clear()
        finishIfDone(m)

  /** A Delta was added to `slot`'s pending list. If X is moving out of that slot and the copy is already assembled,
    * its bytes go to f as well.
    */
  def onDelta(slot: Int, pd: PendingDelta): Unit =
    move.foreach: m =>
      if m.from == slot && m.assembled && !m.cancelled && !m.mapAppended then
        val base = layout.slotOffset(m.to)
        pd.ranges.foreach(r => m.queue += ((base + SegmentHeader.Size + r.offset, r.bytes)))
        m.queue += ((base, SegmentHeader.encode(pd.header)))
        pump(m)

  /** A force of `data` failed with ENOSPC, so the move's writes into f since its last good force may be gone: they
    * are queued again ahead of the rest, in order. A write in flight now is re-queued when it completes (`written`
    * sees the stale epoch), together with those before it.
    */
  def dataLost(): Unit =
    move.foreach: m =>
      if !m.cancelled && !m.mapAppended && !m.writing && m.written.nonEmpty then
        m.queue.prependAll(m.written)
        m.written.clear()
        m.dirty = true

  /** Returns false if the truncate hit ENOSPC and is held (the retry round runs it again) */
  private def truncate(): Boolean =
    val top = host.used.length() // highest used slot + 1, or 0
    // At runtime every write lands inside a slot below the slot count, so only the file found at startup can
    // reach past slotCount * stride (a partial last slot, or a dropped truncate): check that once
    if top < host.slotCount || checkSize then
      val target = top * layout.stride
      // Shrink only. A file ending inside slot top - 1 (its in-place write still pending) stays as it is: growing it
      // would write a byte at the end of that slot, which could land after a concurrent write of a full segment.
      val ok =
        if host.dataFile.size > target then
          try
            host.dataFile.truncate(target)
            true
          catch
            case t: Throwable if FsifIo.isOutOfSpace(t) =>
              host.hold(TruncateHold, "truncate", () => if truncate() then host.released(TruncateHold), () => ())
              false
        else
          true
      if ok then
        checkSize = false
        host.setSlotCount(top)
      ok
    else
      true

  private def start(): Unit =
    val t = host.used.length() - 1
    val f = host.used.nextClearBit(0)
    if t > 0 && f < t then
      host.movable(t).filter(_ => host.journalHasRoomForMove).foreach: (x, id) =>
        host.used.set(f)
        val m = new Move(x, id, t, f)
        move = Some(m)
        started += 1
        val st = host.slotState(t)
        st.reads += 1
        m.io += 1
        host.runIo(IoKind.MoveRead)(host.dataFile.read(layout.slotOffset(t), SegmentHeader.Size +
          layout.segmentPayloadSize))(r => copied(m, st, r))

  private def copied(m: Move, st: SlotState, r: Try[Array[Byte]]): Unit =
    m.io -= 1
    st.reads -= 1
    val image = r.map(disk => assemble(disk, st))
    host.readDone(st)
    image match
      case Failure(t) =>
        if !m.cancelled && !host.fatal then
          abandonAfterReadFailure(m, t)
        finishIfDone(m)
      case Success(img) =>
        consecutiveReadFailures = 0
        if m.cancelled || host.fatal then
          finishIfDone(m)
        else
          m.assembled = true
          m.queue += ((layout.slotOffset(m.to), img))
          pump(m)

  /** Nothing has been written into f: the move ends as a cancelled one (f is released by `finishIfDone`) and no move
    * starts until the retry delay has passed
    */
  private def abandonAfterReadFailure(m: Move, t: Throwable): Unit =
    readFailures += 1
    val delay = moveRetryDelays(math.min(consecutiveReadFailures, moveRetryDelays.size - 1))
    consecutiveReadFailures += 1
    host.warn(s"compaction move read of slot ${m.from} failed; abandoning the move, retrying in $delay: $t")
    m.cancelled = true
    m.queue.clear()
    backingOff = true
    host.schedule(delay) { backingOff = false }

  /** The raw image of t with every Delta in its list overlaid in order, the newest header last */
  private def assemble(disk: Array[Byte], st: SlotState): Array[Byte] =
    val payload = layout.segmentPayloadSize
    val img = new Array[Byte](SegmentHeader.Size + payload)
    System.arraycopy(disk, 0, img, 0, math.min(disk.length, img.length))
    st.deltas.foreach: d =>
      d.ranges.foreach: r =>
        if r.offset >= 0 && r.offset < payload then
          System.arraycopy(r.bytes, 0, img, SegmentHeader.Size + r.offset, math.min(r.bytes.length, payload - r.offset))
    st.newestHeader.foreach(h => System.arraycopy(SegmentHeader.encode(h), 0, img, 0, SegmentHeader.Size))
    img

  /** Issues the next write into f, or the force once all writes are done, or appends the Map. While frozen, only a
    * retry of the move's own held write or force issues anything.
    */
  private def pump(m: Move, retrying: Boolean = false): Unit =
    if !m.cancelled && !m.mapAppended && !host.fatal && !m.writing && (!host.frozen || retrying) &&
      move.contains(m)
    then
      if m.queue.nonEmpty then
        val writes = m.queue.toList
        m.queue.clear()
        m.writing = true
        m.dirty = true
        m.io += 1
        val epoch = host.dataEpoch
        host.runIo(IoKind.MoveWrite)(writes.foreach((pos, b) => host.dataFile.write(pos, b)))(r =>
          written(m, writes, epoch, r))
      else if m.assembled && !m.forcing then
        if m.dirty then
          m.forcing = true
          m.dirty = false
          m.io += 1
          val covered = m.written.size
          host.forceData(IoKind.MoveForce)(r => forced(m, covered, r))
        else
          appendMap(m)

  /** `epoch`: the backend's data epoch when the writes were issued; a data force failed since if it differs */
  private def written(m: Move, writes: List[(Long, Array[Byte])], epoch: Long, r: Try[Unit]): Unit =
    m.io -= 1
    m.writing = false
    // Lost with the writes into f before them: every one goes back to the front of the queue, in order
    val lost = epoch != host.dataEpoch
    def requeue(ws: List[(Long, Array[Byte])]): Unit =
      m.queue.prependAll(ws)
      if lost then
        m.queue.prependAll(m.written)
        m.written.clear()
      m.dirty = true
    r match
      case Failure(t) if outOfSpace(t) =>
        if m.cancelled then
          finishIfDone(m)
        else
          // The retry issues them again
          requeue(writes)
          holdMove(m, "move-write")
      case Failure(t) =>
        host.failStop(t)
        finishIfDone(m)
      case Success(_) =>
        if lost then requeue(writes) else m.written ++= writes
        host.released(m)
        if m.cancelled || host.fatal then finishIfDone(m) else pump(m)

  /** `covered`: how many of `m.written` had completed when the force was requested, so a success covers them */
  private def forced(m: Move, covered: Int, r: Try[Unit]): Unit =
    m.io -= 1
    m.forcing = false
    if r.isSuccess then
      m.written.remove(0, math.min(covered, m.written.size))
    r match
      case Failure(t) if outOfSpace(t) =>
        if m.cancelled then
          finishIfDone(m)
        else
          m.dirty = true // the force did not happen, and dataLost has re-queued the writes it may have dropped
          holdMove(m, "move-force")
      case Failure(t) =>
        host.failStop(t)
        finishIfDone(m)
      case Success(_) =>
        host.released(m)
        // pump appends the Map only if no write into f was issued after this force started
        if m.cancelled || host.fatal then finishIfDone(m) else pump(m)

  /** ENOSPC on a move's write or force: a live move is held, a cancelled one just ends */
  private def outOfSpace(t: Throwable): Boolean = !host.fatal && FsifIo.isOutOfSpace(t)

  private def holdMove(m: Move, kind: String): Unit =
    host.hold(m, kind, () => retryMove(m), () => finishIfDone(m))

  /** Re-issues the held write or force; if nothing needed issuing (or the move ended), the hold is moot */
  private def retryMove(m: Move): Unit =
    pump(m, retrying = true)
    if m.io == 0 then
      host.released(m)

  private def appendMap(m: Move): Unit =
    if !host.maps(m.x, m.from, m.id) then
      // Defensive: every change of X's occupant cancels the move first
      cancel(m.x)
    else
      m.mapAppended = true
      host.commitMove(m.x, m.id, m.from, m.to): r =>
        if r.isSuccess then mapped += 1
        move = None

  /** A cancelled or failed move ends once none of its io is in flight; a cancelled move then releases f */
  private def finishIfDone(m: Move): Unit =
    if m.io == 0 && !m.mapAppended && (m.cancelled || host.fatal) && move.contains(m) then
      if !host.fatal then
        host.used.clear(m.to)
      move = None
      host.moveEnded() // no Map will be appended: its journal reservation goes back
      host.released(m) // a held write or force of a cancelled move is moot

private[fsif] object Compaction:
  /** What compaction needs from its backend; every call is made on the backend's serial executor */
  trait Host:
    def fatal: Boolean
    /** Slots that are mapped, reserved or waiting for the slot-freeing rule */
    def used: java.util.BitSet
    def slotCount: Int
    def setSlotCount(n: Int): Unit
    def dataFile: FsifFile
    /** (ext, ObjectId) of the live occupant of `slot` if it may move now: mapped, not dead, not behind a gate */
    def movable(slot: Int): Option[(Int, ObjectId)]
    def maps(x: Int, slot: Int, id: ObjectId): Boolean
    def slotState(slot: Int): SlotState
    /** A read registered on `st` finished: prune its written Deltas, free or drop it if possible */
    def readDone(st: SlotState): Unit
    /** Runs `work` on io and `done` on serial (guarded); a rejected task completes `done` with the failure */
    def runIo[A](kind: FsifBackend.IoKind)(work: => A)(done: Try[A] => Unit): Unit
    def failStop(t: Throwable): Unit
    def warn(msg: String): Unit
    /** Runs `f` on serial (guarded) after `delay` */
    def schedule(delay: FiniteDuration)(f: => Unit): Unit
    /** The backend is closing: no new move may start */
    def closing: Boolean
    /** Writes are frozen by ENOSPC: start nothing new */
    def frozen: Boolean
    /** Nothing waits for journal room and the device journal reserves room for one Mapping, held by the move until
      * its Map is written (`commitMove`) or it ends without one (`moveEnded`)
      */
    def journalHasRoomForMove: Boolean
    /** A move that reserved journal room ends without appending its Map */
    def moveEnded(): Unit
    /** Forces `data` (one force at a time); `done` runs once a force issued after the call completes */
    def forceData(kind: FsifBackend.IoKind)(done: Try[Unit] => Unit): Unit
    /** Bumped by every data force that fails with ENOSPC */
    def dataEpoch: Long
    /** Holds an operation whose I/O hit ENOSPC: `retry` runs in the backend's next retry round, `abort` on fail-stop */
    def hold(key: AnyRef, kind: String, retry: () => Unit, abort: () => Unit): Unit
    /** The held operation `key` succeeded or became moot; no effect if it is not held */
    def released(key: AnyRef): Unit
    /** Maps X to `to`, kills `from` and appends Map(X, to) in this serial task; frees `from` once it is durable and
      * returns the move's journal reservation, then calls `done`
      */
    def commitMove(x: Int, id: ObjectId, from: Int, to: Int)(done: Try[Unit] => Unit): Unit

  /** Hold key of a truncation of `data` that hit ENOSPC */
  private object TruncateHold

  private final class Move(val x: Int, val id: ObjectId, val from: Int, val to: Int):
    /** io tasks in flight: the read of t, a write into f, the force */
    var io = 0
    var assembled = false
    var cancelled = false
    var mapAppended = false
    /** Writes into f not yet issued, in order: (file position, bytes) */
    val queue: mutable.ArrayBuffer[(Long, Array[Byte])] = mutable.ArrayBuffer()
    /** Writes into f completed and not yet covered by a successful data force, in order. A force failure may have
      * dropped them, so they are kept to be issued again.
      */
    val written: mutable.ArrayBuffer[(Long, Array[Byte])] = mutable.ArrayBuffer()
    var writing = false
    var forcing = false
    /** A write into f was issued after the most recent force started (or no force has run yet) */
    var dirty = false

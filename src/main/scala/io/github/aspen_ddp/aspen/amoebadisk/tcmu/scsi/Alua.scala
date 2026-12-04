package io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi

import java.nio.ByteBuffer
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

import io.github.aspen_ddp.aspen.amoebadisk.{LockState, LockableBlockDevice}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.{FailureLog, PortGroup, PortGroups, TargetPort}
import scribe.Level

/** Explicit ALUA for a disk that several hosts serve, each through its own target port group. An initiator asks which
  * host is active (REPORT TARGET PORT GROUPS) and activates one (SET TARGET PORT GROUPS), which takes the disk over.
  * This host's group is active while it owns the disk. The state is never written to configfs.
  *
  * Concurrent STPGs share one takeover. One that nobody waits for any more, because every STPG that did has timed out,
  * is cancelled and released: it must not fence a host activated since, nor leave this host serving when every
  * initiator was told that it failed. While a release runs, this host counts as standby, whatever the device says, and
  * a new STPG waits for it to end and then makes a takeover of its own.
  *
  * @param groups the device's port groups. It may block: it is called on a virtual thread
  * @param requiredSize the size the kernel serves. A takeover that finds a smaller disk fails
  * @param takeoverTimeout must be below the kernel's `cmd_time_out` (30 s by default)
  */
final class Alua(device: LockableBlockDevice, groups: () => PortGroups, requiredSize: () => Long, failures: FailureLog,
                 takeoverTimeout: FiniteDuration = 25.seconds)(using ExecutionContext):

  import Alua.*

  private type Response = (ScsiResult, Array[Byte])

  /** A takeover and the STPGs that wait for it. `result` is completed when it stops being the current one */
  private final class Takeover(val group: Int):
    val result: Promise[ScsiResult] = Promise()
    var waiting = 0
    /** The device's `acquire`, once it has been called */
    var acquiring: Option[Future[Unit]] = None

  // `takeover` and `leaving` change under this object's monitor. `acquire`, `close` and `release` are called under it
  // too, so that they reach the device in the order decided here. The device never calls back into this object.

  private var takeover: Option[Takeover] = None
  /** The release in progress. The current takeover starts only once it has ended */
  @volatile private var leaving: Option[Future[Unit]] = None
  /** Once set, no takeover starts. Under the monitor */
  private var closed = false

  /** Completes after the given time. Tests replace it to end a timeout themselves */
  @volatile private[amoebadisk] var after: FiniteDuration => Future[Unit] = delay =>
    val p = Promise[Unit]()
    CompletableFuture.delayedExecutor(delay.toNanos, TimeUnit.NANOSECONDS).execute(() => p.success(()))
    p.future

  private def state: LockState = if leaving.isEmpty then device.lockState else LockState.Unlocked

  /** The answer to a data command or TEST UNIT READY, if this host does not serve the disk. No I/O */
  def refusal: Option[ScsiResult] =
    state match
      case LockState.Locked | LockState.Failed(_) => None
      case LockState.Acquiring => RefuseTransitioning
      case LockState.Unlocked | LockState.Fenced => RefuseStandby

  // ---- REPORT TARGET PORT GROUPS ----

  def report(cdb: Array[Byte]): Future[Response] =
    withLocalGroup: (all, local) =>
      val localState = state match
        case LockState.Locked | LockState.Failed(_) => Active
        case LockState.Acquiring => Transitioning
        case LockState.Unlocked | LockState.Fenced => Standby
      // Only a host in standby needs the fence to know which group is active, if any
      val activeRemote =
        if localState == Standby then
          attempt(device.fenceState(FenceReadTimeout)).map(f => Option.when(!f.released)(f.portGroup))
        else
          Future.successful(None)
      activeRemote.transform: r =>
        Success(r match
          case Success(active) =>
            def stateOf(g: PortGroup): Int =
              if g eq local then
                localState
              else if active.contains(g.id) then
                Active
              else
                Standby
            val data = encode(all, local, stateOf, extended = (cdb(1) & 0x20) != 0)
            val n = math.min(data.length.toLong, parameterLength(cdb)).toInt
            (ScsiResult.good(n), data.take(n))
          case Failure(e) =>
            failures.report("fence-read", s"RTPG could not read who owns the disk: $e", "", level = Level.Warn)
            answer(ScsiResult.Busy))

  private def encode(all: PortGroups, local: PortGroup, stateOf: PortGroup => Int, extended: Boolean): Array[Byte] =
    val header = if extended then 8 else 4
    val bb = ByteBuffer.allocate(header + all.all.map(g => 8 + 4 * g.ports.size).sum)
    bb.putInt(bb.capacity - 4)
    if extended then
      bb.put(0x10.toByte).put(local.implicitTransSecs.toByte).putShort(0)
    all.all.foreach: g =>
      bb.put(((if g.preferred then 0x80 else 0) | stateOf(g)).toByte)
      bb.put(SupportedStates.toByte)
      bb.putShort(g.id.toShort)
      bb.put(Array[Byte](0, 0, 0, g.ports.size.toByte)) // reserved, status code, vendor specific
      g.ports.foreach(p => bb.putInt(p.relativeId & 0xffff))
    bb.array()

  // ---- SET TARGET PORT GROUPS ----

  /** `data` is the whole data-out buffer of the command */
  def set(cdb: Array[Byte], data: Array[Byte]): Future[Response] =
    val length = parameterLength(cdb)
    if length == 0 then
      done(ScsiResult.Good)
    else if length % 4 != 0 || length > data.length then
      done(Sense.ParamListLength)
    else
      withLocalGroup: (all, local) =>
        val wanted = List.range(4, length.toInt, 4).map: i =>
          (ByteBuffer.wrap(data).getShort(i + 2) & 0xffff, data(i) & 0x0f)
        val localStates = wanted.collect { case (local.id, s) => s }.distinct
        val valid = localStates.size <= 1 && wanted.forall: (id, s) =>
          all.all.exists(_.id == id) && (s == Standby || (s == Active && id == local.id))
        if !valid then
          failures.report("bad-request", s"STPG asks for an invalid (group, state): ${wanted.mkString(", ")}", "",
            level = Level.Warn)
          done(Sense.InvalidFieldInParamList)
        else
          localStates.headOption match
            case Some(Active) => activate(local.id).map(answer)
            case Some(_) => deactivate().map(answer)
            case None => done(ScsiResult.Good)

  private def activate(group: Int): Future[ScsiResult] =
    val joined = synchronized:
      if closed then
        Left(Sense.StpgFailed)
      else if takeover.isEmpty && state == LockState.Locked then
        Left(ScsiResult.Good)
      else
        val t = takeover.getOrElse:
          val t = Takeover(group)
          takeover = Some(t)
          if leaving.isEmpty then
            start(t)
          t
        t.waiting += 1
        Right(t)
    joined match
      case Left(answered) => Future.successful(answered)
      case Right(t) =>
        val result = Promise[ScsiResult]()
        t.result.future.foreach(result.trySuccess)
        after(takeoverTimeout).foreach(_ => timedOut(t, result))
        result.future

  /** Under the monitor, with `t` the current takeover and no release in progress */
  private def start(t: Takeover): Unit =
    val acquiring = attempt(device.acquire(t.group))
    t.acquiring = Some(acquiring)
    acquiring.onComplete(acquired(t, _))

  private def acquired(t: Takeover, r: Try[Unit]): Unit = synchronized:
    // Otherwise it was given up, and the release in progress waits for it
    if !t.result.isCompleted then
      r match
        case Success(_) if device.geometry.size >= requiredSize() =>
          takeover = None
          t.result.success(ScsiResult.Good)
        case Success(_) =>
          failures.report("takeover-failed", s"the disk has ${device.geometry.size} bytes, but the kernel serves " +
            s"${requiredSize()}; releasing it", "")
          leave()
        case Failure(e) =>
          failures.report("takeover-failed", s"could not take the disk over: $e", "", Some(e))
          takeover = None
          t.result.success(Sense.StpgFailed)

  private def timedOut(t: Takeover, result: Promise[ScsiResult]): Unit = synchronized:
    if !t.result.isCompleted then
      failures.report("takeover-timeout", s"the disk was not taken over within $takeoverTimeout", "")
      t.waiting -= 1
      if t.waiting == 0 then
        leave()
      result.trySuccess(Sense.StpgFailed)

  /** A release that fails has closed the disk all the same, which is what was asked for */
  private def deactivate(): Future[ScsiResult] =
    val left = synchronized(leave())
    Future.firstCompletedOf(List(
      left.map(_ => ScsiResult.Good),
      after(takeoverTimeout).map(_ => Sense.StpgFailed)))

  /** Gives up the current takeover, if any, and releases the disk. A takeover still in progress is cancelled first, as
    * it could otherwise go on for as long as Aspen is unreachable and then fence the host activated instead. A disk
    * already held is released cleanly. Under the monitor. The result never fails
    */
  private def leave(): Future[Unit] =
    val abandoned = takeover
    takeover = None
    // A takeover that a release in progress holds up has not started, so that release is enough
    val ended = leaving.getOrElse:
      val left = Promise[Unit]()
      leaving = Some(left.future)
      val released = attempt:
        if abandoned.flatMap(_.acquiring).exists(!_.isCompleted) then
          device.close()
        device.release()
      released.onComplete: r =>
        r.failed.foreach: e =>
          failures.report("release-failed", s"releasing the disk failed: $e", "", Some(e), Level.Warn)
        synchronized:
          leaving = None
          takeover.foreach(start)
        left.success(())
      left.future
    // Only now, as the initiator may activate another host at once, which the takeover must not fence
    abandoned.foreach(_.result.success(Sense.StpgFailed))
    ended

  /** For a device that is going away, before its disk is released or closed, so that no STPG takes the disk after that.
    * From now on every STPG to active fails, also one that is reading the port groups or waits for a release. A
    * takeover in progress is given up as if it had timed out. A disk already held is left to the caller
    */
  def close(): Unit = synchronized:
    closed = true
    if takeover.nonEmpty then
      leave(): Unit

  // ---- INQUIRY ----

  /** The relative target port and target port group designators of VPD page 0x83. Empty without a local port, as while
    * the target is being set up. None if the port groups cannot be read
    */
  def designators(): Future[Option[Array[Byte]]] =
    readGroups().map(_.map(_.local match
      case Right((group, port)) => designator(port, 0x4, port.relativeId) ++ designator(port, 0x5, group.id)
      case Left(_) => Array.emptyByteArray))

  /** Binary, with the port's protocol, and associated with the target port */
  private def designator(port: TargetPort, kind: Int, id: Int): Array[Byte] =
    Array(port.protocolId << 4 | 0x1, 0x90 | kind, 0, 4, 0, 0, id >> 8, id).map(_.toByte)

  // ---- Port groups ----

  /** None if configfs cannot be read, which is reported */
  private def readGroups(): Future[Option[PortGroups]] =
    val p = Promise[PortGroups]()
    Thread.ofVirtual().name("tcmu-port-groups").start: () =>
      try p.success(groups())
      catch case e: Throwable => p.failure(e)
    p.future.transform: r =>
      r.failed.foreach(e => failures.report("port-groups", s"cannot read the port groups: $e", "", Some(e)))
      Success(r.toOption)

  private def withLocalGroup(f: (PortGroups, PortGroup) => Future[Response]): Future[Response] =
    readGroups().flatMap:
      case None => done(ScsiResult.Busy)
      case Some(all) =>
        all.local match
          case Right((local, _)) => f(all, local)
          case Left(reason) =>
            failures.report("no-local-port-group", s"RTPG and STPG cannot be answered: $reason", "")
            done(Sense.InvalidOpcode)

  private def answer(r: ScsiResult): Response = (r, Array.emptyByteArray)

  private def done(r: ScsiResult): Future[Response] = Future.successful(answer(r))

  /** A synchronous throw is a failed Future */
  private def attempt[T](f: => Future[T]): Future[T] =
    try f
    catch case e: Throwable if !e.isInstanceOf[VirtualMachineError] => Future.failed(e)

object Alua:
  // Asymmetric access states
  private val Active = 0x0 // active/optimized
  private val Standby = 0x2
  private val Transitioning = 0xF
  private val SupportedStates = 0x85 // those three

  private val FenceReadTimeout = 3.seconds

  private val RefuseTransitioning = Some(Sense.Transitioning)
  private val RefuseStandby = Some(Sense.Fenced)

  /** The service action of RTPG (MAINTENANCE IN) and of STPG (MAINTENANCE OUT) */
  private val TargetPortGroups = 0x0A

  /** Whether the CDB, which may be cut short, is an RTPG or an STPG */
  def handles(cdb: Array[Byte]): Boolean =
    val op = cdb(0) & 0xff
    (op == Op.MaintenanceIn || op == Op.MaintenanceOut) && cdb.length > 1 && (cdb(1) & 0x1f) == TargetPortGroups

  /** ALLOCATION LENGTH of RTPG, PARAMETER LIST LENGTH of STPG */
  private def parameterLength(cdb: Array[Byte]): Long = ByteBuffer.wrap(cdb).getInt(6) & 0xffffffffL

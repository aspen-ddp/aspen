package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.client.{AspenClient, StopRetrying}
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskError.*

import java.util.UUID

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

/** A [[LockableBlockDevice]] over a named disk. Opening loads the disk without owning it; `acquire` takes
  * ownership through [[VirtualDisk.acquire]]. A disk that has been fenced or has failed stays in place, reporting
  * its state and failing requests, until the next `acquire` replaces it.
  *
  * A previous owner that was cut off may serve reads until its lease ends. So once a takeover has moved the fence, it
  * waits for `leaseDuration` and `leaseMargin` before it serves anything, unless the owner it replaced had released the
  * disk (`Takeover.mayBeLeased`). Only an owner that finished this wait marks the fence released: the mark says that
  * the leases of all the owners before it have ended too.
  *
  * State changes are serialized on this object's monitor, which is never held across a Future. `lockState` is read
  * without it.
  */
final class DiskHandle private (client: AspenClient,
                                name: String,
                                config: AmoebaDiskConfig,
                                loaded: DiskInfo) extends LockableBlockDevice:

  import DiskHandle.Held

  private given ExecutionContext = client.clientContext

  val settings: DiskSettings = loaded.settings

  def diskId: UUID = loaded.diskId

  /** The disk and the takeover in progress. They change together, so one value holds both. Written under the monitor,
    * and volatile for `lockState`, which each command of an alua disk reads on its ring's thread
    */
  @volatile private var held = Held(None, None)
  private def disk: Option[VirtualDisk] = held.disk
  private def takeover: Option[Future[Unit]] = held.takeover
  /** Geometry to report while there is no owned disk */
  private var lastGeometry: DiskGeometry = loaded.geometry
  /** The disk of the takeover that is waiting out the previous owner's lease, and a promise whose failure ends it */
  private var waiting: Option[(VirtualDisk, Promise[Unit])] = None
  /** Set for the whole of a `release`, so an `acquire` arriving meanwhile waits for it instead of seeing a disk
    * that is about to be closed
    */
  private var releasing: Option[Future[Unit]] = None
  /** Bumped by `close()` so that a takeover in flight when it ran stops, or discards its disk if it has already
    * committed
    */
  private var generation = 0L
  /** Called by each takeover attempt once it has read the fence. Tests use it to race a takeover */
  @volatile private[amoebadisk] var takeoverGate: () => Future[Unit] = () => Future.unit
  /** Waits out the previous owner's lease. Tests replace it to see the wait and to end it */
  @volatile private[amoebadisk] var takeoverWait: FiniteDuration => Future[Unit] = client.after

  /** Called by a release before it marks the fence. Tests use it to hold the mark */
  @volatile private[amoebadisk] var markGate: () => Future[Unit] = () => Future.unit

  /** The disk this handle has taken, even while it waits to serve it */
  private[amoebadisk] def ownedDisk: Option[VirtualDisk] = synchronized(disk.orElse(waiting.map(_._1)))

  def geometry: DiskGeometry = synchronized(disk.map(_.geometry).getOrElse(lastGeometry))

  /** Lock-free */
  def lockState: LockState =
    val now = held
    if now.takeover.nonEmpty then
      LockState.Acquiring
    else
      now.disk.map(_.state) match
        case None => LockState.Unlocked
        case Some(DiskState.Serving) => LockState.Locked
        case Some(DiskState.Fenced) => LockState.Fenced
        case Some(DiskState.Failed(reason)) => LockState.Failed(reason)

  def fenceState(within: FiniteDuration): Future[FenceState] = DiskCatalog.readFence(client, loaded, within)

  private def owned[A](f: VirtualDisk => Future[A]): Future[A] =
    synchronized(disk) match
      case None => Future.failed(NotOwner)
      case Some(d) => f(d)

  def read(offset: Long, length: Int): Future[Array[Byte]] = owned(_.read(offset, length))

  def write(offset: Long, data: Array[Byte], fua: Boolean): Future[Unit] = owned(_.write(offset, data, fua))

  def flush(): Future[Unit] = owned(_.flush())

  def unmap(ranges: List[(Long, Long)]): Future[Unit] = owned(_.unmap(ranges))

  def grow(newSize: Long): Future[Unit] =
    // A repeated RESIZE to the size this owner serves is not an error. Any other size goes through DiskCatalog.grow,
    // which re-reads the config and accepts a size that was committed without this host seeing the reply
    if synchronized(disk).exists(d => newSize == d.geometry.size && d.state == DiskState.Serving) then
      Future.unit
    else
      DiskCatalog.grow(client, name, newSize).map: grown =>
        synchronized:
          if grown.geometry.size > lastGeometry.size then
            lastGeometry = grown.geometry
          disk.foreach(_.adoptSize(grown.geometry.size))

  def acquire(portGroup: Int = 0): Future[Unit] =
    // Decided under the monitor, including whether a release is in flight; the Futures and the old disk's close
    // run after it is released
    val decision = synchronized:
      releasing match
        case Some(r) => Left(r)
        case None =>
          takeover match
            case Some(f) => Right((f, None))
            case None =>
              if disk.exists(_.state == DiskState.Serving) then
                Right((Future.unit, None))
              else
                val p = Promise[Unit]()
                held = held.copy(takeover = Some(p.future))
                Right((p.future, Some((p, disk, generation))))
    decision match
      case Left(r) => r.recover { case _ => () }.flatMap(_ => acquire(portGroup))
      case Right((result, start)) =>
        start.foreach: (p, old, gen) =>
          // A synchronous throw must still complete p and clear takeover, or every later acquire and release hangs
          val acquired =
            try
              old.foreach(_.close())
              takeOver(portGroup, gen)
            catch
              case NonFatal(e) => Future.failed(e)
          acquired.onComplete: r =>
            val discarded = synchronized:
              waiting = None
              r match
                case Success(d) if gen == generation =>
                  // A grow may have committed since the takeover loaded the size. The name may be another disk's by now
                  if d.info.diskId == diskId then
                    d.adoptSize(lastGeometry.size)
                  held = Held(Some(d), None)
                  None
                case Success(d) =>
                  held = held.copy(takeover = None)
                  Some(d)
                case Failure(_) =>
                  held = held.copy(takeover = None)
                  None
            discarded.foreach(_.close())
            r match
              case Success(_) if discarded.isDefined => p.failure(Fenced)
              case Success(_) => p.success(())
              case Failure(e) => p.failure(e)
        result

  /** Takes the disk, and completes with it once it may be served. A disk that may not be is closed */
  private def takeOver(portGroup: Int, gen: Long): Future[VirtualDisk] =
    VirtualDisk.acquire(client, name, config, portGroup, Some(settings),
      beforeOverwrite = () => takeoverGate().flatMap(_ => stillWanted(gen))).flatMap: d =>
        if d.takeover.mayBeLeased then
          Future.delegate(waitOutLease(d, gen)).transform: r =>
            if r.isFailure then
              d.close()
            r.map(_ => d)
        else
          Future.successful(d)

  /** Waits until no owner before `d` can serve a read, then renews the lease that `d` will serve under. The overwrite
    * of the fence is known to have committed, and no earlier owner's last successful renewal began after that. Fails if
    * `d` was fenced meanwhile, or this handle closed
    */
  private def waitOutLease(d: VirtualDisk, gen: Long): Future[Unit] =
    val closed = Promise[Unit]()
    val wanted = synchronized:
      if gen == generation then
        waiting = Some((d, closed))
      gen == generation
    if !wanted then
      Future.failed(Fenced)
    else
      for
        _ <- Future.firstCompletedOf(List(takeoverWait(config.leaseDuration + config.leaseMargin), closed.future))
        _ <- d.renewLease()
      yield
        d.state match
          case DiskState.Serving => ()
          case DiskState.Fenced => throw Fenced
          case DiskState.Failed(reason) => throw DiskFailed(reason)

  /** Ends a takeover whose handle was closed after it began, so that its retries cannot fence a later owner. Must run
    * after the attempt's read of the fence: an attempt that passes then requires a fence revision from before the
    * close, and aborts if anyone has taken the disk since
    */
  private def stillWanted(gen: Long): Future[Unit] =
    if synchronized(generation) == gen then
      Future.unit
    else
      Future.failed(StopRetrying(Fenced))

  def release(): Future[Unit] =
    val (result, start) = synchronized:
      releasing match
        case Some(f) => (f, None)
        case None =>
          val p = Promise[Unit]()
          releasing = Some(p.future)
          // No takeover can start while releasing is set, so this is the last one to wait for
          (p.future, Some((p, takeover)))
    start.foreach: (p, pending) =>
      // A failed takeover leaves nothing to wait for; release then closes whatever is held
      val settled = pending.map(_.recover { case _ => () }).getOrElse(Future.unit)
      // Built inside a Future so that a synchronous throw still fails p and clears releasing
      p.completeWith:
        settled.flatMap: _ =>
          synchronized(disk) match
            case None => Future.unit
            case Some(d) =>
              // Only a disk that has finished its takeover, the wait included, gets here
              val serving = d.state == DiskState.Serving
              val flushed = if serving then d.flush() else Future.unit
              flushed.transformWith: r =>
                // Closed before the fence is marked, so that no read completes after that
                drop(d)
                if serving && r.isSuccess then markReleased(d) else Future.fromTry(r)
        .transform: r =>
          synchronized { releasing = None }
          r
    result

  /** Spares the next owner the wait. Never fails: without the mark, that owner just waits */
  private def markReleased(d: VirtualDisk): Future[Unit] =
    markGate().flatMap(_ => DiskCatalog.markReleased(client, d.info, d.takeover.state, d.takeover.revision)).recover:
      case NonFatal(e) =>
        scribe.info(s"virtual disk $name: its release was not recorded, so the next takeover may have to wait: $e")

  /** Crash-only: closes the owned disk without flushing. A takeover in flight fails with `Fenced` and cannot fence an
    * owner that takes the disk after this returns
    */
  def close(): Unit =
    val (old, pending) = synchronized:
      generation += 1
      (disk, waiting)
    old.foreach(drop)
    pending.foreach: (d, closed) =>
      d.close()
      closed.tryFailure(Fenced)

  private def drop(d: VirtualDisk): Unit =
    d.close()
    synchronized:
      if disk.exists(_ eq d) then
        lastGeometry = d.geometry
        held = held.copy(disk = None)

object DiskHandle:

  private final case class Held(disk: Option[VirtualDisk], takeover: Option[Future[Unit]])

  /** Loads the disk without taking ownership of it. The handle serves it with the settings loaded here */
  def open(client: AspenClient, name: String, config: AmoebaDiskConfig = AmoebaDiskConfig()): Future[DiskHandle] =
    DiskCatalog.load(client, name).map(info => new DiskHandle(client, name, config, info))(using client.clientContext)

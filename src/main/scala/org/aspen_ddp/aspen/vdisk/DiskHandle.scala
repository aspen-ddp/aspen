package org.aspen_ddp.aspen.vdisk

import org.aspen_ddp.aspen.client.{AspenClient, StopRetrying}
import org.aspen_ddp.aspen.vdisk.VDiskError.*

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

/** A [[LockableBlockDevice]] over a named disk. Opening loads the disk without owning it; `acquire` takes
  * ownership through [[VirtualDisk.acquire]]. A disk that has been fenced or has failed stays in place, reporting
  * its state and failing requests, until the next `acquire` replaces it.
  *
  * State changes are serialized on this object's monitor, which is never held across a Future.
  */
final class DiskHandle private (client: AspenClient,
                                name: String,
                                config: VDiskConfig,
                                loaded: DiskGeometry,
                                val settings: DiskSettings) extends LockableBlockDevice:

  private given ExecutionContext = client.clientContext

  private var disk: Option[VirtualDisk] = None
  /** Geometry to report while there is no owned disk */
  private var lastGeometry: DiskGeometry = loaded
  private var takeover: Option[Future[Unit]] = None
  /** Set for the whole of a `release`, so an `acquire` arriving meanwhile waits for it instead of seeing a disk
    * that is about to be closed
    */
  private var releasing: Option[Future[Unit]] = None
  /** Bumped by `close()` so that a takeover in flight when it ran stops, or discards its disk if it has already
    * committed
    */
  private var generation = 0L
  /** Called by each takeover attempt once it has read the fence. Tests use it to race a takeover */
  @volatile private[vdisk] var takeoverGate: () => Future[Unit] = () => Future.unit

  def geometry: DiskGeometry = synchronized(disk.map(_.geometry).getOrElse(lastGeometry))

  def lockState: LockState = synchronized(disk).map(_.state) match
    case None => LockState.Unlocked
    case Some(DiskState.Serving) => LockState.Locked
    case Some(DiskState.Fenced) => LockState.Fenced
    case Some(DiskState.Failed(reason)) => LockState.Failed(reason)

  private def owned[A](f: VirtualDisk => Future[A]): Future[A] =
    synchronized(disk) match
      case None => Future.failed(NotOwner)
      case Some(d) => f(d)

  def read(offset: Long, length: Int): Future[Array[Byte]] = owned(_.read(offset, length))

  def write(offset: Long, data: Array[Byte], fua: Boolean): Future[Unit] = owned(_.write(offset, data, fua))

  def flush(): Future[Unit] = owned(_.flush())

  def unmap(ranges: List[(Long, Long)]): Future[Unit] = owned(_.unmap(ranges))

  def grow(newSize: Long): Future[Unit] = owned: d =>
    // A repeated RESIZE to the size this owner serves is not an error. Any other size goes through VirtualDisk.grow,
    // which re-reads the config and adopts a size that was committed without this owner seeing the reply
    if newSize == d.geometry.size && d.state == DiskState.Serving then
      Future.unit
    else
      d.grow(newSize)

  def acquire(): Future[Unit] =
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
                takeover = Some(p.future)
                Right((p.future, Some((p, disk, generation))))
    decision match
      case Left(r) => r.recover { case _ => () }.flatMap(_ => acquire())
      case Right((result, start)) =>
        start.foreach: (p, old, gen) =>
          // A synchronous throw must still complete p and clear takeover, or every later acquire and release hangs
          val acquired =
            try
              old.foreach(_.close())
              VirtualDisk.acquire(client, name, config, settings = Some(settings),
                beforeOverwrite = () => takeoverGate().flatMap(_ => stillWanted(gen)))
            catch
              case NonFatal(e) => Future.failed(e)
          acquired.onComplete: r =>
            val discarded = synchronized:
              takeover = None
              r match
                case Success(d) if gen == generation =>
                  disk = Some(d)
                  None
                case Success(d) => Some(d)
                case Failure(_) => None
            discarded.foreach(_.close())
            r match
              case Success(_) if discarded.isDefined => p.failure(Fenced)
              case Success(_) => p.success(())
              case Failure(e) => p.failure(e)
        result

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
              val flushed = if d.state == DiskState.Serving then d.flush() else Future.unit
              flushed.transform: r =>
                drop(d)
                r
        .transform: r =>
          synchronized { releasing = None }
          r
    result

  /** Crash-only: closes the owned disk without flushing. A takeover in flight fails with `Fenced` and cannot fence an
    * owner that takes the disk after this returns
    */
  def close(): Unit =
    val old = synchronized:
      generation += 1
      disk
    old.foreach(drop)

  private def drop(d: VirtualDisk): Unit =
    d.close()
    synchronized:
      if disk.exists(_ eq d) then
        lastGeometry = d.geometry
        disk = None

object DiskHandle:

  /** Loads the disk without taking ownership of it. The handle serves it with the settings loaded here */
  def open(client: AspenClient, name: String, config: VDiskConfig = VDiskConfig()): Future[DiskHandle] =
    DiskCatalog.load(client, name).map(info => new DiskHandle(client, name, config, info.geometry, info.settings))(
      client.clientContext)

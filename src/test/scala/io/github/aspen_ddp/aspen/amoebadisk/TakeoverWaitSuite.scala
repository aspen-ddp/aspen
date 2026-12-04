package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.DataObjectState
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.{FailureLog, PortGroup, PortGroups, TargetPort}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.{Alua, ScsiResult, Sense}

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable.ListBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A host that takes over an alua disk serves nothing until the previous owner's lease has ended, unless that owner
  * released the disk. The tests end each wait themselves, and the lease runs on a clock that only they move. Its
  * renewals are on a real timer that does not fire during a test
  */
class TakeoverWaitSuite extends IntegrationTestSuite:

  private val BlockSize = 16384
  private val DiskSize = 4 * BlockSize
  private val Sector = 4096

  override def testPoolMaxSliceSize: Option[Int] = Some(BlockSize)

  private val clock = new AtomicLong(0)
  private def advance(d: FiniteDuration): Unit = clock.addAndGet(d.toNanos)

  private val Config = AmoebaDiskConfig(leaseRenewInterval = 4999.millis, nanoTime = () => clock.get)
  private val FullWait = 5500.millis

  private val handles = ListBuffer[DiskHandle]()

  override def subFixtureSetup(): Unit = clock.set(0)

  override def subFixtureTeardown(): Unit =
    handles.foreach(_.close())
    handles.clear()

  /** The waits a handle asked for. Each lasts until `end` completes */
  private final class Waits(h: DiskHandle):
    val started: Promise[Unit] = Promise()
    val end: Promise[Unit] = Promise()
    private val log = ConcurrentLinkedQueue[FiniteDuration]()
    def asked: List[FiniteDuration] = log.asScala.toList
    h.takeoverWait = d =>
      log.add(d)
      started.trySuccess(())
      end.future

  private def createDisk(access: DiskAccess = DiskAccess.Alua): Future[DiskInfo] =
    client.getStoragePool(Radicle.poolId).flatMap: pool =>
      DiskCatalog.create(client, "d", new PoolObjectAllocator(client, pool), DiskSize,
        settings = DiskSettings(access = access))

  /** A handle whose waits last until the test ends them */
  private def open(): Future[(DiskHandle, Waits)] =
    DiskHandle.open(client, "d", Config).map: h =>
      handles += h
      (h, Waits(h))

  private def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  /** Enough Aspen reads, one after another, that an operation with nothing left to wait for has completed */
  private def settle(): Future[Unit] =
    (1 to 10).foldLeft(Future.unit)((f, _) => f.flatMap(_ => client.read(Radicle.pointer).map(_ => ())))

  /** Bounds a wait that only a broken takeover makes long */
  private def soon[T](what: String)(f: Future[T]): Future[T] = within(10.seconds, what)(f)

  private def fence(h: DiskHandle): Future[FenceState] = h.fenceState(10.seconds)

  // ---- The wait ----

  atest("a takeover serves nothing until the wait ends"):
    val data = pattern(Sector, 1)
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ <- a.write(0, data, fua = false)
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      _ <- settle()
      during = (acquired.isCompleted, b.lockState)
      err <- b.read(0, Sector).failed
      _ = waits.end.success(())
      _ <- soon("the takeover")(acquired)
      r <- soon("the first read")(b.read(0, Sector))
    yield
      during should be ((false, LockState.Acquiring))
      err should be (AmoebaDiskError.NotOwner)
      waits.asked should be (List(FullWait))
      b.lockState should be (LockState.Locked)
      r should be (data)

  atest("the wait starts only after the fence has moved"):
    val seen = Promise[FenceState]()
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, _) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ = b.takeoverWait = _ =>
        seen.completeWith(fence(b))
        seen.future.map(_ => ())
      _ <- soon("the second takeover")(b.acquire(2))
      atStart <- soon("the fence at the start of the wait")(seen.future)
    yield
      atStart.portGroup should be (2)
      atStart.epoch should be (2L)
      atStart.released should be (false)

  atest("the lease is valid when serving begins"):
    val data = pattern(Sector, 2)
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ <- a.write(0, data, fua = false)
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      _ = advance(FullWait)
      _ = waits.end.success(())
      _ <- soon("the takeover")(acquired)
      // No later renewal can help
      _ = b.ownedDisk.get.fenceReader = _ => Promise[DataObjectState]().future
      r <- soon("the first read")(b.read(0, Sector))
    yield
      r should be (data)

  atest("an owner fenced during its wait does not serve"):
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, bWaits) <- open()
      (c, cWaits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      bAcquired = b.acquire(2)
      _ <- soon("the start of B's wait")(bWaits.started.future)
      cAcquired = c.acquire(3)
      _ <- soon("the start of C's wait")(cWaits.started.future)
      _ = bWaits.end.success(())
      err <- soon("B's takeover")(bAcquired.failed)
      bState = b.lockState
      _ = cWaits.end.success(())
      _ <- soon("C's takeover")(cAcquired)
    yield
      err should be (AmoebaDiskError.Fenced)
      bState should be (LockState.Unlocked)
      c.lockState should be (LockState.Locked)

  atest("a wait that fails fails the takeover, and the next one waits again"):
    val failure = new RuntimeException("injected")
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, _) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      built = Promise[VirtualDisk]()
      _ = b.takeoverWait = _ =>
        built.success(b.ownedDisk.get)
        throw failure
      err <- soon("the failed takeover")(b.acquire(2).failed)
      state = b.lockState
      abandoned <- soon("the abandoned disk")(built.future)
      after <- fence(b)
      waits = Waits(b)
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      _ = waits.end.success(())
      _ <- soon("the repeated takeover")(acquired)
    yield
      err should be (failure)
      state should be (LockState.Unlocked)
      abandoned.state should be (DiskState.Fenced)
      after.released should be (false)
      b.lockState should be (LockState.Locked)

  // ---- Who waits ----

  atest("no wait for a new disk"):
    for
      _ <- createDisk()
      (a, waits) <- open()
      _ <- soon("the takeover")(a.acquire(1))
    yield
      waits.asked should be (Nil)
      a.lockState should be (LockState.Locked)

  atest("no wait after a clean release"):
    val data = pattern(Sector, 3)
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ <- a.write(0, data, fua = false)
      _ <- soon("the release")(a.release())
      released <- fence(a)
      _ <- soon("the second takeover")(b.acquire(2))
      taken <- fence(b)
      r <- soon("the first read")(b.read(0, Sector))
    yield
      a.lockState should be (LockState.Unlocked)
      (released.epoch, released.portGroup, released.released) should be ((1L, 1, true))
      (taken.epoch, taken.portGroup, taken.released) should be ((2L, 2, false))
      waits.asked should be (Nil)
      r should be (data)

  atest("a wait after a crash"):
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ = a.close()
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      _ = waits.end.success(())
      _ <- soon("the second takeover")(acquired)
    yield
      waits.asked should be (List(FullWait))

  atest("a single disk does not wait for a crashed single owner"):
    for
      _ <- createDisk(DiskAccess.Single)
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire())
      _ = a.close()
      _ <- soon("the second takeover")(b.acquire())
    yield
      waits.asked should be (Nil)
      b.lockState should be (LockState.Locked)

  atest("a single disk waits for a crashed alua owner"):
    for
      _ <- createDisk()
      (a, _) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      _ = a.close()
      _ <- DiskCatalog.changeSettings(client, "d", _.copy(access = DiskAccess.Single))
      (b, waits) <- open()
      acquired = b.acquire()
      _ <- soon("the start of the wait")(waits.started.future)
      _ = waits.end.success(())
      _ <- soon("the second takeover")(acquired)
    yield
      b.settings.access should be (DiskAccess.Single)
      waits.asked should be (List(FullWait))

  // ---- Release and close ----

  atest("a release during the takeover waits for it, then marks the fence"):
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      (c, cWaits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      released = b.release()
      _ <- settle()
      during <- fence(b)
      pending = released.isCompleted
      _ = waits.end.success(())
      _ <- soon("the takeover")(acquired)
      _ <- soon("the release")(released)
      after <- fence(b)
      _ <- soon("the next takeover")(c.acquire(3))
    yield
      pending should be (false)
      during.released should be (false)
      after should be (during.copy(released = true))
      b.lockState should be (LockState.Unlocked)
      cWaits.asked should be (Nil)

  atest("close during the wait leaves the fence unmarked, and the next owner waits"):
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, bWaits) <- open()
      (c, cWaits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      acquired = b.acquire(2)
      _ <- soon("the start of B's wait")(bWaits.started.future)
      abandoned = b.ownedDisk.get
      _ = b.close()
      atClose = abandoned.state
      // B's wait never ends by itself
      err <- soon("the closed handle's takeover")(acquired.failed)
      bState = b.lockState
      _ <- soon("the closed handle's release")(b.release())
      after <- fence(b)
      next = c.acquire(3)
      _ <- soon("the start of C's wait")(cWaits.started.future)
      _ = cWaits.end.success(())
      _ <- soon("C's takeover")(next)
    yield
      err should be (AmoebaDiskError.Fenced)
      atClose should be (DiskState.Fenced)
      bState should be (LockState.Unlocked)
      (after.portGroup, after.released) should be ((2, false))
      cWaits.asked should be (List(FullWait))

  atest("a release of a disk that has stopped leaves the fence unmarked"):
    for
      _ <- createDisk()
      (a, _) <- open()
      _ <- soon("the takeover")(a.acquire(1))
      // As an owner does that steps down: the fence is still its own
      _ = a.ownedDisk.get.close()
      stopped = a.lockState
      _ <- soon("the release")(a.release())
      after <- fence(a)
    yield
      stopped should be (LockState.Fenced)
      a.lockState should be (LockState.Unlocked)
      after.released should be (false)

  atest("a read in progress at a release fails before the fence is marked"):
    val readGate = Promise[Unit]()
    val marking = Promise[Unit]()
    val mark = Promise[Unit]()
    for
      _ <- createDisk()
      (a, _) <- open()
      _ <- soon("the takeover")(a.acquire(1))
      disk = a.ownedDisk.get
      _ = disk.readGate = () => readGate.future
      _ = a.markGate = () =>
        marking.success(())
        mark.future
      held = a.read(0, Sector)
      released = a.release()
      _ <- soon("the start of the mark")(marking.future)
      stateBefore = disk.state
      readBefore = held.value.map(_.failed.toOption)
      before <- soon("the fence before the mark")(fence(a))
      _ = mark.success(())
      _ <- soon("the release")(released)
      after <- soon("the fence after the mark")(fence(a))
      _ = readGate.success(())
    yield
      stateBefore should be (DiskState.Fenced)
      readBefore should be (Some(Some(AmoebaDiskError.Fenced)))
      before.released should be (false)
      after should be (before.copy(released = true))

  // ---- Abandoned by an STPG ----

  atest("a takeover whose STPG timed out cannot fence the host activated since"):
    val groups = PortGroups(List(
      PortGroup("a", 1, false, 15, List(TargetPort(1, 5, true))),
      PortGroup("b", 2, false, 15, List(TargetPort(2, 5, false)))))
    val reached = Promise[Unit]()
    val gate = Promise[Unit]()
    val timeout = Promise[Unit]()
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, _) <- open()
      // The abandoned takeover would not be held up if it took the disk
      _ = a.takeoverWait = _ => Future.unit
      alua = Alua(a, () => groups, () => DiskSize.toLong, FailureLog("a", log = (_, _) => ()))
      // MAINTENANCE OUT, SET TARGET PORT GROUPS: group 1 to active
      activate = () =>
        alua.set(Array[Byte](0xA4.toByte, 0x0A, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0), Array[Byte](0, 0, 0, 0, 0, 0, 0, 1))
          .map(_._1)
      _ = a.takeoverGate = () =>
        reached.trySuccess(())
        gate.future
      _ = alua.after = _ => timeout.future
      first = activate()
      _ <- soon("A's read of the fence")(reached.future)
      _ = timeout.success(())
      r1 <- soon("the answer to the first STPG")(first)
      _ <- soon("B's takeover")(b.acquire(2))
      taken <- fence(b)
      _ = gate.success(())
      // Joins the release that the timeout began, which ends after the takeover
      _ <- soon("the end of A's takeover")(a.release())
      _ <- b.ownedDisk.get.renewLease()
      after <- fence(b)
      _ = b.lockState should be (LockState.Locked)
      _ = after should be (taken)
      _ = a.lockState should be (LockState.Unlocked)
      _ = alua.after = _ => Promise[Unit]().future
      aWaits = Waits(a)
      second = activate()
      _ <- soon("the start of A's wait")(aWaits.started.future)
      _ = aWaits.end.success(())
      r2 <- soon("the answer to the second STPG")(second)
    yield
      r1 should be (Sense.StpgFailed)
      taken.portGroup should be (2)
      r2 should be (ScsiResult.Good)
      a.lockState should be (LockState.Locked)

  // ---- Grow ----

  atest("a disk grown during the wait is served with its new size"):
    val data = pattern(Sector, 4)
    for
      _ <- createDisk()
      (a, _) <- open()
      (b, waits) <- open()
      _ <- soon("the first takeover")(a.acquire(1))
      acquired = b.acquire(2)
      _ <- soon("the start of the wait")(waits.started.future)
      _ <- soon("the grow")(b.grow(2L * DiskSize))
      during = b.geometry.size
      _ = waits.end.success(())
      _ <- soon("the takeover")(acquired)
      _ <- soon("a write beyond the old size")(b.write(DiskSize, data, fua = false))
      r <- soon("a read beyond the old size")(b.read(DiskSize, Sector))
    yield
      during should be (2L * DiskSize)
      b.geometry.size should be (2L * DiskSize)
      r should be (data)

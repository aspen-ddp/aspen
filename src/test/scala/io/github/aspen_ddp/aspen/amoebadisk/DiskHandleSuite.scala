package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.ObjectAllocator
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable.ListBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.util.Try

class DiskHandleSuite extends IntegrationTestSuite:

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)
  override def testPoolMaxSliceSize: Option[Int] =
    Some(RandomAccessReedSolomon(5, 3, 4, 64).minSliceSizeFor(16384).toInt)

  private val DiskSize = 65536

  /** A window long enough that writeback never runs before the test flushes */
  private val Held = NoRenewals.copy(coalesceWindow = 10.seconds)

  private val handles = ListBuffer[DiskHandle]()
  private val disks = ListBuffer[VirtualDisk]()

  override def subFixtureTeardown(): Unit =
    handles.foreach(_.close())
    handles.clear()
    disks.foreach(_.close())
    disks.clear()

  private def createDisk(name: String = "d"): Future[DiskInfo] =
    client.getStoragePool(Radicle.poolId).flatMap: pool =>
      DiskCatalog.create(client, name, new PoolObjectAllocator(client, pool), DiskSize,
        settings = DiskSettings(WriteCache.WriteBack))

  private def open(config: AmoebaDiskConfig = NoRenewals): Future[DiskHandle] =
    DiskHandle.open(client, "d", config).map: h =>
      handles += h
      h

  private def epoch(info: DiskInfo): Future[Long] =
    client.read(info.fencePointer).map(s => FenceState.fromArray(s.data.getByteArray).epoch)

  private def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  atest("open does not take ownership"):
    for
      _ <- createDisk()
      d <- VirtualDisk.acquire(client, "d", NoRenewals)
      _ = disks += d
      h <- open()
      _ <- d.write(0, pattern(4096, 1), fua = false)
      _ <- d.flush()
      r <- h.read(0, 4096).failed
    yield
      h.lockState should be (LockState.Unlocked)
      r should be (AmoebaDiskError.NotOwner)

  atest("acquire enables I/O"):
    val data = pattern(4096, 2)
    for
      _ <- createDisk()
      h <- open()
      _ <- h.acquire()
      _ <- h.write(4096, data, fua = false)
      r <- h.read(4096, 4096)
    yield
      h.lockState should be (LockState.Locked)
      r should be (data)

  atest("acquire while locked keeps the same owner"):
    val data = pattern(4096, 3)
    for
      info <- createDisk()
      h <- open(Held)
      _ <- h.acquire()
      _ <- h.write(0, data, fua = false)
      _ <- h.acquire()
      r <- h.read(0, 4096)
      e <- epoch(info)
    yield
      r should be (data)
      e should be (1L)

  /** Runs `f` on a thread of its own while another one holds both monitors */
  private def whileHeld[A](a: AnyRef, b: AnyRef)(f: => A): Future[A] =
    val result = Promise[A]()
    val done = new CountDownLatch(1)
    Thread.ofPlatform().daemon().start: () =>
      a.synchronized:
        b.synchronized:
          Thread.ofPlatform().daemon().start(() => result.complete(Try(f)))
          done.await(20, TimeUnit.SECONDS)
    within(10.seconds, "a call that should need neither monitor")(result.future).transform: r =>
      done.countDown()
      r

  atest("lockState and the disk's state need no monitor"):
    for
      _ <- createDisk()
      h <- open()
      _ <- h.acquire()
      d = h.ownedDisk.get
      serving <- whileHeld(h, d)((d.state, h.lockState))
      _ = d.close()
      fenced <- whileHeld(h, d)((d.state, h.lockState))
      _ = h.close()
      unlocked <- whileHeld(h, d)(h.lockState)
    yield
      serving should be ((DiskState.Serving, LockState.Locked))
      fenced should be ((DiskState.Fenced, LockState.Fenced))
      unlocked should be (LockState.Unlocked)

  atest("concurrent acquires share one takeover"):
    for
      info <- createDisk()
      h <- open()
      _ <- Future.sequence(List(h.acquire(), h.acquire()))
      e <- epoch(info)
    yield
      h.lockState should be (LockState.Locked)
      e should be (1L)

  atest("a second handle fences the first"):
    for
      _ <- createDisk()
      h1 <- open()
      h2 <- open()
      _ <- h1.acquire()
      _ <- h2.acquire()
      _ <- h1.write(0, pattern(4096, 4), fua = false)
      r <- h1.flush().failed
      fencedState = h1.lockState
      _ <- h1.acquire()
      // A fence is only discovered by a commit, so h2 learns of h1's takeover when it flushes
      _ <- h2.write(4096, pattern(4096, 8), fua = false)
      r2 <- h2.flush().failed
    yield
      r should be (AmoebaDiskError.Fenced)
      r2 should be (AmoebaDiskError.Fenced)
      fencedState should be (LockState.Fenced)
      h1.lockState should be (LockState.Locked)
      h2.lockState should be (LockState.Fenced)

  atest("release flushes"):
    val data = pattern(4096, 5)
    for
      _ <- createDisk()
      h1 <- open(Held)
      h2 <- open()
      _ <- h1.acquire()
      _ <- h1.write(0, data, fua = false)
      _ <- h1.release()
      _ <- h2.acquire()
      r <- h2.read(0, 4096)
    yield
      h1.lockState should be (LockState.Unlocked)
      r should be (data)

  atest("acquire during an in-flight release waits for it, then takes over"):
    val data = pattern(4096, 9)
    for
      info <- createDisk()
      h <- open(Held)
      _ <- h.acquire()
      _ <- h.write(0, data, fua = false)
      rel = h.release()
      acq = h.acquire()
      _ <- rel
      _ <- acq
      r <- h.read(0, 4096)
      e <- epoch(info)
    yield
      h.lockState should be (LockState.Locked)
      r should be (data)
      e should be (2L)

  atest("release during an in-flight acquire waits for it, then releases"):
    for
      info <- createDisk()
      h <- open()
      acq = h.acquire()
      rel = h.release()
      _ <- acq
      _ <- rel
      e <- epoch(info)
    yield
      h.lockState should be (LockState.Unlocked)
      e should be (1L)

  atest("a failed takeover leaves the handle retryable"):
    for
      _ <- createDisk()
      h <- open()
      _ <- DiskCatalog.delete(client, "d")
      r <- h.acquire().failed
      _ = h.lockState should be (LockState.Unlocked)
      _ <- createDisk()
      _ <- h.acquire()
    yield
      r should be (AmoebaDiskError.DiskNotFound("d"))
      h.lockState should be (LockState.Locked)

  atest("a closed handle's takeover does not fence a later owner"):
    val attempts = AtomicInteger()
    // h2 takes the disk once h1's first attempt has read the fence, so that attempt aborts. h1 is closed during its
    // second attempt, which has read h2's fence and would commit
    def race(h1: DiskHandle, h2: DiskHandle): Unit =
      h1.takeoverGate = () =>
        if attempts.incrementAndGet() == 1 then
          h2.acquire()
        else
          h1.close()
          Future.unit
    for
      info <- createDisk()
      h1 <- open()
      h2 <- open()
      _ = race(h1, h2)
      r <- h1.acquire().failed
      e <- epoch(info)
      _ = e should be (1L)
      _ <- h2.write(0, pattern(4096, 10), fua = true)
    yield
      r should be (AmoebaDiskError.Fenced)
      attempts.get should be (2)
      h1.lockState should be (LockState.Unlocked)
      h2.lockState should be (LockState.Locked)

  atest("a failed handle's lock state becomes Fenced once another handle has the disk"):
    for
      _ <- createDisk()
      h1 <- open()
      h2 <- open()
      _ <- h1.acquire()
      d1 = h1.ownedDisk.get
      _ = d1.commitGate = () => throw new RuntimeException("injected")
      _ <- h1.write(0, pattern(4096, 11), fua = true).failed
      _ <- h2.acquire()
      failed = h1.lockState
      _ <- d1.renewLease()
    yield
      failed shouldBe a [LockState.Failed]
      h1.lockState should be (LockState.Fenced)
      h2.lockState should be (LockState.Locked)

  atest("close does not flush"):
    val a = pattern(4096, 6)
    val b = pattern(4096, 7)
    for
      _ <- createDisk()
      h1 <- open(Held)
      h2 <- open()
      _ <- h1.acquire()
      _ <- h1.write(0, a, fua = false)
      _ <- h1.flush()
      _ <- h1.write(0, b, fua = false)
      _ = h1.close()
      _ <- h2.acquire()
      r <- h2.read(0, 4096)
    yield
      h1.lockState should be (LockState.Unlocked)
      r should be (a)

  atest("grow to the current size is a no-op; larger grows"):
    for
      _ <- createDisk()
      h <- open()
      _ <- h.acquire()
      _ <- h.grow(DiskSize)
      same = h.geometry.size
      _ <- h.grow(131072)
      bad <- h.grow(32768).failed
    yield
      same should be (DiskSize.toLong)
      h.geometry.size should be (131072L)
      bad shouldBe a [AmoebaDiskError.InvalidGeometry]

  atest("grow to a size already committed through DiskCatalog adopts it"):
    for
      _ <- createDisk()
      h <- open()
      _ <- h.acquire()
      _ <- DiskCatalog.grow(client, "d", 131072)
      before = h.geometry.size
      _ <- h.grow(131072)
      _ <- h.write(131072 - 4096, pattern(4096, 9), fua = true)
      shrink <- h.grow(98304).failed
      info <- DiskCatalog.load(client, "d")
    yield
      before should be (DiskSize.toLong)
      h.geometry.size should be (131072L)
      shrink shouldBe a [AmoebaDiskError.InvalidGeometry]
      info.geometry.size should be (131072L)

  atest("grow without ownership grows the disk and takes nothing"):
    for
      info <- createDisk()
      owner <- open()
      h <- open()
      _ <- owner.acquire()
      before <- owner.fenceState(10.seconds)
      _ <- h.grow(131072)
      again <- h.grow(131072).transform(scala.util.Success(_))
      bad <- h.grow(32768).failed
      after <- h.fenceState(10.seconds)
      loaded <- DiskCatalog.load(client, "d")
    yield
      h.geometry should be (info.geometry.copy(size = 131072))
      h.lockState should be (LockState.Unlocked)
      loaded.geometry.size should be (131072L)
      again.isSuccess should be (true)
      bad shouldBe a [AmoebaDiskError.InvalidGeometry]
      after should be (before)
      owner.lockState should be (LockState.Locked)

  atest("grow of a fenced disk grows it and takes nothing"):
    for
      info <- createDisk()
      h1 <- open()
      h2 <- open()
      _ <- h1.acquire()
      _ <- h2.acquire()
      _ <- h1.write(0, pattern(4096, 11), fua = false)
      _ <- h1.flush().failed
      before <- h2.fenceState(10.seconds)
      _ <- h1.grow(131072)
      after <- h2.fenceState(10.seconds)
      loaded <- DiskCatalog.load(client, "d")
    yield
      h1.lockState should be (LockState.Fenced)
      h1.geometry should be (info.geometry.copy(size = 131072))
      loaded.geometry.size should be (131072L)
      after should be (before)
      h2.lockState should be (LockState.Locked)

  atest("open of a missing disk fails DiskNotFound"):
    for
      r <- DiskHandle.open(client, "nope", NoRenewals).failed
    yield
      r should be (AmoebaDiskError.DiskNotFound("nope"))

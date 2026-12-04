package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.amoebadisk.*
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.FakeKernel.{read10, write10}
import org.scalatest.Assertion

import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.util.Try

/** The whole native TCMU stack: a fake kernel ring, TcmuService, TcmuDevice and ScsiCommands, over a real
  * DiskHandle on the in-process Aspen test system.
  *
  * Everything Aspen does runs on the suite's serial execution context, so nothing here blocks on it: completions
  * are polled for on a separate thread and delivered through a Future.
  */
class TcmuIntegrationSuite extends IntegrationTestSuite, RingCommands:

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)
  override def testPoolMaxSliceSize: Option[Int] =
    Some(RandomAccessReedSolomon(5, 3, 4, 64).minSliceSizeFor(16384).toInt)

  private val Mi = 1024L * 1024
  private val DiskSize = 8 * Mi
  private val Bs = 4096
  private val Minor = 3

  /** A window long enough that writeback never runs before the test flushes */
  private val Held = NoRenewals.copy(coalesceWindow = 10.seconds)

  private val handles = ListBuffer[DiskHandle]()
  private var kernel: Option[FakeTcmuKernel] = None

  override def subFixtureTeardown(): Unit =
    // Every device was removed (stopping its ring thread) at the end of its test's Future chain
    kernel.foreach(_.cleanup())
    kernel = None
    synchronized(handles.toList).foreach(h => Try(h.close()))
    synchronized(handles.clear())

  private def createDisk(writeCache: WriteCache): Future[DiskInfo] =
    client.getStoragePool(Radicle.poolId).flatMap: pool =>
      DiskCatalog.create(client, "d", new PoolObjectAllocator(client, pool), DiskSize,
        settings = DiskSettings(writeCache))

  private def openHandle(name: String): Future[DiskHandle] =
    DiskHandle.open(client, name, Held).map: h =>
      synchronized(handles += h)
      h

  private final class Fx(val kernel: FakeTcmuKernel, val service: TcmuService):
    def ring: FakeKernel = kernel.kernel(Minor)
    /** The handle TcmuService opened for the device */
    def served: DiskHandle = synchronized(handles.head)

  /** Creates disk `d`, a fake kernel device of `kernelSize` for it and the service; adds the device, runs `body`,
    * then removes every device, whatever `body`'s outcome.
    */
  private def withDevice(kernelSize: Long = DiskSize, beforeAdd: => Future[Unit] = Future.unit,
                         writeCache: WriteCache = WriteCache.WriteBack)(
      body: Fx => Future[Assertion]): Future[Assertion] =
    val k = FakeTcmuKernel()
    kernel = Some(k)
    val service = TcmuService(k, name => openHandle(name))
    val fx = Fx(k, service)
    val result =
      for
        _ <- createDisk(writeCache)
        _ <- beforeAdd
        _ = k.addDevice(Minor, "dev1", "aspen/d", kernelSize)
        _ <- service.added(Minor, reopen = false)
        r <- body(fx)
      yield r
    result.transformWith: r =>
      Future.sequence(service.devices.keys.map(service.removed)).transform(_ => r)

  /** Opens a new handle on `d`, which fences every earlier owner */
  private def takeOver(): Future[DiskHandle] =
    for
      h <- openHandle("d")
      _ <- h.acquire()
    yield h

  atest("write then read through the ring"):
    val data = pattern(64 * 1024, 1)
    val blocks = data.length / Bs
    withDevice(): fx =>
      for
        w <- run(fx.ring, write10(16, blocks), data)
        r <- run(fx.ring, read10(16, blocks), readLen = data.length)
      yield
        good(w)
        good(r)
        r.readLen should be (Some(data.length))
        java.util.Arrays.equals(r.data, data) should be (true)

  atest("FUA write is durable after takeover"):
    val data = pattern(2 * Bs, 2)
    withDevice(): fx =>
      for
        w <- run(fx.ring, write16(3, 2, fua = true), data)
        _ = fx.served.close()
        h <- takeOver()
        r <- h.read(3L * Bs, data.length)
      yield
        good(w)
        r.toList should be (data.toList)

  atest("a write-through device reports WCE clear and its completed WRITE is durable after takeover"):
    val data = pattern(2 * Bs, 8)
    val cachingPage = Array[Byte](0x1a, 0, 0x08, 0, 24, 0)
    withDevice(writeCache = WriteCache.WriteThrough): fx =>
      for
        m <- run(fx.ring, cachingPage, readLen = 24)
        w <- run(fx.ring, write10(3, 2), data)
        _ = fx.served.close()
        h <- takeOver()
        r <- h.read(3L * Bs, data.length)
      yield
        good(m)
        (m.data(4 + 2) & 0x04) should be (0)
        good(w)
        r.toList should be (data.toList)

  /** Enough Aspen reads, one after another, that a command with nothing left to wait for has been answered: they run on
    * the same serial execution context as everything that such a command still does
    */
  private def settle(): Future[Unit] =
    (1 to 10).foldLeft(Future.unit)((f, _) => f.flatMap(_ => client.read(Radicle.pointer).map(_ => ())))

  /** Runs a command whose commits are held until it has had the time to be answered without them, then crashes the
    * device. Completes with whether it was, the command's completion, and a new owner
    */
  private def runThenCrash(fx: Fx, cdb: Array[Byte], data: Array[Byte] = Array.empty)
      : Future[(Boolean, FakeCompletion, DiskHandle)] =
    val started = Promise[Unit]()
    val release = Promise[Unit]()
    fx.served.ownedDisk.get.commitGate = () =>
      started.trySuccess(())
      release.future
    val tail = fx.ring.mailboxTail
    val command = run(fx.ring, cdb, data)
    for
      _ <- within(10.seconds, "the start of the command's commit")(started.future)
      _ <- settle()
      early = fx.ring.mailboxTail != tail
      _ = release.success(())
      c <- command
      _ = fx.served.close()
      h <- takeOver()
    yield
      (early, c, h)

  atest("an acknowledged WRITE SAME survives a crash"):
    val block = pattern(Bs, 9)
    // More than one chunk of 1 MiB, and not aligned to the block objects
    val blocks = 259
    withDevice(writeCache = WriteCache.WriteThrough): fx =>
      for
        (early, c, h) <- runThenCrash(fx, writeSame16(1, blocks), block)
        r <- h.read(0, (blocks + 2) * Bs)
      yield
        early should be (false)
        good(c)
        val expected = new Array[Byte](Bs) ++ Array.fill(blocks)(block).flatten ++ new Array[Byte](Bs)
        java.util.Arrays.equals(r, expected) should be (true)

  atest("an acknowledged COMPARE AND WRITE survives a crash"):
    val before = pattern(Bs, 10)
    val after = pattern(Bs, 11)
    withDevice(writeCache = WriteCache.WriteThrough): fx =>
      for
        w <- run(fx.ring, write10(5, 1), before)
        (early, c, h) <- runThenCrash(fx, compareAndWrite(5), before ++ after)
        r <- h.read(5L * Bs, Bs)
      yield
        good(w)
        early should be (false)
        good(c)
        r.toList should be (after.toList)

  atest("an acknowledged FORMAT UNIT survives a crash"):
    val data = pattern(6 * Bs, 12)
    val last = (DiskSize / Bs).toInt - 1
    withDevice(writeCache = WriteCache.WriteThrough): fx =>
      for
        w1 <- run(fx.ring, write10(0, 6), data)
        w2 <- run(fx.ring, write10(last, 1), data.take(Bs))
        (early, c, h) <- runThenCrash(fx, FormatUnit)
        first <- h.read(0, data.length)
        end <- h.read(last.toLong * Bs, Bs)
      yield
        List(w1, w2).foreach(good)
        early should be (false)
        good(c)
        first.forall(_ == 0) should be (true)
        end.forall(_ == 0) should be (true)

  atest("SYNCHRONIZE CACHE makes earlier writes durable"):
    val a = pattern(Bs, 3)
    val b = pattern(2 * Bs, 4)
    val bLba = (Mi / Bs).toInt
    withDevice(): fx =>
      for
        w1 <- run(fx.ring, write10(0, 1), a)
        w2 <- run(fx.ring, write10(bLba, 2), b)
        f <- run(fx.ring, SyncCache10)
        _ = fx.served.close()
        h <- takeOver()
        r1 <- h.read(0, a.length)
        r2 <- h.read(bLba.toLong * Bs, b.length)
      yield
        List(w1, w2, f).foreach(good)
        r1.toList should be (a.toList)
        r2.toList should be (b.toList)

  atest("UNMAP reads back zeros"):
    withDevice(): fx =>
      val objectBlocks = fx.served.geometry.blockObjectSize / Bs
      // Two block objects, the first of which is then unmapped whole
      val data = pattern(2 * objectBlocks * Bs, 5)
      val (cdb, par) = unmap(0, objectBlocks)
      for
        w <- run(fx.ring, write10(0, 2 * objectBlocks), data)
        u <- run(fx.ring, cdb, par)
        r <- run(fx.ring, read10(0, 2 * objectBlocks), readLen = data.length)
      yield
        good(w)
        good(u)
        good(r)
        val half = objectBlocks * Bs
        r.data.take(half).forall(_ == 0) should be (true)
        r.data.drop(half).toList should be (data.drop(half).toList)

  atest("grow before targetcli resize still opens"):
    withDevice(beforeAdd = DiskCatalog.grow(client, "d", 2 * DiskSize).map(_ => ())): fx =>
      for
        before <- readCapacity(fx.ring)
        status <- fx.service.onEvent(TcmuEvent.Reconfig("aspen/d", Minor, 1, ReconfigChange.Size(2 * DiskSize)))
        ua <- run(fx.ring, TestUnitReady)
        after <- readCapacity(fx.ring)
      yield
        before should be (DiskSize)
        status should be (0)
        checkCondition(ua, 6, 0x2a, 0x09)
        after should be (2 * DiskSize)

  atest("add with a larger targetcli size grows the Aspen disk"):
    val data = pattern(Bs, 6)
    val lba = (12 * Mi / Bs).toInt
    withDevice(kernelSize = 2 * DiskSize): fx =>
      for
        info <- DiskCatalog.load(client, "d")
        capacity <- readCapacity(fx.ring)
        w <- run(fx.ring, write10(lba, 1), data)
        r <- run(fx.ring, read10(lba, 1), readLen = Bs)
      yield
        info.geometry.size should be (2 * DiskSize)
        capacity should be (16 * Mi)
        good(w)
        good(r)
        r.data.toList should be (data.toList)

  atest("a fenced owner returns NOT READY 0x040B"):
    val data = pattern(Bs, 7)
    withDevice(): fx =>
      for
        _ <- takeOver()
        // Write-back: the write completes from memory, and the fence is found when it is committed
        w <- run(fx.ring, write10(0, 1), data)
        f <- run(fx.ring, SyncCache10)
      yield
        good(w)
        checkCondition(f, 2, 0x04, 0x0b)

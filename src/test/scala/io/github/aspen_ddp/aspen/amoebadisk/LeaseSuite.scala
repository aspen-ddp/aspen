package io.github.aspen_ddp.aspen.amoebadisk

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores, LogCapture, TestNetwork}
import io.github.aspen_ddp.aspen.client.{DataObjectState, ReadTimeout}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ListBuffer
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** An owner completes no read unless a recent settled read of the fence shows that nobody had taken the disk. The lease
  * runs on a clock that only the tests move, and renewals on a timer that does not fire during one, so each test
  * renews by itself
  */
class LeaseSuite extends IntegrationTestSuite with LaggingStores:

  private val BlockSize = 16384
  private val DiskSize = 4 * BlockSize
  private val Sector = 4096

  override def testPoolMaxSliceSize: Option[Int] = Some(BlockSize)
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  private val clock = new AtomicLong(0)
  private def advance(d: FiniteDuration): Unit = clock.addAndGet(d.toNanos)

  private val Config = NoRenewals.copy(coalesceWindow = 10.seconds, stepDownAfter = 3.hours,
    nanoTime = () => clock.get)

  private val opened = ListBuffer[VirtualDisk]()

  override def subFixtureSetup(): Unit = clock.set(0)

  override def subFixtureTeardown(): Unit =
    opened.foreach(_.close())
    opened.clear()

  private def createDisk(settings: DiskSettings = DiskSettings(), poolId: PoolId = Radicle.poolId,
                         name: String = "d"): Future[DiskInfo] =
    client.getStoragePool(poolId).flatMap: pool =>
      DiskCatalog.create(client, name, new PoolObjectAllocator(client, pool), DiskSize, settings = settings)

  private def acquire(config: AmoebaDiskConfig = Config,
                      beforeOverwrite: () => Future[Unit] = () => Future.unit,
                      name: String = "d"): Future[VirtualDisk] =
    VirtualDisk.acquire(client, name, config, beforeOverwrite = beforeOverwrite).map: d =>
      opened += d
      d

  private def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  /** Enough Aspen reads, one after another, that a read with nothing left to wait for has completed */
  private def settle(): Future[Unit] =
    (1 to 10).foldLeft(Future.unit)((f, _) => f.flatMap(_ => client.read(Radicle.pointer).map(_ => ())))

  /** Bounds a wait that only a broken lease makes long */
  private def soon[T](what: String)(f: Future[T]): Future[T] = within(10.seconds, what)(f)

  private def failRenewals(d: VirtualDisk): Unit =
    d.fenceReader = _ => Future.failed(new ReadTimeout(d.info.fencePointer))

  // ---- Reads ----

  atest("a read from memory under a valid lease is complete when it returns"):
    val data = pattern(Sector, 1)
    for
      _ <- createDisk(DiskSettings(WriteCache.WriteBack))
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      _ = advance(59.minutes)
      r = a.read(0, Sector)
    yield
      r.value.map(_.get.toSeq) should be (Some(data.toSeq))

  atest("an expired lease holds a cached read until it is renewed"):
    val data = pattern(Sector, 2)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      _ <- a.read(0, Sector)
      fetches = a.fetchCount
      _ = advance(1.hour)
      held = a.read(0, Sector)
      _ <- settle()
      during = held.isCompleted
      _ <- a.renewLease()
      r <- soon("the held read")(held)
    yield
      during should be (false)
      r should be (data)
      a.fetchCount should be (fetches)

  atest("an expired lease holds a read of an unallocated block"):
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.read(BlockSize, Sector)
      _ = advance(1.hour)
      held = a.read(BlockSize, Sector)
      _ <- settle()
      during = held.isCompleted
      _ <- a.renewLease()
      r <- soon("the held read")(held)
    yield
      during should be (false)
      r should be (new Array[Byte](Sector))

  atest("an expired lease holds a read that had to fetch"):
    val data = pattern(2 * BlockSize, 3)
    val gate = Promise[Unit]()
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      _ = a.dropClean(0)
      _ = a.dropClean(1)
      _ = a.readGate = () => gate.future
      held = a.read(0, 2 * BlockSize)
      // The lease was valid when the read began, and is not once its bytes are there
      _ = advance(1.hour)
      _ = gate.success(())
      _ <- settle()
      during = (held.isCompleted, a.fetchCount)
      _ <- a.renewLease()
      r <- soon("the held read")(held)
    yield
      during should be ((false, 2L))
      r should be (data)

  // ---- When the lease starts ----
  // The clock moves by less than the renewal interval during a takeover or renewal, or the next renewal is due at once

  atest("a new owner's lease starts before its takeover"):
    for
      _ <- createDisk()
      a <- acquire(beforeOverwrite = () => Future.successful(advance(20.minutes)))
      _ = advance(40.minutes)
      held = a.read(0, Sector)
      _ <- settle()
      during = held.isCompleted
      _ <- a.renewLease()
      _ <- soon("the held read")(held)
    yield
      during should be (false)

  atest("a renewal extends the lease from when its fence read began"):
    for
      _ <- createDisk()
      a <- acquire()
      _ = advance(1.hour)
      read = a.fenceReader
      _ = a.fenceReader = reader => read(reader).map: fence =>
        advance(20.minutes)
        fence
      _ <- a.renewLease()
      _ = a.fenceReader = read
      _ = advance(39.minutes)
      _ <- soon("the read under the renewed lease")(a.read(0, Sector))
      _ = advance(1.minute)
      held = a.read(0, Sector)
      _ <- settle()
      during = held.isCompleted
      _ <- a.renewLease()
      _ <- soon("the held read")(held)
    yield
      during should be (false)

  // ---- Fencing ----

  atest("an idle fenced owner finds out"):
    val data = pattern(Sector, 4)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      _ = advance(1.hour)
      held = a.read(0, Sector)
      b <- acquire()
      before = a.state
      _ <- a.renewLease()
      err <- soon("the held read")(held.failed)
      r <- b.read(0, Sector)
    yield
      before should be (DiskState.Serving)
      a.state should be (DiskState.Fenced)
      err should be (AmoebaDiskError.Fenced)
      r should be (data)

  atest("a takeover that its stores have not applied is seen"):
    for
      poolId <- servedPool("blocks", maxSliceSize = Some(BlockSize))
      info <- createDisk(poolId = poolId)
      a <- acquire()
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(
        DiskCatalog.takeOwnership(client, info, UUID.randomUUID(), 0, DiskAccess.Single).map(_ => ()),
        _.poolId == poolId)
      read = a.fenceReader
      // The takeover is applied only once the stores have answered the renewal's first requests. Those for the config
      // are sent after them to the same stores
      _ = a.fenceReader = reader =>
        val fence = read(reader)
        client.read(info.configPointer).foreach(_ => release())
        fence
      _ <- a.renewLease()
    yield
      a.state should be (DiskState.Fenced)

  atest("an owner of a deleted disk is fenced"):
    for
      _ <- createDisk()
      a <- acquire()
      _ <- DiskCatalog.delete(client, "d")
      _ <- a.renewLease()
    yield
      a.state should be (DiskState.Fenced)

  // ---- Failed renewals ----

  atest("a failed renewal leaves the lease as it was"):
    val data = pattern(Sector, 5)
    for
      _ <- createDisk()
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      read = a.fenceReader
      _ = failRenewals(a)
      _ = advance(30.minutes)
      _ <- a.renewLease()
      _ = a.fenceReader = _ => throw new RuntimeException("injected")
      _ <- a.renewLease()
      _ = advance(29.minutes)
      r1 <- soon("the read under the unexpired lease")(a.read(0, Sector))
      _ = advance(1.minute)
      held = a.read(0, Sector)
      _ <- settle()
      during = held.isCompleted
      _ = a.fenceReader = read
      _ <- a.renewLease()
      r2 <- soon("the held read")(held)
    yield
      a.state should be (DiskState.Serving)
      during should be (false)
      r1 should be (data)
      r2 should be (data)

  /** The levels of the lines `VirtualDisk` logs at info or above about the disk `name` while `f` runs. Other suites log
    * through it in parallel, so the name must be used by one test only
    */
  private def logLevels(name: String)(f: => Future[Unit]): Future[List[scribe.Level]] =
    val levels = new ConcurrentLinkedQueue[scribe.Level]()
    val handler = scribe.handler.LogHandler(scribe.Level.Info): r =>
      if r.logOutput.plainText.contains(s"virtual disk $name:") then levels.add(r.level)
    val logger = VirtualDisk.getClass.getName.stripSuffix("$")
    LogCapture.add(logger, handler)
    Future.delegate(f).transform: r =>
      LogCapture.remove(logger, handler)
      r.map(_ => levels.asScala.toList)

  atest("a lapsed lease is logged once, and so is its renewal"):
    val name = "lapsed-lease"
    for
      _ <- createDisk(name = name)
      a <- acquire(name = name)
      read = a.fenceReader
      unexpired <- logLevels(name):
        failRenewals(a)
        advance(59.minutes)
        a.renewLease()
      lapsed <- logLevels(name):
        advance(1.minute)
        a.renewLease()
      again <- logLevels(name):
        a.renewLease().flatMap(_ => a.renewLease())
      renewed <- logLevels(name):
        a.fenceReader = read
        a.renewLease()
      steady <- logLevels(name)(a.renewLease())
      second <- logLevels(name):
        failRenewals(a)
        advance(1.hour)
        a.renewLease()
    yield
      unexpired shouldBe empty
      lapsed should be (List(scribe.Level.Warn))
      again shouldBe empty
      renewed should be (List(scribe.Level.Info))
      steady shouldBe empty
      second should be (List(scribe.Level.Warn))

  atest("a failed disk's lease is not logged as lapsed"):
    val name = "failed-disk-lease"
    for
      _ <- createDisk(name = name)
      d <- acquire(name = name)
      _ <- failDisk(d)
      lines <- logLevels(name):
        failRenewals(d)
        advance(2.hours)
        d.renewLease()
    yield
      d.state shouldBe a [DiskState.Failed]
      lines shouldBe empty

  atest("an alua owner steps down after 15 s without a renewal"):
    val data = pattern(Sector, 6)
    for
      _ <- createDisk(DiskSettings(access = DiskAccess.Alua))
      a <- acquire()
      _ <- a.write(0, data, fua = false)
      _ = advance(1.hour)
      _ <- a.renewLease()
      _ = failRenewals(a)
      _ = a.commitGate = () => Promise[Unit]().future
      // From the last successful renewal, not from the takeover
      _ = advance(3.hours)
      heldRead = a.read(0, Sector)
      heldWrite = a.write(0, data, fua = false)
      _ <- a.renewLease()
      before = a.state
      _ = advance(1.nano)
      _ <- a.renewLease()
      readErr <- soon("the held read")(heldRead.failed)
      writeErr <- soon("the held write")(heldWrite.failed)
    yield
      before should be (DiskState.Serving)
      a.state should be (DiskState.Fenced)
      readErr should be (AmoebaDiskError.Fenced)
      writeErr should be (AmoebaDiskError.Fenced)

  atest("a single owner never steps down"):
    for
      _ <- createDisk()
      a <- acquire()
      _ = failRenewals(a)
      _ = advance(1000.hours)
      _ <- a.renewLease()
    yield
      a.state should be (DiskState.Serving)

  // ---- A failed disk ----

  private def failDisk(d: VirtualDisk): Future[Unit] =
    d.commitGate = () => throw new RuntimeException("injected")
    soon("the failing write")(d.write(0, pattern(Sector, 7), fua = true).failed).map: e =>
      e shouldBe a [AmoebaDiskError.DiskFailed]
      d.state shouldBe a [DiskState.Failed]

  atest("a failed disk whose fence moves becomes fenced on the next renewal"):
    for
      _ <- createDisk()
      d <- acquire()
      _ <- failDisk(d)
      b <- acquire()
      before = d.state
      _ <- d.renewLease()
    yield
      before shouldBe a [DiskState.Failed]
      d.state should be (DiskState.Fenced)
      b.state should be (DiskState.Serving)

  atest("a failed disk that still owns its fence stays failed, and a renewal does not revive it"):
    for
      _ <- createDisk()
      d <- acquire()
      _ <- failDisk(d)
      _ = advance(1.minute)
      _ <- d.renewLease()
      readErr <- soon("the read")(d.read(0, Sector).failed)
      writeErr <- soon("the write")(d.write(0, pattern(Sector, 8), fua = false).failed)
    yield
      d.state shouldBe a [DiskState.Failed]
      readErr shouldBe a [AmoebaDiskError.DiskFailed]
      writeErr shouldBe a [AmoebaDiskError.DiskFailed]

  atest("a failed alua disk steps down after 15 s without a renewal"):
    for
      _ <- createDisk(DiskSettings(access = DiskAccess.Alua))
      d <- acquire()
      _ <- failDisk(d)
      // A renewal counts although the disk has failed
      _ = advance(2.hours)
      _ <- d.renewLease()
      _ = failRenewals(d)
      _ = advance(3.hours)
      _ <- d.renewLease()
      before = d.state
      _ = advance(1.nano)
      _ <- d.renewLease()
    yield
      before shouldBe a [DiskState.Failed]
      d.state should be (DiskState.Fenced)

  atest("a failed disk's renewals run by themselves until it is closed"):
    for
      _ <- createDisk()
      d <- acquire(NoRenewals.copy(leaseRenewInterval = 5.millis))
      _ <- failDisk(d)
      (atClose, calls) <- closeInThirdRenewal(d)
    yield
      atClose shouldBe a [DiskState.Failed]
      calls.get should be (3)

  // ---- The timer ----

  atest("only one renewal runs at a time"):
    val calls = new AtomicInteger(0)
    val fence = Promise[DataObjectState]()
    for
      info <- createDisk()
      a <- acquire()
      _ = a.fenceReader = _ =>
        calls.incrementAndGet()
        fence.future
      first = a.renewLease()
      second = a.renewLease()
      _ = fence.completeWith(client.read(info.fencePointer))
      _ <- first
      _ <- second
      during = calls.get
      _ <- a.renewLease()
    yield
      during should be (1)
      calls.get should be (2)

  /** Closes the disk while its third automatic renewal reads the fence, so that no other renewal can be on its way
    * then. Completes with the disk's state before that and the count of renewals, once another would have followed
    */
  private def closeInThirdRenewal(d: VirtualDisk): Future[(DiskState, AtomicInteger)] =
    val calls = new AtomicInteger(0)
    val third = Promise[DiskState]()
    val read = d.fenceReader
    d.fenceReader = reader =>
      if calls.incrementAndGet() == 3 then
        val state = d.state
        d.close()
        val fence = read(reader)
        third.completeWith(fence.map(_ => state))
        fence
      else
        read(reader)
    for
      state <- soon("the third automatic renewal")(third.future)
      // On the thread that runs the renewals' timer, so any renewal still scheduled comes first
      later = Promise[Unit]()
      _ = client.backgroundTaskManager.schedule(25.millis)(later.success(()))
      _ <- soon("the end of the renewals")(later.future)
    yield
      (state, calls)

  atest("renewals run by themselves"):
    for
      _ <- createDisk()
      a <- acquire(NoRenewals.copy(leaseRenewInterval = 5.millis))
      (atClose, calls) <- closeInThirdRenewal(a)
      _ <- a.renewLease()
    yield
      atClose should be (DiskState.Serving)
      calls.get should be (3)

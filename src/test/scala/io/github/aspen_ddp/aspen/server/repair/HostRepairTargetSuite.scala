package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceId
import io.github.aspen_ddp.aspen.common.network.{ClientId, StoreSweptQuery, StoreSweptReply}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration, SECONDS}
import scala.util.{Success, Try}

class HostRepairTargetSuite extends IntegrationTestSuite:

  // The bootstrap pool has three stores at indices 0, 1 and 2. Index 7 is never hosted.
  private val unhostedStore = StoreId(PoolId.BootstrapPoolId, 7.toByte)

  test("repairableStoreIds lists the stores the host currently owns"):
    client.read(radicle, "warm up").map: _ =>
      val ids = net.smgr.repairableStoreIds
      ids should contain (StoreId(PoolId.BootstrapPoolId, 0.toByte))
      ids should not contain unhostedStore

  // The repair fence: a scan runs only while the pool's entry names this host and the device the store is loaded from
  test("localDevice names the device a loaded store is on, and nothing for an unknown store"):
    client.read(radicle, "warm up").map: _ =>
      net.smgr.localDevice(StoreId(PoolId.BootstrapPoolId, 0.toByte)) shouldBe
        Some(StorageDeviceId.BootstrapStorageDeviceId)
      net.smgr.localDevice(unhostedStore) shouldBe None

  // A completed sweep counts only for the store as it was loaded then
  test("loadedInstance changes when a store is loaded again, and is None for a store not loaded"):
    val store0 = StoreId(PoolId.BootstrapPoolId, 0.toByte)
    for
      _ <- client.read(radicle, "warm up")
      before = net.smgr.loadedInstance(store0)
      again = net.smgr.loadedInstance(store0)
      loaded = net.restartStore(net.stores.head)
      _ = net.handleEvents()
      _ <- loaded
    yield
      before.isDefined shouldBe true
      again.exists(_ eq before.get) shouldBe true
      val after = net.smgr.loadedInstance(store0)
      after.isDefined shouldBe true
      after.exists(_ eq before.get) shouldBe false
      net.smgr.loadedInstance(unhostedStore) shouldBe None
      withClue("a store never rebuilt inherits nothing: ")(net.smgr.awaitsGrowthScan(store0) shouldBe false)

  test("a query whether a store is swept is answered with the repair service's answer and the query's id"):
    val store1 = StoreId(PoolId.BootstrapPoolId, 1.toByte)
    val asker = ClientId(new UUID(8, 8))
    net.smgr.repairService.testingOnlyMarkSwept(store1)
    val queries = List(unhostedStore -> false, store1 -> true).map: (storeId, swept) =>
      StoreSweptQuery(net.smgr.hostId, asker, UUID.randomUUID(), storeId) -> swept
    queries.foreach((query, _) => net.smgr.receiveHostMessage(query))
    net.handleEvents()
    val replies = queries.map: (query, swept) =>
      StoreSweptReply(asker, net.smgr.hostId, query.queryId, query.storeId, swept)
    net.capturedHostResponses shouldBe replies

  /** The host's wall clock while set: a test that needs exact boundaries stops it */
  @volatile private var stoppedClock: Option[Long] = None

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    testHostOptions.copy(wallClockMillis = () => stoppedClock.getOrElse(System.currentTimeMillis()))

  // A repaired entry stays while a later life of its store may still join the entry's transaction (StoreRepairer). What
  // the store as loaded now refuses is no guide: a later load may have a lower floor (Frontend.loadFloorMillis)
  test("mayJoinTransaction depends on the start's age alone, whatever the store's load floor and loaded or not"):
    val store0 = StoreId(PoolId.BootstrapPoolId, 0.toByte)
    for
      _ <- client.read(radicle, "warm up")
      now = System.currentTimeMillis()
      _ = stoppedClock = Some(now)
      loaded = net.restartStore(net.stores.head)
      _ = net.handleEvents()
      _ <- loaded
    yield
      def at(offsetMillis: Long) = HLCTimestamp((now + offsetMillis) << 16)
      val horizon = net.smgr.transactionHorizon.toMillis
      withClue("the store itself refuses a transaction started before its load: "):
        net.smgr.control.router.loaded(store0).frontend.belowForgetFloor(at(0)) shouldBe true
      List("loaded" -> store0, "not loaded" -> unhostedStore).foreach: (what, storeId) =>
        withClue(s"a store $what: "):
          net.smgr.mayJoinTransaction(storeId, at(5000)) shouldBe true
          net.smgr.mayJoinTransaction(storeId, at(0)) shouldBe true
          net.smgr.mayJoinTransaction(storeId, at(-horizon)) shouldBe true
          net.smgr.mayJoinTransaction(storeId, at(-horizon - 1)) shouldBe false
          net.smgr.mayJoinTransaction(storeId, HLCTimestamp.Zero) shouldBe false
      succeed

  // A scan skips an UnackedCommits entry whose transaction the store holds. A store not loaded at that instant may be
  // served again before the scan acts on the entry, holding a recovered commit vote that has yet to look the entry up
  test("holdsTransaction is true for a store not loaded, and for a loaded one only if it holds the transaction"):
    client.read(radicle, "warm up").map: _ =>
      val txid = TransactionId(new UUID(3, 4))
      net.smgr.holdsTransaction(StoreId(PoolId.BootstrapPoolId, 0.toByte), txid) shouldBe false
      net.smgr.holdsTransaction(unhostedStore, txid) shouldBe true

  test("a repair snapshot for an unhosted store fails rather than hanging"):
    val p = Promise[RepairSnapshot]()
    net.smgr.snapshot(unhostedStore, radicle, p)
    net.handleEvents()
    p.future.transform(t => Success(t)).map: result =>
      result.isFailure shouldBe true
      result.failed.get shouldBe a [StoreNotHosted]

  test("a reconcile for an unhosted store fails rather than hanging"):
    for
      kvos <- client.read(radicle, "unhosted repair")
      p = Promise[ReconcileResult]()
      _ = net.smgr.reconcile(unhostedStore, RepairSnapshot.missing(radicle.id), kvos, p)
      _ = net.handleEvents()
      result <- p.future.transform(t => Success(t))
    yield
      result.isFailure shouldBe true
      result.failed.get shouldBe a [StoreNotHosted]

  test("a repair deletion for an unhosted store fails rather than succeeding"):
    val objectId = ObjectId(new UUID(1, 2))
    val p = Promise[Unit]()
    net.smgr.repairDelete(unhostedStore, objectId, Array[Byte](), p)
    net.handleEvents()
    p.future.transform(t => Success(t)).map: result =>
      result.isFailure shouldBe true
      result.failed.get shouldBe a [StoreNotHosted]

  /** Runs `f`, handling the host's events until it completes. Under LockstepThreading a store's posted work runs only
    * when events are handled, so a scan's later steps would otherwise wait for some unrelated event to do it
    */
  private def pumpUntilComplete[T](f: Future[T]): Future[T] =
    if f.isCompleted then
      f
    else
      Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => pumpUntilComplete(f))

  test("a sweep drives the live host's own stores end to end"):
    val clock = AtomicLong(0L)
    val bgTasks = BackgroundTaskManager(scala.concurrent.ExecutionContext.global)
    val svc = new RepairService(client, net.smgr.hostId, net.smgr, bgTasks, () => clock.get)
    val store0 = StoreId(PoolId.BootstrapPoolId, 0.toByte)

    val testFuture = for
      // The first sweep only admits. The second, past the floor, is the one that scans: it walks
      // each store's real errorTree through the live host rather than a stubbed target.
      _ <- pumpUntilComplete(svc.sweep())
      _ = clock.set(120_000L)
      _ <- pumpUntilComplete(svc.sweep())
    yield
      svc.testingOnlyScanStates.keySet shouldBe net.smgr.repairableStoreIds.toSet
      // Store 0 is never the one TestNetwork makes miss updates, so its scan finds nothing and
      // backs off. The doubled interval is what proves the scan actually ran.
      val s = svc.testingOnlyScanStates(store0)
      s.currentInterval shouldBe Duration(60, SECONDS)
      s.nextDue should be > 120_000L

    // Sequenced with andThen rather than a bare onComplete so the background task manager is
    // shut down before ScalaTest moves on. A leaked manager has previously contaminated later
    // suites through test ordering.
    testFuture.andThen: _ =>
      svc.cancel()
      bgTasks.shutdown(FiniteDuration(2, SECONDS))

  test("the live host's stores are swept on request end to end"):
    val tasks = ClockedTasks()
    val svc = new RepairService(client, net.smgr.hostId, net.smgr, tasks, () => tasks.now)
    val stores = net.smgr.repairableStoreIds
    val asked = tasks.now
    val limit = System.nanoTime() + FiniteDuration(60, SECONDS).toNanos

    // The sweeps' waits and deadlines go by the test's clock, so it stands still while work is under way: a slow
    // machine must not make a deadline pass
    def untilSwept(): Future[Unit] =
      val swept = stores.map(svc.isSwept)
      if swept.contains(true) then
        withClue("no store is swept before its 30 s have passed: ")(tasks.now - asked should be >= 30_000L)
      if !swept.contains(false) then
        Future.unit
      else if System.nanoTime() > limit then
        Future.failed(AssertionError(s"the stores were not swept: $swept"))
      else
        Future:
          Thread.sleep(1)
          net.handleEvents()
          if svc.testingOnlyIdle then tasks.advance(FiniteDuration(1, SECONDS))
        .flatMap(_ => untilSwept())

    stores should not be empty
    val swept = client.read(radicle, "warm up").flatMap(_ => untilSwept()).map(_ => succeed)
    swept.andThen(_ => svc.cancel())

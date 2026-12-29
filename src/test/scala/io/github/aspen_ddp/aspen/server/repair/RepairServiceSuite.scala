package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{ObjectState as ClientObjectState, ReadTimeout}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS, MINUTES, SECONDS}

class RepairServiceSuite extends IntegrationTestSuite:

  private val storeIds: List[StoreId] =
    (0 until 8).toList.map(i => StoreId(PoolId.BootstrapPoolId, i.toByte))

  /** Reports a fixed store list; never asked to repair anything, since scanStore is stubbed. */
  private class FixedTarget extends RepairTarget:
    def repairableStoreIds: List[StoreId] = storeIds
    def isRepairable(storeId: StoreId): Boolean = storeIds.contains(storeId)
    def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
    def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
      p.success(RepairSnapshot.missing(pointer.id))
    def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                  p: Promise[ReconcileResult]): Unit =
      p.success(ReconcileResult(Set(), false, false))
    def repairDelete(sid: StoreId, oid: ObjectId,
                     sp: Array[Byte], completion: Promise[Unit]): Unit =
      completion.success(())

  /** Counts concurrent scans and optionally fails one store's scan. */
  private class CountingService(clock: AtomicLong, failFor: Option[StoreId])
    extends RepairService(client, HostId.BootstrapHostId, FixedTarget(),
                          BackgroundTaskManager.NoBackgroundTaskManager,
                          () => clock.get):

    val inFlight = AtomicInteger(0)
    val maxInFlight = AtomicInteger(0)
    val scanned = AtomicInteger(0)

    def touch(storeId: StoreId): DeferralState = deferralOf(storeId)

    override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
      if failFor.contains(storeId) then
        Future.failed(RuntimeException(s"scan of $storeId failed"))
      else
        val n = inFlight.incrementAndGet()
        maxInFlight.updateAndGet(m => math.max(m, n))
        Future:
          Thread.sleep(25)
          inFlight.decrementAndGet()
          scanned.incrementAndGet()
          ScanResult.Empty

  test("the first sweep admits stores without scanning them"):
    val clock = AtomicLong(0L)
    val svc = CountingService(clock, None)
    svc.sweep().map: _ =>
      svc.scanned.get shouldBe 0
      svc.testingOnlyScanStates.keySet shouldBe storeIds.toSet

  test("concurrent scans never exceed the host limit"):
    val clock = AtomicLong(0L)
    val svc = CountingService(clock, None)
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      svc.scanned.get shouldBe 8
      svc.maxInFlight.get should be <= HostRepairLimits.Default.maxConcurrentStoreScans
      svc.maxInFlight.get should be > 1

  test("one failing store does not abort the sweep for the rest"):
    val clock = AtomicLong(0L)
    val svc = CountingService(clock, Some(storeIds(3)))
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      svc.scanned.get shouldBe 7

  test("a departed store is dropped from the pacing map and re-admitted if it returns"):
    val clock = AtomicLong(0L)
    var hosted = storeIds
    val target = new RepairTarget:
      def repairableStoreIds: List[StoreId] = hosted
      def isRepairable(storeId: StoreId): Boolean = hosted.contains(storeId)
      def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
      def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
        p.success(RepairSnapshot.missing(pointer.id))
      def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                    p: Promise[ReconcileResult]): Unit =
        p.success(ReconcileResult(Set(), false, false))
      def repairDelete(sid: StoreId, oid: ObjectId,
                       sp: Array[Byte], completion: Promise[Unit]): Unit =
        completion.success(())

    val svc = new RepairService(client, HostId.BootstrapHostId, target,
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get)
    for
      _ <- svc.sweep()
      _ = svc.testingOnlyScanStates.keySet shouldBe storeIds.toSet
      _ = hosted = storeIds.drop(1)
      _ = clock.set(60_000L)
      _ <- svc.sweep()
      _ = svc.testingOnlyScanStates.keySet shouldBe storeIds.drop(1).toSet
      _ = hosted = storeIds
      _ = clock.set(120_000L)
      _ <- svc.sweep()
    yield
      // Re-admitted at the floor, due inside the first floor interval from 120s.
      val readmitted = svc.testingOnlyScanStates(storeIds.head)
      readmitted.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
      readmitted.nextDue should be >= 120_000L
      readmitted.nextDue should be < 120_000L + RepairPolicy.Default.scanIntervalFloor.toMillis

  test("a scan that finds entries snaps the store back to the floor"):
    val clock = AtomicLong(0L)

    class FindingService extends RepairService(client, HostId.BootstrapHostId, FixedTarget(),
                                               BackgroundTaskManager.NoBackgroundTaskManager,
                                               () => clock.get):
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        Future.successful(ScanResult(seen = 3, repaired = 2, deferred = 1))

    val svc = FindingService()
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      // nextDue past the scan instant proves advance() ran at all; the interval still sitting at
      // the floor rather than doubled to 60s proves it took the found-entries branch.
      val s = svc.testingOnlyScanStates(storeIds.head)
      s.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
      s.nextDue should be > 60_000L

  test("a scan that finds only UnackedCommits entries is not quiet"):
    Future.successful:
      ScanResult(seen = 0, repaired = 0, deferred = 0, unackedSeen = 1).foundEntries shouldBe true
      ScanResult.Empty.foundEntries shouldBe false

  test("a store's deferral state is kept across its scans and dropped when the store departs"):
    val clock = AtomicLong(0L)
    @volatile var hosted = storeIds

    class Target extends FixedTarget:
      override def repairableStoreIds: List[StoreId] = hosted
      override def isRepairable(storeId: StoreId): Boolean = hosted.contains(storeId)

    class RecordingService extends RepairService(client, HostId.BootstrapHostId, Target(),
                                                 BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      @volatile var seen: List[(StoreId, DeferralState)] = Nil
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        synchronized { seen = (storeId -> deferralOf(storeId)) :: seen }
        Future.successful(ScanResult.Empty)

    val svc = RecordingService()
    val first = storeIds.head
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
      _ = clock.set(300_000L)
      _ <- svc.sweep()
      kept = svc.seen.filter(_._1 == first).map(_._2)
      _ = hosted = storeIds.drop(1)
      _ = clock.set(600_000L)
      _ <- svc.sweep()
    yield
      kept.size shouldBe 2
      kept.distinct.size shouldBe 1
      svc.testingOnlyDeferrals.keySet should not contain first
      svc.testingOnlyRepairStates.keySet shouldBe svc.testingOnlyDeferrals.keySet

  test("a store's repair state is shared by its scans"):
    Future.successful:
      val svc = CountingService(AtomicLong(0L), None)
      svc.touch(storeIds.head)
      val first = svc.testingOnlyRepairStates(storeIds.head)
      svc.touch(storeIds.head)
      svc.testingOnlyRepairStates shouldBe Map(storeIds.head -> first)

  test("the repairs of all of a host's stores share its limit, and a raised limit admits more at once"):
    // Every store's scan is replaced by its bootstrap sweep, which repairs one node at a time
    val clock = AtomicLong(0L)
    val ends = Promise[Unit]()
    @volatile var limit = 1
    var begun = 0
    var waiting = Map[Int, Promise[Unit]]()
    val counts = new Object

    /** Completes once `n` repairs have begun */
    def begunCount(n: Int): Future[Unit] = counts.synchronized:
      if begun >= n then
        Future.unit
      else
        val p = Promise[Unit]()
        waiting += n -> p
        p.future

    val target = new FixedTarget:
      override def repairableStoreIds: List[StoreId] = storeIds.take(3)
      override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        val reached = counts.synchronized:
          begun += 1
          waiting.get(begun)
        reached.foreach(_.success(()))
        p.completeWith(ends.future.map(_ => ReconcileResult(Set(), false, false)))
      override def localDevice(sid: StoreId): Option[StorageDeviceId] =
        net.smgr.localDevice(sid)

    val svc = new RepairService(client, HostId.BootstrapHostId, target,
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      override protected def readLimits(): Future[HostRepairLimits] =
        Future.successful(HostRepairLimits(maxConcurrentStoreScans = 3, maxConcurrentRepairs = limit))
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        Future.successful(ScanResult.Empty)
    val tx = client.newRepairTransaction()
    tx.replaySafe("test")
    for
      // Give the errorTree a node to sweep
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      _ <- pool.errorTree.set(Key(Array[Byte](9)), Value(Array[Byte](9)))(using tx)
      _ <- tx.commit()
      _ <- net.waitForTransactionsToComplete()
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      sweeping = svc.sweep()
      _ <- begunCount(1)
      // A round trip, in which another store's repair would have begun
      _ <- pool.errorTree.get(Key(Array[Byte](9)))
      begunAtLimit1 = counts.synchronized(begun)
      _ = limit = 3
      // Reads the raised limit. The stores are still due, so its own sweeps of them wait for the claims
      again = svc.sweep()
      _ <- begunCount(3)
      _ = ends.success(())
      _ <- sweeping
      _ <- again
    yield
      begunAtLimit1 shouldBe 1

  test("the deadlines given to repairs fail a step with RepairTimedOut, and cancel the timer of one that completes"):
    class Timers extends BackgroundTaskManager(executionContext):
      var scheduled: Vector[(Duration, () => Unit)] = Vector()
      var cancelled = 0
      override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
        scheduled = scheduled :+ (delay, () => fn)
        () => cancelled += 1
    val timers = Timers()
    val svc = new RepairService(client, HostId.BootstrapHostId, FixedTarget(), timers, () => 0L)
    svc.cancel()
    val limit = FiniteDuration(60, SECONDS)
    val done = svc.deadlines.within(limit, "done")(Future.successful(1))
    val threw = svc.deadlines.within(limit, "threw")(throw RuntimeException("boom"))
    for
      result <- done
      failure <- threw.failed
      cancelledTimers = timers.cancelled
      hung = svc.deadlines.within(limit, "hung")(Promise[Unit]().future)
      _ = timers.scheduled.last._2()
      timedOut <- hung.failed
    yield
      timers.shutdown(FiniteDuration(2, SECONDS))
      result shouldBe 1
      failure.getMessage shouldBe "boom"
      cancelledTimers shouldBe 2
      timers.scheduled.map(_._1) shouldBe Vector(limit, limit, limit)
      timedOut shouldBe RepairTimedOut("hung", limit)

  test("a scan that never completes does not wedge the sweep"):
    val clock = AtomicLong(0L)
    val bgTasks = BackgroundTaskManager(scala.concurrent.ExecutionContext.global)

    class HangingService extends RepairService(client, HostId.BootstrapHostId, FixedTarget(),
                                               bgTasks, () => clock.get):
      override protected def scanDeadline: FiniteDuration =
        FiniteDuration(50, MILLISECONDS)

      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        if storeId == storeIds.head then Promise[ScanResult]().future
        else Future.successful(ScanResult.Empty)

    val svc = HangingService()
    val testFuture = for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      // The sweep completing at all is the point. The hung store having advanced to a doubled
      // interval proves it went through the timeout and the recover rather than being skipped.
      val hung = svc.testingOnlyScanStates(storeIds.head)
      hung.currentInterval shouldBe Duration(60, SECONDS)
      hung.nextDue should be > 60_000L

    testFuture.andThen: _ =>
      svc.cancel()
      bgTasks.shutdown(FiniteDuration(2, SECONDS))

  test("a store whose scan was held up by entries of earlier scans is due again at the floor, not at the next tick"):
    val clock = AtomicLong(0L)
    @volatile var next = ScanResult.Empty
    val svc = new RepairService(client, HostId.BootstrapHostId,
                                new FixedTarget { override def repairableStoreIds: List[StoreId] = List(metadataStore) },
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        Future.successful(next)
    val floor = RepairPolicy.Default.scanIntervalFloor
    def scanned(at: Long, result: ScanResult): Future[ScanState] =
      clock.set(at)
      next = result
      svc.sweep().map(_ => svc.testingOnlyScanStates(metadataStore))
    for
      _ <- scanned(0L, ScanResult.Empty)
      quiet <- scanned(60_000L, ScanResult.Empty)
      heldUp <- scanned(1_000_000L, ScanResult(0, 0, 0, heldUp = true))
      both <- scanned(2_000_000L, ScanResult(1, 1, 0, cutOff = true, heldUp = true))
    yield
      quiet.currentInterval shouldBe floor * 2
      heldUp.currentInterval shouldBe floor
      heldUp.nextDue should be >= 1_000_000L + floor.toMillis * 3 / 4
      withClue("its errorTree entries, cut off by time, are gone on with at once: "):
        both.nextDue shouldBe 2_000_000L

  /** One store whose scans hang until their deadline, having seen entries when `sawEntries` */
  private class TimingOutService(clock: AtomicLong, bgTasks: BackgroundTaskManager, sawEntries: Boolean)
    extends RepairService(client, HostId.BootstrapHostId,
                          new FixedTarget { override def repairableStoreIds: List[StoreId] = List(metadataStore) },
                          bgTasks, () => clock.get):
    @volatile var controls: List[ScanControl] = Nil
    @volatile var deferralsSeen: List[DeferralState] = Nil
    override protected def scanDeadline: FiniteDuration = FiniteDuration(50, MILLISECONDS)
    override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
      synchronized:
        controls = control :: controls
        deferralsSeen = deferralOf(storeId) :: deferralsSeen
      if sawEntries then control.sawEntry()
      Promise[ScanResult]().future

  private def timeOutTwice(sawEntries: Boolean): Future[(TimingOutService, ScanState)] =
    val clock = AtomicLong(0L)
    val bgTasks = BackgroundTaskManager(scala.concurrent.ExecutionContext.global)
    val svc = TimingOutService(clock, bgTasks, sawEntries)
    val f = for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
      _ = clock.set(10 * 60_000L)
      _ <- svc.sweep()
    yield (svc, svc.testingOnlyScanStates(metadataStore))
    f.andThen: _ =>
      svc.cancel()
      bgTasks.shutdown(FiniteDuration(2, SECONDS))

  test("a scan cut off by its deadline after seeing entries keeps the store at the floor and its deferrals (repair F9)"):
    timeOutTwice(sawEntries = true).map: (svc, state) =>
      state.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
      withClue("its backlog is resumed at the next tick: ")(state.nextDue shouldBe 10 * 60_000L)
      svc.controls.size shouldBe 2
      svc.controls.map(_.cancelled) shouldBe List(true, true)
      // Both scans shared one DeferralState: lock-deferral counts carry across timed-out scans
      svc.deferralsSeen.distinct.size shouldBe 1
      svc.testingOnlyDeferrals.get(metadataStore).exists(_ eq svc.deferralsSeen.head) shouldBe true

  test("a scan cut off by its deadline before seeing any entry backs off"):
    timeOutTwice(sawEntries = false).map: (svc, state) =>
      svc.controls.map(_.cancelled) shouldBe List(true, true)
      state.currentInterval shouldBe Duration(120, SECONDS)

  /** The state of a store after two scans, at 1 and 10 minutes, that each fail with a ReadTimeout, having seen an entry
    * when `sawEntries`
    */
  private def readTimesOutTwice(sawEntries: Boolean): Future[ScanState] =
    val clock = AtomicLong(0L)
    val svc = new RepairService(client, HostId.BootstrapHostId,
                                new FixedTarget { override def repairableStoreIds: List[StoreId] = List(metadataStore) },
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        if sawEntries then control.sawEntry()
        Future.failed(new ReadTimeout(radicle))
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
      _ = clock.set(10 * 60_000L)
      _ <- svc.sweep()
    yield svc.testingOnlyScanStates(metadataStore)

  test("a scan ended by a read timeout after seeing entries is due at the next tick"):
    readTimesOutTwice(sawEntries = true).map: state =>
      state.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
      state.nextDue shouldBe 10 * 60_000L

  test("a scan ended by a read timeout before seeing any entry backs off"):
    readTimesOutTwice(sawEntries = false).map: state =>
      state.currentInterval shouldBe Duration(120, SECONDS)

  test("a policy read that times out keeps the last good policy"):
    val clock = AtomicLong(0L)
    val slow = RepairPolicy.Default.copy(scanIntervalFloor = Duration(45, SECONDS))
    @volatile var reads = 0
    @volatile var used: List[RepairPolicy] = Nil
    val svc = new RepairService(client, HostId.BootstrapHostId,
                                new FixedTarget { override def repairableStoreIds: List[StoreId] = List(metadataStore) },
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      override protected def readPolicy(poolId: PoolId): Future[RepairPolicy] =
        reads += 1
        if reads == 1 then Future.successful(slow) else Future.failed(new ReadTimeout(radicle))
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        used = policy :: used
        Future.successful(ScanResult(seen = 1, repaired = 1, deferred = 0))
    for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
      _ = clock.set(10 * 60_000L)
      _ <- svc.sweep()
    yield
      reads shouldBe 2
      used shouldBe List(slow, slow)
      svc.testingOnlyScanStates(metadataStore).currentInterval shouldBe slow.scanIntervalFloor

  test("a metadata read that never completes does not wedge the sweep"):
    val clock = AtomicLong(0L)
    val bgTasks = BackgroundTaskManager(scala.concurrent.ExecutionContext.global)

    class HangingMetadataService extends RepairService(client, HostId.BootstrapHostId,
                                                       FixedTarget(), bgTasks, () => clock.get):
      override protected def metadataDeadline: FiniteDuration =
        FiniteDuration(50, MILLISECONDS)

      override protected def readPolicy(poolId: PoolId): Future[RepairPolicy] =
        Promise[RepairPolicy]().future

      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        Future.successful(ScanResult.Empty)

    val svc = HangingMetadataService()
    val testFuture = for
      _ <- svc.sweep()
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      // The sweep completing at all is the core property. The stores having been scanned/paced
      // despite the hung policy read proves the timeout path worked and did not skip the stores.
      svc.testingOnlyScanStates.keySet shouldBe storeIds.toSet
      val representative = svc.testingOnlyScanStates(storeIds.head)
      representative.nextDue should be > 60_000L

    testFuture.andThen: _ =>
      svc.cancel()
      bgTasks.shutdown(FiniteDuration(2, SECONDS))

  /** One store (a bootstrap-pool store by default), scanned with the given scan and sweep outcomes. */
  private class SweepingService(clock: AtomicLong, stores: List[StoreId],
                                scan: => Future[ScanResult], sweepOf: => Future[SweepResult],
                                bgTasks: BackgroundTaskManager = BackgroundTaskManager.NoBackgroundTaskManager,
                                deadline: FiniteDuration = RepairService.SweepDeadline)
    extends RepairService(client, HostId.BootstrapHostId,
                          new FixedTarget { override def repairableStoreIds: List[StoreId] = stores },
                          bgTasks, () => clock.get):
    @volatile var swept: List[StoreId] = Nil
    @volatile var sweepControls: List[ScanControl] = Nil

    def touchDeferrals(storeId: StoreId): DeferralState = deferralOf(storeId)

    override protected def sweepDeadline: FiniteDuration = deadline
    override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] = scan
    override protected def sweepStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[SweepResult] =
      synchronized { swept = storeId :: swept; sweepControls = control :: sweepControls }
      sweepOf

  private val bootstrapStore = StoreId(PoolId.BootstrapPoolId, 0)
  private val metadataStore = StoreId(PoolId(new java.util.UUID(5, 5)), 0)

  private def ticks(svc: RepairService, clock: AtomicLong, n: Int): Future[Unit] =
    (0 until n).foldLeft(svc.sweep()): (f, i) =>
      f.flatMap: _ =>
        clock.addAndGet(20 * 60_000L)
        svc.sweep()

  /** The pacing state of a store after one scan, at 20 minutes, with the given outcome */
  private def stateAfter(scan: => Future[ScanResult]): Future[ScanState] =
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(metadataStore), scan, Future.successful(SweepResult.Empty))
    ticks(svc, clock, 1).map(_ => svc.testingOnlyScanStates(metadataStore))

  test("a store whose scan had a part cut off is due at the next tick, and one whose scan ended is not"):
    for
      cutOff <- stateAfter(Future.successful(ScanResult(seen = 3, repaired = 2, deferred = 1, cutOff = true)))
      ended <- stateAfter(Future.successful(ScanResult(seen = 3, repaired = 2, deferred = 1)))
    yield
      cutOff shouldBe ScanState(20 * 60_000L, RepairPolicy.Default.scanIntervalFloor)
      ended.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor
      ended.nextDue should be > 20 * 60_000L

  test("a store whose scan failed backs off"):
    stateAfter(Future.failed(RuntimeException("tree read failed"))).map: state =>
      state.currentInterval shouldBe RepairPolicy.Default.scanIntervalFloor * 2
      state.nextDue should be > 20 * 60_000L

  test("a store resumes its laps from scan to scan, and starts at the beginning if it leaves and returns"):
    val clock = AtomicLong(0L)
    @volatile var hosted = List(metadataStore)
    val key = Key(Array[Byte](0, 5))
    @volatile var froms = Vector[(Key, Key)]()
    val target = new FixedTarget:
      override def repairableStoreIds: List[StoreId] = hosted
    // Each scan's parts are cut off with `key` not done
    val svc = new RepairService(client, HostId.BootstrapHostId, target,
                                BackgroundTaskManager.NoBackgroundTaskManager, () => clock.get):
      override protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        deferralOf(storeId)
        val state = testingOnlyRepairStates(storeId)
        val error = state.errorLap.start()
        val unacked = state.unackedLap.start()
        froms = froms :+ (error.from, unacked.from)
        error.begin(key)
        unacked.begin(key)
        Future.successful(ScanResult(seen = 1, repaired = 0, deferred = 0, unackedSeen = 1, cutOff = true))
    for
      _ <- ticks(svc, clock, 2)
      _ = hosted = Nil
      _ <- ticks(svc, clock, 0)
      _ = hosted = List(metadataStore)
      _ <- ticks(svc, clock, 1)
    yield
      froms.size shouldBe 3
      froms(1) shouldBe (key, key)
      froms(2) shouldBe froms(0)
      froms(0) should not be froms(1)

  test("a bootstrap store sweeps; a metadata pool store does not"):
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(bootstrapStore, metadataStore), Future.successful(ScanResult.Empty),
                              Future.successful(SweepResult.Empty))
    ticks(svc, clock, 1).map: _ =>
      svc.swept shouldBe List(bootstrapStore)

  private def sweepOffset(svc: RepairService, clock: AtomicLong): Long =
    svc.testingOnlySweepDue(bootstrapStore) - clock.get

  test("a sweep that needs another pass retries at the floor without holding the scan there"):
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(bootstrapStore), Future.successful(ScanResult.Empty),
                              Future.successful(SweepResult(3, 1, 0, true)))
    ticks(svc, clock, 3).map: _ =>
      svc.swept.size shouldBe 3
      svc.testingOnlyScanStates(bootstrapStore).currentInterval should be > RepairPolicy.Default.scanIntervalFloor
      sweepOffset(svc, clock) should be <= (RepairPolicy.Default.scanIntervalFloor.toMillis * 5 / 4)

  test("a clean sweep is next due one sweep interval later and the scan backs off"):
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(bootstrapStore), Future.successful(ScanResult.Empty),
                              Future.successful(SweepResult(3, 0, 0, true)))
    ticks(svc, clock, 1).map: _ =>
      svc.testingOnlyScanStates(bootstrapStore).currentInterval shouldBe
        RepairPolicy.Default.scanIntervalFloor * 2
      val interval = RepairPolicy.Default.bootstrapSweepInterval.toMillis
      sweepOffset(svc, clock) should be >= (interval * 3 / 4)
      sweepOffset(svc, clock) should be <= (interval * 5 / 4)

  test("a bootstrap store backed off to the scan cap still sweeps every sweep interval"):
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(bootstrapStore), Future.successful(ScanResult.Empty),
                              Future.successful(SweepResult.Empty))
    val tick = RepairService.TickPeriod.toMillis
    val f = for
      _ <- ticks(svc, clock, 6)
      _ = svc.testingOnlyScanStates(bootstrapStore).currentInterval shouldBe RepairPolicy.Default.scanIntervalCap
      sweptBefore = svc.swept.size
      scanDue = svc.testingOnlyScanStates(bootstrapStore).nextDue
      // Ten minutes of ordinary ticks, all before the next scan (at least 3/4 of the 15 min cap away)
      _ <- (0 until 20).foldLeft(Future.unit): (f, _) =>
        f.flatMap: _ =>
          clock.addAndGet(tick)
          svc.sweep()
    yield
      clock.get should be < scanDue
      // One sweep per 45 to 90 s (the jittered interval, rounded up to a tick)
      (svc.swept.size - sweptBefore) should be >= 6
    f

  test("a sweep cut off by its deadline retries at the floor and keeps its deferrals"):
    val clock = AtomicLong(0L)
    val bgTasks = BackgroundTaskManager(scala.concurrent.ExecutionContext.global)
    val svc = SweepingService(clock, List(bootstrapStore), Future.successful(ScanResult.Empty),
                              Promise[SweepResult]().future, bgTasks, FiniteDuration(50, MILLISECONDS))
    val f = for
      _ <- svc.sweep()
      kept = svc.touchDeferrals(bootstrapStore)
      _ = clock.set(60_000L)
      _ <- svc.sweep()
    yield
      sweepOffset(svc, clock) should be <= (RepairPolicy.Default.scanIntervalFloor.toMillis * 5 / 4)
      svc.testingOnlyDeferrals.get(bootstrapStore).exists(_ eq kept) shouldBe true
      svc.sweepControls.headOption.exists(_.cancelled) shouldBe true
    f.andThen: _ =>
      svc.cancel()
      bgTasks.shutdown(FiniteDuration(2, SECONDS))

  test("a failed entry scan still runs the sweep"):
    val clock = AtomicLong(0L)
    val svc = SweepingService(clock, List(bootstrapStore), Future.failed(RuntimeException("scan failed")),
                              Future.successful(SweepResult.Empty))
    ticks(svc, clock, 1).map: _ =>
      svc.swept shouldBe List(bootstrapStore)

  test("the sweep tick period matches the default scan floor"):
    Future.successful:
      RepairService.TickPeriod shouldBe RepairPolicy.Default.scanIntervalFloor
      RepairService.StallAfter should be > scala.concurrent.duration.Duration(30, MINUTES)

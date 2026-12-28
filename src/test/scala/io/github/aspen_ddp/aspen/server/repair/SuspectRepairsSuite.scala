package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LogCapture}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{ObjectState as ClientObjectState, TestTransactions, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.MissedUpdate
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectId, ObjectPointer,
                                                 ObjectRevision, ObjectType, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionId}
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}

class SuspectRepairsSuite extends IntegrationTestSuite with org.scalatest.ParallelTestExecution:

  private val storeId = StoreId(PoolId.BootstrapPoolId, 0)
  private val complete = ReconcileResult(Set(), false, false)

  private def oid(n: Int): ObjectId = ObjectId(new UUID(77, n))

  /** Records what repairs ask of the host. `outcome` decides how each reconcile ends */
  private class Target(outcome: (ObjectId, RepairSnapshot) => Future[ReconcileResult] =
                         (_, _) => Future.successful(ReconcileResult(Set(), false, false))) extends RepairTarget:
    @volatile var hosted: Set[StoreId] = Set(storeId)
    @volatile var device: StorageDeviceId = StorageDeviceId.BootstrapStorageDeviceId
    @volatile var mayJoin = false
    @volatile var snapshots: Vector[ObjectId] = Vector()
    /** Each reconcile's object, and whether it was to wait for the object to settle */
    @volatile var reconciles: Vector[(ObjectId, Boolean)] = Vector()
    @volatile var deletions: Vector[ObjectId] = Vector()

    def repairableStoreIds: List[StoreId] = hosted.toList
    def isRepairable(sid: StoreId): Boolean = hosted.contains(sid)
    def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
    override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = mayJoin
    override def localDevice(sid: StoreId): Option[StorageDeviceId] = Some(device)
    def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
      synchronized { snapshots = snapshots :+ pointer.id }
      p.success(RepairSnapshot.missing(pointer.id))
    def reconcile(sid: StoreId, snapshot: RepairSnapshot, read: ClientObjectState, p: Promise[ReconcileResult]): Unit =
      synchronized { reconciles = reconciles :+ (read.pointer.id, snapshot.awaitSettle) }
      p.completeWith(outcome(read.pointer.id, snapshot))
    def repairDelete(sid: StoreId, id: ObjectId, storePointer: Array[Byte], completion: Promise[Unit]): Unit =
      synchronized { deletions = deletions :+ id }
      completion.success(())

  /** Timers that fire only when the test says so */
  private class ManualTimers extends BackgroundTaskManager(executionContext):
    private var timers: Vector[(Duration, () => Unit)] = Vector()
    override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask = synchronized:
      val timer = (delay, () => fn)
      timers = timers :+ timer
      () => synchronized { timers = timers.filterNot(_ eq timer) }
    def pending: Vector[Duration] = synchronized(timers.map(_._1))
    def fire(): Unit = synchronized(timers).foreach(_._2())

  /** A service whose ticks are the test's own calls of `sweep`. Each lookup waits for its `onLookup` */
  private class Service(target: RepairTarget, val clock: AtomicLong = AtomicLong(0L),
                        onLookup: ObjectId => Future[Unit] = _ => Future.unit,
                        timers: BackgroundTaskManager = BackgroundTaskManager.NoBackgroundTaskManager,
                        policy: RepairPolicy = RepairPolicy.Default,
                        scan: => Future[ScanResult] = Future.successful(ScanResult.Empty))
    extends RepairService(client, HostId.BootstrapHostId, target, timers, () => clock.get):

    @volatile var lookups: Vector[ObjectId] = Vector()

    def deferrals(sid: StoreId): DeferralState = deferralOf(sid)

    def coolingAt(sid: StoreId): Int = testingOnlySuspects.get(sid).map(_.testingOnlyCooling).getOrElse(0)

    /** Completes once the handling of `n` suspects of the store has ended, with none reported again since. Deletes of
      * their entries may still wait
      */
    def handled(n: Int, sid: StoreId = storeId): Future[Unit] =
      until(s"$n suspects of $sid to be handled")(coolingAt(sid) == n)

    /** `handled`, and no entry delete waits or runs any more: each is queued before its suspect's handling ends */
    def settled(n: Int): Future[Unit] =
      for
        _ <- handled(n)
        _ <- until("the entry deletes")(testingOnlyRepairStates(storeId).errorDeleter.testingOnlyIdle)
      yield ()

    override protected def lookUpSuspect(sid: StoreId, id: ObjectId): Future[Option[(Key, ValueState)]] =
      synchronized { lookups = lookups :+ id }
      onLookup(id).flatMap(_ => super.lookUpSuspect(sid, id))
    override protected def readPolicy(poolId: PoolId): Future[RepairPolicy] = Future.successful(policy)
    override protected def scanStore(sid: StoreId, p: RepairPolicy, control: ScanControl): Future[ScanResult] = scan
    override protected def sweepStore(sid: StoreId, p: RepairPolicy, control: ScanControl): Future[SweepResult] =
      Future.successful(SweepResult.Empty)

  /** Completes once `done` holds, letting other work run meanwhile. The limit only ends a test that would hang */
  private def until(what: String)(done: => Boolean): Future[Unit] =
    val limit = System.nanoTime() + 10.seconds.toNanos
    def check(): Future[Unit] =
      if done then
        Future.unit
      else if System.nanoTime() > limit then
        Future.failed(AssertionError(s"timed out waiting for $what"))
      else
        Future(()).flatMap(_ => check())
    check()

  /** Completes once `n` have begun in all, failing the test if they do not */
  private def begun(held: HeldRepairs, n: Int): Future[Unit] = within(10.seconds, s"the start of $n")(held.begun(n))

  /** Allocates `n` objects */
  private def allocate(n: Int): Future[List[KeyValueObjectPointer]] =
    for
      ptrs <- client.transactUntilSuccessful: tx =>
                given Transaction = tx
                tx.replaySafe("test")
                client.getStoragePool(PoolId.BootstrapPoolId).flatMap: pool =>
                  val allocator = new PoolObjectAllocator(client, pool)
                  (1 to n).foldLeft(Future.successful(List[KeyValueObjectPointer]())): (f, _) =>
                    f.flatMap: ptrs =>
                      allocator.allocateKeyValueObject(Map(Key(Array[Byte](9)) -> Value(Array[Byte](9)))).map(_ :: ptrs)
      _ <- net.waitForTransactionsToComplete()
    yield ptrs

  /** Writes an ErrorTree entry against store 0 for each object, as a finalizer does */
  private def mark(ids: List[ObjectId]): Future[Unit] =
    for
      _ <- client.missedUpdateMarker.mark(ids.map(id =>
             MissedUpdate(storeId, id, Some(ObjectType.KeyValue), Array[Byte](1), HLCTimestamp.Zero)))
      _ <- net.waitForTransactionsToComplete()
    yield ()

  private def objectsWithEntries(n: Int): Future[List[ObjectId]] =
    for
      ptrs <- allocate(n)
      _ <- mark(ptrs.map(_.id))
    yield ptrs.map(_.id)

  private def entryOf(id: ObjectId): Future[Option[(Key, ValueState)]] =
    val key = MissedUpdateMarker.errorKey(storeId, id)
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      value <- pool.errorTree.get(key)
    yield value.map(key -> _)

  private def entryExists(id: ObjectId): Future[Boolean] = entryOf(id).map(_.isDefined)

  /** Round trips, in which work wrongly let go on would have begun */
  private def roundTrips(): Future[Unit] = entryOf(oid(0)).flatMap(_ => entryOf(oid(0))).map(_ => ())

  // ---- Lookups ---------------------------------------------------------------------------------------------------

  test("1,000 reports of one object from several threads cost one lookup, and none more until 10 s after it ends"):
    val held = HeldRepairs()
    val svc = Service(Target(), onLookup = held.hold)
    def report(times: Int): Unit =
      val threads = List.fill(8)(Thread(() => (0 until times / 8).foreach(_ => svc.suspect(storeId, oid(1)))))
      threads.foreach(_.start())
      threads.foreach(_.join())
    report(1000)
    for
      _ <- begun(held, 1)
      _ = svc.clock.set(50_000L)
      _ = report(1000)
      _ = held.endOne()
      _ <- svc.handled(1)
      _ = svc.clock.set(59_999L)
      _ = report(1000)
      _ <- roundTrips()
      before = svc.lookups
      _ = svc.clock.set(60_000L)
      _ = report(1000)
      _ <- begun(held, 2)
      _ = held.endOne()
      _ <- svc.handled(1)
    yield
      before shouldBe Vector(oid(1))
      svc.lookups shouldBe Vector(oid(1), oid(1))

  test("a store looks up one suspect at a time, in the order they were reported"):
    val held = HeldRepairs()
    val svc = Service(Target(), onLookup = held.hold)
    val ids = (0 until 100).toVector.map(oid)
    ids.foreach(svc.suspect(storeId, _))
    for
      _ <- (1 to 100).foldLeft(Future.unit): (f, n) =>
             f.flatMap(_ => begun(held, n)).map(_ => held.endOne())
      _ <- svc.handled(100)
    yield
      held.mostAtOnce shouldBe 1
      svc.lookups shouldBe ids

  test("the lookups of 20 stores run 16 at a time"):
    val held = HeldRepairs()
    val stores = (0 until 20).toList.map(i => StoreId(PoolId.BootstrapPoolId, i.toByte))
    val target = Target()
    target.hosted = stores.toSet
    val svc = Service(target, onLookup = held.hold)
    stores.zipWithIndex.foreach((s, i) => svc.suspect(s, oid(i)))
    for
      _ <- begun(held, 16)
      _ <- roundTrips()
      started = held.started.size
      _ = held.endOne()
      _ <- begun(held, 17)
      _ = held.endAll()
      _ <- begun(held, 20)
      _ = held.endAll()
      _ <- stores.foldLeft(Future.unit)((f, s) => f.flatMap(_ => svc.handled(1, s)))
    yield
      started shouldBe 16
      held.mostAtOnce shouldBe 16

  test("a suspect with no entry needs no permit, snapshot or reconcile"):
    val target = Target()
    val svc = Service(target)
    // No permit is left for a repair
    val taken = List.fill(16)(svc.permits.acquire(suspect = false))
    svc.suspect(storeId, oid(1))
    svc.handled(1).map: _ =>
      taken.forall(_.isCompleted) shouldBe true
      svc.lookups shouldBe Vector(oid(1))
      target.snapshots shouldBe empty
      target.reconciles shouldBe empty

  test("a lookup that never answers ends after 15 s, the next then runs, and its late answer is ignored"):
    val timers = ManualTimers()
    val letGo = Promise[Unit]()
    val target = Target()
    for
      ids <- objectsWithEntries(1)
      stuck = ids.head
      svc = Service(target, timers = timers, onLookup = id => if id == stuck then letGo.future else Future.unit)
      _ = svc.cancel()
      _ = svc.suspect(storeId, stuck)
      _ = svc.suspect(storeId, oid(1))
      _ <- until("the lookup")(timers.pending.nonEmpty)
      _ <- roundTrips()
      before = (svc.lookups, timers.pending)
      _ = timers.fire()
      _ <- svc.settled(2)
      _ = letGo.success(())
      _ <- roundTrips()
      kept <- entryExists(stuck)
    yield
      timers.shutdown(2.seconds)
      before shouldBe (Vector(stuck), Vector(15.seconds))
      svc.lookups shouldBe Vector(stuck, oid(1))
      target.reconciles shouldBe empty
      kept shouldBe true

  test("a failed lookup, a throwing one and a malformed entry each end in a cooldown, and the next suspect is handled"):
    val target = Target()
    for
      ids <- objectsWithEntries(1)
      good = ids.head
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- pool.errorTree.set(MissedUpdateMarker.errorKey(storeId, oid(3)), Value(Array[Byte](1)))(using tx)
      _ <- tx.commit()
      svc = Service(target, onLookup = id =>
              if id == oid(1) then Future.failed(RuntimeException("no answer"))
              else if id == oid(2) then throw RuntimeException("threw")
              else Future.unit)
      _ = List(oid(1), oid(2), oid(3), good).foreach(svc.suspect(storeId, _))
      _ <- svc.settled(4)
      malformedKept <- entryExists(oid(3))
      goodKept <- entryExists(good)
    yield
      svc.lookups shouldBe Vector(oid(1), oid(2), oid(3), good)
      malformedKept shouldBe true
      goodKept shouldBe false

  test("a suspect reported just as the last one's handling ends is still handled"):
    // Each is reported once the one before was looked up, so while the drain loop finds nothing left and ends
    val threads = java.util.concurrent.Executors.newFixedThreadPool(2)
    val pool = ExecutionContext.fromExecutorService(threads)
    val rounds = 20_000
    val done = Promise[Int]()
    val looked = AtomicInteger(0)
    lazy val suspects: SuspectRepairs =
      SuspectRepairs(storeId, SuspectSet(() => 0L, max = rounds), RepairPermits(() => 16), ManualDeadlines(),
        stopped = () => false,
        lookUp = _ =>
          val n = looked.incrementAndGet()
          if n < rounds then pool.execute(() => suspects.report(oid(n))) else done.success(n)
          Future.successful(None),
        repair = (_, _) => Future.successful(false))(using pool)
    suspects.report(oid(0))
    within(10.seconds, "the handling of every suspect")(done.future)
      .map(_ shouldBe rounds)
      .andThen(_ => threads.shutdown())

  // ---- Repairs ---------------------------------------------------------------------------------------------------

  test("a suspect's entry is repaired and deleted without a tick"):
    val target = Target()
    val svc = Service(target)
    for
      ids <- objectsWithEntries(2)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
      otherKept <- entryExists(ids(1))
    yield
      withClue("it asks the store to wait for the object to settle from its first pass: "):
        target.reconciles shouldBe Vector(ids.head -> true)
      kept shouldBe false
      otherKept shouldBe true

  test("a suspect is repaired while every scan slot is held"):
    val target = Target()
    target.hosted = (0 until 6).map(i => StoreId(PoolId.BootstrapPoolId, i.toByte)).toSet
    val scanning = AtomicInteger(0)
    val letGo = Promise[ScanResult]()
    val svc = Service(target, scan = { scanning.incrementAndGet(); letGo.future })
    for
      ids <- objectsWithEntries(1)
      _ <- svc.sweep()
      _ = svc.clock.set(60_000L)
      tick = svc.sweep()
      _ <- until("4 scans")(scanning.get == 4)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
      stillHeld = scanning.get
      _ = letGo.success(ScanResult.Empty)
      _ <- tick
    yield
      kept shouldBe false
      stillHeld shouldBe 4

  test("8 slow suspect repairs hold up no lookups, and suspects take no more than half of the permits"):
    val held = HeldRepairs()
    val svc = Service(Target((id, _) => held.hold(id).map(_ => complete)))
    for
      ids <- objectsWithEntries(10)
      _ = ids.foreach(svc.suspect(storeId, _))
      _ = svc.suspect(storeId, oid(1))
      _ <- begun(held, 8)
      _ <- until("the lookups")(svc.lookups.size == 11)
      _ <- svc.settled(1)
      _ <- roundTrips()
      started = held.started.size
      _ = held.endAll()
      _ <- begun(held, 10)
      _ = held.endAll()
      _ <- svc.settled(11)
      left <- Future.sequence(ids.map(entryExists))
    yield
      started shouldBe 8
      held.mostAtOnce shouldBe 8
      left should not contain true

  /** Occupies the store's ErrorTree deleter until the result is completed: the deletes queued meanwhile wait */
  private def holdDeletes(svc: Service): Promise[Unit] =
    val held = Promise[Unit]()
    svc.deferrals(storeId)
    svc.testingOnlyRepairStates(storeId).errorDeleter.delete(Key(Array[Byte](0)), ObjectRevision.Null,
      () => Future.successful(true), _ => held.future, (_, _) => Future.unit, _ => Future.successful(Map()))
    held

  test("a suspect is looked up again after its cooldown though its entry's delete never settles"):
    val target = Target()
    val svc = Service(target)
    holdDeletes(svc)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.handled(1)
      _ = svc.clock.set(9_999L)
      _ = svc.suspect(storeId, ids.head)
      _ <- roundTrips()
      early = svc.lookups.size
      _ = svc.clock.set(10_000L)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the second repair")(target.reconciles.size == 2)
      _ <- svc.handled(1)
      kept <- entryExists(ids.head)
    yield
      early shouldBe 1
      svc.lookups shouldBe Vector(ids.head, ids.head)
      kept shouldBe true

  test("a waiting delete of a suspect's entry leaves the entry once a newer mark has rewritten it"):
    val svc = Service(Target())
    val deletes = holdDeletes(svc)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.handled(1)
      _ <- mark(ids)
      _ = deletes.success(())
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
      _ = svc.clock.set(10_000L)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the second lookup")(svc.lookups.size == 2)
      _ <- svc.settled(1)
      keptAfter <- entryExists(ids.head)
    yield
      kept shouldBe true
      keptAfter shouldBe false

  test("a second repair, of the rewritten entry, replaces the waiting delete of the first"):
    val target = Target()
    val svc = Service(target)
    val deletes = holdDeletes(svc)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.handled(1)
      _ <- mark(ids)
      _ = svc.clock.set(10_000L)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the second repair")(target.reconciles.size == 2)
      _ <- svc.handled(1)
      before <- entryExists(ids.head)
      _ = deletes.success(())
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
    yield
      before shouldBe true
      kept shouldBe false

  test("a suspect's handling lasts until its repair has ended"):
    val held = HeldRepairs()
    val svc = Service(Target((id, _) => held.hold(id).map(_ => complete)))
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- begun(held, 1)
      _ = svc.clock.set(100_000L)
      _ = svc.suspect(storeId, ids.head)
      cooling = svc.coolingAt(storeId)
      _ = held.endOne()
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
      _ = svc.clock.set(109_999L)
      _ = svc.suspect(storeId, ids.head)
      _ <- roundTrips()
      lookups = svc.lookups.size
      _ = svc.clock.set(110_000L)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the next lookup")(svc.lookups.size == 2)
    yield
      cooling shouldBe 0
      kept shouldBe false
      lookups shouldBe 1

  test("a claimed suspect goes to its cooldown without a repair"):
    val target = Target()
    val svc = Service(target)
    for
      ids <- objectsWithEntries(1)
      _ = svc.deferrals(storeId)
      claim = svc.testingOnlyRepairStates(storeId).claims.tryClaim(ids.head).get
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
      _ = claim.release()
      _ = svc.clock.set(10_000L)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the entry's repair")(target.reconciles.size == 1)
      _ <- svc.settled(1)
      keptAfter <- entryExists(ids.head)
    yield
      kept shouldBe true
      keptAfter shouldBe false

  test("a suspect whose copy is busy until it settles completes in its first pass"):
    val target = Target((_, snapshot) => Future.successful(complete.copy(stale = !snapshot.awaitSettle)))
    val svc = Service(target)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
    yield
      target.reconciles shouldBe Vector(ids.head -> true)
      kept shouldBe false

  test("a suspect's entry the store may still join is reconciled now and kept"):
    val target = Target()
    target.mayJoin = true
    val svc = Service(target)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- svc.settled(1)
      kept <- entryExists(ids.head)
    yield
      target.reconciles.map(_._1) shouldBe Vector(ids.head)
      kept shouldBe true

  test("a suspect deleted elsewhere is dropped from the store, once its entry is old enough by the cached policy"):
    val target = Target()
    val svc = Service(target, policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration.Zero))
    for
      _ <- mark(List(oid(1)))
      _ = svc.suspect(storeId, oid(1))
      _ <- svc.settled(1)
      tooYoung = target.deletions
      _ <- svc.sweep()
      _ = svc.clock.set(60_000L)
      // Reads the policy, as the store is due
      _ <- svc.sweep()
      _ = svc.suspect(storeId, oid(1))
      _ <- until("the deletion")(target.deletions.nonEmpty)
      _ <- svc.settled(1)
      kept <- entryExists(oid(1))
    yield
      tooYoung shouldBe empty
      target.deletions shouldBe Vector(oid(1))
      target.reconciles shouldBe empty
      kept shouldBe false

  // ---- Stores that come and go -----------------------------------------------------------------------------------

  test("a report for a store that is not repairable is ignored, and one never throws"):
    val target = Target()
    val svc = Service(target)
    svc.suspect(StoreId(PoolId.BootstrapPoolId, 9), oid(1))
    val failing = Service(new Target():
      override def isRepairable(sid: StoreId): Boolean = throw RuntimeException("x"))
    failing.suspect(storeId, oid(1))
    roundTrips().map: _ =>
      svc.lookups shouldBe empty
      svc.testingOnlySuspects shouldBe empty
      svc.testingOnlyRepairStates shouldBe empty

  test("a report never waits for the service's monitor"):
    val svc = Service(Target())
    val reporting = Thread(() => svc.suspect(storeId, oid(1)))
    // The first report also creates the store's state
    svc.synchronized:
      reporting.start()
      reporting.join(10_000)
      reporting.isAlive shouldBe false
    svc.handled(1).map(_ => svc.lookups shouldBe Vector(oid(1)))

  /** The store leaves, a tick notices, and it returns */
  private def leaveAndReturn(svc: Service, target: Target): Future[Unit] =
    target.hosted = Set()
    svc.sweep().map(_ => target.hosted = Set(storeId))

  test("a suspect waiting for a permit while its store leaves and returns is not repaired, and frees what it took"):
    val target = Target()
    val svc = Service(target)
    val taken = List.fill(16)(svc.permits.acquire(suspect = false))
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- until("the wait for a permit")(svc.permits.testingOnlyWaiting == 1)
      old = svc.testingOnlySuspects(storeId)
      state = svc.testingOnlyRepairStates(storeId)
      _ <- leaveAndReturn(svc, target)
      held <- Future.sequence(taken)
      _ = held.foreach(_.release())
      _ <- until("the old work")(old.testingOnlyCooling == 1)
      kept <- entryExists(ids.head)
    yield
      target.snapshots shouldBe empty
      target.reconciles shouldBe empty
      kept shouldBe true
      List.fill(16)(svc.permits.acquire(suspect = false)).forall(_.isCompleted) shouldBe true
      state.claims.tryClaim(ids.head) should not be empty

  test("a suspect under repair while its store leaves and returns keeps its entry"):
    val held = HeldRepairs()
    val target = Target((id, _) => held.hold(id).map(_ => complete))
    val svc = Service(target)
    for
      ids <- objectsWithEntries(1)
      _ = svc.suspect(storeId, ids.head)
      _ <- begun(held, 1)
      old = svc.testingOnlySuspects(storeId)
      deleter = svc.testingOnlyRepairStates(storeId).errorDeleter
      _ <- leaveAndReturn(svc, target)
      _ = held.endOne()
      _ <- until("the old work")(old.testingOnlyCooling == 1 && deleter.testingOnlyIdle)
      kept <- entryExists(ids.head)
    yield
      kept shouldBe true

  test("a store that leaves drops its suspects, and their work under way brings no state back"):
    val target = Target()
    val lookup, letGo = Promise[Unit]()
    for
      ids <- objectsWithEntries(3)
      svc = Service(target, onLookup = id =>
              if id == ids.head then { lookup.trySuccess(()); letGo.future } else Future.unit)
      _ = ids.take(2).foreach(svc.suspect(storeId, _))
      _ <- lookup.future
      old = svc.testingOnlySuspects(storeId)
      _ = target.hosted = Set()
      _ <- svc.sweep()
      afterLeaving = (svc.testingOnlySuspects, svc.testingOnlyRepairStates)
      _ = letGo.success(())
      _ <- until("the old work")(old.testingOnlyCooling == 2)
      afterOldWork = (svc.testingOnlySuspects, svc.testingOnlyRepairStates)
    yield
      afterLeaving shouldBe (Map(), Map())
      afterOldWork shouldBe (Map(), Map())
      svc.lookups shouldBe Vector(ids.head)
      target.reconciles shouldBe empty

  test("a store that leaves and returns starts afresh while its old suspects' work still runs"):
    val target = Target()
    val lookup, letGo = Promise[Unit]()
    for
      ids <- objectsWithEntries(2)
      svc = Service(target, onLookup = id =>
              if id == ids.head then { lookup.trySuccess(()); letGo.future } else Future.unit)
      _ = ids.foreach(svc.suspect(storeId, _))
      _ <- lookup.future
      old = svc.testingOnlySuspects(storeId)
      _ = target.hosted = Set()
      _ <- svc.sweep()
      _ = target.hosted = Set(storeId)
      _ = svc.suspect(storeId, ids(1))
      _ <- svc.settled(1)
      _ = letGo.success(())
      _ <- until("the old work")(old.testingOnlyCooling == 2)
      firstKept <- entryExists(ids.head)
    yield
      svc.testingOnlySuspects(storeId) should not be theSameInstanceAs (old)
      withClue("the entry the old lookup found is not repaired, and the old suspect after it is not looked up: "):
        svc.lookups shouldBe Vector(ids.head, ids(1))
        target.reconciles.map(_._1) shouldBe Vector(ids(1))
        firstKept shouldBe true

  // ---- StoreRepairer.repairSuspect -------------------------------------------------------------------------------

  private def repair(repairer: StoreRepairer, id: ObjectId, deferral: DeferralState = DeferralState(),
                     state: StoreRepairState = StoreRepairState(RepairDeadlines(client))): Future[Boolean] =
    for
      entry <- repairer.lookupEntry(storeId, id)
      (key, value) = entry.get
      deleted <- repairer.repairSuspect(storeId, key, value, RepairPolicy.Default, deferral, state,
                                        stopped = () => false).flatten
    yield deleted

  test("the log names a suspect by its object, and a malformed entry by its key"):
    val lines = java.util.concurrent.ConcurrentLinkedQueue[String]()
    val handler = new scribe.handler.LogHandler:
      def log(record: scribe.LogRecord): Unit =
        if record.level == scribe.Level.Info then lines.add(record.logOutput.plainText)
    val repairer = StoreRepairer(client, Target())
    val badKey = Key(Array[Byte](0, 1, 2, 3))
    LogCapture.duringFuture(classOf[StoreRepairer].getName, handler):
      for
        ids <- objectsWithEntries(1)
        entry <- repairer.lookupEntry(storeId, ids.head)
        _ <- repair(repairer, ids.head)
        malformed <- repairer.repairSuspect(storeId, badKey, entry.get._2, RepairPolicy.Default, DeferralState(),
                       StoreRepairState(RepairDeadlines(client)), stopped = () => false).flatten.failed
      yield
        malformed shouldBe a [java.nio.BufferUnderflowException]
        def logged(what: String) = lines.toArray(Array[String]()).count(l => l.contains("suspect") && l.contains(what))
        logged(ids.head.uuid.toString) shouldBe 1
        logged(badKey.toString) shouldBe 1

  test("a store whose pool records it on another device repairs no suspect"):
    val target = Target()
    target.device = StorageDeviceId(new UUID(6, 6))
    for
      ids <- objectsWithEntries(1)
      deleted <- repair(StoreRepairer(client, target, Some(HostId.BootstrapHostId)), ids.head)
      kept <- entryExists(ids.head)
    yield
      deleted shouldBe false
      kept shouldBe true
      target.snapshots shouldBe empty

  test("a suspect's entry is kept if the pool moves its store elsewhere during the repair"):
    def moveStore(): Future[Unit] = client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolPointer(storeId.poolId)
        kvos <- client.read(ptr)
      yield
        val cfg = StoragePoolState(kvos)
        cfg.stores(storeId.poolIndex) =
          StoragePoolState.StoreEntry(HostId(new UUID(5, 5)), StorageDeviceId.BootstrapStorageDeviceId)
        val revision = kvos.contents(StoragePoolState.ConfigKey).revision
        tx.update(ptr, None, None, List(KeyValueUpdate.KeyRevision(StoragePoolState.ConfigKey, revision)),
          List(Insert(StoragePoolState.ConfigKey, cfg.encode())))
    val target = Target((_, _) => moveStore().map(_ => complete))
    val repairer = StoreRepairer(client, target, Some(HostId.BootstrapHostId), ownershipRecheck = Duration.Zero)
    for
      ids <- objectsWithEntries(1)
      deleted <- repair(repairer, ids.head)
      kept <- entryExists(ids.head)
    yield
      target.reconciles.size shouldBe 1
      deleted shouldBe false
      kept shouldBe true

  test("a suspect's repair given up at its deadline frees its permit and claim and keeps its entry"):
    val begun = Promise[Unit]()
    val target = Target((_, _) => { begun.success(()); Promise[ReconcileResult]().future })
    val deadlines = ManualDeadlines()
    val permits = RepairPermits(() => 1)
    val state = StoreRepairState(deadlines)
    val repairer = StoreRepairer(client, target, permits = permits, deadlines = Some(deadlines))
    for
      ids <- objectsWithEntries(1)
      repairing = repair(repairer, ids.head, state = state)
      _ <- begun.future
      heldPermit = permits.acquire(suspect = false)
      waited = !heldPermit.isCompleted
      _ = deadlines.expire()
      deleted <- repairing
      kept <- entryExists(ids.head)
    yield
      waited shouldBe true
      deleted shouldBe false
      kept shouldBe true
      heldPermit.isCompleted shouldBe true
      state.claims.tryClaim(ids.head) should not be empty
      deadlines.limits.distinct shouldBe List(StoreRepairer.RepairDeadline)

  test("a suspect's incomplete pass counts in its entry's deferral record, which the scan's lap then keeps"):
    val target = Target((_, _) => Future.successful(complete.copy(stale = true)))
    val deferral = DeferralState()
    val state = StoreRepairState(RepairDeadlines(client))
    for
      ids <- objectsWithEntries(1)
      deleted <- repair(StoreRepairer(client, target), ids.head, deferral, state)
      kept <- entryExists(ids.head)
      entryKey = StoreRepairer.errorDeferralKey(MissedUpdateMarker.errorKey(storeId, ids.head))
    yield
      deleted shouldBe false
      kept shouldBe true
      deferral.staleCount(entryKey) shouldBe 1
      deferral.endLap(StoreRepairer.ErrorTreeDeferrals)
      deferral.staleCount(entryKey) shouldBe 1

  test("a suspect whose object is claimed keeps its entry's deferral record through the lap it was seen in"):
    val deferral = DeferralState()
    val state = StoreRepairState(RepairDeadlines(client))
    for
      ids <- objectsWithEntries(1)
      entryKey = StoreRepairer.errorDeferralKey(MissedUpdateMarker.errorKey(storeId, ids.head))
      _ = deferral.recordStale(entryKey, complete.copy(stale = true))
      _ = deferral.endLap(StoreRepairer.ErrorTreeDeferrals)
      _ = state.claims.tryClaim(ids.head) should not be empty
      deleted <- repair(StoreRepairer(client, Target()), ids.head, deferral, state)
    yield
      deleted shouldBe false
      deferral.endLap(StoreRepairer.ErrorTreeDeferrals)
      deferral.staleCount(entryKey) shouldBe 1
      deferral.endLap(StoreRepairer.ErrorTreeDeferrals)
      deferral.staleCount(entryKey) shouldBe 0

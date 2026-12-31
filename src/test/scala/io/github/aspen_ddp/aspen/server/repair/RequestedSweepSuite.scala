package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.{LogCapture, TestNetwork}
import io.github.aspen_ddp.aspen.client.ObjectState as ClientObjectState
import io.github.aspen_ddp.aspen.client.internal.network.Messenger
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{ClientRequest, HostMessage, TxMessage}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.rebalancing.TransferSafety
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scribe.{LogRecord, Level}
import scribe.handler.LogHandler

import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Everything runs on the test's thread: the futures' callbacks where they complete, the timers in `advance` */
class RequestedSweepSuite extends AnyFunSuite with Matchers:

  private given ExecutionContext = ExecutionContext.parasitic

  private val store = StoreId(PoolId(UUID(5, 5)), 0)
  private val other = StoreId(PoolId(UUID(6, 6)), 1)
  private val bootstrapStore = StoreId(PoolId.BootstrapPoolId, 0)

  private object SilentMessenger extends Messenger:
    def sendHostMessage(msg: HostMessage): Unit = ()
    def sendClientRequest(msg: ClientRequest): Unit = ()
    def sendTransactionMessage(msg: TxMessage): Unit = ()
    def sendTransactionMessages(msg: List[TxMessage]): Unit = ()
    def dropCacheForStore(storeId: StoreId): Unit = ()

  private class Target extends RepairTarget:
    var instances: Map[StoreId, AnyRef] = List(store, other, bootstrapStore).map(_ -> new Object).toMap
    var unrepairable: Set[StoreId] = Set()
    var awaiting: Set[StoreId] = Set()
    /** Fails the next question whether a store is repairable */
    var failNext = false

    def reload(storeId: StoreId): Unit = instances += storeId -> new Object

    def repairableStoreIds: List[StoreId] = instances.keys.filter(isRepairable).toList
    def isRepairable(storeId: StoreId): Boolean =
      if failNext then
        failNext = false
        throw RuntimeException("no answer")
      instances.contains(storeId) && !unrepairable(storeId)
    override def loadedInstance(storeId: StoreId): Option[AnyRef] = instances.get(storeId)
    override def awaitsGrowthScan(storeId: StoreId): Boolean = awaiting(storeId)
    def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
    def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit = fail("no repair is made")
    def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState, p: Promise[ReconcileResult]): Unit =
      fail("no repair is made")
    def repairDelete(sid: StoreId, oid: ObjectId, sp: Array[Byte], completion: Promise[Unit]): Unit =
      fail("no repair is made")

  /** One part of a sweep, begun at `at` */
  private case class Part(storeId: StoreId, progress: SweepProgress, control: ScanControl, at: Long)

  private class Fixture(var limit: Int = 4):
    val tasks = ClockedTasks()
    val target = Target()

    var scans: Vector[StoreId] = Vector()
    var parts: Vector[Part] = Vector()
    var treeSweeps: Vector[StoreId] = Vector()
    var onScan: StoreId => Future[ScanResult] = _ => Future.successful(ScanResult.Empty)
    var onPart: Part => Future[Boolean] = _ => Future.successful(true)
    var onTreeSweep: () => Future[SweepResult] = () => Future.successful(SweepResult.Empty)
    var owned = true

    private val client =
      TestNetwork.TClient(ExecutionContext.parasitic, SilentMessenger, Radicle.pointer, Replication(3, 2))

    val svc: RepairService = new RepairService(client, HostId(UUID(1, 1)), target, tasks, () => tasks.now):
      override protected def scanStore(sid: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
        scans = scans :+ sid
        onScan(sid)
      override protected def sweepPart(sid: StoreId, policy: RepairPolicy, progress: SweepProgress,
                                       control: ScanControl): Future[Boolean] =
        val part = Part(sid, progress, control, tasks.now)
        parts = parts :+ part
        onPart(part)
      override protected def sweepStore(sid: StoreId, policy: RepairPolicy, control: ScanControl): Future[SweepResult] =
        treeSweeps = treeSweeps :+ sid
        onTreeSweep()
      override protected def ownedHere(sid: StoreId): Future[Boolean] = Future.successful(owned)
      override protected def readPolicy(poolId: PoolId): Future[RepairPolicy] = Future.successful(RepairPolicy.Default)
      override protected def readLimits(): Future[HostRepairLimits] =
        Future.successful(HostRepairLimits(maxConcurrentStoreScans = limit))

    // The limit is known from the first tick on, which also admits the stores. Their scans come due within 30 s
    tick()

    def tick(): Unit = svc.sweep().value.foreach(_.get)
    def ask(sid: StoreId = store): Boolean = svc.isSwept(sid)
    def partsOf(sid: StoreId): Vector[Part] = parts.filter(_.storeId == sid)

    /** Asks, and lets the sweep complete */
    def sweep(sid: StoreId = store): Unit =
      ask(sid) shouldBe false
      tasks.advance(30.seconds)
      ask(sid) shouldBe true

  /** Ends both walks */
  private def walkAll(progress: SweepProgress): Unit = RepairTree.values.foreach(progress.finished)

  private class Lines(level: Level) extends LogHandler:
    var lines: Vector[String] = Vector()
    override def log(record: LogRecord): Unit = synchronized:
      if record.level == level then lines = lines :+ record.messages.map(_.logOutput.plainText).mkString

  private val sweepLogger = classOf[RequestedSweeps].getName

  /** Has every part leave the ErrorTree entry of `id` unrepaired, with both walks finished */
  private def neverRepaired(f: Fixture, id: ObjectId): Unit =
    f.onPart = part =>
      walkAll(part.progress)
      part.progress.record(RepairTree.Error, Key(store.poolIndex +: id.toBytes), EntryVerdict.Unrepaired)
      Future.successful(false)

  // ---- The request and its answer --------------------------------------------------------------------------------

  test("the wait before a sweep is the one a pool change needs to settle"):
    RepairService.SweptFor shouldBe 2.minutes
    TransferSafety.SettleAfterPoolChange shouldBe 30.seconds

  test("the first ask scans at once and sweeps 30 s later. Then the store is swept"):
    val f = Fixture()
    f.ask() shouldBe false
    f.scans shouldBe Vector(store)
    f.tasks.advance(29_900.millis)
    f.parts shouldBe empty
    f.ask() shouldBe false
    f.tasks.advance(100.millis)
    f.parts.size shouldBe 1
    f.ask() shouldBe true

  test("a timer that fires early starts no sweep"):
    val f = Fixture()
    f.ask()
    f.tasks.advance(29_900.millis)
    f.tasks.fireEarly()
    f.parts shouldBe empty
    f.tasks.advance(100.millis)
    f.parts.size shouldBe 1

  test("a completed sweep counts for 2 minutes. Then a new request begins, with a sweep of its own"):
    val f = Fixture()
    f.sweep()
    f.tasks.advance(2.minutes)
    f.ask() shouldBe true
    f.parts.size shouldBe 1
    f.tasks.advance(1.milli)
    f.ask() shouldBe false
    f.scans.size shouldBe 2
    f.tasks.advance(29_999.millis)
    f.parts.size shouldBe 1
    f.tasks.advance(1.milli)
    f.ask() shouldBe true
    f.parts.map(_.progress).distinct.size shouldBe 2

  test("asks during a request join it"):
    val f = Fixture()
    f.ask()
    f.tasks.advance(10.seconds)
    f.ask()
    f.tasks.advance(10.seconds)
    f.ask()
    f.tasks.advance(10.seconds)
    f.parts.size shouldBe 1
    f.tasks.advance(40.seconds)
    f.parts.size shouldBe 1
    f.scans.size shouldBe 1

  test("a store not repairable, or not loaded, is not swept, and nothing is started for it"):
    val f = Fixture()
    val before = f.tasks.pending
    f.target.unrepairable = Set(store)
    f.ask() shouldBe false
    f.ask(StoreId(store.poolId, 7)) shouldBe false
    f.tasks.pending shouldBe before
    f.scans shouldBe empty

  // ---- Reloads --------------------------------------------------------------------------------------------------

  test("a store loaded again before its sweep needs a new request"):
    val f = Fixture()
    f.ask()
    f.tasks.advance(20.seconds)
    f.target.reload(store)
    f.tasks.advance(5.seconds)
    f.ask() shouldBe false
    f.tasks.advance(29_999.millis)
    f.parts shouldBe empty
    f.tasks.advance(1.milli)
    f.ask() shouldBe true

  test("a store loaded again before its sweep, and not asked about, is not swept"):
    val f = Fixture()
    f.ask()
    f.target.reload(store)
    f.tasks.advance(100.seconds)
    f.parts shouldBe empty

  test("a store loaded again during its sweep is not swept by it"):
    val f = Fixture()
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask()
    f.tasks.advance(30.seconds)
    f.parts.size shouldBe 1
    f.target.reload(store)
    end.success(true)
    f.onPart = _ => Future.successful(true)
    f.ask() shouldBe false
    f.tasks.advance(29_999.millis)
    f.parts.size shouldBe 1
    f.tasks.advance(1.milli)
    f.ask() shouldBe true
    f.parts.map(_.progress).distinct.size shouldBe 2

  test("a store loaded again after its sweep needs a new request"):
    val f = Fixture()
    f.sweep()
    f.target.reload(store)
    f.ask() shouldBe false
    f.scans.size shouldBe 2
    f.tasks.advance(30.seconds)
    f.ask() shouldBe true

  test("the sweep of a store's new instance waits until a part for the old one has ended"):
    val f = Fixture()
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask()
    f.tasks.advance(30.seconds)
    f.target.reload(store)
    f.ask()
    f.tasks.advance(31.seconds)
    f.parts.size shouldBe 1
    f.onPart = _ => Future.successful(true)
    end.success(true)
    f.ask() shouldBe false
    f.tasks.advance(5.seconds)
    f.parts.size shouldBe 2
    f.ask() shouldBe true

  test("the instances of stores that left are not kept"):
    val f = Fixture()
    f.sweep()
    f.ask(other)
    f.svc.testingOnlyRequestedSweeps shouldBe Set(store, other)
    f.target.instances = Map()
    f.tick()
    f.svc.testingOnlyRequestedSweeps shouldBe empty

  // ---- A sweep in parts -----------------------------------------------------------------------------------------

  test("with only retries left the next part follows after 1 s, and a warning a minute names what is not repaired"):
    val f = Fixture()
    val object1 = ObjectId(UUID(7, 7))
    neverRepaired(f, object1)
    val warnings = Lines(Level.Warn)
    LogCapture.during(sweepLogger, warnings):
      f.ask()
      f.tasks.advance(30.seconds)
      f.parts.size shouldBe 1
      f.tasks.advance(999.millis)
      f.parts.size shouldBe 1
      f.tasks.advance(1.milli)
      f.parts.size shouldBe 2
      f.tasks.advance(58.seconds)
      def ours = warnings.lines.filter(_.contains(object1.toString))
      ours shouldBe empty
      f.tasks.advance(1.second)
      ours.size shouldBe 1
      ours.head should include (store.toString)
      f.tasks.advance(59.seconds)
      ours.size shouldBe 1
      f.tasks.advance(1.second)
      ours.size shouldBe 2
    f.parts.map(_.progress).distinct.size shouldBe 1
    f.ask() shouldBe false
    f.onPart = _ => Future.successful(true)
    f.tasks.advance(1.second)
    f.ask() shouldBe true

  test("only a part's own result completes a sweep, whatever its progress says"):
    val f = Fixture()
    f.onPart = part =>
      walkAll(part.progress)
      Future.successful(false)
    f.ask()
    f.tasks.advance(30.seconds)
    f.parts.head.progress.complete shouldBe true
    f.ask() shouldBe false

  test("after a part that failed, or stopped short, the next follows after 5 s"):
    for end <- List(Future.failed(RuntimeException("no tree")), Future.successful(false)) do
      val f = Fixture()
      f.onPart = _ => end
      f.ask()
      f.tasks.advance(34_999.millis)
      f.parts.size shouldBe 1
      f.tasks.advance(1.milli)
      f.parts.size shouldBe 2
      f.parts.map(_.progress).distinct.size shouldBe 1

  test("a part is cut off at its deadline, and the next follows at once. What the first then says does not count"):
    val f = Fixture()
    val first = Promise[Boolean]()
    f.onPart = _ => first.future
    f.ask()
    f.tasks.advance(30.seconds)
    val second = Promise[Boolean]()
    f.onPart = _ =>
      f.parts.head.control.cancelled shouldBe true
      second.future
    f.tasks.advance(RepairService.ScanDeadline - 1.milli)
    f.parts.size shouldBe 1
    f.parts.head.control.cancelled shouldBe false
    f.tasks.advance(1.milli)
    f.parts.size shouldBe 2
    f.parts.map(_.progress).distinct.size shouldBe 1
    first.success(true)
    f.ask() shouldBe false
    second.success(true)
    f.ask() shouldBe true

  test("a store its pool records elsewhere drops its request"):
    val f = Fixture()
    f.owned = false
    f.onPart = _ => Future.successful(false)
    f.ask()
    f.tasks.advance(30.seconds)
    f.tasks.advance(100.seconds)
    f.parts.size shouldBe 1
    f.svc.testingOnlyRequestedSweeps shouldBe empty

  test("a store that stops being repairable drops its request"):
    val f = Fixture()
    f.onPart = _ => Future.successful(false)
    f.ask()
    f.tasks.advance(30.seconds)
    f.target.unrepairable = Set(store)
    f.tasks.advance(5.seconds)
    f.target.unrepairable = Set()
    f.tasks.advance(100.seconds)
    f.parts.size shouldBe 1

  test("a warning names what the sweep waits for now"):
    val f = Fixture(limit = 1)
    // The other store's part holds the only turn from 30 s on
    f.onPart = part => if part.storeId == other then Promise[Boolean]().future else Future.successful(false)
    val warnings = Lines(Level.Warn)
    LogCapture.during(sweepLogger, warnings):
      f.ask(store)
      f.ask(other)
      f.tasks.advance(90.seconds)
    f.parts.map(_.storeId) shouldBe Vector(store, other)
    // Other suites log here too
    val ours = warnings.lines.filter(_.contains(store.toString))
    ours.size shouldBe 1
    ours.head should include ("its turn")

  test("a question to the host that throws does not end a sweep"):
    val f = Fixture()
    f.ask()
    f.target.failNext = true
    f.tasks.advance(30.seconds)
    f.target.failNext shouldBe false
    f.parts shouldBe empty
    // The next is cut off, and what follows it at once throws
    f.onPart = _ => Promise[Boolean]().future
    f.tasks.advance(5.seconds)
    f.parts.size shouldBe 1
    f.onPart = _ => Future.successful(true)
    f.tasks.advance(RepairService.ScanDeadline - 1.milli)
    f.target.failNext = true
    f.tasks.advance(1.milli)
    f.target.failNext shouldBe false
    f.parts.size shouldBe 1
    f.tasks.advance(5.seconds)
    f.ask() shouldBe true

  // ---- A sweep that took too long -------------------------------------------------------------------------------

  // What the store missed after the walk passed its key is marked behind it
  test("a sweep that completes long after its walk does not count, and another follows at once"):
    val f = Fixture()
    neverRepaired(f, ObjectId(UUID(7, 7)))
    f.ask()
    f.tasks.advance(160.seconds)
    val second = Promise[Boolean]()
    val first = f.parts.head.progress
    f.onPart = part => if part.progress eq first then Future.successful(true) else second.future
    f.tasks.advance(5.seconds)
    f.ask() shouldBe false
    withClue("without another 30 s: ")(f.parts.last.at shouldBe f.parts.head.at + 131_000)
    f.parts.last.progress should not be first
    f.scans.size shouldBe 1
    second.success(true)
    f.ask() shouldBe true

  test("a sweep counts if it completes 2 minutes after its first part began, and not later"):
    RequestedSweeps.MaxSweepAge shouldBe 2.minutes
    for (late, sweeps) <- List(0.millis -> 1, 1.milli -> 2) do
      val f = Fixture()
      f.onPart = _ => Future.successful(false)
      f.ask()
      // Its last part begins 115 s after its first
      f.tasks.advance(144.seconds)
      val end = Promise[Boolean]()
      f.onPart = part => if part.progress eq f.parts.head.progress then end.future else Future.successful(true)
      f.tasks.advance(6.seconds + late)
      end.success(true)
      f.parts.map(_.progress).distinct.size shouldBe sweeps
      f.ask() shouldBe true

  test("a bootstrap store whose tree nodes took too long has nodes and entries swept again"):
    val f = Fixture()
    val clean = SweepResult(nodes = 3, reconciled = 0, incomplete = 0, walkComplete = true)
    f.onTreeSweep = () => Future.successful(clean.copy(incomplete = 1))
    f.ask(bootstrapStore)
    f.tasks.advance(154.seconds)
    f.parts shouldBe empty
    val again = Promise[SweepResult]()
    f.treeSweeps = Vector()
    f.onTreeSweep = () => if f.treeSweeps.size == 1 then Future.successful(clean) else again.future
    f.tasks.advance(1.second)
    f.treeSweeps.size shouldBe 2
    f.parts.size shouldBe 1
    f.ask(bootstrapStore) shouldBe false
    again.success(clean)
    f.parts.size shouldBe 2
    f.parts.map(_.progress).distinct.size shouldBe 2
    f.ask(bootstrapStore) shouldBe true

  test("a sweep that took too long is not repeated once no one asks"):
    val f = Fixture()
    f.onPart = _ => Future.successful(false)
    f.ask()
    f.tasks.advance(294.seconds)
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.tasks.advance(10.seconds)
    val before = f.parts.size
    end.success(true)
    f.parts.size shouldBe before
    f.svc.testingOnlyRequestedSweeps shouldBe empty

  // ---- Requests nobody asks about any more ----------------------------------------------------------------------

  test("a request not asked about for 5 minutes is dropped, with one line. The next ask starts a new one"):
    RequestedSweeps.AbandonedAfter shouldBe 5.minutes
    val f = Fixture()
    // Its own, as other suites log here too
    val id = ObjectId(UUID.randomUUID())
    neverRepaired(f, id)
    val warnings = Lines(Level.Warn)
    val infos = Lines(Level.Info)
    LogCapture.during(sweepLogger, warnings):
      LogCapture.during(sweepLogger, infos):
        def warned = warnings.lines.count(_.contains(id.toString))
        def dropped = infos.lines.filter(_.contains(id.toString))
        f.ask()
        f.tasks.advance(299.seconds)
        val before = f.parts.size
        before should be > 200
        warned shouldBe 4
        dropped shouldBe empty
        f.tasks.advance(1.second)
        f.parts.size shouldBe before
        f.svc.testingOnlyRequestedSweeps shouldBe empty
        dropped.size shouldBe 1
        dropped.head should include (store.toString)
        f.tasks.advance(10.minutes)
        f.parts.size shouldBe before
        warned shouldBe 4
        dropped.size shouldBe 1
        f.tasks.pending shouldBe empty

        f.onPart = _ => Future.successful(true)
        f.ask() shouldBe false
        f.tasks.advance(29_999.millis)
        f.parts.size shouldBe before
        f.tasks.advance(1.milli)
        f.parts.size shouldBe before + 1
        f.parts.last.progress should not be f.parts.head.progress
        f.ask() shouldBe true

  test("a request asked about every minute goes on"):
    val f = Fixture()
    neverRepaired(f, ObjectId(UUID(7, 7)))
    f.ask()
    for _ <- 1 to 12 do
      f.tasks.advance(1.minute)
      f.ask() shouldBe false
    val before = f.parts.size
    f.tasks.advance(1.second)
    f.parts.size shouldBe before + 1
    f.parts.map(_.progress).distinct.size shouldBe 1

  test("a request abandoned before its sweep could start is dropped without a part"):
    val f = Fixture()
    f.target.awaiting = Set(store)
    f.ask()
    f.tasks.advance(5.minutes)
    f.target.awaiting = Set()
    f.tasks.advance(1.minute)
    f.parts shouldBe empty

  test("a request abandoned while it waits for its turn starts no part"):
    val f = Fixture(limit = 1)
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask(other)
    f.ask(store)
    f.tasks.advance(30.seconds)
    // The turn is held without a deadline passing: the clock alone moves on
    f.tasks.skip(5.minutes)
    f.partsOf(store) shouldBe empty
    end.success(true)
    f.partsOf(store) shouldBe empty

  test("a part under way when its request is 5 minutes old goes on, and completes the sweep"):
    val f = Fixture()
    // Its first part, so that the sweep is not too old by the end
    f.target.awaiting = Set(store)
    f.ask()
    f.tasks.advance(294.seconds)
    f.target.awaiting = Set()
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.tasks.advance(1.second)
    val last = f.parts.last
    f.tasks.advance(30.seconds)
    f.parts.last shouldBe last
    last.control.cancelled shouldBe false
    end.success(true)
    f.ask() shouldBe true

  // ---- Beside other work ----------------------------------------------------------------------------------------

  test("a sweep that never completes does not keep another store's from completing, with a limit of one"):
    val f = Fixture(limit = 1)
    f.onPart = part =>
      walkAll(part.progress)
      Future.successful(part.storeId == other)
    f.ask(store)
    f.ask(other)
    f.tasks.advance(31.seconds)
    f.ask(other) shouldBe true
    f.ask(store) shouldBe false

  test("requested sweeps run at most as many parts at once as the host may scan stores, and a raised limit counts"):
    val f = Fixture(limit = 1)
    var ends = Map[StoreId, Promise[Boolean]]()
    f.onPart = part =>
      ends += part.storeId -> Promise[Boolean]()
      ends(part.storeId).future
    f.ask(store)
    f.ask(other)
    f.tasks.advance(30.seconds)
    f.parts.map(_.storeId) shouldBe Vector(store)
    f.limit = 2
    f.tick()
    f.parts.map(_.storeId) shouldBe Vector(store, other)

  test("a request dropped while it waits for its turn gives it back"):
    val f = Fixture(limit = 1)
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask(store)
    f.ask(other)
    f.tasks.advance(30.seconds)
    f.target.reload(other)
    f.onPart = _ => Future.successful(true)
    end.success(true)
    f.partsOf(other) shouldBe empty
    f.ask(other) shouldBe false
    f.tasks.advance(30.seconds)
    f.ask(other) shouldBe true

  test("a turn is given back after a part that fails"):
    val f = Fixture(limit = 1)
    f.onPart = _ => throw RuntimeException("boom")
    f.ask(store)
    f.tasks.advance(30.seconds)
    f.onPart = _ => Future.successful(true)
    f.sweep(other)

  test("a sweep waits for a scan of the store to end"):
    val f = Fixture()
    val end = Promise[ScanResult]()
    f.onScan = _ => end.future
    f.ask()
    f.tasks.advance(34.seconds)
    f.parts shouldBe empty
    end.success(ScanResult.Empty)
    f.parts shouldBe empty
    f.tasks.advance(1.second)
    f.ask() shouldBe true

  test("a request made during a scan starts no other"):
    val f = Fixture()
    val end = Promise[ScanResult]()
    f.onScan = _ => end.future
    f.tasks.advance(30.seconds)
    f.svc.sweep()
    f.scans.count(_ == store) shouldBe 1
    f.ask()
    f.scans.count(_ == store) shouldBe 1

  test("a due periodic scan does not run beside a part, and runs after it"):
    val f = Fixture()
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask()
    f.tasks.advance(30.seconds)
    val due = f.svc.testingOnlyScanStates(store)
    due.nextDue should be <= f.tasks.now
    f.tick()
    f.scans.count(_ == store) shouldBe 1
    f.svc.testingOnlyScanStates(store) shouldBe due
    end.success(true)
    f.tick()
    f.scans.count(_ == store) shouldBe 2
    f.svc.testingOnlyScanStates(store) should not be due

  test("the scan of a request leaves the pacing of the periodic ones alone"):
    val f = Fixture()
    val before = f.svc.testingOnlyScanStates(store)
    f.onScan = _ => Future.successful(ScanResult(seen = 1, repaired = 1, deferred = 0, cutOff = true))
    f.ask()
    f.scans shouldBe Vector(store)
    f.svc.testingOnlyScanStates(store) shouldBe before

  test("a rebuilt store's sweep waits for its inherited-growth scan"):
    val f = Fixture()
    f.target.awaiting = Set(store)
    f.ask()
    f.tasks.advance(60.seconds)
    f.parts shouldBe empty
    f.target.awaiting = Set()
    f.tasks.advance(5.seconds)
    f.ask() shouldBe true

  // ---- The bootstrap pool ---------------------------------------------------------------------------------------

  test("a bootstrap store is not swept until a sweep of its tree nodes leaves none incomplete"):
    val f = Fixture()
    val clean = SweepResult(nodes = 3, reconciled = 1, incomplete = 0, walkComplete = true)
    f.ask(bootstrapStore)
    f.tasks.advance(29_999.millis)
    f.treeSweeps shouldBe empty
    for bad <- List(clean.copy(incomplete = 1), clean.copy(walkComplete = false), clean.copy(owned = false)) do
      f.onTreeSweep = () => Future.successful(bad)
      f.treeSweeps = Vector()
      f.tasks.advance(5.seconds)
      f.treeSweeps.size shouldBe 1
      f.ask(bootstrapStore) shouldBe false
    f.onTreeSweep = () => Future.failed(RuntimeException("unreadable"))
    f.tasks.advance(5.seconds)
    f.ask(bootstrapStore) shouldBe false
    f.onTreeSweep = () => Future.successful(clean)
    f.tasks.advance(5.seconds)
    f.ask(bootstrapStore) shouldBe true
    f.parts.size shouldBe 1

  test("a bootstrap store with clean tree nodes is not swept while its entries are not"):
    val f = Fixture()
    f.onPart = _ => Future.successful(false)
    f.ask(bootstrapStore)
    f.tasks.advance(35.seconds)
    f.treeSweeps.size shouldBe 1
    f.parts.size shouldBe 2
    f.ask(bootstrapStore) shouldBe false

  test("a store of another pool has no tree nodes to sweep"):
    val f = Fixture()
    f.sweep()
    f.treeSweeps shouldBe empty

  // ---- The end of the service -----------------------------------------------------------------------------------

  test("once the service is cancelled nothing new starts"):
    val f = Fixture(limit = 1)
    val end = Promise[Boolean]()
    f.onPart = _ => end.future
    f.ask(store)
    f.ask(other)
    f.tasks.advance(30.seconds)
    f.svc.cancel()
    end.success(true)
    f.ask(store) shouldBe false
    f.ask(other) shouldBe false
    f.tasks.advance(200.seconds)
    f.parts.size shouldBe 1
    f.scans.size shouldBe 2

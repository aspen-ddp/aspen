package io.github.aspen_ddp.aspen

import com.github.benmanes.caffeine.cache.Ticker
import java.util.UUID
import io.github.aspen_ddp.aspen
import io.github.aspen_ddp.aspen.client.internal.BaseAspenClient
import io.github.aspen_ddp.aspen.client.{AspenClient, ClientEndpoint, ExponentialBackoffRetryStrategy, RegisteredTypeFactory, RetryStrategy, Transaction, TransactionStatusCache}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.internal.network.Messenger as ClientMessenger
import io.github.aspen_ddp.aspen.client.internal.read.BaseReadDriver
import io.github.aspen_ddp.aspen.client.ReadDriverClient
import io.github.aspen_ddp.aspen.client.internal.transaction.{ClientOutcome, ClientTransactionDriver,
  MissedUpdateFinalizationAction, MissedUpdateMarker}
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.TransactionData
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.{ClientGossip, ClientId, ClientMessage, ClientRequest, ClientResponse, Gossip,
  HostMessage, HostResponse, Read, ReadResponse, TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectId, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionHorizon, TransactionId}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy, printStack}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, HostState, StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState, StorageDeviceState, StoragePoolState}
import io.github.aspen_ddp.aspen.server.{FinalizationGates, RegisteredTransactionFinalizerFactory, Host, StorageDeviceConfig, transaction}
import io.github.aspen_ddp.aspen.server.host.{HostThreading, JoinCeiling, LockstepThreading}
import io.github.aspen_ddp.aspen.server.crl.{CrashRecoveryLog, CrashRecoveryLogFactory, TransactionRecoveryState}
import io.github.aspen_ddp.aspen.server.network.Messenger as ServerMessenger
import io.github.aspen_ddp.aspen.server.store.{Bootstrap, Frontend, UnackedCommitLookup}
import io.github.aspen_ddp.aspen.server.store.backend.MapBackend
import io.github.aspen_ddp.aspen.server.store.cache.{HostObjectCache, ObjectCache as StoreObjectCache}
import io.github.aspen_ddp.aspen.server.transaction.{SimpleTransactionDriver, TransactionDriver, TransactionFinalizer}
import io.github.aspen_ddp.aspen.common.ida.IDA

import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.language.implicitConversions


object TestNetwork {

  val bootstrapHost = HostState(HostId.BootstrapHostId, "testhost", "localhost", 1234, 1235, 1236, Set())

  class TestCRL extends CrashRecoveryLog {
    override def getFullRecoveryState(storeId: StoreId): List[TransactionRecoveryState] = Nil

    override def save(txid: TransactionId,
                      state: TransactionRecoveryState,
                      completionHandler: () => Unit): Unit = {
      completionHandler()
    }

    override def dropTransactionObjectData(storeId: StoreId, txid: TransactionId): Unit = ()

    override def deleteTransaction(storeId: StoreId, txid: TransactionId): Unit = ()

    override def getAppliedStubs(storeId: StoreId): Map[TransactionId, HLCTimestamp] = Map()

    override def saveAppliedStub(storeId: StoreId, txid: TransactionId, start: HLCTimestamp, completionHandler: () => Unit): Unit =
      completionHandler()

    override def deleteAppliedStub(storeId: StoreId, txid: TransactionId): Unit = ()
  }

  /** A CRL that keeps what it is given in memory, so a store loaded again recovers its transactions and applied stubs
    * from it */
  class RecordingCRL extends CrashRecoveryLog:
    private var states: Map[StoreId, Map[TransactionId, TransactionRecoveryState]] = Map()
    private var stubs: Map[StoreId, Map[TransactionId, HLCTimestamp]] = Map()
    private var saveCounts: Map[(StoreId, TransactionId), Int] = Map()

    /** How many times `storeId` saved `txid`'s state: each one a durable CRL write on a real device */
    def saves(storeId: StoreId, txid: TransactionId): Int = synchronized:
      saveCounts.getOrElse((storeId, txid), 0)

    def getFullRecoveryState(storeId: StoreId): List[TransactionRecoveryState] = synchronized:
      states.getOrElse(storeId, Map()).values.toList

    def save(txid: TransactionId, state: TransactionRecoveryState, completionHandler: () => Unit): Unit =
      synchronized:
        states += state.storeId -> (states.getOrElse(state.storeId, Map()) + (txid -> state))
        saveCounts += (state.storeId, txid) -> (saveCounts.getOrElse((state.storeId, txid), 0) + 1)
      completionHandler()

    def dropTransactionObjectData(storeId: StoreId, txid: TransactionId): Unit = ()

    def deleteTransaction(storeId: StoreId, txid: TransactionId): Unit = synchronized:
      states += storeId -> (states.getOrElse(storeId, Map()) - txid)

    def getAppliedStubs(storeId: StoreId): Map[TransactionId, HLCTimestamp] = synchronized:
      stubs.getOrElse(storeId, Map())

    /** Replaces the transaction's state, as SimpleCRL does */
    def saveAppliedStub(storeId: StoreId, txid: TransactionId, start: HLCTimestamp, completionHandler: () => Unit): Unit =
      synchronized:
        states += storeId -> (states.getOrElse(storeId, Map()) - txid)
        stubs += storeId -> (stubs.getOrElse(storeId, Map()) + (txid -> start))
      completionHandler()

    def deleteAppliedStub(storeId: StoreId, txid: TransactionId): Unit = synchronized:
      stubs += storeId -> (stubs.getOrElse(storeId, Map()) - txid)

    /** Rewrites the state held for `txid` of `storeId`: what a crash between two of its saves leaves */
    def rewrite(storeId: StoreId, txid: TransactionId)(f: TransactionRecoveryState => TransactionRecoveryState): Unit =
      synchronized:
        val held = states.getOrElse(storeId, Map())
        require(held.contains(txid), s"store $storeId holds no state for $txid")
        states += storeId -> (held + (txid -> f(held(txid))))

  /** Tasks run only by runDue, on its caller's thread: timers a lockstep test drives itself */
  class ManualTimers extends BackgroundTaskManager(ExecutionContext.parasitic):
    private final class Task(val due: Long, fn: () => Unit) extends BackgroundTaskManager.ScheduledTask:
      @volatile var cancelled = false
      def cancel(): Unit = cancelled = true
      def run(): Unit = if !cancelled then fn()

    private var tasks: List[Task] = Nil

    override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask = synchronized:
      val t = new Task(System.nanoTime() + delay.toNanos, () => fn)
      tasks = t :: tasks
      t

    override def schedulePeriodic(period: Duration, callNow: Boolean)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
      throw new UnsupportedOperationException("ManualTimers runs one-shot tasks only")

    /** Runs the tasks whose delay has passed */
    def runDue(): Unit = takeDue()()

    /** Takes the tasks whose delay has passed; the function returned runs those not cancelled by then */
    def takeDue(): () => Unit =
      val now = System.nanoTime()
      val due = synchronized:
        val (d, rest) = tasks.partition(_.due <= now)
        tasks = rest
        d.reverse
      () => due.foreach(_.run())

  /** Timers a test fires itself: tasks scheduled with one of `delays`, the very object, run only by `fire`
    * (TClient.heldTimers)
    */
  final class HeldTimers(delays: Duration*):
    private final class Task(val delay: Duration, fn: () => Unit) extends BackgroundTaskManager.ScheduledTask:
      def cancel(): Unit = take(this)
      def run(): Unit = fn()

    private var tasks: List[Task] = Nil

    private def take(t: Task): Unit = synchronized:
      tasks = tasks.filterNot(_ eq t)

    def holds(delay: Duration): Boolean = delays.exists(_ eq delay)

    def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask = synchronized:
      val t = new Task(delay, () => fn)
      tasks = t :: tasks
      t

    /** The delays of the tasks neither cancelled nor fired */
    def armed: List[Duration] = synchronized(tasks.map(_.delay))

    /** Runs the tasks armed with `delay`, if any, on the caller's thread */
    def fire(delay: Duration): Unit =
      val due = synchronized(tasks.filter(_.delay eq delay))
      due.foreach: t =>
        take(t)
        t.run()

  /** What the bootstrap host recovers with. The defaults recover nothing: no CRL state, and store-side drivers that
    * never send (TransactionDriver.noErrorRecoveryFactory)
    *
    * @param heartbeatPeriod the host's, from which its status cache duration follows. Nothing calls the
    *                        heartbeat on its own: TestNetwork.heartbeat does, or driveHeartbeat
    * @param recordCrl the stores' CRL is a RecordingCRL, so restartStore recovers their transactions
    * @param recoveryDrivers drivers of transactions a store is not the designated leader of (recovery drivers) are
    *                        SimpleTransactionDrivers on TestNetwork.driverTimers
    * @param leaderRetransmits with recoveryDrivers, the designated leader's driver is a SimpleTransactionDriver too, as
    *                          a host's is: it sends data-less prepares of its own, which can reach a store before the
    *                          client's prepare does. Otherwise it never sends, and relies on the client's prepares
    * @param missingDataWait how long the stores' Txs wait for a client's prepare (Frontend.missingDataWait)
    * @param parkedReadWait how long the stores' parked re-reads wait for the commit they name (Frontend.parkedReadWait)
    * @param transactionHorizon the hosts' (Host.transactionHorizon), and the client's too: its transactions give up
    *                           with TransactionOutcomeUnknown past it (HorizonClientDriver)
    * @param driveHeartbeat TestNetwork.heartbeat is called this often, on the network's ExecutionContext (a lockstep
    *                       test's own thread), until stopDrivingHeartbeat. A transaction that stalls (an abort's
    *                       Accepts held past acceptCutoff, say) then ends as in production: its client gives up with
    *                       TransactionOutcomeUnknown past the horizon, and store expiry concludes it. Without it,
    *                       nothing ends such a transaction and the test hangs. Off by default: heartbeats also start
    *                       expiry, collision-wait timeouts and the stores' periodic work, which most tests time
    *                       themselves (heartbeat)
    */
  final case class HostOptions(heartbeatPeriod: Duration = Duration(5, SECONDS),
                               recordCrl: Boolean = false,
                               recoveryDrivers: Boolean = false,
                               leaderRetransmits: Boolean = false,
                               wrapUnackedLookup: Option[UnackedCommitLookup => UnackedCommitLookup] = None,
                               missingDataWait: Duration = Frontend.MissingDataWait,
                               parkedReadWait: FiniteDuration = Frontend.ParkedReadWait,
                               transactionHorizon: FiniteDuration = TransactionHorizon.Horizon,
                               /** The client records its transactions' outcomes, as a production client does
                                 * (SimpleAspenClient), so its reads know its own commits. Default: NoCache */
                               clientStatusCache: Boolean = false,
                               /** The client's slow-operation reporting. Off unless a test is about it */
                               clientSlowOps: SlowOpPolicy = SlowOpPolicy.Disabled,
                               /** The hosts' stores' slow-operation reporting (Frontend.slowOps) */
                               hostSlowOps: SlowOpPolicy = SlowOpPolicy.Default,
                               driveHeartbeat: Option[FiniteDuration] = None,
                               /** The CRL of every store the bootstrap host loads, in place of recordCrl's choice:
                                 * a benchmark's on-disk CRLs, say */
                               crl: Option[CrashRecoveryLog] = None,
                               /** The hosts repair the objects their stores' abort votes report
                                 * (Host.Seams.suspectRepairs). Off by default: a test that makes a copy stale expects it,
                                 * and its ErrorTree entry, to stay so until the test repairs it */
                               suspectRepairs: Boolean = false,
                               /** Missed-update marks are written, as in production. False: they are dropped, for a
                                 * host on real threads under a test that waits for its transactions to finish. A store
                                 * thread that lags there really misses updates, those of the ErrorTree's own nodes
                                 * included, and nothing in this network repairs it. Once two stores have each missed a
                                 * different write of one node, no mark that needs both keys gets its votes: the marker
                                 * retries it for good, and the transactions it marks never finalize */
                               recordMissedUpdates: Boolean = true,
                               /** The hosts' wall clock (Host.Seams.wallClockMillis). The client's transactions start by
                                 * the real one all the same (HLCTimestamp.now) */
                               wallClockMillis: () => Long = () => System.currentTimeMillis(),
                               /** The clock by which the client's cached hosts of services expire */
                               clientTicker: Ticker = Ticker.systemTicker())

  /** Opens a fresh no-op CRL for each device, creating the crl directory a real one would, so discovery does not
    * take the device's stores to have lost theirs */
  object TestCRL extends CrashRecoveryLogFactory {
    override def openCRL(devicePath: os.Path, config: StorageDeviceConfig, holdsStores: Boolean): CrashRecoveryLog =
      os.makeDir.all(CrashRecoveryLog.deviceCrlDir(devicePath))
      new TestCRL()

    override def createCRL(devicePath: os.Path, config: StorageDeviceConfig, dir: os.Path): Unit = ()
  }

  class TClient(executionContext: ExecutionContext,
                msngr: ClientMessenger,
                radicle: KeyValueObjectPointer,
                ida: IDA,
                userTypeFactories: List[RegisteredTypeFactory] = Nil,
                txDriverFactory: ClientTransactionDriver.Factory = ClientTransactionDriver.noErrorRecoveryFactory,
                statusCache: TransactionStatusCache = TransactionStatusCache.NoCache,
                slowOps: SlowOpPolicy = SlowOpPolicy.Disabled,
                ticker: Ticker = Ticker.systemTicker())
    extends BaseAspenClient(
      executionContext,
      radicle,
      ClientId(new UUID(0, 1)),
      msngr,
      statusCache,
      BaseReadDriver.noErrorRecoveryReadDriver,
      txDriverFactory,
      userTypeFactories,
      slowOps,
      ticker):

    // Fixed IDA for the bootstrap pool: resolving it per-read would recurse, since the pool states live in it.
    // Other pools are resolved from their state (read through the bootstrap pool), so objects in pools of another
    // IDA, such as a test's metadata pool, can be read. A pool the pools tree does not know (a test's synthetic
    // pointer) keeps the fixed IDA; any other failure surfaces.
    override protected def resolveIda(pointer: ObjectPointer): Future[IDA] =
      if pointer.poolId == PoolId.BootstrapPoolId then
        Future.successful(ida)
      else
        given ExecutionContext = executionContext
        getStoragePool(pointer.poolId).map(_.ida).recover { case _: NoSuchElementException => ida }

    /** Retries creates as the production client does (SimpleAspenClient.runCreate), for tests of a create whose
      * committed attempt the client is told is Unknown */
    @volatile var retryCreates: Boolean = false

    /** Runs after a failed attempt of a `transactUntilSuccessfulWithRecovery` call whose handler chose to retry, and
      * before the retry is scheduled: a test's write between an attempt reported Unknown and its retry's reads */
    @volatile var beforeRetry: Throwable => Future[Unit] = _ => Future.unit

    /** Makes every later retry of a `retryUntilSuccessful` run as soon as it is scheduled, on the client's
      * ExecutionContext, rather than after its real-time backoff: a test that waits on a retry then waits on events,
      * not on time. With no backoff a retry that keeps failing spins, so it is only for tests whose retry succeeds or
      * is gated by beforeRetry */
    @volatile var immediateRetries: Boolean = false

    /** Where missed-update marks wait their errorTimeout (MissedUpdateFinalizationAction.execute), if not on the
      * client's own timer: TestNetwork.marksAfterSteps */
    @volatile var markTimers: Option[ManualTimers] = None

    /** Tasks of the client's own timer that a test fires itself */
    @volatile var heldTimers: Option[HeldTimers] = None

    /** Whether missed-update marks are written (HostOptions.recordMissedUpdates). Set before the first mark */
    @volatile var recordMissedUpdates: Boolean = true

    override private[aspen] lazy val missedUpdateMarker: MissedUpdateMarker =
      if recordMissedUpdates then
        new MissedUpdateMarker(this)
      else
        new MissedUpdateMarker(this):
          override def mark(updates: List[MissedUpdateMarker.MissedUpdate],
                            unacked: List[MissedUpdateMarker.MissedUnackedCommit]): Future[Unit] = Future.unit

    override lazy val backgroundTaskManager: BackgroundTaskManager = new BackgroundTaskManager(executionContext):
      override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
        markTimers match
          // The very object the marker schedules with, so no other use of the timer is taken
          case Some(timers) if delay eq MissedUpdateFinalizationAction.errorTimeout => timers.schedule(delay)(fn)
          case _ => heldTimers match
            case Some(timers) if timers.holds(delay) => timers.schedule(delay)(fn)
            case _ => super.schedule(delay)(fn)

    private object retryTimers extends BackgroundTaskManager(executionContext):
      override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
        if immediateRetries then
          TClient.this.clientContext.execute(() => fn)
          BackgroundTaskManager.ShutdownTask
        else
          backgroundTaskManager.schedule(delay)(fn)

    override val retryStrategy: RetryStrategy = new RetryStrategy:
      private val base = new ExponentialBackoffRetryStrategy(TClient.this, timers = Some(retryTimers))
      def retryUntilSuccessful[T](attempt: => Future[T]): Future[T] = base.retryUntilSuccessful(attempt)
      def retryUntilSuccessful[T](onAttemptFailure: Throwable => Future[Unit])(attempt: => Future[T]): Future[T] =
        given ExecutionContext = executionContext
        base.retryUntilSuccessful(err => onAttemptFailure(err).flatMap(_ => beforeRetry(err)))(attempt)
      def shutdown(): Unit = base.shutdown()

    // Single attempt, no retry: test failures must surface rather than being retried away.
    override protected def runCreate[T](onCommitFailure: Throwable => Future[Unit])(prepare: Transaction => Future[T]): Future[T] =
      if retryCreates then
        given ExecutionContext = executionContext
        transactUntilSuccessfulWithRecovery(onCommitFailure)(prepare)
      else
        transact(prepare)

  /** The TestNetwork client's transaction driver. It sends its prepares once and never retransmits, as
    * ClientTransactionDriver.noErrorRecoveryFactory's does, and gives up with ClientOutcome.Unknown once the client's
    * clock is past the horizon plus MaxStartLead (TransactionHorizon.clientGiveUp), as SimpleClientTransactionDriver
    * does. TestNetwork.heartbeat checks that, on the test's thread, so a lockstep host never sees another thread
    */
  final class HorizonClientDriver(horizon: FiniteDuration,
                                  client: ReadDriverClient,
                                  txd: TransactionDescription,
                                  updateData: Map[StoreId, TransactionData],
                                  commitAsUnknown: TransactionDescription => Boolean = _ => false)
    extends ClientTransactionDriver(client, txd, updateData):

    // A transaction the test asked about commits at the stores, but the client is told Unknown, as when it gives up
    // past the horizon just before the resolution would have reached it (TestNetwork.reportCommitAsUnknown)
    override protected def complete(outcome: ClientOutcome): Unit =
      if outcome == ClientOutcome.Committed && !result.isCompleted && commitAsUnknown(txd) then
        super.complete(ClientOutcome.Unknown)
      else
        super.complete(outcome)

    /** Gives up if past the horizon; whether the driver has completed */
    def checkGiveUp(): Boolean =
      if HLCTimestamp.now.wallTime - txd.startTimestamp.wallTime > TransactionHorizon.clientGiveUp(horizon).toMillis then
        complete(ClientOutcome.Unknown)
      result.isCompleted
}


class TestNetwork(executionContext: ExecutionContext,
                  userTypeFactories: List[RegisteredTypeFactory] = Nil,
                  val ida: IDA = Replication(3, 2),
                  poolMaxSliceSize: Option[Int] = None,
                  storeMaxSliceSize: Option[Long] = None,
                  backendMaxSliceSize: Option[Int] = None,
                  /** The bootstrap host's threading. Only ThreadedHostSuite passes anything but lockstep. */
                  threading: ExecutionContext => HostThreading = new LockstepThreading(_),
                  hostOptions: TestNetwork.HostOptions = TestNetwork.HostOptions()) extends ServerMessenger {
  import TestNetwork._

  /** A new cache on each call. A HostObjectCache must not be shared between Hosts */
  def objectCacheFactory: (StoreId, ExecutionContext) => StoreObjectCache =
    new HostObjectCache(64 * 1024 * 1024).forStore

  /** One store per IDA element. Bootstrap.initialize requires width == stores.length, which
   *  deriving the list from the width satisfies by construction. */
  val stores: List[MapBackend] =
    (0 until ida.width).toList.map(i => new MapBackend(StoreId(Radicle.poolId, i.toByte)))

  // Retained for the suites that reach for individual stores by name. Every IDA used with this
  // harness is at least three wide.
  val store0 = stores(0)
  val store1 = stores(1)
  val store2 = stores(2)

  /** The initial metadata pool's stores, one per IDA element. Bootstrap writes nothing to them. */
  val metadataStores: List[MapBackend] =
    (0 until ida.width).toList.map(i => new MapBackend(StoreId(PoolId.InitialMetadataPoolId, i.toByte)))

  val storeId0 = store0.storeId
  val storeId1 = store1.storeId
  val storeId2 = store2.storeId

  val storageDeviceId = StorageDeviceId.BootstrapStorageDeviceId

  var handleDepth = 0
  var capturedHostMessages: List[HostMessage] = Nil
  /** What the hosts answered to host messages. None of it reaches the client */
  @volatile var capturedHostResponses: List[HostResponse] = Nil
  var capturedGossip: List[Gossip] = Nil
  private var capturedClientGossip: List[ClientGossip] = Nil
  private var capturedClientMessages: List[(ClientEndpoint, ClientMessage)] = Nil

  val bootstrapSD = StorageDeviceState(
    storageDeviceId,
    bootstrapHost.hostId,
    0L,
    0L,
    (stores ++ metadataStores).map(s =>
      s.storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None)).toMap,
    StorageDeviceSetId.BootstrapStorageDeviceSetId
  )

  val radicle: KeyValueObjectPointer = Bootstrap.initialize(
    new UUID(0,0),
    ida,
    bootstrapHost,
    bootstrapSD,
    stores,
    TestTLS.ca,
    poolMaxSliceSize,
    backendMaxSliceSize)

  // Tests that hold a store behind (withStoreBehind) should not wait long for the error tree to be updated
  MissedUpdateFinalizationAction.errorTimeout = Duration(50, MILLISECONDS)

  object FinalizerFactory extends TransactionFinalizer.Factory {
    var client: AspenClient = null

    /** Finalizers that never complete and do nothing, by the store whose driver runs them, as one whose driver's host
      * crashed before it finalized: no UnackedCommits entry, ErrorTree mark or TxFinalized. Checked before `failing`.
      * By store: a driver another holder starts once the stalled one looks idle (which a loaded machine can bring
      * about early) would otherwise hold a stalled finalizer for good; with `failing` its finalizer fails instead, and
      * the driver starts a fresh one after its backoff */
    @volatile var stalled: (StoreId, TransactionDescription) => Boolean = (_, _) => false

    /** Transactions whose finalizers fail at once, as one whose action gave up does: the driver starts a fresh one
      * after its backoff (FinalizerRunner), on driverTimers, which heartbeat runs */
    @volatile var failing: TransactionDescription => Boolean = _ => false

    /** As `failing`, by the store whose driver runs them: one whose host lacks an action's type, say */
    @volatile var failingAt: (StoreId, TransactionDescription) => Boolean = (_, _) => false

    /** One network's gates, as a host's: every finalizer of the network shares their limits */
    val gates = new FinalizationGates(FinalizationGates.DefaultPerType)

    /** The factory of `storeId`'s drivers */
    def forStore(storeId: StoreId): TransactionFinalizer.Factory = (txd, messenger) => create(Some(storeId), txd, messenger)

    /** A driver this network's driver factory did not build names no store, so nothing stalls it */
    def create(txd: TransactionDescription, messenger: ServerMessenger): TransactionFinalizer =
      create(None, txd, messenger)

    private def create(storeId: Option[StoreId], txd: TransactionDescription, messenger: ServerMessenger): TransactionFinalizer =
      if storeId.exists(stalled(_, txd)) then
        new TransactionFinalizer:
          def complete: Future[Unit] = Promise[Unit]().future
          def updateCommitErrors(commitErrors: Map[StoreId, List[ObjectId]], keptForReplay: Set[StoreId]): Unit = ()
          def debugStatus: List[(String, Boolean)] = List("stalled" -> false)
          def cancel(): Unit = ()
      else if failing(txd) || storeId.exists(failingAt(_, txd)) then
        new TransactionFinalizer:
          def complete: Future[Unit] = Future.failed(new Exception("TestNetwork: a failing finalizer"))
          def updateCommitErrors(commitErrors: Map[StoreId, List[ObjectId]], keptForReplay: Set[StoreId]): Unit = ()
          def debugStatus: List[(String, Boolean)] = List("failing" -> false)
          def cancel(): Unit = ()
      else
        val rfa = new RegisteredTransactionFinalizerFactory(client, gates)
        rfa.create(txd, messenger)
  }

  /** Hosts the client messenger reports offline. Everything is online unless a test says otherwise. */
  @volatile var offlineHostIds: Set[HostId] = Set.empty

  /** Transaction messages dropped, by destination store and transaction: the store misses that transaction
   *  outright, as an unreachable store does, while every other transaction (missed-update marks included) reaches it */
  @volatile var droppedTx: Set[(StoreId, TransactionId)] = Set()

  /** Stores the client messenger reports offline, so no transaction chooses one as its designated leader: a leader
   *  whose messages are dropped would stall a transaction, as clients here do not recover them */
  @volatile var unreachableStores: Set[StoreId] = Set()

  /** Further transaction messages to drop, as a test chooses (a store missing a transaction's outcome, say). A
    * transaction's Accepts (of abort: a commit has none) held past acceptCutoff can no longer resolve it */
  @volatile var dropTxMessage: TxMessage => Boolean = _ => false

  /** Transaction messages to record, sent by the client or by a store, whether or not they are then dropped */
  @volatile var recordTxMessage: TxMessage => Boolean = _ => false

  private var recordedTx: List[TxMessage] = Nil

  private var behind: Option[(StoreId, ObjectId)] = None

  /** The (store, transaction) pairs withStoreBehind recorded: every message of the transaction to the store is
    * dropped, for good */
  private var behindTx: Set[(StoreId, TransactionId)] = Set()

  /** Runs `f` with `store` missing every transaction that updates `objectId` while `f` runs, as a store unreachable
    * for those transactions alone (missed-update marks and repair still reach it). It is reported offline meanwhile,
    * so none of them chooses it as leader. A transaction is recognised by any prepare naming the object
    */
  def withStoreBehind[T](store: StoreId, objectId: ObjectId)(f: => Future[T]): Future[T] =
    given ExecutionContext = executionContext
    synchronized:
      behind = Some((store, objectId))
    unreachableStores += store
    f.andThen: _ =>
      synchronized:
        behind = None
      unreachableStores -= store

  /** A client's initial prepares for a transaction are held until it has sent one to every store, then delivered
   *  together before events are drained. The client sends them one at a time, and draining after each would let the
   *  first stores decide and finalize before the last sees its prepare: that store would miss the update, and nothing
   *  here repairs it, so two stores each missing a different object a later transaction requires would make that
   *  transaction abort on every attempt. A test that needs a store behind says so (withStoreBehind)
   */
  private var heldPrepares: Map[TransactionId, List[TxPrepare]] = Map()

  /** The held batch for `p`'s transaction, oldest first, once it holds a prepare for every store */
  private def holdPrepare(p: TxPrepare): Option[List[TxPrepare]] = synchronized:
    val batch = p :: heldPrepares.getOrElse(p.transactionId, Nil)
    if batch.size >= p.txd.allDataStores.size then
      heldPrepares -= p.transactionId
      Some(batch.reverse)
    else
      heldPrepares += p.transactionId -> batch
      None

  /** The messages recorded since the last call, oldest first */
  def takeRecordedTxMessages(): List[TxMessage] = synchronized:
    val taken = recordedTx.reverse
    recordedTx = Nil
    taken

  private def dropped(msg: TxMessage): Boolean =
    if recordTxMessage(msg) then
      synchronized:
        recordedTx = msg :: recordedTx
    val missed = synchronized:
      (behind, msg) match
        case (Some((store, objectId)), p: TxPrepare) if p.txd.allReferencedObjectsSet.exists(_.id == objectId) =>
          behindTx += ((store, p.transactionId))
        case _ => ()
      behindTx.contains((msg.to, msg.transactionId))
    missed || droppedTx.contains((msg.to, msg.transactionId)) || dropTxMessage(msg) || crashed(hostFor(msg.to)) ||
      (!isClientPrepare(msg) && crashed(hostFor(msg.from)))

  private def isClientPrepare(msg: TxMessage): Boolean = msg match
    case p: TxPrepare => p.fromClient
    case _ => false

  /** Delivers `msg` to its store as the client messenger does, bypassing the drop rules and the recording: a message
    * re-delivered late, as a network replay does. A TxAccept delivered past acceptCutoff is ignored
    */
  def deliverTransactionMessage(msg: TxMessage): Unit =
    handleEvents()
    hostFor(msg.to).receiveTransactionMessage(msg)
    handleEvents()

  /** Hosts other than smgr, each serving every store of the pools mapped to it. Messages to the stores of an
   *  unmapped pool go to smgr. handleEvents drains every mapped host, and a test remaps a pool to model a restart.
   */
  @volatile var poolHosts: Map[PoolId, Host] = Map()

  /** Stores served by a host newHost built (moveStore), taking precedence over poolHosts */
  @volatile var storeHosts: Map[StoreId, Host] = Map()

  /** The host serving `storeId` */
  def hostFor(storeId: StoreId): Host =
    storeHosts.getOrElse(storeId, poolHosts.getOrElse(storeId.poolId, smgr))

  private def allHosts: List[Host] =
    (poolHosts.values.toList ++ storeHosts.values.toList).foldLeft(List(smgr)): (hosts, h) =>
      if hosts.exists(_ eq h) || crashed(h) then hosts else hosts :+ h

  /** Hosts crashHost stopped: they run nothing more, and messages to or from their stores are dropped */
  @volatile private var crashedHosts: List[Host] = Nil

  private def crashed(host: Host): Boolean = crashedHosts.exists(_ eq host)

  private val smgrThreading: HostThreading = threading(executionContext)

  /** Whether the bootstrap host is lockstep, so the test drains its events (handleEvents). Otherwise it runs them
   *  itself once started. */
  private val lockstep: Boolean = smgrThreading.isInstanceOf[LockstepThreading]

  /** Called with every Read the test's client sends, before it is delivered */
  @volatile var observeRead: Read => Unit = _ => ()

  private var readCounting = false
  private var countedReads: Set[(UUID, ObjectId)] = Set()

  private def recordRead(r: Read): Unit = synchronized:
    if readCounting then
      countedReads += ((r.readUUID, r.objectPointer.id))

  /** Runs `f`, counting `client`'s object reads: one per read operation (distinct readUUID), per object */
  def countReads[T](f: => Future[T]): Future[(T, Map[ObjectId, Int])] =
    given ExecutionContext = executionContext
    synchronized:
      countedReads = Set()
      readCounting = true
    def stop(): Map[ObjectId, Int] = synchronized:
      readCounting = false
      countedReads.groupMapReduce(_._2)(_ => 1)(_ + _)
    f.transform: result =>
      val counts = stop()
      result.map(t => (t, counts))

  // The state the message paths read is declared before the client and the stores exist: a field declared further
  // down is still null while the constructor runs, and a threaded store sends and answers messages from the moment it
  // is loaded (a store's Read hit readSilencedObjects while it was still null)

  var otestThreadId: Option[Long] = None

  /** Stores whose ReadResponses are dropped on the floor, simulating unavailability at the
   *  network layer. Transaction traffic is deliberately left alone, so a silenced store still
   *  participates in commits -- this exists to exercise reads that must be restored from fewer
   *  than `width` slices, not to model a genuinely dead store.
   *
   *  Dropping responses rather than deleting objects out of the MapBackends is what makes this
   *  work at all: Frontend.readObjectForNetwork consults the host's object cache before
   *  the backend, so a deleted object would keep being served from cache.
   */
  @volatile var readSilencedStores: Set[StoreId] = Set()

  /** Objects whose reads never complete: every ReadResponse to a Read of one of them is dropped, whatever store sends
   *  it. Unlike readSilencedStores this leaves every other object of the pool readable (the allocation tree, say) */
  @volatile var readSilencedObjects: Set[ObjectId] = Set()

  /** readUUIDs of the Reads sent for readSilencedObjects */
  private var silencedReadIds: Set[UUID] = Set()

  /** Client responses to drop, as a test chooses (a client never hearing a transaction's outcome, say) */
  @volatile var dropClientResponse: ClientResponse => Boolean = _ => false

  /** Client requests to drop, as a test chooses (a lost OpenWriteHold, say). The predicate also sees the dropped ones */
  @volatile var dropClientRequest: ClientRequest => Boolean = _ => false

  val cliMessenger = new ClientMessenger {

    def sendClientRequest(msg: ClientRequest): Unit = {
      msg match
        case r: Read if r.fromClient == client.clientId =>
          recordRead(r)
          observeRead(r)
        case _ => ()
      msg match
        case r: Read => noteSilencedObjectRead(r)
        case _ => ()
      handleEvents()
      if !crashed(hostFor(msg.toStore)) && !dropClientRequest(msg) then
        hostFor(msg.toStore).receiveClientRequest(msg)
      handleEvents()
    }

    def sendTransactionMessage(msg: TxMessage): Unit = msg match
      case p: TxPrepare if p.fromClient =>
        holdPrepare(p).foreach: batch =>
          handleEvents()
          batch.foreach(m => if !dropped(m) then hostFor(m.to).receiveTransactionMessage(m))
          handleEvents()
      case _ =>
        handleEvents()
        if !dropped(msg) then
          hostFor(msg.to).receiveTransactionMessage(msg)
        handleEvents()

    def sendTransactionMessages(msg: List[TxMessage]): Unit = msg.foreach(sendTransactionMessage)

    def sendHostMessage(msg: HostMessage): Unit = TestNetwork.this.synchronized:
      capturedHostMessages = capturedHostMessages :+ msg

    override def sendClientGossip(msg: ClientGossip): Unit = TestNetwork.this.synchronized:
      capturedClientGossip = capturedClientGossip :+ msg

    override def sendClientMessage(to: ClientEndpoint, msg: ClientMessage): Unit = TestNetwork.this.synchronized:
      capturedClientMessages = capturedClientMessages :+ (to, msg)

    def dropCacheForStore(storeId: StoreId): Unit = ()

    override def isHostOnline(hostId: HostId): Boolean = !offlineHostIds.contains(hostId)

    override def isStoreOffline(storeId: StoreId): Boolean = unreachableStores.contains(storeId)
  }

  /** Transactions still to be reported Unknown although they commit, by how many remain to be reported */
  private var unknownCommits: List[(TransactionDescription => Boolean, Int)] = Nil

  /** The next `count` client transactions matching `matching` commit at the stores, but the client is told
    * TransactionOutcomeUnknown, as past the horizon. Each match uses up one */
  def reportCommitAsUnknown(matching: TransactionDescription => Boolean, count: Int = 1): Unit = synchronized:
    unknownCommits = unknownCommits :+ (matching, count)

  /** How many reportCommitAsUnknown matches are still to come */
  def pendingUnknownCommits: Int = synchronized(unknownCommits.map(_._2).sum)

  private def commitAsUnknown(txd: TransactionDescription): Boolean = synchronized:
    unknownCommits.indexWhere((m, _) => m(txd)) match
      case -1 => false
      case i =>
        val (m, n) = unknownCommits(i)
        unknownCommits = if n > 1 then unknownCommits.updated(i, (m, n - 1)) else unknownCommits.patch(i, Nil, 1)
        true

  /** The client's transactions not yet completed (HorizonClientDriver), checked by heartbeat */
  private var clientDrivers: List[HorizonClientDriver] = Nil

  /** The client's driver of transaction `txid`, until heartbeat drops it once completed */
  def clientDriver(txid: TransactionId): Option[ClientTransactionDriver] = synchronized:
    clientDrivers.find(_.txd.transactionId == txid)

  private def clientDriverFactory(c: ReadDriverClient, txd: TransactionDescription,
                                  updateData: Map[StoreId, TransactionData]): ClientTransactionDriver =
    val d = new HorizonClientDriver(hostOptions.transactionHorizon, c, txd, updateData, commitAsUnknown)
    synchronized:
      clientDrivers = d :: clientDrivers
    d

  /** What the client is told when it asks whether a store has completed a repair sweep (AspenClient.isStoreSwept). The
    * hosts are not asked: a real answer needs 30 s */
  @volatile var sweptStores: StoreId => Boolean = _ => true

  /** The answers of sweptStores come once this has completed */
  @volatile var sweptAnswersAfter: Future[Unit] = Future.unit

  private var sweptAsks: List[(HostId, StoreId)] = Nil

  /** Remove and return who was asked whether which store is swept, oldest first */
  def takeSweptAsks(): List[(HostId, StoreId)] = synchronized:
    val taken = sweptAsks.reverse
    sweptAsks = Nil
    taken

  val client: TClient = new TClient(executionContext, cliMessenger, radicle, ida, userTypeFactories,
    clientDriverFactory,
    if hostOptions.clientStatusCache then new TransactionStatusCache() else TransactionStatusCache.NoCache,
    hostOptions.clientSlowOps,
    hostOptions.clientTicker):
    override private[aspen] def isStoreSwept(hostId: HostId, storeId: StoreId): Future[Boolean] =
      TestNetwork.this.synchronized:
        sweptAsks = (hostId, storeId) :: sweptAsks
      val swept = sweptStores(storeId)
      sweptAnswersAfter.map(_ => swept)(using clientContext)
  client.recordMissedUpdates = hostOptions.recordMissedUpdates
  FinalizerFactory.client = client

  /** The CRL of every store the bootstrap host loads */
  val crl: CrashRecoveryLog =
    hostOptions.crl.getOrElse(if hostOptions.recordCrl then new RecordingCRL() else new TestCRL())

  /** The timers of every store-side driver, run by heartbeat: recovery drivers' retransmits
    * (HostOptions.recoveryDrivers), and every driver's restart of a failed finalizer (FinalizerRunner), which a host's
    * BackgroundTaskManager runs in production. The hosts here have none (NoBackgroundTaskManager)
    */
  val driverTimers: ManualTimers = new ManualTimers

  /** The missed-update marks of marksAfterSteps */
  private val markTimers: ManualTimers = new ManualTimers

  /** Whether marks scheduled from now on are written by heartbeat, and only at the end of one that began once their
    * errorTimeout had passed. Every message sent before is delivered and answered by then, so a store that can
    * acknowledge a transaction has, however slow the machine. Marks already scheduled stay where they are
    */
  def marksAfterSteps(on: Boolean): Unit = client.markTimers = Option.when(on)(markTimers)

  private val txDriverFactory: TransactionDriver.Factory =
    val recovery = SimpleTransactionDriver.factory(Duration(10, MILLISECONDS), Duration(100, MILLISECONDS))
    new TransactionDriver.Factory:
      def create(ec: ExecutionContext, storeId: StoreId, messenger: ServerMessenger,
                 backgroundTasks: BackgroundTaskManager, txd: TransactionDescription,
                 finalizerFactory: TransactionFinalizer.Factory,
                 start: TransactionDriver.Start): TransactionDriver =
        val finalizers = if finalizerFactory eq FinalizerFactory then FinalizerFactory.forStore(storeId) else finalizerFactory
        val designatedLeader = txd.designatedLeaderUID == storeId.poolIndex &&
          txd.primaryObject.poolId == storeId.poolId
        if !hostOptions.recoveryDrivers || (!hostOptions.leaderRetransmits && designatedLeader) then
          TransactionDriver.noErrorRecoveryFactory.create(ec, storeId, messenger, driverTimers, txd,
            finalizers, start)
        else
          recovery.create(ec, storeId, messenger, driverTimers, txd, finalizers, start)

  /** The stores any host of this network has loaded */
  private var everLoaded: Set[StoreId] = Set()

  /** A store's first load is of a new store, which has never served, so there is nothing it could have forgotten: it
    * records no load time (Frontend.loadedAt) and joins transactions at once, as a store a host creates does
    * (StoreLoader). Every later load of it (restartStore, moveStore) records its load, as a real reload does
    */
  private def storeLoadedAt(storeId: StoreId): Option[Long] = synchronized:
    if everLoaded.contains(storeId) then
      None
    else
      everLoaded += storeId
      Some(0L)

  /** Where a host of this network keeps its join ceiling (Host.Seams.joinCeiling): in memory, written at once, so it
    * outlives the Host object as a host's file outlives its process (restartHost)
    */
  final class MemoryCeiling extends JoinCeiling.Persistence:
    @volatile private var value: Option[Long] = None
    def read(): Option[Long] = value
    def write(ceiling: Long): Unit = value = Some(ceiling)
    def remove(): Unit = value = None

  private val smgrCeiling = new MemoryCeiling

  /** The hosts' JoinCeiling.Step: short, so a test waits little past a crashed host's ceiling. Every handleEvents
    * renews it, so it never mutes a transaction a test sends
    */
  val CeilingStep: FiniteDuration = Duration(100, MILLISECONDS)

  /** Each host's join ceiling, by host (identity) */
  private var ceilings: List[(Host, MemoryCeiling)] = Nil

  val smgr = new Host(
    client,
    HostId.BootstrapHostId,
    new UUID(0, 0),
    os.root,
    executionContext,
    smgrThreading,
    objectCacheFactory,
    this,
    BackgroundTaskManager.NoBackgroundTaskManager,
    TestCRL,
    FinalizerFactory,
    txDriverFactory,
    hostOptions.heartbeatPeriod,
    Duration(60, SECONDS),
    // Its stores are loaded directly (below), onto a device it never loads
    seams = Host.Seams(unloadedDeviceCrl = Some(crl), wrapUnackedLookup = hostOptions.wrapUnackedLookup,
      missingDataWait = hostOptions.missingDataWait, parkedReadWait = hostOptions.parkedReadWait, storeLoadedAt = storeLoadedAt, joinCeiling = Some(smgrCeiling),
      joinCeilingStep = CeilingStep, verifyCopyRegistry = true, suspectRepairs = hostOptions.suspectRepairs,
      wallClockMillis = hostOptions.wallClockMillis),
    transactionHorizon = hostOptions.transactionHorizon, slowOps = hostOptions.hostSlowOps)

  // Stand in for each store's StoreConfig.effectiveMaxSliceSize and ida, which Host reads from the store config file
  private val storesLoaded = (stores ++ metadataStores).map(s => smgr.loadStore(storageDeviceId, s, storeMaxSliceSize, Some(ida)))

  // A host not in lockstep runs its own events once started; the network is usable once its stores are loaded
  if !lockstep then
    smgr.start()
    storesLoaded.foreach(loaded => Await.result(loaded, Duration(10, SECONDS)))

  /** Crash-only restart of bootstrap-host store `backend`: a new Store replaces the loaded one, dropping everything it
    * held in memory, and recovers its transactions from `crl` (HostOptions.recordCrl). Completes once loaded; the
    * caller drains events meanwhile
    */
  def restartStore(backend: MapBackend): Future[Unit] = smgr.loadStore(storageDeviceId, backend, storeMaxSliceSize, Some(ida))

  private var lastHeartbeat: Long = System.nanoTime()

  /** How long after a transaction starts its stores stop answering Accepts: the horizon plus the stores' expiry
    * margin (Frontend.expiryMargin), past which a Tx is frozen (Frontend.pastExpiry). An Accept (of abort, the only
    * value accepted) delivered later (one a test held through dropTxMessage) is ignored, so the transaction resolves only through store expiry, and its
    * client, if still waiting, completes only at its give-up: both run only from heartbeat (HostOptions.driveHeartbeat).
    * 52 s with the default 5 s heartbeat and 20 s horizon
    */
  def acceptCutoff: FiniteDuration =
    hostOptions.transactionHorizon + hostFor(storeId0).control.router.loaded(storeId0).expiryMargin


  /** One step of the time a lockstep host does not keep itself: the heartbeat of its stores but those of `except`,
    * once a heartbeat period has passed since the last, then the recovery drivers' due timers. Then drains events
    */
  def heartbeat(except: Set[StoreId] = Set()): Unit =
    val now = System.nanoTime()
    val runMarks = markTimers.takeDue()
    if now - lastHeartbeat >= hostOptions.heartbeatPeriod.toNanos then
      lastHeartbeat = now
      allHosts.foreach: host =>
        val router = host.control.router
        router.loaded.keys.filterNot(except.contains).foreach(id => router.post(id)(_.heartbeat()))
    handleEvents()
    driverTimers.runDue()
    handleEvents()
    val pending = synchronized:
      val ds = clientDrivers
      clientDrivers = Nil
      ds
    val live = pending.filterNot(_.checkGiveUp())
    synchronized:
      clientDrivers = live ++ clientDrivers
    handleEvents()
    runMarks()

  /** Whether a transaction started now is at or above the load floor of store `storeId` (Frontend.forgetFloorMillis:
    * its load plus MaxStartLead), so the store joins it: a store refuses every transaction it does not hold that
    * started within MaxStartLead after it loaded, since it may have joined and forgotten one before
    */
  def loadFloorPassed(storeId: StoreId): Boolean =
    hostFor(storeId).control.router.loaded.get(storeId).exists(_.frontend.loadFloorPassed)

  private var hostsBuilt = 0

  /** Another lockstep host like the bootstrap one (the same HostOptions and CRL), serving no store yet: moveStore. Its
    * own status cache starts empty, as a host that restarted or never saw the bootstrap host's transactions
    */
  def newHost(): Host = buildHost(new MemoryCeiling)

  private def buildHost(ceiling: MemoryCeiling): Host =
    hostsBuilt += 1
    val host = new Host(client, HostId(new UUID(1, hostsBuilt)), new UUID(0, 0), os.root, executionContext,
      new LockstepThreading(executionContext), objectCacheFactory, this, BackgroundTaskManager.NoBackgroundTaskManager,
      TestCRL, FinalizerFactory, txDriverFactory, hostOptions.heartbeatPeriod, Duration(60, SECONDS),
      seams = Host.Seams(unloadedDeviceCrl = Some(crl), wrapUnackedLookup = hostOptions.wrapUnackedLookup,
        missingDataWait = hostOptions.missingDataWait, parkedReadWait = hostOptions.parkedReadWait, storeLoadedAt = storeLoadedAt, joinCeiling = Some(ceiling),
        joinCeilingStep = CeilingStep, verifyCopyRegistry = true, suspectRepairs = hostOptions.suspectRepairs,
        wallClockMillis = hostOptions.wallClockMillis),
      transactionHorizon = hostOptions.transactionHorizon, slowOps = hostOptions.hostSlowOps)
    synchronized:
      ceilings = (host, ceiling) :: ceilings
    host

  /** The stores a host newHost built serves (moveStore) */
  def storesOf(host: Host): List[MapBackend] =
    stores.filter(s => storeHosts.get(s.storeId).exists(_ eq host))

  /** Crashes `host`, built by newHost: it runs nothing more, its join ceiling is renewed no more, and every message to
    * or from its stores, and every client request to them, is dropped. Its stores are reported offline, so no
    * transaction chooses one as leader
    */
  def crashHost(host: Host): Unit =
    require(!(host eq smgr), "the bootstrap host cannot crash")
    unreachableStores ++= storesOf(host).map(_.storeId)
    synchronized:
      crashedHosts = host :: crashedHosts

  /** The crashed `host` restarted: a new host with the same join ceiling (its file outlives its process) and an empty
    * status cache, which loads every store the crashed one served, as its process's startup does. Completes once they
    * are loaded; the caller drains events meanwhile
    */
  def restartHost(host: Host): Future[Host] =
    given ExecutionContext = executionContext
    require(crashed(host), "only a crashed host restarts")
    val ceiling = synchronized(ceilings.collectFirst { case (h, c) if h eq host => c }).get
    val restarted = buildHost(ceiling)
    val served = storesOf(host)
    Future.traverse(served)(s => moveStore(s, restarted, closeFirst = false)).map: _ =>
      unreachableStores --= served.map(_.storeId)
      restarted

  /** Serves store `backend` on `to` from now on: a new Store there recovers its transactions from `crl`, as a store
    * transferred to `to`, or reloaded once its host restarted, does. With `closeFirst` the host that served it closes
    * it first, as a transfer out does; otherwise that host is left as it is, as a crashed one. Completes once loaded;
    * the caller drains events meanwhile
    */
  def moveStore(backend: MapBackend, to: Host, closeFirst: Boolean): Future[Unit] =
    given ExecutionContext = executionContext
    val from = hostFor(backend.storeId)
    val closed =
      if closeFirst then from.control.loader.closeStore(backend.storeId, extractCrl = false) else Future.unit
    closed.flatMap: _ =>
      storeHosts += backend.storeId -> to
      to.loadStore(storageDeviceId, backend, storeMaxSliceSize, Some(ida))

  // ---- Rebalancing test helpers -------------------------------------------------

  /** A second, empty device in the bootstrap set so stores have a transfer destination. */
  val secondDeviceId: StorageDeviceId = StorageDeviceId(new UUID(0, 100))

  /** A third, empty device, for scenarios that need a destination distinct from both the
   *  bootstrap device and the second device. */
  val thirdDeviceId: StorageDeviceId = StorageDeviceId(new UUID(0, 101))

  def createSecondDevice(): Future[Unit] = createDevice(secondDeviceId)

  def createThirdDevice(): Future[Unit] = createDevice(thirdDeviceId)

  /** Register an empty StorageDeviceState in the StorageDevicesTree and append it to
   *  the bootstrap set's memberDevices. Mirrors Bootstrap's device indexing. */
  def createDevice(deviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = executionContext
    val sd = StorageDeviceState(
      deviceId,
      bootstrapHost.hostId,
      0L, 1_000_000L,
      Map.empty,
      StorageDeviceSetId.BootstrapStorageDeviceSetId)
    val devicesTkvl = TieredKeyValueList(client,
      KVObjectRootManager(client, Radicle.StorageDevicesTreeKey, Radicle.pointer))
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        pool <- client.getStoragePool(Radicle.poolId)
        allocator = new PoolObjectAllocator(client, pool)
        devPtr <- allocator.allocateKeyValueObject(
                    Map(StorageDeviceState.StateKey -> Value(sd.encode())))
        setPtr <- client.getStorageDeviceSetPointer(StorageDeviceSetId.BootstrapStorageDeviceSetId)
        setDos <- client.read(setPtr)
        _ <- devicesTkvl.set(Key(deviceId.uuid), Value(devPtr.toArray))
      yield
        val curSet = StorageDeviceSetState(setDos)
        val updated = curSet.copy(memberDevices = curSet.memberDevices :+ deviceId)
        tx.overwrite(setPtr, setDos.revision, DataBuffer(updated.toBytes))

  /** Simulate completion of a single store transfer by performing the same metadata flip
   *  Host.updateStateForTransferredStore performs: pool StoreEntry -> (destHost, toDevice),
   *  remove store from source device, set store Active on destination device. In-memory KV only. */
  def simulateTransferComplete(storeId: StoreId,
                               fromDeviceId: StorageDeviceId,
                               toDeviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        poolPtr <- client.getStoragePoolPointer(storeId.poolId)
        fromDevPtr <- client.getStorageDevicePointer(fromDeviceId)
        toDevPtr <- client.getStorageDevicePointer(toDeviceId)
        poolKvos <- client.read(poolPtr)
        fromDevKvos <- client.read(fromDevPtr)
        toDevKvos <- client.read(toDevPtr)
      yield
        val poolCfg = StoragePoolState(poolKvos)
        val fromDev = StorageDeviceState(fromDevKvos)
        val toDev = StorageDeviceState(toDevKvos)
        if fromDev.stores.contains(storeId) then
          poolCfg.stores(storeId.poolIndex) = StoragePoolState.StoreEntry(toDev.hostId, toDeviceId)
          val poolReqs = List(KeyRevision(StoragePoolState.ConfigKey,
            poolKvos.contents(StoragePoolState.ConfigKey).revision))
          val poolOps = List(Insert(StoragePoolState.ConfigKey, poolCfg.encode()))
          tx.update(poolPtr, None, None, poolReqs, poolOps)

          val newFromDev = fromDev.removeStore(storeId)
          val fromReqs = List(KeyRevision(StorageDeviceState.StateKey,
            fromDevKvos.contents(StorageDeviceState.StateKey).revision))
          val fromOps = List(Insert(StorageDeviceState.StateKey, newFromDev.encode()))
          tx.update(fromDevPtr, None, None, fromReqs, fromOps)

          val newToDev = toDev.setStoreEntry(storeId, StorageDeviceState.StoreStatus.Active, None)
          val toReqs = List(KeyRevision(StorageDeviceState.StateKey,
            toDevKvos.contents(StorageDeviceState.StateKey).revision))
          val toOps = List(Insert(StorageDeviceState.StateKey, newToDev.encode()))
          tx.update(toDevPtr, None, None, toReqs, toOps)

  /** Complete every store currently in TransferringIn across the given set's member devices.
   *  Returns the number of transfers completed this pass. A store in TransferringIn on a
   *  destination device carries transferDevice = Some(sourceDeviceId). */
  def completeInFlightTransfers(setId: StorageDeviceSetId): Future[Int] =
    given ExecutionContext = executionContext
    for
      setState <- client.getStorageDeviceSetState(setId)
      deviceStates <- Future.sequence(setState.memberDevices.map(client.getStorageDeviceState))
      inFlight = deviceStates.flatMap: ds =>
                   ds.stores.collect:
                     case (sid, entry)
                       if entry.status == StorageDeviceState.StoreStatus.TransferringIn &&
                          entry.transferDevice.isDefined =>
                       (sid, entry.transferDevice.get, ds.storageDeviceId)
      _ <- Future.sequence(inFlight.map((sid, from, to) => simulateTransferComplete(sid, from, to)))
    yield inFlight.size

  override def broadcastGossip(g: Gossip): Unit = synchronized:
    capturedGossip = capturedGossip :+ g

  /** Remove and return all gossip broadcast so far. */
  def takeCapturedGossip(): List[Gossip] = synchronized:
    val gs = capturedGossip
    capturedGossip = Nil
    gs

  /** Remove and return all gossip the client has sent so far. It is not delivered to anyone. */
  def takeCapturedClientGossip(): List[ClientGossip] = synchronized:
    val gs = capturedClientGossip
    capturedClientGossip = Nil
    gs

  /** Remove and return all messages the client has sent other clients so far. They are not delivered to anyone. */
  def takeCapturedClientMessages(): List[(ClientEndpoint, ClientMessage)] = synchronized:
    val ms = capturedClientMessages
    capturedClientMessages = Nil
    ms

  /** Remove and return all currently-captured host messages (best-effort delivery is the
   *  caller's job). Mirrors how transfer tests inspect capturedHostMessages, but drains. */
  def takeCapturedHostMessages(): List[HostMessage] = synchronized:
    val msgs = capturedHostMessages
    capturedHostMessages = Nil
    msgs

  // -------------------------------------------------------------------------------

  /** Drains every lockstep host's events. A host on any other threading runs its own, so it is left alone. */
  def handleEvents(): Unit =
    // Each live host keeps its join ceiling ahead, as its background renewal does (JoinCeiling.renew)
    allHosts.foreach(_.joinCeiling.renew())
    val lockstepHosts = allHosts.filter(_.threading.isInstanceOf[LockstepThreading])
    if lockstepHosts.nonEmpty then
      otestThreadId match
        case None => otestThreadId = Some(Thread.currentThread().threadId())
        case Some(testThreadId) =>
          if testThreadId != Thread.currentThread().threadId() then
            println(s"*********** Current thread ${Thread.currentThread().threadId()} != testThreadId $testThreadId")
            printStack()

      synchronized:
        lockstepHosts.foreach(_.testingOnlyHandleEvents())

  // process load store events
  smgr.testingOnlyHandleEvents()

  // ---- Degraded-read helpers ----------------------------------------------------

  /** Runs `f` with the given stores' ReadResponses suppressed, restoring the previous set
   *  whether `f` succeeds or fails. */
  def withReadSilenced[T](silenced: Set[StoreId])(f: => Future[T]): Future[T] =
    given ExecutionContext = executionContext
    val previous = readSilencedStores
    readSilencedStores = silenced
    f.transform: result =>
      readSilencedStores = previous
      result

  private def noteSilencedObjectRead(r: Read): Unit =
    if readSilencedObjects.contains(r.objectPointer.id) then
      synchronized { silencedReadIds += r.readUUID }

  private def isSilencedObjectRead(rr: ReadResponse): Boolean = synchronized(silencedReadIds.contains(rr.readUUID))

  /** Runs `f` with every read of `ids` left unanswered, restoring the previous set whether `f` succeeds or fails.
   *  A read sent meanwhile stays unanswered after `f` ends: only reads sent later are answered */
  def withObjectReadsSilenced[T](ids: Set[ObjectId])(f: => Future[T]): Future[T] =
    given ExecutionContext = executionContext
    val previous = readSilencedObjects
    readSilencedObjects = ids
    f.transform: result =>
      readSilencedObjects = previous
      result

  // -------------------------------------------------------------------------------

  override def sendHostResponse(msg: HostResponse): Unit = synchronized:
    capturedHostResponses = capturedHostResponses :+ msg

  override def sendClientResponse(msg: ClientResponse): Unit = msg match {
    case rr: ReadResponse if readSilencedStores.contains(rr.fromStore) || isSilencedObjectRead(rr) =>
      handleEvents()

    case _ if dropClientResponse(msg) =>
      handleEvents()

    case _ =>
      handleEvents()
      client.receiveClientResponse(msg)
      handleEvents()
  }

  override def sendTransactionMessage(msg: TxMessage): Unit = {
    handleEvents()
    if !dropped(msg) then
      hostFor(msg.to).receiveTransactionMessage(msg)
    handleEvents()
  }

  override def sendTransactionMessages(msg: List[TxMessage]): Unit = {
    handleEvents()
    msg.foreach(m => if !dropped(m) then hostFor(m.to).receiveTransactionMessage(m))
    handleEvents()
  }

  override def dropCacheForStore(storeId: StoreId): Unit = ()

  def hasTransactions: Boolean = allHosts.exists(_.hasTransactions)

  /** Each in-flight transaction driver's state on every host (TransactionDriver.printState), each with its age; empty
    * when none. For a test harness to report on its own, whatever the log level: e.g. in the failure of a wait for
    * transactions to complete that timed out
    */
  def transactionStatus(): String =
    val sb = new StringBuilder
    allHosts.foreach(_.logTransactionStatus(s => sb.append(s).append('\n')))
    sb.toString

  def printTransactionStatus(): Unit = {
    if hasTransactions then
      val test = client.getSystemAttribute("unittest.name")
      // Through the logger, so test output stays clean unless a test turns logging on
      val log = scribe.Logger("TestNetwork")
      log.warn(s"*********** Transaction Status. Hung Test: $test ***********")
      allHosts.foreach(_.logTransactionStatus(s => log.warn(s)))
      log.warn("******************************************")
  }

  def waitForTransactionsToComplete(): Future[Unit] = {
    //val stack = com.ibm.aspen.util.getStack()

    handleEvents()

    val p = Promise[Unit]()
    val pollDelay = Duration(100, MILLISECONDS)

    val myRunnable: Runnable = () => {
      var count = 0
      while hasTransactions do
        count += 1
        if (count == 20)
          printTransactionStatus()
        Thread.sleep(100) // Simulate some work
      p.success(())
    }

    val checkerThread = new Thread(myRunnable, "waitForTransactionCompleteThread")

    checkerThread.start()

    p.future
  }

  /** Runs heartbeat every HostOptions.driveHeartbeat, one call at a time, until stopDrivingHeartbeat. Last in the
    * class, so no call can see a field not yet initialised */
  private val heartbeatDriver: Option[java.util.concurrent.ScheduledExecutorService] =
    hostOptions.driveHeartbeat.map: period =>
      val timer = java.util.concurrent.Executors.newSingleThreadScheduledExecutor: r =>
        val t = new Thread(r, "test-network-heartbeat")
        t.setDaemon(true)
        t
      val queued = new java.util.concurrent.atomic.AtomicBoolean(false)
      timer.scheduleWithFixedDelay(() =>
        if queued.compareAndSet(false, true) then
          executionContext.execute: () =>
            try heartbeat() finally queued.set(false)
      , period.toMillis, period.toMillis, java.util.concurrent.TimeUnit.MILLISECONDS)
      timer

  /** Stops HostOptions.driveHeartbeat's calls; a call already queued on the ExecutionContext may still run */
  def stopDrivingHeartbeat(): Unit = heartbeatDriver.foreach(_.shutdownNow())
}

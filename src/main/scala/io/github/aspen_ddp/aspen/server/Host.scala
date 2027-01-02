package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectState as ClientObjectState}
import io.github.aspen_ddp.aspen.client.internal.transaction.UnackedCommitEntry
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceState}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ObjectPointer}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionHorizon, TransactionId}
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, ExecutorLagProbe, ExecutorLagProbes, SlowOpPolicy}
import io.github.aspen_ddp.aspen.compute.{DurableServiceExecutor, TaskExecutor}
import io.github.aspen_ddp.aspen.server.crl.{AdmissionTier, CrashRecoveryLog, CrashRecoveryLogFactory}
import io.github.aspen_ddp.aspen.server.host.{ArrivedStores, BackgroundControlScheduler, ClientDeviceMetadata, ControlScheduler, DeviceControl, DeviceMetadata, HostThreading, JoinCeiling, LocalDevices, LocalStorageDeviceState, LockstepThreading, StoreRebuilds}
import io.github.aspen_ddp.aspen.server.network.Messenger
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildingStore, StoreRebuildFactory}
import io.github.aspen_ddp.aspen.server.repair.{RepairService, RepairTarget, StoreRepairer}
import io.github.aspen_ddp.aspen.server.store.{Frontend, HeldVoteQuery, ReconcileResult, RepairSnapshot, Store, UnackedCommitLookup,
  UnackedLookupResult}
import io.github.aspen_ddp.aspen.server.store.backend.{Backend, BackendOpener, CompletionHandler, DefaultBackendOpener}
import io.github.aspen_ddp.aspen.server.store.cache.ObjectCache
import io.github.aspen_ddp.aspen.server.transaction.{TransactionDriver, TransactionFinalizer, TransactionStatusCache}
import io.github.aspen_ddp.aspen.server.transfer.StoreTransferService
import scribe.Logging

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Try


object Host:
  /** How long a rebuilt store's query of its peers' held votes waits for its replies (Host.heldVoteQuery) */
  val HeldVoteQueryDeadline: FiniteDuration = FiniteDuration(30, SECONDS)

  private[server] sealed abstract class Event

  private[server] case class HostMsg(msg: HostMessage) extends Event
  private[server] case class LoadStore(storageDeviceId: StorageDeviceId, backend: Backend,
                                  maxSliceSize: Option[Long], completion: Promise[Unit],
                                  poolIDA: Option[IDA] = None,
                                  admissionTier: AdmissionTier = AdmissionTier.Data) extends Event
  private[server] case class LoadStoreById(sstorageDeviceId: StorageDeviceId, toreId: StoreId) extends Event
  /** The CRL state of a loaded store failed to load: it is unloaded, if it is still the store installed */
  /** `previous`: the load retry the failed load's open took, which the unload's own retry backs off from */
  private[server] case class UnloadFailedStore(storeId: StoreId, store: Store, previous: Option[LoadRetry] = None)
    extends Event
  /** A loaded store's crl_save.log could not be removed durably (StoreRouter.crlLoaded): it is unloaded, its CRL
   *  entries kept, and its load retried, if it is still the store installed */
  private[server] case class SaveFileRemovalFailed(storeId: StoreId, store: Store) extends Event
  /** A backend failed-stop (its onFatal). `backend` is set once its open returns; it stays empty if the open
   *  threw. A backend may be opened off the event thread, so the event can be handled before then:
   *  the backend is not served yet, and LoadStore retires it on seeing it failed. */
  private[server] case class BackendFailed(storeId: StoreId, backend: AtomicReference[Backend], err: Throwable) extends Event
  /** An installed store can no longer be trusted: its recovery of its CRL transactions threw, or it fail-stopped
   *  (Frontend.failStop). It is fail-stopped as a failed backend is, if it is still the store installed. `what` says
   *  why, for the log */
  private[server] case class StoreFailStopped(store: Store, err: Throwable, what: String) extends Event

  /** The close of a store (ShutdownStore) found its backend failed-stop: the store is moved to lost/
   *  rather than closed cleanly, so a caller must not take it as cleanly closed (move it to outbound/) or ship it. */
  final case class StoreFailedOnClose(storeId: StoreId)
    extends Exception(s"Store $storeId failed on an I/O error while closing; it is moved to lost/ and rebuilt")

  /** A store whose load failed with its data intact (out of space, a CRL that cannot admit its save file now, an
   *  unreadable config, an executor slot an earlier close still holds, or any other open failure but a lost state):
   *  retried once `scansLeft` more device scans have passed. Each failed retry
   *  doubles `waitScans`, up to the cap (LoadRetryCap in scans). `onServed` is the waiting load's tryLoadStore
   *  callback: the next open of the store (a retry or any other load) takes it over, and it is dropped with the entry
   *  if the store leaves the wait for any other reason. */
  private[server] final case class LoadRetry(sds: LocalStorageDeviceState, storePath: os.Path, waitScans: Int,
                                             scansLeft: Int, onServed: Option[() => Unit] = None)

  /** How long a store's Tx may sit idle before the store drives it itself. This is how a lost TxFinalized is recovered */
  def txHeartbeatTimeout(heartbeatPeriod: Duration): Duration = heartbeatPeriod * 5

  /** How long the host remembers a transaction's outcome: TransactionHorizon.statusCacheDuration. It must outlast the
    * horizon, the start lead and an idle Tx being noticed (its timeout plus one heartbeat), so that the driver then
    * started learns the outcome from the stores' status caches. Without those the stores would treat its prepare as a
    * new transaction and report a committed one as aborted.
    */
  def txStatusCacheDuration(heartbeatPeriod: Duration, horizon: FiniteDuration): FiniteDuration =
    checkStatusCacheDuration(TransactionHorizon.statusCacheDuration(horizon, heartbeatPeriod), heartbeatPeriod, horizon)

  private[server] def checkStatusCacheDuration(duration: FiniteDuration, heartbeatPeriod: Duration,
                                               horizon: FiniteDuration): FiniteDuration =
    val bound = horizon + TransactionHorizon.MaxStartLead + txHeartbeatTimeout(heartbeatPeriod) + heartbeatPeriod
    require(duration >= bound, s"status cache duration $duration is below the bound $bound")
    duration

  /** Each tick is a transaction per running system task, so it is not tied to the transaction heartbeat */
  val SystemTaskHeartbeatPeriod: Duration = Duration(5, SECONDS)

  /** Longest wait between load retries of a store whose open failed with its data intact (LoadRetry) */
  val LoadRetryCap: Duration = Duration(5, MINUTES)

  private[server] case class Exit() extends Event
  private[server] case class RecoveryEvent() extends Event

  private[server] case class SystemTaskHeartbeatEvent() extends Event
  private[server] case class CheckAllDevices() extends Event
  private[server] case class ScanDevices() extends Event
  /** The StorageDeviceState looked up for a device directory this host does not load on its own: one carrying
   *  `shutdown.state` (`fromShutdownMarker`), or one whose `owning-host` names another host. `previousHost` is the
   *  host that file names. See DeviceDiscovery.handleOwnershipResolved. */
  private[server] case class DeviceOwnershipResolved(path: os.Path,
                                                     cfg: StorageDeviceConfig,
                                                     previousHost: HostId,
                                                     fromShutdownMarker: Boolean,
                                                     state: Try[StorageDeviceState]) extends Event
  /** Closes a store. `extractCrl` (a network transfer out only) moves its CRL state out of the device CRL into its
   *  crl_save.log; otherwise the state stays live in the device CRL. See StoreLoader.handleClose. */
  private[server] case class ShutdownStore(storeId: StoreId, extractCrl: Boolean, completion: Promise[Unit])
    extends Event
  /** A backend open (`create = false`, from tryLoadStore) or create (createNewStore) started by StoreLoader.startOpen
   *  has ended. `previous` is the store's out-of-space wait before the open, for the backoff; `created` is completed
   *  for a create once its store is loaded, or failed; `onServed` is tryLoadStore's, run only if the store is served.
   *  `leftNothing`: a failed create left nothing at `storePath` (the open job's stat of it, LoadDisk.existence) */
  private[server] case class BackendOpened(sds: LocalStorageDeviceState, storeCfg: StoreConfig, storePath: os.Path,
                                create: Boolean, previous: Option[LoadRetry], result: Try[Backend],
                                created: Option[Promise[Unit]], onServed: Option[() => Unit],
                                leftNothing: Boolean = false) extends Event
  private[server] case class InitializeTaskExecutor() extends Event
  /** Posted once the startup device scan has decided every path it listed (DeviceDiscovery.startupScan): each device
   *  it loads attached, so its stores are silent until served. From then on the router answers messages for stores not
   *  loaded here (StoreRouter.markReady). */
  private[server] case class StoresReady() extends Event
  /** The outcome of a job on a DeviceIo's management lane, applied on the control thread (DeviceControl.onControl):
   *  `apply` rechecks that what the job was for is still current before it acts. `what` names it in logs;
   *  `discovery` marks device discovery's own results (DeviceDiscovery), which tests run apart */
  private[server] final case class DeviceJobDone(what: String, apply: () => Unit, discovery: Boolean = false)
    extends Event
  /** The check of a device the startup scan loaded, posted as its load is applied (DeviceDiscovery.startupScan) */
  private[server] case class CheckLoadedDevice(deviceId: StorageDeviceId) extends Event
  /** One pass of the device health judge (DeviceHealthJudge.check), posted every DeviceHealthJudge.Period by
   *  HostServices */
  private[server] case class CheckDeviceHealth() extends Event

  /** What Host posts to its threading's control events: one event, handled by handleEvent. Carries the event so the
   *  test hooks can find queued events, and names it in the log line written when its handler throws. */
  private[server] final class EventTask(host: Host, val event: Event) extends HostThreading.Named:
    override def run(): Unit = host.handleEvent(event)
    override def name: String = event.getClass.getSimpleName

  /** Replacements for what Host would otherwise do itself, injected by tests. `None` is the production
   *  implementation, built directly. A `Some` is passed straight to DeviceControl in its place.
   *
   *  Beyond the fields the design names, `wrapMetadata`, `loadStore`, `tryLoadStore` and `loadStoreById` exist
   *  because a recording seam must stand in front of the real thing, which a test cannot build before the Host
   *  exists: `wrapMetadata` receives the metadata Host would have used (so adoption during the Host's own
   *  constructor scan is still seen), and the others replace the DeviceControl callbacks of the same name.
   *  `warn` also receives the directory, as DeviceControl's callback does. `wrapIoHandler` wraps each backend's own
   *  completion handler. */
  final case class Seams(metadata: Option[DeviceMetadata] = None,
                         wrapMetadata: Option[DeviceMetadata => DeviceMetadata] = None,
                         scheduler: Option[ControlScheduler] = None,
                         backends: Option[BackendOpener] = None,
                         warn: Option[(os.Path, String) => Unit] = None,
                         closeForTransferOut: Option[(StoreId, LocalStorageDeviceState) => Future[Unit]] = None,
                         closeForShutdown: Option[StoreId => Future[Unit]] = None,
                         gossipStoreOnline: Option[StoreId => Unit] = None,
                         loadStore: Option[(StorageDeviceId, Backend, Option[Long], Option[IDA], AdmissionTier) => Future[Unit]] = None,
                         tryLoadStore: Option[(LocalStorageDeviceState, os.Path, Option[() => Unit]) => Unit] = None,
                         loadStoreById: Option[(StorageDeviceId, StoreId) => Unit] = None,
                         scheduleShutdownWorkTimeout: Option[(StorageDeviceId, () => Unit) => Unit] = None,
                         wrapIoHandler: Option[CompletionHandler => CompletionHandler] = None,
                         /** The CRL of stores that loadStore loads onto a device this host has not loaded, for tests
                          *  that load stores directly. Without it such a load fails: a store uses its device's CRL. */
                         unloadedDeviceCrl: Option[CrashRecoveryLog] = None,
                         /** How a phase change renames a copy (CopyMoves.rename, from, to), installed before the first
                          *  device load, for tests of a rename that fails and moves nothing */
                         copyRename: Option[(os.Path, os.Path) => Unit] = None,
                         /** A failure for StoreRebuilds.requestRebuild to report instead of running its flip, by
                          *  store, for tests of a request that fails permanently */
                         rebuildRequestFailure: StoreId => Option[Throwable] = _ => None,
                         /** Wraps the host's UnackedCommits lookup, for tests that hold, fail or replay lookups */
                         wrapUnackedLookup: Option[UnackedCommitLookup => UnackedCommitLookup] = None,
                         /** How long the stores' Txs wait for a client's prepare (Frontend.missingDataWait), for
                          *  tests that would otherwise wait the full default in real time */
                         missingDataWait: Duration = Frontend.MissingDataWait,
                         /** How long the stores' parked re-reads wait for the commit they name
                          *  (Frontend.parkedReadWait), for tests that need a load-independent wait */
                         parkedReadWait: FiniteDuration = Frontend.ParkedReadWait,
                         /** The load time each store loaded records (Frontend.loadedAt), for tests whose stores are
                          *  new, with nothing they could have forgotten: None, now */
                         storeLoadedAt: StoreId => Option[Long] = _ => None,
                         /** Where the host keeps its join ceiling (JoinCeiling). None: a file in its root directory */
                         joinCeiling: Option[JoinCeiling.Persistence] = None,
                         /** How far past the start lead each renewal sets the join ceiling (JoinCeiling.Step) */
                         joinCeilingStep: FiniteDuration = JoinCeiling.Step,
                         /** Lockstep only: each testingOnlyHandleEvents checks the copy registry once drained, failing
                          *  on a violation its facts or claims recorded, a throw of its silence path or a disagreement
                          *  with the disk (HostCopies.verifyAgainstDisk). Implies strictCopyRegistry */
                         verifyCopyRegistry: Boolean = false,
                         /** A throw of the copy registry's silence path (HostCopies.onChange) propagates rather than
                          *  leaving the store silent, and each lockstep testingOnlyHandleEvents fails on any throw
                          *  the registry recorded, its silence path's or a fact's or refused claim's violation */
                         strictCopyRegistry: Boolean = false,
                         /** The objects the stores' abort votes report are looked up and repaired at once
                          *  (RepairService.suspect). Off, a report does nothing, for tests that make copies stale and
                          *  expect them to stay so until they scan */
                         suspectRepairs: Boolean = true,
                         /** The host's wall clock: its stores' (Frontend.wallClockMillis), and that of the join
                          *  ceiling, the status cache and the repair's join check (StoreRouter.mayJoinTransaction) */
                         wallClockMillis: () => Long = () => System.currentTimeMillis(),
                         /** The clock margin of an arrived copy's answers (ArrivedStores.answerLimit) */
                         arrivedAnswerMargin: FiniteDuration = RebuildingStore.AcceptorSinceMargin,
                         /** The metadata updates of stores that arrive together run together (TransferUpdateQueue) */
                         transferUpdatesTogether: Boolean = false,
                         /** The clock that waiting metadata updates are timed by (TransferUpdateQueue) */
                         updateQueueNanos: () => Long = () => System.nanoTime())

  object Seams:
    val default: Seams = Seams()

  /** How long after a transfer out begins, or is found still sending, its source device is
   *  checked again. See scheduleDeviceRecheck. */
  val TransferOutRecheckDelay: Duration = Duration(10, SECONDS)

  /** How long after a store's first failed rebuild pass or failed flip its device is checked again, which resumes
   *  the rebuild (rebuild-process 5.7). Each further failure of the same store doubles it, up to RebuildRetryMaxDelay.
   *  See StoreRebuilds.scheduleRebuildRetry. */
  val RebuildRetryInitialDelay: FiniteDuration = FiniteDuration(30, SECONDS)
  val RebuildRetryMaxDelay: FiniteDuration = FiniteDuration(30, MINUTES)


class Host(val client: AspenClient,
                   val hostId: HostId,
                   val aspenSystemId: UUID,
                   val rootDir: os.Path,
                   val ec: ExecutionContext,
                   /** Where the host's events and stores run. See HostThreading. */
                   val threading: HostThreading,
                   val objectCacheFactory: (StoreId, ExecutionContext) => ObjectCache,
                   val net: Messenger,
                   val backgroundTasks: BackgroundTaskManager,
                   /** Opens each storage device's CRL as the device loads */
                   crlFactory: CrashRecoveryLogFactory,
                   val finalizerFactory: TransactionFinalizer.Factory,
                   val txDriverFactory: TransactionDriver.Factory,
                   val heartbeatPeriod: Duration,
                   val checkStorageDevicePeriod: Duration,
                   val storeTransferService: StoreTransferService = StoreTransferService.Disabled,
                   val storeRebuildFactory: StoreRebuildFactory = StoreRebuildFactory.Filesystem,
                   /** A rebuild reads a whole store's worth of data through the client, so an
                    *  eight-store device must not start eight at once. Per destination device: each
                    *  device runs (or discards a lost copy for) at most this many rebuilds at once, so a
                    *  hung device holds only its own slots. Entries beyond this bound wait; every
                    *  completion re-checks all loaded devices and starts whatever is queued. */
                   val maxConcurrentRebuilds: Int = 2,
                   /** How often storage-devices/ is listed for newly present device directories.
                    *  Only the local directory scan runs this often. The network-reading
                    *  reconcile of every loaded device stays on checkStorageDevicePeriod. */
                   val deviceScanPeriod: Duration = Duration(10, SECONDS),
                   /** How long a device shutdown waits for the work it cancelled -- rebuilds,
                    *  transfer-in pool updates already in flight -- to stop before it closes the
                    *  device's stores anyway. See awaitShutdownWork. */
                   val shutdownWorkTimeout: Duration = Duration(60, SECONDS),
                   /** What tests replace. See Host.Seams. */
                   seams: Host.Seams = Host.Seams.default,
                   /** See TransactionHorizon. Sizes the status cache */
                   val transactionHorizon: FiniteDuration = TransactionHorizon.Horizon,
                   /** When the host's stores report slow transactions, drivers and parked reads (Frontend.slowOps) */
                   val slowOps: SlowOpPolicy = SlowOpPolicy.Default) extends Logging with RepairTarget {
  import Host._

  /** Read before any store loads, and renewed once before any can join (JoinCeiling), then every RenewPeriod below.
   *  A host whose background tasks never run (BackgroundTaskManager.NoBackgroundTaskManager, tests) cannot renew it,
   *  and a ceiling left behind would soon mute every store: it has none, unless a test supplies one and renews it */
  val joinCeiling: JoinCeiling =
    seams.joinCeiling match
      case Some(persistence) => new JoinCeiling(Some(persistence), seams.joinCeilingStep, seams.wallClockMillis)
      case None if backgroundTasks eq BackgroundTaskManager.NoBackgroundTaskManager => JoinCeiling.Unbounded
      case None =>
        new JoinCeiling(Some(new JoinCeiling.FilePersistence(rootDir)), seams.joinCeilingStep, seams.wallClockMillis)
  joinCeiling.renew()

  private val txStatusCache = new TransactionStatusCache(
    Host.txStatusCacheDuration(heartbeatPeriod, transactionHorizon), wallClockMillis = seams.wallClockMillis)

  private val localDevices = new LocalDevices()

  // It takes the DeviceControl below, whose control context its callbacks run on, but only uses it once built.
  private val clientMetadata = new ClientDeviceMetadata(deviceControl)

  // A delay expires on a BackgroundTaskManager thread; its function is posted to the control thread.
  private val controlScheduler: ControlScheduler = seams.scheduler.getOrElse(
    new BackgroundControlScheduler(backgroundTasks, fn => threading.controlEvents.execute(() => fn())))

  private val hostMetadata: DeviceMetadata = seams.metadata.getOrElse(clientMetadata)

  /** Stores have no client, so a recovered commit vote's UnackedCommits lookup reads its pool's tree through the
   *  host's, on `ec`. The Frontend's `answer` posts the result to its own store, which drops it if replaced or gone. */
  private val unackedLookup: UnackedCommitLookup = (storeId, txid, _, answer) =>
    given ExecutionContext = ec
    Future.unit
      .flatMap(_ => client.getStoragePool(storeId.poolId))
      .flatMap(_.unackedCommitsTree.get(UnackedCommitEntry.key(storeId, txid)))
      .onComplete(result => answer(result.map:
        case None => UnackedLookupResult.Absent
        case Some(vs) => UnackedLookupResult.Found(UnackedCommitEntry.decode(vs.value.bytes).incarnation)))

  /** Stores have no client, so a rebuilt store's query of its peers' held votes (Frontend.inheritedVoteLock) goes
   *  through the host's: `width - writeThreshold + 1` of the pool's other stores, given up after HeldVoteQueryDeadline
   *  (its store asks again at a later heartbeat). */
  private val heldVoteQuery: HeldVoteQuery = new HeldVoteQuery:
    def query(storeId: StoreId, answer: scala.util.Try[List[HeldVote]] => Unit): Unit =
      given ExecutionContext = ec
      Future.unit
        .flatMap(_ => client.getStoragePool(storeId.poolId))
        .flatMap: pool =>
          val ida = pool.ida
          val peers = (0 until ida.width).filter(_ != storeId.poolIndex)
            .map(i => StoreId(storeId.poolId, i.toByte)).toList
          val needed = math.min(ida.width - ida.writeThreshold + 1, peers.size)
          if needed <= 0 then
            Future.successful(Nil)
          else
            val deadline = System.nanoTime() + Host.HeldVoteQueryDeadline.toNanos
            client.heldVotes(peers, needed, () => System.nanoTime() > deadline)
        .onComplete(answer)

    override def growthScan(storeId: StoreId, mark: Set[ObjectId],
                            answer: scala.util.Try[Set[ObjectId]] => Unit): Unit =
      given ExecutionContext = ec
      Future.unit
        .flatMap(_ => StoreRepairer.inheritedGrowthScan(client, storeId, mark))
        .onComplete(answer)

  private val deviceControl: DeviceControl = new DeviceControl(
    metadata = seams.wrapMetadata.fold(hostMetadata)(wrap => wrap(hostMetadata)),
    scheduler = controlScheduler,
    backends = seams.backends.getOrElse(new DefaultBackendOpener(ec)),
    devices = localDevices,
    client = client,
    hostId = hostId,
    aspenSystemId = aspenSystemId,
    rootDir = rootDir,
    net = net,
    backgroundTasks = backgroundTasks,
    threading = threading,
    post = event => Host.this.post(event),
    crlFactory = crlFactory,
    unloadedDeviceCrl = seams.unloadedDeviceCrl,
    txStatusCache = txStatusCache,
    wrapCompletionHandler = seams.wrapIoHandler.getOrElse(identity),
    objectCacheFactory = objectCacheFactory,
    finalizerFactory = finalizerFactory,
    txDriverFactory = txDriverFactory,
    heartbeatPeriod = heartbeatPeriod,
    deviceScanPeriod = deviceScanPeriod,
    storeRebuildFactory = storeRebuildFactory,
    maxConcurrentRebuilds = maxConcurrentRebuilds,
    loadStore = seams.loadStore.getOrElse(
      (deviceId, backend, maxSliceSize, poolIDA, tier) =>
        Host.this.loadStore(deviceId, backend, maxSliceSize, poolIDA, tier)),
    tryLoadStore = seams.tryLoadStore.getOrElse(
      (sds, path, onServed) => deviceControl.loader.tryLoadStore(sds, path, onServed)),
    loadStoreById = seams.loadStoreById.getOrElse((deviceId, storeId) => Host.this.loadStoreById(deviceId, storeId)),
    warn = seams.warn.getOrElse((_, msg) => logger.warn(msg)),
    storeTransferService = storeTransferService,
    shutdownWorkTimeout = shutdownWorkTimeout,
    gossipStoreOnline = seams.gossipStoreOnline.getOrElse(storeId => deviceControl.services.gossipStoreOnline(storeId)),
    closeStoreForTransferOut = seams.closeForTransferOut.getOrElse(
      (storeId, sds) => deviceControl.transfersOut.closeForTransferOut(storeId, sds)),
    closeStoreForShutdown = seams.closeForShutdown.getOrElse(
      storeId => deviceControl.shutdown.closeForShutdown(storeId)),
    scheduleShutdownWorkTimeout = seams.scheduleShutdownWorkTimeout.getOrElse(
      (_, fn) => controlScheduler.schedule(shutdownWorkTimeout)(fn())),
    scheduleEndpointRetry = fn => controlScheduler.schedule(Duration(5, SECONDS))(fn()),
    ec = ec,
    rebuildRequestFailure = seams.rebuildRequestFailure,
    unackedLookup = seams.wrapUnackedLookup.fold(unackedLookup)(wrap => wrap(unackedLookup)),
    heldVoteQuery = heldVoteQuery,
    missingDataWait = seams.missingDataWait,
    parkedReadWait = seams.parkedReadWait,
    storeLoadedAt = seams.storeLoadedAt,
    transactionHorizon = transactionHorizon,
    wallClockMillis = seams.wallClockMillis,
    joinCeiling = joinCeiling,
    slowOps = slowOps,
    arrivedAnswerMargin = seams.arrivedAnswerMargin,
    transferUpdatesTogether = seams.transferUpdatesTogether,
    updateQueueNanos = seams.updateQueueNanos)

  private val shutdownPromise: Promise[Unit] = Promise()

  val storageDevicesDir: os.Path = rootDir / StorageDeviceManager.StorageDevicesDirName

  /** Posts `task` to each loaded store's executor, where it runs unless that store's close has started. Call on the
   *  control thread (from handleRecoveryEvent). */
  protected def onEachStore(task: Store => Unit): Unit = deviceControl.router.onEachStore(task)

  private def reconciler = deviceControl.reconciler

  // Constructed here, as the retransmit task it schedules starts with the Host.
  private val services = deviceControl.services

  /** All StoreMoved and HostEndpointChanged gossip goes through here. See HostServices. */
  private[aspen] def gossipRetransmitter: GossipRetransmitter = services.gossipRetransmitter

  // Fires on a BackgroundTaskManager thread; the retransmit reads control state, so it is posted to the control thread
  // Re-sends the StartStoreTransfer of every transfer in that has not yet completed and was last sent more than
  // 30 s ago. See StoreTransfers.retransmitPendingStarts.
  private val pendingStartTask = backgroundTasks.schedulePeriodic(Duration(30, SECONDS)):
    threading.controlEvents.execute(() => transfers.retransmitPendingStarts())

  private def transfers = deviceControl.transfers

  private val announceArrivedTask = backgroundTasks.schedulePeriodic(ArrivedStores.AnnouncePeriod):
    threading.controlEvents.execute(() => deviceControl.arrivedStores.announce())

  // Keeps the join ceiling ahead of what the stores may join. Its writes (fsyncs) run on a thread of their own
  private val joinCeilingTask = joinCeiling.renewPeriodically(backgroundTasks)

  // One dispatch step that posts each store's heartbeat to its executor
  private val heartbeatTask = backgroundTasks.schedulePeriodic(heartbeatPeriod) {
    deviceControl.router.heartbeat()
  }

  private val systemTaskHeartbeatTask = backgroundTasks.schedulePeriodic(Host.SystemTaskHeartbeatPeriod) {
    post(SystemTaskHeartbeatEvent())
  }
  
  private val checkStorageDeviceTask = backgroundTasks.schedulePeriodic(checkStorageDevicePeriod) {
    post(CheckAllDevices())
  }

  private val deviceScanTask = backgroundTasks.schedulePeriodic(deviceScanPeriod) {
    post(ScanDevices())
  }

  /** Continual repair of this host's stores. Constructed here rather than after task-executor
    * initialization: early sweeps simply find few stores, and RepairService falls back to
    * default policy for metadata that is not readable yet.
    */
  private[server] val repairService = new RepairService(client, hostId, this, backgroundTasks)(using ec)
  if seams.suspectRepairs then
    deviceControl.onSuspect = repairService.suspect

  deviceControl.copyRegistry.strict = seams.verifyCopyRegistry || seams.strictCopyRegistry
  seams.copyRename.foreach(deviceControl.moves.rename = _)

  // Posts the same jobs as every later scan, and blocks on no device. Each device it loads is checked as its load
  // applies (CheckLoadedDevice), in case operations were performed while we were down and missed the
  // CheckDeviceState messages. Once it has decided every path it listed, or at the first ScanDevices, whichever comes
  // first, it posts StoresReady: until that is handled, messages for stores not loaded get no reply
  deviceControl.discovery.startupScan(() => post(StoresReady()))
  post(InitializeTaskExecutor())

  def getTaskExecutor(): Future[TaskExecutor] = services.getTaskExecutor()

  def getServiceExecutor(): Future[DurableServiceExecutor] = services.getServiceExecutor()

  // The probes of the control executor and of each loaded store's executor. Control thread only
  private var lagProbes: Option[ExecutorLagProbes] = None

  /** Probes every second for queue lag on the control thread, on each loaded store's executor and on each of
    * `ioExecutors` (the network's event loops: NetworkPlugin.ioExecutors), logging delays of `policy.lagReportAt` or
    * more. Called by the programs that run a host, never by tests or the constructor. The timer only posts to the
    * control thread, which probes itself and submits one clock-reading runnable to each other executor. Idempotent. */
  def startLagProbes(policy: SlowOpPolicy,
                     ioExecutors: Seq[(String, java.util.concurrent.Executor)] = Nil): Unit = synchronized:
    if policy.enabled && lagProbeTask.isEmpty then
      val probes = new ExecutorLagProbes((name, executor) => ExecutorLagProbe.forPolicy(name, executor, policy))
      lagProbeTask = Some(backgroundTasks.schedulePeriodic(Duration(1, SECONDS)):
        threading.controlEvents.execute: () =>
          val current = scala.collection.mutable.ArrayBuffer[(String, AnyRef, java.util.concurrent.Executor)](
            ("aspen-control", threading, threading.controlEvents))
          deviceControl.router.forEachExecutor: (storeId, executor) =>
            current += ((s"store $storeId", executor, executor.execute(_)))
          ioExecutors.foreach((name, executor) => current += ((name, executor, executor)))
          probes.tick(current.toSeq)
      )

  private var lagProbeTask: Option[BackgroundTaskManager.ScheduledTask] = None

  /** Starts running the host's events. Until then they wait. */
  def start(): Unit = threading.start()

  /** Posts one event to the threading's control events. Store-bound work never comes through here: the hot path
   *  goes straight to the StoreRouter, which takes the dispatch hop to each store's executor. */
  private def post(event: Event): Unit =
    threading.controlEvents.execute(EventTask(this, event))

  /** Callable from any thread: reads the published HostStoreView. */
  def getDevicePath(storageDeviceId: StorageDeviceId): Option[os.Path] =
    deviceControl.currentView.devicePaths.get(storageDeviceId)

  /** Makes this host's HostState endpoint match the configured one. See HostServices.reconcileEndpoint. */
  def reconcileEndpoint(address: String,
                        dataPort: Int,
                        httpPort: Int,
                        storeTransferPort: Int): Future[Boolean] =
    services.reconcileEndpoint(address, dataPort, httpPort, storeTransferPort)

  // containsStore, getStoreIds, repairableStoreIds and isRepairable are called from other threads (the repair
  // service, the network bridge, RunningHost.stop), so each reads the published HostStoreView.

  def containsStore(storeId: StoreId): Boolean =
    deviceControl.currentView.served.contains(storeId)

  def getStoreIds: List[StoreId] = deviceControl.currentView.served.toList

  /** Stores this host can currently repair. A store mid-rebuild is already having everything
    * read, and a store transferring out is about to stop being ours; scanning either wastes the
    * load budget on work that will be redone or discarded.
    */
  def repairableStoreIds: List[StoreId] = deviceControl.currentView.repairable.toList

  /** O(1) per-entry counterpart to `repairableStoreIds`: whether the given store is currently
    * repairable on this host. Must agree with `repairableStoreIds.contains(storeId)` exactly, which it does by
    * reading the same snapshot.
    */
  def isRepairable(storeId: StoreId): Boolean = deviceControl.currentView.repairable.contains(storeId)

  /** The device the store is loaded from here, from the published HostStoreView (the repair fence) */
  override def localDevice(storeId: StoreId): Option[StorageDeviceId] =
    deviceControl.currentView.storeDevices.get(storeId)

  /** Each load of a store makes a new Store. Reads the router's concurrent map */
  override def loadedInstance(storeId: StoreId): Option[AnyRef] = deviceControl.router.get(storeId)

  override def awaitsGrowthScan(storeId: StoreId): Boolean = deviceControl.router.awaitsGrowthScan(storeId)

  /** Whether a transaction begun now is refused by no store here for want of memory of it: the startup scan has decided
   *  every device it listed, no store is being opened, and every loaded store is past its load floor, which outlasts
   *  its load by up to MaxStartLead (Frontend.loadFloorPassed). Stores left offline (a failed open awaiting its retry,
   *  a lost copy) do not count. What the bootstrap endpoint waits for before it lets clients in
   *  (BootstrapHttpServer). Callable from any thread; decided on the control thread */
  def joinsNewTransactions(): Future[Boolean] =
    val p = Promise[Boolean]()
    threading.controlEvents.execute: () =>
      p.complete(Try(deviceControl.discovery.startupScanDecided && !deviceControl.copyRegistry.anyOpening &&
        deviceControl.router.loaded.values.forall(_.frontend.loadFloorPassed)))
    p.future

  /** Called from TestNetwork's checker thread: reads the router's concurrent map. */
  def hasTransactions: Boolean = deviceControl.router.hasTransactions

  def logTransactionStatus(log: String => Unit): Unit = deviceControl.router.logTransactionStatus(log)

  /** @param maxSliceSize the store's effective slice size limit, from its StoreConfig: always set, bounded by the
    *   global object cap. None (unlimited) only in tests
    * @param poolIDA the IDA of the store's pool, from its StoreConfig (Frontend.poolIDA). None: unchecked, tests only
    * @param admissionTier the store's CRL admission lane, from its StoreConfig (Frontend.admissionTier)
    */
  def loadStore(storageDeviceId: StorageDeviceId, backend: Backend, maxSliceSize: Option[Long],
                poolIDA: Option[IDA] = None, admissionTier: AdmissionTier = AdmissionTier.Data): Future[Unit] = {
    val p = Promise[Unit]()
    post(LoadStore(storageDeviceId, backend, maxSliceSize, p, poolIDA, admissionTier))
    p.future
  }

  def loadStoreById(storageDeviceId: StorageDeviceId, storeId: StoreId): Unit =
    post(LoadStoreById(storageDeviceId, storeId))

  // The hot path: called on network threads, routed straight to the store's executor (see StoreRouter)

  def receiveTransactionMessage(msg: TxMessage): Unit =
    deviceControl.router.deliverTx(msg)

  def receiveClientRequest(msg: ClientRequest): Unit =
    deviceControl.router.deliverClient(msg)

  /** Another host's announcement of a store that arrived there. Called on any thread */
  def receiveStoreArrived(msg: StoreArrived): Unit = deviceControl.arrivedStores.heard(msg)

  def receiveHostMessage(msg: HostMessage): Unit =
    post(HostMsg(msg))

  /** Called from the repair scan's thread: reads the router's concurrent map and the store's volatile snapshots. True
    * for a store not loaded, which may hold it once loaded
    */
  def holdsTransaction(storeId: StoreId, txid: TransactionId): Boolean =
    deviceControl.router.holdsTransaction(storeId, txid)

  /** Called from the repair scan's thread: by the start's age alone (StoreRouter.mayJoinTransaction) */
  override def mayJoinTransaction(storeId: StoreId, start: HLCTimestamp): Boolean =
    deviceControl.router.mayJoinTransaction(storeId, start)

  def snapshot(storeId: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
    deviceControl.router.snapshotForRepair(storeId, pointer, p)

  def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                p: Promise[ReconcileResult]): Unit =
    deviceControl.router.reconcileForRepair(storeId, snapshot, read, p)

  /** Repairs a missed deletion on the given store. Used when the object is gone from the rest
    * of the system, leaving only the ObjectId and the storePointer bytes recorded in the pool's
    * errorTree to identify it.
    */
  def repairDelete(storeId: StoreId,
                   objectId: ObjectId,
                   storePointer: Array[Byte],
                   completion: Promise[Unit]): Unit =
    deviceControl.router.repairDelete(storeId, objectId, storePointer, completion)

  def shutdown()(using ec: ExecutionContext): Future[Unit] = {
    post(Exit())
    // Lets the control thread exit once it has handled Exit; it is not a daemon thread.
    threading.shutdown()
    // Without waiting: a hung device's threads are daemons and are never joined
    deviceControl.deviceIos.closeAll()
    services.shutdown()
    pendingStartTask.cancel()
    announceArrivedTask.cancel()
    heartbeatTask.cancel()
    synchronized(lagProbeTask).foreach(_.cancel())
    joinCeilingTask.cancel()
    systemTaskHeartbeatTask.cancel()
    checkStorageDeviceTask.cancel()
    deviceScanTask.cancel()
    repairService.cancel()
    shutdownPromise.future
  }
  
  private[aspen] def closeStore(storeId: StoreId): Future[Unit] =
    deviceControl.loader.closeStore(storeId, extractCrl = false)

  protected def addRecoveryEvent(): Unit = post(RecoveryEvent())

  /** Placeholder for mixin class to implement transaction recovery */
  protected def handleRecoveryEvent(): Unit = ()

  /** Lockstep threading: runs all posted work, returning when none is left. Any other threading runs its own work,
   *  so this returns at once, doing nothing. */
  def testingOnlyHandleEvents(): Unit = threading match
    case t: LockstepThreading =>
      t.drain()
      if seams.verifyCopyRegistry then
        val registry = deviceControl.copyRegistry
        val diskCheck = testingOnlyVerifyCopyRegistry()
        // A copy a load learned of fails too: a test that places a copy after its device's load registers it
        // (testingOnlyRescan), so any other learn is a site that placed a copy without recording it
        val problems = registry.takeRegistryErrors().toList ++ registry.takeSilenceErrors() ++
          diskCheck ++ registry.takeLearned().map(l => s"(learned) $l")
        if problems.nonEmpty then
          throw new IllegalStateException(s"Copy registry of host $hostId after a drain:\n  " +
                                          problems.mkString("\n  "))
      else if seams.strictCopyRegistry then
        val registry = deviceControl.copyRegistry
        val problems = registry.takeRegistryErrors().toList ++ registry.takeSilenceErrors()
        if problems.nonEmpty then
          throw new IllegalStateException(s"Copy registry of host $hostId after a drain, its updates threw:\n  " +
                                          problems.mkString("\n  "))
    case _ => ()

  /** Test-only, lockstep: the copy registry's disk check (HostCopies.verifyAgainstDisk), each loaded device's run as a
   *  job on its lane, and the jobs drained. A held device is not checked (its lane runs nothing). The mismatches;
   *  empty when consistent, and for any other threading */
  private[aspen] def testingOnlyVerifyCopyRegistry(): List[String] = threading match
    case t: LockstepThreading =>
      // Anything posted since the last drain runs first, so the check's records are what the drained host holds
      t.drain()
      val checks = deviceControl.copyRegistry.verifyAgainstDisk(t.isHeld)
      t.drain()
      checks.flatMap: f =>
        f.value match
          case Some(scala.util.Success(found)) => found
          case Some(scala.util.Failure(e)) => List(s"the disk check failed: $e")
          case None => Nil
    case _ => Nil

  /** Test-only, on the control thread (lockstep: the test thread): registers in the copy registry the store
   *  directories a test placed by hand on loaded device `deviceId` after its load, as the device's load registers the
   *  directories it finds (HostCopies.rescan). Returns the stores registered */
  private[aspen] def testingOnlyRescan(deviceId: StorageDeviceId): List[StoreId] =
    // The listing is read here, on the test's thread: a test seam, never a production path
    deviceControl.devices.devices.get(deviceId).toList.flatMap: sds =>
      val listing = scala.util.Try(io.github.aspen_ddp.aspen.server.host.CopyDisk.list(sds.devicePath))
      deviceControl.copyRegistry.rescan(sds, listing)

  /** Test-only, on the control thread: the drain's disk check skips loaded device `deviceId`, whose directory the
   *  test removed while the host has it loaded (a drive pulled from its running host) */
  private[aspen] def testingOnlySkipDiskCheck(deviceId: StorageDeviceId): Unit =
    deviceControl.copyRegistry.skipDiskCheck(deviceId)

  /** Test-only, on the control thread: the drain's disk check skips the copy path `path` on any loaded device, which
   *  the test moves by hand while the host runs (a directory that vanishes, or one coming back, before the host
   *  re-reads it: HostCopies.reread) */
  private[aspen] def testingOnlySkipDiskCheckAt(path: os.Path): Unit =
    deviceControl.copyRegistry.skipDiskCheckAt(path)

  /** The components, for tests. */
  private[aspen] def control: DeviceControl = deviceControl

  /** Runs on the control thread (lockstep: the draining test thread). */
  private def handleEvent(event: Event): Unit =
    event match {

      case HostMsg(msg) => msg match
        case m: StartStoreTransfer => deviceControl.transfersOut.startOut(m)
        case m: CheckStorageDevice => reconciler.handleCheckMessage(m)
        case m: (ServiceMessage | ExecuteSystemTask | DeliverSystemTaskMessage) => services.deliver(m)
        case m: ArrivedStoreStatusRequest => deviceControl.arrivedStores.answer(m.request)
        case m: StoreSweptQuery =>
          net.sendHostResponse(StoreSweptReply(m.fromClient, hostId, m.queryId, m.storeId,
                                               repairService.isSwept(m.storeId)))
      
      case RecoveryEvent() =>
        handleRecoveryEvent()

      case e: LoadStore =>
        deviceControl.loader.handleLoad(e)

      case e: BackendFailed =>
        deviceControl.rebuilds.handleBackendFailed(e)

      case e: StoreFailStopped =>
        deviceControl.rebuilds.handleFailStopped(e)

      case e: BackendOpened =>
        deviceControl.loader.handleBackendOpened(e)

      case e: UnloadFailedStore =>
        deviceControl.loader.handleUnloadFailed(e)

      case e: SaveFileRemovalFailed =>
        deviceControl.loader.handleSaveFileRemovalFailed(e)

      case e: LoadStoreById =>
        deviceControl.loader.handleLoadById(e)

      case SystemTaskHeartbeatEvent() =>
        services.systemTaskHeartbeat()

      case CheckAllDevices() => reconciler.checkAll()

      case e: DeviceOwnershipResolved =>
        deviceControl.discovery.handleOwnershipResolved(e)

      case ScanDevices() => reconciler.scan()

      case e: DeviceJobDone => e.apply()

      case CheckLoadedDevice(id) => reconciler.checkStorageDevice(id)

      case CheckDeviceHealth() => deviceControl.health.check()

      case StoresReady() =>
        deviceControl.router.markReady()

      case InitializeTaskExecutor() =>
        services.initializeTaskExecutor()

      case e: ShutdownStore =>
        deviceControl.loader.handleClose(e)
        
      case null => // nothing to do
      
      case _:Exit =>
        shutdownPromise.success(())
    }
}

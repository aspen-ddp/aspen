package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy}
import io.github.aspen_ddp.aspen.server.Host
import io.github.aspen_ddp.aspen.server.transfer.StoreTransferService
import io.github.aspen_ddp.aspen.server.crl.{AdmissionTier, CrashRecoveryLog, CrashRecoveryLogFactory}
import io.github.aspen_ddp.aspen.server.network.Messenger
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildingStore, StoreRebuildFactory}
import io.github.aspen_ddp.aspen.server.store.{Frontend, HeldVoteQuery, UnackedCommitLookup}
import io.github.aspen_ddp.aspen.server.store.backend.{Backend, BackendOpener, CompletionHandler}
import io.github.aspen_ddp.aspen.server.store.cache.ObjectCache
import io.github.aspen_ddp.aspen.server.transaction.{TransactionDriver, TransactionFinalizer, TransactionStatusCache}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Duration, FiniteDuration}

/** Runs only on the control thread. See HostThreading.scala.
 *
 *  What the classes extracted from Host share: the host's identity and services, the seams that tests replace, and
 *  the loaded devices. Each component takes the DeviceControl as its only constructor parameter and is added here as
 *  a lazy val, which lets components refer to each other without construction-order cycles.
 *
 *  The only given context is `threading.control`, which every component imports (`import ctx.given`), so
 *  every Future callback in device management runs on the control thread. `ec` is the host's general-purpose
 *  context: it is never a given, and only work deliberately run elsewhere names it. `post` hands an event to the
 *  host's HostThreading.
 *
 *  `currentView` is the one piece of control state other threads may read: an immutable HostStoreView, republished
 *  by `publishView` after every change to what it reflects.
 *
 *  The function-valued parameters from `loadStore` on are the callbacks a test replaces through Host.Seams. */
final class DeviceControl(val metadata: DeviceMetadata,
                          val scheduler: ControlScheduler,
                          val backends: BackendOpener,
                          val devices: LocalDevices,
                          val client: AspenClient,
                          val hostId: HostId,
                          val aspenSystemId: UUID,
                          val rootDir: os.Path,
                          val net: Messenger,
                          val backgroundTasks: BackgroundTaskManager,
                          val threading: HostThreading,
                          val post: Host.Event => Unit,
                          /** Opens each device's CRL as the device loads */
                          val crlFactory: CrashRecoveryLogFactory,
                          /** The CRL of stores loaded onto a device this host has not loaded (Host.Seams) */
                          val unloadedDeviceCrl: Option[CrashRecoveryLog],
                          val txStatusCache: TransactionStatusCache,
                          /** Wraps each backend's completion handler (a test seam; production: identity). */
                          val wrapCompletionHandler: CompletionHandler => CompletionHandler,
                          val objectCacheFactory: (StoreId, ExecutionContext) => ObjectCache,
                          val finalizerFactory: TransactionFinalizer.Factory,
                          val txDriverFactory: TransactionDriver.Factory,
                          val heartbeatPeriod: Duration,
                          val deviceScanPeriod: Duration,
                          val storeRebuildFactory: StoreRebuildFactory,
                          val maxConcurrentRebuilds: Int,
                          val loadStore: (StorageDeviceId, Backend, Option[Long], Option[IDA], AdmissionTier) => Future[Unit],
                          val tryLoadStore: (LocalStorageDeviceState, os.Path, Option[() => Unit]) => Unit,
                          val loadStoreById: (StorageDeviceId, StoreId) => Unit,
                          val warn: (os.Path, String) => Unit,
                          val storeTransferService: StoreTransferService,
                          val shutdownWorkTimeout: Duration,
                          val gossipStoreOnline: StoreId => Unit,
                          val closeStoreForTransferOut: (StoreId, LocalStorageDeviceState) => Future[Unit],
                          val closeStoreForShutdown: StoreId => Future[Unit],
                          val scheduleShutdownWorkTimeout: (StorageDeviceId, () => Unit) => Unit,
                          val scheduleEndpointRetry: (() => Unit) => Unit,
                          /** The host's general-purpose context: stores' transaction drivers and client
                           *  transactions run on it. Never a given. */
                          val ec: ExecutionContext,
                          /** A failure for StoreRebuilds.requestRebuild to report instead of running its flip (a test
                           *  seam, Host.Seams.rebuildRequestFailure) */
                          val rebuildRequestFailure: StoreId => Option[Throwable] = _ => None,
                          /** Looks up recovered commit votes in their pools' UnackedCommits trees, for the stores */
                          val unackedLookup: UnackedCommitLookup = UnackedCommitLookup.Never,
                          /** Asks a rebuilt store's peers for their held votes (Frontend.inheritedVoteLock) */
                          val heldVoteQuery: HeldVoteQuery = HeldVoteQuery.Never,
                          /** How long the stores' Txs wait for a client's prepare (Frontend.missingDataWait) */
                          val missingDataWait: Duration = Frontend.MissingDataWait,
                          /** How long the stores' parked re-reads wait (Frontend.parkedReadWait). A test seam */
                          val parkedReadWait: FiniteDuration = Frontend.ParkedReadWait,
                          /** How long after its start the stores join a transaction (Frontend.horizon) */
                          val transactionHorizon: FiniteDuration = TransactionHorizon.Horizon,
                          /** The load time a store being loaded records (Frontend.loadedAt), by store. None: now. A
                            * test seam (Host.Seams.storeLoadedAt)
                            */
                          val storeLoadedAt: StoreId => Option[Long] = _ => None,
                          /** The host's join ceiling, which its stores join below (Frontend.joinCeiling) */
                          val joinCeiling: JoinCeiling = JoinCeiling.Unbounded,
                          /** When the stores report slow operations (Frontend.slowOps) */
                          val slowOps: SlowOpPolicy = SlowOpPolicy.Default,
                          /** The host's wall clock, which its stores use (Frontend.wallClockMillis). A test seam
                            * (Host.Seams.wallClockMillis)
                            */
                          val wallClockMillis: () => Long = () => System.currentTimeMillis(),
                          /** By how much a transaction must be past every store's freeze before an arrived copy answers
                            * for it (ArrivedStores.answerLimit). A test seam (Host.Seams.arrivedAnswerMargin) */
                          arrivedAnswerMargin: FiniteDuration = RebuildingStore.AcceptorSinceMargin,
                          /** No TransferUpdateQueue. A test seam (Host.Seams.transferUpdatesTogether) */
                          val transferUpdatesTogether: Boolean = false,
                          /** The clock of the TransferUpdateQueue. A test seam (Host.Seams.updateQueueNanos) */
                          val updateQueueNanos: () => Long = () => System.nanoTime()):
  given ExecutionContext = threading.control

  /** Every device's DeviceIo (control-owned), built over this host's threading */
  lazy val deviceIos: DeviceIos = new DeviceIos(threading, rootDir)
  lazy val router: StoreRouter = new StoreRouter(this)
  lazy val loader: StoreLoader = new StoreLoader(this)
  lazy val discovery: DeviceDiscovery = new DeviceDiscovery(this)
  lazy val transfers: StoreTransfers = new StoreTransfers(this)
  lazy val transfersOut: StoreTransfersOut = new StoreTransfersOut(this)
  lazy val arrivedStores: ArrivedStores = new ArrivedStores(this, arrivedAnswerMargin)
  lazy val rebuilds: StoreRebuilds = new StoreRebuilds(this)
  lazy val copies: StoreCopies = new StoreCopies(this)
  lazy val shutdown: DeviceShutdown = new DeviceShutdown(this)
  lazy val reconciler: DeviceReconciler = new DeviceReconciler(this)
  lazy val services: HostServices = new HostServices(this)
  lazy val copyRegistry: HostCopies = new HostCopies(this)
  lazy val moves: CopyMoves = new CopyMoves(this)
  lazy val health: DeviceHealthJudge = new DeviceHealthJudge(this)
  /** Writes each device's health into its StorageDeviceState record for the judge (a seam: tests set a fake) */
  private[server] var healthPublisher: DeviceHealthPublisher = new ClientDeviceHealthPublisher(client, hostId)

  /** Told of each object an abort vote of a store suspects its copy is behind on (Frontend.onSuspect), on the stores'
   *  executors. The Host sets it once its repair service exists, when stores may already run; until then a report does
   *  nothing */
  @volatile private[server] var onSuspect: (StoreId, ObjectId) => Unit = (_, _) => ()

  /** Delivers the outcome of `job` (a management-lane job) to `apply` as a posted control event, Host.DeviceJobDone,
   *  never inline in whichever thread completes it. `apply` must recheck that the device, path or copy the job was
   *  for is still the one it was submitted for, and treat `DeviceIo.Cancelled` as nothing having happened */
  def onControl[T](what: String, job: JobHandle[T], discovery: Boolean = false)(apply: scala.util.Try[T] => Unit): Unit =
    onControlFuture(what, job.future, discovery)(apply)

  /** onControl for a lane job's Future (a TransferLane's run, say) */
  def onControlFuture[T](what: String, f: Future[T], discovery: Boolean = false)
                        (apply: scala.util.Try[T] => Unit): Unit =
    f.onComplete(r => post(Host.DeviceJobDone(what, () => apply(r), discovery)))(using ExecutionContext.parasitic)

  @volatile private var view: HostStoreView = HostStoreView.Empty

  /** The latest snapshot published by the control thread. Safe to read from any thread. */
  def currentView: HostStoreView = view

  /** Rebuilds the snapshot from the router's maps, the copy registry's derived repairability and the loaded devices,
   *  and publishes it. Called on the control thread after every change to any of them (HostCopies.onChange). */
  private[server] def publishView(): Unit =
    val loaded = router.loaded
    view = HostStoreView.of(loaded.keySet, router.silentStores, loaded.keySet.filter(copyRegistry.repairable),
      devices.devices.map((id, sds) => id -> sds.devicePath), loaded.map((id, s) => id -> s.storageDeviceId))

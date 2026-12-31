package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.client.ObjectState as ClientObjectState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ObjectPointer, ReadError}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.server.Host
import io.github.aspen_ddp.aspen.server.crl.{CrlClosed, CrlFailed, StoreRecoveryState}
import io.github.aspen_ddp.aspen.server.repair.StoreNotHosted
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot, Store}
import io.github.aspen_ddp.aspen.server.store.backend.CompletionHandler
import scribe.Logging

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

object StoreRouter:
  /** A loaded store and the executor it runs on. A store loaded again gets a new Entry.
   *
   *  `closed` is confined to the executor: the store's close (or its replacement by a reload) sets it there, so tasks
   *  queued ahead of the close still run against the open store (spec section 5) and tasks queued behind it never
   *  reach it. `closing` is set on the executor when the close starts and read by I/O completions as they are
   *  posted: those that see it set are dropped, and those that see it clear are delivered unless they reach the
   *  executor after the close's own task (StoreLoader.startClose). An asynchronous backend's completion can check
   *  just before the close starts and be queued just after it, and is then dropped: that is a lost message, which
   *  spec section 5 allows. */
  final class Entry(val store: Store, val executor: StoreExecutor):
    var closed: Boolean = false
    @volatile var closing: Boolean = false

/** The loaded stores, and the delivery of messages, I/O completions and repairs to them (spec section 4).
 *
 *  The map of loaded stores and the set of silent stores are concurrent: only the control thread writes them, and
 *  any thread may read them. Every write republishes the host's HostStoreView.
 *
 *  Work for a store reaches it in one of two ways:
 *  - From a foreign thread (network, timer, CRL callback): `post` and the `deliver*`, `repair*` and
 *    `heartbeat` methods built on it. One `threading.dispatch` step looks the store up, then hands the task to the
 *    store's executor, where it runs unless the store's close has started there. I/O completions skip the lookup:
 *    each backend's handler is bound to its entry (`completionHandler`). In production the dispatch step
 *    runs on the calling thread; in lockstep it is the one queued item, and the executor runs inline when it is
 *    drained, as the host's event loop did.
 *  - From the control thread: `onStore` and `onEachStore`, straight to the executor with no dispatch step, and any
 *    result returned through a Future whose callbacks name the control context.
 *
 *  A store that is not loaded but is silent is not answered: a message for it is dropped instead of answered with an
 *  UnknownStore reply, so clients retransmit rather than being told the store is not here and dropping its location.
 *  Silence is derived (HostCopies.silence): a store is silent while a copy of it on a loaded device (any phase, being
 *  opened, closed or retired), its rebuild, create or transfer in, a declared-missing mark, an unloaded device's last
 *  tree entry or a device awaiting its ownership decision names it, unless a copy is served. The copy registry sets
 *  the mark (`setSilent`) after every change to what it derives from (HostCopies.onChange); nothing else writes it.
 *  `remove` marks the store silent before it leaves the map, so any thread that finds it gone also finds it silent
 *  until the registry's recompute, which keeps it so while its copy closes. */
class StoreRouter(ctx: DeviceControl) extends Logging:
  import StoreRouter.Entry

  private val stores = new ConcurrentHashMap[StoreId, Entry]()
  private val silent: java.util.Set[StoreId] = ConcurrentHashMap.newKeySet[StoreId]()
  // crl_save.log files whose removal after their load failed (crlLoaded), so may not be durable: written on store
  // executors, read on the control thread. Lost at a restart, whose load finds a file brought back by a crash and
  // loads it again, harmlessly: the store served nothing since it was written
  private val saveFileRemovals: java.util.Set[os.Path] = ConcurrentHashMap.newKeySet[os.Path]()

  /** Set (markReady) by a control event the startup device scan posts once it has decided every path it listed, each
   *  device it loads attached (so its stores are silent until served), or at the first ScanDevices if a path is still
   *  undecided (DeviceDiscovery.startupScan). Until then a message for a store not loaded is dropped silently rather than
   *  answered UnknownStore/StoreNotFound: production dispatch is inline, and traffic arriving between the network
   *  starting and the host's start would otherwise be told that stores about to load are not here, costing clients
   *  re-reads, location-cache drops and missed-update marks at every host start. Silence makes them retry, as for an
   *  offline store. */
  @volatile private var ready = false

  /** Called on the control thread once the stores found at startup have been loaded (their LoadStores handled). */
  private[server] def markReady(): Unit = ready = true

  /** Whether a message for a store that is not loaded should be answered UnknownStore: never while starting, nor for
   *  a store installed (by the time a close or reload made the message miss it), nor a silent one. */
  private[host] def answersUnknown(storeId: StoreId): Boolean =
    ready && !stores.containsKey(storeId) && !silent.contains(storeId)

  /** Runs `task` on the store's executor if it is loaded, unless its close has started there by then. */
  def post(storeId: StoreId)(task: Store => Unit): Unit = route(storeId, () => ())(task)

  /** `post`, with `missing` run instead of the task when the store is not installed: in the dispatch step if it is
   *  not loaded, or on its executor if its close started in between. Exactly one of the two runs. */
  private def route(storeId: StoreId, missing: () => Unit)(task: Store => Unit): Unit =
    ctx.threading.dispatch.execute: () =>
      val entry = stores.get(storeId)
      if entry == null then
        missing()
      else
        entry.executor.execute: () =>
          if ! entry.closed then
            task(entry.store)
          else
            missing()

  /** One dispatch step that runs `onEachStore`. Callable from any thread. */
  private def postToEachStore(task: Store => Unit): Unit =
    ctx.threading.dispatch.execute(() => onEachStore(task))

  /** Posts `task` to each loaded store's executor, where it runs unless that store's close has started. Called on the
   *  control thread or in a dispatch step. */
  def onEachStore(task: Store => Unit): Unit =
    stores.values.forEach: entry =>
      entry.executor.execute: () =>
        if ! entry.closed then
          task(entry.store)

  /** Calls `f` with each loaded store's id and executor. Used to probe executor queue lag: the caller may only submit
   *  tiny runnables to the executors. Called on the control thread. */
  def forEachExecutor(f: (StoreId, StoreExecutor) => Unit): Unit =
    stores.values.forEach(entry => f(entry.store.storeId, entry.executor))

  /** Control side: runs `f` on the store's executor unless its close has started there, and completes with its
   *  result, or None if the store is not loaded or its close started first. */
  def onStore[T](storeId: StoreId)(f: Store => T): Future[Option[T]] =
    Option(stores.get(storeId)) match
      case None => Future.successful(None)
      case Some(entry) =>
        val p = Promise[Option[T]]()
        entry.executor.execute: () =>
          if ! entry.closed then
            try p.success(Some(f(entry.store)))
            catch case NonFatal(t) => p.failure(t)
          else
            p.success(None)
        p.future

  /** The completion handler of `entry`'s backend, set before the entry is installed. It never looks in the map: a
   *  completion arriving after `remove` but before the close starts on the executor belongs to I/O the still-open
   *  store issued (reads queued ahead of the close), so it is delivered; those arriving after the close has
   *  started there are dropped (spec section 5). The check and the enqueue are not atomic, so one that checks just
   *  before the close starts and is queued just after it is dropped too, as a lost message would be. One dispatch
   *  step, then the executor: in lockstep it is one queued item, as the host's IOCompletion event was. */
  private[host] def completionHandler(entry: Entry): CompletionHandler = op =>
    ctx.threading.dispatch.execute: () =>
      if ! entry.closing then
        entry.executor.execute: () =>
          if ! entry.closed then
            entry.store.frontend.backendOperationComplete(op)

  def deliverTx(msg: TxMessage): Unit =
    val unknown = () =>
      if answersUnknown(msg.to) then
        val reply = TxUnknownStore(msg.from, msg.to, msg.transactionId)
        ctx.net.sendTransactionMessage(reply)
    route(msg.to, unknown)(_.receiveTransactionMessage(msg))

  def deliverClient(msg: ClientRequest): Unit = msg match
    case r: Read =>
      val unknown = () =>
        if answersUnknown(r.toStore) then
          val msg = ReadResponse(
            r.fromClient,
            r.toStore,
            r.readUUID,
            HLCTimestamp.now,
            Left(ReadError.StoreNotFound)
          )
          ctx.net.sendClientResponse(msg)
      route(r.toStore, unknown): store =>
        if r.objectPointer.poolId == store.storeId.poolId then
          store.frontend.readObjectForNetwork(r.fromClient, r.readUUID, r.objectPointer, r.readType, r.awaitCommit)


    case r: CurrentAllocationsRequest =>
      // Tx state is the store's: answered on its executor. An unknown store says nothing, so it counts toward no
      // rebuild's quorum
      route(r.toStore, () => ())(_.frontend.receiveCurrentAllocationsRequest(r))

    // Write holds (hot-object repair) are the store's state: handled on its executor. An unknown store says nothing:
    // it holds nothing, and the repairer counts it as not held
    case r: OpenWriteHold => route(r.toStore, () => ())(_.frontend.receiveOpenWriteHold(r))
    case r: AdmitWrites => route(r.toStore, () => ())(_.frontend.receiveAdmitWrites(r))
    case r: ReleaseWriteHold => route(r.toStore, () => ())(_.frontend.receiveReleaseWriteHold(r))

    case s: TransactionCompletionQuery =>
      // Reads only the thread-safe txStatusCache, so it is answered in the dispatch step
      ctx.threading.dispatch.execute: () =>
        if stores.containsKey(s.toStore) then
          val isComplete = ctx.txStatusCache.getStatus(s.transactionId) match
            case None => false
            case Some(e) => e.status match
              case TransactionStatus.Unresolved => false
              case _ => true
          val r = TransactionCompletionResponse(s.fromClient, s.toStore, s.queryUUID, isComplete)
          ctx.net.sendClientResponse(r)

  // A repair aimed at a store that left between the sweep selecting it and the task running fails. Leaving the
  // promise open would strand the scan that awaits it, and with it the sweep's single-flight slot -- repair would
  // stop host-wide until the process restarts. Failing also leaves the errorTree entry in place for the store's new
  // host.

  def snapshotForRepair(storeId: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
    val notHosted: () => Unit = () =>
      logger.debug(s"Ignoring repair snapshot of ${pointer.id}: store $storeId is not hosted here")
      p.failure(StoreNotHosted(storeId))
    route(storeId, notHosted)(_.snapshotForRepair(pointer, p))

  def reconcileForRepair(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                         p: Promise[ReconcileResult]): Unit =
    val notHosted: () => Unit = () =>
      logger.debug(s"Ignoring repair of ${read.pointer.id}: store $storeId is not hosted here")
      p.failure(StoreNotHosted(storeId))
    route(storeId, notHosted)(_.reconcileForRepair(snapshot, read, p))

  def repairDelete(storeId: StoreId, objectId: ObjectId, storePointer: Array[Byte], completion: Promise[Unit]): Unit =
    val notHosted: () => Unit = () =>
      // Must fail, not succeed. Succeeding would tell the caller the slice was deleted, and
      // the caller would drop the errorTree entry -- leaving the object on the departed
      // store with no record that it needs removing.
      logger.debug(s"Ignoring repair deletion of $objectId: store $storeId is not hosted here")
      completion.failure(StoreNotHosted(storeId))
    route(storeId, notHosted)(_.repairDelete(objectId, storePointer, completion))

  /** One dispatch step that posts `store.heartbeat()` to each loaded store's executor. */
  def heartbeat(): Unit = postToEachStore: store =>
    store.heartbeat()
    heartbeats.computeIfAbsent(store.storeId, _ => new java.util.concurrent.atomic.LongAdder).increment()

  // Heartbeats each store has run on its executor (heartbeat): one increment per store per heartbeat period, read by
  // tests to see a host's heartbeats continue
  private val heartbeats = new ConcurrentHashMap[StoreId, java.util.concurrent.atomic.LongAdder]()

  /** How many heartbeats store `storeId` has run on its executor. Any thread */
  private[aspen] def heartbeatsRun(storeId: StoreId): Long = Option(heartbeats.get(storeId)).map(_.sum).getOrElse(0L)

  /** `store` was built with its recovery deferred (Frontend.deferRecovery) and the CRL holds its state. On its
   *  executor, if it is still the store installed: recovers its transactions. Its transaction messages are held
   *  until then */
  private[host] def recoverDeferred(store: Store): Unit =
    route(store.storeId, () => ()): installed =>
      if installed eq store then
        readAndRecover(installed)

  /** On `store`'s executor: asks the CRL for the store's state without blocking (readStoreState), then recovers from
   *  it on the executor if the store is still installed. Asked from the executor, the read queues behind every CRL
   *  save the tasks ahead of it issued, a replaced store's included (install). The store holds its transaction
   *  messages until it recovers, so it saves nothing in between. A failed read fail-stops it as a failed recovery
   *  does, unless the CRL itself died (CrlFailed) or was shut down (CrlClosed): that is the device's failure, not the
   *  store's, whose state the CRL files still hold for a restart (crash-recovery-log 5.10). The store is left
   *  holding its messages, unmarked, for the device's unload (DeviceShutdown.crlFailed) or the shutdown that closed
   *  the CRL to close */
  private def readAndRecover(store: Store): Unit =
    val failed: Throwable => Unit =
      case err @ (_: CrlFailed | _: CrlClosed) =>
        logger.warn(s"Store ${store.storeId} could not read its transactions: its device's CRL is out of service. " +
                    s"Left unrecovered for the device's unload to close: $err")
      case err =>
        logger.error(s"Store ${store.storeId} failed to read its transactions from its CRL: $err")
        ctx.post(Host.StoreFailStopped(store, err, StoreRebuilds.RecoveryFailed))
    // The default readStoreState reads getFullRecoveryState inline, which may throw
    val read =
      try store.crl.readStoreState(store.storeId)
      catch case NonFatal(err) => Future.failed(err)
    read.value match
      // Already answered (a CRL whose read does not block): recovered in this task, still the store installed
      case Some(Success(trs)) => recoverOrFail(store, trs)
      case Some(Failure(err)) => failed(err)
      case None =>
        read.onComplete {
          case Failure(err) => failed(err)
          case Success(trs) =>
            route(store.storeId, () => ()): installed =>
              if installed eq store then
                recoverOrFail(installed, trs)
        }(using ExecutionContext.parasitic)

  /** Recovers `store`'s transactions and applied stubs from `trs`, on its executor. A recovery that throws may have recreated only some
   *  of them: the store keeps holding its messages and dropping reads (Frontend.awaitRecovery stays set) and is
   *  fail-stopped on the control thread (StoreRebuilds.handleFailStopped) */
  private def recoverOrFail(store: Store, trs: StoreRecoveryState): Unit =
    try
      store.frontend.recover(trs)
    catch
      case NonFatal(err) =>
        logger.error(s"Store ${store.storeId} failed to recover its transactions from its CRL: $err")
        ctx.post(Host.StoreFailStopped(store, err, StoreRebuilds.RecoveryFailed))

  /** The CRL holds the state loaded from `store`'s crl_save.log, or the file's earlier removal may not be durable
   *  (saveFileRemovalPending). On its executor, if it is still the store installed: submits the removal of the save
   *  file as a `SaveFile` job on the store's device lane (`StoreDisk.removeSaveFile`: durable, forcing its directory
   *  even when the file is already absent, as an earlier attempt may have unlinked it and failed to force), so the
   *  executor does no device I/O. The job's result returns to the executor, where, if the store is still the one
   *  installed, a success recovers its transactions and a failure fails `p` and posts SaveFileRemovalFailed. A save
   *  file brought back by a crash would be loaded again over newer device-CRL state. A failed removal means the store
   *  has not recovered, so has served nothing, and the device CRL holds exactly what the file held; StoreLoader
   *  unloads it keeping those entries and retries its load. The store stays unrecovered (its messages held) while the
   *  job waits, and a hung device stalls only its own stores. `p` is completed either way. A store closed or replaced
   *  meanwhile keeps its save file, which its close rewrote, and recovers from it when next loaded. */
  private[host] def crlLoaded(store: Store, saveFile: os.Path, p: Promise[Unit]): Unit =
    route(store.storeId, () => { p.success(()); () }): installed =>
      if installed eq store then
        def removed(result: Try[Unit]): Unit =
          result match
            case Success(_) =>
              readAndRecover(installed)
              p.success(())
            case Failure(err) =>
              logger.error(s"Store ${store.storeId} failed to remove its loaded crl_save.log durably. Unloading " +
                           s"it and retrying its load at the device scans. $saveFile. Error: $err")
              ctx.post(Host.SaveFileRemovalFailed(store.storeId, store))
              p.failure(err)
        store.deviceIo match
          // Every Store StoreLoader builds has a lane; a stand-in without one has no save file to remove
          case None => removed(Failure(IllegalStateException(s"Store ${store.storeId} has no device lane")))
          case Some(io) =>
            val job = io.submit(JobKind.SaveFile, Some(store.storeId))(StoreDisk.removeSaveFile(saveFile))
            job.future.onComplete { result =>
              // Recorded as the job ends (parasitic: on its own thread), before the store sees the result
              result match
                case Success(_) => saveFileRemovals.remove(saveFile)
                case Failure(_) => saveFileRemovals.add(saveFile)
              // Back on the store's executor, where the store may have been closed or replaced meanwhile
              route(store.storeId, () => { p.success(()); () }): nowInstalled =>
                if nowInstalled eq store then removed(result) else p.success(())
            }(using ExecutionContext.parasitic)
      else
        p.success(())

  /** Whether a load of the store whose crl_save.log is `saveFile` must remove it durably before recovering, even if
   *  it is absent: an earlier removal failed (crlLoaded). Any thread. */
  private[host] def saveFileRemovalPending(saveFile: os.Path): Boolean = saveFileRemovals.contains(saveFile)

  /** The store as loaded now: a new object with every load. Callable from any thread */
  def get(storeId: StoreId): Option[Store] = Option(stores.get(storeId)).map(_.store)

  /** The store's entry, if it is loaded */
  private[host] def entry(storeId: StoreId): Option[Entry] = Option(stores.get(storeId))

  /** Whether the copy registry derives the store silent (HostCopies.silence): not served, and named by some copy,
   *  work or device here. Control thread */
  def isOffline(storeId: StoreId): Boolean = ctx.copyRegistry.silence(storeId).isInstanceOf[Silence.Silent]

  /** Whether store `storeId` holds transaction `txid`, or may. True for a store not loaded here: it may be served again
    * at once, holding the transaction from its CRL state. Callable from any thread (the repair scan):
    * Store.holdsTransaction reads volatile snapshots
    */
  def holdsTransaction(storeId: StoreId, txid: TransactionId): Boolean =
    Option(stores.get(storeId)).forall(_.store.holdsTransaction(txid))

  /** Whether store `storeId` may join a transaction started at `start` now or in any later life on this host: it
    * started within the horizon. By age alone, loaded or not. A loaded store may refuse the transaction now, by its
    * load floor, and join it once loaded again, as the floor of that load may be lower (Frontend.loadFloorMillis). But
    * every life's floor is at least the horizon before now, on this same clock (Frontend.forgetFloorMillis), so what is
    * below that is refused for good. Callable from any thread
    */
  def mayJoinTransaction(storeId: StoreId, start: HLCTimestamp): Boolean =
    start.wallTime >= ctx.wallClockMillis() - ctx.transactionHorizon.toMillis

  /** Whether a loaded store was rebuilt and its inherited-growth scan has yet to succeed. Callable from any thread:
    * Frontend.awaitsGrowthScan reads a volatile field */
  def awaitsGrowthScan(storeId: StoreId): Boolean = get(storeId).exists(_.frontend.awaitsGrowthScan)

  /** Callable from any thread (TestNetwork's checker thread): Store.hasTransactions reads a volatile snapshot. */
  def hasTransactions: Boolean = stores.values.asScala.exists(_.store.hasTransactions)

  def logTransactionStatus(log: String => Unit): Unit = stores.values.forEach(_.store.logTransactionStatus(log))

  /** A snapshot of the loaded stores, by id */
  private[aspen] def loaded: Map[StoreId, Store] = stores.asScala.view.mapValues(_.store).toMap

  /** A snapshot of the stores marked silent */
  private[server] def silentStores: Set[StoreId] = silent.asScala.toSet

  /** Sets the store's silent mark as the copy registry derives it (HostCopies.onChange, its only caller) */
  private[host] def setSilent(storeId: StoreId, isSilent: Boolean): Unit =
    if isSilent then silent.add(storeId) else silent.remove(storeId)

  /** `install` of a new entry, for a store whose backend needs no completion handler bound to it (tests). */
  private[host] def install(store: Store, executor: StoreExecutor): Unit = install(new Entry(store, executor))

  /** Makes the entry's store loaded, its copy Served. From here on only the executor touches
   *  the store: the map's put is the happens-before edge for everything the control thread did to it first. */
  private[host] def install(entry: Entry): Unit =
    val store = entry.store
    val replaced = stores.put(store.storeId, entry)
    // A reload over a loaded store, with no close: its queued tasks run, later ones skip it. Its object cache view is
    // cleared here, on its executor, behind those tasks: the view's bytes belong to that executor. It is closed there
    // too. What its transactions were counted for stays counted, retained for the store, until the new store's recovery
    // has counted the same records and releases it (Frontend.recoverState; crash-recovery-log 6.1). A backend the
    // new store reuses is left open, but the old store's drivers stop either way, as in the
    // crash a reload over the same backend stands for (TestNetwork.restartStore).
    //
    // The new store's recovery reads its state from the CRL after every save the old store issued: a reload keeps the
    // executor (StoreLoader), the old store saves only from tasks on it, and the read (StoreRouter.readAndRecover) is
    // issued from a task queued behind this one, and the CRL answers it behind the saves queued before it. Nothing
    // reaches the old store after this task: routed tasks find `closed`, its Frontend's posts find another store
    // installed (Store's `post`), its backend's completions find `closed`, and its CRL completions run on the CRL's
    // completion thread only to send or to post. So no save of the old store follows the read, and no record of it is left out
    // of what the new store counts
    if replaced != null then
      replaced.executor.execute: () =>
        replaced.closing = true
        replaced.closed = true
        replaced.store.objectCache.clear()
        replaced.store.frontend.retainAdmissions()
        replaced.store.shutdownDrivers()
        if replaced.store.backend ne store.backend then
          replaced.store.close().failed.foreach(t =>
            logger.warn(s"Failed to close the replaced store ${store.storeId}: $t"))(
            using scala.concurrent.ExecutionContext.parasitic)
    // Its copy's record is Served, so the store is not silent
    ctx.copyRegistry.installed(store.storageDeviceId, store.storeId, store.backend.path)
    ctx.copyRegistry.onChange(store.storeId)

  /** Marks the store silent, then unloads it, returning the entry it had. Its copy is Closing until the close ends,
   *  which keeps it silent */
  private[host] def remove(storeId: StoreId): Option[Entry] =
    silent.add(storeId)
    val removed = Option(stores.remove(storeId))
    removed.foreach(e => ctx.copyRegistry.removedFromRouter(e.store.storageDeviceId, storeId))
    ctx.copyRegistry.onChange(storeId)
    removed

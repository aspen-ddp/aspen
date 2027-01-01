package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.server.host.{DeviceIo, JoinCeiling}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.HLCTimestamp

import com.github.blemale.scaffeine.Scaffeine
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ObjectPointer}
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionHorizon, TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy, SlowOpReport}
import io.github.aspen_ddp.aspen.server.crl.{AdmissionTier, CrashRecoveryLog, CrlAdmission}
import io.github.aspen_ddp.aspen.server.network.Messenger
import io.github.aspen_ddp.aspen.server.store.backend.Backend
import io.github.aspen_ddp.aspen.server.store.cache.ObjectCache
import io.github.aspen_ddp.aspen.server.transaction.{FinalizationStall, FinalizationStallReport, TransactionDriver, TransactionFinalizer, TransactionStatusCache, Tx}
import scribe.Logging
import io.github.aspen_ddp.aspen.client.ObjectState as ClientObjectState
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceId

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.*

class Store(val storageDeviceId: StorageDeviceId,
            val executionContext: ExecutionContext,
            val backend: Backend,
            val objectCache: ObjectCache,
            val net: Messenger,
            val backgroundTasks: BackgroundTaskManager,
            val crl: CrashRecoveryLog,
            val txStatusCache: TransactionStatusCache,
            val finalizerFactory: TransactionFinalizer.Factory,
            val txDriverFactory: TransactionDriver.Factory,
            val txHeartbeatTimeout: Duration,
            /** The store's effective slice size limit (StoreConfig.effectiveMaxSliceSize), which Host always sets:
              * the global object cap bounds it. None, unlimited, only in unit tests */
            val maxSliceSize: Option[Long],
            /** The admission of the store's device's CRL, shared by the device's stores */
            val admission: CrlAdmission = CrlAdmission.Unlimited,
            /** Looks up recovered commit votes in the pool's UnackedCommits tree (Frontend.requestUnackedLookup) */
            val unackedLookup: UnackedCommitLookup = UnackedCommitLookup.Never,
            /** Posts a task to the executor of the store installed under this store's id (StoreRouter.post). None
              * runs tasks inline, for tests with synchronous backends
              */
            val postToStore: Option[(Store => Unit) => Unit] = None,
            /** A rebuilt store's acceptor start (Frontend.acceptorSince). None: an ordinary store */
            val acceptorSince: Option[HLCTimestamp] = None,
            /** A rebuilt store's inherited-votes gate (Frontend.inheritedVotesAfter). None: none inherited */
            inheritedVotesAfter: Option[Long] = None,
            /** Asks the pool's other stores for their held votes (Frontend.heldVoteQuery) */
            heldVoteQuery: HeldVoteQuery = HeldVoteQuery.Never,
            /** Recover the CRL's transactions only when frontend.recover is called (Frontend.deferRecovery) */
            deferRecovery: Boolean = false,
            /** How long a Tx waits for its client's prepare (Frontend.missingDataWait). A test seam */
            missingDataWait: Duration = Frontend.MissingDataWait,
            /** How long a parked re-read waits for the commit it names (Frontend.parkedReadWait). A test seam */
            parkedReadWait: FiniteDuration = Frontend.ParkedReadWait,
            /** How long after its start a transaction may be joined (Frontend.horizon) */
            horizon: FiniteDuration = TransactionHorizon.Horizon,
            /** When the store was loaded (Frontend.loadedAt). None: now. A test seam */
            loadedAt: Option[Long] = None,
            /** When the store last arrived on this host from another (Frontend.arrivedAt). None: never */
            arrivedAt: Option[Long] = None,
            /** The host's join ceiling (Frontend.joinCeiling) */
            joinCeiling: JoinCeiling = JoinCeiling.Unbounded,
            /** The host's heartbeat period, which calls heartbeat (Frontend.expiryMargin) */
            heartbeatPeriod: FiniteDuration = FiniteDuration(1, SECONDS),
            /** The host's wall clock (Frontend.wallClockMillis). A test seam */
            wallClockMillis: () => Long = () => System.currentTimeMillis(),
            /** Called on the store's executor when the store fail-stops (Frontend.failStop): its host takes it
              * offline and rebuilds it (Host.StoreFailStopped)
              */
            onFailStop: (Store, Throwable) => Unit = (_, _) => (),
            /** Called on the store's executor for each object an abort vote suspects this store is behind on
              * (Frontend.onSuspect)
              */
            onSuspect: ObjectId => Unit = _ => (),
            /** Called on the store's executor with each status query of an expiry round (Frontend.askArrived) */
            askArrived: TxStatusRequest => Unit = _ => (),
            /** Which life of the store's data this is (Frontend.incarnation). None: StoreIncarnation.default(storeId) */
            incarnationOverride: Option[StoreIncarnation] = None,
            /** The IDA of the store's pool (Frontend.poolIDA). None: unchecked, tests only */
            poolIDA: Option[IDA] = None,
            /** The store's CRL admission lane (Frontend.admissionTier) */
            admissionTier: AdmissionTier = AdmissionTier.Data,
            /** Whether a store is installed on this host, sharing its status cache (StoreRouter.get). Any thread */
            onThisHost: StoreId => Boolean = _ => false,
            /** The store's device's I/O lanes (LocalStorageDeviceState.io): the store's executor never does device
              * I/O, so its disk work (the Frontend's, the router's save file removal, a transfer-out close's save) runs
              * as jobs there. None runs such work inline: tests with in-memory backends
              */
            val deviceIo: Option[DeviceIo] = None,
            /** When the store reports slow transactions, drivers and parked reads (Frontend.slowOps) */
            slowOps: SlowOpPolicy = SlowOpPolicy.Default) extends Logging {

  /** Frontend.driverSilence: txHeartbeatTimeout, if finite */
  private val driverSilence: FiniteDuration = txHeartbeatTimeout match
    case d: FiniteDuration => d
    case _ => 5 * heartbeatPeriod

  /** How long past the horizon an unresolved Tx starts its status queries: Frontend.expiryMargin */
  val expiryMargin: FiniteDuration = Frontend.expiryMargin(driverSilence, heartbeatPeriod)

  /** Every method of a Store runs on its store executor (StoreRouter), so no lock guards its state. The one
   *  exception is this map: `hasTransactions` and `logTransactionStatus` read it from other threads (TestNetwork's
   *  checker thread, through Host.hasTransactions), so it is an immutable Map in a `@volatile` field and those two
   *  read one snapshot of it. TransactionDrivers keep their own locks for their timer threads, and are never handed
   *  the Store, so those threads never reach its state. Declared before the Frontend, whose
   *  onCommitProven may run while it is built. */
  @volatile private var transactionDrivers: Map[TransactionId, TransactionDriver] = Map()

  val storeId: StoreId = backend.storeId
  val frontend = new Frontend(backend.storeId, backend, objectCache, net, crl, txStatusCache, maxSliceSize,
    missingDataWait = missingDataWait, parkedReadWait = parkedReadWait, admission = admission, unackedLookup = unackedLookup,
    // A reload installs a new Store under the same id: a task of this one's is dropped then
    post = postToStore match
      case None => task => task()
      case Some(postTo) => task => postTo(s => if s eq this then task()),
    acceptorSince = acceptorSince, inheritedVotesAfter = inheritedVotesAfter, heldVoteQuery = heldVoteQuery,
    deferRecovery = deferRecovery, wallClockMillis = wallClockMillis,
    horizon = horizon, loadedAt = loadedAt, arrivedAt = arrivedAt, joinCeiling = joinCeiling, expiryMargin = expiryMargin,
    driverSilence = driverSilence, onFailStop = err => onFailStop(this, err), onSuspect = onSuspect, askArrived = askArrived,
    incarnationOverride = incarnationOverride, poolIDA = poolIDA, admissionTier = admissionTier,
    onCommitProven = txid => transactionDrivers.get(txid).foreach(giveProof(txid, _)),
    onExpiryCommit = txd => finalizeExpiryCommit(txd),
    onKnownCommitHeld = tx => finalizeHeldCommit(tx), deviceIo = deviceIo, slowOps = slowOps)

  /** Expiry decided T committed at this store (ExpiryTally.Decision.Commit), or T is a held commit that needs a
    * finalizer (finalizeHeldCommit): a driver of this store takes the resolution as any other store's, and its
    * finalizer marks every store that does not acknowledge the commit, which repair then restores. The stores may have
    * acknowledged it long ago, to another driver, so this one asks them again (requestAcknowledgements). Holders that
    * decide it too run their own; finalization actions are idempotent
    */
  private def finalizeExpiryCommit(txd: TransactionDescription): Unit =
    driveTransaction(txd)
    transactionDrivers.get(txd.transactionId).foreach: driver =>
      driver.receiveTxResolved(TxResolved(storeId, storeId, txd.transactionId, committed = true, late = false,
        proof = false))
      driver.requestAcknowledgements()

  /** An expiring Tx knows T committed, but its expiry round holds: at least the write threshold of T's primary stores
    * may still hold it, so T's finalization may be unfinished (paxos-transactions 10.10, "Finalization past expiry").
    * Its deciding driver may have died: past expiry every holder is frozen, so no takeover driver learns the outcome
    * by Paxos, and once the status caches forget T no relay tells it either. Unless a driver of this store already
    * holds the outcome, this store's driver takes the Tx's own resolution and finalizes T, as for an expiry commit.
    * Not gated on the Tx looking idle: the other holders' outcome-less takeover drivers keep every holder busy. The
    * Frontend does not call this while a driver's heartbeats say it is finalizing T (Tx.finalizerAlive), so a slow
    * finalization gains no duplicates. One whose finalizer failed may, up to one per holder, and a finalization already
    * complete (its TxFinalized lost here) runs again; both are harmless (finalization actions are idempotent)
    */
  private def finalizeHeldCommit(tx: Tx): Unit =
    if !transactionDrivers.get(tx.transactionId).exists(_.hasOutcome) then
      logger.warn(s"Store $storeId finalizes committed transaction ${tx.transactionId} past the transaction horizon: " +
        s"no driver here is finalizing it and its peers still hold it")
      finalizeExpiryCommit(tx.txd)

  /** Stops the store's transaction drivers first (paxos-transactions 7.5): left running, their timers would keep
    * re-preparing
    * transactions for a store that is gone. Drivers on other stores, and their heartbeat recovery, take over
    */
  def close(): Future[Unit] =
    shutdownDrivers()
    frontend.close()

  /** Stops and drops every transaction driver of this store. `close` calls it; so does a reload that
    * replaces this store over the same backend without closing it (StoreRouter.install). A finalizer already running
    * is not cancelled: it completes its idempotent actions and its TxFinalized still follows them
    * (paxos-transactions 7.5)
    */
  def shutdownDrivers(): Unit =
    val drivers = transactionDrivers.values
    transactionDrivers = Map()
    drivers.foreach(_.shutdown())

  def estimateSize(): Long = backend.estimateSize()

  private val finalizationStallReport = new FinalizationStallReport(storeId)

  /** The committed transactions this store's drivers have not finalized `TransactionDriver.FinalizationStallAfter` or
    * longer after resolving them (the finalization stall metric)
    */
  def stalledFinalizations(now: Long = System.nanoTime()): List[FinalizationStall] =
    transactionDrivers.values.flatMap(_.finalizationStall(now)).toList

  /** A fail-stopped store (Frontend.failStop) does nothing more: its drivers and Txs wait for its unload */
  def heartbeat(): Unit = if !frontend.failStopped then {
    transactionDrivers.values.foreach { td =>
      td.heartbeat()
    }
    finalizationStallReport.report(stalledFinalizations(), System.nanoTime()).foreach(logger.error(_))
    frontend.transactions.values.foreach(_.checkCollisionWait())
    frontend.retryUnackedLookups()
    frontend.retryHeldVoteQuery()
    frontend.expireParkedRepairs()
    frontend.expireParkedReads()
    frontend.expireWriteHolds()
    frontend.expiryHeartbeat()
    removeExpiredDrivers()
    reportSlowOperations(System.nanoTime())
    frontend.transactions.values.foreach { tx =>
      if (tx.durationSinceLastEvent > txHeartbeatTimeout && !transactionDrivers.contains(tx.transactionId))
        driveTransaction(tx.txd)
    }
  }

  private val txReport = new SlowOpReport(s"transactions on store $storeId")
  private val driverReport = new SlowOpReport(s"transaction drivers on store $storeId")

  /** Logs, at warn, this store's transactions and drivers unfinished past the slow-op threshold whose report is due:
    * the oldest `maxDetailed` of each in detail, then a rate-limited summary of the rest (SlowOpReport). Then starts
    * the next period of the store's cap on completion and late-message lines (Frontend.slowCompletions), logging how
    * many it held back. Drivers' snapshots take their own locks
    */
  private def reportSlowOperations(now: Long): Unit =
    val policy = frontend.slowOps
    if policy.enabled then
      val threshold = policy.threshold.toNanos
      val txs = frontend.transactions.valuesIterator
        .filter(tx => tx.ageNanos(now) >= threshold && tx.isStuck)
        .map(tx => SlowOpReport.Candidate(tx.ageNanos(now), () => tx.slowSnapshot(now))).toList
      txReport.lines(policy, txs, now).foreach(logger.warn(_))
      val drivers = transactionDrivers.valuesIterator
        .filter(d => d.ageNanos(now) >= threshold && !d.isFinalized)
        .map(d => SlowOpReport.Candidate(d.ageNanos(now), () => d.slowSnapshot(policy, now))).toList
      driverReport.lines(policy, drivers, now).foreach(logger.warn(_))
      frontend.slowCompletions.newPeriod(now).foreach(logger.warn(_))

  /** Stops and removes each driver of a transaction past the horizon plus the expiry margin that has learned no outcome
    * and whose store holds no Tx for it: its Tx expired (Frontend.expiryHeartbeat) or never existed. Past the horizon
    * no store that forgot the transaction answers it, and a driver holds no durable state, so dropping it is safe. A
    * driver with an outcome is kept: its finalization must complete. Nothing is removed while the store's CRL state
    * loads, whose transactions are not registered yet
    */
  private def removeExpiredDrivers(): Unit =
    if !frontend.recoveryPending then
      transactionDrivers.foreach: (txid, driver) =>
        if !frontend.transactions.contains(txid) && !driver.hasOutcome && frontend.pastExpiry(driver.txd) then
          logger.info(s"Store $storeId stops its driver of transaction $txid: past the transaction horizon with no " +
            s"outcome, and the store holds no Tx for it")
          transactionDrivers -= txid
          driver.shutdown()

  private val prepareResponseCache = Scaffeine().expireAfterWrite(10.seconds)
    .maximumSize(1000)
    .build[TransactionId, List[TxPrepareResponse]]()

  /** Starts a driver for `txd`, unless one runs or the store's CRL state is still being loaded
    * (Frontend.recoveryPending): a recovered Tx may be among it, and the driver must start above what its acceptor
    * promised or accepted (TransactionDriver.Start.highestSeen, paxos-transactions P2).
    *
    * A recovered unresolved commit vote is driven like any idle Tx, without waiting for its UnackedCommits lookup
    * (paxos-transactions 6.4). Waiting for the lookup is unnecessary: it would only guard against a driver without
    * the entry's proof deciding abort on the fresh votes of stores that had finalized and forgotten the transaction.
    * The forget floor closes that: a store that forgot T refuses its prepares, or answers from its status cache, so
    * Paxos chooses abort only from real acceptor state, and never once commit was chosen (paxos-transactions 10.10).
    * The Tx still accepts no abort before a lookup finds no entry. A lookup that finds the entry later hands the
    * proof to the running driver (giveProof)
    *
    * @param initialProposal the client's prepare is creating the transaction at its designated leader: this is the
    *                        leader's first driver for it, which keeps the prepare's initial proposal (1, L). Every
    *                        other driver starts above round 1 and above what this store's acceptor promised or
    *                        accepted (TransactionDriver.Start, paxos-transactions P2)
    */
  def driveTransaction(txd: TransactionDescription, initialProposal: Boolean = false): Unit = {
    if (!transactionDrivers.contains(txd.transactionId) && !frontend.recoveryPending) {

      val start = TransactionDriver.Start(
        initialProposal = initialProposal,
        highestSeen = frontend.transactions.get(txd.transactionId).flatMap(_.highestProposal),
        onSplitDecision = txStatusCache.recordSplitDecision,
        pastHorizon = () => io.github.aspen_ddp.aspen.server.transaction.Tx.pastHorizon(txd, frontend.wallClockMillis(),
          frontend.horizon, Duration.Zero))
      val driver = txDriverFactory.create(executionContext, storeId, net, backgroundTasks, txd, finalizerFactory, start)

      transactionDrivers += txd.transactionId -> driver

      // Given before the cached prepare responses below, which could otherwise complete a tally at the initial
      // proposal first
      giveProof(txd.transactionId, driver)

      prepareResponseCache.getIfPresent(txd.transactionId).foreach { lst =>
        lst.foreach(driver.receiveTxPrepareResponse(_))
        prepareResponseCache.invalidate(txd.transactionId)
      }
    }
  }

  /** A commit vote that found its UnackedCommits entry (of any incarnation) knows the transaction committed: its
    * driver holds that proof, exactly as if a prover had sent it (Tx.foundUnackedEntry), so it never proposes abort
    * and resolves late on a memoryless post-proof quorum. Given when the driver starts, or when the lookup answers
    * while one runs (Frontend.onCommitProven). A second proof, or one reaching a resolved driver, starts no round
    */
  private def giveProof(txid: TransactionId, driver: TransactionDriver): Unit =
    if frontend.transactions.get(txid).exists(_.provesCommitToItsDriver) then
      driver.receiveTxResolved(TxResolved(storeId, storeId, txid, committed = true, late = false, proof = true))

  def snapshotForRepair(pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
    frontend.snapshotForRepair(pointer, p)

  def reconcileForRepair(snapshot: RepairSnapshot, read: ClientObjectState, p: Promise[ReconcileResult]): Unit =
    frontend.reconcileForRepair(snapshot, read, p)

  def repairDelete(objectId: ObjectId,
                   storePointer: Array[Byte],
                   completion: Promise[Unit]): Unit = {
    frontend.deleteObjectForRepair(objectId, storePointer, completion)
  }

  /** Callable from any thread: reads one snapshot of `transactionDrivers` */
  def hasTransactions: Boolean = transactionDrivers.nonEmpty

  /** Callable from any thread: see Frontend.mayHoldTransaction */
  def holdsTransaction(txid: TransactionId): Boolean = frontend.mayHoldTransaction(txid)

  /** Callable from any thread: reads one snapshot of `transactionDrivers`; printState takes each driver's own lock */
  def logTransactionStatus(log: String => Unit): Unit =
    transactionDrivers.values.foreach(_.printState(log))

  def receiveTransactionMessage(msg: TxMessage): Unit = msg match {
    case _ if frontend.failStopped =>
      logger.trace(s"Store $storeId dropped $msg: fail-stopped")
    // Backpressure: while the device's CRL is filling past this store's lane (CrlAdmission), a prepare for a
    // transaction this store has not seen, or one bringing data not yet counted, is dropped without a reply. The client
    // retransmits; other stores may commit it without this one, which repair catches up
    // A transaction too large for the CRL is dropped the same way (crash-recovery-log 10.20): admitPrepare warns of
    // it, rate-limited
    case m: TxPrepare => frontend.admitPrepare(m) match
      case PrepareAdmission.Admitted => handleTransactionMessage(msg)
      case PrepareAdmission.Full =>
        logger.trace(s"Store $storeId dropped a prepare of Tx ${m.txd.transactionId}: its device's CRL is filling")
      case PrepareAdmission.Oversized =>
        logger.trace(s"Store $storeId dropped the prepare of Tx ${m.txd.transactionId}: too large for its device's CRL")
    case _ => handleTransactionMessage(msg)
  }

  private def handleTransactionMessage(msg: TxMessage): Unit = {

    msg match {
      case m: TxPrepare =>

        // The finalized relay. A committed transaction finalized here is reported late: the prepare is for a transaction
        // whose finalization completed, so its driver runs no finalization actions and stores apply the commit only where
        // it is owed (TransactionDriver.resolveLate). A cached entry is finalized only from a real TxFinalized or a late
        // outcome
        // A driver's prepare from this host (the store itself included) brings no news of a dead driver: its sender
        // shares the host's status cache, so a non-finalized entry is its own or a sibling's, and the sender's driver
        // is itself the takeover. A client's prepare names its leader as sender, so it never counts as one
        val sameHostDriver = !m.fromClient && (msg.from == msg.to || onThisHost(msg.from))
        var cachedUnfinalized = false
        val notFinalized = txStatusCache.getStatus(m.txd.transactionId).forall { entry =>
          val late = entry.late || entry.finalized
          val (r, committed: Boolean) = entry.status match {
            case TransactionStatus.Unresolved => (None, false)
            case TransactionStatus.Aborted =>
              (Some(TxResolved(msg.to, msg.from, m.txd.transactionId, committed = false, late = false, proof = false)), false)
            case TransactionStatus.Committed =>
              (Some(TxResolved(msg.to, msg.from, m.txd.transactionId, committed = true, late = late, proof = false)), true)
          }

          // A non-finalized outcome goes to the sender, whose driver may be recovering T, and to this store itself:
          // delivered after the Tx this prepare creates and any driver started below exist, so both resolve from it
          // (paxos-transactions 10.2). Not to itself when its own Tx is resolved: the entry may be that Tx's own
          // (Tx.resolved), no news to its driver, which after a lost TxFinalized would take it as a non-late resolution
          // and run T's finalization actions again. That driver learns the outcome from its peers instead: late from
          // their finalized relay, or by Paxos while they still hold T (transaction-recovery 4.2). Nor to a sender
          // on this host: it shares the cache, so its own store's relay already decided what its driver learns from
          // the entry under the rule above. Nor to itself for a same-host driver's prepare (sameHostDriver): the entry
          // may be a sibling's, or an earlier instance's of this store after a same-host reopen, and is then as stale
          // to this store's drivers as its own Tx's entry is (transaction-recovery 4.2)
          r.foreach { resolved =>
            if (!entry.finalized)
              cachedUnfinalized = true
            if (entry.finalized ||
                (!sameHostDriver && frontend.transactions.get(m.txd.transactionId).forall(_.knownOutcome.isEmpty)))
              net.sendTransactionMessage(resolved)
            if (msg.from != msg.to && !entry.finalized && !onThisHost(msg.from))
              net.sendTransactionMessage(resolved.copy(to = msg.from, from = msg.to))
          }

          if (entry.finalized) {
            net.sendTransactionMessage(TxFinalized(msg.from, msg.to, m.txd.transactionId, committed, late = committed,
              owed = Set(), m.txd.startTimestamp))

            m.txd.originatingClient.foreach { client =>
              net.sendClientResponse(TransactionFinalized(client, msg.to, m.txd.transactionId, committed))
            }

            false
          } else
            true
        }

        // A transaction started too far ahead of this host's clock is muted here and likely at the other stores too
        // (Frontend.MaxStartLead): a driver would only run data-less rounds, and could abort it for want of the
        // client's prepare once the clocks catch up. The client's retransmission starts the driver then. Nor is one
        // started below the store's forget floor for a transaction it does not hold: the Frontend refuses the prepare
        // (or ignores it, its finalized outcome cached), and a driver could only run rounds with stores
        // that may have forgotten the transaction. An outcome cached but not finalized is driven on purpose
        // (paxos-transactions 10.2):
        // its deciding driver ran on another host, and if it died this takes over without waiting for an idle Tx. Not
        // for a same-host driver's prepare: that driver is the takeover, and this one would learn nothing from the entry
        val refused = frontend.belowForgetFloor(m.txd) && !frontend.transactions.contains(m.txd.transactionId)
        if (notFinalized && !(sameHostDriver && cachedUnfinalized) && m.txd.primaryObject.poolId == storeId.poolId && m.txd.designatedLeaderUID == storeId.poolIndex
            && !frontend.startsTooFarAhead(m.txd) && !refused) {
          // Handled before the Frontend sees the prepare, so no Tx yet means this prepare creates it
          driveTransaction(m.txd, initialProposal = m.fromClient && !frontend.transactions.contains(m.txd.transactionId))
        }

      case m: TxPrepareResponse =>
        // cache if driver doesn't exist deliver otherwise
        transactionDrivers.get(m.transactionId) match {
          case Some(driver) => driver.receiveTxPrepareResponse(m)
          case None =>
            val lst = prepareResponseCache.getIfPresent(m.transactionId).getOrElse(Nil)
            prepareResponseCache.put(m.transactionId, m :: lst)
        }

      case m: TxAcceptResponse => transactionDrivers.get(m.transactionId).foreach { driver =>
        driver.receiveTxAcceptResponse(m)
      }

      case m: TxResolved => transactionDrivers.get(m.transactionId).foreach { driver =>
        driver.receiveTxResolved(m)
      }

      case m: TxCommitted => transactionDrivers.get(m.transactionId).foreach { driver =>
        driver.receiveTxCommitted(m)
      }

      case m: TxFinalized => transactionDrivers.get(m.transactionId).foreach { driver =>
        driver.receiveTxFinalized(m)
        // A driver that ignores it (it resolved commit, or a late commit after its abort: a split decision) keeps
        // finalizing, so the store keeps it for heartbeats, stall reports and close; its own TxFinalized removes it
        if driver.isFinalized then
          transactionDrivers -= m.transactionId
      }

      case m: TxUnknownStore => transactionDrivers.get(m.transactionId).foreach { driver =>
        driver.receiveTxUnknownStore(m)
      }

      case _ =>
    }

    frontend.receiveTransactionMessage(msg)
  }
}

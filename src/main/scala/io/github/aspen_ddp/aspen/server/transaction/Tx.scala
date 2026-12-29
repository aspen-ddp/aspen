package io.github.aspen_ddp.aspen.server.transaction

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.network.{TxAccept, TxAcceptResponse, TxCommitted, TxFinalized, TxHeartbeat, TxMessage, TxPrepare, TxPrepareResponse, TxResolved, TxStatusRequest, TxStatusResponse, TransactionVote}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueOperation, Metadata, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, ReadError}
import io.github.aspen_ddp.aspen.common.paxos.{Accept, Acceptor, PersistentState, Prepare, ProposalId}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{BackendCommitFailed, CarriedRevisions, InheritedGrowthLock, InheritedVoteLock, DataUpdate, InvalidDescription, KeyExistenceError, NoClientPrepare, OutcomeKnown, KeyValueUpdate, ObjectUpdate, ExclusiveRevisionLock, SharedRevisionLock, VersionBump, RequirementError, RevisionMismatch, TransactionCollision, TransactionDescription, TransactionDisposition, TransactionId, TransactionObjectRequirement, TransactionRequirement, TransactionStatus}
import io.github.aspen_ddp.aspen.common.util.{SlowOp, SlowOpThrottle}
import io.github.aspen_ddp.aspen.server.crl.{CrashRecoveryLog, TransactionRecoveryState}
import io.github.aspen_ddp.aspen.server.network.Messenger
import io.github.aspen_ddp.aspen.server.store.backend.{CommitError, CommitState, UpdateForm}
import io.github.aspen_ddp.aspen.server.store.{DescriptionValidator, Frontend, KVWrites, ObjectState, RequirementsApplyer, RequirementsChecker, RequirementsLocker, SliceGrowth}
import scribe.Logging

import scala.concurrent.duration._


object Tx {
  /** How long a transaction waits for a lock holder it is built on or a shared locker (`Tx.awaitableHolders`), or for a colliding
    * committed transaction waiting in lock order (`Tx.lockOrderBlocked`), before voting abort. Checked at the store's
    * heartbeat, so a wait that times out lasts up to one heartbeat (1 s) longer
    */
  val CollisionWait: FiniteDuration = FiniteDuration(500, MILLISECONDS)

  /** `txd` started more than `horizon` plus `margin` before `nowMillis`, on the host's wall clock (expiry) */
  def pastHorizon(txd: TransactionDescription, nowMillis: Long, horizon: FiniteDuration, margin: FiniteDuration): Boolean =
    pastHorizon(txd.startTimestamp, nowMillis, horizon, margin)

  def pastHorizon(start: HLCTimestamp, nowMillis: Long, horizon: FiniteDuration, margin: FiniteDuration): Boolean =
    start.wallTime + horizon.toMillis + margin.toMillis < nowMillis
}

class Tx( trs: TransactionRecoveryState,
          val txd: TransactionDescription,
          private val frontend: Frontend,
          private val net: Messenger,
          private val crl: CrashRecoveryLog,
          private val statusCache: TransactionStatusCache,
          private val objectPointers: List[ObjectPointer],
          /** Recreated from persisted recovery state. See onAllObjectsLoaded */
          val recovered: Boolean = false,
          /** A prepare for a transaction that started before its rebuilt store's acceptor existed
            * (Frontend.acceptorSince): the store may have promised or accepted in it before its Paxos state was lost, so
            * it takes no part. Also set for one started too far ahead of the host's clock (Frontend.MaxStartLead), which
            * the store joins only once its clock catches up. Its requirements are never checked: proven committed if an
            * object shows its update, or forgotten with no promise, vote, accept or CRL save. Never set for a recovered
            * transaction
            */
          val muted: Boolean = false) extends Logging with CarriedRevisions.Proofs {

  val transactionId: TransactionId = txd.transactionId

  private val storeId = trs.storeId
  private val serializedTxd = trs.serializedTxd
  // A driver's prepare carries no object data, so a Tx it started gets the data from a later client prepare
  private var objectUpdates = trs.objectUpdates
  private val startNanos = System.nanoTime()
  private var clientPrepared = false

  // Milestones on the nanoTime clock, SlowOp.Unset until reached, for the slow completion line
  // (reportSlowCompletion). A fast transaction pays only these writes
  private var preparedAt: Long = SlowOp.Unset
  private var votedAt: Long = SlowOp.Unset
  private var outcomeAt: Long = SlowOp.Unset
  private var appliedAt: Long = SlowOp.Unset
  private var backendCommittedAt: Long = SlowOp.Unset
  private val pointersById: Map[ObjectId, ObjectPointer] = objectPointers.iterator.map(p => p.id -> p).toMap

  // Only the requirements of objects this store hosts, plus non-object requirements. Other pools' stores vote on
  // their own objects: the driver tallies each object's votes from its own pool's stores
  private val requirements: List[TransactionRequirement] = txd.requirements.filter:
    case tor: TransactionObjectRequirement => pointersById.contains(tor.objectPointer.id)
    case _ => true

  /** The proofs of carried key revisions, from the whole description: `requirements` may lack a move's source, which
    * can be in another pool (RequirementsChecker.check). Built only if an update hosted here carries a revision
    */
  lazy val carryProofs: Map[(Key, ObjectRevision), Set[ObjectId]] = CarriedRevisions.proofs(txd.requirements)

  private def pointerOf(objectId: ObjectId): ObjectPointer = pointersById(objectId)
  private var disposition = trs.disposition
  private var collisions: List[TransactionId] = Nil
  /** This store's abort vote failed only requirements that committed state broke (RequirementError.stale) */
  private var staleAbort = false
  private var txStatus = trs.status
  /** A recovered Tx restores the resolution its saved status records: a prepare or accept after the resolution saves
    * the Tx again with it (paxos-transactions 6.4, recovered votes). Its commit is then applied, or its abort's state
    * deleted, as soon as its objects load (completeLoad), rather than waiting for its driver to learn the outcome
    * again. A live Tx always starts unresolved
    */
  private var oresolution: Option[Boolean] = trs.status match
    case TransactionStatus.Committed => Some(true)
    case TransactionStatus.Aborted => Some(false)
    case _ => None
  /** The resolution was learned from the UnackedCommits tree (unackedCommitFound, unackedCommitNotOwed), not from
    * Paxos or a TxResolved: see savedStatus */
  private var resolvedFromTree: Boolean = false

  /** The status every CRL save records, and status replies report until finalized (statusForExpiry). A resolution
    * learned from the UnackedCommits tree saves Unresolved: restored as resolved, it would seed the host's status cache
    * with a non-finalized Committed for a transaction every peer may have forgotten (whose relay answers non-late), and
    * lose notOwedHere. A restart instead looks the entry up again and takes the same path (transaction-recovery 7.4)
    */
  private def savedStatus: TransactionStatus.Value =
    if resolvedFromTree then TransactionStatus.Unresolved else txStatus
  private var ofinalized: Option[Boolean] = None
  private var objects: Map[ObjectId, ObjectState] = Map()
  private var pendingObjectLoads: Int = objectPointers.size
  private var pendingObjectCommits: Int = 0
  private var delayedPrepare: Option[TxPrepareResponse] = None

  private val acceptor = new Acceptor(storeId.poolIndex, trs.paxosAcceptorState)
  private var lastEvent: Long = System.nanoTime()
  private var saveObjectUpdates: Boolean = true

  /** Objects whose update the CRL state no longer carries (persistWithoutUpdateOf): the store deleted an object this
    * transaction allocated, or deleted keys of an object this transaction applied a blind Insert to. Every later save
    * leaves them out too */
  private var droppedUpdates: Set[ObjectId] = Set()

  /** The CRL holds, or will hold, a state of this transaction: it was recovered or has saved one */
  private var savedToCrl: Boolean = recovered

  /** A save holding the decided vote was issued (saveState), and one has completed. Only a durable commit vote is
    * reported to expiry queries (statusForExpiry): ExpiryTally's rules A and F count it as a voter holding T's locks,
    * which must survive a crash. A recovered vote is durable. Every save after the vote carries it, so any completed
    * one makes it durable
    */
  private var voteSaveIssued: Boolean = recovered && trs.disposition != TransactionDisposition.Undetermined
  private var voteDurable: Boolean = voteSaveIssued

  /** The abort's CRL state was deleted (resolvedAndAllObjectsLoaded), which released its admission while the Tx stays
    * in `transactions` until TxFinalized. Every save is charged to the device's admission first, and that charge is
    * gone, so the Tx saves nothing more (crash-recovery-log 6.1, A4): a later prepare or accept is answered with the
    * decided abort (answerResolved), and late object data is not adopted */
  private var stateDeleted: Boolean = false

  // ---- Saving state to the CRL ----

  private def saveState(state: TransactionRecoveryState, completionHandler: () => Unit): Unit =
    require(!stateDeleted, s"Tx $transactionId on store $storeId: a save after its CRL state was deleted is uncharged")
    savedToCrl = true
    if state.disposition != TransactionDisposition.Undetermined && !voteDurable then
      voteSaveIssued = true
      crl.save(txd.transactionId, state, () =>
        frontend.post(() => voteDurable = true)
        completionHandler())
    else
      crl.save(txd.transactionId, state, completionHandler)

  /** Saves a decided vote no save holds yet, sending nothing: a frozen Tx drops the response a vote decided just before
    * the freeze would have gone out with, yet its status reply will report the vote once durable
    */
  private def saveUndurableVote(): Unit =
    if !muted && !stateDeleted && disposition != TransactionDisposition.Undetermined && !voteSaveIssued &&
      allObjectsLoaded then
      saveState(TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates, disposition, savedStatus,
        acceptor.persistentState), () => ())

  /** Durably removes `objectId`'s update from this transaction's CRL state, then runs `onDurable` on the store's
    * executor. Two callers, one hazard each: the store is deleting the object, which this transaction allocated, and
    * a restart must not find the update and allocate the object again over the deletion (transaction-requirements 9.4;
    * Frontend.awaitAllocationsDurable); or it is deleting keys of the object that this transaction's applied blind
    * Insert wrote, and a recovered commit vote must not find the update and Insert the deleted keys again
    * (transaction-requirements 10.5c; Frontend.awaitBlindInsertsDurable). The in-memory drop after the
    * commits persist (allObjectCommitsComplete) writes nothing, so this saves the state again without it, keeping the
    * other objects' updates, which a failed backend commit may still need. A transaction that never saved has nothing
    * to remove. The save is a later request than every earlier save of the state, so it supersedes them
    */
  def persistWithoutUpdateOf(objectId: ObjectId)(onDurable: () => Unit): Unit =
    droppedUpdates += objectId
    if savedToCrl && !stateDeleted then
      val state = TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates, disposition, savedStatus,
        acceptor.persistentState)
      saveState(state, () => frontend.post(onDurable))
    else
      onDurable()

  /** Some backend commit of this transaction failed: its CRL state, object data included, is kept */
  private var backendCommitFailed: Boolean = false

  /** The CRL state, object data included, outlives TxFinalized for a reload to replay: a backend commit failed.
    * TxCommitted says so, and the finalizer then gives this store an UnackedCommits entry although it reported: the
    * recovered vote learns the outcome late, and only the entry makes it apply (retrying the commit) rather than apply
    * nothing
    */
  private def keptForReplay: Boolean = backendCommitFailed
  private var committed: Boolean = false
  private var committing: Boolean = false
  private var commitHeld: Boolean = false
  private var locked: Boolean = false
  /** The KeyValue writes locked by lock(), released by unlock(). The object data may change or be dropped meanwhile */
  private var lockedWrites: Map[ObjectId, KVWrites] = Map()
  private var outcomeKnown: Boolean = false
  private var lastProposer: StoreId = StoreId(txd.primaryObject.poolId, txd.designatedLeaderUID)
  private var objectCommitErrors: List[ObjectId] = Nil

  /** The objects doCommit issued backend commits for */
  private var issuedCommits: Set[ObjectId] = Set()

  // Waiting out a collision instead of voting abort: see awaitableHolders
  private var waitingOn: Set[TransactionId] = Set()
  private var collisionWaitStart: Long = 0L // when the first wait began, or 0
  private var collisionWaitExpired = false
  private var collisionWaitReported = false
  private var pendingCollisionPrepare: Option[TxPrepare] = None

  /** The objects whose in-flight commits this transaction waits for before voting: see determineDisposition */
  private var awaitingInFlightCommits: Set[ObjectId] = Set()
  /** The objects whose write holds withhold this vote (Frontend.writeHeld): no locks and no timer of its own, unlike a
    * collision wait. Each is dropped when a hold on it changes (writeHoldsEnded); once none is left the vote is
    * decided fresh, and waits again if a hold still covers it. A hold only delays a vote, never decides one */
  private var heldByWriteHolds: Set[ObjectId] = Set()

  /** When this vote was first withheld for a colliding commit waiting in lock order (lockOrderBlocked), or 0 while it
    * is not. Once that has lasted Tx.CollisionWait (checkCollisionWait) the vote aborts instead (lockWaitBlockExpired)
    */
  private var lockOrderBlockStart: Long = 0L
  private var lockWaitBlockExpired = false
  /** The commit is queued in the Frontend behind earlier commits of the objects it changes: see holdForTurn */
  private var commitQueued = false
  /** TxFinalized arrived while the commit was held for its turn: the Frontend is told once the commit is issued */
  private var finalizeDeferred = false
  /** The commit votes this committed transaction waits for before applying: see awaitLockOrder */
  private var applyWaitingOn: Set[TransactionId] = Set()

  /** The latest abort resolution held until a UnackedCommits lookup started after the first completes. See
    * needsUnackedCheck and holdAbort
    */
  private var heldAborts: List[TxMessage] = Nil
  /** A lookup started after the held aborts found no entry: they, and later ones, are accepted */
  private var abortsAccepted = false

  /** A late commit (a TxResolved or TxFinalized with `late = true`) reached this commit vote before it learned its
    * outcome: it waits for its UnackedCommits lookup. See lateCommit
    */
  private var lateCommitHeld = false

  /** A recovered commit vote found its UnackedCommits entry (unackedCommitFound): it knows the transaction committed,
    * so a driver its store runs for it holds a proof from the start (Store.driveTransaction): it never proposes abort,
    * since the other stores may have forgotten the transaction, and it resolves late on a memoryless post-proof quorum
    */
  private var foundUnackedEntry = false

  /** See foundUnackedEntry */
  def provesCommitToItsDriver: Boolean = foundUnackedEntry && ofinalized.isEmpty

  /** A recovered or expiring commit vote found an UnackedCommits entry naming another incarnation of this store
    * (unackedCommitNotOwed): T committed, and nothing of it is applied here (doCommit), as when the store holds an
    * applied stub. It also sets foundUnackedEntry: the entry proves the commit to its driver all the same
    */
  private var notOwedHere = false

  /** This Tx's outcome is a late commit: its status cache entry and status answers say so */
  private var lateOutcome = false

  /** An UnackedCommits entry naming this store for the committed transaction may exist, and the store holds the
    * update (or must never take it through that entry): TxFinalized listed it in `owed`, or it applied the update
    * through its entry. Its CRL state is then replaced by an applied stub, where it would be deleted
    * (Frontend.transactionFinalized), so a replay never applies the transaction here again (replay-pins addendum A)
    */
  private var stubDue = false

  /** A late commit reached this Tx after it resolved committed and applied the update, with no TxFinalized listing
    * `owed`: it looks up its own UnackedCommits entry before it is forgotten, and writes an applied stub if found
    * (replay-pins addendum A, case 3). See lateCommit
    */
  private var forgetLookupHeld = false

  /** A late commit of a transaction applied here waits for its UnackedCommits lookup to decide its stub: see
    * forgetLookupHeld
    */
  def forgetLookupPending: Boolean = forgetLookupHeld && ofinalized.isEmpty

  /** Forgotten as finalized without a stub (no entry found, or past expiry) */
  private def concludeForgetLookup(): Unit =
    forgetLookupHeld = false
    finalized(true)
    frontend.forget(this)

  /** A forget-lookup unanswered once T is past the horizon plus the expiry margin (Frontend.expiryHeartbeat;
    * paxos-transactions 10.10). The lookup only decides the applied stub, which keeps a replay from applying T again
    * here. Past the forget floor this store refuses every prepare for T it does not hold, so no later Tx for T can
    * arise to apply through the entry, and the stub could suppress nothing: the Tx is forgotten without one rather than
    * waiting on the metadata group. The entry is left for the repair scan; an entry with no stub is harmless at a store
    * that saw T
    */
  def forgetWithoutStubPastExpiry(): Unit =
    if forgetLookupPending then
      logger.info(s"Tx $transactionId on store $storeId: past expiry with its UnackedCommits lookup unanswered, " +
        s"forgotten without an applied stub")
      concludeForgetLookup()

  /** A TxFinalized listing this store in `owed` reached the store after this Tx was finalized and forgotten while its
    * commit is held for its turn (Frontend.deferredFinalizations): the stub replaces its state once the commit persists
    */
  def stubOwed(): Unit = stubDue = true

  statusCache.updateStatus(transactionId, txStatus)

  private def allObjectsLoaded: Boolean = pendingObjectLoads == 0

  def status: TransactionStatus.Value = txStatus

  /** A commit vote recovered from the CRL whose outcome is unknown. Its transaction may have committed and been
    * finalized and forgotten while this store was down: a recovery driver could then decide abort, and the store would
    * drop an update that counted towards the write threshold. So every recovered unresolved commit vote looks up its
    * UnackedCommits entry once it has loaded, and again before accepting any abort (held until a lookup started after
    * the abort finds none). An entry means the store cast a counted commit vote and had not acknowledged applying T
    * when T was finalized, i.e. it owes T: the Tx applies its update and resolves committed, keeping its state until
    * TxFinalized (see unackedCommitFound). See Frontend.requestUnackedLookup.
    *
    * An expiring live commit vote (see expiring) is in the same position: its peers may have finalized and forgotten
    * T while its TxFinalized was lost, so it too accepts an abort, or discards itself, only once a lookup started after
    * finds no entry. It looks the entry up only then. Either kind is driven meanwhile (Store.driveTransaction): under
    * the forget floor no store that forgot T answers a driver, so Paxos cannot choose abort over a chosen commit
    */
  def needsUnackedCheck: Boolean =
    (recovered || expiringTx) && disposition == TransactionDisposition.VoteCommit &&
      txStatus == TransactionStatus.Unresolved && oresolution.isEmpty

  // ---- Expiry (transaction horizon design, section 2) ----

  /** Unfinalized past the horizon plus the expiry margin (mayExpire): its store queries its peers' status and decides
    * from their replies (Frontend.expiryHeartbeat, ExpiryTally). Never cleared
    */
  private var expiringTx = false

  /** The ExpiryTally decided Discard while this Tx held a commit vote: it is discarded once an UnackedCommits lookup
    * started after the decision finds no entry, and applies T as a late commit if one finds it (unackedCommitFound)
    */
  private var expiryDiscardDecided = false

  def expiring: Boolean = expiringTx

  /** T started more than `horizon` plus `margin` before `nowMillis`, on the host's wall clock */
  def pastHorizon(nowMillis: Long, horizon: FiniteDuration, margin: FiniteDuration): Boolean =
    Tx.pastHorizon(txd, nowMillis, horizon, margin)

  /** Whether expiry applies: the Tx is not finalized, so either the outcome is unknown, or it is known (resolved,
    * possibly only from this store's UnackedCommits entry: provesCommitToItsDriver) and the Tx waits for a TxFinalized
    * that may never come, its host having missed it for longer than the status caches remember T; the objects have
    * loaded (completeLoad ran, so a recovered Tx is no longer holding its store's messages); and no late commit waits
    * for its lookup, which ends the Tx itself
    */
  def mayExpire: Boolean =
    ofinalized.isEmpty && loadCompleted && !lateCommitHeld && !forgetLookupHeld

  /** TxFinalized (or its equivalent) has concluded this Tx */
  def isFinalized: Boolean = ofinalized.isDefined

  /** The outcome this Tx knows, if resolved: see ExpiryTally.decide */
  def knownOutcome: Option[Boolean] = oresolution

  /** This store's vote: Undetermined until it is decided (a collision or an in-flight commit holds it back) */
  def vote: TransactionDisposition.Value = disposition

  /** ExpiryTally decided Discard for a Tx that knows its outcome: no quorum holds T past the horizon, so no TxFinalized
    * will come, and a commit was finalized (a quorum forgets a commit only then). It concludes as finalized:
    *  - applied from its UnackedCommits entry: concludeOwedCommit;
    *  - another commit: as a late commit of a transaction resolved here (lateCommit): an applied stub if one is owed,
    *    which its own UnackedCommits lookup decides, and forgotten;
    *  - an abort: finalized, its state already deleted at resolution, and forgotten.
    */
  def concludeKnownOutcome(): Unit =
    oresolution match
      case Some(true) if provesCommitToItsDriver => concludeOwedCommit()
      case Some(true) =>
        logger.info(s"Tx $transactionId on store $storeId: resolved committed, and its peers can no longer decide it " +
          s"past the transaction horizon: concluded as a late commit")
        lateCommit()
      case Some(false) =>
        logger.info(s"Tx $transactionId on store $storeId: resolved aborted, and its peers can no longer decide it " +
          s"past the transaction horizon: concluded as finalized")
        finalized(false)
        frontend.forget(this)
      case None => ()

  /** ExpiryTally decided Discard for a Tx that learned T from its UnackedCommits entry (provesCommitToItsDriver):
    * no quorum holds T, so no TxFinalized will come, and T committed (its entry exists) and was finalized (more than
    * `w - t` acceptors forgot it, which a committed T allows only after TxFinalized, sent once every action is done). It concludes as a late commit does: finalized, an applied stub in place
    * of its CRL state if it applied through the entry (none for an entry not owed here: notOwedHere), and forgotten
    */
  def concludeOwedCommit(): Unit =
    lateOutcome = true
    val how =
      if notOwedHere then "committed by its UnackedCommits entry, nothing owed here"
      else "applied from its UnackedCommits entry"
    logger.info(s"Tx $transactionId on store $storeId: $how, and its peers can no " +
      s"longer decide it past the transaction horizon: concluded as finalized")
    finalized(true)
    frontend.forget(this)

  def beginExpiry(): Unit =
    if !expiringTx then
      expiringTx = true
      logger.info(s"Tx $transactionId on store $storeId is unfinalized past the transaction horizon: querying its " +
        s"peers' status. ${stateSummary(System.nanoTime())}")

  /** ExpiryTally decided Discard for this commit vote: returns false if it was already decided. See
    * expiryDiscardDecided
    */
  def decideExpiryDiscard(): Boolean =
    val first = !expiryDiscardDecided
    expiryDiscardDecided = true
    first

  /** A Discard decision waits only for its UnackedCommits lookup, which has now found no entry */
  def expiryDiscardDue: Boolean = expiryDiscardDecided && oresolution.isEmpty && ofinalized.isEmpty

  /** Ends the Tx without a decision (the Frontend's discard): no outcome is known, so nothing is applied, sent or
    * recorded. Its waits end, its locks and objects are released. The Frontend deletes its CRL state and forgets it
    */
  def expire(): Unit =
    endVoteWaits()
    delayedPrepare = None
    heldAborts = Nil
    unlock()
    releaseObjects()

  /** Whether an UnackedCommits lookup answer still matters: a recovered commit vote's check (needsUnackedCheck), or a
    * late commit held for its lookup (lateCommit)
    */
  def awaitsUnackedLookup: Boolean =
    needsUnackedCheck || (lateCommitHeld && oresolution.isEmpty) || (forgetLookupHeld && ofinalized.isEmpty)

  private def missingObjectData: Boolean =
    val have = objectUpdates.iterator.map(_.objectId).toSet
    requirements.exists:
      case r: DataUpdate => !have.contains(r.objectPointer.id)
      case r: KeyValueUpdate => !have.contains(r.objectPointer.id)
      case _ => false

  /** Prefer-abort: a prepare from a store-side driver (TxPrepare.fromClient = false) never gathers a fresh commit vote.
    * Such a driver may re-drive a transaction that aborted and was forgotten everywhere (a recovered commit vote's
    * driver, say), whose requirements may hold again; votes from stores that forgot it would let it commit after its
    * client was told it aborted. So a Tx with no vote that has seen no client prepare never checks its requirements:
    * it proves the commit at once if it may (see proveCommitted), and otherwise withholds its vote, waiting for the
    * client's prepare, which also carries this store's object data. No reply is always allowed by Paxos, and drivers
    * retransmit. The wait ends with a client's prepare (checked as usual), with the outcome (the vote no longer
    * matters), or after `missingDataWait`, which covers a dead client: the Tx then votes abort (NoClientPrepare, see
    * determineDisposition). A driver's prepare that merely overtakes the client's therefore never aborts a healthy
    * transaction. A Tx recovered with a vote answers with that vote. A Tx recovered without one stays undecided once
    * loaded, so a retransmit of its client's prepare is still checked, but it does not hold back its answer to a
    * driver (answerPrepare, paxos-transactions 6.2): its transaction was in flight when the store crashed, its driver
    * needs this acceptor's promise, and any value it accepted, at once, and an abort vote is always safe. Checked only
    * as prepares arrive, since a vote is of use only to a driver that is still asking for it.
    *
    * The wait runs from the Tx's creation, not from the client's last retransmit: a store never sees the retransmits
    * that are lost, and the first one it sees ends the wait. So a live client whose prepares to this store are all lost
    * for longer than `missingDataWait` gets this store's abort vote and retries (paxos-transactions 6.2, by design).
    */
  private def awaitingClientPrepare: Boolean =
    disposition == TransactionDisposition.Undetermined && !muted && !clientPrepared && !outcomeKnown &&
      oresolution.isEmpty && System.nanoTime() - startNanos < frontend.missingDataWait.toNanos &&
      !(allObjectsLoaded && mayProve && appliedHere.nonEmpty) // A proof never waits: see proveCommitted

  /** The loaded objects that already show this transaction's update, proving that it committed. See
    * RequirementsApplyer.appliedBy
    */
  private def appliedHere: Set[ObjectId] =
    RequirementsApplyer.appliedBy(transactionId, txd.startTimestamp, requirements, objects, allocatedOver)

  /** This store found the transaction's update already applied to an object it hosts, without knowing the
    * transaction: the other stores finalized and forgot it, and a recovery driver prepares it again for a store that
    * voted commit and recovered after. See proveCommitted
    */
  private var provenCommitted: Boolean = false

  /** Whether this Tx may prove the commit (proveCommitted): its acceptor holds no state for the transaction from
    * before this store learned of it. A prover must be a memoryless acceptor, so one whose acceptor accepted abort
    * (TxAccept has no disposition guard), or that recovered any Paxos state from the CRL, answers as an ordinary
    * acceptor instead, its promise carrying the accepted abort. A promise this live Tx gave is no such state: the first
    * prepare is always answered before the objects load (the Frontend starts the reads after it), and the acceptor
    * keeps it, and every later one, while it lives
    */
  private def mayProve: Boolean =
    acceptor.persistentState.accepted.isEmpty && !(recovered && trs.paxosAcceptorState != PersistentState.initial)

  /** A muted Tx answered a prepare before its objects loaded: it is forgotten once they have, unless proven committed */
  private var mutedAwaitingLoad: Boolean = false

  /** The commit decision can overtake the client's prepare too. Applying now would lose the object update, so the
    * commit waits, without a TxCommitted, and the driver sees the store's TxCommitted when the data arrives instead of
    * marking a missed update. The wait ends with the data, with a client's prepare, or with TxFinalized, after which
    * nothing is waiting on this store and repair restores it. No locks are held: a commit vote requires the data.
    */
  private def commitAwaitsData: Boolean =
    adoptedDataUnsaved || (!recovered && !clientPrepared && ofinalized.isEmpty && missingObjectData)

  /** Object data adopted from a later prepare (adoptObjectUpdates) is not yet durable in the CRL. A commit waits for
    * it: one applied first, then a crash before its backend commit completes, would recover the Tx without the data
    * (P13). Set only on the late-data path: a Tx created by a client prepare starts with its data
    */
  private var adoptedDataUnsaved: Boolean = false

  /** Saves the state with the adopted data, then releases a commit held for it. Only once the objects have loaded:
    * before then completeLoad calls it ahead of applying an outcome learned meanwhile. While the save is outstanding
    * the objects it changes are unsettled for repair (Frontend.adoptedDataSaving): a TxFinalized meanwhile drops this
    * Tx from the Frontend's `transactions` with its commit still to apply, which the store's ErrorTree mark must
    * outlive
    */
  private def saveAdoptedData(): Unit = if adoptedDataUnsaved && loadCompleted then
    adoptedSaves += 1
    val save = adoptedSaves
    val state = TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates,
      disposition, savedStatus, acceptor.persistentState)
    frontend.adoptedDataSaving(changedHere, this)
    saveState(state, () => frontend.post { () =>
      // Only the latest save holds all the adopted data
      if save == adoptedSaves then
        adoptedDataUnsaved = false
        // The commit is applied, or registered where it waits, before the objects count as settled again
        releaseHeldCommit()
        frontend.adoptedDataSaved(changedHere, this)
    })

  /** Counts saveAdoptedData's saves */
  private var adoptedSaves: Int = 0

  private def releaseHeldCommit(): Unit =
    if commitHeld && !commitAwaitsData && applyWaitingOn.isEmpty &&
      !(commitQueued && !frontend.heldCommitReady(changedHere, this)) then
      commitHeld = false
      resolvedAndAllObjectsLoaded(true)

  /** The loaded objects this transaction changes, and so commits. Set once all objects have loaded (or failed to) */
  private var changedHere: Set[ObjectId] = Set()

  /** Whether this transaction changes `oid` here. Set once its objects have loaded */
  def changes(oid: ObjectId): Boolean = changedHere.contains(oid)

  /** Whether the committed transaction must wait to apply for commit votes it would run over: a commit voter applies
    * in its lock order (transaction-requirements 8.3). A committed apply ignores other transactions' locks
    * (RequirementsChecker.check), so a commit that does not chain on a vote held here (a refcount change, a key-level
    * KeyValue write, a repair refcount or key proof), started later, would raise the object timestamp past the vote's
    * start and fail its re-check: this store's counted vote would then stand for neither its lock nor its update, and
    * the stores lacking the update could reach the read threshold. So while another Tx here holds locks this
    * transaction's requirements or writes collide with (RequirementsChecker.lockHolders) on an object both change, it
    * waits for each to release them, having applied its commit or aborted (Frontend.locksReleased). It holds its
    * references, no locks, and new votes it would wait for as holders wait meanwhile (lockOrderBlocked), so it
    * cannot be starved. The holder's own commit never waits for it (holdForTurn ignores the wait). A commit that
    * applies nothing (appliesNothing) runs over no vote and never waits.
    *
    * A Tx holding its own locks never waits: two live votes never hold conflicting locks, and recovered votes
    * sharing a lock (displaced holders) are ordered by what persisted before the crash: the later one voted after the
    * earlier one's update persisted (transaction-requirements.md 10.5a).
    * A recovered Tx that does not relock completes its load only after every recovered commit vote has relocked
    * (Frontend.recoveredTransactionLoaded), so it finds every holder it must wait for. A lock-only holder has no
    * update to lose and is not waited for. A holder that never resolves (an undecidable expiry tally) holds this
    * commit as long as its own locks: that needs failures beyond the write threshold's margin, and is alarmed
    */
  private def awaitLockOrder(): Boolean =
    val mayWait = !(committing || committed || locked || appliesNothing)
    val held = mayWait &&
      changedHere.exists(oid => objects.get(oid).exists(_.lockHolders.exists(_ != transactionId)))
    val waitFor =
      if !held then Set[TransactionId]()
      else
        val writes = KVWrites.from(requirements, objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap)
        RequirementsChecker.lockHolders(transactionId, requirements, objects, writes, changedHere)
          .filter(h => frontend.holdsLocks(h) && changedHere.exists(frontend.changes(h, _)))
    // Never once queued for its turn (commitQueued): it is then in the Frontend's heldCommits, where a predecessor's
    // own commit would queue behind it (holdForTurn) while it waited for that predecessor
    val predecessors = if mayWait && !commitQueued then unappliedPredecessors() else Set[TransactionId]()
    if waitFor.nonEmpty || predecessors.nonEmpty then
      if !lockOrderWaitRegistered then
        logger.debug(s"Tx $transactionId on store $storeId committed: its apply waits for the commit votes of " +
          s"$waitFor, which hold locks on objects it changes, and the predecessors $predecessors it builds on")
      lockOrderWaitRegistered = true
      applyWaitingOn = waitFor ++ predecessors
      frontend.awaitLockOrder(changedHere, waitFor, this)
      predecessors.foreach(frontend.awaitLocksReleased(_, this))
      true
    else
      applyWaitingOn = Set()
      if lockOrderWaitRegistered then
        lockOrderWaitRegistered = false
        frontend.lockOrderWaitEnded(changedHere, this)
      false

  /** Whether this committed transaction, waiting to apply (awaitLockOrder), would wait for `holder` once it held
    * `locks` on `oid`: the holder changes an object this transaction changes (`holderChanges`), and its locks collide
    * with this transaction's requirements or writes there. A lock-only holder has no update to lose and is not waited
    * for
    */
  def wouldWaitFor(holder: TransactionId, oid: ObjectId, locks: RequirementsChecker.LockView,
                   holderChanges: ObjectId => Boolean): Boolean =
    changedHere.exists(holderChanges) && {
      val writes = KVWrites.from(requirements, objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap)
      RequirementsChecker.lockHoldersIn(transactionId, requirements, writes,
        o => if o == oid then Some(locks) else None).contains(holder)
    }

  /** The objects on which a committed transaction waiting to apply (awaitLockOrder) collides with this vote's
    * locks, each with one such waiter. The vote waits for those waits to end (Frontend.lockOrderWaitWakeVoters), so a
    * waiter cannot be starved. Any other vote decides now, on the state before the waiter's apply, which changes
    * nothing its requirements or writes depend on, as for two votes holding compatible locks. A vote changing none of a
    * waiter's objects (lock-only there) is one the waiter would not wait for, so it decides now. A waiter may itself wait
    * for a holder whose transaction can decide only with this very vote, at a store where another waiter withholds
    * that one for this vote's transaction: so a vote is never withheld for a waiter it does not collide with, and a
    * colliding one is withheld for at most Tx.CollisionWait (checkCollisionWait), then votes abort
    */
  private def lockOrderBlocked(): Map[ObjectId, TransactionId] =
    val waited = pointersById.keySet.filter(oid => frontend.lockOrderWaitersOf(oid).exists(_ ne this))
    if waited.isEmpty then Map()
    else
      val writes = KVWrites.from(requirements, objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap)
      val planned = RequirementsLocker.plannedLocks(requirements, objects.filter((oid, _) => waited.contains(oid)),
        writes).groupMap(_._1)(_._2)
      waited.iterator.flatMap: oid =>
        planned.get(oid).flatMap: p =>
          val locks = RequirementsChecker.PlannedLocks(transactionId, objects(oid), p)
          frontend.lockOrderWaitersOf(oid).find(w => (w ne this) && w.wouldWaitFor(transactionId, oid, locks, changes))
            .map(w => oid -> w.transactionId)
      .toMap

  /** This Tx is registered in the Frontend as a committed transaction waiting to apply: see awaitLockOrder */
  private var lockOrderWaitRegistered = false

  /** Whether the commit must wait its turn: an earlier commit of an object it changes is in flight, or held. If so, it
    * is queued in the Frontend, which calls commitPersisted when it may be its turn. A commit that applies nothing
    * (appliesNothing) has no turn to take: one already queued leaves the queue in doCommit
    */
  private def holdForTurn(): Boolean =
    if committing || committed || appliesNothing then
      false
    else if commitQueued then
      !frontend.heldCommitReady(changedHere, this)
    else if changedHere.exists(frontend.hasPendingCommit) then
      commitQueued = true
      frontend.holdCommit(changedHere, this)
      true
    else
      false

  private def updateLastEvent(): Unit = lastEvent = System.nanoTime()

  def lastEventTime: Long = lastEvent

  def durationSinceLastEvent: Duration = Duration(System.nanoTime() - lastEvent, NANOSECONDS)

  // ---- Stuck and late reporting ----

  private def stateSummary(now: Long): String =
    val age = Duration(now - startNanos, NANOSECONDS).toMillis
    val idle = Duration(now - lastEvent, NANOSECONDS).toMillis
    val revisions = objects.valuesIterator.map(os => s"${os.objectId.uuid}=${os.metadata.revision.lastUpdateTxUUID}")
      .mkString(",")
    s"Age: ${age}ms. Idle: ${idle}ms. Vote: $disposition. Resolution: $oresolution. Finalized: $ofinalized. " +
      s"Locked: $locked. CommitHeld: $commitHeld. Committing: $committing. Committed: $committed. " +
      s"PendingLoads: $pendingObjectLoads. PendingCommits: $pendingObjectCommits. ClientPrepared: $clientPrepared. " +
      s"Recovered: $recovered. Waiting on: ${waitingOn.mkString(",")}. " +
      s"Awaiting commits of: ${awaitingInFlightCommits.mkString(",")}. " +
      s"Held by write holds on: ${heldByWriteHolds.mkString(",")}. " +
      s"Commit queued: $commitQueued. Apply waits for: ${applyWaitingOn.mkString(",")}. " +
      s"Held aborts: ${heldAborts.size}. " +
      s"Last proposer: $lastProposer. " +
      s"Object revisions: $revisions"

  /** Allocated by the first stuck check that finds the transaction stuck: a transaction that never is has none */
  private var stuckThrottle: SlowOpThrottle = null

  /** Nanoseconds since this store created the Tx */
  def ageNanos(now: Long): Long = now - startNanos

  /** Holds its locks, has a held commit, withholds its vote for lock holders or in-flight commits, waits in lock order
    * to apply, is waiting on the backend, or has neither voted nor learned the outcome: it waits for the client's
    * prepare (awaitingClientPrepare) or for its objects to load (PendingLoads), the store's side of a client's
    * "no reply". Only reporting reads it (Store.reportSlowOperations): it changes no protocol behaviour
    */
  def isStuck: Boolean =
    locked || commitHeld || waitingOn.nonEmpty || awaitingInFlightCommits.nonEmpty || applyWaitingOn.nonEmpty ||
      (committing && !committed) || (disposition == TransactionDisposition.Undetermined && oresolution.isEmpty)

  /** The report line of a transaction its store has not applied long after it started (`isStuck`), when due under the
    * store's slow-op policy (`Frontend.slowOps`): first at its threshold, then at doubling gaps. It names the
    * transactions it waits for, with their age and state, and counts those waiting for it. Store heartbeat only
    */
  def slowSnapshot(now: Long): Option[String] =
    if !isStuck then None
    else
      if stuckThrottle == null then stuckThrottle = new SlowOpThrottle(startNanos)
      if !stuckThrottle.due(frontend.slowOps, now) then None
      else
        val inFlightCommitters = awaitingInFlightCommits.iterator.flatMap(frontend.inFlightCommitters)
        val blockers = (waitingOn.iterator ++ applyWaitingOn.iterator ++ inFlightCommitters)
          .filter(_ != transactionId).distinct.toList
        val blockerText =
          if blockers.isEmpty then "none"
          else blockers.map(id => s"blocker ${frontend.describeBlocker(id, now)}").mkString("; ")
        Some(s"Stuck Tx $transactionId on store $storeId, blocking ${frontend.waitersOf(transactionId)}. " +
          s"Blockers: $blockerText. ${stateSummary(now)}")

  /** `age <ms>ms locked=<b> committing=<b> resolution=<r>`: this Tx as a blocker in another's report */
  def blockerState(now: Long): String =
    s"age ${ageNanos(now) / 1_000_000L}ms locked=$locked committing=${committing && !committed} " +
      s"resolution=$oresolution"

  /** Whether this Tx waits for `holder`: to vote (a collision wait) or to apply (lock order) */
  def waitsFor(holder: TransactionId): Boolean = waitingOn.contains(holder) || applyWaitingOn.contains(holder)

  /** Logs this Tx's phase timings if it took the slow-op threshold or longer, within the store's cap on such lines
    * (Frontend.slowCompletions). Called once, as its store forgets it: the last phase, `forgotten`, is the wait from
    * the last milestone until then (for finalization, usually)
    */
  def reportSlowCompletion(now: Long): Unit =
    val policy = frontend.slowOps
    val total = now - startNanos
    if policy.enabled && total >= policy.threshold.toNanos && frontend.slowCompletions.admit() then
      val phases = SlowOp.phases(startNanos, List("client prepare" -> preparedAt, "voted" -> votedAt,
        "outcome" -> outcomeAt, "applied" -> appliedAt, "backend committed" -> backendCommittedAt, "forgotten" -> now))
      logger.warn(s"SLOW TX $transactionId on store $storeId finished in ${total / 1_000_000L}ms: $phases")

  /** Logs the outcome reaching a store that held the transaction's locks for a long time, naming who told it */
  private def reportLateOutcome(message: String, from: StoreId): Unit =
    val now = System.nanoTime()
    val policy = frontend.slowOps
    if policy.enabled && locked && oresolution.isEmpty && now - startNanos >= policy.threshold.toNanos &&
      frontend.slowCompletions.admit() then
      logger.warn(s"Late $message from $from for Tx $transactionId on store $storeId. ${stateSummary(now)}")

  /** Logs a client's prepare reaching this store long after the transaction started, within the store's cap on such
    * lines (Frontend.slowCompletions). That prepare carries the store's object data, so a late one can leave the store
    * unable to vote or apply, behind on the object until it is repaired. Returns whether it logged.
    */
  private[aspen] def reportLateClientPrepare(ageMillis: Long): Boolean =
    val late = frontend.slowOps.enabled && ageMillis >= frontend.slowOps.threshold.toMillis &&
      frontend.slowCompletions.admit()
    if late then
      logger.warn(s"Late client prepare for Tx $transactionId on store $storeId, ${ageMillis}ms after the transaction " +
        s"started. ${stateSummary(System.nanoTime())}")
    late

  // ---- Locks and collision waits (awaitableHolders, lockOrderBlocked) ----

  /** Holds the requirement locks from a commit vote until the transaction resolves, so that this store votes abort
    * on conflicting transactions in the meantime. A live Tx locks only while unresolved: once it learns the outcome its
    * locks have no purpose. A recovered commit vote whose saved status restores Committed locks too, and holds them
    * until it applies (doCommit), as a live voter that learned the commit does. Its backend commit may not have
    * completed before the crash, and until it applies its locks keep everything ordered behind it: a restored commit
    * without a vote here waits for it in lock order rather than applying over it and failing its re-check, which a
    * recovered voter would take as already applied (transaction-requirements 8.5); and readers and repair see the lock,
    * so they do not take the state it replaces as current. A restored abort has nothing to apply and takes none
    */
  private def lock(): Unit =
    val restoredCommit = recovered && txStatus == TransactionStatus.Committed && !committing && !committed
    if !locked && !outcomeKnown && (txStatus == TransactionStatus.Unresolved || restoredCommit) &&
      disposition == TransactionDisposition.VoteCommit then
      locked = true
      val ou = objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap
      lockedWrites = KVWrites.from(requirements, ou)
      // The growth this vote has yet to apply, counted by every other size check here until it unlocks
      // (ObjectState.sliceReservations). Without a slice limit there is nothing to check
      val growth =
        if frontend.maxSliceSize.isEmpty then Map[ObjectId, SliceGrowth]()
        else RequirementsChecker.sliceGrowth(transactionId, txd.startTimestamp, requirements, objects, ou)
      RequirementsLocker.lock(transactionId, requirements, objects, lockedWrites, recovered, growth)

  /** The transaction is known to be resolved, though this Tx has not been told the outcome: its prepare arrived
    * after the resolution did, which the host's status cache recorded. Its vote cannot affect the outcome, so it takes
    * no locks, and status queries are answered with the outcome (statusForExpiry), as the store answers them with no Tx.
    */
  def outcomeDecided(committed: Boolean): Unit =
    outcomeKnown = true
    cachedOutcome = Some(committed)

  /** The outcome outcomeDecided was given: the host's status cache had it when this Tx was created */
  private var cachedOutcome: Option[Boolean] = None

  /** Whether this transaction holds requirement locks on this store's objects */
  def holdsLocks: Boolean = locked

  private def waitingForCollision: Boolean = waitingOn.nonEmpty

  /** The vote is withheld: waiting out a collision, or for in-flight commits of this transaction's objects */
  private def withholdingVote: Boolean =
    waitingForCollision || awaitingInFlightCommits.nonEmpty || heldByWriteHolds.nonEmpty

  /** Holds its requirement locks, which cover `oid`: an in-flight writer of it for a write hold (Frontend) */
  def locksObject(oid: ObjectId): Boolean = locked && pointersById.contains(oid)

  /** The Frontend: a write hold on `oid` changed (released, expired or admitted). Once no held object is left, the
    * vote is decided as a collision wait's end decides it, and waits again if a hold still covers it
    */
  def writeHoldsEnded(oid: ObjectId): Unit =
    if heldByWriteHolds.contains(oid) then
      heldByWriteHolds -= oid
      if heldByWriteHolds.isEmpty then
        endCollisionWait()

  /** The lock holders this transaction may wait for instead of voting abort: every failed requirement is a collision
    * with a holder that still holds its locks here and is either
    *  - one this transaction is built on, one whose revision of the object, or of a key of it (KeyRevision), it
    *    requires, the key's insert included (absentKeyPredecessor). That is a single writer's next
    *    transaction on an object arriving before this store learned the outcome of the previous one: the holder's
    *    commit, which the writer has already seen, makes the requirement pass; or
    *  - a SharedRevisionLock holder of the object. Its collision is raised only once the requirement's own checks
    *    pass (RequirementsChecker), and a shared locker holds no other lock on the object (DescriptionValidator), so
    *    this writer gets in once the holder releases, whatever its outcome: a shared locker never changes the object.
    *    Waiting spares the writer an abort and a retry. A just-allocated object deleted at once meets its allocation
    *    finalizer's lock this way (AllocationFinalizationAction). A shared lock is held only until its transaction
    *    resolves, and the exclusive preference window, which the colliding check opened, keeps new shared lockers out
    *    meanwhile. Each re-check that collides again opens it again and waits for the holder it names, all within one
    *    `Tx.CollisionWait`
    * A collision with any other transaction is a real conflict and votes abort at once.
    *
    * Waiting gives no vote, which Paxos allows, and holds no locks, so waits cannot form a cycle. The wait ends when
    * the holders release their locks (Frontend.locksReleased), or after `Tx.CollisionWait`.
    */
  private def awaitableHolders(objectErrors: Map[ObjectId, RequirementError],
                               nonObjectErrors: List[RequirementError]): Option[Set[TransactionId]] =
    if recovered || collisionWaitExpired || nonObjectErrors.nonEmpty || objectErrors.isEmpty then
      None
    else
      val holders = objectErrors.toList.map:
        case (oid, TransactionCollision(holder))
          if (buildsOn(oid, holder) || sharedLocker(oid, holder)) && frontend.holdsLocks(holder) => Some(holder)
        case (oid, RevisionMismatch()) => unappliedPredecessor(oid)
        case (oid, KeyExistenceError()) => absentKeyPredecessor(oid)
        case _ => None
      if holders.forall(_.isDefined) then Some(holders.flatten.toSet) else None

  /** The transaction whose revision of `oid`, or of one of its keys (KeyRevision), this one requires, when this store
    * holds it but has not applied it yet:
    * a single writer's next transaction arriving before the previous one applied here, with no lock to wait for. That
    * happens when the previous one's prepare reached this store after its outcome was known (it votes abort unchecked,
    * OutcomeKnown, and applies as a non-voter once its objects load) or before it decided a vote. Its apply makes the
    * requirement pass; voting abort instead would leave this store behind on the object until repair, since every
    * later write of it requires a revision the store then never gets. The predecessor releases its objects
    * (releaseObjects -> Frontend.locksReleased) once it has applied or learned it aborted
    */
  private def unappliedPredecessor(oid: ObjectId): Option[TransactionId] =
    requiredRevisionsOf(oid).iterator.map((_, rev) => TransactionId(rev.lastUpdateTxUUID))
      .find(holder => holder != transactionId && frontend.holdsUnapplied(holder))

  /** The transaction whose revision of a key of `oid` this one requires (KeyRevision) where the key is absent here,
    * when this store holds it unapplied: the same writer's previous write inserted the key and has not applied here
    * yet, whether it still holds the key's absent-key lock or never voted here. The KeyRevision fails on the key's
    * existence (KeyExistenceError) before any lock is checked, so unappliedPredecessor never sees it
    */
  private def absentKeyPredecessor(oid: ObjectId): Option[TransactionId] =
    requiredRevisionsOf(oid).iterator.collect:
      case (Some(key), rev) if !objects.get(oid).flatMap(_.kvState).exists(_.content.contains(key)) =>
        TransactionId(rev.lastUpdateTxUUID)
    .find(holder => holder != transactionId && frontend.holdsUnapplied(holder))

  /** The held, unapplied transactions (unappliedPredecessor) whose revisions of objects this committed transaction
    * changes it requires, where the object here is not at that revision yet. Its apply waits for them: they committed
    * (this transaction's commit voters held their revisions), and their outcomes can reach this store after this
    * one's, each from its own leader, at a store that voted in neither. Applied first, this one fails its re-check
    * and leaves the store behind on the object until repair, every later write of it failing the same way. Each
    * releases its objects once applied or concluded, so the wait ends; it holds no locks and is not in
    * lockOrderWaiters, so no vote waits for it, and a predecessor never waits for its successor
    */
  private def unappliedPredecessors(): Set[TransactionId] =
    changedHere.flatMap: oid =>
      requiredRevisionsOf(oid).collect:
        case (key, rev) if !hasRevision(oid, key, rev) => TransactionId(rev.lastUpdateTxUUID)
      .filter(p => p != transactionId && frontend.holdsUnapplied(p))

  /** Whether `oid` here (its key `key`, if given) is at `rev` */
  private def hasRevision(oid: ObjectId, key: Option[Key], rev: ObjectRevision): Boolean = key match
    case None => objects.get(oid).exists(_.metadata.revision == rev)
    case Some(k) => objects.get(oid).flatMap(_.kvState).flatMap(_.content.get(k)).exists(_.revision == rev)

  /** The revisions this transaction's requirements on `oid` require: of the object (key None), or of one of its keys
    * under KeyRevision, the form a single writer's successive writes of one key take (TKVL nodes, for one) */
  private def requiredRevisionsOf(oid: ObjectId): List[(Option[Key], ObjectRevision)] =
    requirements.flatMap:
      case r: DataUpdate if r.objectPointer.id == oid => List(None -> r.requiredRevision)
      case r: VersionBump if r.objectPointer.id == oid => List(None -> r.requiredRevision)
      case r: ExclusiveRevisionLock if r.objectPointer.id == oid => List(None -> r.requiredRevision)
      case r: SharedRevisionLock if r.objectPointer.id == oid => List(None -> r.requiredRevision)
      case r: KeyValueUpdate if r.objectPointer.id == oid =>
        r.requiredRevision.map(None -> _).toList ++
          r.requirements.collect { case kr: KeyValueUpdate.KeyRevision => Some(kr.key) -> kr.revision }
      case _ => Nil

  /** This Tx has not yet released its objects (releaseObjects): it has neither applied its commit here nor concluded */
  def holdsObjects: Boolean = !objectsReleased

  /** Whether `holder` holds a SharedRevisionLock on `oid` here: then it holds no other lock on it */
  private def sharedLocker(oid: ObjectId, holder: TransactionId): Boolean =
    holder != transactionId && objects.get(oid).exists(_.sharedLocks.contains(holder))

  /** Whether one of this transaction's requirements on `oid` requires the revision that `holder` writes */
  private def buildsOn(oid: ObjectId, holder: TransactionId): Boolean =
    val rev = ObjectRevision(holder)
    requirements.exists:
      case r: DataUpdate => r.objectPointer.id == oid && r.requiredRevision == rev
      case r: VersionBump => r.objectPointer.id == oid && r.requiredRevision == rev
      case r: ExclusiveRevisionLock => r.objectPointer.id == oid && r.requiredRevision == rev
      case r: SharedRevisionLock => r.objectPointer.id == oid && r.requiredRevision == rev
      case r: KeyValueUpdate => r.objectPointer.id == oid && (r.requiredRevision.contains(rev) ||
        r.requirements.exists { case kr: KeyValueUpdate.KeyRevision => kr.revision == rev; case _ => false })
      case _ => false

  /** `holder`, which this transaction waits for, has released its locks: it has applied its commit or aborted */
  def collisionHolderReleased(holder: TransactionId): Unit =
    if waitingOn.contains(holder) then
      waitingOn -= holder
      if waitingOn.isEmpty then
        endCollisionWait()
    // A committed transaction waiting to apply (awaitLockOrder): it re-checks for holders, then applies or queues
    if applyWaitingOn.contains(holder) then
      applyWaitingOn -= holder
      if applyWaitingOn.isEmpty then
        releaseHeldCommit()
        // New votes colliding with it waited for it (lockOrderBlocked): whatever it did, they may decide now
        if applyWaitingOn.isEmpty then
          frontend.lockOrderWaitWakeVoters(changedHere)

  /** The Frontend: no commit of `oid` is in flight any more. A transaction waiting to vote decides once none of its
    * objects has one; a held commit is issued if it is now its turn on every object it changes
    */
  def commitPersisted(oid: ObjectId): Unit =
    if awaitingInFlightCommits.contains(oid) then
      awaitingInFlightCommits -= oid
      if awaitingInFlightCommits.isEmpty then
        endCollisionWait()
    // Not an else: a vote wait must never hide the release of a held commit
    if commitQueued then
      releaseHeldCommit()

  /** Store heartbeat: a wait that has lasted `Tx.CollisionWait` ends, and the transaction votes as it would have. A
    * wait for in-flight commits has no timer: a backend commit always completes or fails
    */
  def checkCollisionWait(now: Long = System.nanoTime()): Unit =
    if waitingForCollision && now - collisionWaitStart >= Tx.CollisionWait.toNanos then
      collisionWaitExpired = true
      waitingOn = Set()
      endCollisionWait()
    else if lockOrderBlockStart != 0L && awaitingInFlightCommits.nonEmpty &&
      now - lockOrderBlockStart >= Tx.CollisionWait.toNanos then
      // Withheld too long for a commit waiting in lock order: see lockOrderBlocked
      lockWaitBlockExpired = true
      stopAwaitingInFlightCommits()
      endCollisionWait()

  /** Decides the vote now that the holders, or the in-flight commits, are gone, unless another takes their place, and
    * answers the prepares that arrived meanwhile
    */
  private def endCollisionWait(): Unit =
    if allObjectsLoaded && oresolution.isEmpty && disposition == TransactionDisposition.Undetermined then
      determineDisposition()
      lock()
    if !withholdingVote then
      sendDelayedPrepare()
      pendingCollisionPrepare.foreach: m =>
        pendingCollisionPrepare = None
        answerPrepare(m)

  /** Stops waiting for the in-flight commits the vote was withheld for */
  private def stopAwaitingInFlightCommits(): Unit =
    if awaitingInFlightCommits.nonEmpty then
      frontend.stopAwaitingInFlightCommits(awaitingInFlightCommits, this)
      awaitingInFlightCommits = Set()

  /** Ends every wait the vote had: once an outcome is known (or the Tx is expired) the vote no longer matters */
  private def endVoteWaits(): Unit =
    waitingOn = Set()
    pendingCollisionPrepare = None
    stopAwaitingInFlightCommits()
    if heldByWriteHolds.nonEmpty then
      frontend.stopAwaitingWriteHolds(heldByWriteHolds, this)
      heldByWriteHolds = Set()

  /** Releases the locks and answers the reads parked on them (Frontend.answerParkedReads) */
  private def unlock(): Unit = if locked then
    releaseLocks()
    frontend.answerParkedReads(objects.keys)

  private def releaseLocks(): Unit =
    locked = false
    RequirementsLocker.unlock(transactionId, requirements, objects, lockedWrites)
    lockedWrites = Map()


  /** The keys this transaction's update of `objectId` Inserts, decoded from the object data its CRL state holds: none
    * once that update is dropped from it (persistWithoutUpdateOf). Asked only by a key deletion that meets this
    * transaction's blind write (Frontend.awaitBlindInsertsDurable)
    */
  def insertedKeys(objectId: ObjectId): Set[Key] =
    if droppedUpdates.contains(objectId) then Set()
    else objectUpdates.find(_.objectId == objectId).map(u => opsOf(u.data).iterator.collect {
      case o: Insert => o.key
    }.toSet).getOrElse(Set())

  /** This transaction's update of `objectId` is applied here: it issued its commit of the object, or it voted commit,
    * so a deletion of a key it Inserts applied after it (Frontend.awaitBlindInsertsDurable)
    */
  def holdsUpdateOf(objectId: ObjectId): Boolean =
    issuedCommits.contains(objectId) || disposition == TransactionDisposition.VoteCommit

  /** Objects here on which a repair wrote a state newer than this transaction's start: see repairInstalled */
  private var repairedUnder: Set[ObjectId] = Set()

  /** A repair wrote object `objectId` here at object timestamp `at` (Frontend.recordRepairInstall), while this Tx is
    * held or before it was created. Past this transaction's start, the state may hold a later transaction's deletion of
    * a key this one blindly Inserts, which this store never held: an apply of the Insert reports the object
    * (issueCommits)
    */
  def repairInstalled(objectId: ObjectId, at: HLCTimestamp): Unit =
    if pointersById.contains(objectId) && at > txd.startTimestamp then
      repairedUnder += objectId

  private def opsOf(update: DataBuffer): List[KeyValueOperation] =
    KeyValueOperation.decode(update.asReadOnlyBuffer(), ObjectRevision(transactionId), txd.startTimestamp)

  private def trsObjectUpdates: List[ObjectUpdate] =
    if !saveObjectUpdates then Nil
    else if droppedUpdates.isEmpty then objectUpdates
    else objectUpdates.filterNot(ou => droppedUpdates.contains(ou.objectId))

  /** Objects this transaction allocates whose load found the store's existing state rather than a fresh one: a
    * replayed allocation. Every requirement on them fails (RequirementsChecker.check, ObjectExists), so the replay
    * never overwrites the live object (transaction-requirements 9.4)
    */
  private var allocatedOver: Set[ObjectId] = Set()

  /** The objects this transaction allocates on a backend miss here (allocationLoaded) */
  private var allocatedHere: Set[ObjectId] = Set()

  /** This store voted to commit the allocation of `objectId` and has not applied it: its fresh state is known only to
    * this transaction, so a client read misses. The store answers `AllocationPending` rather than `ObjectNotFound`
    * (Frontend.backendReadComplete; it parks the read until this is false, Frontend.parkAllocationRead), so a read
    * straight after the allocation commits cannot prove the object deleted (transaction-requirements 9.4). Once
    * doCommit starts, the in-flight commit's state is served
    */
  def allocationUnapplied(objectId: ObjectId): Boolean =
    allocatedHere.contains(objectId) && disposition == TransactionDisposition.VoteCommit && !committing &&
      !committed && !oresolution.contains(false)

  // ---- Object loading ----

  /** The store's state of `os.objectId`, from its cache or backend. For an object this transaction allocates, the
    * object already exists here. See allocatedOver
    */
  def objectLoaded(os: ObjectState): Unit =
    if txd.allocatingObjects.contains(os.objectId) then
      logger.warn(s"Tx $transactionId allocates object ${os.objectId}, which store $storeId already holds " +
        s"(revision ${os.metadata.revision.lastUpdateTxUUID}): a replayed allocation, refused")
      allocatedOver += os.objectId
    // Ensures every transaction uses this state, and keeps it in memory, while this transaction is in progress
    frontend.retain(os, shared = true)
    loadedObject(os)

  /** The store does not hold `objectId`, which this transaction allocates: it gets a fresh, empty state. Only this
    * transaction knows it, so it is not shared with others
    */
  def allocationLoaded(objectId: ObjectId): Unit =
    logger.trace(s"Allocating new object: $objectId in Tx: $transactionId.")
    allocatedHere += objectId
    val os = new ObjectState(objectId, Metadata(ObjectRevision.Allocating, ObjectRefcount.Allocating,
      txd.startTimestamp), pointerOf(objectId).objectType, DataBuffer.Empty)
    frontend.retain(os, shared = false)
    loadedObject(os)

  private def loadedObject(os: ObjectState): Unit = {
    objects += (os.objectId -> os)

    pendingObjectLoads -= 1

    logger.trace(s"Object loaded tx: ${txd.transactionId}. Object: ${os.objectId}. Pending: $pendingObjectLoads")

    if (allObjectsLoaded)
      onAllObjectsLoaded()
  }

  def objectLoadFailed(objectId: ObjectId, err: ReadError.Value): Unit = {
    logger.warn(s"Failed to load object $objectId: $err")

    // A recovered commit vote takes its locks only on the objects that load (RequirementsLocker.lock). A failure other
    // than ObjectNotFound may be transient, and a later load of the object would then find no lock: a conflicting
    // transaction could vote commit on it while this vote stands (transaction-requirements 10.5). A store whose writes
    // are frozen (a full device) must keep serving instead: the object is poisoned, so every later transaction on it
    // votes abort until the store reloads, as after a failed backend commit
    if recovered && disposition == TransactionDisposition.VoteCommit && err != ReadError.ObjectNotFound then
      if frontend.backend.isWriteFrozen then
        logger.error(s"Tx $transactionId: recovered commit vote on store $storeId failed to load object $objectId " +
          s"($err) while the store's writes are frozen. Every transaction on it votes abort until the store reloads")
        frontend.poisonObject(objectId)
      else
        frontend.failStop(s"recovered commit vote of Tx $transactionId failed to load object $objectId: $err")

    pendingObjectLoads -= 1

    if (allObjectsLoaded)
      onAllObjectsLoaded()
  }

  private def onAllObjectsLoaded(): Unit =
    changedHere = RequirementsApplyer.changedObjects(requirements).intersect(objects.keySet)
    if recovered then
      // Frontend orders the recovered transactions' completions. See Frontend.recoveredTransactionLoaded
      frontend.recoveredTransactionLoaded(this, hasVote = disposition != TransactionDisposition.Undetermined)
    else
      completeLoad()

  /** completeLoad has run: for a recovered transaction the Frontend may call it after the objects loaded */
  private var loadCompleted = false

  /** Runs once all objects have loaded (or failed to). Called by Frontend for a recovered transaction */
  def completeLoad(): Unit = {
    loadCompleted = true
    logger.trace(s"AllObjectsLoaded for tx ${transactionId}. Have delayedPrepare: ${delayedPrepare.nonEmpty}")

    // A recovered transaction keeps the vote it persisted: the vote may already have been counted, and recomputing it
    // against state that changed since could contradict it. A recovered commit vote takes its locks again; a recovered
    // abort vote must not become a commit vote that conflicts with a recovered commit vote it collided with.
    // The outcome learned before the objects loaded, if any. Taken before the vote is decided; a prover (see
    // proveCommitted) never resolves itself
    val resolution = oresolution

    // Data adopted before the load is saved before any outcome is applied (see adoptedDataUnsaved)
    saveAdoptedData()

    if !(recovered && disposition != TransactionDisposition.Undetermined) && !awaitingClientPrepare then
      determineDisposition()

    lock()

    // Case Resolution Complete
    resolution.foreach { resolution =>
      resolvedAndAllObjectsLoaded(resolution)
    }

    // Case received prepare before the objects are loaded. This will always be true for the first prepare
    // message as the receivePrepare() method is called immediately after transaction creation. A transaction waiting
    // out a collision, or waiting for in-flight commits, answers when the wait ends
    if !withholdingVote then
      sendDelayedPrepare()

    if needsUnackedCheck then
      frontend.requestUnackedLookup(this)
  }

  // ---- Voting (determineDisposition, proofs) ----

  private def sendDelayedPrepare(): Unit = {
    if muted then
      if mutedAwaitingLoad && allObjectsLoaded then
        mutedAwaitingLoad = false
        if !provenCommitted then
          frontend.forgetMuted(this)
    else if frozen then
      // Past expiry a Tx promises nothing more and sends no vote: one decided after its status reply would contradict
      // the final state that reply reported (ExpiryTally)
      if delayedPrepare.nonEmpty then
        logger.trace(s"Tx $transactionId on store $storeId is frozen past expiry: dropping its delayed prepare response")
      delayedPrepare = None
      saveUndurableVote()
    else if stateDeleted then
      // Resolved aborted while the objects loaded (completeLoad): its state is gone, so its outcome is the answer
      delayedPrepare.foreach(response => answerResolved(response.to))
      delayedPrepare = None
    else delayedPrepare.foreach { response =>
      logger.trace(s"AllObjectsLoaded. Saving to CRL before sending PrepareResponse for tx ${transactionId}")
      val r = response.copy(disposition=disposition, collisions=collisions)
      delayedPrepare = None
      val state = TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates,
        disposition, savedStatus, acceptor.persistentState)
      saveState(state, () =>
        logger.trace(s"AllObjectsLoaded. CRL Save Complete. Sending PrepareResponse for tx ${transactionId}")
        sendPrepareResponse(r)
      )
    }
  }

  /** Sends the prepare response and, for a commit or abort vote, the vote itself to the originating client (an abort
    * vote marked `stale` when its requirements failed only against committed state). Only
    * called from the completion handler of the CRL save that holds the vote: a client may act on the vote (1-RTT
    * commit), so it must be durable first
    */
  private def sendPrepareResponse(r: TxPrepareResponse): Unit =
    net.sendTransactionMessage(r)
    if r.disposition == TransactionDisposition.VoteCommit || r.disposition == TransactionDisposition.VoteAbort then
      txd.originatingClient.foreach: client =>
        net.sendClientResponse(TransactionVote(client, storeId, transactionId, r.disposition,
          stale = r.disposition == TransactionDisposition.VoteAbort && staleAbort))

  /** Why the description breaks a rule the store checks before voting (DescriptionValidator), if it does. Checked
    * at vote only: the result depends on the description and the store's pool alone, so a committed transaction
    * passed it
    */
  private lazy val invalidDescription: Option[String] =
    val reason = DescriptionValidator.validate(txd, storeId, frontend.poolIDA)
    reason.foreach(r => logger.warn(s"Tx $transactionId on store $storeId: refusing its description, which $r"))
    reason

  /** Decides the vote, or withholds it. A muted transaction is proven committed or takes no part, its requirements
    * unchecked. One that has seen no client prepare votes abort, or proves the commit, its requirements unchecked
    * (prefer-abort, see awaitingClientPrepare). An object whose backend commit failed on this store, or that a
    * rebuilt store's inherited votes may lock (Frontend.inheritedVoteLock) gets an abort vote. A live undecided one on
    * an object a write hold covers (Frontend.writeHeld) waits with its vote withheld, no locks and no timer, until the
    * hold changes (writeHoldsEnded). One with a commit in flight, whether or not this transaction builds on it, makes
    * the transaction wait with its vote withheld and no locks taken (see Frontend.hasPendingCommit); the requirements
    * are checked against the state as it is once the commit persists. Otherwise the requirements are checked now, and
    * a collision may be waited out.
    */
  private def determineDisposition(): Unit = if undecidedFrozen then {
    // A frozen Tx never decides a vote: "frozen, loaded and undecided" is then a final non-voter, as its status reply
    // reports it (receiveStatusRequest). Whatever it was waiting for is moot
    waitingOn = Set()
    stopAwaitingInFlightCommits()
    logger.trace(s"Tx $transactionId on store $storeId is frozen past expiry: it decides no vote")
  } else {
    val failed = pointersById.keysIterator.filter(frontend.commitFailed).toList
    val inherited = pointersById.keysIterator.filter(frontend.inheritedVoteLock).toList
    val lockWaits = lockOrderBlocked()
    val inFlight = pointersById.keysIterator.filter(frontend.hasPendingCommit).toSet ++ lockWaits.keySet
    // Only a live, undecided vote is held: never a recovered Tx's, nor one whose outcome is known
    lazy val held =
      if recovered || oresolution.nonEmpty || outcomeKnown then Set[ObjectId]()
      else pointersById.keysIterator.filter(frontend.writeHeld(_, transactionId)).toSet

    if muted && oresolution.isEmpty && !outcomeKnown then
      // Not checked and so not waiting on anything. It never votes commit, and the abort it holds is never sent: it
      // proves the commit if an object shows it, and is otherwise forgotten unanswered (respondToPrepare)
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      disposition = TransactionDisposition.VoteAbort
      if mayProve && appliedHere.nonEmpty then
        proveCommitted()
    else if oresolution.nonEmpty || outcomeKnown then
      // The outcome is known, so no outcome rests on this vote, and lock takes nothing: a commit vote here would hold
      // no locks, yet everything after (checkVoteCommitApplied, holdsUpdateOf) takes a commit voter for one holding
      // them until it applies. It votes abort unchecked; a commit still applies as a non-voter's does
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      decideDisposition(Map(), List(OutcomeKnown()))
    else if !clientPrepared then
      // Prefer-abort (see awaitingClientPrepare): only driver prepares were seen and the wait for the client's is over,
      // or the outcome is known. The requirements are not checked; an object showing the update still proves the commit
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      decideDisposition(Map(), List(NoClientPrepare()))
    else if invalidDescription.nonEmpty then
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      decideDisposition(Map(), List(InvalidDescription(invalidDescription.get)))
    else if failed.nonEmpty || inherited.nonEmpty then
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      decideDisposition(inherited.map(_ -> InheritedVoteLock()).toMap ++
        failed.map(_ -> BackendCommitFailed()), Nil)
    else if lockWaits.nonEmpty && lockWaitBlockExpired && oresolution.isEmpty && !outcomeKnown then
      // Withheld for Tx.CollisionWait by commits waiting in lock order that still wait: an abort vote, which is always
      // safe, ends any cycle of such waits across stores (lockOrderBlocked)
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      logger.debug(s"Tx $transactionId on store $storeId votes abort: committed transactions waiting in lock order " +
        s"to apply over the objects ${lockWaits.keySet} withheld its vote for ${Tx.CollisionWait}")
      decideDisposition(lockWaits.map((oid, waiter) => oid -> TransactionCollision(waiter)), Nil)
    else if held.nonEmpty then
      // A write hold (hot-object repair): the vote waits, no locks taken and nothing checked, until the holds covering
      // it change (writeHoldsEnded). Not a collision wait: checkCollisionWait never ends it. The vote is decided fresh
      // after it, so no collision-wait or lock-order timer started before the hold carries across it: time held never
      // counts toward their aborts
      waitingOn = Set()
      awaitingInFlightCommits = Set()
      collisionWaitStart = 0L
      collisionWaitExpired = false
      lockOrderBlockStart = 0L
      lockWaitBlockExpired = false
      heldByWriteHolds = held
      frontend.awaitWriteHolds(held, this)
      logger.trace(s"Tx $transactionId waits for the write holds on $held before voting")
    else if inFlight.nonEmpty && oresolution.isEmpty && !outcomeKnown then
      // Once the outcome is known the vote no longer matters, so nothing waits for it: a resolved transaction may
      // decide here only because its objects finished loading after the resolution
      waitingOn = Set()
      awaitingInFlightCommits = inFlight
      if lockWaits.isEmpty then
        lockOrderBlockStart = 0L
      else if lockOrderBlockStart == 0L then
        lockOrderBlockStart = System.nanoTime()
      frontend.awaitInFlightCommits(inFlight, this)
      logger.trace(s"Tx $transactionId waits for the in-flight commits of $inFlight before voting")
    else
      awaitingInFlightCommits = Set()
      val ou = objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap

      val (checked, l) = RequirementsChecker.check(transactionId, txd.startTimestamp, requirements, objects, ou,
        frontend.maxSliceSize, frontend.maxKVSliceSize, allocatedOver = allocatedOver,
        allocating = txd.allocatingObjects, carryProofs = this)
      // Only on a rebuilt store that may lack a committed growth its lost incarnation voted for (Frontend, Inherited
      // growth; cross-document-review.md 2.3): no growing update of such an object is admitted until it is repaired
      val m =
        if !frontend.holdsInheritedGrowthLocks then checked
        else checked ++ RequirementsChecker.sliceGrowth(transactionId, txd.startTimestamp, requirements, objects, ou)
          .keysIterator.filter(oid => frontend.inheritedGrowthLock(oid) && !checked.contains(oid))
          .map(_ -> InheritedGrowthLock())

      awaitableHolders(m, l) match
        case Some(holders) =>
          if collisionWaitStart == 0L then
            collisionWaitStart = System.nanoTime()
          waitingOn = holders
          holders.foreach(frontend.awaitLocksReleased(_, this))
          logger.trace(s"Tx $transactionId waits for lock holders $holders before voting")
        case None =>
          waitingOn = Set()
          decideDisposition(m, l)
  }

  private def decideDisposition(m: Map[ObjectId, RequirementError], l: List[RequirementError]): Unit = {
    // Find all objects with transaction collisions for inclusion into the response message
    m.foreach { t => t._2 match {
      case TransactionCollision(txid) =>
        logger.trace(s"Tx ${txd.transactionId}. Collision with Tx $txid")
        collisions = txid :: collisions
      case _ =>
    }}

    disposition = if (m.isEmpty && l.isEmpty) TransactionDisposition.VoteCommit else TransactionDisposition.VoteAbort
    staleAbort = disposition == TransactionDisposition.VoteAbort &&
      m.valuesIterator.forall(RequirementError.stale) && l.forall(RequirementError.stale)
    if votedAt == SlowOp.Unset then votedAt = System.nanoTime()

    if disposition == TransactionDisposition.VoteAbort && oresolution.isEmpty && !outcomeKnown && mayProve &&
      appliedHere.nonEmpty then
      proveCommitted()
    else if (disposition == TransactionDisposition.VoteAbort) {
      m.foreach(t => logger.trace(s"Tx ${txd.transactionId}. Object: ${t._1.uuid}. Requirement Error: ${t._2}"))
      l.foreach(e => logger.trace(s"Tx ${txd.transactionId}. Requirement Error: ${e}"))
      AbortVoteReport.report.record(transactionId, m.toList.map((o, e) => Some(o) -> e) ++ l.map(None -> _))
    }

    if collisionWaitStart != 0L && !collisionWaitReported then
      collisionWaitReported = true
      val outcome =
        if collisionWaitExpired then "timed out"
        else if disposition == TransactionDisposition.VoteCommit then "commit vote"
        else "abort vote"
      AbortVoteReport.report.recordCollisionWait(outcome, System.nanoTime() - collisionWaitStart)

    // Last, once the vote is fixed: a report changes nothing here. Aborts decided without checking the requirements
    // name no object, or only errors that are not reported
    if disposition == TransactionDisposition.VoteAbort && !provenCommitted then
      m.foreach: (oid, err) =>
        if RequirementError.mayBeBehind(err) then
          frontend.onSuspect(oid)
  }

  /** The requirements fail only because this store has applied the transaction: an object it hosts shows the update
    * (see RequirementsApplyer.appliedBy), so the transaction committed. An abort vote here could let a recovery driver
    * decide abort, since the stores that finalized the transaction forgot their Paxos state, and a recovering store
    * would then drop an update that counted towards the write threshold. So the store sends the proposer a proof (a
    * TxResolved with `proof = true`) instead of a vote; only a response already held for the objects to load still
    * goes out, as an abort vote that the driver, once it has the proof, does not count (a recovered commit vote also
    * holds an abort for its UnackedCommits lookup). The proof only keeps the driver from deciding abort:
    * it may come from a store that got the transaction's state without seeing it while the transaction is still live,
    * so the driver resolves late only on a quorum of memoryless promises to a round started after the proof
    * (TransactionDriver.resolveLate). Nothing is saved, no locks are taken, and nothing is recorded in the status
    * cache: a status there must stem from a real outcome.
    *
    * Only a memoryless acceptor proves (mayProve); one holding an accepted abort, or Paxos state recovered from the
    * CRL, votes as usual instead. The prover stays live. It answers later prepares as an ordinary acceptor, with its
    * abort vote and a promise carrying no accepted abort, saved as usual; those promises are what let the driver
    * resolve late. A muted prover keeps sending the proof only. Like any acceptor it is forgotten only on TxFinalized
    * or a late outcome, and applies nothing whatever the outcome (applyNothing): it holds no commit vote, so it is not
    * owed the commit.
    */
  private def proveCommitted(): Unit =
    logger.debug(s"Tx $transactionId on store $storeId: objects $appliedHere already show its update, so it committed. " +
      s"Telling $lastProposer")
    provenCommitted = true
    // A response held for the objects to load stays: its promise was given, and it may answer a driver's post-proof
    // round, which may wait for it (a designated leader may never retransmit). The prepare it answers may even be the
    // first this Tx saw, so it cannot be told from a pre-proof one. It goes out as the abort vote it now is
    // (sendDelayedPrepare); an abort vote with a memoryless promise is always allowed, and a driver counts no promise
    // to a round older than the proof
    sendProof(lastProposer)

  private def sendProof(to: StoreId): Unit =
    net.sendTransactionMessage(TxResolved(to, storeId, transactionId, committed = true, late = false, proof = true))

  // ---- Applying a commit ----

  private def doCommit(): Unit = if (!committed && !committing && allObjectsLoaded) {
    committing = true

    // The reads parked on the locks are answered only once the update is applied in memory, below: answered now, they
    // would show the state it replaces
    val wasLocked = locked
    if locked then releaseLocks()

    // An applied stub: the store already holds this transaction's update (or must never take it through its
    // UnackedCommits entry), so nothing is applied again, as for a recovered commit vote whose entry was found. A
    // recovered vote whose entry names another incarnation applies nothing either (unackedCommitNotOwed).
    //
    // A recovered Tx that did not vote commit applies nothing either (cross-document-review X-W24): it may have applied
    // T as a non-voter and acknowledged it before the crash, so T's finalizer left this store no mark, and with no vote
    // it held no lock keeping a later deletion of a key T blindly Inserts out, so a re-apply could write that key back
    // with no repair to follow. Its report marks the store while T's marker has not written; once T is finalized, the
    // store either acknowledged T in its earlier life, so its backend holds the update, or the finalizer marked it. A
    // non-voter is not counted toward the write threshold, so this costs at most a repair pass
    if appliesNothing then
      if notOwedHere then
        logger.debug(s"Tx $transactionId. Store $storeId is owed nothing through its UnackedCommits entry: nothing " +
          s"is applied")
      else if recoveredNonVoter then
        logger.debug(s"Tx $transactionId. Store $storeId recovered it without a commit vote: nothing is applied, its " +
          s"objects $changedHere are reported for repair")
      else
        logger.debug(s"Tx $transactionId. Store $storeId holds an applied stub for it: nothing is applied again")
      pendingObjectCommits = 0
      issuedCommits = Set()
      // Reported as not committed here: a store holding a stub may never have seen the transaction (owed, no Tx), so
      // the finalizer of a non-late commit of it (a replay's) marks this store for repair rather than trusting it
      objectCommitErrors = changedHere.toList
    else
      issueCommits()
    appliedAt = System.nanoTime()
    if wasLocked then frontend.answerParkedReads(objects.keys)

    // After the commits are issued, so that they are what the next transactions on these objects wait for
    if commitQueued then
      commitQueued = false
      frontend.heldCommitIssued(changedHere, this)
    if finalizeDeferred then
      finalizeDeferred = false
      frontend.transactionFinalized(transactionId, stub = Option.when(stubDue)(txd.startTimestamp), by = Some(this))

    // Nothing was committed, so no commit completions will arrive to trigger the notification.
    // Without this the proposer never learns this store's outcome. A synchronous backend may already have completed
    // every commit inside issueCommits (committed), which must not conclude them twice
    if pendingObjectCommits == 0 && !committed then
      allObjectCommitsComplete()
  }

  /** A recovered Tx that did not vote commit: its commit applies nothing (doCommit) */
  private def recoveredNonVoter: Boolean = recovered && disposition != TransactionDisposition.VoteCommit

  /** Whether a commit here applies nothing (doCommit): the store is owed nothing through its UnackedCommits entry
    * (notOwedHere), the Tx was recovered without a commit vote, or the store holds an applied stub. Such a commit
    * writes nothing a vote or an earlier commit could be run over by, so it neither waits in lock order
    * (awaitLockOrder) nor for its turn (holdForTurn)
    */
  private def appliesNothing: Boolean =
    notOwedHere || recoveredNonVoter || frontend.hasAppliedStub(transactionId)

  private def issueCommits(): Unit = {
    val ou = objectUpdates.iterator.map(ou => ou.objectId -> ou.data).toMap

    // An object whose earlier backend commit failed is neither changed nor committed: missing from the objects applied
    // to, it is uncommittable and reported in TxCommitted, and repair restores it
    val changed = RequirementsApplyer.changedObjects(requirements)
    val failedHere = objects.keySet.filter(oid => changed.contains(oid) && frontend.commitFailed(oid))
    failedHere.foreach { objectId =>
      logger.warn(s"Tx $transactionId. Store $storeId does not apply the committed update of object $objectId: an " +
        s"earlier backend commit of it failed")
    }

    val reinserts = blindReinsertObjects(ou, failedHere)

    val result = RequirementsApplyer.apply(transactionId, txd.startTimestamp, requirements,
      objects -- failedHere, ou, frontend.maxSliceSize, frontend.maxKVSliceSize, allocatedOver, txd.allocatingObjects,
      carryProofs = this)

    // Objects that threw partway through their update hold partially-applied, potentially
    // corrupt state. Drop them from the cache so the next access reloads the last durable
    // version from the backing store rather than serving the corruption.
    result.failed.foreach { objectId =>
      logger.error(s"Tx $transactionId. Discarding cached state of object $objectId after a failed update")
      frontend.discard(objectId)
    }

    // Skipped because they already show this transaction's update (see proveCommitted): applied, though not by this
    // commit. Only skipped objects are looked at, so a commit applied normally pays nothing for this.
    //
    // A recovered commit vote's changed object that fails its re-check holds the update too: the vote held its locks
    // until it applied, and relocked them at recovery, so the object changed only through this update and the writes
    // after it in lock order (awaitLockOrder; at recovery every commit vote relocks before a Tx that does not relock
    // completes its load, Frontend.recoveredTransactionLoaded). The store applied the update before the crash and a
    // later transaction superseded it, or the update leaves no trace (a refcount, key deletes), or its data was dropped
    // from the CRL state once applied (persistWithoutUpdateOf, after a deletion of the object or of a key it inserts).
    // A re-applied Insert of an absent key was never applied: a key's deletion reaches the backend only once no CRL
    // state holds a blind Insert of it (Frontend.awaitBlindInsertsDurable), so it applies again, and is not skipped
    val skippedObjects = objects.filter((oid, _) => result.skipped.contains(oid) && !failedHere.contains(oid))
    val recoveredApplied =
      if recovered && disposition == TransactionDisposition.VoteCommit then
        skippedObjects.keySet.filter(oid => changed.contains(oid) && !result.failed.contains(oid))
      else Set[ObjectId]()
    val alreadyApplied = RequirementsApplyer.appliedBy(transactionId, txd.startTimestamp, requirements, skippedObjects,
      allocatedOver) ++
      recoveredApplied
    if alreadyApplied.nonEmpty then
      logger.debug(s"Tx $transactionId. Store $storeId already holds the committed update of objects $alreadyApplied")

    result.skippedReasons.filterNot((objectId, _) => failedHere.contains(objectId) || alreadyApplied.contains(objectId))
      .foreach { (objectId, reason) =>
      val current = objects.get(objectId).map(_.metadata.revision.lastUpdateTxUUID)
      logger.warn(s"Tx $transactionId. Store $storeId cannot apply the committed update of object $objectId: $reason. " +
        s"Vote: $disposition. Client prepare seen: $clientPrepared. Revision on store: $current")
    }

    checkVoteCommitApplied(result, failedHere, alreadyApplied, changed)

    val uncommittable = result.uncommittable -- alreadyApplied

    // Count what is actually committed. uncommittable may name objects this store never
    // loaded, so objects.size - uncommittable.size can undercount the commits in flight.
    // Objects the transaction only locks are unchanged: they get no backend commit, nor do those already applied
    val toCommit = objects.valuesIterator
      .filter(os => changed.contains(os.objectId) && !result.uncommittable.contains(os.objectId)).toList

    pendingObjectCommits = toCommit.size
    issuedCommits = toCommit.iterator.map(_.objectId).toSet

    // A recovered transaction that did not vote commit here never gets this far: it applies nothing (doCommit)
    val reportedReinserts = toCommit.map(_.objectId).filter(reinserts.contains)
    if reportedReinserts.nonEmpty then
      logger.debug(s"Tx $transactionId. Store $storeId applies a blind Insert of an absent key to objects " +
        s"${reportedReinserts.mkString(", ")}, on which a later write may have deleted it: reported for repair")

    // Assigned before the commit loop: a synchronous backend completes inside it
    objectCommitErrors = uncommittable.toList ++ reportedReinserts

    toCommit.foreach { os =>
      val allocating = txd.allocatingObjects.contains(os.objectId)
      val form = UpdateForm.of(os.objectId, requirements, ou, allocating)
      val cs = CommitState(pointerOf(os.objectId), os.metadata, os.objectType, os.data, allocating, form)
      val oid = os.objectId
      val deletes = requirements.exists {
        case r: KeyValueUpdate => r.objectPointer.id == oid && r.deletesKeys
        case _ => false
      }
      // Only an update flagged deletesKeys may hold a Delete (RequirementsChecker, UnflaggedDelete)
      val deletedKeys: Set[Key] =
        if !deletes then Set()
        else ou.get(oid).map(u => opsOf(u).iterator.collect { case o: Delete => o.key }.toSet).getOrElse(Set())
      frontend.recordKeyDeletions(oid, deletedKeys, txd.startTimestamp)

      frontend.commit(os, cs, transactionId, () => deletedKeys)
    }
  }

  /** A commit voter that cannot hold the update it voted for has already dropped its locks (doCommit): its vote, which
    * may count towards the write threshold, would then stand for neither.
    *
    * An apply that threw fail-stops the store (Frontend.failStop): its in-memory state is corrupt.
    *
    * A live voter's changed object whose re-check fails is an invariant violation: a committed write that does not
    * depend on this one never applies over this vote's locks before it (awaitLockOrder), so the state changed under
    * the locks (Frontend.discard) or two conflicting transactions committed; a size re-check cannot fail, as the votes
    * held together fit together (RequirementsChecker.checkKVSliceSize). It is logged as one, naming the
    * transaction the object now shows, skipped and reported, so the finalizer marks the store for repair.
    * Not an allocation the backend missed (allocatedHere): the store holds no copy of it, so no lock was lost, and
    * every other transaction on it misses and votes abort.
    *
    * A lock-only object whose re-check fails has no update to lose: it is skipped, logged and reported. A later commit
    * applied first over the lock explains it, as a lock-only vote is not waited for: a fence takeover over a block
    * commit's SharedRevisionLock, an allocator's follow-up write, a key writer over a SharedKeyGuard (whose object
    * RequirementsApplyer.changedObjects also excludes). A rebuilt
    * store votes abort on the objects its lost incarnation's votes may back (Frontend.inheritedVoteLock), so a lock
    * lost to a rebuild is not a cause.
    */
  private def checkVoteCommitApplied(result: RequirementsApplyer.Result, failedHere: Set[ObjectId],
                                     alreadyApplied: Set[ObjectId], changed: Set[ObjectId]): Unit =
    if disposition == TransactionDisposition.VoteCommit then
      val threw = result.failed -- failedHere
      if threw.nonEmpty then
        frontend.failStop(s"Tx $transactionId voted commit but its update of objects $threw threw")
      else
        def shows(oid: ObjectId): String =
          val now = objects.get(oid).map(_.metadata.revision.lastUpdateTxUUID.toString).getOrElse("not loaded")
          s"${result.skippedReasons.get(oid).map(_.toString).getOrElse("not applied")}; now shows Tx $now"
        val skipped = result.uncommittable -- alreadyApplied -- failedHere
        val invalidated = skipped.filter(oid => changed.contains(oid) && objects.contains(oid) &&
          !allocatedHere.contains(oid))
        if !recovered && invalidated.nonEmpty then
          logger.error(s"INVARIANT VIOLATION: Tx $transactionId on store $storeId voted commit and committed, but " +
            s"its requirements no longer hold on objects " +
            s"${invalidated.toList.map(oid => s"$oid (${shows(oid)})").mkString(", ")}: the state changed under its " +
            s"locks, or two conflicting transactions committed. Skipped and reported")

  /** Objects on which this apply writes back a key the store may have held deleted: a blind Insert of a key now
    * absent, where a repair wrote, or found current, a state newer than this transaction's start (repairInstalled),
    * where this Tx did not vote commit here (it held no key lock that kept a later deletion out) and a committed
    * Delete of the key started since applied here, a no-op over the absent key included (Frontend.keyDeletedSince),
    * or, where the installs a repair recorded may be lost with an earlier life of the store, any write newer than its
    * start reached the object: for a recovered commit vote, and for a transaction started before the load plus a margin
    * (Frontend.installsForgotten). The state may hold a later transaction's deletion of the key at a store that never
    * held T's update. The apply still runs, and reports the object, so the finalizer marks the store and repair
    * installs the object's current state (transaction-requirements 9.4, 10.5c). A non-voter is not counted toward the
    * write threshold, so its report costs a repair pass, not margin. On a store not just loaded, a non-voter's Insert
    * of a key no deletion reached reports nothing, and a commit voter applied normally decodes nothing here
    */
  private def blindReinsertObjects(ou: Map[ObjectId, DataBuffer], failedHere: Set[ObjectId]): Set[ObjectId] =
    val nonVoter = disposition != TransactionDisposition.VoteCommit
    val installsForgotten = recovered || frontend.installsForgotten(txd.startTimestamp)
    requirements.iterator.collect {
      case r: KeyValueUpdate if r.requiredRevision.isEmpty => r.objectPointer.id
    }.filter { oid =>
      objects.get(oid).exists { state =>
        val suspect = repairedUnder.contains(oid) ||
          (installsForgotten && state.metadata.timestamp > txd.startTimestamp)
        // An undecodable update fails its re-check and is skipped and reported by the apply: it writes nothing back
        (suspect || nonVoter) && !failedHere.contains(oid) && state.kvState.exists { kvs =>
          ou.get(oid).exists(u => scala.util.Try(opsOf(u)).toOption.exists(_.exists {
            case o: Insert => !kvs.content.contains(o.key) &&
              (suspect || frontend.keyDeletedSince(oid, o.key, txd.startTimestamp))
            case _ => false
          }))
        }
      }
    }.toSet

  private def allObjectCommitsComplete(): Unit = {
    committed = true
    backendCommittedAt = System.nanoTime()
    // A failed backend commit keeps the object data: a reloaded store recovers the transaction from it and retries the
    // commit through its UnackedCommits entry (keptForReplay). See Frontend.transactionFinalized
    if !keptForReplay then
      saveObjectUpdates = false
      crl.dropTransactionObjectData(storeId, transactionId)
    val m = TxCommitted(lastProposer, storeId, transactionId, objectCommitErrors, keptForReplay)
    net.sendTransactionMessage(m)
  }

  private def resolvedAndAllObjectsLoaded(committed: Boolean): Unit = {
    if committed && commitAwaitsData then
      logger.trace(s"Holding the commit of $transactionId until its object data arrives")
      commitHeld = true
    else if committed && awaitLockOrder() then
      logger.trace(s"Holding the commit of $transactionId until the commit votes it would run over resolve")
      commitHeld = true
    else if committed && holdForTurn() then
      // Never issued while an earlier commit of the same object is in flight. Locks are kept until it is applied
      logger.trace(s"Holding the commit of $transactionId until earlier commits of its objects persist")
      commitHeld = true
    else
      if (committed)
        doCommit()
      else
        stateDeleted = true
        frontend.deleteTransactionState(transactionId)

      unlock() // Ensure we've unlocked the objects now that result of the Tx is known

      releaseObjects()
  }

  private var objectsReleased = false

  /** Releases this transaction's references to its objects. Also called by Frontend when it forgets a transaction
    * whose objects have not all loaded, which therefore never reached resolvedAndAllObjectsLoaded. A commit held for
    * its turn keeps them, and its locks, until it is applied.
    */
  def releaseObjects(): Unit = if !objectsReleased && !commitHeld then
    objectsReleased = true
    unlock()
    objects.valuesIterator.foreach(frontend.release)
    // After the commit was applied: a waiter built on it now finds the revision it requires
    frontend.locksReleased(transactionId)

  /** @param record whether to record the outcome in the host's status cache: not for an outcome learned from the
    *               UnackedCommits tree (see unackedCommitFound), which its CRL saves record as Unresolved
    *               (savedStatus)
    */
  private def resolved(committed: Boolean, record: Boolean = true): Unit = if (oresolution.isEmpty) {
    oresolution = Some(committed)
    outcomeAt = System.nanoTime()
    // A held late commit resolved by a non-late outcome no longer waits for its lookup: its answer is dropped, and
    // the Tx concludes as any resolved Tx does (TxFinalized, a late outcome, or expiry: mayExpire)
    lateCommitHeld = false

    endVoteWaits()

    txStatus = if (committed)
      TransactionStatus.Committed
    else
      TransactionStatus.Aborted

    if record then
      statusCache.updateStatus(transactionId, txStatus, late = lateOutcome)
    else
      resolvedFromTree = true

    if (allObjectsLoaded)
      resolvedAndAllObjectsLoaded(committed)
  }

  /** Adopts the object data of a prepare that has some this Tx lacks: the first prepare to arrive may have been a
    * driver's, which carries none, while the client's was lost or delayed. A vote already given stands, but the data
    * is still needed to apply a commit decided by the other stores' votes. See commitAwaitsData. A commit voter adopts
    * nothing: it held all its data when it voted (a vote without it fails MissingObjectUpdate), so whatever it lacks
    * was dropped on purpose (persistWithoutUpdateOf), and a recovered vote must keep taking that update as applied
    * rather than apply it again over the deletion that dropped it (transaction-requirements 10.5b)
    */
  private def adoptObjectUpdates(m: TxPrepare): Unit =
    val have = objectUpdates.iterator.map(_.objectId).toSet
    val added = m.objectUpdates.filterNot(ou => have.contains(ou.objectId))
    if added.nonEmpty && disposition != TransactionDisposition.VoteCommit && !committing && !committed &&
      !stateDeleted then
      objectUpdates = objectUpdates ++ added
      // A muted Tx applies nothing, so its data need not be durable
      if !muted then
        adoptedDataUnsaved = true
        saveAdoptedData()

  // ---- Paxos messages ----

  def receivePrepare(m: TxPrepare): Unit = if stateDeleted then answerResolved(m.from) else {
    logger.trace(s"*** Got Prepare: ${m.transactionId}")
    lastProposer = m.from

    if m.fromClient then
      if !clientPrepared then
        reportLateClientPrepare((HLCTimestamp.now - txd.startTimestamp).toMillis)
        preparedAt = System.nanoTime()
      clientPrepared = true

    adoptObjectUpdates(m)

    // The client re-sends its prepares until it learns the outcome, whether or not any driver is
    // making progress. Counting them as activity would keep a transaction whose designated leader
    // is offline from ever looking idle, so no other store would take it over. Nor do a learn-only driver's
    // (fromProposer)
    if !m.fromClient && fromProposer(m.from) then
      updateLastEvent()

    if (committed) {
      // Ensure the proposer knows we've successfully committed
      val txc = TxCommitted(lastProposer, storeId, transactionId, objectCommitErrors, keptForReplay)
      net.sendTransactionMessage(txc)
    }

    releaseHeldCommit()

    answerPrepare(m)
  }

  /** Answers a prepare, unless the vote is withheld: while object data is missing, or while waiting out a collision or
    * for in-flight commits, whose end answers the latest such prepare
    */
  private def answerPrepare(m: TxPrepare): Unit = {
    if provenCommitted then
      // See proveCommitted. Allowed by Paxos: the vote was decided (abort) and the acceptor has no state to report
      if muted then sendProof(m.from) else answerPrepareAsAcceptor(m)
    else if awaitingClientPrepare && !recovered then
      logger.trace(s"Withholding the vote on ${m.transactionId} until the client's prepare arrives")
    else
      // completeLoad left the vote undecided if the Tx was waiting for the client's prepare then. A wait for in-flight
      // commits ends only when they persist. A recovered Tx left undecided decides here too, once completeLoad ran
      if loadCompleted && oresolution.isEmpty && disposition == TransactionDisposition.Undetermined &&
        awaitingInFlightCommits.isEmpty && heldByWriteHolds.isEmpty then
        determineDisposition()
        lock()

      if provenCommitted then
        () // proveCommitted answered this prepare's sender
      else if withholdingVote then
        pendingCollisionPrepare = Some(m)
      else
        respondToPrepare(m)
  }

  private def respondToPrepare(m: TxPrepare): Unit =
    if muted then
      // No promise and no vote: see muted. Decided once the objects are loaded, which the proof of commit needs
      if allObjectsLoaded then
        frontend.forgetMuted(this)
      else
        mutedAwaitingLoad = true
    else
      answerPrepareAsAcceptor(m)

  /** Answers a proposer of a Tx whose state was deleted (stateDeleted) with its decided abort instead of a promise or
    * an acceptance, which would need a save. Sound for Paxos: the abort is the value already chosen (learned from a
    * driver's TxResolved, a TxFinalized, a recovered resolution or an adopted expiry outcome), so a proposer that
    * learns it from here only learns the chosen value, and this acceptor, promising and accepting nothing, can help
    * choose no other. Store answers the same from the status cache while it holds the outcome; this holds past its
    * eviction */
  private def answerResolved(to: StoreId): Unit =
    logger.trace(s"Tx $transactionId on store $storeId: its aborted state is deleted; answering $to with the abort")
    net.sendTransactionMessage(TxResolved(to, storeId, transactionId, committed = false, late = false, proof = false))

  private def answerPrepareAsAcceptor(m: TxPrepare): Unit =
    if stateDeleted then answerResolved(m.from) else answerPrepareWithState(m)

  private def answerPrepareWithState(m: TxPrepare): Unit = if frozen then
    logger.trace(s"Tx $transactionId on store $storeId is frozen past expiry: no promise to ${m.from}")
    saveUndurableVote()
  else {
    val result = acceptor.receivePrepare(Prepare(m.proposalId)) match {
      case Right(p) => Right(TxPrepareResponse.Promise(p.lastAccepted))
      case Left(n) => Left(TxPrepareResponse.Nack(n.promisedProposalId))
    }

    val txr = TxPrepareResponse(m.from, storeId, transactionId, result, m.proposalId, disposition, collisions,
      Some(frontend.incarnation))
    logger.trace(s"*** PrepareResponse: ${m.transactionId}, Disposition:$disposition. All Objects Loaded: $allObjectsLoaded")

    if allObjectsLoaded then
      val state = TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates,
        disposition, savedStatus, acceptor.persistentState)
      saveState(state, () =>
        logger.trace(s"CRL Transaction save complete. Sending PrepareResponse: ${m.transactionId}")
        sendPrepareResponse(txr)
      )
    else
      logger.trace(s"Not all objects loaded. Delaying PrepareResponse: ${m.transactionId}")
      delayedPrepare = Some(txr)
  }

  def receiveAccept(m: TxAccept): Unit = if stateDeleted then answerResolved(m.from) else if !muted && !frozen then {
    updateLastEvent()

    val result = acceptor.receiveAccept(Accept(m.proposalId)) match {
      case Right(_) => Right(TxAcceptResponse.Accepted)
      case Left(n) => Left(TxAcceptResponse.Nack(n.promisedProposalId))
    }
    val tar = TxAcceptResponse(m.from, storeId, transactionId, m.proposalId, result)
    val state = TransactionRecoveryState(storeId, serializedTxd, trsObjectUpdates,
      disposition, savedStatus, acceptor.persistentState)

    saveState(state, () =>
      logger.trace(s"CRL Accept save completed for tx: ${tar.transactionId}. Sending AcceptResponse")
      net.sendTransactionMessage(tar)
    )
  }

  def receiveResolved(m: TxResolved): Unit =
    // A proof is meant for drivers only (see proveCommitted): it is no outcome. Store hands every TxResolved to the
    // Frontend as well as to its driver, so the proposer's own Tx sees the proofs sent to it
    if !m.proof then
      reportConflictingOutcome("TxResolved", m.committed, m.from)
      reportLateOutcome("TxResolved", m.from)
      updateLastEvent()
      if provenCommitted then
        // A prover is an acceptor: it forgets only on TxFinalized or a late outcome, which implies the transaction was
        // finalized (as in lateCommit). A non-late resolution changes nothing and records nothing
        if m.late then
          applyNothing(m.committed, finalMessage = true, late = true)
      else if m.committed && m.late then
        lateCommit()
      else if m.committed || !holdAbort(m) then
        resolved(m.committed)

  /** An outcome opposite to the one this Tx already holds is a split decision (P19): logged as an error and
    * counted by the host status cache. The Tx keeps what it holds, as before
    */
  private def reportConflictingOutcome(kind: String, committed: Boolean, from: StoreId): Unit =
    ofinalized.orElse(oresolution).foreach: held =>
      if held != committed then
        statusCache.recordSplitDecision(transactionId,
          s"Tx on store $storeId holding the outcome $held received $kind(committed = $committed) from $from")

  /** Returns false if the Frontend must not forget the Tx now: the finalization is held for a UnackedCommits lookup
    * (see needsUnackedCheck and lateCommit), or the Tx already concluded itself (applyNothing, lateCommit)
    */
  def receiveFinalized(m: TxFinalized): Boolean =
    reportConflictingOutcome("TxFinalized", m.committed, m.from)
    if ofinalized.nonEmpty then
      // Already concluded: a Tx is kept past its finalization only by a held commit (finalizeDeferred), which the
      // Frontend has dropped from `transactions` by then, so a later TxFinalized takes its no-Tx path, which hands
      // `owed` to the held Txs (Frontend.deferredFinalizations). Any other finalized Tx was already forgotten, its
      // state deleted or replaced: nothing is left for `owed` to change here
      true
    else
      reportLateOutcome("TxFinalized", m.from)
      updateLastEvent()
      // Remembered until the CRL state would be deleted, which may wait for backend commits (crash-recovery-log 3.6)
      if m.committed && !m.late && m.owed.contains(storeId) then
        stubDue = true
      if provenCommitted then
        applyNothing(m.committed, finalMessage = true, late = m.late)
        false
      else if m.committed && m.late then
        lateCommit()
        false
      else if !m.committed && holdAbort(m) then
        false
      else
        finalized(m.committed)
        true

  // ---- Finalization, late commits and UnackedCommits ----

  private def finalized(committed: Boolean): Unit =
    resolved(committed)
    ofinalized = Some(committed)
    releaseHeldCommit()
    // Whatever the outcome: a prepare from a recovery driver may have saved this Tx again (an abort whose state was
    // deleted saves nothing more: stateDeleted). Deferred
    // while backend commits of a committed transaction are outstanding or failed, or still held for their turn
    if commitHeld then
      finalizeDeferred = true
      frontend.finalizationDeferred(this)
    else
      frontend.transactionFinalized(transactionId, stub = Option.when(stubDue)(txd.startTimestamp), by = Some(this))
    statusCache.updateStatus(transactionId, txStatus, finalized = true, late = lateOutcome)

  /** A late commit: the driver learned the commit only after the transaction was finalized and forgotten
    * (docs/superpowers/specs/2026-11-09-replay-pins-design.md, 1c). Every other acceptor forgot it on TxFinalized, so
    * its finalization completed, and a store is owed the commit only if its UnackedCommits entry says so.
    *  - Already resolved committed: the commit was learned normally and is applied, or held, as usual. It finalizes,
    *    replacing its CRL state by an applied stub if TxFinalized listed this store in `owed` or it applied the update
    *    through its entry. Otherwise no TxFinalized listing `owed` reached it, so an entry may still name it: it looks
    *    the entry up first (addendum A, case 3), writes a stub if found and is forgotten either way; a failed
    *    lookup is retried at heartbeat, an unanswered one awaited.
    *  - Undecided with its own commit vote, recovered or live: an applied stub means the store already holds the
    *    update, so it applies nothing. Otherwise held for a lookup started now (one per hold, so a
    *    retransmit does not push the lookup that counts further away). An entry applies the update
    *    (unackedCommitFound), none applies nothing (unackedCommitAbsent). A failed lookup is retried at heartbeat, an
    *    unanswered one awaited (Frontend.retryUnackedLookups).
    *  - Otherwise (an abort vote, no vote, a muted Tx, or an abort already learned): applies nothing.
    * The Tx concludes itself: the Frontend forgets it here, not on the message.
    *
    * Applied stubs (docs/superpowers/specs/2026-11-09-replay-pins-addendum-design.md, A, transaction-recovery 5.4)
    * close the residual of a stale entry: a store that cast a counted commit vote and acknowledged after errorTimeout
    * has an entry until its repair scan reconciles it, but it wrote a stub when it forgot T, so a replayed client
    * prepare reaching it with a passing commit vote applies nothing. What remains is a store named in `owed` that never
    * received that TxFinalized and holds no Tx for T: it never saw T, at most width - writeThreshold of the pool, which
    * repair restores
    */
  private def lateCommit(): Unit =
    lateOutcome = true
    oresolution match
      case Some(true) if stubDue || frontend.hasAppliedStub(transactionId) =>
        finalized(true)
        frontend.forget(this)
      case Some(true) =>
        // Applied here, and forgotten without a TxFinalized listing `owed` (lost, and its heartbeat driver resolved it
        // through a late or relay path): an entry may name this store, so it looks first (addendum A, case 3)
        if !forgetLookupHeld then
          forgetLookupHeld = true
          logger.debug(s"Tx $transactionId on store $storeId: late commit of an applied transaction, looking up its " +
            s"UnackedCommits entry before forgetting it")
          frontend.requestUnackedLookup(this)
      case None if disposition == TransactionDisposition.VoteCommit && frontend.hasAppliedStub(transactionId) =>
        // The store already holds the update: whatever the tree says, nothing is applied again
        applyNothing(committed = true, finalMessage = true, late = true)
      case None if disposition == TransactionDisposition.VoteCommit =>
        if !lateCommitHeld then
          lateCommitHeld = true
          logger.info(s"Tx $transactionId on store $storeId: late commit, looking up its UnackedCommits entry")
          frontend.requestUnackedLookup(this)
      case _ =>
        applyNothing(committed = true, finalMessage = true, late = true)

  /** Concludes the Tx without applying anything: no commit and no TxCommitted. Its CRL state is deleted, its locks and
    * objects released, the outcome recorded in the status cache as the real message gave it, and it is forgotten. For
    * a late commit not owed to this store, and for a prover (see proveCommitted) on any outcome. Never called once a
    * commit was issued or held: a late commit of a Tx that already resolved committed finalizes instead
    *
    * @param finalMessage the outcome came in a TxFinalized, so the status cache marks it finalized
    */
  private def applyNothing(committed: Boolean, finalMessage: Boolean, late: Boolean): Unit =
    lateCommitHeld = false
    heldAborts = Nil
    endVoteWaits()
    delayedPrepare = None
    if oresolution.isEmpty then
      oresolution = Some(committed)
      outcomeAt = System.nanoTime()
      txStatus = if committed then TransactionStatus.Committed else TransactionStatus.Aborted
    ofinalized = Some(committed)
    lateOutcome = late
    // Nothing was committed here, so nothing waits for backend commits
    frontend.transactionFinalized(transactionId, stub = Option.when(committed && stubDue)(txd.startTimestamp),
      by = Some(this))
    unlock()
    releaseObjects()
    statusCache.updateStatus(transactionId,
      if committed then TransactionStatus.Committed else TransactionStatus.Aborted, finalized = finalMessage,
      late = late)
    logger.debug(s"Tx $transactionId on store $storeId applies nothing of its ${if late then "late " else ""}" +
      s"${if committed then "commit" else "abort"}: ${if provenCommitted then "it proved the commit" else "not owed"}")
    frontend.forget(this)

  /** Holds an abort resolution of a recovered commit vote until a UnackedCommits lookup started after it completes.
    * A lookup already in flight does not count: the entry may have been written after it read the tree. Only the
    * first held abort starts the wait: a later one (a driver's retransmit) replaces the held message, and moving the
    * wait forward again would let retransmits keep every lookup from counting. A held TxFinalized is kept over a later
    * TxResolved, which would resolve the Tx without finalizing it
    */
  private def holdAbort(m: TxMessage): Boolean =
    if needsUnackedCheck && !abortsAccepted then
      val first = heldAborts.isEmpty
      val finalizedHeld = heldAborts.exists(_.isInstanceOf[TxFinalized])
      if m.isInstanceOf[TxFinalized] || !finalizedHeld then
        heldAborts = List(m)
      if first then
        frontend.requestUnackedLookup(this)
      true
    else
      false

  /** The pool's UnackedCommits tree holds this store's entry for the transaction: this store cast a commit vote that
    * the commit relied on and had not acknowledged applying it when it was finalized, so it is owed the commit. The
    * saved update is applied through the normal commit path, its requirements re-checked so nothing is applied twice.
    *
    * Found by a recovered vote's check, the Tx resolves committed but is not forgotten: it keeps its CRL and acceptor
    * state, so acceptors still forget only on TxFinalized (the late premise of TransactionDriver.resolveLate), and
    * waits for TxFinalized, or for its heartbeat driver to learn the outcome. It records nothing in the host's status
    * cache: it answers for itself, and a cached Committed would let a sibling store resolve a replay committed. A later
    * abort or late commit concludes it without applying anything again.
    *
    * Found for a held late commit, it applies its update and is forgotten as finalized: every other acceptor forgot
    * the transaction on TxFinalized. The tree entry is left for the repair scan either way.
    *
    * Either way an applied stub replaces its CRL state when it is forgotten, so a replay never applies the update here
    * again through the entry. A stub already held means the store has the update: a held late commit applies nothing,
    * and a recovered vote resolves committed without applying anything (doCommit), kept until TxFinalized as above.
    * Found for a late commit of a transaction already applied here (lateCommit), it writes the stub and is forgotten
    */
  def unackedCommitFound(): Unit =
    if forgetLookupHeld && ofinalized.isEmpty then
      // A late commit of a transaction applied here (lateCommit): the store already holds the update
      forgetLookupHeld = false
      stubDue = true
      logger.debug(s"Store $storeId found its UnackedCommits entry for applied transaction $transactionId: an " +
        s"applied stub replaces its state")
      finalized(true)
      frontend.forget(this)
    else if lateCommitHeld && oresolution.isEmpty && frontend.hasAppliedStub(transactionId) then
      applyNothing(committed = true, finalMessage = true, late = true)
    else if awaitsUnackedLookup then
      // Applied through the entry: the stub replaces the CRL state when the Tx is forgotten (addendum A, case 2). A
      // stub already held means the store has the update, and doCommit applies nothing
      stubDue = true
      // Found after an expiry Discard: no quorum holds T, so it committed and was finalized, and no TxFinalized will
      // come. Applied and forgotten as a held late commit is
      val late = lateCommitHeld || expiryDiscardDecided
      if late then
        lateOutcome = true
      lateCommitHeld = false
      heldAborts = Nil
      updateLastEvent()
      if late then
        finalized(true)
      else
        resolved(true, record = false)
        // Its store's driver for it holds the proof: given when it starts, or by the Frontend now if one runs
        // (Frontend.onCommitProven, Store.giveProof)
        foundUnackedEntry = true
      val changed = RequirementsApplyer.changedObjects(requirements).intersect(pointersById.keySet)
      def ids(objects: Iterable[ObjectId]) = objects.map(_.uuid).mkString(", ")
      val outcome =
        if commitHeld then
          s"its commit is held until its object data or earlier commits of its objects arrive (objects: ${ids(changed)})"
        else if !committing then
          s"it is applied once its objects load (objects: ${ids(changed)})"
        else if issuedCommits.isEmpty then
          s"no object took its update: already applied or uncommittable (objects: ${ids(changed)})"
        else
          s"applying its update to objects ${ids(issuedCommits)}" +
            (if issuedCommits.size < changed.size then s", skipping ${ids(changed -- issuedCommits)}" else "")
      val kind = if late then "late commit of transaction" else "committed transaction"
      logger.debug(s"Store $storeId learned $kind $transactionId from the UnackedCommits tree: $outcome")
      if late then
        frontend.forget(this)

  /** The pool's UnackedCommits tree holds this store's entry for the transaction, but it names another incarnation
    * of the store (the one whose vote counted, lost to a rebuild since): T committed, and this incarnation is owed
    * nothing through the entry. A replayed client prepare at a rebuilt store would otherwise apply T over newer state.
    * An entry naming no incarnation is not this case: it applies (Frontend.unackedLookupComplete).
    *  - A late commit of a transaction already applied here (lateCommit's forget-lookup): it writes its stub and is
    *    forgotten, as for a matching entry (unackedCommitFound): a stub only ever suppresses an apply.
    *  - A held late commit, or a commit vote whose expiry Discard was decided: a real late outcome exists (T was
    *    finalized), so it concludes committed and is forgotten without applying anything (applyNothing), its held
    *    aborts dropped, never accepted. It writes no stub of its own (one already owed, stubDue, is still written).
    *  - A recovered or expiring commit vote otherwise: T committed, but its finalization may not be complete (the
    *    marker may still be writing other stores' entries, and no TxFinalized may have been sent). So, exactly as when
    *    a matching entry is found, it resolves committed without recording anything in the host's status cache, its
    *    held aborts dropped, never accepted, its locks released, and it stays until TxFinalized (or its heartbeat
    *    driver, which the entry gives the proof, or expiry concludes it). Its commit applies nothing (notOwedHere),
    *    reporting its objects in objectCommitErrors as the stub-held path does. No stub is due for it.
    * The entry is left for the repair scan, whose reconcile installs the committed state
    */
  def unackedCommitNotOwed(): Unit =
    if forgetLookupHeld && ofinalized.isEmpty then
      unackedCommitFound()
    else if (lateCommitHeld && oresolution.isEmpty) || (needsUnackedCheck && expiryDiscardDecided) then
      applyNothing(committed = true, finalMessage = true, late = true)
    else if needsUnackedCheck then
      notOwedHere = true
      heldAborts = Nil
      updateLastEvent()
      resolved(true, record = false)
      // Its store's driver for it holds the proof, as for a matching entry (Frontend.onCommitProven)
      foundUnackedEntry = true

  /** A UnackedCommits lookup that counts found no entry. A held late commit applies nothing: this store is not owed it
    * (it applied the commit durably, or its vote did not count). Otherwise either the transaction did not commit, or
    * this store applied it durably: returns the held aborts, for the Frontend to handle again; they are accepted now
    */
  def unackedCommitAbsent(): List[TxMessage] =
    if forgetLookupPending then
      concludeForgetLookup()
      Nil
    else if lateCommitHeld then
      applyNothing(committed = true, finalMessage = true, late = true)
      Nil
    else
      val held = heldAborts
      heldAborts = Nil
      if held.nonEmpty then
        abortsAccepted = true
      held

  def receiveHeartbeat(m: TxHeartbeat): Unit = {
    if fromProposer(m.from) then
      updateLastEvent()
    // From a store of any pool: a learn-only driver finalizes what it learns too
    if m.finalizing then
      finalizingDriver = Some((m.from, frontend.wallClockMillis()))
    else if finalizingDriver.exists((from, _) => from == m.from) then
      finalizingDriver = None
  }

  /** The store whose driver last said it is finalizing T (TxHeartbeat.finalizing), and when, on the host's wall clock.
    * Cleared once that driver says it no longer is (a finalizer failed); another driver's heartbeat says nothing of it
    */
  private var finalizingDriver: Option[(StoreId, Long)] = None

  /** Whether a driver said within the last `Frontend.driverSilence` that it is finalizing T, so this store need not
    * (Frontend.expiryHeartbeat). A heartbeat from the future (the clock stepped back) does not count: finalizing T
    * twice is harmless, never finalizing it is not
    */
  def finalizerAlive(nowMillis: Long): Boolean =
    finalizingDriver.exists: (_, at) =>
      val silent = nowMillis - at
      silent >= 0 && silent < frontend.driverSilence.toMillis

  /** Whether a driver on `from` may propose (TransactionDriver.mayPropose): only then do its prepares and heartbeats
    * show this store that a driver is making progress. A secondary-pool store's driver is learn-only, and its
    * retransmits would otherwise keep a transaction whose designated leader is offline from ever looking idle here,
    * so no primary store would take it over and nothing would decide it until expiry
    */
  private def fromProposer(from: StoreId): Boolean = from.poolId == txd.primaryObject.poolId

  /** The highest proposal id this store's acceptor promised or accepted: a driver this store starts begins above it
    * (TransactionDriver.Start)
    */
  def highestProposal: Option[ProposalId] =
    val ps = acceptor.persistentState
    (ps.promised.toList ++ ps.accepted.toList).maxOption

  /** A muted Tx holds no acceptor state. It is a permanent non-holder only if muted for good, below the store's forget
    * floor. One muted for starting too far ahead is forgotten once its objects load, and a retransmission once the clock
    * catches up then creates an unmuted Tx, so it may yet hold. One muted for starting before a rebuilt store's acceptor
    * is never a non-holder: the store's old incarnation may have held T, and lost that state with T undecided
    * (Frontend.mayHaveForgottenUndecided)
    */
  def receiveStatusRequest(m: TxStatusRequest): Unit =
    // An unresolved Tx answers only once its reported state is final (ExpiryTally): frozen with its objects loaded
    // (until then it may yet vote commit), or muted for good (amnesiac, or below the floor). A frozen Tx decides no
    // vote (determineDisposition) and sends none (sendDelayedPrepare), so one still undecided then, waiting on an
    // in-flight commit, a collision or its client's prepare, is a final non-voter. Silent until then, as a store
    // whose state is unknown: one muted only for starting too far ahead may yet join. Its own clock passes T's expiry
    // within the hosts' skew. A commit vote is final only once durable (voteDurable): until its save completes the Tx
    // is silent, and the requester's next round gets the reply
    val mutedForGood = muted && (frontend.mayHaveForgottenUndecided(txd.startTimestamp) || frontend.belowForgetFloor(txd))
    if oresolution.isEmpty && frozen then
      saveUndurableVote()
    if oresolution.nonEmpty || cachedOutcome.nonEmpty || (frozen && allObjectsLoaded && !commitVoteSaving) ||
      mutedForGood then
      net.sendTransactionMessage(TxStatusResponse(m.from, storeId, transactionId, m.requestUUID, Some(statusForExpiry)))

  /** A commit vote whose CRL save has not completed: not yet final (voteDurable) */
  private def commitVoteSaving: Boolean =
    !muted && disposition == TransactionDisposition.VoteCommit && !voteDurable

  /** This Tx's own entry in its expiry round (Frontend.startExpiryRound), or None for silent. An unresolved commit
    * voter whose vote is not yet durable is silent to itself as it is to its peers (receiveStatusRequest): counted as
    * a replied non-voter, its round could discard a commit by rule D or E whose vote, once durable, still reaches the
    * client or a peer's rule A. As silent it holds (rule G), and its vote is saved if no save holds it yet
    * (saveUndurableVote), so a later round counts it
    */
  def ownExpiryStatus: Option[TxStatusResponse.TxStatus] =
    if oresolution.isEmpty && cachedOutcome.isEmpty then
      saveUndurableVote()
      if commitVoteSaving then None else Some(statusForExpiry)
    else Some(statusForExpiry)

  /** This Tx's state as a status reply reports it, and as its own expiry round counts it when not silent there
    * (ownExpiryStatus). A commit vote counts only once durable (voteDurable): an expiry commit counting it relies on its lock surviving a crash. Unresolved here
    * with an outcome from the status cache (outcomeDecided), it reports that outcome, as the cache now holds it (a
    * finalization recorded there since included), so an observer adopts it. A resolution learned from the
    * UnackedCommits tree, until finalized, is reported as its CRL saves it (savedStatus): Unresolved, with its vote and
    * accept, so a peer decides by its tally as after a restart here. Reported committed, a peer would adopt a non-late
    * commit of a T every acceptor may have forgotten, record a non-finalized Committed and re-run its finalization
    */
  def statusForExpiry: TxStatusResponse.TxStatus =
    val amnesiac = muted && frontend.mayHaveForgottenUndecided(txd.startTimestamp)
    val nonHolder = muted && frontend.belowForgetFloor(txd) && !amnesiac
    val (status, finalized, late) = cachedOutcome match
      case Some(committed) if txStatus == TransactionStatus.Unresolved =>
        statusCache.getStatus(transactionId).filter(_.status != TransactionStatus.Unresolved) match
          case Some(e) => (e.status, e.finalized, e.late)
          case None => (if committed then TransactionStatus.Committed else TransactionStatus.Aborted, false, false)
      case _ if resolvedFromTree && ofinalized.isEmpty => (savedStatus, false, false)
      case _ => (txStatus, ofinalized.nonEmpty, lateOutcome)
    TxStatusResponse.TxStatus(status, finalized, late = late, holdsAcceptorState = !nonHolder,
      acceptedAbort = !muted && acceptor.persistentState.accepted.isDefined,
      votedCommit = !muted && disposition == TransactionDisposition.VoteCommit && voteDurable,
      amnesiac = amnesiac)

  /** T is past expiry by this store's clock (Frontend.pastExpiry): this Tx's acceptor promises and accepts nothing
    * more, as if offline, which Paxos allows. Its reported vote and accept are then final, so every holder's expiry
    * tally decides from the same states (ExpiryTally). Derived from the clock, so a reload cannot thaw it
    */
  def frozen: Boolean = frontend.pastExpiry(txd)

  /** Frozen with T's outcome unknown here and a vote that would count: such a Tx decides no vote
    * (determineDisposition). A muted Tx never votes commit, and once the outcome is known the vote no longer matters,
    * so both still decide as before (a muted one may prove the commit)
    */
  private def undecidedFrozen: Boolean = !muted && oresolution.isEmpty && !outcomeKnown && frozen

  def commitComplete(objectId: ObjectId, result: Either[Unit, CommitError.Value]): Unit = {
    result match
      case Right(err) =>
        logger.error(s"Tx $transactionId. Store $storeId failed to commit object $objectId: $err")
        objectCommitErrors = objectId :: objectCommitErrors
        backendCommitFailed = true
      case Left(_) =>
    pendingObjectCommits -= 1
    if (pendingObjectCommits == 0)
      allObjectCommitsComplete()
  }
}

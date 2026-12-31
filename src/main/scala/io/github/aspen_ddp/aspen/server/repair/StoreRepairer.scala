package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.metadata.HostId

import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, ReadLocks, ReadTimeout,
                                   Transaction, WriteHold, ObjectState as ClientObjectState}
import io.github.aspen_ddp.aspen.client.internal.transaction.{MissedUpdateFinalizationAction, MissedUpdateMarker,
                                                                       UnackedCommitEntry}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.metadata.StoragePoolState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyValueObjectPointer,
                                           ObjectId, ObjectPointer, ObjectRevision, ObjectType}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.store.{Frontend, KeyVersion, ReconcileResult, RepairSnapshot}
import io.github.aspen_ddp.aspen.server.store.backend.RepairSlotOccupied
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionId}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import scribe.Logging

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration, NANOSECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

/** What one store's scan found. `seen` and `unackedSeen` drive pacing: any entry at all, repaired, deferred or
  * skipped, means the store is not quiet and should be scanned again at the floor.
  *
  * @param seen errorTree entries seen
  * @param repaired entries of either tree repaired and removed
  * @param deferred entries of either tree left for a later pass
  * @param unackedSeen UnackedCommits entries seen
  * @param cutOff the walk of a tree saw entries and then stopped before the last, because its time was up
  * @param heldUp the walk of the UnackedCommits entries stopped before the last, or never started, because too many
  *               entries of earlier scans are still under way
  */
case class ScanResult(seen: Int, repaired: Int, deferred: Int, unackedSeen: Int = 0, cutOff: Boolean = false,
                      heldUp: Boolean = false):
  /** Whether the store has entries left or had some. One held up has, even if the scan came to none */
  def foundEntries: Boolean = seen > 0 || unackedSeen > 0 || heldUp

object ScanResult:
  val Empty: ScanResult = ScanResult(0, 0, 0)

/** What one sweep of a bootstrap store's copies of the bootstrap pool's own ErrorTree and UnackedCommits nodes did
  * (StoreRepairer.sweepBootstrapTrees).
  *
  * @param nodes nodes reconciled or attempted
  * @param reconciled nodes whose reconcile changed the store's copy
  * @param incomplete nodes left not complete: deferred, stale, or failed (unreadable, or deleted under the walk)
  * @param walkComplete false when either tree's walk missed nodes deleted under it
  *
  * A node skipped because the store stopped being repairable here (left the host, went offline, is rebuilding) counts
  * as incomplete: that may last only until the next tick, so the sweep reports needsAnotherPass = true and the store's
  * next sweep comes at the short retry interval (ScanState.nextSweep). If the store has left for good it drops out of the repairable set anyway.
  *
  * @param owned false if the store's pool records it elsewhere, so that no node was looked at
  */
final case class SweepResult(nodes: Int, reconciled: Int, incomplete: Int, walkComplete: Boolean,
                             owned: Boolean = true):
  def needsAnotherPass: Boolean = reconciled > 0 || incomplete > 0 || !walkComplete

  /** Whether the store's copy of every node is known to hold what was written to it before the sweep */
  def allCurrent: Boolean = owned && incomplete == 0 && walkComplete

object SweepResult:
  val Empty: SweepResult = SweepResult(0, 0, 0, walkComplete = true)

/** One scan's (or sweep's) cancellation and progress, shared with whoever runs it (RepairService). A scan cut off by
  * its deadline keeps running in the background, since a hung read cannot be interrupted: `cancel` makes it stop at
  * the next entry or node, and skip the work that only a walk that ran to its end may do (ending a Lap, pruning
  * DeferralState). So the store's DeferralState can be kept for its next scan (repair-process 8.1). `sawEntries` is
  * whether the scan had reached any entry by then: a scan cut off while working through a backlog is not quiet.
  * Safe to use from any thread.
  */
final class ScanControl:
  @volatile private var isCancelled = false
  private val entries = AtomicInteger(0)

  def cancel(): Unit = isCancelled = true
  def cancelled: Boolean = isCancelled

  /** Whether the scan has seen an entry of either tree */
  def sawEntries: Boolean = entries.get > 0
  private[repair] def sawEntry(): Unit = entries.incrementAndGet()

/** Repairs one store, once. Walks the store's slice of its pool's errorTree, then of its UnackedCommits tree,
  * brings each recorded object back into agreement with the rest of the system, and removes the entry.
  *
  * Parts of an object deferred by a lock are retried on later passes, only those keys when nothing else was left
  * undone. Once `RepairPolicy.proofAfterDeferrals` passes since the entry's last complete pass have deferred them
  * (a stale pass neither counts nor resets the count), the scan proves them with a transaction (RepairProofs) and,
  * if it commits, reconciles them from the read the proof used.
  */
class StoreRepairer(client: AspenClient, target: RepairTarget,
                    /** The host the scans run on. When given, a store is scanned only while its pool's entry names
                     *  this host and the device the store is loaded from here (`RepairTarget.localDevice`), and each
                     *  entry delete re-checks that: a copy left on a device declared failed, or otherwise superseded,
                     *  must not consume the entries the store's current copy needs. None (tests driving one network)
                     *  skips the check */
                    hostId: Option[HostId] = None,
                    /** How old a scan's ownership check may be when an entry delete relies on it */
                    ownershipRecheck: FiniteDuration = StoreRepairer.OwnershipRecheck,
                    /** Test seam: runs between a repair's read and its install */
                    testingOnlyBeforeReconcile: (StoreId, ObjectPointer) => Future[Unit] = (_, _) => Future.unit,
                    /** Test seam: told the parts each proof run proved */
                    testingOnlyOnProof: (StoreId, ObjectPointer, ReadLocks) => Unit = (_, _, _) => (),
                    /** Test seam: sees an entry deletion's transaction just before it commits */
                    testingOnlyBeforeEntryDelete: (PoolId, Transaction) => Unit = (_, _) => (),
                    /** How long one object read may take before its entry is deferred (ObjectReadTimeout) */
                    objectReadTimeout: FiniteDuration = StoreRepairer.ObjectReadTimeout,
                    /** Whether and how a lock-deferred pass escalates to a held proof in the same pass */
                    writeHold: WriteHoldPolicy = WriteHoldPolicy.Default,
                    /** The host's permits: every object's repair, by a scan or a sweep, holds one */
                    permits: RepairPermits = RepairPermits(() => HostRepairLimits.Default.maxConcurrentRepairs),
                    /** Bounds each object's repair and each step of the entry deletes. None (tests) uses the client's
                     *  timer, whose timers run on after their step completes */
                    deadlines: Option[RepairDeadlines] = None,
                    /** How many entries one scan repairs at once */
                    maxEntriesPerScan: Int = StoreRepairer.MaxEntriesPerScan,
                    /** Monotonic milliseconds, for the ErrorTree part's share of a scan (ErrorTreeShare) */
                    clock: () => Long = () => System.nanoTime() / 1000000L)
                   (using ec: ExecutionContext) extends Logging:

  import StoreRepairer.*

  /** Every read of a repair, of an object or of the metadata trees: one that never completes would hold the scan at its
    * entry, and run on long after the repair was given up (ObjectReadTimeout)
    */
  private[repair] val reads: RepairReads = RepairReads(client, objectReadTimeout)

  private val stepDeadlines: RepairDeadlines = deadlines.getOrElse(RepairDeadlines(client))

  /** The fence of one scan, or of one suspect's repair: whether the pool's entry for the store still names this host and
    * device. An entry delete awaits it first (`deleteIfStillOwned`). The read is shared by every delete within
    * `ownershipRecheck` of it, and redone after that. Once a check finds the store owned elsewhere the scan or repair is
    * abandoned: `lost` stays true for the rest of it. Safe to call from any thread: the scan's entry callbacks may run
    * concurrently
    */
  private final class OwnershipFence(storeId: StoreId):
    private var checked: Option[(Long, Future[Boolean])] = None
    @volatile private var isLost = false
    @volatile private var wasOwned = false

    def lost: Boolean = isLost

    def stillOwned(): Future[Boolean] =
      val check = synchronized:
        val now = System.nanoTime()
        checked match
          case Some((at, f)) if now - at < ownershipRecheck.toNanos => f
          case _ =>
            val f = ownedHere(storeId)
            checked = Some((now, f))
            f
      check.map: owned =>
        if owned then
          wasOwned = true
        else if !isLost then
          isLost = true
          // What comes of the first check is logged by the scan, or with the suspect's result
          if wasOwned then
            logger.warn(s"Abandoning a repair scan or suspect's repair on $storeId: its pool no longer records it on " +
                        "this host and device")
        owned

  private final class Counts(val fence: OwnershipFence, val control: ScanControl):
    val seen = AtomicInteger(0)
    val repaired = AtomicInteger(0)
    val deferred = AtomicInteger(0)
    val unackedSeen = AtomicInteger(0)
    private var completed = Map[ObjectId, HLCTimestamp]()

    /** The errorTree pass completed the store's work on `id` up to `missedTimestamp`: its copy now matches a read at
      * least that new, or the object was proven deleted and dropped, and the entry's delete committed. No mark
      * (including one for an earlier-started transaction) was written after the read, as it would have failed the
      * delete
      */
    def recordCompleted(id: ObjectId, missedTimestamp: HLCTimestamp): Unit = synchronized:
      if completed.get(id).forall(_ < missedTimestamp) then completed = completed.updated(id, missedTimestamp)

    /** The newest missedTimestamp up to which this scan's errorTree pass completed `id`, if it did */
    def completedAt(id: ObjectId): Option[HLCTimestamp] = synchronized(completed.get(id))

    /** The walk of a tree saw entries and stopped, out of time, before the last */
    @volatile var cutOff = false

    /** The UnackedCommits walk stopped for the entries of earlier scans still under way */
    @volatile var heldUp = false

    def result: ScanResult = ScanResult(seen.get, repaired.get, deferred.get, unackedSeen.get, cutOff, heldUp)

  /** Scans the store once, repairing up to `maxEntriesPerScan` entries at a time. All work on ErrorTree entries, their
    * deletes included, has ended before the UnackedCommits entries are walked, and all of the scan's work has settled
    * when its result completes. `state` holds what the scan shares with the store's other repairs.
    *
    * Each tree is walked from where its Lap stands in `state`. A walk that reaches the last entry ends that tree's lap,
    * and drops from `deferral` the tree's records whose entries were not seen in the lap. The ErrorTree walk stops at
    * `ErrorTreeShare`, so the UnackedCommits entries get their turn in every scan. A tree read that fails fails the
    * scan. The lap then goes on where this walk stopped, or at the beginning if the walk had reached no entry.
    *
    * No UnackedCommits entry is started while `maxEntriesPerScan` or more of earlier scans run on: entries that hang
    * would otherwise pile up, scan after scan. The walk ends there, and the lap goes on at the entry not begun.
    *
    * `control` cancels it (RepairService, on its deadline): a cancelled scan starts no further
    * entry and leaves `deferral` unpruned, so the next scan may share it. A UnackedCommits entry under way
    * runs on to its end (repairUnackedObjects), beside the next scan. A reconcile in flight when it is cancelled
    * still records its result, which can add one pass to an entry's lock-deferral count: a proof may come a pass
    * early, which is safe
    */
  def scan(storeId: StoreId, policy: RepairPolicy, deferral: DeferralState = DeferralState(),
           control: ScanControl = ScanControl(),
           state: StoreRepairState = StoreRepairState(stepDeadlines)): Future[ScanResult] =
    val counts = Counts(OwnershipFence(storeId), control)
    val started = clock()
    withOwnedTrees(storeId, counts.fence).flatMap:
      case None => Future.successful(counts.result)
      case Some(trees) =>
        val entries = EntryRepairs(trees, storeId, policy, deferral, counts, state)

        def endLap(lap: Lap, deferrals: Byte): Unit =
          lap.finish()
          deferral.endLap(deferrals)

        for
          _ <- entries.walk(RepairTree.Error, state.errorLap,
                            timeUp = () => clock() - started >= ErrorTreeShare.toMillis):
                 endLap(state.errorLap, ErrorTreeDeferrals)
          _ <- entries.walk(RepairTree.Unacked, state.unackedLap):
                 endLap(state.unackedLap, UnackedDeferrals)
        yield
          counts.result

  /** Goes on with a sweep of the store: a walk of all its entries that is complete only once every entry it found, but
    * for those too young to stand for an old miss, has been repaired (SweepProgress, EntryVerdict). Repairs entries as
    * `scan` does, with these differences:
    *  - the walks are parts of `progress`'s laps, and one that has reached the end is not repeated. The scans' laps and
    *    the ends of `deferral`'s laps are left alone;
    *  - the ErrorTree walk has no time limit but `control`, and the UnackedCommits walk waits until it has finished;
    *  - once both have finished, each entry not repaired yet is looked up and tried again, once per part.
    *
    * Parts of one sweep share its `progress` and run one after another: the next may start once this one has ended or
    * its `control` is cancelled. Work of a cancelled part that is still to end keeps its entry unrepaired until then.
    *
    * @return true once the sweep is complete, if the store is still repairable and owned here then. False if another
    *   part is needed, as after any part that was cancelled. Fails if a tree cannot be read; `progress` stays good for
    *   the next part
    */
  def sweepPart(storeId: StoreId, policy: RepairPolicy, deferral: DeferralState, state: StoreRepairState,
                progress: SweepProgress, control: ScanControl): Future[Boolean] =
    val counts = Counts(OwnershipFence(storeId), control)

    def when(condition: => Boolean)(f: => Future[Unit]): Future[Unit] = if condition then f else Future.unit

    withOwnedTrees(storeId, counts.fence).flatMap:
      case None => Future.successful(false)
      case Some(trees) =>
        val entries = EntryRepairs(trees, storeId, policy, deferral, counts, state, progress.record)

        def walk(tree: RepairTree): Future[Unit] =
          when(!progress.isFinished(tree)):
            entries.walk(tree, progress.lap(tree)):
              // The store may have left since the last entry was started
              if !abandoned(storeId, counts) then progress.finished(tree)

        def retry(tree: RepairTree): Future[Unit] =
          when(RepairTree.values.forall(progress.isFinished)):
            entries.retry(tree, progress.unrepaired.toList.collect { case (`tree`, key) => key })

        def done: Boolean = progress.complete && !abandoned(storeId, counts)

        for
          _ <- walk(RepairTree.Error)
          _ <- when(progress.isFinished(RepairTree.Error))(walk(RepairTree.Unacked))
          _ <- retry(RepairTree.Error)
          _ <- retry(RepairTree.Unacked)
          // The fence is otherwise asked only before a delete, and a sweep may have made none
          owned <- if done then counts.fence.stillOwned() else Future.successful(false)
        yield
          owned && done

  /** The trees of the store's pool, or None, with a warning, if the store is not owned here */
  private def withOwnedTrees(storeId: StoreId, fence: OwnershipFence): Future[Option[RepairTrees]] =
    fence.stillOwned().flatMap: owned =>
      if owned then
        reads.trees(storeId.poolId).map(Some(_))
      else
        logger.warn(s"Not repairing store $storeId: its pool records it on another host or device")
        Future.successful(None)

  /** The repairs of a store's entries by one scan or one part of a sweep.
    *
    * @param judged told what came of each entry handled, before its Lap.Part is. A scan has no use for it
    */
  private final class EntryRepairs(trees: RepairTrees, storeId: StoreId, policy: RepairPolicy, deferral: DeferralState,
                                   counts: Counts, state: StoreRepairState,
                                   judged: (RepairTree, Key, EntryVerdict) => Unit = (_, _, _) => ()):

    private def entriesOf(tree: RepairTree): TieredKeyValueList = tree match
      case RepairTree.Error => trees.errorTree
      case RepairTree.Unacked => trees.unackedCommitsTree

    /** One part of the tree's lap. The walk goes on as soon as an entry's repair has started. `atEnd` runs if it
      * reached the last entry, passed none over and was not cancelled
      */
    def walk(tree: RepairTree, lap: Lap, timeUp: () => Boolean = () => false)(atEnd: => Unit): Future[Unit] =
      // Both trees' keys start with the poolIndex, so one store's entries are the half-open range [poolIndex,
      // poolIndex+1).
      val min = Key(Array[Byte](storeId.poolIndex))
      val max = Key(Array[Byte]((storeId.poolIndex + 1).toByte))
      repairEach(tree, lap, timeUp, atEnd): (part, stop, repair) =>
        entriesOf(tree).foreachInRange(List(min, part.from).max(using ByteArrayKeyOrdering), max,
          (_, key, value) =>
            part.reached()
            repair(key, value),
          stopWhen = stop)

    /** Repairs the entries `keys` as they are now. One that is gone was deleted by a complete repair */
    def retry(tree: RepairTree, keys: List[Key]): Future[Unit] =
      repairEach(tree, Lap(Key.AbsoluteMinimum), timeUp = () => false, atEnd = ()): (_, stop, repair) =>
        keys.foldLeft(Future.unit): (previous, key) =>
          previous.flatMap: _ =>
            if stop() then
              Future.unit
            else
              entriesOf(tree).get(key).flatMap:
                case Some(value) => repair(key, value)
                case None =>
                  judged(tree, key, EntryVerdict.Repaired)
                  Future.unit

    /** Repairs the entries that `source` hands to its third argument, whose result completes once the entry has a slot.
      * The entry keeps the slot until its delete settles. `source` is to end when its second argument says so. Completes
      * once all of it has settled
      */
    private def repairEach(tree: RepairTree, lap: Lap, timeUp: () => Boolean, atEnd: => Unit)
                          (source: (Lap.Part, () => Boolean, (Key, ValueState) => Future[Unit]) => Future[Unit])
                          : Future[Unit] =
      // A cancelled scan starts no part and ends no lap: the store's next scan may be in the middle of the lap
      if counts.control.cancelled then
        Future.unit
      else
        val slots = EntrySlots(maxEntriesPerScan)
        val part = lap.start()
        @volatile var sawEntry = false
        // Once true, stays so: a store may be repairable again a moment later, but an entry has been left behind
        @volatile var stopped = false

        // Whether earlier scans' entries leave no room for more: the part then stops as it does when its time is up
        def heldUp: Boolean =
          tree == RepairTree.Unacked && state.unackedOfEarlierScans(part) >= maxEntriesPerScan

        def stop(): Boolean =
          if !stopped then
            if timeUp() || abandoned(storeId, counts) then
              stopped = true
            else if heldUp then
              logger.info(s"This scan or sweep of $storeId starts no further UnackedCommits entry: too many of " +
                          "earlier ones are still under way")
              counts.heldUp = true
              stopped = true
          stopped

        def repairEntry(key: Key, value: ValueState): Future[Unit] =
          // Asked again, as the entry may have waited long for its slot
          if stop() then
            Future.unit
          else
            sawEntry = true
            part.begin(key)
            @volatile var hasVerdict = false

            def judge(verdict: EntryVerdict): Unit =
              hasVerdict = true
              judged(tree, key, verdict)

            // False if the entry was passed over (repairErrorEntry)
            def repair(): Future[Boolean] = tree match
              case RepairTree.Error =>
                repairErrorEntry(trees, storeId, policy, deferral, counts, state, judge)(key, value)
              case RepairTree.Unacked =>
                repairUnackedEntry(trees, storeId, policy, deferral, counts, state, part, judge)(key, value)

            Future.delegate(repair())
              .recover:
                case gone: RepairEntryGone =>
                  // Not repaired by this scan: it is neither counted so nor recorded as completed
                  logger.debug(s"Repair of entry $key on $storeId: $gone")
                  true
                case err =>
                  logger.error(s"Repair of entry $key on $storeId failed: $err", err)
                  true
              .map: handled =>
                if handled then
                  if !hasVerdict then judge(EntryVerdict.Unrepaired)
                  part.done(key)
                else
                  stopped = true

        // Told beforehand, as the scan may be cut off during a read. A part stopped by now reads nothing
        if !stop() then part.walking()
        source(part, stop, (key, value) => slots.start(repairEntry(key, value)))
          .transformWith(walked => slots.drained.transform(_ => walked))
          .map: _ =>
            if stopped then
              if sawEntry && (counts.control.cancelled || timeUp()) then counts.cutOff = true
            else if !counts.control.cancelled then
              atEnd

  /** Reconciles the store's copy of every node of the bootstrap pool's own errorTree, then of its unackedCommitsTree,
    * every tier. Writes to those nodes run with missed-update tracking off (`limitTracking`: marker writes and entry
    * deletions in these trees), so a bootstrap store that misses one gets no entry: this sweep is what heals it. Each
    * node goes through `repairUpdate` with no minimum timestamp (complete means the store's copy matches the read). A
    * node whose reconcile a lock defers, on a store whose copy differs from the read on the deferred part
    * (`HoldWhen.Behind`), gets the held attempt (repair-process 8.4, 10.1): the hold keeps the marker
    * writes these nodes carry from voting, so its proof meets none of them, and a hot node is caught up in one sweep.
    * The counted proof after `proofAfterDeferrals` passes never runs here: it holds nothing and would collide with that
    * marker traffic, so a node whose held attempt failed waits for a later sweep. No entries are created or deleted.
    *
    * A node that cannot be read (deleted under the walk by a join or root reduction, or the pool degraded) counts as
    * incomplete, not as a failure of the sweep. So does one whose repair passes `RepairDeadline`. A node that another
    * repair has claimed is waited for. Once the store stops being repairable here the remaining nodes are
    * skipped and counted incomplete.
    */
  def sweepBootstrapTrees(storeId: StoreId, policy: RepairPolicy, deferral: DeferralState,
                          control: ScanControl = ScanControl(),
                          state: StoreRepairState = StoreRepairState(stepDeadlines)): Future[SweepResult] =
    if storeId.poolId != PoolId.BootstrapPoolId then
      Future.failed(new IllegalArgumentException(s"Only stores of the bootstrap pool are swept, not $storeId"))
    else
      val nodes = AtomicInteger(0)
      val reconciled = AtomicInteger(0)
      val incomplete = AtomicInteger(0)
      var sweepKeys = Set[Key]()

      def stopped(): Boolean = control.cancelled || abandoned(storeId)

      def sweepNode(tier: Int, pointer: KeyValueObjectPointer): Future[Unit] =
        if stopped() then
          // Cut off by its deadline, or not repairable here, which may be only until the next tick (offline,
          // rebuilding): the node was not swept
          incomplete.incrementAndGet()
          Future.unit
        else
          nodes.incrementAndGet()
          val key = sweepDeferralKey(pointer.id)
          synchronized { sweepKeys += key }
          val record = EntryDeferral(deferral, key, revision = None)
          state.claims.claim(pointer.id)
            .flatMap: claim =>
              repairClaimed(claim, s"repair of node ${pointer.id} on $storeId", record, stopped):
                repairUpdate(storeId, pointer, HLCTimestamp.Zero, policy, record, hold = HoldWhen.Behind,
                             mayCountProofs = false, settleFirst = false)
            .map: outcome =>
              val result = outcome.result
              if result.exists(_.changed) then reconciled.incrementAndGet()
              if !result.exists(_.complete) then incomplete.incrementAndGet()
            .recover:
              case err =>
                logger.info(s"Sweep of tier $tier node ${pointer.id} on $storeId failed: $err")
                incomplete.incrementAndGet()

      ownedHere(storeId).flatMap: owned =>
        if !owned then
          // The entry scan of the same pass has already warned
          logger.debug(s"Not sweeping store $storeId: its pool records it on another host or device")
          Future.successful(SweepResult.Empty.copy(owned = false))
        else
          for
            trees <- reads.trees(storeId.poolId)
            errorWalk <- trees.errorTree.foreachNode(sweepNode)
            unackedWalk <- trees.unackedCommitsTree.foreachNode(sweepNode)
          yield
            val walkComplete = errorWalk.complete && unackedWalk.complete
            if walkComplete && !control.cancelled && !abandoned(storeId) then
              deferral.retainSweep(synchronized(sweepKeys))
            val result = SweepResult(nodes.get, reconciled.get, incomplete.get, walkComplete)
            if result.needsAnotherPass then
              logger.info(s"Swept the bootstrap trees' nodes on $storeId: $result")
            else
              logger.debug(s"Swept the bootstrap trees' nodes on $storeId: $result")
            result

  /** Whether the pool's entry for the store names this host and the device the store is loaded from here, read
    * fresh. A store with no device here is not owned
    */
  private[repair] def ownedHere(storeId: StoreId): Future[Boolean] = hostId match
    case None => Future.successful(true)
    case Some(h) =>
      reads.poolObject(storeId.poolId).map: kvos =>
        val pool = StoragePoolState(kvos)
        if storeId.poolIndex >= pool.stores.length || pool.stores(storeId.poolIndex).hostId != h then
          false
        else
          val entry = pool.stores(storeId.poolIndex)
          target.localDevice(storeId) match
            case None =>
              logger.warn(s"Store $storeId has no device on this host: its pool records it on device " +
                          s"${entry.storageDeviceId}")
              false
            case Some(device) => device == entry.storageDeviceId

  /** Runs `repair`, of the object `claim` is on, once a permit is free. The claim and the permit are released when it
    * has settled, whatever its outcome. PassedOver, having done nothing, if `stopped` holds by the time the permit
    * comes: a queued request cannot be withdrawn, so it is waited for and given back. GivenUp, with a warning, if the
    * repair passes RepairDeadline, which counts from when it starts. It may then still finish, but `record` takes nothing more
    * from it, and the caller must not act on it
    */
  private def repairClaimed[T](claim: ObjectClaims.Claim, what: String, record: EntryDeferral, stopped: () => Boolean,
                               suspect: Boolean = false)
                              (repair: => Future[T]): Future[Outcome[T]] =
    def bounded: Future[Outcome[T]] =
      stepDeadlines.within(RepairDeadline, what)(repair).map(Outcome.Ended(_)).recover:
        case err: RepairTimedOut =>
          record.giveUp()
          logger.warn(s"Gave up a repair: $err")
          Outcome.GivenUp

    def unlessStopped(f: => Future[Outcome[T]]): Future[Outcome[T]] =
      Future.delegate(if stopped() then Future.successful(Outcome.PassedOver) else f)

    unlessStopped:
      permits.acquire(suspect).flatMap: permit =>
        unlessStopped(bounded).andThen(_ => permit.release())
    .andThen(_ => claim.release())

  /** Deletes a repaired entry with `deleter`, once `fence` confirms the store is still owned here. False if
    * the entry is left for a later pass, or for the store's current copy: the store is owned elsewhere, or the delete
    * was given up at its deadline or for a read before it that timed out. Fails if the delete did
    */
  private def deleteIfStillOwned(storeId: StoreId, fence: OwnershipFence, deleter: EntryDeleter,
                                 tree: TieredKeyValueList, revision: ObjectRevision, key: Key): Future[Boolean] =
    deleter.delete(key, revision, () => fence.stillOwned(),
        entries => deleteEntriesIfUnchanged(storeId.poolId, tree, entries),
        (k, r) => deleteEntryIfUnchanged(storeId.poolId, tree, r, k),
        keys => entryRevisions(tree, keys))
      .recover:
        case err @ (_: RepairTimedOut | _: ReadTimeout) =>
          logger.warn(s"Gave up the delete of repair entry $key on $storeId: $err")
          false

  /** As `gone`, or the scan was cancelled */
  private def abandoned(storeId: StoreId, counts: Counts): Boolean =
    counts.control.cancelled || gone(storeId, counts.fence)

  /** As `abandoned(storeId)`, or the fence found the store owned elsewhere */
  private def gone(storeId: StoreId, fence: OwnershipFence): Boolean =
    fence.lost || abandoned(storeId)

  /** The store left this host mid-scan. Its remaining entries stay put for whichever host owns the store now. */
  private def abandoned(storeId: StoreId): Boolean =
    if target.isRepairable(storeId) then
      false
    else
      logger.debug(s"Abandoning repair scan of $storeId: no longer repairable here")
      true

  /** An ErrorTree entry. One whose object another repair has claimed is left for a later pass.
    *
    * True once the entry is handled: its work has ended, even if only to leave it for a later pass. False if it was
    * passed over, because the scan was cancelled or the store is not repairable or not owned here any more. The lap
    * then resumes at it.
    *
    * `judge` is told the verdict, before the entry's delete settles: a delete that fails, or that has to wait, takes
    * nothing from the repair of what the entry recorded. An entry handled without a verdict is unrepaired
    */
  private def repairErrorEntry(trees: RepairTrees, storeId: StoreId, policy: RepairPolicy, deferral: DeferralState,
                               counts: Counts, state: StoreRepairState, judge: EntryVerdict => Unit)
                              (key: Key, value: ValueState): Future[Boolean] =
    counts.seen.incrementAndGet()
    counts.control.sawEntry()
    val entry = ErrorTreeEntry(key, value)
    repairEntryObject(trees, storeId, entry, policy, deferral, state, counts.fence,
                      stopped = () => abandoned(storeId, counts), suspect = false).flatMap:
      case None =>
        counts.deferred.incrementAndGet()
        Future.successful(true)
      case Some(repaired) =>
        repaired.outcome.result.foreach(judge)
        repaired.deleted.map: deleted =>
          // Only a committed delete lets the UnackedCommits pass skip the object. A delete that fails its revision
          // found the entry rewritten, possibly by a mark for a transaction that committed after this pass's read
          if deleted then
            counts.recordCompleted(entry.objectId, entry.recorded.missedTimestamp)
            counts.repaired.incrementAndGet()
          else
            counts.deferred.incrementAndGet()
          handled(repaired.outcome, deleted, counts)

  /** The ErrorTree entry of the object against the store, with its key, or None */
  def lookupEntry(storeId: StoreId, id: ObjectId): Future[Option[(Key, ValueState)]] =
    val key = MissedUpdateMarker.errorKey(storeId, id)
    reads.trees(storeId.poolId).flatMap(_.errorTree.get(key)).map(_.map(key -> _))

  /** Repairs the ErrorTree entry of a suspect (RepairService.suspect), out of the scan's order. It is the scan's own
    * repair of the entry, except that it takes a suspect's permit, and asks the store from its first pass to wait for
    * the object to settle: a suspect is being written, so its copy is often busy. Like a scan, it does nothing if the
    * store is not owned here.
    *
    * @param key the entry's key and `value` its value, as `lookupEntry` found them
    * @param stopped whether the caller has dropped the store's state. Asked, with the store's own checks, until the
    *   repair starts and again before the entry's delete is queued. A store that left may be repairable here again by
    *   then, with new state that this repair does not share
    * @return completes once the repair has ended, its claim and permit released, and the entry's delete is queued, if
    *   it is to be deleted. The inner future is whether the entry was deleted. Either fails as an entry of a scan does,
    *   leaving the entry
    */
  def repairSuspect(storeId: StoreId, key: Key, value: ValueState, policy: RepairPolicy, deferral: DeferralState,
                    state: StoreRepairState, stopped: () => Boolean): Future[Future[Boolean]] =
    val fence = OwnershipFence(storeId)

    // Bounded as a whole: each of its reads has a limit of its own
    def ownedTrees: Future[Option[RepairTrees]] =
      stepDeadlines.within(RepairDeadline, s"ownership check for suspect entry $key on $storeId"):
        fence.stillOwned().flatMap: owned =>
          if owned then reads.trees(storeId.poolId).map(Some(_)) else Future.successful(None)

    def left(why: String): Future[(Boolean, String)] = Future.successful((false, s"left: $why"))

    def log(what: String): Unit =
      val named = Try(decodeObjectId(key)).fold(_ => s"entry $key", _.toString)
      logger.info(s"Repair of suspect $named on $storeId: $what")

    val repaired = Future.delegate:
      val entry = ErrorTreeEntry(key, value)
      ownedTrees.flatMap:
        case None => Future.successful(left("its pool records the store on another host or device"))
        case Some(trees) =>
          repairEntryObject(trees, storeId, entry, policy, deferral, state, fence,
                            stopped = () => stopped() || gone(storeId, fence), suspect = true).map:
            case None => left("another repair of its object is under way")
            case Some(repair) => repair.deleted.map(deleted => (deleted, repair.describe(deleted)))

    def logged(result: Try[(Boolean, String)]): Try[Boolean] =
      log(result.fold(err => s"failed: $err", _._2))
      result.map(_._1)

    repaired.transform:
      case Failure(err) => logged(Failure(err)).map(Future.successful)
      // Logged once it is known what became of the entry, which may be long after the repair
      case Success(settling) => Success(settling.transform(logged))

  /** Runs `repair` with the allocation tree's entry of the object. Unrepaired, for a later pass, if the tree cannot be
    * read now
    */
  private def withAllocation(trees: RepairTrees, storeId: StoreId, id: ObjectId)
                            (repair: Option[ValueState] => Future[EntryVerdict]): Future[EntryVerdict] =
    trees.allocationTree.get(Key(id.toBytes)).transformWith:
      case Success(allocation) => repair(allocation)
      case Failure(err: ReadTimeout) =>
        logger.info(s"Deferring repair of $id on $storeId: its allocation tree entry could not be read: $err")
        Future.successful(EntryVerdict.Unrepaired)
      case Failure(err) => Future.failed(err)

  private def verdict(complete: Boolean): EntryVerdict =
    if complete then EntryVerdict.Repaired else EntryVerdict.Unrepaired

  /** Repairs the object of an ErrorTree entry and queues the entry's delete, for a scan or a suspect. Completes once
    * the repair has ended, while the delete may still wait. None, having done nothing, if another repair has claimed
    * the object. `stopped` is as for repairClaimed
    */
  private def repairEntryObject(trees: RepairTrees, storeId: StoreId, entry: ErrorTreeEntry, policy: RepairPolicy,
                                deferral: DeferralState, state: StoreRepairState, fence: OwnershipFence,
                                stopped: () => Boolean, suspect: Boolean): Future[Option[EntryRepair]] =
    import entry.{key, objectId, value}
    val errorEntry = entry.recorded
    val entryKey = errorDeferralKey(key)
    deferral.seen(entryKey)

    // As for UnackedCommits entries: a replay may still create a Tx for the missed transaction here and apply
    // it after this entry's reconcile, so the entry must stay (repair-process 5.4). The object is reconciled
    // all the same: a mark moves the entry's missedTimestamp to the newest miss, so the entry of an object
    // written more often than once a horizon stays joinable for as long as the writes go on, while
    // the store, behind on the object, votes abort on each of them and is marked again. Reconciling is safe at
    // any time (the bootstrap sweep has no such gate); only the delete waits. An object the allocation tree
    // does not list waits too: its handling may delete the store's copy
    val mayJoin = target.mayJoinTransaction(storeId, errorEntry.missedTimestamp)
    val record = EntryDeferral(deferral, entryKey, Some(value.revision))

    // Only an object the allocation tree does not list can make its entry too young. A listed one may hide an older miss
    def repairObject(): Future[EntryVerdict] =
      withAllocation(trees, storeId, objectId):
        case Some(allocation) =>
          repairListed(storeId, ObjectPointer(allocation.value.bytes), errorEntry.missedTimestamp, policy, record,
                       settleFirst = suspect).map(verdict)

        case None if mayJoin => Future.successful(EntryVerdict.TooYoung)

        // Absent from the allocation tree means either the object was deleted or its
        // allocation has yet to be recorded. Only an entry old enough is looked at, and then
        // a read of the object decides (repairAbsent).
        case None if errorEntryMayBeDeleted(value.timestamp, HLCTimestamp.now, policy.minErrorEntryAgeForDeletion) =>
          // The pointer comes from the entry: deletion removed the allocation tree entry. An entry of unknown
          // type is read as a DataObject: only a read that proves the deletion is acted on then, and error
          // replies decode nothing
          val ptr = errorEntry.pointer(storeId.poolId, objectId)
          repairAbsent(storeId, ptr.getOrElse(DataObjectPointer(objectId, storeId.poolId, errorEntry.storePointer)),
                       errorEntry.missedTimestamp, policy, record, settleFirst = suspect, typeKnown = ptr.isDefined)
            .map(verdict)

        case None =>
          logger.debug(s"Deferring repair of $objectId on $storeId: absent from the " +
                       s"allocation tree but its error entry is too recent to treat as a " +
                       s"deletion")
          Future.successful(EntryVerdict.TooYoung)
      .map: verdict =>
        if verdict == EntryVerdict.Repaired then record.clear()
        verdict

    state.claims.tryClaim(objectId) match
      case None =>
        logger.debug(s"Deferring repair of $objectId on $storeId: another repair of it is under way")
        Future.successful(None)

      case Some(claim) =>
        val repaired = repairClaimed(claim, s"repair of $objectId on $storeId", record, stopped, suspect):
          repairObject()
        repaired.map: outcome =>
          val deleted =
            if mayJoin then
              logger.debug(s"Keeping error entry of $objectId on $storeId: the store may still join its transaction")
              Future.successful(false)
            else if suspect && stopped() then
              // A cancelled scan, by contrast, still deletes what it has repaired: its state is current
              Future.successful(false)
            else if outcome.result.contains(EntryVerdict.Repaired) then
              deleteIfStillOwned(storeId, fence, state.errorDeleter, trees.errorTree, value.revision, key)
            else
              Future.successful(false)
          Some(EntryRepair(outcome, deleted))

  /** Whether an entry whose repair ended with `outcome` was handled (repairErrorEntry). One whose delete the lost
    * fence kept back was not
    */
  private def handled(outcome: Outcome[?], deleted: Boolean, counts: Counts): Boolean =
    outcome != Outcome.PassedOver && (deleted || !counts.fence.lost)

  /** A UnackedCommits entry: the store cast a commit vote on transaction T and had not acknowledged applying it when
    * T was finalized, so it may be owed T. The entry names every object of the store that T changes, traced or
    * traceless; it may also be left over after the store applied T late, and reconciling such objects is a no-op.
    * Skipped while the store holds T live, or is not loaded and so may hold it: its Tx applies T (recovery). Also
    * skipped while T started within the transaction horizon (RepairTarget.mayJoinTransaction): a replay may still
    * create a Tx for T there, if only after the store's next load, and apply it late, after a reconcile, so the entry
    * must outlive that window. Otherwise each object is reconciled, or, when the allocation tree does not list it,
    * handled by repairAbsent. As for errorTree entries, that needs the entry to be older than
    * `policy.minErrorEntryAgeForDeletion`: an allocation's RefcountUpdate is traceless, so a store that missed it gets
    * an entry before AllocationFinalizationAction records the allocation, and an object absent from the allocation tree
    * meanwhile is live. A younger one is left for a later pass. The entry is deleted once every object is complete.
    *
    * An object this scan's errorTree pass already completed, its entry's delete committed, at a missedTimestamp at or
    * after the entry's is complete without another read (repair-process 5.3): the store's copy matched a read that
    * new (the completion gate) and no mark followed that read, or the object was proven deleted, which is all the
    * entry asks of it. The marker marks every store that sent no
    * TxCommitted, so a silent voter's entry usually costs only its delete. The object's mark for this transaction may
    * still be to come, if it committed after the errorTree pass read the object. For a scan that is enough: a later one
    * repairs that mark's entry. A sweep does not wait for it either: such a transaction committed after the sweep
    * began, so it is no miss the sweep has to find.
    *
    * True once the entry is handled, as for repairErrorEntry. One with an object passed over was not. `part` is told
    * that the entry is handled as soon as its first repair starts (repairUnackedObjects). `judge` is as for
    * repairErrorEntry
    */
  private def repairUnackedEntry(trees: RepairTrees, storeId: StoreId, policy: RepairPolicy,
                                   deferral: DeferralState, counts: Counts, state: StoreRepairState, part: Lap.Part,
                                   judge: EntryVerdict => Unit)
                                  (key: Key, value: ValueState): Future[Boolean] =
    counts.unackedSeen.incrementAndGet()
    counts.control.sawEntry()
    val txid = UnackedCommitEntry.decodeTransactionId(key)
    val entry = UnackedCommitEntry.decode(value.value.bytes)
    // Whatever comes of the entry now
    entry.objects.foreach(ptr => deferral.seen(unackedDeferralKey(key, ptr.id)))
    // Once false it stays so, and no new Tx for T can appear
    val mayJoin = target.mayJoinTransaction(storeId, entry.timestamp)
    // Whether or not T is held live: the entry never stands for another transaction, so its age is that of its miss
    if mayJoin then judge(EntryVerdict.TooYoung)
    if target.holdsTransaction(storeId, txid) then
      logger.debug(s"Skipping UnackedCommits entry of $txid on $storeId: the store holds it live, or is not loaded")
      counts.deferred.incrementAndGet()
      Future.successful(true)
    else if mayJoin then
      // A replay may still create a Tx for T here, after the holdsTransaction check, and apply T late
      // through this entry once its reconcile is done: deleting the entry then would leave that apply
      // unrepaired (repair-process 5.4). Past the horizon no new Tx for T can appear
      logger.debug(s"Deferring UnackedCommits entry of $txid on $storeId: the store may still join it")
      counts.deferred.incrementAndGet()
      Future.successful(true)
    else
      repairUnackedObjects(trees, storeId, policy, deferral, counts, state, part, judge, key, value, txid, entry)

  /** The objects of a UnackedCommits entry the scan may act on (repairUnackedEntry), then the entry itself.
    *
    * Once the first repair has its claim and permit and starts, the entry counts as handled in the lap, and it runs to
    * its end even if the scan is cancelled: only the store leaving stops it. Its objects go one at a time, so an entry
    * with many, or with some whose reads time out, may need longer than a scan has. If each scan stopped it and the
    * next resumed at it, the lap would never get past it, and the entries before it would never be seen again. Running
    * late is safe: each object's claim and RepairDeadline, the snapshot check of each reconcile and the fence and
    * revision of the delete hold as ever, a later scan leaves the entry alone (`unackedUnderWay`), and what this scan
    * knows of completed objects (`Counts.completedAt`) stays true, as the store can no longer join the transaction
    */
  private def repairUnackedObjects(trees: RepairTrees, storeId: StoreId, policy: RepairPolicy, deferral: DeferralState,
                                   counts: Counts, state: StoreRepairState, part: Lap.Part,
                                   judge: EntryVerdict => Unit, key: Key, value: ValueState, txid: TransactionId,
                                   entry: UnackedCommitEntry): Future[Boolean] =
    val entryKeys = entry.objects.map(ptr => ptr -> unackedDeferralKey(key, ptr.id))

    // Nothing here is too young: the transaction is past the horizon
    def repairObject(ptr: ObjectPointer, record: EntryDeferral): Future[EntryVerdict] =
      withAllocation(trees, storeId, ptr.id):
        case None if errorEntryMayBeDeleted(value.timestamp, HLCTimestamp.now, policy.minErrorEntryAgeForDeletion) =>
          repairAbsent(storeId, ptr, entry.timestamp, policy, record, settleFirst = false).map(verdict)
        case None =>
          logger.debug(s"Deferring repair of ${ptr.id} on $storeId: absent from the allocation tree but its " +
                       s"UnackedCommits entry is too recent to treat as a deletion")
          Future.successful(EntryVerdict.Unrepaired)
        case Some(_) =>
          repairListed(storeId, ptr, entry.timestamp, policy, record, settleFirst = false).map(verdict)

    @volatile var started = false

    def start(): Unit =
      if !started then
        started = true
        state.unackedUnderWay.put(key, part)
        // First, as the lap may now pass the entry, and the scan or sweep part end, before it does
        judge(EntryVerdict.Unrepaired)
        part.done(key)

    def stopped(): Boolean = if started then gone(storeId, counts.fence) else abandoned(storeId, counts)

    // Whether every object is complete, unless one is passed over: the rest are then left too. One object at a time, so
    // that the entry never holds one claim while it waits for another
    def completed = entryKeys.foldLeft(Future.successful[Outcome[Boolean]](Outcome.Ended(true))): (f, objectEntry) =>
      val (ptr, entryKey) = objectEntry
      f.flatMap: soFar =>
        if soFar == Outcome.PassedOver then
          Future.successful(soFar)
        else if counts.completedAt(ptr.id).exists(_ >= entry.timestamp) then
          logger.debug(s"UnackedCommits entry of $txid on $storeId: ${ptr.id} was repaired by its errorTree entry")
          Future.successful(soFar)
        else if stopped() then
          Future.successful(Outcome.PassedOver)
        else
          val record = EntryDeferral(deferral, entryKey, revision = None)
          state.claims.claim(ptr.id)
            .flatMap: claim =>
              repairClaimed(claim, s"repair of ${ptr.id} on $storeId", record, stopped):
                start()
                repairObject(ptr, record)
            .map:
              case Outcome.PassedOver => Outcome.PassedOver
              case outcome =>
                Outcome.Ended(soFar.result.contains(true) && outcome.result.contains(EntryVerdict.Repaired))

    def repairAll(): Future[Boolean] = completed.flatMap: outcome =>
      if outcome.result.contains(true) then
        judge(EntryVerdict.Repaired)
        entryKeys.foreach((_, entryKey) => deferral.clear(entryKey))
        deleteIfStillOwned(storeId, counts.fence, state.unackedDeleter, trees.unackedCommitsTree, value.revision,
                           key).map: deleted =>
          if deleted then
            logger.info(s"Repair complete for UnackedCommits entry of $txid on store $storeId")
            counts.repaired.incrementAndGet()
          else
            counts.deferred.incrementAndGet()
          handled(outcome, deleted, counts)
      else
        counts.deferred.incrementAndGet()
        Future.successful(handled(outcome, deleted = false, counts))

    if state.unackedUnderWay.containsKey(key) then
      logger.debug(s"Deferring UnackedCommits entry of $txid on $storeId: an earlier scan is still repairing it")
      counts.deferred.incrementAndGet()
      Future.successful(true)
    else
      repairAll().andThen(_ => if started then state.unackedUnderWay.remove(key))

  /** Repairs an object of an entry old enough (errorEntryMayBeDeleted) that the allocation tree does not list.
    * Absence alone does not prove a deletion: the allocating transaction's AllocationFinalizationAction may simply be
    * late (repair-process 9.2), and deleting the slice of a live object would leave the store short with no record of
    * it. So the object is read through its pool:
    *  - a read that proves it is not live (InvalidObject.provesDeletion) drops it from the store;
    *  - a read that restores it shows it live: it is reconciled as if the tree listed it;
    *  - anything else (a read that times out, a corrupted object, a failure that proves nothing) leaves the entry.
    * Without `typeKnown` (an errorTree entry recording no type) `ptr` is a guess, so only a proven deletion is acted on.
    * True when the entry's work on the object is done.
    */
  private def repairAbsent(storeId: StoreId, ptr: ObjectPointer, minTimestamp: HLCTimestamp,
                           policy: RepairPolicy, record: EntryDeferral, settleFirst: Boolean,
                           typeKnown: Boolean = true): Future[Boolean] =
    readObject(ptr).map(_ => Some(true))
      .recover:
        case e: InvalidObject if e.provesDeletion => Some(false)
        case err =>
          logger.info(s"Deferring repair of ${ptr.id} on $storeId: absent from the allocation tree, and a read of " +
                      s"it neither restores it nor proves it deleted: $err")
          None
      .flatMap:
        case Some(false) => repairDeletion(storeId, ptr.id, ptr.storePointer)
        case Some(true) if !typeKnown =>
          logger.error(s"Object ${ptr.id} on $storeId is live but absent from the allocation tree, and its entry " +
                       s"records no object type: leaving the entry")
          Future.successful(false)
        case Some(true) =>
          logger.warn(s"Object ${ptr.id} on $storeId is live but absent from the allocation tree: repairing it")
          repairUpdate(storeId, ptr, minTimestamp, policy, record, hold = HoldWhen.LockDeferred,
                       mayCountProofs = true, settleFirst = settleFirst).map(_.complete)
        case None => Future.successful(false)

  /** Repairs an object of an entry that the allocation tree lists. The listing outlives a deletion until its
    * DeletionFinalizationAction runs, so the repair's read may find the object deleted (repair-process 9.2). A read
    * that proves it (InvalidObject.provesDeletion) is evidence enough whatever the tree says, as in repairAbsent: the
    * object is dropped from the store. A read that fails with InvalidObject short of a proof, or times out
    * (ObjectReadTimeout), leaves the entry for a later pass. True when the entry's work on the object is done.
    */
  private def repairListed(storeId: StoreId, ptr: ObjectPointer, minTimestamp: HLCTimestamp,
                           policy: RepairPolicy, record: EntryDeferral, settleFirst: Boolean): Future[Boolean] =
    repairUpdate(storeId, ptr, minTimestamp, policy, record, hold = HoldWhen.LockDeferred,
                 mayCountProofs = true, settleFirst = settleFirst)
      .map(_.complete)
      .recoverWith:
        case e: InvalidObject if e.provesDeletion =>
          logger.info(s"Object ${ptr.id} on $storeId is deleted but still in the allocation tree: dropping it")
          repairDeletion(storeId, ptr.id, ptr.storePointer)
        case e: InvalidObject =>
          logger.info(s"Deferring repair of ${ptr.id} on $storeId: a read of it neither restores it nor proves it " +
                      s"deleted: $e")
          Future.successful(false)
        case _: ReadTimeout =>
          logger.info(s"Deferring repair of ${ptr.id} on $storeId: its read did not complete within $objectReadTimeout")
          Future.successful(false)

  private def readObject(ptr: ObjectPointer): Future[ClientObjectState] = ptr match
    case kp: KeyValueObjectPointer => reads.reader.read(kp)
    case dp: DataObjectPointer => reads.reader.read(dp)

  /** The store's slot for `ptr` holds `occupant` (Backend.RepairSlotOccupied): FSIF slot reuse over a missed delete
    * of the occupant (repair-process 6.5, rebuild-process 12 FS6). The repair's read showed `ptr` live only when it was
    * taken: `ptr` may since have been deleted, its index reused and `occupant` allocated there, a live object the
    * allocation tree does not list until its AllocationFinalizationAction lands. So the occupant is dropped, by an
    * id-checked repairDelete, only when the tree does not list it and a read of `ptr` taken after the occupant was
    * found shows `ptr` still live (stillLive): two live objects never share a slot, and `ptr`'s index was not freed
    * before that read. The repair of `ptr` is left stale, so its entry stays and the next pass installs it, or proves
    * `ptr` deleted. A listed occupant is an inconsistency nothing here can settle: it is logged and left.
    */
  private def dropOccupant(storeId: StoreId, ptr: ObjectPointer, occupant: ObjectId): Future[Unit] =
    for
      trees <- reads.trees(ptr.poolId)
      listed <- trees.allocationTree.get(Key(occupant.toBytes))
      live <- if listed.isDefined then Future.successful(false) else stillLive(storeId, ptr, occupant)
      _ <-
        if listed.isDefined then
          logger.error(s"Repair of ${ptr.id} on $storeId: its slot holds $occupant, which the allocation tree " +
                       s"still lists. Leaving both")
          Future.unit
        else if live then
          logger.warn(s"Repair of ${ptr.id} on $storeId: its slot holds $occupant, a deleted object. Dropping it")
          repairDeletion(storeId, occupant, ptr.storePointer).map(_ => ())
        else
          Future.unit
    yield ()

  /** True when `ptr` is shown live after `occupant` was found in its slot, so its index was never freed for
    * `occupant` to reuse. A deletion of `ptr` committed before the occupant's allocation was voted by at least
    * writeThreshold stores, each holding its exclusive object lock until it applies; a read restores from at least the
    * read threshold of matching live stores, and `t + r > w` puts a voter that has not applied among them. So a read
    * that restores `ptr` with no object-level lock reported proves it; a reported lock (a deletion, or any refcount or
    * DataObject write) is settled by an object-level proof of the read (RepairProofs.proveObjectLevel), whose commit
    * shows `ptr` live at that later time.
    */
  private def stillLive(storeId: StoreId, ptr: ObjectPointer, occupant: ObjectId): Future[Boolean] =
    readObject(ptr)
      .flatMap: os =>
        if os.readLocks.objectLevel then RepairProofs.proveObjectLevel(client, os) else Future.successful(true)
      .recover:
        case err =>
          logger.info(s"Repair of ${ptr.id} on $storeId: its slot holds $occupant, but a re-read does not show " +
                      s"${ptr.id} still live ($err). Leaving the occupant")
          false
      .map: live =>
        if !live then
          logger.info(s"Repair of ${ptr.id} on $storeId: its slot holds $occupant, and ${ptr.id} may have been " +
                      s"deleted since its read. Leaving the occupant")
        live

  /** Reconciles the store's copy of the object with a read of it (Reconcile): snapshot the store, read, then install
    * what still matches the snapshot. A read older than `minTimestamp`, the update the entry records, comes back as a
    * stale result, so `complete` says exactly whether the entry may be dropped. The result is recorded in `record`:
    * a later pass reconciles only the keys deferred before, and once parts have been deferred by a
    * lock for `policy.proofAfterDeferrals` passes they are proven (RepairProofs) and, where proven, reconciled from
    * the same read. A pass deferred by a lock first tries a held proof (`heldAttempt`) as `hold` says (HoldWhen).
    * Without `mayCountProofs` (the bootstrap sweep) the counted proof never runs and every pass reconciles the whole
    * object. With `settleFirst` the store is asked to wait for the object to settle on every pass, not only after
    * `ParkAfterStalePasses` stale ones.
    */
  private def repairUpdate(storeId: StoreId, ptr: ObjectPointer, minTimestamp: HLCTimestamp,
                           policy: RepairPolicy, record: EntryDeferral,
                           hold: HoldWhen, mayCountProofs: Boolean,
                           settleFirst: Boolean): Future[ReconcileResult] =
    val snapshot = takeSnapshot(storeId, ptr)

    def reconcile(snap: RepairSnapshot, os: ClientObjectState): Future[ReconcileResult] =
      val reconciled = Promise[ReconcileResult]()
      target.reconcile(storeId, snap, os, reconciled)
      reconciled.future
        .map: installed =>
          if os.timestamp >= minTimestamp then installed else installed.copy(stale = true)
        .recoverWith:
          case e: RepairSlotOccupied =>
            dropOccupant(storeId, ptr, e.occupant).map(_ => ReconcileResult(Set(), false, stale = true))

    for
      taken <- snapshot
      // Narrowing to the deferred keys serves proofs. Without them (the sweep) every pass reconciles the whole object:
      // a later untracked write the store missed records nothing, so `complete` must mean the whole copy matches
      // An object stale for several passes since its last complete one has a busy copy here: the store waits for it
      // to settle
      snap = taken.copy(only = if mayCountProofs then record.deferredKeys else None,
                        minTimestamp = minTimestamp,
                        awaitSettle = settleFirst || (mayCountProofs && record.staleCount >= ParkAfterStalePasses))
      // A full read: only full reads report the stores' locks
      firstRead <- readObject(ptr)
      _ <- testingOnlyBeforeReconcile(storeId, ptr)
      firstResult <- reconcile(snap, firstRead)
      // A pass deferred by a lock tries a held proof at once (repair-process 8.4): its result, from its own read,
      // replaces the first. Only a failed attempt leaves the first, and the per-pass counting below is the fallback
      attempt <-
        if writeHold.enabled && lockDeferred(firstResult) &&
           (hold == HoldWhen.LockDeferred || behindOnDeferred(snap, firstRead, firstResult)) then
          heldAttempt(storeId, ptr, minTimestamp, reconcile, Attempt(snap, firstRead, firstResult))
        else
          Future.successful(Attempt(snap, firstRead, firstResult))
      Attempt(snap, os, first) = attempt
      passes = record.record(first)
      result <-
        if !mayCountProofs || passes < policy.proofAfterDeferrals then
          Future.successful(first)
        else
          logger.info(s"Repair of object ${ptr.id} on store $storeId deferred by locks for $passes passes " +
                      s"($first): proving the deferred parts")
          prove(os, first).flatMap: proven =>
            testingOnlyOnProof(storeId, ptr, proven)
            if proven.keys.isEmpty && !proven.objectLevel then Future.successful(first)
            else reconcile(snap.copy(proven = proven), os).map: afterProof =>
              record.afterProof(afterProof)
              afterProof
    yield
      if mayCountProofs then
        val stale = record.recordStale(result)
        if stale >= policy.proofAfterDeferrals && stale % policy.proofAfterDeferrals == 0 then
          logger.warn(s"Repair of object ${ptr.id} on store $storeId has been stale for $stale passes: its " +
                      s"copy there stays busy, or changes under every install")
      if result.complete then
        // A sweep's node that was already converged is the common case
        if mayCountProofs || result.changed then
          logger.info(s"Repair complete for object ${ptr.id} on store $storeId")
        else
          logger.debug(s"Sweep of node ${ptr.id} on store $storeId: unchanged")
      else if mayCountProofs then
        logger.info(s"Repair of object ${ptr.id} on store $storeId left $result. Leaving the entry for the next pass")
      else
        logger.info(s"Sweep of node ${ptr.id} on store $storeId left $result. The next sweep retries it")
      result

  private def takeSnapshot(storeId: StoreId, ptr: ObjectPointer): Future[RepairSnapshot] =
    val snapshot = Promise[RepairSnapshot]()
    target.snapshot(storeId, ptr, snapshot)
    snapshot.future

  private def lockDeferred(result: ReconcileResult): Boolean =
    result.deferredKeys.nonEmpty || result.objectLevelDeferred

  /** `f`, or a failure with WriteHoldTimedOut once `limit` has passed */
  private def within[T](f: Future[T], limit: FiniteDuration, what: String): Future[T] =
    Future.firstCompletedOf(List(f, client.after(limit).flatMap(_ => Future.failed(WriteHoldTimedOut(what, limit)))))

  /** The held attempt of a pass whose first reconcile (`first`) was deferred by a lock (repair-process 8.4): opens a
    * write hold on the object at its stores, exempting the proofs' preallocated ids, admits the writers the stores
    * report in flight and waits for them to drain at stores other than `storeId`, then snapshots the store again,
    * reads the object again and reconciles from that read. Whatever that reconcile still defers is proven under the
    * hold (RepairProofs.proveHeld) and reconciled from the same read, unless the attempt is already past
    * `WriteHoldPolicy.proofDeadline`. The hold is released on every outcome, after the last install answered.
    *
    * Completes with the attempt that stands for the pass: the held read's, or `first` when the attempt failed before
    * its reconcile (too few stores answered, the drain timed out, the read failed). A failed or skipped proof leaves
    * the held read's reconcile. Never fails
    */
  private def heldAttempt(storeId: StoreId, ptr: ObjectPointer, minTimestamp: HLCTimestamp,
                          reconcile: (RepairSnapshot, ClientObjectState) => Future[ReconcileResult],
                          first: Attempt): Future[Attempt] =
    val ids = HeldProofIds.fresh()
    @volatile var hold: Option[WriteHold] = None

    def done(a: Attempt): (Attempt, String) = (a, if a.result.complete then "completed" else s"left ${a.result}")

    @volatile var openedAt = 0L

    val heldRead = Future.unit.flatMap: _ =>
      openedAt = System.nanoTime()
      val h = client.openWriteHold(ptr, ids.all, writeHold.limit, writeHold.openWait, Some(storeId))
      hold = Some(h)
      for
        // Bounded by openWait in the hold itself
        inFlight <- h.opened
        _ <- within(h.admit(inFlight), writeHold.drainWait, "drain")
        taken <- takeSnapshot(storeId, ptr)
        snap = taken.copy(only = None, minTimestamp = minTimestamp, awaitSettle = true)
        os <- readObject(ptr)
        _ <- testingOnlyBeforeReconcile(storeId, ptr)
        held <- reconcile(snap, os)
      yield Attempt(snap, os, held)

    val attempt: Future[(Attempt, String)] = heldRead.transformWith:
      case scala.util.Failure(err) =>
        Future.successful((first, s"failed: $err"))
      case scala.util.Success(held) if !lockDeferred(held.result) =>
        Future.successful(done(held))
      case scala.util.Success(held) =>
        Future.unit
          .flatMap: _ =>
            val elapsed = FiniteDuration(System.nanoTime() - openedAt, NANOSECONDS)
            if elapsed > writeHold.proofDeadline then
              Future.failed(WriteHoldTimedOut("attempt (before its proof)", writeHold.proofDeadline))
            else
              RepairProofs.proveHeld(client, held.read, held.result.deferredKeys, held.result.objectLevelDeferred,
                ids)
          .flatMap: proven =>
            testingOnlyOnProof(storeId, ptr, proven)
            if proven.keys.isEmpty && !proven.objectLevel then Future.successful(done(held))
            else reconcile(held.snap.copy(proven = proven), held.read).map(r => done(held.copy(result = r)))
          .recover:
            case scala.util.control.NonFatal(err) => (held, s"failed: $err (left ${held.result})")

    attempt.transform: t =>
      try hold.foreach(_.release())
      catch case scala.util.control.NonFatal(err) => logger.warn(s"Releasing the write hold on ${ptr.id} failed: $err")
      t.map: (a, what) =>
        logger.info(s"Repair of object ${ptr.id} on store $storeId: held proof attempt $what")
        a

  /** Proves the parts `result` left deferred by a lock, from `read`, one proof at a time: proofs of one object would
    * otherwise collide with each other. Completes with the parts proven
    */
  private def prove(read: ClientObjectState, result: ReconcileResult): Future[ReadLocks] =
    val keyProofs: List[() => Future[Option[Key]]] = read match
      case kv: KeyValueObjectState =>
        result.deferredKeys.toList.map: key =>
          () => RepairProofs.proveKey(client, kv.pointer, key, kv.contents.get(key).map(_.revision))
                  .map(Option.when(_)(key))
      case _ => Nil

    for
      keys <- keyProofs.foldLeft(Future.successful(Set[Key]())): (f, proof) =>
                f.flatMap(proven => proof().map(proven ++ _))
      // The object level of either type: its refcount and its revision, in one proof
      objectLevel <- if result.objectLevelDeferred then RepairProofs.proveObjectLevel(client, read)
                     else Future.successful(false)
    yield
      ReadLocks(keys, objectLevel)

  /** Drops the object from the store. False when the store refused because the object is in use there
    * (Frontend.RepairDeleteDeferred): the entry stays for a later pass
    */
  private def repairDeletion(storeId: StoreId, objectId: ObjectId, storePointer: Array[Byte]): Future[Boolean] =
    val completion = Promise[Unit]()
    target.repairDelete(storeId, objectId, storePointer, completion)
    completion.future
      .map: _ =>
        logger.info(s"Repair complete (deletion) for object $objectId on store $storeId")
        true
      .recover:
        case e: Frontend.RepairDeleteDeferred =>
          logger.debug(e.getMessage)
          false

  /** Deletes `key` from `tree` if its value is still at `entryRevision`. Through the tree rather than the node the walk
    * handed over: a delete that empties its node joins it with its right neighbor or leaves it empty, and the tree's
    * delete registers the finalization action that removes the deleted node's upper-tier entry (and so lets the tree
    * shrink). Fails with RepairEntryGone if the tree does not hold the entry.
    *
    * An ordinary (tracked) transaction: a store that misses the deletion is recorded like any other miss. The entry
    * is about `entryPool`, and its tree lives one level closer to the bootstrap pool, so the chain of entries ends
    * there. `limitTracking` turns tracking off only when the deletion touches `entryPool` itself, which is the
    * bootstrap pool's own trees (a miss recorded there would be an entry in the very tree being deleted from).
    *
    * Best effort: a transient error or a collision only costs another pass. The revision guard is the point: the
    * caller compared the repaired state against the missed timestamp it scanned, and a store that misses another
    * update while the repair is underway rewrites the entry with that newer timestamp. Requiring the scanned revision
    * makes the delete fail in that case, which is how the next pass learns to try again. The KeyRevision of the
    * deleted key is also the transaction's pin, so a replay deletes no newer entry.
    */
  private[repair] def deleteEntryIfUnchanged(entryPool: PoolId, tree: TieredKeyValueList,
                                             entryRevision: ObjectRevision, key: Key): Future[Unit] =
    val tx = client.newTransaction()
    tree.deleteIfPresent(key, None, List(KeyValueUpdate.KeyRevision(key, entryRevision)))(using tx).flatMap: deleted =>
      if deleted then
        MissedUpdateFinalizationAction.limitTracking(entryPool, tx)
        testingOnlyBeforeEntryDelete(entryPool, tx)
        tx.commit().map(_ => ())
      else
        Future.failed(RepairEntryGone(key))

  /** Deletes every one of `entries` from `tree` in one transaction, or none: it fails if any is gone or no longer at its
    * revision. Otherwise as deleteEntryIfUnchanged, for each entry. The batch form of the tree's delete updates each
    * node once, and removes the nodes it empties
    */
  private[repair] def deleteEntriesIfUnchanged(entryPool: PoolId, tree: TieredKeyValueList,
                                               entries: List[(Key, ObjectRevision)]): Future[Unit] =
    val tx = client.newTransaction()
    tree.prepareUpdates(Nil, Nil, deletesAtRevision = entries)(using tx).flatMap: _ =>
      MissedUpdateFinalizationAction.limitTracking(entryPool, tx)
      testingOnlyBeforeEntryDelete(entryPool, tx)
      tx.commit().map(_ => ())

  /** The revision each of `keys` is held at in `tree`, without those it does not hold */
  private[repair] def entryRevisions(tree: TieredKeyValueList, keys: List[Key]): Future[Map[Key, ObjectRevision]] =
    Future.traverse(keys)(key => tree.get(key).map(_.map(key -> _.revision))).map(_.flatten.toMap)

/** The delete of a repaired entry found it gone from its tree: another repair of its object deleted it first */
private[repair] final case class RepairEntryGone(key: Key) extends Exception(s"repair entry $key is already gone")

object StoreRepairer:

  /** What came of a repair (repairClaimed) */
  private enum Outcome[+T]:
    case Ended(value: T)
    /** It passed RepairDeadline */
    case GivenUp
    /** It never began: the scan or sweep had stopped */
    case PassedOver

    def result: Option[T] = this match
      case Ended(value) => Some(value)
      case _ => None

  /** An ErrorTree entry, as it was read. Making one throws on malformed input: the entry then fails, before anything is
    * claimed for it
    */
  private final class ErrorTreeEntry(val key: Key, val value: ValueState):
    val objectId: ObjectId = decodeObjectId(key)
    val recorded: MissedUpdateFinalizationAction.ErrorEntry =
      MissedUpdateFinalizationAction.decodeErrorEntry(value.value)

  /** What came of the repair of an ErrorTree entry's object, and whether the entry is then deleted */
  private final case class EntryRepair(outcome: Outcome[EntryVerdict], deleted: Future[Boolean]):
    def describe(deleted: Boolean): String = outcome match
      case Outcome.Ended(EntryVerdict.Repaired) if deleted => "complete, and the entry deleted"
      // Displaced by a later request, given up, or never queued: the entry may still go, by another delete or a late one
      case Outcome.Ended(EntryVerdict.Repaired) => "complete, but the entry may remain"
      case Outcome.Ended(_) => "not complete, so the entry kept"
      case Outcome.GivenUp => s"given up after $RepairDeadline"
      case Outcome.PassedOver => "left: the store is no longer repairable here"

  /** One reconcile of a pass: the snapshot and read it used, and its result */
  private final case class Attempt(snap: RepairSnapshot, read: ClientObjectState, result: ReconcileResult)

  /** When a lock-deferred pass escalates to a held attempt (repair-process 8.4) */
  private[repair] enum HoldWhen:
    /** Whenever the first reconcile is lock-deferred: the entry scan, whose objects have an entry saying the store may
      * be behind */
    case LockDeferred
    /** Only when the store's copy also differs from the read on a deferred part (`behindOnDeferred`): the bootstrap
      * sweep, which visits every node on every bootstrap store, so a store already current on a hot node must not hold
      * its writers */
    case Behind

  /** Whether the store's copy, as `snap` recorded it before `read`, differs from the read on a part `result` deferred:
    * a deferred key whose version (revision and entry timestamp, as Reconcile compares them) differs, or, with the
    * object level deferred, the revision or refcount (every write of the object level moves one of them, Q8), or no
    * copy at all. A copy that matches the read on every deferred part is current as of the read: the lock is a writer
    * in flight, which the store applies as any other, and a later sweep catches a miss of it.
    */
  private[repair] def behindOnDeferred(snap: RepairSnapshot, read: ClientObjectState, result: ReconcileResult): Boolean =
    snap.isMissing ||
    (result.objectLevelDeferred && (snap.revision != read.revision || snap.refcount != read.refcount)) ||
    (read match
      case kv: KeyValueObjectState =>
        result.deferredKeys.exists: key =>
          snap.keyVersions.get(key) != kv.contents.get(key).map(vs => KeyVersion(vs.revision, vs.timestamp))
      case _ => false)

  /** A wait of a held attempt (StoreRepairer.heldAttempt) that did not complete within its WriteHoldPolicy bound */
  private final case class WriteHoldTimedOut(what: String, limit: FiniteDuration)
    extends Exception(s"write hold $what did not complete within $limit")

  /** How long a scan may rely on one read of the pool's entry for its store before an entry delete reads it again */
  val OwnershipRecheck: FiniteDuration = 1.second

  /** How long a scan waits on one object read before deferring its entry. A read that has not completed by then fails
    * with ReadTimeout and sends nothing more, and the entry is left for a later pass, as for a read that neither
    * restores the object nor proves it deleted. Long enough for any healthy read, so only an object that cannot be
    * restored now (below its read threshold, an allocation parked past expiry, a key that stays NotRestorable) times
    * out, and short enough that such an object costs a fraction of a scan (RepairService.ScanDeadline)
    */
  val ObjectReadTimeout: FiniteDuration = 15.seconds

  /** How many entries one scan repairs at once. The walk of a tree waits for a free slot before it goes on */
  val MaxEntriesPerScan: Int = 8

  /** How far into a scan its ErrorTree part may still start an entry. The UnackedCommits part gets what is left of
    * RepairService.ScanDeadline. New ErrorTree entries keep landing ahead of the walk under a steady load, so without
    * a share the UnackedCommits entries might wait until the load stops
    */
  val ErrorTreeShare: FiniteDuration = 60.seconds

  /** How long a step of a repair may take before it is given up (RepairDeadlines), so that one that hangs does not hold
    * up the work behind it. Far longer than any healthy step
    */
  val RepairDeadline: FiniteDuration = 60.seconds

  /** Consecutive stale passes after which a repair asks the store to wait for the object to settle before
    * reconciling it (RepairSnapshot.awaitSettle, repair-process 8.2). A stale pass is usually a commit that happened to
    * be in flight, which the next pass misses, so waiting is kept for an object whose copy stays busy
    */
  val ParkAfterStalePasses: Int = 3

  /** A rebuilt store's inherited-growth scan (Frontend, Inherited growth; cross-document-review.md 2.3): first marks
    * each KeyValue object of `mark` the pool's allocation tree lists in the ErrorTree against `storeId` (missed at
    * HLCTimestamp.Zero, so it never displaces a newer mark), then lists every KeyValue object with an ErrorTree or
    * UnackedCommits entry against the store, those marks included. Only KeyValue objects can overfill a slice this way
    * (a DataObject's updates form a revision chain each voter checked in full, R16). An entry that cannot be decoded
    * fails the scan, as does any failed read or mark: the caller retries rather than miss an object. An object `mark`
    * names that the allocation tree does not list is not marked (deleted, or an allocation the rebuild's pending sweep
    * covers). An ErrorTree entry recording no type is left out: repair acts on one only for a proven deletion, so a
    * guard on its object would never end. Both trees are walked with settled reads (AspenClient.settledReader), from
    * fresh root managers: an ordinary read can miss an entry whose commit no store has applied yet, this scan's own
    * marks or a finalizer's from before the round, and leave its object unguarded
    */
  def inheritedGrowthScan(client: AspenClient, storeId: StoreId, mark: Set[ObjectId]): Future[Set[ObjectId]] =
    given ExecutionContext = client.clientContext
    import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.MissedUpdate
    val min = Key(Array[Byte](storeId.poolIndex))
    val max = Key(Array[Byte]((storeId.poolIndex + 1).toByte))
    def settledTree(poolPointer: KeyValueObjectPointer, treeKey: Key): TieredKeyValueList =
      TieredKeyValueList(client, KVObjectRootManager(client, treeKey, poolPointer, readWith = Some(client.settledReader)))
    for
      pool <- client.getStoragePool(storeId.poolId)
      poolPointer <- client.getStoragePoolPointer(storeId.poolId)
      listed <- Future.sequence(mark.toList.map: oid =>
                  pool.allocationTree.get(Key(oid.toBytes)).map(_.map(vs => ObjectPointer(vs.value.bytes))))
      marks = listed.flatten.filter(p => p.poolId == storeId.poolId && p.objectType == ObjectType.KeyValue).map: ptr =>
                MissedUpdate(storeId, ptr.id, Some(ptr.objectType), ptr.storePointer, HLCTimestamp.Zero)
      _ <- if marks.isEmpty then Future.unit else client.missedUpdateMarker.mark(marks)
      // foreachInRange logs and steps past a failing fn, so a decode failure is carried out of band
      found = new java.util.concurrent.ConcurrentHashMap[ObjectId, Unit]()
      undecodable = new AtomicInteger(0)
      _ <- settledTree(poolPointer, StoragePoolState.ErrorTreeKey).foreachInRange(min, max, (_, key, value) =>
             try
               val oid = decodeObjectId(key)
               if MissedUpdateFinalizationAction.decodeErrorEntry(value.value).objectType
                    .contains(ObjectType.KeyValue) then found.put(oid, ())
             catch case scala.util.control.NonFatal(_) => undecodable.incrementAndGet()
             Future.unit)
      _ <- settledTree(poolPointer, StoragePoolState.UnackedCommitsTreeKey).foreachInRange(min, max, (_, _, value) =>
             try UnackedCommitEntry.decode(value.value.bytes).objects.foreach: ptr =>
                   if ptr.poolId == storeId.poolId && ptr.objectType == ObjectType.KeyValue then found.put(ptr.id, ())
             catch case scala.util.control.NonFatal(_) => undecodable.incrementAndGet()
             Future.unit)
      _ <- if undecodable.get == 0 then Future.unit
           else Future.failed(new Exception(s"Inherited-growth scan of $storeId: ${undecodable.get} entries against " +
                                            "it could not be decoded"))
    yield
      import scala.jdk.CollectionConverters.*
      found.keySet.asScala.toSet

  /** The first byte of the DeferralState keys of each tree's entries, and of the sweep's nodes */
  private[repair] val ErrorTreeDeferrals: Byte = 0
  private[repair] val UnackedDeferrals: Byte = 1
  private val SweepDeferrals: Byte = 2

  /** The DeferralState key of an errorTree entry: the entry's key alone. A store that misses another update rewrites
    * the entry; its counts carry over, and only its narrowing of the next pass does not (DeferralState)
    */
  private[repair] def errorDeferralKey(entryKey: Key): Key =
    Key(ErrorTreeDeferrals +: entryKey.bytes)

  /** The DeferralState key of one object of a UnackedCommits entry */
  private[repair] def unackedDeferralKey(entryKey: Key, objectId: ObjectId): Key =
    Key((UnackedDeferrals +: entryKey.bytes) ++ objectId.toBytes)

  /** The DeferralState key of a node of the bootstrap pool's own trees, swept by sweepBootstrapTrees */
  private[repair] def sweepDeferralKey(nodeId: ObjectId): Key =
    Key(SweepDeferrals +: nodeId.toBytes)

  private[repair] def isSweepDeferralKey(key: Key): Boolean = key.bytes.headOption.contains(SweepDeferrals)

  /** Decodes the ObjectId from an errorTree key: one poolIndex byte then the UUID, big-endian. */
  private[repair] def decodeObjectId(key: Key): ObjectId =
    val bb = ByteBuffer.wrap(key.bytes)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.get() // poolIndex
    val msb = bb.getLong()
    val lsb = bb.getLong()
    ObjectId(new UUID(msb, lsb))

  /** Whether an errorTree or UnackedCommits entry has sat long enough that its object's absence
    * from the allocation tree is worth a read to tell whether it was deleted (StoreRepairer.repairAbsent).
    *
    * An absent allocationTree entry has two possible meanings: the object was deleted, or the
    * allocating transaction's AllocationFinalizationAction has not landed yet -- it runs
    * concurrently with the MissedUpdateFinalizationAction that wrote the errorTree entry, and
    * both may re-run after a crash. Acting on the second case would drop the errorTree entry for
    * a live object, leaving the store silently short a slice with no record of it.
    *
    * The read decides, and the gate only paces it: a read just after an allocation commits cannot prove the object
    * deleted, since a commit voter that has not applied it answers AllocationPending (transaction-requirements 9.4).
    * The gate compares this host's HLC with the entry's (the marker transaction's start, another host's), so clock skew
    * moves it by at most the skew plus MaxStartLead either way, and safety does not rest on it (repair-process 9.2).
    * Repair is not latency sensitive: waiting costs one more pass.
    *
    * A future dated entry yields a negative age and is therefore ineligible, which is what we
    * want -- clock skew is not evidence that anything was deleted.
    */
  def errorEntryMayBeDeleted(entryTimestamp: HLCTimestamp,
                             now: HLCTimestamp,
                             minAge: Duration): Boolean =
    (now - entryTimestamp) >= minAge

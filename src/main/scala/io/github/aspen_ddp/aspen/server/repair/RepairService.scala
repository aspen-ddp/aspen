package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.{AspenClient, ReadTimeout}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, runBoundedParallel}
import scribe.Logging

import java.util.concurrent.ConcurrentHashMap
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.{Duration, FiniteDuration, HOURS, MINUTES, SECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.Random
import scala.util.control.NonFatal

case class ScanTimedOut(storeId: StoreId, after: Duration)
  extends Exception(s"Repair scan of $storeId did not complete within $after")

case class SweepTimedOut(storeId: StoreId, after: Duration)
  extends Exception(s"Repair sweep of $storeId did not complete within $after")

case class MetadataReadTimedOut(what: String, after: Duration)
  extends Exception(s"Repair metadata read for $what did not complete within $after")

/** Drives continual repair of every store a host owns.
  *
  * A single host-wide tick decides which stores are due, then scans the due set through a
  * bounded-parallelism gate. Each store paces itself: quiet stores back off toward the cap,
  * stores with entries snap back to the floor. That keeps the steady-state cost of a host with
  * thousands of quiet stores proportional to the cap rather than to the store count, while a
  * store that is actually behind is revisited promptly. A store of the bootstrap pool also sweeps its copies of the
  * bootstrap pool's own tree nodes on a schedule of its own (RepairPolicy.bootstrapSweepInterval), so the scan
  * back-off never stretches the window in which a missed untracked write to them stays unhealed.
  *
  * Apart from the tick, a store is swept when someone asks whether it is (`isSwept`, RequestedSweeps).
  *
  * @param clock monotonic milliseconds; injectable so pacing is testable without sleeping
  */
class RepairService(client: AspenClient,
                    hostId: HostId,
                    target: RepairTarget,
                    private val backgroundTasks: BackgroundTaskManager,
                    clock: () => Long = () => System.nanoTime() / 1000000L)
                   (using ec: ExecutionContext) extends Logging:

  import RepairService.*

  /** Read under the lock of `permits` as well, so it needs none of its own */
  @volatile private var limits: HostRepairLimits = HostRepairLimits.Default

  /** Shared by all of the host's repairs. Never called while holding this object's lock */
  private[repair] val permits = RepairPermits(() => limits.maxConcurrentRepairs)

  /** Shared by the lookups of all stores' suspects. They hold no object, so they take no permit to repair */
  private val suspectLookups = RepairPermits(() => SuspectRepairs.MaxSuspectLookups)

  /** Deadlines whose timers are cancelled when their step completes */
  private[repair] val deadlines: RepairDeadlines = new RepairDeadlines:
    def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T] =
      withDeadline(limit, RepairTimedOut(what, limit))(Future.delegate(f))

  private val repairer = StoreRepairer(client, target, Some(hostId), permits = permits, deadlines = Some(deadlines),
                                       clock = clock)
  private val rand = Random()

  private var scanStates: Map[StoreId, ScanState] = Map()
  /** Each bootstrap store's next bootstrap tree sweep, monotonic-clock milliseconds */
  private var sweepDue: Map[StoreId, Long] = Map()
  /** What each store's repairs keep across its scans, dropped with its ScanState at the tick that finds the store gone
    * (selectDue). Its next scan here then starts both trees at the beginning. One that leaves and returns between two
    * ticks keeps it. Lock-free, as `suspect` reads and adds to it on the stores' executors
    */
  private val kept = TrieMap[StoreId, Kept]()
  private var policyCache: Map[PoolId, RepairPolicy] = Map()

  /** The stores with a scan or sweep under way. A store has one at a time */
  private val underWay = ConcurrentHashMap.newKeySet[StoreId]()

  /** Shared by the parts of all requested sweeps, apart from the tick's gate, which admits only what is due at its
    * tick
    */
  private val sweepPermits = RepairPermits(() => limits.maxConcurrentStoreScans)

  private val requestedSweeps = RequestedSweeps(target, backgroundTasks, clock, sweepPermits, new RequestedSweeps.Work:
    export RepairService.this.{ifIdle, ownedHere}
    def scan(storeId: StoreId): Future[Unit] = scanOnce(storeId, policyOf(storeId.poolId)).map(_ => ())
    def sweepEntries(storeId: StoreId, progress: SweepProgress): Future[RequestedSweeps.PartEnd] =
      endOfPart(storeId, scanDeadline, ScanTimedOut(storeId, scanDeadline)):
        sweepPart(storeId, policyOf(storeId.poolId), progress, _)
    def sweepTreeNodes(storeId: StoreId): Future[RequestedSweeps.PartEnd] =
      endOfPart(storeId, sweepDeadline, SweepTimedOut(storeId, sweepDeadline)):
        sweepStore(storeId, policyOf(storeId.poolId), _).map(_.allCurrent))

  private val sweepTask = backgroundTasks.scheduleNonConcurrentPollingTask(
    "repair-sweep", TickPeriod, callNow = false, stallAfter = StallAfter)(sweep())

  def cancel(): Unit =
    sweepTask.cancel()
    requestedSweeps.cancel()

  /** Whether everything the store missed until 30 s ago or longer has been repaired: a sweep of it that was asked for
    * here has completed within `SweptFor`, and the store has not been loaded since. If not, a sweep is on its way, but
    * for a store that is not repairable here. Callable from any thread. Neither blocks nor does I/O
    */
  def isSwept(storeId: StoreId): Boolean = requestedSweeps.isSwept(storeId)

  /** Whether no scan or sweep of any store is under way */
  private[repair] def testingOnlyIdle: Boolean = underWay.isEmpty

  private[repair] def testingOnlyRequestedSweeps: Set[StoreId] = requestedSweeps.testingOnlyStores

  private[repair] def testingOnlyMarkSwept(storeId: StoreId): Unit = requestedSweeps.testingOnlyMarkSwept(storeId)

  /** Overridable so tests can count concurrency without doing I/O. `control` is cancelled when the scan's deadline
    * passes
    */
  protected def scanStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[ScanResult] =
    val k = keptOf(storeId)
    repairer.scan(storeId, policy, k.deferral, control, k.repair)

  /** Overridable like scanStore. Sweeps the bootstrap pool's tree nodes. A sweep that skipped nodes because the store
    * stopped being repairable here reports needsAnotherPass = true: the store may be repairable again at the next tick.
    */
  protected def sweepStore(storeId: StoreId, policy: RepairPolicy, control: ScanControl): Future[SweepResult] =
    val k = keptOf(storeId)
    repairer.sweepBootstrapTrees(storeId, policy, k.deferral, control, k.repair)

  /** Overridable like scanStore. Goes on with a requested sweep of the store's entries: true once it is complete */
  protected def sweepPart(storeId: StoreId, policy: RepairPolicy, progress: SweepProgress,
                          control: ScanControl): Future[Boolean] =
    val k = keptOf(storeId)
    repairer.sweepPart(storeId, policy, k.deferral, k.repair, progress, control)

  /** Overridable for tests without I/O. Whether the store's pool records it on this host and device */
  protected def ownedHere(storeId: StoreId): Future[Boolean] = repairer.ownedHere(storeId)

  /** Overridable so the sweep deadline can be tested without waiting for it. */
  protected def sweepDeadline: FiniteDuration = SweepDeadline

  /** Reports an object that made a transaction abort on the store, whose copy of it may so be behind. If the object
    * has an ErrorTree entry against the store it is repaired at once, out of the scan's order (SuspectRepairs). Ignored
    * for a store that is not repairable here.
    *
    * Called on the stores' executors, for a hot object many times a second: it takes constant time and no lock, does no
    * I/O and never throws
    */
  def suspect(storeId: StoreId, objectId: ObjectId): Unit =
    try
      if target.isRepairable(storeId) then keptOf(storeId).suspects.report(objectId)
    catch
      case NonFatal(err) => logger.debug(s"Ignoring suspect $objectId on $storeId: $err")

  /** Overridable so tests can count and hang lookups */
  protected def lookUpSuspect(storeId: StoreId, objectId: ObjectId): Future[Option[(Key, ValueState)]] =
    repairer.lookupEntry(storeId, objectId)

  /** What one store's repairs keep in memory from scan to scan, and its suspects */
  private final class Kept(storeId: StoreId):
    val deferral: DeferralState = DeferralState()
    val repair: StoreRepairState = StoreRepairState(deadlines)
    /** They stop for good once this is dropped, even if the store returns */
    val suspects: SuspectRepairs =
      SuspectRepairs(storeId, SuspectSet(clock), suspectLookups, deadlines,
        stopped = () => stopped,
        lookUp = lookUpSuspect(storeId, _),
        repair = (key, value) =>
          repairer.repairSuspect(storeId, key, value, policyOf(storeId.poolId), deferral, repair, () => stopped))

    /** Whether the store has left since this was made, or is not repairable now */
    private def stopped: Boolean = !kept.get(storeId).contains(this) || !target.isRepairable(storeId)

  /** Created on first use */
  private def keptOf(storeId: StoreId): Kept = kept.getOrElseUpdate(storeId, Kept(storeId))

  /** The store's DeferralState */
  protected def deferralOf(storeId: StoreId): DeferralState = keptOf(storeId).deferral

  private[repair] def testingOnlyDeferrals: Map[StoreId, DeferralState] =
    kept.view.mapValues(_.deferral).toMap

  private[repair] def testingOnlyRepairStates: Map[StoreId, StoreRepairState] =
    kept.view.mapValues(_.repair).toMap

  private[repair] def testingOnlySuspects: Map[StoreId, SuspectSet] =
    kept.view.mapValues(_.suspects.suspects).toMap

  /** Overridable so the deadline can be tested without waiting for it. */
  protected def scanDeadline: FiniteDuration = ScanDeadline

  /** Overridable so the metadata deadline can be tested without waiting for it. */
  protected def metadataDeadline: FiniteDuration = MetadataDeadline

  /** Overridable so tests can hang a policy read. */
  protected def readPolicy(poolId: PoolId): Future[RepairPolicy] =
    RepairPolicy.read(repairer.reads, poolId)

  /** Overridable so tests can hang a limits read. */
  protected def readLimits(): Future[HostRepairLimits] =
    HostRepairLimits.read(repairer.reads, hostId)

  /** Bounds a step that may never settle, or may take far too long: repair's reads each time out (RepairReads), but a
    * step may make many of them, and the reads and commits of an entry delete have no limit. Unbounded, one would wedge
    * the sweep, and the single-flight guard would then suppress every later tick -- one sick pool would stop repair for
    * every healthy store on the host. The abandoned step continues in the background; the timeout is reported through
    * the caller's normal recovery path.
    */
  private def withDeadline[T](deadline: FiniteDuration, timeoutError: => Throwable)
                             (f: Future[T]): Future[T] =
    val p = Promise[T]()

    val timer = backgroundTasks.schedule(deadline):
      p.tryFailure(timeoutError)

    f.onComplete: t =>
      timer.cancel()
      p.tryComplete(t)

    p.future

  private[repair] def testingOnlyScanStates: Map[StoreId, ScanState] = synchronized { scanStates }

  private[repair] def testingOnlySweepDue: Map[StoreId, Long] = synchronized { sweepDue }

  /** Policies are refreshed for the due set rather than for every repairable store, so per-tick
    * metadata cost tracks the work actually being done rather than the host's pool inventory. A
    * store admitted on this tick is therefore placed by ScanState.admit using whatever policy is
    * already cached -- the default floor for a pool never seen before. That is corrected on the
    * store's next tick, and admission places it at a random offset inside the first interval
    * anyway.
    */
  private[repair] def sweep(): Future[Unit] =
    val now = clock()
    val repairable = target.repairableStoreIds
    requestedSweeps.forgetDeparted()

    for
      _ <- refreshLimits()
      due = selectDue(repairable, now)
      _ <- refreshPolicies(due.map(_.storeId.poolId).distinct)
      _ <- runBoundedParallel(due, limits.maxConcurrentStoreScans)(scanOne)
    yield ()

  private def policyOf(poolId: PoolId): RepairPolicy =
    synchronized { policyCache.getOrElse(poolId, RepairPolicy.Default) }

  /** Policy reads are advisory and must never gate repair -- this is the service that has to
    * keep working while the system is unhealthy. A pool whose metadata cannot be read keeps its
    * last-known-good policy, or the default if it never had one.
    */
  private def refreshPolicies(pools: List[PoolId]): Future[Unit] =
    val f = runBoundedParallel(pools, limits.maxConcurrentStoreScans): poolId =>
      val fp = Future.unit.flatMap(_ =>
        withDeadline(metadataDeadline,
                     MetadataReadTimedOut(s"policy of pool $poolId", metadataDeadline)):
          readPolicy(poolId)
      ).map: policy =>
        synchronized:
          policyCache = policyCache + (poolId -> policy)
      fp.recover:
        case t: Throwable =>
          logger.debug(s"Repair policy read failed for pool $poolId; keeping " +
                       s"${policyOf(poolId)}: $t")
    f.map(_ => ())

  private def refreshLimits(): Future[Unit] =
    val fl = Future.unit.flatMap(_ =>
      withDeadline(metadataDeadline,
                   MetadataReadTimedOut(s"limits of host $hostId", metadataDeadline)):
        readLimits()
    ).map: l =>
      limits = l
      permits.limitChanged()
      sweepPermits.limitChanged()
    fl.recover:
      case t: Throwable =>
        logger.debug(s"Repair limits read failed for host $hostId; keeping $limits: $t")

  /** Drops states for departed stores, admits new ones, and returns the stores with a scan or a bootstrap tree sweep
    * due.
    *
    * A newly admitted store is deliberately not due on the tick that admits it: admit() places
    * it at a random point inside the first floor interval so a host restart does not scan every
    * store at once. A bootstrap store's first sweep is placed the same way (ScanState.admitSweep).
    */
  private def selectDue(repairable: List[StoreId], now: Long): List[Due] = synchronized {
    val live = repairable.toSet
    scanStates = scanStates.filter((storeId, _) => live.contains(storeId))
    sweepDue = sweepDue.filter((storeId, _) => live.contains(storeId))
    kept.filterInPlace((storeId, _) => live.contains(storeId))

    repairable.flatMap: storeId =>
      val scan = scanStates.get(storeId) match
        case Some(state) => state.nextDue <= now
        case None =>
          scanStates = scanStates + (storeId -> ScanState.admit(now, policyOf(storeId.poolId), rand))
          false
      val sweep = storeId.poolId == PoolId.BootstrapPoolId && (sweepDue.get(storeId) match
        case Some(due) => due <= now
        case None =>
          sweepDue = sweepDue + (storeId -> ScanState.admitSweep(now, policyOf(storeId.poolId), rand))
          false)
      if scan || sweep then Some(Due(storeId, scan, sweep)) else None
  }

  /** runBoundedParallel fails fast, so every store's scan and sweep is recovered here: one bad store must not abort
    * the tick for the rest. When both are due the sweep runs after the entry scan settles (success or failure).
    * A store with a requested sweep's part or scan under way is passed over, and stays due.
    */
  private def scanOne(due: Due): Future[Unit] =
    ifIdle(due.storeId):
      for
        _ <- if due.scan then scanEntries(due.storeId) else Future.unit
        _ <- if due.sweep then sweepTrees(due.storeId) else Future.unit
      yield ()
    .getOrElse(Future.unit)

  /** Runs `f` unless a scan or sweep of the store is under way. None is started before `f` has ended */
  private def ifIdle[T](storeId: StoreId)(f: => Future[T]): Option[Future[T]] =
    Option.when(underWay.add(storeId)):
      Future.delegate(f).andThen(_ => underWay.remove(storeId))

  private def scanEntries(storeId: StoreId): Future[Unit] =
    val policy = policyOf(storeId.poolId)
    scanOnce(storeId, policy).map: (foundEntries, cutOff) =>
      synchronized:
        scanStates.get(storeId).foreach: prev =>
          scanStates = scanStates +
            (storeId -> ScanState.advance(prev, clock(), foundEntries, cutOff, policy, rand))

  /** One scan, which never fails: whether it found entries, and whether it was cut off */
  private def scanOnce(storeId: StoreId, policy: RepairPolicy): Future[(Boolean, Boolean)] =
    val scanControl = ScanControl()

    val outcome = Future.unit
      .flatMap(_ => withDeadline(scanDeadline, ScanTimedOut(storeId, scanDeadline)):
        scanStore(storeId, policy, scanControl))
      .map: result =>
        if result.foundEntries then
          logger.info(s"Repair scan of $storeId: ${result.seen} seen, ${result.unackedSeen} UnackedCommits " +
                      s"seen, ${result.repaired} repaired, ${result.deferred} deferred")
        (result.foundEntries, result.cutOff)

    outcome.recover:
      case t: ScanTimedOut =>
        // The cut-off scan stops at its next entry and ends no lap from here on, so the store keeps its DeferralState:
        // lock deferral counts carry over to the next scan, which a proof needs when scans keep timing out. A scan cut
        // off while working through entries found some, and the next tick goes on where it stopped.
        // One that had reached none (its pool's trees unreadable) backs off like a failed scan (repair-process 4.2)
        scanControl.cancel()
        logger.warn(s"Repair scan of $storeId failed: $t")
        (scanControl.sawEntries, true)
      case t: ReadTimeout =>
        // A read of the walk gave up before the deadline did, so it is paced the same. All of its work has settled
        logger.warn(s"Repair scan of $storeId failed: $t")
        (scanControl.sawEntries, true)
      case t: Throwable =>
        logger.warn(s"Repair scan of $storeId failed: $t")
        (false, false)

  /** Runs one part of a requested sweep, which says whether its sweep is complete. One that passes `deadline` is
    * cancelled, and what it says later is ignored
    */
  private def endOfPart(storeId: StoreId, deadline: FiniteDuration, timeout: => Throwable)
                       (part: ScanControl => Future[Boolean]): Future[RequestedSweeps.PartEnd] =
    import RequestedSweeps.PartEnd
    val control = ScanControl()
    Future.unit
      .flatMap(_ => withDeadline(deadline, timeout)(part(control)))
      .map(complete => if complete then PartEnd.Complete else PartEnd.Incomplete)
      .recover:
        case _: ScanTimedOut | _: SweepTimedOut =>
          // As for a cut-off scan. Expected of a large backlog
          control.cancel()
          logger.info(s"A part of the requested sweep of $storeId was cut off after $deadline")
          PartEnd.CutOff
        case t: Throwable =>
          logger.warn(s"A part of the requested sweep of $storeId failed: $t")
          PartEnd.Failed

  /** The bootstrap pool's trees are also written by untracked marker and deletion writes, so a store of it sweeps every
    * node on its own schedule. A sweep that failed or timed out counts as needing another pass.
    */
  private def sweepTrees(storeId: StoreId): Future[Unit] =
    val policy = policyOf(storeId.poolId)
    val sweepControl = ScanControl()

    val needsAnotherPass = Future.unit
      .flatMap(_ => withDeadline(sweepDeadline, SweepTimedOut(storeId, sweepDeadline)):
        sweepStore(storeId, policy, sweepControl))
      .map(_.needsAnotherPass)
      .recover:
        case t: SweepTimedOut =>
          // As for a cut-off scan: it stops at its next node and the DeferralState is kept
          sweepControl.cancel()
          logger.warn(s"Repair sweep of $storeId failed: $t")
          true
        case t: Throwable =>
          logger.warn(s"Repair sweep of $storeId failed: $t")
          true

    needsAnotherPass.map: again =>
      synchronized:
        if sweepDue.contains(storeId) then
          sweepDue = sweepDue + (storeId -> ScanState.nextSweep(clock(), again, policy, rand))

object RepairService:

  /** How long a completed requested sweep counts. Under steady writes a store that has just moved can take over a
    * minute to be swept. The pool's other stores must still count then, or each is swept again first. No longer than
    * that needs: a network cut meanwhile goes unnoticed
    */
  val SweptFor: FiniteDuration = FiniteDuration(2, MINUTES)

  /** A store with an entry scan, a bootstrap tree sweep, or both due on this tick */
  private case class Due(storeId: StoreId, scan: Boolean, sweep: Boolean)

  /** schedulePeriodic fixes its period at construction and pool policies differ, so the tick is
    * a constant rather than a per-pool value. A pool whose floor is set below this is rounded up
    * to it; floors above it work exactly as configured, which is the direction that matters,
    * since the knob exists to slow repair down.
    */
  val TickPeriod: Duration = Duration(30, SECONDS)

  /** A sweep of a thousand stores through a concurrency cap of four is legitimately slow. A
    * stall report is an operator's cue that something is wrong, so it must not fire for merely
    * slow work.
    */
  val StallAfter: FiniteDuration = FiniteDuration(6, HOURS)

  /** Generous relative to a healthy scan -- which is milliseconds -- but bounded well under the
    * scanIntervalCap, so a store that times out repeatedly does not spend most of its cycle hung
    * holding one of the few concurrent scan slots. A deadline close to the cap would let a
    * handful of stores in an unreachable pool collapse host-wide scan throughput and eventually
    * trip StallAfter under exactly the conditions this service exists to tolerate. An interrupted
    * scan loses no completed work: every repaired entry is deleted as it goes, the store keeps its
    * DeferralState, and the next scan resumes at the first entry it had not handled (Lap). The
    * interrupted scan is cancelled (ScanControl) and starts no further entry.
    */
  val ScanDeadline: FiniteDuration = FiniteDuration(90, SECONDS)

  /** The sweep of a bootstrap store's tree nodes runs as its own step so the entry scan cannot starve it. A cut-off
    * sweep counts as needing another pass and the next one starts from the beginning. While the bootstrap pool is
    * unreadable each sweep ends at its first read that times out (RepairReads).
    */
  val SweepDeadline: FiniteDuration = FiniteDuration(90, SECONDS)

  /** Metadata reads are advisory -- the fallback is a cached or default policy, which is cheap
    * and correct -- so they get a far tighter bound than a scan. Long enough to ride out ordinary
    * latency, short enough that an unreadable pool costs the sweep seconds rather than stopping it.
    */
  val MetadataDeadline: FiniteDuration = FiniteDuration(15, SECONDS)

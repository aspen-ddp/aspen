package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.internal.transaction.UnackedCommitEntry
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.rebalancing.TransferSafety
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import scribe.Logging

import scala.concurrent.duration.{Duration, DurationInt, DurationLong, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Sweeps a host's stores on request, and answers whether a store is swept: whether a sweep that began at least
  * `SettleAfterPoolChange` after it was asked for has completed, within `MaxSweepAge` of its start and no more than
  * `SweptFor` ago. By then every update the store missed before the request has its mark, so the sweep has repaired it
  * (repair-process 4.6).
  *
  * A wrong yes can cost a pool its margin, a wrong no only time. So a request and a completed sweep hold only for the
  * instance of the store they were made for (`RepairTarget.loadedInstance`): one loaded since may have missed more.
  * Kept in memory only.
  *
  * Safe from any thread. `permits`, `target` and `work` are never called while holding this object's lock.
  *
  * @param clock monotonic milliseconds
  * @param permits each part of a sweep, and the scan at its request, holds one of these. A sweep gives its permit back
  *   between its parts, so one that never completes keeps no other waiting for good
  */
private[repair] final class RequestedSweeps(target: RepairTarget, backgroundTasks: BackgroundTaskManager,
                                            clock: () => Long, permits: RepairPermits, work: RequestedSweeps.Work)
                                           (using ec: ExecutionContext) extends Logging:

  import RequestedSweeps.*

  private var stopped = false
  /** At most one per store, and never one beside a completed sweep of the same instance */
  private var requests: Map[StoreId, Request] = Map()
  private var completed: Map[StoreId, Completed] = Map()

  /** Drops every request. Nothing new starts, and no store is swept */
  def cancel(): Unit = synchronized:
    stopped = true
    requests = Map()
    completed = Map()

  /** Whether the store is swept. If not, and the store is repairable here, a sweep of it is now on its way. Neither
    * blocks nor does I/O
    */
  def isSwept(storeId: StoreId): Boolean =
    repairableInstance(storeId) match
      case None =>
        synchronized:
          requests -= storeId
          completed -= storeId
        false
      case Some(instance) =>
        // Read after the instance: a store loaded in between has its misses from before that load, so before the request
        val now = clock()
        val (swept, begun) = synchronized:
          if stopped then
            (false, None)
          else if completed.get(storeId).exists(c => (c.instance eq instance) && c.countsAt(now)) then
            (true, None)
          else
            requests.get(storeId).filter(_.instance eq instance) match
              case Some(joined) =>
                joined.lastAsked = now
                (false, None)
              case None =>
                val request = Request(storeId, instance, now)
                completed -= storeId
                requests += storeId -> request
                (false, Some(request))
        begun.foreach(begin)
        swept

  /** Drops what is kept for stores that have left or been loaded again, and sweeps that no longer count */
  def forgetDeparted(): Unit =
    val now = clock()
    val (asked, done) = synchronized((requests.values.toList, completed.toList))
    asked.foreach(isCurrent)
    done.foreach: (storeId, sweep) =>
      if !sweep.countsAt(now) || !repairableInstance(storeId).exists(_ eq sweep.instance) then
        synchronized:
          if completed.get(storeId).exists(_ eq sweep) then completed -= storeId

  private[repair] def testingOnlyStores: Set[StoreId] = synchronized(requests.keySet ++ completed.keySet)

  private[repair] def testingOnlyMarkSwept(storeId: StoreId): Unit =
    repairableInstance(storeId).foreach: instance =>
      synchronized { completed += storeId -> Completed(instance, clock()) }

  private def repairableInstance(storeId: StoreId): Option[AnyRef] =
    if target.isRepairable(storeId) then target.loadedInstance(storeId) else None

  private def isServed(request: Request): Boolean = synchronized(requests.get(request.storeId).exists(_ eq request))

  private def drop(request: Request): Unit = synchronized:
    if isServed(request) then requests -= request.storeId

  /** Whether the request still stands. Drops it if its store has been loaded again or is not repairable */
  private def isCurrent(request: Request): Boolean =
    if !repairableInstance(request.storeId).exists(_ eq request.instance) then drop(request)
    isServed(request)

  /** Whether the request's next part may start: it still stands, and someone has asked about it lately. Drops it if
    * not. Not asked while a part is under way, which may still complete the sweep
    */
  private def isWanted(request: Request): Boolean =
    val current = isCurrent(request)
    val now = clock()
    // In one step with the check, so that an ask meanwhile either renews the request or starts another
    val abandoned = synchronized:
      val dropped = current && isServed(request) && now - request.lastAsked >= AbandonedAfter.toMillis
      if dropped then requests -= request.storeId
      dropped
    if abandoned then
      val left = request.sweep.progress.unrepaired.headOption
        .fold("")((tree, key) => s", with ${describe(tree, key)} unrepaired")
      logger.info(s"Gave up the requested sweep of ${request.storeId}$left: no one has asked about it for " +
                  s"${AbandonedAfter.toMinutes} minutes")
    current && !abandoned

  private def after(delay: FiniteDuration, request: Request)(f: Request => Unit): Unit =
    backgroundTasks.schedule(delay)(orLater(request)(f))

  /** Runs `f`, and if it throws, runs it again later: nothing else would go on with the request */
  private def orLater(request: Request)(f: Request => Unit): Unit =
    try
      f(request)
    catch
      case NonFatal(err) =>
        logger.error(s"Requested sweep of ${request.storeId} failed, trying again: $err", err)
        after(RetryDelay, request)(f)

  /** The permit is given back whatever comes of `f` */
  private def withPermit[T](f: => Future[T]): Future[T] =
    permits.acquire(suspect = false).flatMap: permit =>
      Future.delegate(f).andThen(_ => permit.release())

  private def begin(request: Request): Unit =
    logger.info(s"Store ${request.storeId} is to be swept in ${SettleTime.toSeconds} s")
    after(SettleTime, request)(proceed)
    after(SettleTime + WarnEvery, request)(warn)
    // Works off the backlog meanwhile. Too late for that, it would only keep the sweep waiting
    withPermit:
      if isCurrent(request) && clock() < request.sweepFrom then
        work.ifIdle(request.storeId)(work.scan(request.storeId)).getOrElse(Future.unit)
      else
        Future.unit

  /** Starts the sweep's next part, or its first once its time has come */
  private def proceed(request: Request): Unit =
    if isWanted(request) then
      // The timer alone does not prove that the time has passed
      val early = request.sweepFrom - clock()
      if early > 0 then
        after(early.millis, request)(proceed)
      else
        request.waitsFor = ItsTurn
        // Asked again once the permit has come: a queued request for one cannot be withdrawn
        withPermit(if isWanted(request) then turn(request) else Future.successful(None))
          .onComplete(goOn(request, _))

  private def goOn(request: Request, next: Try[Option[FiniteDuration]]): Unit = next match
    case Success(None) => ()
    case Success(Some(Duration.Zero)) => orLater(request)(proceed)
    case Success(Some(delay)) => after(delay, request)(proceed)
    case Failure(err) =>
      logger.warn(s"Requested sweep of ${request.storeId} failed, trying again: $err")
      after(RetryDelay, request)(proceed)

  /** One part of the sweep, if it can run now.
    *
    * @return when the next is to follow. None if none is: the sweep is complete, or the request dropped
    */
  private def turn(request: Request): Future[Option[FiniteDuration]] =
    val storeId = request.storeId

    def notNow(what: String): Future[Option[FiniteDuration]] =
      request.waitsFor = what
      Future.successful(Some(RetryDelay))

    if target.awaitsGrowthScan(storeId) then
      // It has yet to write marks of what the rebuilt store may lack
      notNow("its inherited-growth scan")
    else
      work.ifIdle(storeId):
        val sweep = request.sweep
        if sweep.began.isEmpty then sweep.began = Some(clock())
        if sweep.treesSwept then entries(request, sweep) else treeNodes(request, sweep)
      .getOrElse(notNow("a scan of it to end"))

  private def treeNodes(request: Request, sweep: Sweep): Future[Option[FiniteDuration]] =
    request.waitsFor = "a clean sweep of its bootstrap tree nodes"
    work.sweepTreeNodes(request.storeId).flatMap:
      case PartEnd.Complete =>
        sweep.treesSwept = true
        Future.successful(Some(Duration.Zero))
      case _ => unlessMoved(request)(RetryDelay)

  private def entries(request: Request, sweep: Sweep): Future[Option[FiniteDuration]] =
    request.waitsFor = "the sweep of its entries"
    work.sweepEntries(request.storeId, sweep.progress).flatMap:
      case PartEnd.Complete => Future.successful(complete(request, sweep))
      case PartEnd.CutOff => Future.successful(Some(Duration.Zero))
      case PartEnd.Failed => Future.successful(Some(RetryDelay))
      case PartEnd.Incomplete =>
        unlessMoved(request):
          if RepairTree.values.forall(sweep.progress.isFinished) then EntryRetryDelay else RetryDelay

  /** `delay`, or None, with the request dropped, if the store's pool records it elsewhere */
  private def unlessMoved(request: Request)(delay: FiniteDuration): Future[Option[FiniteDuration]] =
    work.ownedHere(request.storeId).map: owned =>
      if owned then
        Some(delay)
      else
        drop(request)
        None

  /** The sweep has completed. It counts unless it took too long. Then the request needs another, at once: its
    * wait is over
    *
    * @return as for `turn`
    */
  private def complete(request: Request, sweep: Sweep): Option[FiniteDuration] =
    // Both asked after the work: a store loaded again meanwhile is not the one it was done for
    val current = isCurrent(request)
    val now = clock()
    val took = now - sweep.began.getOrElse(now)
    if !current then
      None
    else if took > MaxSweepAge.toMillis then
      logger.info(s"The requested sweep of ${request.storeId} took ${took / 1000} s, too long to count. It is swept " +
                  "again")
      request.sweep = Sweep(request.storeId)
      Some(Duration.Zero)
    else
      val recorded = synchronized:
        val served = isServed(request)
        if served then
          requests -= request.storeId
          completed += request.storeId -> Completed(request.instance, now)
        served
      if recorded then
        logger.info(s"Store ${request.storeId} is swept, ${(now - request.at) / 1000} s after it was asked for")
      None

  private def warn(request: Request): Unit =
    if isCurrent(request) then
      val unrepaired = request.sweep.progress.unrepaired
      val examples = unrepaired.iterator.take(MaxNamed).map(describe).mkString(", ")
      val left = if unrepaired.isEmpty then "" else s". Entries not repaired: ${unrepaired.size}, among them $examples"
      logger.warn(s"Store ${request.storeId} is not swept yet, ${(clock() - request.at) / 1000} s after it was asked " +
                  s"for, which holds up transfers of its pool. It waits for ${request.waitsFor}$left")
      after(WarnEvery, request)(warn)

private[repair] object RequestedSweeps:

  /** How a part of a sweep ended */
  enum PartEnd:
    /** Its sweep has nothing left to do */
    case Complete
    case Incomplete
    /** At its deadline, and its control is cancelled */
    case CutOff
    case Failed

  /** What the sweeps have RepairService do. No future of `scan`, `sweepEntries` or `sweepTreeNodes` fails */
  trait Work:
    /** Runs `f` unless a scan or sweep of the store is under way. None is started before `f` has ended */
    def ifIdle[T](storeId: StoreId)(f: => Future[T]): Option[Future[T]]
    /** An ordinary scan, which leaves the pacing of the periodic ones alone */
    def scan(storeId: StoreId): Future[Unit]
    def sweepEntries(storeId: StoreId, progress: SweepProgress): Future[PartEnd]
    /** Sweeps all of a bootstrap store's copies of its pool's tree nodes. Complete if each is known to be current */
    def sweepTreeNodes(storeId: StoreId): Future[PartEnd]
    /** Whether the store's pool records it on this host and device */
    def ownedHere(storeId: StoreId): Future[Boolean]

  /** How long a sweep waits after its request: until every earlier miss of the store has its mark */
  private val SettleTime: FiniteDuration = TransferSafety.SettleAfterPoolChange

  /** A request that no one has asked about for this long is dropped. Whoever wants the answer asks every few seconds */
  val AbandonedAfter: FiniteDuration = 5.minutes

  /** A sweep that completes later than this after its first part began does not count. It says nothing of what the store
    * missed behind its walk, and the store may have been cut off meanwhile without being loaded again
    */
  val MaxSweepAge: FiniteDuration = 2.minutes

  /** Until the next part, when only entries already found are left to repair */
  private val EntryRetryDelay: FiniteDuration = 1.second

  /** Until the next part, when the last failed, stopped short or could not start */
  private val RetryDelay: FiniteDuration = 5.seconds

  private val WarnEvery: FiniteDuration = 1.minute

  private val ItsTurn = "its turn among the host's requested sweeps"

  /** How many unrepaired entries a warning names */
  private val MaxNamed = 3

  /** @param instance the store as it was loaded when asked about
    * @param at when that was, by the monotonic clock, in milliseconds
    */
  private final class Request(val storeId: StoreId, val instance: AnyRef, val at: Long):
    /** When it was last asked about. Under the lock of RequestedSweeps */
    var lastAsked: Long = at
    val sweepFrom: Long = at + SettleTime.toMillis
    /** The one under way. Another follows only one that took too long */
    @volatile var sweep: Sweep = Sweep(storeId)
    /** For the log */
    @volatile var waitsFor: String = ItsTurn

  private final class Sweep(storeId: StoreId):
    /** When its first part began, by the monotonic clock, in milliseconds */
    @volatile var began: Option[Long] = None
    /** Its own, as an abandoned sweep's work may still end */
    val progress: SweepProgress = SweepProgress()
    /** Writes to the bootstrap pool's own trees leave no entries, so its stores must sweep the nodes too. They go
      * first, as the walk of the entries reads those trees
      */
    @volatile var treesSwept: Boolean = storeId.poolId != PoolId.BootstrapPoolId

  private final class Completed(val instance: AnyRef, at: Long):
    def countsAt(now: Long): Boolean = now - at <= RepairService.SweptFor.toMillis

  private def describe(tree: RepairTree, key: Key): String =
    Try:
      tree match
        case RepairTree.Error => s"the ErrorTree entry of ${StoreRepairer.decodeObjectId(key)}"
        case RepairTree.Unacked => s"the UnackedCommits entry of ${UnackedCommitEntry.decodeTransactionId(key)}"
    .getOrElse(s"the $tree entry $key")

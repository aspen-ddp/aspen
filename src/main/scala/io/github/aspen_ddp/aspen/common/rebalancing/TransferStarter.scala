package io.github.aspen_ddp.aspen.common.rebalancing

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, StoragePool}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Deadline, DurationInt, FiniteDuration}
import scala.util.Random
import scala.util.control.NonFatal

/** Outcome of `TransferStarter.start`. */
enum StartResult:
  /** The admission rule failed on fresh state, or it could not be read which stores of the pool are
   *  catching up; nothing was started. */
  case Rejected
  /** Only the stores in `behind`, which may still be catching up on the updates they missed
   *  (TransferSafety, CATCHING UP), stand in the way; nothing was started. The check has asked for
   *  their repair, so this often clears within a minute if it is repeated every few seconds. Until
   *  it does, only the stores in `behind` can be admitted. Every other store of the pool would be
   *  refused too: its own check also counts `behind` as offline, and perhaps the store refused here
   *  as well, which `behind` leaves out. */
  case CatchingUp(behind: Set[StoreId])
  /** The destination lacks room for the store beside what it is already receiving; nothing was
   *  started. Unlike `Rejected` this will not clear on its own soon, so the caller should pick
   *  another destination. */
  case NoRoom
  /** The transfer was started and the pool is still at or above the floor. Also returned when the
   *  pool was found below the floor but the rollback found nothing to undo, because the transfer
   *  had already been aborted or completed by someone else. */
  case Started
  /** The transfer was started, the pool was then found below the floor (a competing initiator
   *  started another transfer in the same pool), and the transfer was aborted again. The caller
   *  must back off before retrying. */
  case RolledBack

/** The single way every initiator (rebalance, migration) starts a store transfer. */
object TransferStarter:

  /** Start moving `storeId` to `destination`, subject to `TransferSafety`.
   *
   *  KNOWN RACE -- READ BEFORE CALLING. The admission check and the start are NOT atomic:
   *  `transferStore` revision-checks only the source and destination device objects, not the other
   *  stores of the pool, so two initiators can both pass `TransferSafety.isSafe` against the same
   *  state and together take the pool below the floor. This method is therefore best-effort at the
   *  instant of the start. It contains the race as follows:
   *
   *    1. Read the pool's state and check `isSafe` against it and the current `offlineHosts()`. If
   *       that holds, ask the hosts of the pool's other stores which are catching up
   *       (`catchingUp`), re-read the pool's state immediately before the start, and check `isSafe`
   *       with those counted as offline, and those that moved since they were asked about. Fails ->
   *       `CatchingUp` if only those stand in the way, else `Rejected`, also when it cannot be read
   *       which stores are catching up; nothing started. A failure of either read of the pool's
   *       state is returned as a failed future, also with nothing started. Then check that the
   *       store fits on the destination beside the stores it is already committed to receive
   *       (`StorageDeviceSetState.availableSpace`). Fails -> `NoRoom`, nothing started. The fit
   *       check races competing starts the same way admission does, but it is not verified
   *       afterwards: an overcommitted destination fails a transfer, it does not lose data.
   *    2. `transferStore`.
   *    3. Re-read the pool's state after it commits. If `TransferSafety.isBelowFloor` (the same
   *       clamped floor as admission, never the raw write threshold), abort the transfer just
   *       started with `abortStoreTransfer` -> `RolledBack`. Otherwise -> `Started`.
   *
   *  The pool is therefore below the floor only for the brief window between a competing start
   *  and its rollback. Callers MUST back off (see `TransferBackoff`) on `RolledBack`; retrying
   *  immediately can keep two initiators rolling each other back.
   *
   *  A failure of `transferStore` or of the rollback's `abortStoreTransfer` is returned as a failed
   *  future; callers decide how to retry. The failure is AMBIGUOUS: it does not say whether the
   *  transfer was started. A failed `transferStore` leaves nothing started, but a failed rollback
   *  leaves the transfer started and the pool possibly below the floor. Callers must not assume
   *  either; they should back off and re-read the transfer's real state (as the rebalance and
   *  migration polls' classify does) before acting again.
   */
  def start(client: AspenClient,
            storeId: StoreId,
            destination: StorageDeviceId): Future[StartResult] =
    start(client, storeId, destination, None, () => Future.unit)

  /** `start` for MigratePoolToSetDurableTask: the transfer starts only if `migration` is still the one the pool records
   *  (`AspenClient.startTransfer`). Otherwise it fails with `StoragePoolState.MigrationChanged`, having started
   *  nothing. */
  private[aspen] def startForMigration(client: AspenClient,
                                       storeId: StoreId,
                                       destination: StorageDeviceId,
                                       migration: StoragePoolState.Migration): Future[StartResult] =
    start(client, storeId, destination, Some(migration), () => Future.unit)

  /** `start` with a hook run between the admission check and `transferStore`, so tests can
   *  reproduce the race deterministically. */
  private[rebalancing] def start(client: AspenClient,
                                 storeId: StoreId,
                                 destination: StorageDeviceId,
                                 beforeTransfer: () => Future[Unit]): Future[StartResult] =
    start(client, storeId, destination, None, beforeTransfer)

  private[rebalancing] def start(client: AspenClient,
                                 storeId: StoreId,
                                 destination: StorageDeviceId,
                                 requiredMigration: Option[StoragePoolState.Migration],
                                 beforeTransfer: () => Future[Unit]): Future[StartResult] =
    given ExecutionContext = client.clientContext

    def readState(): Future[State.PlanningState] =
      State.getStateForPoolMigration(client, storeId.poolId, destination)

    def verify(): Future[StartResult] =
      readState().flatMap: after =>
        if TransferSafety.isBelowFloor(after, client.offlineHosts(), storeId.poolId) then
          client.abortStoreTransfer(storeId).map:
            case true => StartResult.RolledBack
            // Someone else aborted or completed the transfer first, so there is no rollback of
            // ours to back off from. The caller's next classify reads the true state.
            case false => StartResult.Started
        else
          Future.successful(StartResult.Started)

    // The floor is checked first, without the catching-up stores, so a transfer it rules out asks nobody and starts
    // no sweeps: a polling task meets that case on most passes
    def safeWith(before: State.PlanningState, behind: Set[StoreId]): Boolean =
      before.devices.values.find(_.stores.contains(storeId)).map(_.deviceId).exists: src =>
        TransferSafety.isSafe(before, client.offlineHosts(), Plan.Transfer(storeId, src, destination), behind)

    val admission =
      readState().flatMap: before =>
        if !safeWith(before, Set()) then
          Future.successful((before, Some(StartResult.Rejected)))
        else
          askOthers(client, storeId).flatMap:
            case None => Future.successful((before, Some(StartResult.Rejected)))
            case Some(answers) =>
              // The answers can take seconds, in which another transfer may have started, or even landed: then its
              // store misses what committed meanwhile, whatever its old host said of it. The placements are read after
              // the state, so none that landed by the time of that state is overlooked
              for
                current <- readState()
                poolPtr <- client.getStoragePoolPointer(storeId.poolId)
                kvos <- client.read(poolPtr, "transfer admission")
              yield
                val behind = answers.behind ++ answers.movedSince(placements(storeId.poolId, kvos))
                if safeWith(current, behind) then
                  (current, None)
                else if safeWith(current, Set()) then
                  (current, Some(StartResult.CatchingUp(behind)))
                else
                  (current, Some(StartResult.Rejected))

    admission.flatMap:
      case (_, Some(refusal)) =>
        Future.successful(refusal)
      case (before, None) =>
        // The store's own size is unknown only if its pool records none, in which case nothing
        // can be checked. Planning makes the same 0-byte assumption.
        val size = before.pools.get(storeId.poolId).flatMap(_.stores.get(storeId)).fold(0L)(_.currentSize)
        for
          dst <- client.getStorageDeviceState(destination)
          free <- StorageDeviceSetState.availableSpace(client, dst, excluding = Set(storeId))
          result <-
            if size > free then
              Future.successful(StartResult.NoRoom)
            else
              for
                _ <- beforeTransfer()
                _ <- client.startTransfer(storeId, destination, requiredMigration)
                result <- verify()
              yield result
        yield result

  /** `start`, repeated every `recheck` while it is refused with `CatchingUp`: the first ask for a sweep of the pool's
   *  other stores normally finds none done, and starts them. `onWait` runs once, at the first such refusal. Any other
   *  result is returned at once. One `limit` after the first refusal it gives up and returns the last one. */
  def startWhenSwept(client: AspenClient,
                     storeId: StoreId,
                     destination: StorageDeviceId,
                     recheck: FiniteDuration = 5.seconds,
                     limit: FiniteDuration = 2.minutes,
                     onWait: () => Unit = () => ()): Future[StartResult] =
    given ExecutionContext = client.clientContext

    def again(deadline: Deadline): Future[StartResult] =
      client.after(recheck).flatMap(_ => start(client, storeId, destination)).flatMap:
        case StartResult.CatchingUp(_) if deadline.hasTimeLeft() => again(deadline)
        case result => Future.successful(result)

    start(client, storeId, destination).flatMap:
      case StartResult.CatchingUp(_) =>
        onWait()
        again(limit.fromNow)
      case result => Future.successful(result)

  /** How long `catchingUp` waits before it gives up reading the pool's state (and the bootstrap pool's trees) */
  val CatchingUpReadTimeout: FiniteDuration = 30.seconds

  /** Where a pool's state places a store. The repoint key's revision tells apart two stays on one device: every landing
   *  of a transfer writes that key. A store that was away without a transfer (its host restarted or cut off) after its
   *  host answered is not noticed. That is left: a yes counts for a while anyway, and such an absence can as well begin
   *  right after the start. */
  private case class Placement(entry: Option[StoragePoolState.StoreEntry], repoint: Option[ObjectRevision])

  private def placements(poolId: PoolId, kvos: KeyValueObjectState): Map[StoreId, Placement] =
    val pool = StoragePoolState(kvos)
    (0 until pool.ida.width).map: i =>
      StoreId(poolId, i.toByte) -> Placement(pool.stores.lift(i),
        kvos.contents.get(StoragePoolState.getStoreRepointKey(i.toByte)).map(_.revision))
    .toMap

  /** @param behind the stores that `catchingUp` describes
   *  @param asked every store asked about, and where it was then */
  private case class Answers(behind: Set[StoreId], asked: Map[StoreId, Placement]):
    def movedSince(current: Map[StoreId, Placement]): Set[StoreId] =
      asked.collect { case (sid, placement) if !current.get(sid).contains(placement) => sid }.toSet

  /** The other stores of `storeId`'s pool that may still be missing updates (TransferSafety, CATCHING UP): those whose
   *  host does not say that they are swept. All hosts are asked at once, so a silent one costs one timeout. One known
   *  to be offline is not asked, as each start of a pass would wait for that timeout. In the bootstrap pool also those
   *  that came online on a new device within `TransferSafety.SettleAfterPoolChange` (the pool's repoint key for them),
   *  and those with entries in its ErrorTree or UnackedCommits tree. None when the pool cannot be read, or not within
   *  `CatchingUpReadTimeout`: a read that cannot finish is itself a sign that the pool is degraded. */
  private[rebalancing] def catchingUp(client: AspenClient, storeId: StoreId): Future[Option[Set[StoreId]]] =
    askOthers(client, storeId).map(_.map(_.behind))(using client.clientContext)

  /** `catchingUp`, with the placements its answers are about */
  private def askOthers(client: AspenClient, storeId: StoreId): Future[Option[Answers]] =
    given ExecutionContext = client.clientContext
    val poolId = storeId.poolId

    val offline = client.offlineHosts()

    // A pool state that names no host for the store leaves nobody to ask
    def isSwept(other: StoreId, placement: Placement): Future[Boolean] =
      placement.entry match
        case Some(entry) if !offline.contains(entry.hostId) => client.isStoreSwept(entry.hostId, other)
        case _ => Future.successful(false)

    // Both trees' keys start with the store's pool index (StoreRepairer.scan), so the first key at
    // or above that index says whether the store has an entry
    def hasEntry(tree: TieredKeyValueList, poolIndex: Byte): Future[Boolean] =
      var first: Option[Key] = None
      tree.foreachFrom(Key(Array[Byte](poolIndex)), (_, key, _) =>
        if first.isEmpty then first = Some(key)
        Future.unit,
        stopWhen = () => first.nonEmpty)
      .map(_ => first.exists(k => k.bytes.nonEmpty && k.bytes(0) == poolIndex))

    // The bootstrap pool's own check, beside the sweep
    def isSettled(kvos: KeyValueObjectState, bootstrapPool: StoragePool, other: StoreId): Future[Boolean] =
      val now = HLCTimestamp.now
      val repointed = kvos.contents.get(StoragePoolState.getStoreRepointKey(other.poolIndex))
        .exists(vs => now - vs.timestamp < TransferSafety.SettleAfterPoolChange)
      if repointed then
        Future.successful(false)
      else
        hasEntry(bootstrapPool.errorTree, other.poolIndex)
          .zip(hasEntry(bootstrapPool.unackedCommitsTree, other.poolIndex)).map((e, u) => !e && !u)

    val check =
      for
        poolPtr <- client.getStoragePoolPointer(poolId)
        kvos <- client.read(poolPtr, "transfer admission")
        asked = placements(poolId, kvos) - storeId
        bootstrapPool <- if poolId == PoolId.BootstrapPoolId then client.getStoragePool(poolId).map(Some(_))
                         else Future.successful(None)
        behind <- Future.sequence(asked.toList.map: (other, placement) =>
                    val settled = bootstrapPool.fold(Future.successful(true))(isSettled(kvos, _, other))
                    isSwept(other, placement).zip(settled).map((a, b) => Option.unless(a && b)(other)))
      yield Some(Answers(behind.flatten.toSet, asked))

    val readable = check.recover:
      case NonFatal(err) =>
        scribe.warn(s"Which stores of pool ${poolId.uuid} are catching up could not be read: $err")
        None

    Future.firstCompletedOf(List(readable, client.after(CatchingUpReadTimeout).map(_ => None)))

/** Per-store exponential backoff for starts that were `RolledBack` (or otherwise failed).
 *
 *  In-memory and pure apart from the injected clock. The tasks that use it are poll-driven, so
 *  `ready` is consulted on each poll rather than scheduling a timer. After the n-th consecutive
 *  `failed`, the store is not ready for `min(base * 2^(n-1), max)`, shortened by a random fraction
 *  of up to `jitter`; `succeeded` forgets it.
 *
 *  @param now current time in milliseconds
 */
class TransferBackoff(now: () => Long,
                      base: FiniteDuration,
                      max: FiniteDuration,
                      rng: Random = new Random(),
                      jitter: Double = 0.0):
  require(jitter >= 0.0 && jitter <= 1.0, s"jitter must be within [0, 1], got $jitter")

  private case class Entry(failures: Int, readyAt: Long)

  private var entries: Map[StoreId, Entry] = Map.empty

  def ready(storeId: StoreId): Boolean = synchronized:
    entries.get(storeId).forall(e => now() >= e.readyAt)

  def failed(storeId: StoreId): Unit = synchronized:
    val failures = entries.get(storeId).map(_.failures).getOrElse(0) + 1
    entries += storeId -> Entry(failures, now() + delayMillis(failures))

  def succeeded(storeId: StoreId): Unit = synchronized:
    entries -= storeId

  private def delayMillis(failures: Int): Long =
    val maxMs = max.toMillis
    // Cap the shift so the doubling cannot overflow; anything that large is clamped to max anyway.
    val shift = math.min(failures - 1, 30)
    val delay = math.min(base.toMillis << shift, maxMs)
    // Shortened by up to `jitter` of itself, never lengthened, so max stays a hard bound. Without
    // it, initiators that collided are ready again at the same instant and collide again.
    delay - (delay * jitter * rng.nextDouble()).toLong

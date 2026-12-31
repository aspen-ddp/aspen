package io.github.aspen_ddp.aspen.common.metadata.management

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetState, StorageDeviceState, StoragePoolGroupId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.rebalancing.{StartResult, State, TransferBackoff, TransferStarter}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager.{NoTask, ScheduledTask}
import io.github.aspen_ddp.aspen.common.util.{boundedSingleFlight, byte2long, byte2uuid, runBoundedParallel, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskMessageReceiver, DurableTaskPointer, TaskExecutor, TaskStopped}
import scribe.Logging

import java.util.UUID
import scala.concurrent.duration.{Duration, FiniteDuration, MINUTES, SECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Random, Success}

object MigratePoolToSetDurableTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("3c6e9a14-8b7d-4f02-a5e1-9d0b2c48f736")

  /** The task's only state: the pool being migrated. Below DurableTask.ReservedFromKeyId and
   *  distinct from SimpleTaskExecutor.TaskTypeKey, which is where prepareSystemDurableTask
   *  writes the type UUID. The target set is not stored here -- it is re-read from pool state
   *  every pass, which is what makes retargeting free. */
  private[aspen] val PoolIdKey: Key = Key(Array[Byte](0))

  val DefaultPollPeriod: Duration = Duration(2, MINUTES)

  /** Overridable poll period (test seam; mirrors RebalancingDurableService.pollPeriod). */
  @volatile var pollPeriod: Duration = DefaultPollPeriod

  /** Backoff for starts that were RolledBack or failed (see TransferBackoff). Same values as
   *  SetRebalanceDurableTask. */
  val StartBackoffBase: FiniteDuration = Duration(1, SECONDS)
  val StartBackoffMax: FiniteDuration = Duration(2, MINUTES)
  val StartBackoffJitter: Double = 0.25

  /** The recorded migration changed under us (retargeted, or already completed by another
   *  instance), or a store of the pool moved or is moving. Not an error: the completion write is simply skipped. */
  class MigrationSuperseded(poolId: PoolId)
      extends Throwable(s"migration of pool ${poolId.uuid} was retargeted or already completed, or its stores moved")

  /** The pool's stores that `device` lists as in transfer, in or out */
  private def inTransfer(device: StorageDeviceState, poolId: PoolId): Set[StoreId] =
    device.stores.collect:
      case (sid, entry) if sid.poolId == poolId &&
          (entry.status == StorageDeviceState.StoreStatus.TransferringIn ||
           entry.status == StorageDeviceState.StoreStatus.TransferringOut) => sid
    .toSet

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val poolId = PoolId(byte2uuid(state(PoolIdKey).value.bytes))
    new MigratePoolToSetDurableTask(pointer, client, poolId, pollPeriod)

  /** Stage enrollment of a migration task for `poolId` inside the caller's transaction, which must also record `taskId`
   *  in the pool's migration. */
  def prepareSystemTask(client: AspenClient, poolId: PoolId, taskId: UUID)(using tx: Transaction): Future[Unit] =
    client.prepareSystemDurableTask(typeUUID, Map(PoolIdKey -> uuid2byte(poolId.uuid)), taskId = Some(taskId))


/** Drives one pool's migration onto its target StorageDeviceSet. Several of the pool's store
 *  transfers may be in flight at once, as many as `TransferSafety` admits; each pass tries every
 *  store that is neither migrated nor already transferring, and anything not admitted now is
 *  revisited on the next poll. It does not wait for the poll in two cases: the host that receives a
 *  store sends it a message once the store has landed, and while only stores that are catching up
 *  hold back the next start, it looks again every `recheckPeriod`.
 *
 *  Progress needs no record of its own. Host rewrites `poolState.stores(poolIndex)` to
 *  the new (host, device) in the same transaction that completes a transfer, so a store is
 *  migrated iff its device is a member of the target set. Crash recovery is therefore free: a
 *  fresh instance re-reads the pool and picks up exactly where the last one left off. The
 *  migration is complete once every store is migrated and none is in transfer.
 *
 *  The task holds only the pool id; the target set is re-read every pass, so a retarget is
 *  picked up on the next tick with no task-side change at all.
 *
 *  Instances can overlap, and a paused one can resume with outdated reads, but none leaves a store off the final set
 *  with the migration Complete. Each start of a transfer and each completion checks what it relies on in its own
 *  transaction, so they behave as if they ran one after the other:
 *   - A start guards the pool's `ConfigKey` at a revision that records the migration its pass read, in progress
 *     (`AspenClient.startTransfer`). A retarget and a completion both write that key. So a start that comes after
 *     either is refused, and starts nothing.
 *   - A completion guards the state of every device the pool names, at revisions that show none of the pool's stores
 *     in transfer (`markComplete`). A start writes the state of the store's source, which is such a device. So a
 *     completion that comes after a start is refused, until the transfer has landed or was aborted. One that landed
 *     has changed the pool's `stores`, and the store is moved again if it is outside the target set.
 */
class MigratePoolToSetDurableTask(
    val taskPointer: DurableTaskPointer,
    client: AspenClient,
    poolId: PoolId,
    pollPeriod: Duration,
    rng: Random = new Random(),  // Destination-selection randomness; a test seam.
    recheckPeriod: Duration = TaskRecheck.DefaultPeriod
) extends DurableTask with DurableTaskMessageReceiver with Logging:

  import MigratePoolToSetDurableTask.{MigrationSuperseded, inTransfer}

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()
  def completed: Future[Option[AnyRef]] = promise.future

  private var pollTask: ScheduledTask = NoTask

  // In memory only, which is fine for a crash-only task: a restarted instance merely retries a
  // little sooner.
  private val backoff = new TransferBackoff(() => System.currentTimeMillis(),
    MigratePoolToSetDurableTask.StartBackoffBase, MigratePoolToSetDurableTask.StartBackoffMax, new Random(), MigratePoolToSetDurableTask.StartBackoffJitter)

  private val passes = new java.util.concurrent.atomic.AtomicInteger(0)

  private def countedPass(): Future[Unit] =
    processNext().andThen(_ => passes.incrementAndGet())

  /** Testing hook: how many polling passes have finished, for waiting on "N more passes ran"
   *  instead of sleeping. */
  private[management] def testingOnlyCompletedPasses: Int = passes.get

  /** Testing hook: whether the store's start backoff has elapsed. */
  private[management] def testingOnlyBackoffReady(storeId: StoreId): Boolean = backoff.ready(storeId)

  /** Single-flight guard: a tick arriving while a pass is still running is dropped
   *  (TODO.txt's "protect against pileups", on the async-body side; the cancel-then-schedule
   *  in scheduleRecheck covers the timer side).
   *
   *  A failed Future or a synchronous throw out of processNext releases the guard rather than
   *  wedging it, so neither is a correctness hazard here any more -- but both still cost a poll
   *  period of progress, so processNext should continue to handle its own errors. The remaining
   *  wedge mode is a Future that never completes: the guard reports it (see the pool id in the
   *  name) but cannot break it, because it cannot distinguish it from a slow pass. */
  private val guardedRun: () => Unit =
    boundedSingleFlight(s"migrate-pool-task ${poolId.uuid}")(countedPass())

  /** Every invocation, including one the guard drops, arms the next tick first. Arming at the
   *  end of a pass instead loses the wakeup whenever a tick fires between that arming and the
   *  guard's release: the tick is dropped and nothing is left to re-arm, so the task stalls
   *  for good. */
  private def run(): Unit =
    scheduleRecheck()
    guardedRun()

  // Begin driving immediately.
  run()

  /** A store of the pool has landed on its new device: messages to this task mean nothing else, and are empty. Whether
   *  or not this pass is dropped, another follows soon */
  override def receiveMessage(content: Array[Byte]): Unit =
    recheckSoon()
    guardedRun()

  override protected def onStop(): Unit = synchronized:
    pollTask.cancel()
    if !promise.isCompleted then promise.failure(new TaskStopped)

  private def scheduleRecheck(period: Duration = pollPeriod): Unit = synchronized:
    if !isStopped && !promise.isCompleted then
      pollTask.cancel()
      pollTask = client.backgroundTaskManager.schedule(period):
        run()

  /** Brings the next tick forward */
  private def recheckSoon(): Unit = scheduleRecheck(TaskRecheck.soon(recheckPeriod, pollPeriod))

  private def finishOk(): Unit = synchronized:
    if !promise.isCompleted then
      pollTask.cancel()
      promise.success(None)

  private def processNext(): Future[Unit] =
    if isStopped then
      synchronized { if !promise.isCompleted then promise.failure(new TaskStopped) }
      Future.unit
    else
      // try/catch as well as recover so a synchronous throw out of driveMigration reaches the
      // same handler as an async one. The single-flight guard releases either way.
      val pass =
        try driveMigration()
        catch
          case err: Throwable => Future.failed(err)

      // transformWith to a constant Future.unit rather than recover: a `recover` body that
      // itself threw (logger.warn) would fail the
      // returned future, and a failed future here is reported as a task failure by the guard
      // even though the pass was handled. Nothing below can throw or fail.
      pass.transformWith: outcome =>
        try
          outcome match
            case Failure(err) =>
              logger.warn(s"Pool migration ${poolId.uuid}: transient error, will retry: $err")

            case Success(_) => ()
        catch
          case _: Throwable => () // nothing left to report with; the next tick is the recovery

        Future.unit

  /** Tells the task that updates the pool group, if one runs, that it can go on to its next pool */
  private def messagePoolGroupTask(groupId: StoragePoolGroupId): Unit =
    client.getStoragePoolGroupState(groupId).onComplete:
      case Success(group) => group.updateTask.foreach(client.sendSystemTaskMessage(_, Array()))
      case Failure(err) =>
        logger.debug(s"Pool migration ${poolId.uuid}: pool group ${groupId.uuid} not told of its end: $err")

  private def driveMigration(): Future[Unit] =
    for
      poolPtr <- client.getStoragePoolPointer(poolId)
      poolKvos <- client.read(poolPtr, "pool migration")
      poolState = StoragePoolState(poolKvos)
      result <- poolState.migration match
        // Nothing to do, and a re-dispatched task after completion is a no-op.
        case None =>
          Future.successful(finishOk())

        case Some(m) if m.status == StoragePoolState.MigrationStatus.Complete =>
          Future.successful(finishOk())

        case Some(m) =>
          for
            targetSet <- client.getStorageDeviceSetState(m.targetSet)
            members <- targetSet.collectMemberDevices(client)
            r <- step(poolPtr, poolKvos, poolState, m, targetSet, members)
          yield r
    yield result

  private def step(poolPtr: KeyValueObjectPointer,
                   poolKvos: KeyValueObjectState,
                   poolState: StoragePoolState,
                   migration: StoragePoolState.Migration,
                   targetSet: StorageDeviceSetState,
                   targetMembers: Set[StorageDeviceId]): Future[Unit] =

    val remaining: List[Byte] = poolState.stores.indices
      .filterNot(i => targetMembers.contains(poolState.stores(i).storageDeviceId))
      .map(_.toByte)
      .toList

    val storeDevices = poolState.stores.map(_.storageDeviceId).distinct.toSeq
    runBoundedParallel(storeDevices, State.DefaultMaxConcurrentReads)(client.getStorageDeviceState)
      .flatMap: deviceStates =>
        // Stores whose transfer is already in flight are waited for, not restarted. The pool's
        // device of record stays the source until the transfer completes, so TransferringOut
        // there is the signal; TransferringIn is checked too in case a device serves as both.
        val inFlight: Set[StoreId] = deviceStates.iterator.flatMap(inTransfer(_, poolId)).toSet

        // Destinations of this pool's in-flight transfers: the TransferringOut entry on the
        // device of record names it. They are soft-excluded from selection along with the
        // devices of record, so concurrent transfers do not pile replicas onto one device.
        val inFlightDestinations: Set[StorageDeviceId] = deviceStates.iterator.flatMap: ds =>
          ds.stores.collect:
            case (sid, StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringOut,
                                                     Some(dst), _, _)) if sid.poolId == poolId => dst
        .toSet

        // A store in transfer still counts as on its source, so after a retarget back to the source's set it looks
        // migrated but will land outside it. The migration is complete only once nothing is in flight; a store that
        // lands outside the target set is then moved back by a later pass.
        if remaining.isEmpty && inFlight.isEmpty then
          markComplete(poolPtr, poolState, migration)
        else if remaining.isEmpty then
          Future.unit
        else
          val candidates = remaining.filter: i =>
            val sid = StoreId(poolId, i)
            !inFlight.contains(sid) && backoff.ready(sid)

          tryStores(poolKvos, poolState, migration, targetSet, inFlightDestinations, candidates)

  /** Try to start a transfer for every candidate store, in poolIndex order. Sequential, not
   *  parallel: each start re-reads the pool's state, so it sees the transfers this pass has
   *  already started. Starts no more of them once `migration` is no longer the pool's. Never fails. */
  private def tryStores(poolKvos: KeyValueObjectState,
                        poolState: StoragePoolState,
                        migration: StoragePoolState.Migration,
                        targetSet: StorageDeviceSetState,
                        inFlightDestinations: Set[StorageDeviceId],
                        candidates: List[Byte]): Future[Unit] =

    val poolDevices = poolState.stores.map(_.storageDeviceId).toSet

    // `exclude` grows with each destination started in this pass. It is a SOFT exclude: when no
    // other device has room, selection still falls back to one of these.
    def attempt(candidates: List[Byte], exclude: Set[StorageDeviceId]): Future[Unit] = candidates match
      case Nil =>
        Future.unit

      case poolIndex :: tail =>
        val storeId = StoreId(poolId, poolIndex)
        val sourceDevice = poolState.stores(poolIndex).storageDeviceId
        val requiredSize = poolKvos.contents
          .get(StoragePoolState.getStoreUsageKey(poolIndex))
          .map(vs => byte2long(vs.value.bytes))
          .getOrElse(0L)

        // The destination is selected afresh on every attempt, so a store whose transfer was
        // aborted is simply restarted toward whatever the target set offers now.
        val selected =
          try targetSet.selectDeviceForStore(requiredSize, exclude, client, rng)
          catch
            case err: Throwable => Future.failed(err)

        selected.transformWith:
          case Failure(err) =>
            // AllocationError (no device with room) or a read failure: transient from this
            // task's point of view. Try the next store.
            logger.warn(s"Pool migration ${poolId.uuid}: no destination for $storeId: $err")
            backoff.failed(storeId)
            attempt(tail, exclude)

          case Success(destination) if destination == sourceDevice =>
            // Structurally unreachable -- selection only returns target-set devices and this
            // store's device is not one -- but the pool state driving that reasoning can be
            // stale, and transferStore would throw InvalidDestination. Skip instead.
            attempt(tail, exclude)

          case Success(destination) =>
            // KNOWN RACE -- the admission check inside TransferStarter.start and the start itself
            // are not atomic, so a competing initiator (a set rebalance, another migration pass)
            // can pass the same check and together take the pool below the floor. TransferStarter
            // detects that after the start commits and rolls this transfer back (RolledBack),
            // which is why RolledBack backs off here. See the TransferStarter and TransferSafety
            // scaladoc.
            TransferStarter.startForMigration(client, storeId, destination, migration).transformWith:
              case Success(StartResult.Started) =>
                backoff.succeeded(storeId)
                attempt(tail, exclude + destination)

              case Success(StartResult.RolledBack) =>
                logger.info(s"Pool migration ${poolId.uuid}: start of $storeId was rolled back; " +
                  "backing off")
                backoff.failed(storeId)
                attempt(tail, exclude)

              case Success(StartResult.Rejected) =>
                // Not admissible right now; the next poll re-evaluates.
                attempt(tail, exclude)

              case Success(StartResult.CatchingUp(behind)) =>
                recheckSoon()
                attempt(tail.filter(i => behind.contains(StoreId(poolId, i))), exclude)

              case Success(StartResult.NoRoom) =>
                // Filled by another initiator since selection. The next attempt selects afresh,
                // and selection already counts what the device is receiving.
                logger.info(s"Pool migration ${poolId.uuid}: $destination has no room for $storeId")
                backoff.failed(storeId)
                attempt(tail, exclude + destination)

              case Failure(_: StoragePoolState.MigrationChanged) =>
                // Retargeted, or completed by another instance, so this pass's other candidates are outdated too. The
                // next pass reads the new state.
                Future.unit

              case Failure(err) =>
                // Ambiguous: transferStore failed (a lost race, a read failure), or the
                // rollback's abort failed and left the transfer started. Either way the next
                // poll sees the true state (a started transfer is skipped as in flight), so
                // back off and try the next store.
                logger.warn(s"Pool migration ${poolId.uuid}: could not start $storeId: $err")
                backoff.failed(storeId)
                attempt(tail, exclude)

    attempt(candidates, poolDevices ++ inFlightDestinations)

  /** Record the migration as Complete, then finish.
   *
   *  Re-reads inside the transaction and writes only if the migration we acted on is still the
   *  one recorded, which makes this idempotent and keeps it from clobbering a retarget that
   *  landed between passes. The pool's stores must also be unchanged since the pass read them: a
   *  transfer that landed between that read and the device reads shows up in neither, and may
   *  have landed outside the target set. Throwing rather than staging nothing also avoids
   *  committing an empty transaction.
   *
   *  A transfer that starts changes only the two devices, not the pool, so the pool's revision says nothing of one
   *  that started after the pass read the devices, or that those reads missed. The devices the pool names are
   *  therefore read again here and guarded at the revisions read: the source of any transfer of the pool is one of
   *  them. The start side guards the pool's `ConfigKey`, which this writes, so a later start of this migration is
   *  refused. Devices report their usage in the same key, which can make an attempt collide; it is then retried from
   *  fresh reads.
   */
  private def markComplete(poolPtr: KeyValueObjectPointer,
                           poolState: StoragePoolState,
                           migration: StoragePoolState.Migration): Future[Unit] =

    val done = client.transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
      for
        kvos <- client.read(poolPtr, "pool migration completion")
        current = StoragePoolState(kvos)
        _ = if !current.migration.contains(migration) || !current.stores.sameElements(poolState.stores) then
              throw new MigrationSuperseded(poolId)
        devices <- runBoundedParallel(current.stores.map(_.storageDeviceId).distinct.toSeq,
                                      State.DefaultMaxConcurrentReads): deviceId =>
                     client.getStorageDevicePointer(deviceId).flatMap: ptr =>
                       client.read(ptr, "pool migration completion").map(ptr -> _)
      yield
        if devices.exists((_, dkvos) => inTransfer(StorageDeviceState(dkvos), poolId).nonEmpty) then
          throw new MigrationSuperseded(poolId)

        devices.foreach: (ptr, dkvos) =>
          tx.guardKeys(ptr, None, List(SharedKeyGuard.Item.Present(StorageDeviceState.StateKey,
            dkvos.contents(StorageDeviceState.StateKey).revision)))

        val updated = current.copy(migration =
          Some(migration.copy(status = StoragePoolState.MigrationStatus.Complete)))
        val reqs = List(KeyRevision(StoragePoolState.ConfigKey,
          kvos.contents(StoragePoolState.ConfigKey).revision))
        val ops = List(Insert(StoragePoolState.ConfigKey, updated.encode()))
        tx.update(poolPtr, None, None, reqs, ops)

    done.transformWith:
      case Success(_) =>
        finishOk()
        messagePoolGroupTask(poolState.poolGroup)
        Future.unit

      case Failure(_: MigrationSuperseded) =>
        // Retargeted, already complete, or a store moved or is moving. Re-drive rather than finish -- there may
        // be more work; the poll armed by run() picks it up.
        Future.unit

      case Failure(err) =>
        logger.warn(s"Pool migration ${poolId.uuid}: completion transaction failed: $err")
        Future.unit

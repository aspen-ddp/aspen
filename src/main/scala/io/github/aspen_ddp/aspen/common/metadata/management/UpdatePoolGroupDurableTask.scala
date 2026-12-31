package io.github.aspen_ddp.aspen.common.metadata.management

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectReader, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.rebalancing.State
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager.{NoTask, ScheduledTask}
import io.github.aspen_ddp.aspen.common.util.{boundedSingleFlight, byte2uuid, runBoundedParallel, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskMessageReceiver, DurableTaskPointer, TaskExecutor, TaskStopped}
import scribe.Logging

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.{Duration, FiniteDuration, SECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}

object UpdatePoolGroupDurableTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("b697980c-a40c-43d5-9d85-4d7fa30034f5")

  /** The task's only state: the pool group. What its pools should look like is read from it on every pass */
  private[aspen] val GroupIdKey: Key = Key(Array[Byte](0))

  val DefaultPollPeriod: Duration = Duration(30, SECONDS)

  /** The time between looks at the pools while the task waits on a migration, or after an error. Overridable (a test
    * seam) */
  @volatile var pollPeriod: Duration = DefaultPollPeriod

  /** How long one read of a confirming pass may take. A settled read waits for the transactions that hold locks on the
    * object, which can last while a store is down */
  private val ConfirmReadLimit: FiniteDuration = Duration(30, SECONDS)

  /** How many passes in a row may end because the pool group changed, each followed by another at once, before the task
    * waits for the next poll: every pool created in the group changes it
    */
  private[management] val MaxChangesInARow: Int = 10

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val groupId = StoragePoolGroupId(byte2uuid(state(GroupIdKey).value.bytes))
    new UpdatePoolGroupDurableTask(pointer, client, groupId, pollPeriod)

  /** Stages the enrollment of an update task for `groupId` in the caller's transaction, which must also change the
    * pool group and set its `updateTask` to `taskId`. If that is already set, a task is running that will see the change
    */
  def prepareSystemTask(client: AspenClient, groupId: StoragePoolGroupId, taskId: UUID)
                       (using tx: Transaction): Future[Unit] =
    client.prepareSystemDurableTask(typeUUID, Map(GroupIdKey -> uuid2byte(groupId.uuid)), taskId = Some(taskId))

  /** What the task does after a pass */
  private enum Next:
    /** Wait for the next poll, or nothing more if the task has completed */
    case Wait
    /** Make another pass at once: this one changed the pools */
    case Again
    /** Make another pass at once, unless too many in a row ended this way: the pool group changed since it was read */
    case GroupChanged
    /** Every pool matched the pool group: make a confirming pass */
    case Confirm

  /** One transaction that brings a pool closer to its pool group. Making it twice does no harm */
  private final case class Change(what: String, make: () => Future[Unit])


/** Brings the existing pools of a pool group into line with it: the allocation groups they belong to, then the device
  * set they are on, migrating one pool at a time.
  *
  * It keeps no record of progress. Each pass compares every pool with the pool group and corrects what differs, so a
  * new instance simply carries on.
  *
  * Several instances can run at once, and one that was paused can go on with changes worked out from an old state of
  * the pool group. So the transaction of every change locks the pool group at the revision the pass read: once the
  * pool group has changed, or another instance has finished, no outdated change commits. The instance drops the rest of
  * its changes too, and makes another pass.
  *
  * It finishes by clearing the pool group's `updateTask` in a transaction that requires the revision its last
  * pass read. A later change therefore either finds it clear and enrolls a new task, or makes this finish
  * collide, and another pass applies it. A cleared one alone does not end the task: that too waits for a pass that finds
  * every pool matching.
  *
  * That last pass uses settled reads. No later transaction checks what it read of the pools, and an ordinary read can
  * miss a change another client made, for one an earlier instance of this task on another host.
  */
final class UpdatePoolGroupDurableTask(
    val taskPointer: DurableTaskPointer,
    client: AspenClient,
    groupId: StoragePoolGroupId,
    pollPeriod: Duration,
    recheckPeriod: Duration = TaskRecheck.DefaultPeriod
) extends DurableTask with DurableTaskMessageReceiver with Logging:

  import UpdatePoolGroupDurableTask.{Change, ConfirmReadLimit, MaxChangesInARow, Next}

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()
  def completed: Future[Option[AnyRef]] = promise.future

  private var pollTask: ScheduledTask = NoTask

  private val passes = new AtomicInteger(0)

  /** Testing hook: how many passes have finished, for waiting on "N more passes ran" instead of sleeping */
  private[management] def testingOnlyCompletedPasses: Int = passes.get

  /** Drops a tick that arrives while passes are still running */
  private val guardedRun: () => Unit =
    boundedSingleFlight(s"update-pool-group-task ${groupId.uuid}")(runPasses(confirming = false))

  /** Arms the next tick before anything else, so a tick the guard drops still leaves one armed
    * (MigratePoolToSetDurableTask.run) */
  private def run(): Unit =
    scheduleRecheck()
    guardedRun()

  // Begin driving immediately. Every field must be set before this
  run()

  override protected def onStop(): Unit = synchronized:
    pollTask.cancel()
    if !promise.isCompleted then promise.failure(new TaskStopped)

  /** A migration of one of the pools has completed (MigratePoolToSetDurableTask): messages to this task mean nothing
    * else, and are empty. Whether or not these passes are dropped, others follow soon */
  override def receiveMessage(content: Array[Byte]): Unit =
    scheduleRecheck(TaskRecheck.soon(recheckPeriod, pollPeriod))
    guardedRun()

  private def scheduleRecheck(period: Duration = pollPeriod): Unit = synchronized:
    if !isStopped && !promise.isCompleted then
      pollTask.cancel()
      pollTask = client.backgroundTaskManager.schedule(period):
        run()

  private def finishOk(): Unit = synchronized:
    if !promise.isCompleted then
      pollTask.cancel()
      promise.success(None)

  /** Makes passes until one leaves nothing to do before the next poll. Never fails: an error ends the passes, and the
    * next poll tries again */
  private def runPasses(confirming: Boolean, changesInARow: Int = 0): Future[Unit] =
    if isStopped then
      Future.unit
    else
      Future.unit.flatMap(_ => pass(confirming))
        .recover:
          case _: StoragePoolGroupState.RevisionChanged => Next.GroupChanged
          case err =>
            logger.warn(s"Update of pool group ${groupId.uuid}: transient error, will retry: $err")
            Next.Wait
        .andThen(_ => passes.incrementAndGet())
        .flatMap:
          case Next.Wait => Future.unit
          case Next.Again => runPasses(confirming = false)
          case Next.Confirm => runPasses(confirming = true, changesInARow)
          case Next.GroupChanged =>
            if changesInARow + 1 < MaxChangesInARow then
              runPasses(confirming = false, changesInARow + 1)
            else
              Future.unit

  private def pass(confirming: Boolean): Future[Next] =
    def reader: ObjectReader = if confirming then client.settledReaderBy(ConfirmReadLimit.fromNow) else client
    for
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      groupDos <- reader.read(groupPtr, "pool group update")
      group = StoragePoolGroupState(groupDos)
      required = StoragePoolGroupState.Required(groupPtr, groupDos.revision)
      pools <- runBoundedParallel(group.pools, State.DefaultMaxConcurrentReads): poolId =>
                 client.getStoragePoolPointer(poolId)
                   .flatMap(ptr => reader.read(ptr, "pool group update"))
                   .map(StoragePoolState(_))
      // First, so that a slow migration never delays an assignment
      assignments = pools.toList.flatMap(assignmentChanges(group, required, _))
      assigned <- makeAll(assignments)
      inPlace <- migratePools(group, required, pools.toList)
      next <-
        if !assigned || !inPlace then
          Future.successful(Next.Wait)
        else if assignments.nonEmpty then
          Future.successful(Next.Again)
        else if !confirming then
          Future.successful(Next.Confirm)
        else
          finish(required, group)
    yield next

  /** What makes the pool's allocation groups those of the pool group */
  private def assignmentChanges(group: StoragePoolGroupState, required: StoragePoolGroupState.Required,
                                pool: StoragePoolState): List[Change] =
    val wanted = group.allocationGroups
    val current = pool.allocationGroups.map(AllocationGroupId(_))
    val added = wanted.filterNot(current.contains).map: id =>
      Change(s"adding pool ${pool.name} to allocation group ${id.uuid}",
        () => AllocationGroupState.addPool(client, pool.poolId, id, requiredGroup = Some(required)))
    val removed = current.filterNot(wanted.contains).map: id =>
      Change(s"removing pool ${pool.name} from allocation group ${id.uuid}",
        () => AllocationGroupState.removePool(client, pool.poolId, id, requiredGroup = Some(required)))
    added ++ removed

  /** Starts or redirects migrations to the pool group's device set, keeping to one pool at a time. True if there was
    * nothing to do: every pool is on that set and none is migrating
    */
  private def migratePools(group: StoragePoolGroupState, required: StoragePoolGroupState.Required,
                           pools: List[StoragePoolState]): Future[Boolean] =
    val migrating = pools.filter(_.migration.exists(_.status == StoragePoolState.MigrationStatus.InProgress))
    val misplaced = pools.filter(_.storageDeviceSet != group.storageDeviceSet)
    val toRedirect = misplaced.filter(migrating.contains)

    val toMigrate =
      if toRedirect.nonEmpty then
        toRedirect
      else if migrating.nonEmpty then
        Nil
      else
        misplaced.take(1)

    makeAll(toMigrate.map: pool =>
      Change(s"migrating pool ${pool.name} to device set ${group.storageDeviceSet.uuid}",
        () => client.migratePoolToSet(pool.poolId, group.storageDeviceSet, Some(required))))
      .map(_ => migrating.isEmpty && misplaced.isEmpty)

  /** Makes the changes one after another, since those of one pool or one allocation group would collide. A failed one
    * is logged and left to a later pass, and the rest go on. True if all were made. A stopped task starts no more of
    * them. Fails with `RevisionChanged`, making no more of them, if the pool group is not the one they were worked out from
    */
  private def makeAll(changes: List[Change]): Future[Boolean] =
    changes.foldLeft(Future.successful(true)): (previous, change) =>
      previous.flatMap: allMade =>
        if isStopped then
          Future.successful(false)
        else
          change.make().map(_ => allMade).recover:
            case err if !err.isInstanceOf[StoragePoolGroupState.RevisionChanged] =>
              logger.warn(s"Update of pool group ${groupId.uuid}: ${change.what} failed, will retry: $err")
              false

  /** Every pool matches `group`, the state `required` names: clears its `updateTask`, if set, and completes the task */
  private def finish(required: StoragePoolGroupState.Required, group: StoragePoolGroupState): Future[Next] =
    val cleared =
      if group.updateTask.isDefined then
        client.transact: tx =>
          tx.overwrite(required.pointer, required.revision,
            DataBuffer(group.copy(updateTask = None).toBytes))
          Future.unit
      else
        Future.unit

    cleared.map: _ =>
      finishOk()
      Next.Wait
    .recover:
      // The pool group changed since it was read, or the outcome is unknown: the next pass reads which
      case _: TransactionAborted | _: TransactionOutcomeUnknown => Next.GroupChanged

package io.github.aspen_ddp.aspen.common.metadata.management

import io.github.aspen_ddp.aspen.HeldPrepares
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocator, SnapshotRead, Transaction}
import io.github.aspen_ddp.aspen.client.internal.ObjectAllocatorManager
import io.github.aspen_ddp.aspen.client.internal.allocation.GroupObjectAllocator
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.TypeFactories
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, StorageDeviceId, StorageDeviceSetId,
                                                  StorageDeviceSetState, StorageDeviceState, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.network.{Read, ReadResponse, TxFinalized, TxMessage, TxPrepare, TxResolved}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer, ReadError}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.byte2uuid
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, DurableTaskPointer, TaskStopped}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import io.github.aspen_ddp.aspen.server.store.backend.{MapBackend, RocksDBConfig}
import org.scalatest.{Assertion, ParallelTestExecution}

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.{Duration, DurationInt}
import scala.concurrent.{ExecutionContext, Future}

/** No host here runs system tasks, so each test runs the update task itself and, where pools migrate, the migration
  * tasks it enrolls. A transfer completes only when the test completes it.
  */
class UpdatePoolGroupSuite extends MigrationTestHarness with ParallelTestExecution:

  private val bootSet = StorageDeviceSetId.BootstrapStorageDeviceSetId

  private val ida = Replication(3, 2)

  /** Bounds a hang only: every wait is on an event */
  private val limit = 60.seconds

  private var startedMigrations: Set[UUID] = Set()

  /** A pool group on the bootstrap set with `count` pools, whose stores are all in service */
  private def groupWithPools(count: Int, allocationGroups: List[AllocationGroupId] = Nil, name: String = "group")
  : Future[(StoragePoolGroupId, List[PoolId])] =
    given ExecutionContext = executionContext
    def createPools(groupId: StoragePoolGroupId, left: Int): Future[Unit] =
      if left == 0 then
        Future.unit
      else
        client.createStoragePool(groupId)
          .flatMap(_ => waitForTransactionsToComplete())
          .flatMap(_ => createPools(groupId, left - 1))
    for
      groupId <- client.createStoragePoolGroup(name, "testing", ida, None, RocksDBConfig(), bootSet,
        5000L, allocationGroups = allocationGroups)
      _ <- waitForTransactionsToComplete()
      _ <- createPools(groupId, count)
      pools <- client.getStoragePoolGroupState(groupId).map(_.pools)
      _ <- putInService(pools, net.storageDeviceId)
    yield (groupId, pools)

  /** What the host of `device` does once it has created the stores of `pools` there */
  private def putInService(pools: List[PoolId], device: StorageDeviceId): Future[Unit] =
    given ExecutionContext = executionContext
    setDeviceState(device): ds =>
      ds.stores.keys.filter(sid => pools.contains(sid.poolId)).foldLeft(ds): (state, sid) =>
        state.setStoreEntry(sid, StorageDeviceState.StoreStatus.Active, None)
    .flatMap(_ => waitForTransactionsToComplete())

  private def createAllocationGroup(name: String): Future[AllocationGroupId] =
    given ExecutionContext = executionContext
    client.createAllocationGroup(name, 0, ida = Some(ida)).flatMap(id => waitForTransactionsToComplete().map(_ => id))

  /** An operator's change: one transaction that changes the pool group and enrolls the update task unless one runs */
  private def change(groupId: StoragePoolGroupId)(f: StoragePoolGroupState => StoragePoolGroupState): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        ptr <- client.getStoragePoolGroupPointer(groupId)
        dos <- client.read(ptr)
        group = StoragePoolGroupState(dos)
        _ = tx.overwrite(ptr, dos.revision, DataBuffer(f(group).copy(updateTaskRunning = true).toBytes))
        _ <- if group.updateTaskRunning then Future.unit
             else UpdatePoolGroupDurableTask.prepareSystemTask(client, groupId)
      yield ()

  /** The enrolled system tasks of one type: task id, state object, and the id the task is for */
  private def enrolledOf(factory: DurableTaskFactory): Future[List[(UUID, KeyValueObjectPointer, UUID)]] =
    given ExecutionContext = executionContext
    val idKey = if factory == MigratePoolToSetDurableTask then MigratePoolToSetDurableTask.PoolIdKey
                else UpdatePoolGroupDurableTask.GroupIdKey
    for
      enrolled <- enrolledTasks()
      states <- Future.sequence(enrolled.map((_, ptr) => client.read(ptr)))
    yield enrolled.zip(states).collect:
      case ((taskId, ptr), kvos)
        if byte2uuid(kvos.contents(SimpleTaskExecutor.TaskTypeKey).value.bytes) == factory.typeUUID =>
          (taskId, ptr, byte2uuid(kvos.contents(idKey).value.bytes))

  /** A new instance of the one enrolled update task */
  private def startTask(groupId: StoragePoolGroupId, pollPeriod: Duration = fastPoll)
  : Future[UpdatePoolGroupDurableTask] =
    given ExecutionContext = executionContext
    enrolledOf(UpdatePoolGroupDurableTask).map: enrolled =>
      enrolled.map(_._3) should be(List(groupId.uuid))
      stopAtEnd(new UpdatePoolGroupDurableTask(DurableTaskPointer(enrolled.head._2), client, groupId, pollPeriod))

  private def finished(task: UpdatePoolGroupDurableTask): Future[Unit] =
    given ExecutionContext = executionContext
    withTimeout(task.completed.map(_ => ()), limit, "The update task")

  /** Starts every enrolled pool migration that is not yet running */
  private def startMigrations(): Future[Unit] =
    given ExecutionContext = executionContext
    enrolledOf(MigratePoolToSetDurableTask).map: enrolled =>
      enrolled.filterNot(t => startedMigrations.contains(t._1)).foreach: (taskId, ptr, poolId) =>
        startedMigrations += taskId
        stopAtEnd(new MigratePoolToSetDurableTask(DurableTaskPointer(ptr), client, PoolId(poolId), fastPoll))

  /** Runs the enrolled migrations, completing their transfers onto the devices of `sets`, until `done`. `observe` runs
    * before each round of completions: a migration, which needs several, is in progress at one round at least */
  private def driveUntil(what: String, sets: List[StorageDeviceSetId], observe: => Future[Unit] = Future.unit)
                        (done: => Future[Boolean]): Future[Unit] =
    given ExecutionContext = executionContext
    awaitUntil(what, limit):
      for
        _ <- startMigrations()
        _ <- observe
        // One set at a time: completions of one pool's transfers collide
        _ <- sets.foldLeft(Future.unit)((prior, set) =>
               prior.flatMap(_ => net.completeInFlightTransfers(set)).map(_ => ()))
        ok <- done
      yield ok

  private def driveToFinish(task: UpdatePoolGroupDurableTask, sets: List[StorageDeviceSetId],
                            observe: => Future[Unit] = Future.unit): Future[Unit] =
    given ExecutionContext = executionContext
    driveUntil("the update task to finish", sets, observe)(Future.successful(task.completed.isCompleted))
      .flatMap(_ => finished(task))

  private def states(pools: List[PoolId]): Future[List[StoragePoolState]] =
    given ExecutionContext = executionContext
    Future.sequence(pools.map(client.getStoragePoolState))

  /** The number of `pools` that are migrating at one moment */
  private def migratingNow(pools: List[PoolId]): Future[Int] =
    given ExecutionContext = executionContext
    for
      ptrs <- Future.sequence(pools.map(client.getStoragePoolPointer))
      reads = ptrs.map(SnapshotRead.KeyValue(_))
      snapshot <- client.readSnapshot(reads)
    yield reads.count(r => isMigrating(StoragePoolState(snapshot(r))))

  private def isMigrating(pool: StoragePoolState): Boolean =
    pool.migration.exists(_.status == StoragePoolState.MigrationStatus.InProgress)

  /** Waits for a transfer of the pool from `device` to be in flight */
  private def transferFrom(device: StorageDeviceId, poolId: PoolId): Future[Boolean] =
    given ExecutionContext = executionContext
    client.getStorageDeviceState(device).map(_.stores.exists((sid, entry) =>
      sid.poolId == poolId && entry.status == StorageDeviceState.StoreStatus.TransferringOut))

  /** Checks that the update has finished: every pool has the group's assignments and device set, with every store on
    * `device`, and is a member of exactly those allocation groups. `others` are allocation groups that must be empty
    */
  private def checkInLine(groupId: StoragePoolGroupId, device: StorageDeviceId,
                          others: AllocationGroupId*): Future[Assertion] =
    given ExecutionContext = executionContext
    for
      group <- client.getStoragePoolGroupState(groupId)
      pools <- states(group.pools)
      deviceState <- client.getStorageDeviceState(device)
      members <- Future.sequence((group.allocationGroups ++ others).map(client.getAllocationGroupState))
    yield
      group.updateTaskRunning should be(false)
      pools should not be empty
      pools.foreach: pool =>
        pool.allocationGroups should contain theSameElementsAs group.allocationGroups.map(_.uuid)
        pool.storageDeviceSet should be(group.storageDeviceSet)
        isMigrating(pool) should be(false)
        pool.stores.map(_.storageDeviceId).toList should be(List.fill(3)(device))
        deviceState.stores.filter(_._1.poolId == pool.poolId).values.map(_.status).toList should be(
          List.fill(3)(StorageDeviceState.StoreStatus.Active))
      val (assigned, unassigned) = members.splitAt(group.allocationGroups.size)
      assigned.foreach(_.members.map(_.uuid) should contain theSameElementsAs group.pools.map(_.uuid))
      unassigned.foreach(_.members should be(Nil))
      succeed

  /** Whether a client's transaction changes the object, rather than only locking it */
  private def updates(p: TxPrepare, ptr: ObjectPointer): Boolean =
    p.fromClient && p.txd.allReferencedObjectsSet.exists(_.id == ptr.id) && !p.txd.lockOnlyObjects.contains(ptr.id)

  test("UpdatePoolGroupDurableTask is registered in the client type registry"):
    client.typeRegistry.getType[DurableTaskFactory](UpdatePoolGroupDurableTask.typeUUID) should be(
      Some(UpdatePoolGroupDurableTask))
    TypeFactories.factories should contain(UpdatePoolGroupDurableTask)

  atest("every pool gains one allocation group and loses another"):
    given ExecutionContext = executionContext
    for
      kept <- createAllocationGroup("kept")
      lost <- createAllocationGroup("lost")
      gained <- createAllocationGroup("gained")
      (groupId, _) <- groupWithPools(3, List(kept, lost))
      _ <- change(groupId)(_.copy(allocationGroups = List(gained, kept)))
      task <- startTask(groupId)
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId, lost)
    yield result

  atest("a new instance finishes what one stopped after the first pool left"):
    given ExecutionContext = executionContext
    for
      gained <- createAllocationGroup("gained")
      (groupId, pools) <- groupWithPools(3)
      firstPool <- client.getStoragePoolPointer(pools.head)
      _ <- change(groupId)(_.copy(allocationGroups = List(gained)))
      firstChange = HeldPrepares(net)(updates(_, firstPool))
      first <- startTask(groupId)
      _ <- withTimeout(firstChange.held, limit, "The first pool's change")
      // That change still commits
      _ = first.stop()
      _ = firstChange.release()
      err <- withTimeout(first.completed.failed, limit, "The stop")
      _ <- awaitUntil("the stopped instance's pass to end")(Future.successful(first.testingOnlyCompletedPasses == 1))
      _ <- waitForTransactionsToComplete()
      between <- states(pools)
      groupBetween <- client.getStoragePoolGroupState(groupId)
      second <- startTask(groupId)
      _ <- finished(second)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      err shouldBe a[TaskStopped]
      between.map(_.allocationGroups) should be(List(List(gained.uuid), Nil, Nil))
      groupBetween.updateTaskRunning should be(true)
      first.testingOnlyCompletedPasses should be(1)
      result

  atest("a device set change migrates one pool at a time"):
    given ExecutionContext = executionContext
    @volatile var counts: List[Int] = Nil
    for
      target <- targetWithSecondDevice("target")
      (groupId, pools) <- groupWithPools(3)
      _ <- change(groupId)(_.copy(storageDeviceSet = target))
      task <- startTask(groupId)
      _ <- driveToFinish(task, List(target), migratingNow(pools).map(n => counts ::= n))
      result <- checkInLine(groupId, net.secondDeviceId)
    yield
      counts.max should be(1)
      result

  atest("changing the set back with a transfer in flight ends with every store on the original set"):
    given ExecutionContext = executionContext
    for
      target <- targetWithSecondDevice("target")
      (groupId, pools) <- groupWithPools(3)
      _ <- change(groupId)(_.copy(storageDeviceSet = target))
      task <- startTask(groupId)
      // One pool has moved, and the next is moving
      _ <- driveUntil("the first pool to move", List(target))(
             client.getStoragePoolState(pools.head).map(p => p.storageDeviceSet == target && !isMigrating(p)))
      _ <- driveUntil("a transfer of the second pool", Nil)(transferFrom(net.storageDeviceId, pools(1)))
      _ <- change(groupId)(_.copy(storageDeviceSet = bootSet))
      _ <- awaitUntil("the second pool to be redirected")(
             client.getStoragePoolState(pools(1)).map(_.storageDeviceSet == bootSet))
      redirected <- client.getStoragePoolState(pools(1))
      inFlight <- transferFrom(net.storageDeviceId, pools(1))
      _ <- driveToFinish(task, List(target, bootSet))
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      isMigrating(redirected) should be(true)
      inFlight should be(true)
      result

  atest("changing the set to a third one midway ends with every store there"):
    given ExecutionContext = executionContext
    for
      second <- targetWithSecondDevice("second")
      third <- targetWithDevice(net.thirdDeviceId, "third")
      (groupId, pools) <- groupWithPools(2)
      _ <- change(groupId)(_.copy(storageDeviceSet = second))
      task <- startTask(groupId)
      _ <- driveUntil("a transfer of the first pool", Nil)(transferFrom(net.storageDeviceId, pools.head))
      _ <- change(groupId)(_.copy(storageDeviceSet = third))
      _ <- driveToFinish(task, List(second, third))
      result <- checkInLine(groupId, net.thirdDeviceId)
    yield result

  atest("an allocation group added while a migration is stalled is applied before the migration completes"):
    given ExecutionContext = executionContext
    for
      added <- createAllocationGroup("added")
      target <- targetWithSecondDevice("target")
      (groupId, pools) <- groupWithPools(2)
      _ <- change(groupId)(_.copy(storageDeviceSet = target))
      task <- startTask(groupId)
      // Nothing completes this transfer until the drive below
      _ <- driveUntil("a transfer of the first pool", Nil)(transferFrom(net.storageDeviceId, pools.head))
      _ <- change(groupId)(_.copy(allocationGroups = List(added)))
      _ <- awaitUntil("both pools to be added")(
             states(pools).map(_.forall(_.allocationGroups == List(added.uuid))))
      stalled <- states(pools)
      _ <- driveToFinish(task, List(target))
      result <- checkInLine(groupId, net.secondDeviceId)
    yield
      stalled.map(isMigrating) should be(List(true, false))
      result

  atest("a change made between the last pass's reads and its finish is applied before the task completes"):
    given ExecutionContext = executionContext
    for
      first <- createAllocationGroup("first")
      late <- createAllocationGroup("late")
      (groupId, _) <- groupWithPools(2)
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      _ <- change(groupId)(_.copy(allocationGroups = List(first)))
      finish = HeldPrepares(net)(updates(_, groupPtr))
      task <- startTask(groupId)
      _ <- withTimeout(finish.held, limit, "The finish")
      _ <- change(groupId)(_.copy(allocationGroups = List(late)))
      _ = task.completed.isCompleted should be(false)
      _ = finish.release()
      _ <- finished(task)
      // The change found the task running, and enrolled no other
      enrolled <- enrolledOf(UpdatePoolGroupDurableTask)
      result <- checkInLine(groupId, net.storageDeviceId, first)
    yield
      enrolled.size should be(1)
      result

  atest("a failed read does not end the task"):
    given ExecutionContext = executionContext
    @volatile var failing: Option[UUID] = None
    @volatile var failures = 0
    for
      gained <- createAllocationGroup("gained")
      (groupId, pools) <- groupWithPools(2)
      poolPtr <- client.getStoragePoolPointer(pools(1))
      _ <- change(groupId)(_.copy(allocationGroups = List(gained)))
      _ <- waitForTransactionsToComplete()
      // Every store answers the task's first read of the second pool with an error
      _ = net.observeRead = (r: Read) =>
        if failing.isEmpty && r.objectPointer.id == poolPtr.id then failing = Some(r.readUUID)
      _ = net.dropClientResponse =
        case r: ReadResponse if failing.contains(r.readUUID) && r.result.isRight =>
          failures += 1
          client.receiveClientResponse(r.copy(result = Left(ReadError.ObjectNotFound)))
          true
        case _ => false
      task <- startTask(groupId)
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      failures should be >= 2
      result

  atest("a failed change to one pool stops neither the others nor a later pass, and the task does not finish"):
    given ExecutionContext = executionContext
    val unknown = AllocationGroupId(UUID.randomUUID())
    for
      gained <- createAllocationGroup("gained")
      (groupId, pools) <- groupWithPools(3)
      _ <- change(groupId)(_.copy(allocationGroups = List(unknown, gained)))
      task <- startTask(groupId)
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 1)
      afterOne <- states(pools)
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 2)
      group <- client.getStoragePoolGroupState(groupId)
      _ = task.completed.isCompleted should be(false)
      _ <- change(groupId)(_.copy(allocationGroups = List(gained)))
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      afterOne.map(_.allocationGroups) should be(List.fill(3)(List(gained.uuid)))
      group.updateTaskRunning should be(true)
      result

  atest("two instances at once, and one started after the finish, leave every pool in line"):
    given ExecutionContext = executionContext
    for
      gained <- createAllocationGroup("gained")
      lost <- createAllocationGroup("lost")
      target <- targetWithSecondDevice("target")
      (groupId, _) <- groupWithPools(2, List(lost))
      _ <- change(groupId)(_.copy(allocationGroups = List(gained), storageDeviceSet = target))
      one <- startTask(groupId)
      two <- startTask(groupId)
      _ <- driveToFinish(one, List(target))
      _ <- driveToFinish(two, List(target))
      _ <- checkInLine(groupId, net.secondDeviceId, lost)
      group <- client.getStoragePoolGroupState(groupId)
      three <- startTask(groupId)
      _ <- finished(three)
      after <- client.getStoragePoolGroupState(groupId)
      result <- checkInLine(groupId, net.secondDeviceId, lost)
    yield
      after should be(group)
      result

  atest("a pool that differs is put right though the flag is clear"):
    given ExecutionContext = executionContext
    for
      stale <- createAllocationGroup("stale")
      (groupId, pools) <- groupWithPools(2)
      _ <- change(groupId)(identity)
      first <- startTask(groupId)
      _ <- finished(first)
      _ <- AllocationGroupState.addPool(client, pools.head, stale)
      _ <- waitForTransactionsToComplete()
      second <- startTask(groupId)
      _ <- finished(second)
      result <- checkInLine(groupId, net.storageDeviceId, stale)
    yield result

  // An earlier instance's late change can be committed while no store has applied it, which an ordinary read misses
  atest("a committed change to a pool that no store has applied yet is not missed by the finish"):
    given ExecutionContext = executionContext
    @volatile var outcomes: List[TxMessage] = Nil
    @volatile var waiting = false
    for
      stale <- createAllocationGroup("stale")
      (groupId, pools) <- groupWithPools(1)
      poolPtr <- client.getStoragePoolPointer(pools.head)
      _ <- change(groupId)(identity)
      _ <- waitForTransactionsToComplete()
      changing = new AtomicReference[Option[TxPrepare]](None)
      _ = net.dropTxMessage =
        case p: TxPrepare =>
          if updates(p, poolPtr) then changing.set(Some(p))
          false
        case m @ (_: TxResolved | _: TxFinalized) if changing.get.exists(_.transactionId == m.transactionId) =>
          outcomes ::= m
          true
        case _ => false
      _ <- withTimeout(AllocationGroupState.addPool(client, pools.head, stale), limit, "The late change")
      unapplied <- client.getStoragePoolState(pools.head)
      _ = net.observeRead = (r: Read) =>
        if r.objectPointer.id == poolPtr.id && r.awaitCommit.nonEmpty then waiting = true
      task <- startTask(groupId)
      // The last pass's read of the pool names the change it waits for. A finish that missed it completes the task
      _ <- awaitUntil("the last pass to wait for the change", limit)(
             Future.successful(waiting || task.completed.isCompleted))
      _ = task.completed.isCompleted should be(false)
      _ = net.dropTxMessage = _ => false
      _ = outcomes.reverse.foreach(net.deliverTransactionMessage)
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId, stale)
    yield
      unapplied.allocationGroups should be(Nil)
      result

  /** Holds the first change an instance makes to the first pool, while `newer` changes the pool group and a second
    * instance finishes. Then stops the first instance, lets its outdated change go on, and waits for its pass to end
    */
  private def outdatedChange(groupId: StoragePoolGroupId, pools: List[PoolId])
                            (newer: StoragePoolGroupState => StoragePoolGroupState): Future[Unit] =
    given ExecutionContext = executionContext
    for
      poolPtr <- client.getStoragePoolPointer(pools.head)
      outdated = HeldPrepares(net)(updates(_, poolPtr))
      first <- startTask(groupId)
      _ <- withTimeout(outdated.held, limit, "The first instance's change")
      _ <- change(groupId)(newer)
      second <- startTask(groupId)
      _ <- finished(second)
      _ = first.stop()
      _ = outdated.release()
      _ <- awaitUntil("the stopped instance's pass to end")(Future.successful(first.testingOnlyCompletedPasses == 1))
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("an outdated instance's allocation group change does not commit after another instance finished"):
    given ExecutionContext = executionContext
    for
      stale <- createAllocationGroup("stale")
      (groupId, pools) <- groupWithPools(2)
      _ <- change(groupId)(_.copy(allocationGroups = List(stale)))
      _ <- outdatedChange(groupId, pools)(_.copy(allocationGroups = Nil))
      result <- checkInLine(groupId, net.storageDeviceId, stale)
    yield result

  atest("an outdated instance's removal does not commit after another instance finished"):
    given ExecutionContext = executionContext
    for
      kept <- createAllocationGroup("kept")
      (groupId, pools) <- groupWithPools(2, List(kept))
      _ <- change(groupId)(_.copy(allocationGroups = Nil))
      _ <- outdatedChange(groupId, pools)(_.copy(allocationGroups = List(kept)))
      result <- checkInLine(groupId, net.storageDeviceId)
    yield result

  atest("an outdated instance's migration does not start after another instance finished"):
    given ExecutionContext = executionContext
    for
      target <- targetWithSecondDevice("target")
      (groupId, pools) <- groupWithPools(2)
      _ <- change(groupId)(_.copy(storageDeviceSet = target))
      _ <- outdatedChange(groupId, pools)(_.copy(storageDeviceSet = bootSet))
      result <- checkInLine(groupId, net.storageDeviceId)
    yield result

  atest("an instance whose pool group changed drops the rest of its changes and makes another pass at once"):
    given ExecutionContext = executionContext
    for
      stale <- createAllocationGroup("stale")
      wanted <- createAllocationGroup("wanted")
      stalePtr <- client.getAllocationGroupPointer(stale)
      (groupId, _) <- groupWithPools(3)
      _ <- change(groupId)(_.copy(allocationGroups = List(stale)))
      _ = net.recordTxMessage =
        case p: TxPrepare => updates(p, stalePtr)
        case _ => false
      outdated = HeldPrepares(net)(updates(_, stalePtr))
      task <- startTask(groupId, 1.hour)
      _ <- withTimeout(outdated.held, limit, "The first change")
      _ <- change(groupId)(_.copy(allocationGroups = List(wanted)))
      _ = outdated.release()
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId, stale)
    yield
      net.takeRecordedTxMessages().map(_.transactionId).toSet.size should be(1)
      result

  atest("a pool group that keeps changing makes the task wait for the poll rather than loop"):
    given ExecutionContext = executionContext
    val most = UpdatePoolGroupDurableTask.MaxChangesInARow
    def collide(groupPtr: ObjectPointer, groupId: StoragePoolGroupId, finish: HeldPrepares, left: Int): Future[Unit] =
      for
        _ <- withTimeout(finish.held, limit, "The finish")
        _ <- change(groupId)(identity)
        next = HeldPrepares(net)(updates(_, groupPtr))
        _ = finish.release()
        _ <- if left == 1 then Future.unit else collide(groupPtr, groupId, next, left - 1)
      yield ()
    for
      (groupId, _) <- groupWithPools(1)
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      _ <- change(groupId)(identity)
      finish = HeldPrepares(net)(updates(_, groupPtr))
      task <- startTask(groupId, 1.hour)
      _ <- collide(groupPtr, groupId, finish, most)
      // Each finish took an ordinary and a confirming pass
      _ <- awaitUntil("the last collision")(Future.successful(task.testingOnlyCompletedPasses >= 2 * most))
      // Only gives a pass that should not follow time to happen
      _ <- sleep(200.millis)
    yield
      task.testingOnlyCompletedPasses should be(2 * most)
      task.completed.isCompleted should be(false)

  // ---- The calls that change a pool group ----

  /** What the calls change: the pool group, `allocationGroups`, `sets` and the enrolled update tasks */
  private def recorded(groupId: StoragePoolGroupId, allocationGroups: List[AllocationGroupId],
                       sets: List[StorageDeviceSetId])
  : Future[(StoragePoolGroupState, List[AllocationGroupState], List[StorageDeviceSetState], List[UUID])] =
    given ExecutionContext = executionContext
    for
      _ <- waitForTransactionsToComplete()
      group <- client.getStoragePoolGroupState(groupId)
      ags <- Future.sequence(allocationGroups.map(client.getAllocationGroupState))
      setStates <- Future.sequence(sets.map(client.getStorageDeviceSetState))
      enrolled <- enrolledOf(UpdatePoolGroupDurableTask)
    yield (group, ags, setStates, enrolled.map(_._1))

  /** Makes the first change to an idle pool group with a pool and checks that it was one transaction, which updates
    * the pool group and `others` and enrolls the task. Then checks that a further change enrolls no other
    */
  private def firstChange(groupId: StoragePoolGroupId, others: List[ObjectPointer], further: AllocationGroupId)
                         (change: => Future[Unit]): Future[Assertion] =
    given ExecutionContext = executionContext
    for
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      _ = net.recordTxMessage =
        case p: TxPrepare => updates(p, groupPtr) || others.exists(updates(p, _))
        case _ => false
      _ <- change
      _ <- waitForTransactionsToComplete()
      prepares = net.takeRecordedTxMessages().collect { case p: TxPrepare => p }
      enrolled <- enrolledOf(UpdatePoolGroupDurableTask)
      group <- client.getStoragePoolGroupState(groupId)
      _ <- client.assignPoolGroup(groupId, further)
      (after, _, _, enrolledAfter) <- recorded(groupId, Nil, Nil)
    yield
      prepares.map(_.transactionId).toSet.size should be(1)
      (groupPtr :: others).foreach(ptr => updates(prepares.head, ptr) should be(true))
      prepares.head.txd.allocatingObjects should contain(enrolled.head._2.id)
      enrolled.map(_._3) should be(List(groupId.uuid))
      group.updateTaskRunning should be(true)
      after.allocationGroups should be(group.allocationGroups :+ further)
      after.updateTaskRunning should be(true)
      enrolledAfter should be(enrolled.map(_._1))

  atest("assigning updates both groups and enrolls one task, which adds every pool"):
    given ExecutionContext = executionContext
    for
      first <- createAllocationGroup("first")
      further <- createAllocationGroup("further")
      (groupId, _) <- groupWithPools(2)
      ptr <- client.getAllocationGroupPointer(first)
      _ <- firstChange(groupId, List(ptr), further)(client.assignPoolGroup(groupId, first))
      (group, ags, _, _) <- recorded(groupId, List(first, further), Nil)
      task <- startTask(groupId)
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      group.allocationGroups should be(List(first, further))
      ags.map(_.poolGroups) should be(List(List(groupId), List(groupId)))
      result

  atest("unassigning updates both groups and enrolls one task, which removes every pool"):
    given ExecutionContext = executionContext
    for
      first <- createAllocationGroup("first")
      further <- createAllocationGroup("further")
      (groupId, _) <- groupWithPools(2, List(first))
      ptr <- client.getAllocationGroupPointer(first)
      _ <- firstChange(groupId, List(ptr), further)(client.unassignPoolGroup(groupId, first))
      (group, ags, _, _) <- recorded(groupId, List(first, further), Nil)
      task <- startTask(groupId)
      _ <- finished(task)
      result <- checkInLine(groupId, net.storageDeviceId, first)
    yield
      group.allocationGroups should be(List(further))
      ags.map(_.poolGroups) should be(List(Nil, List(groupId)))
      result

  atest("moving updates the group and both sets and enrolls one task, which moves every pool"):
    given ExecutionContext = executionContext
    for
      further <- createAllocationGroup("further")
      target <- targetWithSecondDevice("target")
      (groupId, _) <- groupWithPools(2)
      setPtrs <- Future.sequence(List(bootSet, target).map(client.getStorageDeviceSetPointer))
      _ <- firstChange(groupId, setPtrs, further)(client.movePoolGroupToSet(groupId, target))
      (group, _, sets, _) <- recorded(groupId, Nil, List(bootSet, target))
      task <- startTask(groupId)
      _ <- driveToFinish(task, List(target))
      result <- checkInLine(groupId, net.secondDeviceId)
    yield
      group.storageDeviceSet should be(target)
      sets.map(_.poolGroups.contains(groupId)) should be(List(false, true))
      sets.last.poolGroups should be(List(groupId))
      result

  atest("a change already made succeeds, changes nothing and enrolls nothing, whether or not the task runs"):
    given ExecutionContext = executionContext
    def repeatAll(groupId: StoragePoolGroupId, assigned: AllocationGroupId, other: AllocationGroupId,
                  set: StorageDeviceSetId): Future[Unit] =
      for
        _ <- client.assignPoolGroup(groupId, assigned)
        _ <- client.unassignPoolGroup(groupId, other)
        _ <- client.movePoolGroupToSet(groupId, set)
      yield ()
    for
      assigned <- createAllocationGroup("assigned")
      other <- createAllocationGroup("other")
      target <- targetWithSecondDevice("target")
      (groupId, _) <- groupWithPools(1, List(assigned))
      read = () => recorded(groupId, List(assigned, other), List(bootSet, target))
      idle <- read()
      _ <- repeatAll(groupId, assigned, other, bootSet)
      idleAfter <- read()
      // The pool has yet to follow these
      _ <- client.unassignPoolGroup(groupId, assigned)
      _ <- client.assignPoolGroup(groupId, other)
      _ <- client.movePoolGroupToSet(groupId, target)
      running <- read()
      _ <- repeatAll(groupId, other, assigned, target)
      runningAfter <- read()
    yield
      idle._4 should be(Nil)
      idleAfter should be(idle)
      running._1.allocationGroups should be(List(other))
      running._1.storageDeviceSet should be(target)
      running._4.size should be(1)
      runningAfter should be(running)

  atest("changes to a pool group without pools are made without the task"):
    given ExecutionContext = executionContext
    for
      kept <- createAllocationGroup("kept")
      lost <- createAllocationGroup("lost")
      target <- targetWithSecondDevice("target")
      (groupId, _) <- groupWithPools(0, List(lost))
      _ <- client.assignPoolGroup(groupId, kept)
      _ <- client.unassignPoolGroup(groupId, lost)
      _ <- client.movePoolGroupToSet(groupId, target)
      (group, ags, sets, enrolled) <- recorded(groupId, List(kept, lost), List(bootSet, target))
    yield
      group.allocationGroups should be(List(kept))
      group.storageDeviceSet should be(target)
      group.updateTaskRunning should be(false)
      ags.map(_.poolGroups) should be(List(List(groupId), Nil))
      sets.map(_.poolGroups.contains(groupId)) should be(List(false, true))
      enrolled should be(Nil)

  atest("an assignment to an allocation group that would not accept the pools fails and changes nothing"):
    given ExecutionContext = executionContext
    for
      otherIda <- client.createAllocationGroup("other-ida", 0, ida = Some(Replication(5, 3)))
      _ <- waitForTransactionsToComplete()
      (groupId, _) <- groupWithPools(1)
      read = () => recorded(groupId, List(otherIda, AllocationGroupId.DefaultMetadataGroupId), List(bootSet))
      before <- read()
      idaErr <- client.assignPoolGroup(groupId, otherIda).failed
      metadataErr <- client.assignPoolGroup(groupId, AllocationGroupId.DefaultMetadataGroupId).failed
      after <- read()
    yield
      idaErr shouldBe an[AllocationGroupState.MemberIDAMismatch]
      metadataErr shouldBe an[AllocationGroupState.MetadataMembershipMismatch]
      after should be(before)

  atest("changes that name an unknown pool group, allocation group or device set fail and change nothing"):
    given ExecutionContext = executionContext
    val noGroup = StoragePoolGroupId(UUID.randomUUID())
    val noAllocationGroup = AllocationGroupId(UUID.randomUUID())
    val noSet = StorageDeviceSetId(UUID.randomUUID())
    for
      known <- createAllocationGroup("known")
      target <- targetWithSecondDevice("target")
      (groupId, _) <- groupWithPools(1)
      read = () => recorded(groupId, List(known), List(bootSet, target))
      before <- read()
      errors <- Future.sequence(List(
        client.assignPoolGroup(noGroup, known),
        client.assignPoolGroup(groupId, noAllocationGroup),
        client.unassignPoolGroup(noGroup, known),
        client.unassignPoolGroup(groupId, noAllocationGroup),
        client.movePoolGroupToSet(noGroup, target),
        client.movePoolGroupToSet(groupId, noSet)).map(_.failed))
      after <- read()
    yield
      errors.foreach(_ shouldBe a[NoSuchElementException])
      after should be(before)

  atest("of two changes made at once, the one that commits second finds the task enrolled"):
    given ExecutionContext = executionContext
    for
      one <- createAllocationGroup("one")
      two <- createAllocationGroup("two")
      (groupId, _) <- groupWithPools(1)
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      held = HeldPrepares(net)(updates(_, groupPtr))
      slow = client.assignPoolGroup(groupId, one)
      _ <- withTimeout(held.held, limit, "The first assignment")
      _ <- client.assignPoolGroup(groupId, two)
      _ = held.release()
      _ <- slow
      // Fails unless exactly one task is enrolled
      task <- startTask(groupId)
      _ <- finished(task)
      group <- client.getStoragePoolGroupState(groupId)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      group.allocationGroups should contain theSameElementsAs List(one, two)
      result

  // Nothing later checks the state a call that finds nothing to do has read
  atest("a call that finds nothing to do has not missed a committed change that no store has applied yet"):
    given ExecutionContext = executionContext
    @volatile var outcomes: List[TxMessage] = Nil
    @volatile var waiting = false
    for
      allocationGroup <- createAllocationGroup("assigned")
      (groupId, _) <- groupWithPools(0)
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      changing = new AtomicReference[Option[TxPrepare]](None)
      _ = net.dropTxMessage =
        case p: TxPrepare =>
          if updates(p, groupPtr) then changing.compareAndSet(None, Some(p))
          false
        case m @ (_: TxResolved | _: TxFinalized) if changing.get.exists(_.transactionId == m.transactionId) =>
          outcomes ::= m
          true
        case _ => false
      _ <- withTimeout(client.assignPoolGroup(groupId, allocationGroup), limit, "The assignment")
      unapplied <- client.getStoragePoolGroupState(groupId)
      _ = net.observeRead = (r: Read) =>
        if r.objectPointer.id == groupPtr.id && r.awaitCommit.nonEmpty then waiting = true
      undo = client.unassignPoolGroup(groupId, allocationGroup)
      _ <- awaitUntil("the call to wait for the assignment", limit)(Future.successful(waiting || undo.isCompleted))
      _ = undo.isCompleted should be(false)
      _ = net.dropTxMessage = _ => false
      _ = outcomes.reverse.foreach(net.deliverTransactionMessage)
      _ <- withTimeout(undo, limit, "The undo")
      (group, ags, _, _) <- recorded(groupId, List(allocationGroup), Nil)
    yield
      unapplied.allocationGroups should be(Nil)
      group.allocationGroups should be(Nil)
      ags.head.poolGroups should be(Nil)

  atest("a pool created after a change but before the task runs ends in line like the others"):
    given ExecutionContext = executionContext
    for
      allocationGroup <- createAllocationGroup("assigned")
      target <- targetWithSecondDevice("target")
      (groupId, List(older)) <- groupWithPools(1): @unchecked
      _ <- client.assignPoolGroup(groupId, allocationGroup)
      _ <- client.movePoolGroupToSet(groupId, target)
      newer <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      _ <- putInService(List(newer), net.secondDeviceId)
      before <- states(List(older, newer))
      task <- startTask(groupId)
      _ <- driveToFinish(task, List(target))
      group <- client.getStoragePoolGroupState(groupId)
      members <- client.getAllocationGroupState(allocationGroup).map(_.members.map(_.uuid))
      result <- checkInLine(groupId, net.secondDeviceId)
    yield
      before.map(_.allocationGroups) should be(List(Nil, List(allocationGroup.uuid)))
      group.pools should be(List(older, newer))
      members should contain theSameElementsAs List(older.uuid, newer.uuid)
      result

  atest("a move to a set without devices stalls, and moving back completes"):
    given ExecutionContext = executionContext
    for
      empty <- client.createStorageDeviceSet("empty", level = 0, parent = None)
      (groupId, pools) <- groupWithPools(2)
      _ <- client.movePoolGroupToSet(groupId, empty)
      task <- startTask(groupId)
      _ <- driveUntil("the first pool's migration to start", List(bootSet))(
             client.getStoragePoolState(pools.head).map(isMigrating))
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 3)
      stalled <- states(pools)
      stalledGroup <- client.getStoragePoolGroupState(groupId)
      _ = task.completed.isCompleted should be(false)
      _ <- client.movePoolGroupToSet(groupId, bootSet)
      _ <- driveToFinish(task, List(bootSet))
      enrolled <- enrolledOf(UpdatePoolGroupDurableTask)
      result <- checkInLine(groupId, net.storageDeviceId)
    yield
      stalled.map(isMigrating) should be(List(true, false))
      stalled.flatMap(_.stores.map(_.storageDeviceId)).toSet should be(Set(net.storageDeviceId))
      stalledGroup.updateTaskRunning should be(true)
      enrolled.size should be(1)
      result

  atest("after an unassignment existing objects stay readable and new ones go to other pools"):
    given ExecutionContext = executionContext
    // The harness's host never picks a new pool's stores up itself
    def serve(poolId: PoolId): Future[Unit] =
      val loads = (0 until ida.width).toList.map: i =>
        net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, i.toByte)), None, Some(ida))
      handleEvents()
      Future.sequence(loads).flatMap(_ => waitForTransactionsToComplete())
    def allocate(allocator: ObjectAllocator, content: Byte): Future[DataObjectPointer] =
      client.transactUntilSuccessful: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        allocator.allocateDataObject(DataBuffer(Array(content)))
    def allocateMany(allocator: ObjectAllocator, left: Int): Future[List[DataObjectPointer]] =
      if left == 0 then
        Future.successful(Nil)
      else
        for
          ptr <- allocate(allocator, left.toByte)
          rest <- allocateMany(allocator, left - 1)
        yield ptr :: rest
    for
      allocationGroup <- createAllocationGroup("shared")
      (leaving, List(leavingPool)) <- groupWithPools(1, List(allocationGroup), "leaving"): @unchecked
      _ <- serve(leavingPool)
      // Allocators keep the allocation group's state for a while (20 s in the client's own manager). This one reads
      // it again at every use, and answers from what it had until the read completes
      manager = new ObjectAllocatorManager(client, Duration.Zero)
      allocator <- manager.getAllocator(GroupObjectAllocatorId(allocationGroup))
      existing <- allocate(allocator, 42)
      (_, List(stayingPool)) <- groupWithPools(1, List(allocationGroup), "staying"): @unchecked
      _ <- serve(stayingPool)
      _ <- client.unassignPoolGroup(leaving, allocationGroup)
      task <- startTask(leaving)
      _ <- finished(task)
      _ <- checkInLine(leaving, net.storageDeviceId)
      cached = () => allocator.asInstanceOf[GroupObjectAllocator].state.members.map(_.uuid)
      _ <- awaitUntil("the allocator to see the change", limit)(Future.successful(cached() == List(stayingPool.uuid)))
      created <- allocateMany(allocator, 10)
      _ <- waitForTransactionsToComplete()
      content <- client.read(existing)
      createdContent <- client.read(created.head)
    yield
      existing.poolId should be(leavingPool)
      created.map(_.poolId).toSet should be(Set(stayingPool))
      content.data.getByteArray should be(Array[Byte](42))
      createdContent.data.getByteArray should be(Array[Byte](10))

  atest("the bootstrap pool group can be assigned and moved"):
    given ExecutionContext = executionContext
    val groupId = StoragePoolGroupId.BootstrapPoolGroupId
    for
      allocationGroup <- createAllocationGroup("assigned")
      target <- targetWithSecondDevice("target")
      _ <- client.assignPoolGroup(groupId, allocationGroup)
      _ <- client.movePoolGroupToSet(groupId, target)
      (group, ags, sets, enrolled) <- recorded(groupId, List(allocationGroup), List(bootSet, target))
    yield
      group.allocationGroups should be(List(allocationGroup))
      group.storageDeviceSet should be(target)
      ags.head.poolGroups should be(List(groupId))
      sets.map(_.poolGroups.contains(groupId)) should be(List(false, true))
      enrolled.size should be(1)

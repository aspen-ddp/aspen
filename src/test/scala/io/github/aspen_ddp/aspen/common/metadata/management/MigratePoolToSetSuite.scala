package io.github.aspen_ddp.aspen.common.metadata.management

import io.github.aspen_ddp.aspen.HeldPrepares
import io.github.aspen_ddp.aspen.client.{TestTransactions, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.TypeFactories
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState,
                                            StorageDeviceState, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ReadError, Value}
import io.github.aspen_ddp.aspen.common.network.{Read, ReadResponse}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.rebalancing.{StartResult, TransferStarter}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.compute.DurableTaskFactory
import io.github.aspen_ddp.aspen.compute.DurableTaskPointer
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskServiceState}

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, HOURS, MILLISECONDS}
import scala.util.Random

/** Shared harness for the migration suites; subclasses pick the bootstrap pool's IDA. */
abstract class MigratePoolToSetSuiteBase extends MigrationTestHarness:

  /** Build a task instance over the state object migratePoolToSet enrolled. */
  protected def taskForEnrolled(poolId: PoolId,
                                rng: Random = new Random(),
                                pollPeriod: Duration = fastPoll,
                                recheckPeriod: Duration = fastPoll): Future[MigratePoolToSetDurableTask] =
    given ExecutionContext = executionContext
    enrolledTasks().map: enrolled =>
      enrolled.size should be(1)
      val task = new MigratePoolToSetDurableTask(
        DurableTaskPointer(enrolled.head._2), client, poolId, pollPeriod, rng, recheckPeriod)
      stopAtEnd(task)

  protected def targetAndStatus(pool: StoragePoolState): Option[(StorageDeviceSetId, StoragePoolState.MigrationStatus)] =
    pool.migration.map(m => (m.targetSet, m.status))

  /** Await the task's completion under a deadline. A bare `task.completed` would hang the whole
   *  suite rather than fail if the loop ever stopped making progress. */
  protected def awaitCompletion(task: MigratePoolToSetDurableTask, timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val expired = Promise[Unit]()
    client.backgroundTaskManager.schedule(timeout):
      expired.tryFailure(new AssertionError(s"task did not complete within $timeout"))
    Future.firstCompletedOf(List(task.completed.map(_ => ()), expired.future))

  /** Repeatedly complete in-flight transfers landing on `destinationSetId`'s member devices
   *  until the task completes. Fails on timeout. */
  protected def driveUntilComplete(task: MigratePoolToSetDurableTask,
                                   destinationSetId: StorageDeviceSetId,
                                   timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      if task.completed.isCompleted then
        task.completed.map(_ => ())
      else if System.nanoTime() > deadline then
        client.getStoragePoolState(PoolId.BootstrapPoolId).flatMap: ps =>
          Future.failed(new AssertionError(
            s"migration did not complete; migration=${ps.migration} " +
              s"stores=${ps.stores.map(_.storageDeviceId.uuid).mkString(",")}"))
      else
        net.completeInFlightTransfers(destinationSetId).flatMap: _ =>
          val p = Promise[Unit]()
          client.backgroundTaskManager.schedule(fastPoll)(p.success(()))
          p.future.flatMap(_ => loop())
    loop()

  /** Like `driveUntilComplete`, but pumps several sets on every pass.
   *
   *  A retarget can leave a transfer in flight toward the set just abandoned, and in a pool whose
   *  floor admits one transfer at a time the task can start nothing new until it clears -- so
   *  pumping only the new target would deadlock. Sequential rather than parallel: each pump
   *  transacts against the same pool object, and concurrent passes would collide. Fails on
   *  timeout. */
  protected def driveUntilCompleteAcross(task: MigratePoolToSetDurableTask,
                                         destinationSetIds: List[StorageDeviceSetId],
                                         timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + timeout.toNanos

    def pumpAll(remaining: List[StorageDeviceSetId]): Future[Unit] = remaining match
      case Nil => Future.unit
      case head :: tail => net.completeInFlightTransfers(head).flatMap(_ => pumpAll(tail))

    def loop(): Future[Unit] =
      if task.completed.isCompleted then
        task.completed.map(_ => ())
      else if System.nanoTime() > deadline then
        client.getStoragePoolState(PoolId.BootstrapPoolId).flatMap: ps =>
          Future.failed(new AssertionError(
            s"migration did not complete; migration=${ps.migration} " +
              s"stores=${ps.stores.map(_.storageDeviceId.uuid).mkString(",")}"))
      else
        pumpAll(destinationSetIds).flatMap: _ =>
          val p = Promise[Unit]()
          client.backgroundTaskManager.schedule(fastPoll)(p.success(()))
          p.future.flatMap(_ => loop())
    loop()

  /** Complete in-flight transfers until `poolId` has at least `moved` stores sitting on a
   *  device of `destinationSetId`, then stop pumping. Used to leave a migration partially
   *  done: the floor admits one transfer of the default pool at a time and a transfer completes
   *  only when this helper completes it, so ceasing to pump freezes progress deterministically.
   *  A wall-clock window would not -- it races the whole migration. Fails on timeout. */
  protected def pumpUntilStoresMoved(poolId: PoolId,
                                     destinationSetId: StorageDeviceSetId,
                                     moved: Int,
                                     timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      for
        targetSet <- client.getStorageDeviceSetState(destinationSetId)
        members <- targetSet.collectMemberDevices(client)
        poolState <- client.getStoragePoolState(poolId)
        onTarget = poolState.stores.count(e => members.contains(e.storageDeviceId))
        result <-
          if onTarget >= moved then
            Future.unit
          else if System.nanoTime() > deadline then
            Future.failed(new AssertionError(
              s"only $onTarget of $moved stores reached the target set; " +
                s"migration=${poolState.migration}"))
          else
            net.completeInFlightTransfers(destinationSetId).flatMap: _ =>
              val p = Promise[Unit]()
              client.backgroundTaskManager.schedule(fastPoll)(p.success(()))
              p.future.flatMap(_ => loop())
      yield result
    loop()

  /** Adds (or removes) an entry of `storeId` in its pool's ErrorTree, as a missed update (or its repair) would */
  protected def setBehind(storeId: StoreId, behind: Boolean): Future[Unit] =
    given ExecutionContext = executionContext
    val key = Key(Array[Byte](storeId.poolIndex, 7))
    for
      pool <- client.getStoragePool(storeId.poolId)
      tx = TestTransactions.withoutMissedUpdateTracking(TestTransactions.replaySafe(client.newTransaction()))
      _ <- if behind then pool.errorTree.set(key, Value(Array[Byte](1)))(using tx)
           else pool.errorTree.delete(key)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield ()

/** Default Replication(3, 2): floor min(2 + 2, 3 - 1) = 2, so one store of the pool may be in
 *  flight at a time. */
class MigratePoolToSetSuite extends MigratePoolToSetSuiteBase:

  atest("MigratePoolToSetDurableTask is registered in the client type registry"):
    given ExecutionContext = executionContext
    // SystemTaskExecutorService reconstructs a task by looking its type UUID up here; an
    // unregistered factory makes prepareSystemDurableTask StopRetrying.
    val factory = client.typeRegistry.getType[DurableTaskFactory](
      MigratePoolToSetDurableTask.typeUUID)
    factory should be(Some(MigratePoolToSetDurableTask))
    TypeFactories.factories should contain(MigratePoolToSetDurableTask)

  atest("migratePoolToSet flips the pointer, swaps assignedPools, and enrolls one task"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val oldSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      targetSetId <- client.createStorageDeviceSet("migration-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      poolState <- client.getStoragePoolState(poolId)
      target <- client.getStorageDeviceSetState(targetSetId)
      old <- client.getStorageDeviceSetState(oldSetId)
      enrolled <- enrolledTasks()
    yield
      poolState.storageDeviceSet should be(targetSetId)
      targetAndStatus(poolState) should be(Some((targetSetId, StoragePoolState.MigrationStatus.InProgress)))
      target.assignedPools should contain(poolId)
      old.assignedPools should not contain poolId
      enrolled.size should be(1)

  atest("migratePoolToSet to the pool's current set is a no-op"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- client.migratePoolToSet(poolId, setId)
      _ <- waitForTransactionsToComplete()

      poolState <- client.getStoragePoolState(poolId)
      set <- client.getStorageDeviceSetState(setId)
      enrolled <- enrolledTasks()
    yield
      poolState.migration should be(None)
      poolState.storageDeviceSet should be(setId)
      set.assignedPools.count(_ == poolId) should be(1)
      enrolled shouldBe empty

  atest("migratePoolToSet fails with NoSuchElementException for an unknown target set"):
    given ExecutionContext = executionContext
    val unknown = StorageDeviceSetId(java.util.UUID.randomUUID())
    recoverToSucceededIf[NoSuchElementException](
      client.migratePoolToSet(PoolId.BootstrapPoolId, unknown))

  atest("retargeting swaps assignedPools to the new target and enrolls no second task"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      firstId <- client.createStorageDeviceSet("first-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      secondId <- client.createStorageDeviceSet("second-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, firstId)
      _ <- waitForTransactionsToComplete()
      _ <- client.migratePoolToSet(poolId, secondId)
      _ <- waitForTransactionsToComplete()

      poolState <- client.getStoragePoolState(poolId)
      first <- client.getStorageDeviceSetState(firstId)
      second <- client.getStorageDeviceSetState(secondId)
      enrolled <- enrolledTasks()
    yield
      poolState.storageDeviceSet should be(secondId)
      poolState.migration.get.targetSet should be(secondId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.InProgress)
      second.assignedPools should contain(poolId)
      first.assignedPools should not contain poolId
      // The running task holds only the pool id and re-reads its target, so it is reused.
      enrolled.size should be(1)

  // ---- End-to-end migration -------------------------------------------------------

  atest("level-0 migration moves every store and marks the migration Complete"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      targetSetId <- client.createStorageDeviceSet("nvme", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.secondDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))

      poolState <- client.getStoragePoolState(poolId)
    yield
      // Size checked first: a foreach over an empty array would assert nothing.
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.secondDeviceId)
      targetAndStatus(poolState) should be(Some((targetSetId, StoragePoolState.MigrationStatus.Complete)))

  /** Records `taskId` as the task that updates the pool group, without enrolling one */
  private def setUpdateTask(groupId: StoragePoolGroupId, taskId: Option[UUID]): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolGroupPointer(groupId)
        dos <- client.read(ptr)
      yield tx.overwrite(ptr, dos.revision, DataBuffer(StoragePoolGroupState(dos).copy(updateTask = taskId).toBytes))
    .flatMap(_ => waitForTransactionsToComplete())

  /** Migrates the bootstrap pool with a task that hardly polls, but gets a message when stores have landed, as the
    * host that receives them sends. Results in the pool group */
  private def migrateOnMessages(updateTask: Option[UUID]): Future[StoragePoolGroupId] =
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      targetSetId <- targetWithSecondDevice("message-target")
      _ <- claimSystemTaskService()
      groupId <- client.getStoragePoolState(poolId).map(_.poolGroup)
      _ <- setUpdateTask(groupId, updateTask)
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()
      task <- taskForEnrolled(poolId, pollPeriod = Duration(1, HOURS))
      _ <- awaitUntil("the migration to complete"):
             net.completeInFlightTransfers(targetSetId).map: landed =>
               if landed > 0 then task.receiveMessage(Array())
               task.completed.isCompleted
      poolState <- client.getStoragePoolState(poolId)
    yield
      poolState.stores.map(_.storageDeviceId).toSet should be(Set(net.secondDeviceId))
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)
      groupId

  atest("messages alone drive a migration to its end, which sends one to the pool group's task and no gossip"):
    given ExecutionContext = executionContext
    val updateTask = UUID.randomUUID()
    @volatile var sent: List[UUID] = Nil
    for
      _ <- migrateOnMessages(Some(updateTask))
      _ <- awaitUntil("the message to the pool group's task"):
             sent = sent ++ takeSystemTaskMessages()
             Future.successful(sent.nonEmpty)
    yield
      sent should be(List(updateTask))
      net.takeCapturedClientGossip() should be(Nil)

  atest("the end of a migration sends nothing when no task updates the pool group"):
    given ExecutionContext = executionContext
    for
      groupId <- migrateOnMessages(None)
      _ <- client.getStoragePoolGroupState(groupId)
      _ <- waitForTransactionsToComplete()
    yield takeSystemTaskMessages() should be(Nil)

  atest("a migration completes although its pool group cannot be read"):
    given ExecutionContext = executionContext
    @volatile var failures = 0
    for
      groupId <- client.getStoragePoolState(PoolId.BootstrapPoolId).map(_.poolGroup)
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      targetSetId <- targetWithSecondDevice("unreadable-group")
      _ <- claimSystemTaskService()
      _ <- client.migratePoolToSet(PoolId.BootstrapPoolId, targetSetId)
      _ <- waitForTransactionsToComplete()
      // Every store answers every read of the pool group with an error
      groupReads = java.util.concurrent.ConcurrentHashMap.newKeySet[UUID]()
      _ = net.observeRead = (r: Read) => if r.objectPointer.id == groupPtr.id then groupReads.add(r.readUUID)
      _ = net.dropClientResponse =
        case r: ReadResponse if groupReads.contains(r.readUUID) && r.result.isRight =>
          failures += 1
          client.receiveClientResponse(r.copy(result = Left(ReadError.ObjectNotFound)))
          true
        case _ => false
      task <- taskForEnrolled(PoolId.BootstrapPoolId)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      _ <- awaitUntil("the failed read of the pool group")(Future.successful(failures > 0))
      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)
      takeSystemTaskMessages() should be(Nil)

  atest("a migration records its task, which a retarget keeps and the next migration replaces"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    def recorded() = client.getStoragePoolState(poolId).map(_.migration.get.taskId)
    for
      setA <- targetWithSecondDevice("first-target")
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- waitForTransactionsToComplete()
      first <- recorded()
      enrolledFirst <- enrolledTasks()
      _ <- client.migratePoolToSet(poolId, bootSetId)
      _ <- waitForTransactionsToComplete()
      retargeted <- recorded()
      task <- taskForEnrolled(poolId)
      _ <- awaitCompletion(task, limit)
      _ <- waitForTransactionsToComplete()
      completed <- recorded()
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- waitForTransactionsToComplete()
      second <- recorded()
      enrolledSecond <- enrolledTasks()
    yield
      enrolledFirst.map(_._1) should be(List(first))
      retargeted should be(first)
      completed should be(first)
      // Nothing here removes the first task's enrollment
      enrolledSecond.map(_._1).toSet should be(Set(first, second))
      second should not be first

  atest("a start held back only by a store catching up is tried again soon, without a wake-up or the poll"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val arrived = StoreId(poolId, 1)
    for
      targetSetId <- targetWithSecondDevice("behind-target")
      _ <- client.transferStore(arrived, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ <- net.completeInFlightTransfers(targetSetId)
      _ <- waitForTransactionsToComplete()
      _ <- setBehind(arrived, true)
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()
      task <- taskForEnrolled(poolId, pollPeriod = Duration(1, HOURS))
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 3)
      heldBack <- countTransferringOut(net.storageDeviceId)
      _ <- setBehind(arrived, false)
      _ <- awaitUntil("a transfer to start")(countTransferringOut(net.storageDeviceId).map(_ == 1))
    yield heldBack should be(0)

  atest("while other stores are held back by one that is catching up, that one is moved"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val behind = StoreId(poolId, 1)
    for
      targetSetId <- targetWithSecondDevice("behind-moves-target")
      _ <- setBehind(behind, true)
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()
      task <- taskForEnrolled(poolId, pollPeriod = Duration(1, HOURS), recheckPeriod = Duration(1, HOURS))
      _ <- awaitUntil("the first pass")(Future.successful(task.testingOnlyCompletedPasses == 1))
      _ <- waitForTransactionsToComplete()
      source <- client.getStorageDeviceState(net.storageDeviceId)
    yield
      source.stores.collect { case (sid, e) if e.status == StorageDeviceState.StoreStatus.TransferringOut => sid }
        .toList should be(List(behind))

  atest("a level-1 target set works by the same path"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      parentId <- client.createStorageDeviceSet("tier-1", level = 1, parent = None)
      _ <- waitForTransactionsToComplete()
      // createStorageDeviceSet links the child into the parent's memberSets.
      childId <- client.createStorageDeviceSet("tier-1-leaf", level = 0, parent = Some(parentId))
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.secondDeviceId, childId)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, parentId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      // Destinations land on the level-0 child's member devices.
      _ <- driveUntilComplete(task, childId, Duration(120000, MILLISECONDS))

      poolState <- client.getStoragePoolState(poolId)
    yield
      // Size checked first: a foreach over an empty array would assert nothing.
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.secondDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  atest("migration completes with zero transfers when the old set is already inside the target"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val bootstrapSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      parentId <- client.createStorageDeviceSet("umbrella", level = 1, parent = None)
      _ <- waitForTransactionsToComplete()

      // Adopt the bootstrap set as a member of the level-1 set. There is no client API for
      // reparenting an existing set, so write memberSets directly.
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             for
               parentPtr <- client.getStorageDeviceSetPointer(parentId)
               dos <- client.read(parentPtr)
             yield
               val updated = StorageDeviceSetState(dos).copy(memberSets = List(bootstrapSetId))
               tx.overwrite(parentPtr, dos.revision, DataBuffer(updated.toBytes))
      _ <- waitForTransactionsToComplete()

      before <- client.getStoragePoolState(poolId)
      _ <- client.migratePoolToSet(poolId, parentId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- awaitCompletion(task, Duration(120000, MILLISECONDS))

      poolState <- client.getStoragePoolState(poolId)
    yield
      // Every store was already inside the target, so nothing moved.
      poolState.stores.map(_.storageDeviceId).toList should be(
        before.stores.map(_.storageDeviceId).toList)
      targetAndStatus(poolState) should be(Some((parentId, StoragePoolState.MigrationStatus.Complete)))

  atest("a fresh task instance resumes a migration after the first is stopped"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      targetSetId <- client.createStorageDeviceSet("resume-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.secondDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      first <- taskForEnrolled(poolId)
      // Let exactly one store land, then stop the task mid-migration.
      _ <- pumpUntilStoresMoved(poolId, targetSetId, 1, Duration(120000, MILLISECONDS))
      _ = first.stop()

      midPool <- client.getStoragePoolState(poolId)

      // Nothing was written to say where the migration got to -- the pool's own stores array
      // is the progress record, so a fresh instance simply picks up.
      second <- taskForEnrolled(poolId)
      _ <- driveUntilComplete(second, targetSetId, Duration(120000, MILLISECONDS))

      poolState <- client.getStoragePoolState(poolId)
    yield
      midPool.migration.get.status should be(StoragePoolState.MigrationStatus.InProgress)
      // Genuinely partial: some stores moved, some did not, so the second instance has work.
      midPool.stores.count(_.storageDeviceId == net.secondDeviceId) should be >= 1
      midPool.stores.count(_.storageDeviceId != net.secondDeviceId) should be >= 1
      // Size checked first: a foreach over an empty array would assert nothing. The counts
      // above constrain midPool, not poolState.
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.secondDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  atest("a completed migration re-dispatched as a task finishes immediately without changes"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      targetSetId <- client.createStorageDeviceSet("idempotent-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.secondDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      after <- client.getStoragePoolState(poolId)

      // Re-dispatch: SystemTaskExecutorService may restart a task whose state object is still
      // enrolled.
      again <- taskForEnrolled(poolId)
      _ <- awaitCompletion(again, Duration(120000, MILLISECONDS))
      afterAgain <- client.getStoragePoolState(poolId)
    yield
      afterAgain.migration should be(after.migration)
      afterAgain.stores.map(_.storageDeviceId).toList should be(
        after.stores.map(_.storageDeviceId).toList)

  atest("retargeting mid-flight redirects the running task to the new set"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val bootstrapSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      setA <- client.createStorageDeviceSet("retarget-first", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      // Moving the second device out leaves the bootstrap set holding device 0 alone, so it
      // serves as the second target -- no third device needed.
      _ <- client.moveDeviceToSet(net.secondDeviceId, setA)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, setA)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- pumpUntilStoresMoved(poolId, setA, 1, Duration(120000, MILLISECONDS))
      midPool <- client.getStoragePoolState(poolId)

      // Retarget the same running task. It holds only the pool id and re-reads the target
      // every pass, so no new task is enrolled and none needs to be.
      _ <- client.migratePoolToSet(poolId, bootstrapSetId)
      _ <- waitForTransactionsToComplete()
      enrolled <- enrolledTasks()

      // Both sets get pumped: a transfer toward setA may still be in flight at the moment of
      // the retarget, and the task starts nothing new until it clears.
      _ <- driveUntilCompleteAcross(task, List(setA, bootstrapSetId),
             Duration(120000, MILLISECONDS))

      poolState <- client.getStoragePoolState(poolId)
    yield
      // The retarget landed mid-flight: some stores had reached setA, some had not.
      midPool.stores.count(_.storageDeviceId == net.secondDeviceId) should be >= 1
      midPool.stores.count(_.storageDeviceId != net.secondDeviceId) should be >= 1
      enrolled.size should be(1)
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.storageDeviceId)
      targetAndStatus(poolState) should be(Some((bootstrapSetId, StoragePoolState.MigrationStatus.Complete)))

  atest("retargeting back with a transfer in flight does not complete until it lands and is moved back"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val bootstrapSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      setA <- targetWithSecondDevice("retarget-back")
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- waitForTransactionsToComplete()

      // Nothing completes a transfer until the drive below, so this one stays in flight.
      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("a transfer to start")(countTransferringOut(net.storageDeviceId).map(_ >= 1))

      // The pool still names the bootstrap device for every store, so all of them already look migrated.
      _ <- client.migratePoolToSet(poolId, bootstrapSetId)
      _ <- waitForTransactionsToComplete()
      // At least one of two more passes began after the retarget. A task that wrongly completes stops passing.
      passes = task.testingOnlyCompletedPasses
      _ <- awaitUntil("two more polling passes")(Future.successful(
             task.completed.isCompleted || task.testingOnlyCompletedPasses >= passes + 2))
      midPool <- client.getStoragePoolState(poolId)
      _ = targetAndStatus(midPool) should be(Some((bootstrapSetId, StoragePoolState.MigrationStatus.InProgress)))

      _ <- driveUntilCompleteAcross(task, List(setA, bootstrapSetId), Duration(120000, MILLISECONDS))
      poolState <- client.getStoragePoolState(poolId)
      inFlight <- countTransferringOut(net.storageDeviceId)
    yield
      inFlight should be(0)
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.storageDeviceId)
      targetAndStatus(poolState) should be(Some((bootstrapSetId, StoragePoolState.MigrationStatus.Complete)))

  // ---- Two instances, and reads outdated by the time they are used ----------------------

  private val bootSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId

  /** Bounds a hang only: every wait is on an event */
  private val limit = Duration(60000, MILLISECONDS)

  atest("a start held up past a retarget that another instance then completed starts nothing"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      setA <- targetWithSecondDevice("abandoned")
      secondPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- waitForTransactionsToComplete()

      start = HeldPrepares(net)(updates(_, secondPtr))
      paused <- taskForEnrolled(poolId)
      _ <- withTimeout(start.held, limit, "The first start")

      // Every store is still on the bootstrap device, so the other instance has nothing to move
      _ <- client.migratePoolToSet(poolId, bootSetId)
      other <- taskForEnrolled(poolId)
      _ <- awaitCompletion(other, limit)
      completed <- client.getStoragePoolState(poolId)

      // The paused instance completes on a later pass, so its start has been decided by then
      _ = start.release()
      _ <- awaitCompletion(paused, limit)
      _ <- waitForTransactionsToComplete()
      poolState <- client.getStoragePoolState(poolId)
      boot <- client.getStorageDeviceState(net.storageDeviceId)
      second <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      targetAndStatus(completed) should be(Some((bootSetId, StoragePoolState.MigrationStatus.Complete)))
      poolState should be(completed)
      boot.stores.filter(_._1.poolId == poolId).values.map(_.status).toList should be(
        List.fill(3)(StorageDeviceState.StoreStatus.Active))
      second.stores shouldBe empty
      // A refused start is no failure of the store's
      (0 until 3).map(i => paused.testingOnlyBackoffReady(StoreId(poolId, i.toByte))) should be(List.fill(3)(true))

  atest("a transfer started between the completion's reads and its commit is waited for"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val s0 = StoreId(poolId, 0)
    for
      setA <- targetWithSecondDevice("passed-through")
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      poolPtr <- client.getStoragePoolPointer(poolId)
      // Back on the bootstrap set before anything moved: there is nothing to do but complete
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- client.migratePoolToSet(poolId, bootSetId)
      _ <- waitForTransactionsToComplete()
      migration <- client.getStoragePoolState(poolId).map(_.migration.get)

      completion = HeldPrepares(net)(updates(_, poolPtr))
      task <- taskForEnrolled(poolId)
      _ <- withTimeout(completion.held, limit, "The completion")
      started <- TransferStarter.startForMigration(client, s0, net.thirdDeviceId, migration)
      _ = completion.release()
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 1)
      during <- client.getStoragePoolState(poolId)
      completedEarly = task.completed.isCompleted

      _ <- driveUntilComplete(task, bootSetId, limit)
      poolState <- client.getStoragePoolState(poolId)
    yield
      started should be(StartResult.Started)
      during.migration should be(Some(migration))
      completedEarly should be(false)
      poolState.stores.map(_.storageDeviceId).toList should be(
        List(net.thirdDeviceId, net.storageDeviceId, net.storageDeviceId))
      poolState.migration should be(Some(migration.copy(status = StoragePoolState.MigrationStatus.Complete)))

  atest("a transfer that lands outside the target set between a pass's reads is moved back"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val s0 = StoreId(poolId, 0)
    // The answers to the pass's first read of the target set, which comes after it read the pool and before it reads
    // the devices
    val held = new AtomicReference[List[ReadResponse]](Nil)
    @volatile var setRead: Option[UUID] = None
    for
      setA <- targetWithSecondDevice("landed-outside")
      setPtr <- client.getStorageDeviceSetPointer(bootSetId)
      _ <- client.migratePoolToSet(poolId, setA)
      _ <- client.transferStore(s0, net.secondDeviceId)
      _ <- client.migratePoolToSet(poolId, bootSetId)
      _ <- waitForTransactionsToComplete()

      _ = net.observeRead = (r: Read) =>
        if setRead.isEmpty && r.objectPointer.id == setPtr.id then setRead = Some(r.readUUID)
      _ = net.dropClientResponse =
        case r: ReadResponse if setRead.contains(r.readUUID) =>
          held.updateAndGet(r :: _)
          true
        case _ => false
      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("the pass to read the target set", limit)(Future.successful(held.get.size >= 3))
      _ <- net.simulateTransferComplete(s0, net.storageDeviceId, net.secondDeviceId)
      _ = net.dropClientResponse = _ => false
      _ = held.get.foreach(client.receiveClientResponse)
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 1)
      during <- client.getStoragePoolState(poolId)

      _ <- driveUntilComplete(task, bootSetId, limit)
      poolState <- client.getStoragePoolState(poolId)
    yield
      during.stores(0).storageDeviceId should be(net.secondDeviceId)
      targetAndStatus(during) should be(Some((bootSetId, StoragePoolState.MigrationStatus.InProgress)))
      poolState.stores.map(_.storageDeviceId).toList should be(List.fill(3)(net.storageDeviceId))
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  atest("a destination selection failure backs the store off"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val stores = (0 until 3).map(i => StoreId(poolId, i.toByte))
    for
      // No member devices, so every selection fails with AllocationError.
      emptySetId <- client.createStorageDeviceSet("empty-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.migratePoolToSet(poolId, emptySetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("every store to back off", Duration(5000, MILLISECONDS))(
             Future.successful(stores.forall(s => !task.testingOnlyBackoffReady(s))))
    yield
      stores.map(task.testingOnlyBackoffReady) should be(List.fill(3)(false))

  atest("an aborted migration transfer is restarted toward a freshly selected destination"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val s0 = StoreId(poolId, 0)
    for
      targetSetId <- targetWithSecondDevice("abort-target")
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("the first transfer to start")(
             statusOf(net.secondDeviceId, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringIn)))

      // Swap the target set's only member while the transfer is in flight, so the only
      // destination selection can offer after the abort is the third device.
      _ <- client.moveDeviceToSet(net.thirdDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.secondDeviceId, StorageDeviceSetId.BootstrapStorageDeviceSetId)
      _ <- waitForTransactionsToComplete()
      // A pass that read the target set before the swap and the in-flight transfers after the abort would see a free
      // slot and the second device still a member, and start a transfer toward it that nothing here completes. Two
      // more passes guarantee one that began after the swap, so every later pass reads the new membership
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 2)

      _ <- client.abortStoreTransfer(s0)
      // Any store, not necessarily s0: a pass that read the in-flight set just before the abort
      // skips s0 as still in flight and, with the abort landed, legitimately starts the next
      // candidate instead.
      _ <- awaitUntil("a store to be restarted toward the third device")(
             client.getStorageDeviceState(net.thirdDeviceId).map: ds =>
               ds.stores.exists((sid, e) => sid.poolId == poolId &&
                 e.status == StorageDeviceState.StoreStatus.TransferringIn))
      onSecond <- statusOf(net.secondDeviceId, s0)

      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      poolState <- client.getStoragePoolState(poolId)
    yield
      onSecond should be(None)
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.thirdDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  // ---- Device death mid-transfer, through the real FailedStorageDeviceDurableTask ------

  atest("a destination dying mid-transfer restores the source and the migration carries on elsewhere"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val boot = net.storageDeviceId
    val s0 = StoreId(poolId, 0)
    for
      targetSetId <- targetWithSecondDevice("dst-death-target")
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("the first transfer to start")(
             statusOf(net.secondDeviceId, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringIn)))

      // Give the target set a live member besides the one about to die.
      _ <- client.moveDeviceToSet(net.thirdDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()

      _ <- failAndDrain(net.secondDeviceId)
      srcAfterDrain <- client.getStorageDeviceState(boot)

      // The pass after the restore may pick store 0 or the next store in poolIndex order (the
      // floor admits one at a time); either way the only destination left is the third device.
      _ <- awaitUntil("a transfer to be started toward the third device")(
             client.getStorageDeviceState(net.thirdDeviceId).map(_.stores.values.exists(
               _.status == StorageDeviceState.StoreStatus.TransferringIn)))
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      poolState <- client.getStoragePoolState(poolId)
      dead <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      // The task polls every 50 ms and may already have restarted the transfer; what must not
      // survive is the half naming the dead device.
      srcAfterDrain.stores(s0) should not be
        StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringOut, Some(net.secondDeviceId))
      dead.stores shouldBe empty
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.thirdDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  atest("a source dying mid-transfer is waited out while it rebuilds, then the migration finishes"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val boot = net.storageDeviceId
    val s0 = StoreId(poolId, 0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      // Put store 0 on the second device so that failing it costs one replica, not three.
      _ <- net.simulateTransferComplete(s0, boot, net.secondDeviceId)
      targetSetId <- client.createStorageDeviceSet("src-death-target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.thirdDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()

      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      // Stores are tried in poolIndex order and the floor of 2 admits one at a time, so store 0
      // is the one in flight.
      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("store 0's transfer to start")(
             statusOf(net.secondDeviceId, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringOut)))

      // The drain owns store 0 and rebuilds it into the pool's set, which is now the target, so
      // onto the third device. The pool names the third device from here on.
      _ <- failAndDrain(net.secondDeviceId)
      rebuilding <- statusOf(net.thirdDeviceId, s0)

      // Many passes while the store rebuilds. A Rebuilding store does not count toward the
      // floor, so neither remaining store may be started, and nothing may touch store 0.
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      bootOut <- countTransferringOut(boot)
      stillRebuilding <- statusOf(net.thirdDeviceId, s0)
      midPool <- client.getStoragePoolState(poolId)

      _ <- completeRebuild(net.thirdDeviceId, s0)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      poolState <- client.getStoragePoolState(poolId)
      third <- client.getStorageDeviceState(net.thirdDeviceId)
    yield
      rebuilding should be(Some(StorageDeviceState.StoreStatus.Rebuilding))
      bootOut should be(0)
      stillRebuilding should be(Some(StorageDeviceState.StoreStatus.Rebuilding))
      midPool.migration.get.status should be(StoragePoolState.MigrationStatus.InProgress)
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.thirdDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)
      third.stores.values.map(_.status).toSet should be(Set(StorageDeviceState.StoreStatus.Active))

/** Replication(10, 6): floor min(6 + 2, 10 - 1) = 8, so two of the ten stores may be in flight at
 *  once. (The harness needs writeThreshold > width / 2, which rules out narrower pools that admit
 *  two transfers.) */
class ParallelMigratePoolToSetSuite extends MigratePoolToSetSuiteBase:
  override def testIda: IDA = Replication(10, 6)

  atest("one pass starts as many transfers as the floor admits"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val boot = net.storageDeviceId
    for
      targetSetId <- targetWithSecondDevice("parallel-target")
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      _ <- awaitUntil("two transfers to be in flight together", Duration(20000, MILLISECONDS))(
             countTransferringOut(boot).map(_ >= 2))
      // Several more passes: a third must still be held back by the floor.
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      inFlight <- countTransferringOut(boot)

      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      poolState <- client.getStoragePoolState(poolId)
    yield
      inFlight should be(2)
      poolState.stores.size should be(10)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.secondDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

  atest("concurrent transfers are steered to distinct destinations"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val boot = net.storageDeviceId
    // shuffle never reorders when nextInt(n) always returns n - 1, so selection always tries the
    // target set's members in list order. Without the in-flight destinations in the exclude set
    // both starts would therefore land on the same (first) device.
    val noShuffle = new Random(new java.util.Random:
      override def nextInt(bound: Int): Int = bound - 1)
    for
      targetSetId <- targetWithSecondDevice("distinct-target")
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(net.thirdDeviceId, targetSetId)
      _ <- waitForTransactionsToComplete()
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId, noShuffle)
      _ <- awaitUntil("two transfers to be in flight together", Duration(20000, MILLISECONDS))(
             countTransferringOut(boot).map(_ >= 2))
      bootState <- client.getStorageDeviceState(boot)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
    yield
      val destinations = bootState.stores.values.collect:
        case StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringOut, Some(dst), _, _) => dst
      .toList
      destinations.size should be(2)
      destinations.toSet should be(Set(net.secondDeviceId, net.thirdDeviceId))

/** Replication(3, 3): writeThreshold == width, so the floor clamps to width - 1 = 2 and exactly
 *  one store may be in flight at a time. */
class FullWidthMigratePoolToSetSuite extends MigratePoolToSetSuiteBase:
  override def testIda: IDA = Replication(3, 3)

  atest("a writeThreshold == width pool still migrates, one store at a time"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val boot = net.storageDeviceId
    @volatile var maxInFlight = 0

    // Sample the source device until the task completes, recording the most stores ever
    // TransferringOut together.
    def sample(task: MigratePoolToSetDurableTask): Future[Unit] =
      if task.completed.isCompleted then
        Future.unit
      else
        countTransferringOut(boot).flatMap: n =>
          maxInFlight = math.max(maxInFlight, n)
          sleep(Duration(10, MILLISECONDS)).flatMap(_ => sample(task))

    for
      targetSetId <- targetWithSecondDevice("full-width-target")
      _ <- client.migratePoolToSet(poolId, targetSetId)
      _ <- waitForTransactionsToComplete()

      task <- taskForEnrolled(poolId)
      sampling = sample(task)
      _ <- driveUntilComplete(task, targetSetId, Duration(120000, MILLISECONDS))
      _ <- sampling
      poolState <- client.getStoragePoolState(poolId)
    yield
      maxInFlight should be(1)
      poolState.stores.size should be(3)
      poolState.stores.foreach: entry =>
        entry.storageDeviceId should be(net.secondDeviceId)
      poolState.migration.get.status should be(StoragePoolState.MigrationStatus.Complete)

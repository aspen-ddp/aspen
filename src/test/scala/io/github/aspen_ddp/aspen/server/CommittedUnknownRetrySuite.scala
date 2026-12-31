package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.{GossipListener, RegisteredTypeFactory}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceSetId, StorageDeviceState,
                                                  StoragePoolGroupState}
import io.github.aspen_ddp.aspen.common.network.{CheckStorageDevice, Read, ReadResponse, StoreMoved}
import io.github.aspen_ddp.aspen.common.objects.{ObjectPointer, ReadError}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionDescription
import io.github.aspen_ddp.aspen.common.util.byte2uuid
import io.github.aspen_ddp.aspen.compute.systemtask.{CountingSystemTask, SystemTaskWakeup}
import io.github.aspen_ddp.aspen.server.host.DeviceMetadata.{RebuildOutcome, TransferOutcome}
import io.github.aspen_ddp.aspen.server.store.backend.RocksDBConfig

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future, Promise}

/** paxos-transactions 10.11 (retried unknowns): a retried call whose earlier attempt committed but was reported
  * TransactionOutcomeUnknown recognizes its own commit. Each test has the stores commit the call's transaction while
  * the client is told Unknown (TestNetwork.reportCommitAsUnknown), and checks the call ends as it would have had the
  * client heard Committed: the same result, nothing done twice, no false error
  */
class CommittedUnknownRetrySuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] = List(CountingSystemTask)

  private val storeId = StoreId(PoolId.BootstrapPoolId, 1)

  /** The transactions that allocate an object: the creates and the system-task enrollments */
  private def allocates(txd: TransactionDescription): Boolean = txd.allocatingObjects.nonEmpty

  private def touches(ptr: ObjectPointer)(txd: TransactionDescription): Boolean =
    txd.allReferencedObjectsSet.exists(_.id == ptr.id)

  private def takeNudges(): List[CheckStorageDevice] =
    net.takeCapturedHostMessages().collect:
      case m: CheckStorageDevice => m

  /** The bootstrap host's executor root is in place: its creation is the only background transaction that
    * allocates, so after this `allocates` matches only the call under test */
  private def ready(): Future[Unit] =
    given ExecutionContext = executionContext
    net.smgr.getTaskExecutor().flatMap(_ => waitForTransactionsToComplete())

  private def retryCreates(): Unit = client.asInstanceOf[TestNetwork.TClient].retryCreates = true

  atest("createSystemDurableTask reported Unknown enrolls one task"):
    given ExecutionContext = executionContext
    for
      _ <- ready()
      _ = net.reportCommitAsUnknown(allocates)
      _ <- client.createSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(0))
      _ <- waitForTransactionsToComplete()
      enrolled <- enrolledTasks()
    yield
      net.pendingUnknownCommits should be(0)
      enrolled.size should be(1)

  atest("failStorageDevice reported Unknown enrolls one task and does not fail"):
    given ExecutionContext = executionContext
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(allocates)
      _ <- client.failStorageDevice(net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      enrolled <- enrolledTasks()
    yield
      net.pendingUnknownCommits should be(0)
      enrolled.size should be(1)

  atest("transferStore reported Unknown succeeds and nudges the destination"):
    given ExecutionContext = executionContext
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      dstPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = takeNudges()
      _ = net.reportCommitAsUnknown(touches(dstPtr))
      _ <- client.transferStore(storeId, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      nudges = takeNudges()
      src <- client.getStorageDeviceState(StorageDeviceId.BootstrapStorageDeviceId)
      dst <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      src.stores(storeId).status should be(StorageDeviceState.StoreStatus.TransferringOut)
      dst.stores(storeId).status should be(StorageDeviceState.StoreStatus.TransferringIn)
      dst.stores(storeId).transferId should be(src.stores(storeId).transferId)
      nudges.map(_.deviceId) should be(List(net.secondDeviceId))

  // The transfer did start, whatever became of the migration since: reporting it refused would be wrong
  atest("a migration's transfer start reported Unknown succeeds though the pool is retargeted before the retry"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      targetId <- client.createStorageDeviceSet("target", level = 0, parent = None)
      _ <- client.migratePoolToSet(poolId, targetId)
      _ <- waitForTransactionsToComplete()
      migration <- client.getStoragePoolState(poolId).map(_.migration)
      dstPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = takeNudges()
      _ = net.reportCommitAsUnknown(touches(dstPtr))
      _ = tclient.beforeRetry = _ =>
        tclient.beforeRetry = _ => Future.unit
        client.migratePoolToSet(poolId, StorageDeviceSetId.BootstrapStorageDeviceSetId)
      _ <- client.startTransfer(storeId, net.secondDeviceId, migration)
      nudges = takeNudges()
      pool <- client.getStoragePoolState(poolId)
      src <- client.getStorageDeviceState(StorageDeviceId.BootstrapStorageDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      pool.migration should not be migration
      src.stores(storeId).status should be(StorageDeviceState.StoreStatus.TransferringOut)
      nudges.map(_.deviceId) should be(List(net.secondDeviceId))

  atest("abortStoreTransfer reported Unknown reports the rollback and sends its nudges"):
    given ExecutionContext = executionContext
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(storeId, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      dstPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = takeNudges()
      _ = net.reportCommitAsUnknown(touches(dstPtr))
      rolledBack <- client.abortStoreTransfer(storeId)
      nudges = takeNudges()
      src <- client.getStorageDeviceState(StorageDeviceId.BootstrapStorageDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      rolledBack should be(true)
      src.stores(storeId).status should be(StorageDeviceState.StoreStatus.Active)
      nudges.map(_.deviceId).toSet should be(Set(StorageDeviceId.BootstrapStorageDeviceId, net.secondDeviceId))

  atest("createHost reported Unknown returns the host rather than KeyAlreadyExists"):
    given ExecutionContext = executionContext
    retryCreates()
    val hostId = HostId(UUID.randomUUID())
    for
      _ <- ready()
      _ = net.reportCommitAsUnknown(allocates)
      created <- client.createHost("unknown-host", "127.0.0.1", 5850, 5851, 5852, hostId)
      state <- client.getHostState(hostId)
    yield
      net.pendingUnknownCommits should be(0)
      created should be(hostId)
      state.name should be("unknown-host")

  atest("createAllocationGroup reported Unknown returns the group rather than KeyAlreadyExists"):
    given ExecutionContext = executionContext
    retryCreates()
    for
      _ <- ready()
      _ = net.reportCommitAsUnknown(allocates)
      groupId <- client.createAllocationGroup("unknown-group", 0, ida = Some(Replication(3, 2)))
      state <- client.getAllocationGroupState(groupId)
    yield
      net.pendingUnknownCommits should be(0)
      state.name should be("unknown-group")

  atest("createStoragePoolGroup reported Unknown returns the pool group and assigns it once"):
    given ExecutionContext = executionContext
    retryCreates()
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- ready()
      allocationGroupId <- client.createAllocationGroup("assigned", 0, ida = Some(Replication(3, 2)))
      _ <- waitForTransactionsToComplete()
      _ = net.reportCommitAsUnknown(allocates)
      groupId <- client.createStoragePoolGroup("unknown-pool-group", "testing", Replication(3, 2), None,
                   RocksDBConfig(), setId, 0L, allocationGroups = List(allocationGroupId))
      state <- client.getStoragePoolGroupState(groupId)
      listed <- client.listStoragePoolGroups()
      set <- client.getStorageDeviceSetState(setId)
      allocationGroup <- client.getAllocationGroupState(allocationGroupId)
    yield
      net.pendingUnknownCommits should be(0)
      state.name should be("unknown-pool-group")
      listed.count(_._1 == "unknown-pool-group") should be(1)
      set.poolGroups.count(_ == groupId) should be(1)
      allocationGroup.poolGroups should be(List(groupId))

  atest("createStoragePool reported Unknown creates one pool, uses one number and nudges its stores' hosts"):
    given ExecutionContext = executionContext
    retryCreates()
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- ready()
      allocationGroupId <- client.createAllocationGroup("joined", 0, ida = Some(Replication(3, 2)))
      _ <- waitForTransactionsToComplete()
      groupId <- client.createStoragePoolGroup("unknown", "testing", Replication(3, 2), None, RocksDBConfig(), setId, 0L,
                   allocationGroups = List(allocationGroupId))
      _ <- waitForTransactionsToComplete()
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      _ = takeNudges()
      _ = net.reportCommitAsUnknown(txd => allocates(txd) && touches(groupPtr)(txd))
      poolId <- client.createStoragePool(groupId)
      nudges = takeNudges()
      group <- client.getStoragePoolGroupState(groupId)
      pool <- client.getStoragePoolState(poolId)
      listed <- client.listStoragePools()
      set <- client.getStorageDeviceSetState(setId)
      allocationGroup <- client.getAllocationGroupState(allocationGroupId)
    yield
      net.pendingUnknownCommits should be(0)
      group.pools should be(List(poolId))
      group.nextSequence should be(2)
      pool.name should be("unknown-1")
      listed.filter(_._1.startsWith("unknown-")) should be(List("unknown-1" -> poolId))
      set.assignedPools.count(_ == poolId) should be(1)
      allocationGroup.members.map(_.uuid) should be(List(poolId.uuid))
      nudges.map(_.deviceId) should be(List(StorageDeviceId.BootstrapStorageDeviceId))

  atest("createStoragePool reported Unknown succeeds though the hosts to nudge can't be looked up"):
    given ExecutionContext = executionContext
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    retryCreates()
    for
      _ <- ready()
      groupId <- client.createStoragePoolGroup("unknown", "testing", Replication(3, 2), None, RocksDBConfig(),
                   StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      _ <- waitForTransactionsToComplete()
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      devicePtr <- client.getStorageDevicePointer(StorageDeviceId.BootstrapStorageDeviceId)
      failing = ConcurrentHashMap.newKeySet[UUID]()
      failures = AtomicInteger(0)
      // Every store answers the retry's reads of the device with an error
      _ = tclient.beforeRetry = _ =>
        net.observeRead = (r: Read) => if r.objectPointer.id == devicePtr.id then failing.add(r.readUUID)
        net.dropClientResponse =
          case r: ReadResponse if failing.contains(r.readUUID) && r.result.isRight =>
            failures.incrementAndGet()
            client.receiveClientResponse(r.copy(result = Left(ReadError.ObjectNotFound)))
            true
          case _ => false
        Future.unit
      _ = net.reportCommitAsUnknown(txd => allocates(txd) && touches(groupPtr)(txd))
      poolId <- client.createStoragePool(groupId)
      group <- client.getStoragePoolGroupState(groupId)
    yield
      net.pendingUnknownCommits should be(0)
      failures.get should be > 0
      group.pools should be(List(poolId))

  atest("a change of a pool group's assignments reported Unknown is made once and enrolls one task"):
    given ExecutionContext = executionContext
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- ready()
      allocationGroupId <- client.createAllocationGroup("assigned", 0, ida = Some(Replication(3, 2)))
      targetId <- client.createStorageDeviceSet("target", level = 0, parent = None)
      groupId <- client.createStoragePoolGroup("unknown", "testing", Replication(3, 2), None, RocksDBConfig(), setId, 0L)
      _ <- waitForTransactionsToComplete()
      _ <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      // Before the retry, the task enrolled by the attempt finishes: a retry that made the change again would enroll
      // another
      _ = tclient.beforeRetry = _ =>
        client.transactUntilSuccessful: tx =>
          client.read(groupPtr).map: dos =>
            val group = StoragePoolGroupState(dos)
            group.updateTaskRunning should be(true)
            tx.overwrite(groupPtr, dos.revision, DataBuffer(group.copy(updateTaskRunning = false).toBytes))
      unknown = (change: () => Future[Unit]) =>
        net.reportCommitAsUnknown(txd => allocates(txd) && touches(groupPtr)(txd))
        for
          _ <- change()
          _ <- waitForTransactionsToComplete()
          enrolled <- enrolledTasks()
          group <- client.getStoragePoolGroupState(groupId)
          allocationGroup <- client.getAllocationGroupState(allocationGroupId)
          target <- client.getStorageDeviceSetState(targetId)
        yield
          net.pendingUnknownCommits should be(0)
          group.updateTaskRunning should be(false)
          (enrolled.size, group.allocationGroups, allocationGroup.poolGroups, group.storageDeviceSet, target.poolGroups)
      assigned <- unknown(() => client.assignPoolGroup(groupId, allocationGroupId))
      unassigned <- unknown(() => client.unassignPoolGroup(groupId, allocationGroupId))
      moved <- unknown(() => client.movePoolGroupToSet(groupId, targetId))
    yield
      assigned should be((1, List(allocationGroupId), List(groupId), setId, Nil))
      unassigned should be((2, Nil, Nil, setId, Nil))
      moved should be((3, Nil, Nil, targetId, List(groupId)))

  atest("a host whose executor root insert is reported Unknown still starts its executor"):
    given ExecutionContext = executionContext
    retryCreates()
    val hostId = HostId(new UUID(1, 1)) // the id TestNetwork.newHost gives its first host
    for
      _ <- ready()
      _ <- client.createHost("second-host", "127.0.0.1", 5860, 5861, 5862, hostId)
      hostPtr <- client.getHostPointer(hostId)
      _ = net.reportCommitAsUnknown(touches(hostPtr))
      host = net.newHost()
      _ <- awaitExecutor(host, System.nanoTime() + 10_000_000_000L)
      kvos <- client.read(hostPtr)
    yield
      net.pendingUnknownCommits should be(0)
      kvos.contents.contains(io.github.aspen_ddp.aspen.common.metadata.HostState.TaskExecutorRootKey) should be(true)

  /** Drives the network until `host`'s task executor is ready, failing past `deadline` rather than hanging */
  private def awaitExecutor(host: io.github.aspen_ddp.aspen.server.Host, deadline: Long): Future[Unit] =
    given ExecutionContext = executionContext
    // A newHost is not among the hosts net.handleEvents drives
    host.testingOnlyHandleEvents()
    net.handleEvents()
    if host.getTaskExecutor().isCompleted then Future.unit
    else if System.nanoTime() > deadline then Future.failed(new AssertionError("the host's executor never started"))
    else
      val p = scala.concurrent.Promise[Unit]()
      client.backgroundTaskManager.schedule(scala.concurrent.duration.Duration(20, "ms"))(p.success(()))
      p.future.flatMap(_ => awaitExecutor(host, deadline))

  atest("a transfer completion reported Unknown still announces the move"):
    given ExecutionContext = executionContext
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(storeId, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      poolPtr <- client.getStoragePoolPointer(PoolId.BootstrapPoolId)
      _ = takeNudges()
      _ = net.takeCapturedGossip()
      _ = net.reportCommitAsUnknown(touches(poolPtr))
      outcome <- net.smgr.control.metadata.updateStateForTransferredStore(storeId,
                   StorageDeviceId.BootstrapStorageDeviceId, net.secondDeviceId, net.smgr.gossipRetransmitter)
      nudges = takeNudges()
      moves = net.takeCapturedGossip().collect { case m: StoreMoved => m }
    yield
      net.pendingUnknownCommits should be(0)
      outcome should be(TransferOutcome.PoolRepointed)
      moves.map(_.storeId) should be(List(storeId))
      nudges.map(_.deviceId) should be(List(StorageDeviceId.BootstrapStorageDeviceId))

  atest("a transfer completion wakes the migration task only if the pool is migrating"):
    given ExecutionContext = executionContext
    val second = StoreId(storeId.poolId, (storeId.poolIndex + 1).toByte)
    @volatile var woken: List[UUID] = Nil
    val wokenOnce = Promise[Unit]()
    client.registerGossipListener(new GossipListener:
      val messageTypes: Set[UUID] = Set(SystemTaskWakeup.MessageType)
      def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
        woken ::= byte2uuid(data)
        wokenOnce.trySuccess(()))
    def move(sid: StoreId): Future[Unit] =
      for
        _ <- client.transferStore(sid, net.secondDeviceId)
        _ <- waitForTransactionsToComplete()
        outcome <- net.smgr.control.metadata.updateStateForTransferredStore(sid,
                     StorageDeviceId.BootstrapStorageDeviceId, net.secondDeviceId, net.smgr.gossipRetransmitter)
        _ <- waitForTransactionsToComplete()
      yield outcome should be(TransferOutcome.PoolRepointed)
    def sentWakeups() = net.takeCapturedClientGossip().filter(_.messageType == SystemTaskWakeup.MessageType)
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- move(storeId)
      sentBefore = sentWakeups()
      wokenBefore = woken
      target <- client.createStorageDeviceSet("target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.migratePoolToSet(storeId.poolId, target)
      _ <- waitForTransactionsToComplete()
      _ <- move(second)
      _ <- within(60.seconds, "The wake-up")(wokenOnce.future)
    yield
      sentBefore should be(Nil)
      wokenBefore should be(Nil)
      // To the other hosts, and to this one
      sentWakeups().map(g => byte2uuid(g.data)) should be(List(storeId.poolId.uuid))
      woken should be(List(storeId.poolId.uuid))

  atest("a rebuild completion reported Unknown still gossips the store online"):
    given ExecutionContext = executionContext
    @volatile var online: List[StoreId] = Nil
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.secondDeviceId)(_.setStoreEntry(storeId, StorageDeviceState.StoreStatus.Rebuilding, None))
      devPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = net.reportCommitAsUnknown(touches(devPtr))
      outcome <- net.smgr.control.metadata.markRebuiltStoreActive(net.secondDeviceId, storeId, None,
                   s => online = s :: online)
      dev <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      outcome should be(RebuildOutcome.Adopt)
      dev.stores(storeId).status should be(StorageDeviceState.StoreStatus.Active)
      online should be(List(storeId))

  atest("a rebuild completion reported Unknown keeps the copy whose entry has moved on since (RB-W15)"):
    given ExecutionContext = executionContext
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    @volatile var entryMoved = false
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.secondDeviceId)(_.setStoreEntry(storeId, StorageDeviceState.StoreStatus.Rebuilding, None))
      devPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = net.reportCommitAsUnknown(touches(devPtr))
      // Between the attempt that committed Active and its retry, a transfer takes the now Active entry out
      _ = tclient.beforeRetry =
        case _: io.github.aspen_ddp.aspen.client.TransactionOutcomeUnknown if !entryMoved =>
          entryMoved = true
          setDeviceState(net.secondDeviceId)(_.setStoreEntry(storeId, StorageDeviceState.StoreStatus.TransferringOut,
                                                             Some(net.thirdDeviceId)))
        case _ => Future.unit
      outcome <- net.smgr.control.metadata.markRebuiltStoreActive(net.secondDeviceId, storeId, None, _ => ())
      _ = tclient.beforeRetry = _ => Future.unit
      dev <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      entryMoved should be(true)
      dev.stores(storeId).status should be(StorageDeviceState.StoreStatus.TransferringOut)
      // Not Discard: the earlier attempt may have made the copy the owner's, and the transfer is shipping it
      outcome should be(RebuildOutcome.Unconfirmed)

  atest("replaceRebuild reported Unknown succeeds and sends its nudges"):
    given ExecutionContext = executionContext
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(StorageDeviceId.BootstrapStorageDeviceId)(
             _.setStoreEntry(storeId, StorageDeviceState.StoreStatus.Rebuilding, None))
      dstPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = takeNudges()
      _ = net.reportCommitAsUnknown(touches(dstPtr))
      _ <- client.replaceRebuild(storeId, net.secondDeviceId)
      nudges = takeNudges()
      pool <- client.getStoragePoolState(PoolId.BootstrapPoolId)
      dst <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      pool.stores(storeId.poolIndex).storageDeviceId should be(net.secondDeviceId)
      dst.stores(storeId).status should be(StorageDeviceState.StoreStatus.Rebuilding)
      nudges.map(_.deviceId).toSet should be(Set(StorageDeviceId.BootstrapStorageDeviceId, net.secondDeviceId))

  atest("a rebuild request reported Unknown still checks its device at once"):
    given ExecutionContext = executionContext
    // A store of no pool, on a device the host has not loaded: the device check that follows a request marks it
    // offline, which is how the check is observed
    val lost = StoreId(PoolId(UUID.randomUUID()), 0)
    val router = net.smgr.control.router
    for
      _ <- ready()
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.secondDeviceId)(_.setStoreEntry(lost, StorageDeviceState.StoreStatus.Active, None))
      devPtr <- client.getStorageDevicePointer(net.secondDeviceId)
      _ = net.reportCommitAsUnknown(touches(devPtr))
      _ = net.smgr.control.rebuilds.requestRebuild(net.secondDeviceId, lost)
      _ <- pollUntil(System.nanoTime() + 10_000_000_000L)(router.silentStores.contains(lost))
      dev <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      net.pendingUnknownCommits should be(0)
      dev.stores(lost).status should be(StorageDeviceState.StoreStatus.Rebuilding)
      router.silentStores should contain(lost)

  /** Drives the network until `condition` holds or `deadline` (System.nanoTime) passes, waiting in real time between
    * rounds for work the client schedules on its background timer, such as a retry's backoff */
  private def pollUntil(deadline: Long)(condition: => Boolean): Future[Unit] =
    given ExecutionContext = executionContext
    net.handleEvents()
    if condition || System.nanoTime() > deadline then Future.unit
    else
      val p = scala.concurrent.Promise[Unit]()
      client.backgroundTaskManager.schedule(scala.concurrent.duration.Duration(10, "ms"))(p.success(()))
      p.future.flatMap(_ => waitForTransactionsToComplete()).flatMap(_ => pollUntil(deadline)(condition))

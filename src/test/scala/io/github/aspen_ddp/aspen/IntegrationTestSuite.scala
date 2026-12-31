package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.{AspenClient, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, PutRequirement, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle, SizeLimits}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceSetId, StorageDeviceState,
                                                  StoragePoolGroupId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.metadata.management.UpdatePoolGroupDurableTask
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.network.ServiceMessage
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, long2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, DurableTaskPointer, ServiceEntry}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{MessageForSystemTask, SystemTaskExecutorService, SystemTaskMessage, SystemTaskServiceState}
import io.github.aspen_ddp.aspen.server.host.{HostThreading, LockstepThreading}
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, RocksDBConfig}
import org.scalatest.{FutureOutcome, Tag, compatible}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration, MILLISECONDS}

class IntegrationTestSuite  extends AsyncFunSuite with Matchers { //with BeforeAndAfter {
  var net: TestNetwork = scala.compiletime.uninitialized
  var client: AspenClient = scala.compiletime.uninitialized
  var radicle: KeyValueObjectPointer = scala.compiletime.uninitialized
  var testName: String = "NO_TEST"

  /** Override to supply additional type factories to the TestNetwork's TypeRegistry. */
  def userTypeFactories: List[RegisteredTypeFactory] = Nil

  /** Override to bootstrap the test network with a different IDA. The store count follows the
    * width, so no other change is needed to run a suite against a wider pool. */
  def testIda: IDA = Replication(3, 2)

  /** The IDA of the test named `name`. Override to change it for some tests only */
  def testIdaFor(name: String): IDA = testIda

  /** Override to give the bootstrap pool a maxSliceSize. */
  def testPoolMaxSliceSize: Option[Int] = None

  /** Override to give the bootstrap pool's backend a maxSliceSize (RocksDBConfig.maxSliceSize). */
  def testBackendMaxSliceSize: Option[Int] = None

  /** Override to give every store an explicit effective slice size limit, to model misconfigured stores. None (the
    * default) derives it as Host does: see testStoreMaxSliceSizeFor
    */
  def testStoreMaxSliceSize: Option[Long] = None

  /** Every store's effective slice size limit (what Host derives from the store config file) in the test named
    * `name`: testStoreMaxSliceSize when set, else the smaller of the pool and backend limits clamped to the global
    * object cap under that test's IDA (testIdaFor), as Host computes it
    */
  def testStoreMaxSliceSizeFor(name: String): Option[Long] =
    testStoreMaxSliceSize.orElse(Some(SizeLimits.clampSliceSize(testIdaFor(name),
      (testPoolMaxSliceSize.toList ++ testBackendMaxSliceSize.toList).minOption).toLong))

  /** Override to run the TestNetwork's bootstrap host on another threading than lockstep (ThreadedHostSuite). */
  def testThreading: ExecutionContext => HostThreading = new LockstepThreading(_)

  /** Override to give the TestNetwork's bootstrap host CRL recovery, recovery drivers or a shorter heartbeat */
  def testHostOptions: TestNetwork.HostOptions = TestNetwork.HostOptions()

  /** The host options of the test named `name`. Override to change them for some tests only */
  def testHostOptionsFor(name: String): TestNetwork.HostOptions = testHostOptions

  def subFixtureSetup(): Unit = {}
  def subFixtureTeardown(): Unit = ()

  inline def atest(testName: String, testTags: Tag*)(testFun: => Future[compatible.Assertion]): Unit = {
    test(testName, testTags*):
      testFun.flatMap: result =>
        net.waitForTransactionsToComplete().map: _ =>
          result
  }

  override def withFixture(test: NoArgAsyncTest): FutureOutcome = {
    net = new TestNetwork(executionContext, userTypeFactories, testIdaFor(test.name), testPoolMaxSliceSize,
      testStoreMaxSliceSizeFor(test.name), testBackendMaxSliceSize, testThreading, testHostOptionsFor(test.name))
    client = net.client
    testName = test.name
    radicle = net.radicle
    client.setSystemAttribute("unittest.name", test.name)

    subFixtureSetup()

    complete {
      super.withFixture(test)
    } lastly {

      subFixtureTeardown()
      net.stopDrivingHeartbeat()
      client.shutdown()

      net = null
      client = null
      radicle = null
      testName = "NO_TEST"
    }
  }

  def waitForTransactionsToComplete(): Future[Unit] = net.waitForTransactionsToComplete()

  def handleEvents(): Unit = net.handleEvents()

  /** Fails the test instead of hanging it when `f` does not complete within `limit` (real time) */
  def within[T](limit: FiniteDuration, what: String)(f: Future[T]): Future[T] =
    Future.firstCompletedOf(List(f, client.after(limit).map(_ => fail(s"$what did not complete within $limit"))))

  /** A new pool named `<name>-1`, the only one of a new pool group `name` with these settings and assignments. Nothing
    * serves its stores: see LaggingStores.servedPool.
    *
    * The parameters are those of `AspenClient.createStoragePoolGroup`. A test that needs its other ones, or more pools
    * in the pool group, calls that and `createStoragePool` itself
    */
  def newPool(name: String,
              ida: IDA,
              maxSliceSize: Option[Int] = None,
              backendConfig: BackendConfig = RocksDBConfig(),
              storageDeviceSet: StorageDeviceSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId,
              allocationGroups: List[AllocationGroupId] = Nil,
              isMetadataPool: Boolean = false,
              metadataGroup: Option[AllocationGroupId] = None): Future[PoolId] =
    given ExecutionContext = executionContext
    for
      groupId <- client.createStoragePoolGroup(name, "testing", ida, maxSliceSize, backendConfig, storageDeviceSet,
        maximumStoreSize = 0L, isMetadataPool = isMetadataPool, metadataGroup = metadataGroup,
        allocationGroups = allocationGroups)
      _ <- waitForTransactionsToComplete()
      poolId <- client.createStoragePool(groupId)
    yield poolId

  /** Brings the pools of a pool group into line with its allocation groups, after `AspenClient.assignPoolGroup` or
    * `unassignPoolGroup`: no host of a TestNetwork runs the task that these enroll, so this runs it to completion and
    * then removes it, as a host would. Does nothing if none is enrolled.
    *
    * It is only for changes of allocation groups. After `movePoolGroupToSet` the task also waits for the migrations it
    * starts, which are tasks themselves, and for their transfers. Nothing here drives those, so this would fail after a
    * minute. UpdatePoolGroupSuite and MigratePoolToSetSuite drive them themselves
    */
  def runPoolGroupUpdate(groupId: StoragePoolGroupId): Future[Unit] =
    given ExecutionContext = executionContext

    def run(taskId: UUID, statePtr: KeyValueObjectPointer): Future[Unit] =
      val task = new UpdatePoolGroupDurableTask(DurableTaskPointer(statePtr), client, groupId, 50.millis)
      within(60.seconds, s"The update of pool group ${groupId.uuid}")(task.completed)
        .andThen(_ => task.stop())
        .flatMap(_ => removeSystemTask(taskId, statePtr))

    for
      // An ordinary read can miss a change that has only just been committed
      _ <- waitForTransactionsToComplete()
      enrolled <- enrolledPoolGroupUpdates()
      _ <- enrolled.collect { case (taskId, statePtr, `groupId`) => (taskId, statePtr) }
        .foldLeft(Future.unit)((previous, task) => previous.flatMap(_ => run(task._1, task._2)))
      _ <- waitForTransactionsToComplete()
    yield ()

  /** The enrolled system tasks: task id and state object */
  private[aspen] def enrolledTasks(): Future[List[(UUID, KeyValueObjectPointer)]] =
    given ExecutionContext = executionContext
    systemTaskServiceState().flatMap(SystemTaskServiceState.scan(client, _))

  /** The enrolled system tasks of one type: task id, state object, and the id the task is for, which its state holds
    * under `idKey`
    */
  private[aspen] def enrolledOf(factory: DurableTaskFactory, idKey: Key)
  : Future[List[(UUID, KeyValueObjectPointer, UUID)]] =
    given ExecutionContext = executionContext
    for
      enrolled <- enrolledTasks()
      states <- Future.sequence(enrolled.map((_, ptr) => client.read(ptr)))
    yield enrolled.zip(states).collect:
      case ((taskId, ptr), kvos)
        if byte2uuid(kvos.contents(SimpleTaskExecutor.TaskTypeKey).value.bytes) == factory.typeUUID =>
          (taskId, ptr, byte2uuid(kvos.contents(idKey).value.bytes))

  /** The enrolled UpdatePoolGroupDurableTasks: task id, state object and pool group */
  private[aspen] def enrolledPoolGroupUpdates(): Future[List[(UUID, KeyValueObjectPointer, StoragePoolGroupId)]] =
    given ExecutionContext = executionContext
    enrolledOf(UpdatePoolGroupDurableTask, UpdatePoolGroupDurableTask.GroupIdKey)
      .map(_.map((taskId, ptr, groupId) => (taskId, ptr, StoragePoolGroupId(groupId))))

  private def systemTaskServiceState(): Future[KeyValueObjectPointer] =
    given ExecutionContext = executionContext
    TieredKeyValueList(client, KVObjectRootManager(client, Radicle.ServicesTreeKey, Radicle.pointer))
      .get(Key(SystemTaskExecutorService.ServiceUUID))
      .map(vs => ServiceEntry.decode(vs.get.value.bytes).statePointer)

  /** Records the bootstrap host as the owner of the SystemTaskExecutorService, without running it: messages for the
    * service are then sent, and captured (`takeSystemTaskMessages`)
    */
  private[aspen] def claimSystemTaskService(): Future[Unit] =
    given ExecutionContext = executionContext
    val tree = TieredKeyValueList(client, KVObjectRootManager(client, Radicle.ServicesTreeKey, Radicle.pointer))
    val key = Key(SystemTaskExecutorService.ServiceUUID)
    for
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             tree.get(key).map(_.get).flatMap: vs =>
               val claimed = ServiceEntry.decode(vs.value.bytes).copy(hostId = HostId.BootstrapHostId.uuid,
                 leaseExpiry = HLCTimestamp(HLCTimestamp.now.asLong + (1.day.toMillis << 16)))
               tree.set(key, Value(claimed.encode()), PutRequirement.AtRevision(vs.revision))
      _ <- waitForTransactionsToComplete()
    yield ()

  /** Removes all captured host messages, and results in the ids of the tasks that those from
    * `AspenClient.sendSystemTaskMessage` are for */
  private[aspen] def takeSystemTaskMessages(): List[UUID] =
    net.takeCapturedHostMessages().collect:
      case m: ServiceMessage if m.serviceUUID == SystemTaskExecutorService.ServiceUUID =>
        SystemTaskMessage.decode(m.encodedContent)
    .collect:
      case m: MessageForSystemTask => m.taskId

  /** What SystemTaskRunner does once an enrolled task has completed */
  private def removeSystemTask(taskId: UUID, statePtr: KeyValueObjectPointer): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        servicePtr <- systemTaskServiceState()
        kvos <- client.read(statePtr)
        _ <- SystemTaskServiceState.removeInTx(client, servicePtr, taskId)
      yield tx.setRefcount(statePtr, kvos.refcount, kvos.refcount.decrement())

  /** Rewrite one device's state object in a single revision-guarded transaction. Metadata only:
    * no Host reacts to it. */
  def setDeviceState(id: StorageDeviceId)(f: StorageDeviceState => StorageDeviceState): Future[Unit] =
    given scala.concurrent.ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStorageDevicePointer(id)
        kvos <- client.read(ptr)
      yield
        val updated = f(StorageDeviceState(kvos))
        tx.update(ptr, None, None,
          List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
          List(Insert(StorageDeviceState.StateKey, updated.encode())))

  /** Record `size` as the store's size in its pool's per-store usage accounting, as the host's
    * usage tracker would. A store index no host reports on keeps the tracker from overwriting it. */
  def setStoreSize(storeId: StoreId, size: Long): Future[Unit] =
    given scala.concurrent.ExecutionContext = executionContext
    val key = StoragePoolState.getStoreUsageKey(storeId.poolIndex)
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolPointer(storeId.poolId)
        kvos <- client.read(ptr)
      yield
        tx.replaySafe("test")
        val req = kvos.contents.get(key) match
          case Some(vs) => KeyRevision(key, vs.revision)
          case None => DoesNotExist(key)
        tx.update(ptr, None, None, List(req), List(Insert(key, long2byte(size))))

  /** Writes what shutdownStorageDevice writes -- Active stores Offline, the device ShuttingDown --
    * without its pool write-threshold check. For tests whose device holds a pool's only stores,
    * such as the bootstrap device, which the real request refuses to shut down. No nudge. */
  def forceShuttingDown(id: StorageDeviceId): Future[Unit] =
    setDeviceState(id)(_.withActiveStoresOffline.copy(status = StorageDeviceState.DeviceStatus.ShuttingDown))

}

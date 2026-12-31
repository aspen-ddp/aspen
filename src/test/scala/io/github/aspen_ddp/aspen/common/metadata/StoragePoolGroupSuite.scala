package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.{HeldPrepares, IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.{AllocationError, AspenClient}
import io.github.aspen_ddp.aspen.client.internal.allocation.{FsifIndexAllocationStrategy, FsifIndexPartition}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.metadata.management.UpdateAllocationGroupUsageTask
import io.github.aspen_ddp.aspen.common.network.{Codec, Read}
import io.github.aspen_ddp.aspen.common.objects.{KeyAlreadyExists, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.compute.DurableTaskPointer
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, FsifConfig, RocksDBConfig}
import org.scalatest.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}
import scala.reflect.ClassTag

class StoragePoolGroupCodecSuite extends AnyFunSuite with Matchers:

  private def full(backendConfig: BackendConfig): StoragePoolGroupState = StoragePoolGroupState(
    groupId = StoragePoolGroupId(UUID.randomUUID()),
    name = "file-content",
    purpose = "Contents of user files. Large objects, appended to",
    ida = RandomAccessReedSolomon(5, 3, 4, 4096),
    maxSliceSize = Some(100_000),
    backendConfig = backendConfig,
    maximumStoreSize = 1L << 40,
    isMetadataPool = true,
    metadataGroup = Some(AllocationGroupId(UUID.randomUUID())),
    allocationBitmaps = 7,
    storageDeviceSet = StorageDeviceSetId(UUID.randomUUID()),
    allocationGroups = List.fill(2)(AllocationGroupId(UUID.randomUUID())),
    pools = List.fill(3)(PoolId(UUID.randomUUID())),
    nextSequence = 4,
    updateTaskRunning = true)

  test("a pool group with a RocksDB backend round-trips with every field set"):
    val state = full(RocksDBConfig(Some(50_000)))
    StoragePoolGroupState(state.toBytes) should be(state)

  test("a pool group with an FSIF backend round-trips with every field set"):
    val state = full(FsifConfig(65_536, 200_000))
    StoragePoolGroupState(state.toBytes) should be(state)

  test("a pool group with its optional fields unset round-trips"):
    val state = full(RocksDBConfig()).copy(maxSliceSize = None, metadataGroup = None, isMetadataPool = false,
      allocationGroups = Nil, pools = Nil, updateTaskRunning = false)
    StoragePoolGroupState(state.toBytes) should be(state)

  test("declaredMaxSliceSize is the smaller of the pool group's and the backend's limits"):
    def declared(own: Option[Int], backend: Option[Int]) =
      full(RocksDBConfig(backend)).copy(maxSliceSize = own).declaredMaxSliceSize
    declared(Some(2000), Some(1000)) should be(Some(1000))
    declared(Some(1000), Some(2000)) should be(Some(1000))
    declared(None, Some(1000)) should be(Some(1000))
    declared(Some(1000), None) should be(Some(1000))
    declared(None, None) should be(None)

  test("pools, allocation groups and device sets round-trip their pool groups"):
    val ids = List.fill(2)(StoragePoolGroupId(UUID.randomUUID()))
    val pool = StoragePoolState(PoolId(UUID.randomUUID()), "p", Replication(3, 2), None, Array.empty, RocksDBConfig(),
      StorageDeviceSetId(UUID.randomUUID()), ids.head)
    StoragePoolState(pool.encode()) should be(pool)
    pool.copy(poolGroup = ids.last) should not be pool
    a[NoSuchElementException] should be thrownBy Codec.decode(Codec.encode(pool).clearPoolGroup)

    val allocationGroup = AllocationGroupState(AllocationGroupId(UUID.randomUUID()), 0, "g", Nil, Nil, poolGroups = ids)
    AllocationGroupState(allocationGroup.toBytes) should be(allocationGroup)

    val set = StorageDeviceSetState(StorageDeviceSetId(UUID.randomUUID()), "s", 0, None, Nil, Nil, Nil, poolGroups = ids)
    StorageDeviceSetState(set.toBytes) should be(set)

class StoragePoolGroupSuite extends IntegrationTestSuite:

  private val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
  private val ida = Replication(3, 2)

  private def create(name: String,
                     purpose: String = "testing",
                     ida: IDA = ida,
                     maxSliceSize: Option[Int] = None,
                     backendConfig: BackendConfig = RocksDBConfig(),
                     storageDeviceSet: StorageDeviceSetId = setId,
                     isMetadataPool: Boolean = false,
                     metadataGroup: Option[AllocationGroupId] = None,
                     allocationBitmaps: Option[Int] = None,
                     allocationGroups: List[AllocationGroupId] = Nil): Future[StoragePoolGroupId] =
    given ExecutionContext = executionContext
    for
      groupId <- client.createStoragePoolGroup(name, purpose, ida, maxSliceSize, backendConfig, storageDeviceSet, 5000L,
        isMetadataPool, metadataGroup, allocationBitmaps, allocationGroups)
      _ <- waitForTransactionsToComplete()
    yield groupId

  private def createAllocationGroup(name: String,
                                    maxSliceSize: Option[Int] = None,
                                    isMetadataGroup: Boolean = false): Future[AllocationGroupId] =
    given ExecutionContext = executionContext
    for
      groupId <- client.createAllocationGroup(name, 0, maxSliceSize, IDAPolicy.ExactMatch, Some(ida), isMetadataGroup)
      _ <- waitForTransactionsToComplete()
    yield groupId

  /** Checks that `attempt` fails with an `E`, and that it changed no pool group, device set or allocation group */
  private def refused[E <: Throwable: ClassTag](allocationGroups: AllocationGroupId*)(
      attempt: => Future[StoragePoolGroupId]): Future[E] =
    given ExecutionContext = executionContext
    def snapshot() =
      for
        listed <- client.listStoragePoolGroups()
        set <- client.getStorageDeviceSetState(setId)
        groups <- Future.sequence(allocationGroups.toList.map(client.getAllocationGroupState))
      yield (listed, set, groups)
    for
      before <- snapshot()
      err <- attempt.failed
      _ <- waitForTransactionsToComplete()
      after <- snapshot()
    yield
      after should be(before)
      err shouldBe an[E]
      err.asInstanceOf[E]

  atest("creation stores every setting and registers the pool group"):
    given ExecutionContext = executionContext
    val backend = FsifConfig(4096, 1000)
    for
      allocId <- createAllocationGroup("files", Some(2000))
      metaId <- createAllocationGroup("metadata", isMetadataGroup = true)
      groupId <- create("file-content", "Contents of files", ida, Some(3000), backend, metadataGroup = Some(metaId),
        allocationBitmaps = Some(7), allocationGroups = List(allocId))
      state <- client.getStoragePoolGroupState(groupId)
      named <- client.getStoragePoolGroupId("file-content")
      listed <- client.listStoragePoolGroups()
      set <- client.getStorageDeviceSetState(setId)
      alloc <- client.getAllocationGroupState(allocId)
    yield
      state should be(StoragePoolGroupState(groupId, "file-content", "Contents of files", ida, Some(3000), backend,
        5000L, isMetadataPool = false, metadataGroup = Some(metaId), allocationBitmaps = 7, storageDeviceSet = setId,
        allocationGroups = List(allocId), pools = Nil, nextSequence = 1, updateTaskRunning = false))
      named should be(groupId)
      listed should contain("file-content" -> groupId)
      set.poolGroups should contain(groupId)
      alloc.poolGroups should be(List(groupId))
      alloc.members should be(Nil)

  atest("creation resolves the default metadata group and allocation bitmap count"):
    given ExecutionContext = executionContext
    for
      groupId <- create("defaults")
      state <- client.getStoragePoolGroupState(groupId)
    yield
      state.metadataGroup should be(Some(AllocationGroupId.DefaultMetadataGroupId))
      state.allocationBitmaps should be(FsifIndexPartition.DefaultBitmaps)
      state.allocationGroups should be(Nil)

  atest("a pool group for metadata pools has no metadata group and may join a metadata allocation group"):
    given ExecutionContext = executionContext
    val defaultGroup = AllocationGroupId.DefaultMetadataGroupId
    for
      groupId <- create("more-metadata", isMetadataPool = true, allocationGroups = List(defaultGroup))
      state <- client.getStoragePoolGroupState(groupId)
      alloc <- client.getAllocationGroupState(defaultGroup)
    yield
      state.isMetadataPool should be(true)
      state.metadataGroup should be(None)
      alloc.poolGroups should contain(groupId)

  atest("a repeated allocation group is stored once"):
    given ExecutionContext = executionContext
    for
      first <- createAllocationGroup("first")
      second <- createAllocationGroup("second")
      groupId <- create("repeated", allocationGroups = List(first, second, first))
      state <- client.getStoragePoolGroupState(groupId)
      firstState <- client.getAllocationGroupState(first)
      secondState <- client.getAllocationGroupState(second)
    yield
      state.allocationGroups should be(List(first, second))
      firstState.poolGroups should be(List(groupId))
      secondState.poolGroups should be(List(groupId))

  atest("creations racing for the same device set and allocation group are both recorded"):
    given ExecutionContext = executionContext
    val tclient = client.asInstanceOf[TestNetwork.TClient]
    tclient.retryCreates = true
    for
      allocId <- createAllocationGroup("shared")
      ids <- Future.sequence(List("one", "two").map(n => create(n, allocationGroups = List(allocId))))
      set <- client.getStorageDeviceSetState(setId)
      alloc <- client.getAllocationGroupState(allocId)
    yield
      set.poolGroups should contain allElementsOf ids
      alloc.poolGroups should contain theSameElementsAs ids

  atest("a taken name is refused"):
    given ExecutionContext = executionContext
    for
      _ <- create("taken")
      _ <- refused[KeyAlreadyExists]()(create("taken"))
    yield succeed

  atest("a blank name is refused"):
    given ExecutionContext = executionContext
    for
      err <- refused[IllegalArgumentException]()(create(" \t"))
    yield err.getMessage should include("name must not be blank")

  atest("a blank purpose is refused"):
    given ExecutionContext = executionContext
    for
      _ <- refused[IllegalArgumentException]()(create("blank", purpose = " \t"))
      groupId <- create("explained")
      err <- client.setStoragePoolGroupPurpose(groupId, "").failed
      state <- client.getStoragePoolGroupState(groupId)
    yield
      err shouldBe an[IllegalArgumentException]
      state.purpose should be("testing")

  atest("an allocation group with another IDA is refused, even after one that accepts the pool group"):
    given ExecutionContext = executionContext
    for
      good <- createAllocationGroup("any-ida")
      other <- client.createAllocationGroup("other-ida", 0, ida = Some(ReedSolomon(5, 3, 4)))
      _ <- waitForTransactionsToComplete()
      err <- refused[AllocationGroupState.MemberIDAMismatch](good, other)(
        create("mismatched", allocationGroups = List(good, other)))
    yield
      err.memberIda should be(Some(ida))
      err.groupIda should be(Some(ReedSolomon(5, 3, 4)))

  atest("an allocation group with a larger slice limit is refused, comparing the backend's limit too"):
    given ExecutionContext = executionContext
    for
      allocId <- createAllocationGroup("limited", Some(1500))
      err <- refused[AllocationGroupState.MemberLimitIncompatible](allocId)(
        create("small", maxSliceSize = Some(2000), backendConfig = RocksDBConfig(Some(1000)),
          allocationGroups = List(allocId)))
    yield
      err.memberLimit should be(Some(1000))
      err.groupLimit should be(Some(1500))

  atest("an allocation group whose metadata flag differs is refused"):
    given ExecutionContext = executionContext
    for
      ordinary <- createAllocationGroup("ordinary")
      metadata <- createAllocationGroup("metadata", isMetadataGroup = true)
      _ <- refused[AllocationGroupState.MetadataMembershipMismatch](metadata)(
        create("a", allocationGroups = List(metadata)))
      _ <- refused[AllocationGroupState.MetadataMembershipMismatch](ordinary)(
        create("b", isMetadataPool = true, allocationGroups = List(ordinary)))
    yield succeed

  atest("an unknown allocation group is refused, and the error names it"):
    given ExecutionContext = executionContext
    val unknown = AllocationGroupId(UUID.randomUUID())
    for
      known <- createAllocationGroup("known")
      err <- refused[NoSuchElementException](known)(create("lost", allocationGroups = List(known, unknown)))
    yield err.getMessage should include(unknown.uuid.toString)

  atest("an unknown device set is refused"):
    given ExecutionContext = executionContext
    refused[NoSuchElementException]()(create("nowhere", storageDeviceSet = StorageDeviceSetId(UUID.randomUUID())))
      .map(_ => succeed)

  atest("a metadata group that is not one is refused"):
    given ExecutionContext = executionContext
    for
      ordinary <- createAllocationGroup("ordinary")
      err <- refused[AspenClient.NotAMetadataGroup](ordinary)(create("misplaced", metadataGroup = Some(ordinary)))
    yield err.groupId should be(ordinary)

  /** Each of these is refused for its settings alone */
  private def invalidSettings(name: String)(attempt: => Future[StoragePoolGroupId]): Unit =
    atest(s"$name is refused"):
      given ExecutionContext = executionContext
      refused[IllegalArgumentException]()(attempt).map(_ => succeed: Assertion)

  invalidSettings("FSIF for metadata pools"):
    create("fsif-metadata", backendConfig = FsifConfig(4096, 1000), isMetadataPool = true)

  invalidSettings("a metadata group for metadata pools"):
    create("nested", isMetadataPool = true, metadataGroup = Some(AllocationGroupId.DefaultMetadataGroupId))

  invalidSettings("an allocation bitmap count without FSIF"):
    create("bitmaps", allocationBitmaps = Some(5))

  invalidSettings("an allocation bitmap count out of range"):
    create("bitmaps", backendConfig = FsifConfig(4096, 1000), allocationBitmaps = Some(FsifIndexPartition.MaxBitmaps + 1))

  invalidSettings("a slice limit below the IDA's minimum"):
    create("tiny", ida = RandomAccessReedSolomon(5, 3, 4, 8), maxSliceSize = Some(1))

  invalidSettings("a backend slice limit below the IDA's minimum"):
    create("tiny", ida = RandomAccessReedSolomon(5, 3, 4, 8), backendConfig = RocksDBConfig(Some(7)))

  atest("changing the purpose changes only the purpose"):
    given ExecutionContext = executionContext
    for
      allocId <- createAllocationGroup("files")
      groupId <- create("described", "before", allocationGroups = List(allocId))
      before <- client.getStoragePoolGroupState(groupId)
      _ <- client.setStoragePoolGroupPurpose(groupId, "after")
      _ <- waitForTransactionsToComplete()
      after <- client.getStoragePoolGroupState(groupId)
      _ <- client.setStoragePoolGroupPurpose(groupId, "after")
      again <- client.getStoragePoolGroupState(groupId)
    yield
      before.purpose should be("before")
      after should be(before.copy(purpose = "after"))
      again should be(after)

/** Creating pools from a pool group (AspenClient.createStoragePool) */
class PoolGroupPoolCreationSuite extends IntegrationTestSuite:

  private val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
  private val ida = Replication(3, 2)

  private def tclient: TestNetwork.TClient = client.asInstanceOf[TestNetwork.TClient]

  /** Creates retry as in production, and at once, so a test waits on events only */
  private def retryCreates(): Unit =
    tclient.retryCreates = true
    tclient.immediateRetries = true

  private def createGroup(name: String,
                          maxSliceSize: Option[Int] = None,
                          backendConfig: BackendConfig = RocksDBConfig(),
                          storageDeviceSet: StorageDeviceSetId = setId,
                          metadataGroup: Option[AllocationGroupId] = None,
                          allocationBitmaps: Option[Int] = None,
                          allocationGroups: List[AllocationGroupId] = Nil): Future[StoragePoolGroupId] =
    given ExecutionContext = executionContext
    for
      groupId <- client.createStoragePoolGroup(name, "testing", ida, maxSliceSize, backendConfig, storageDeviceSet,
        5000L, metadataGroup = metadataGroup, allocationBitmaps = allocationBitmaps, allocationGroups = allocationGroups)
      _ <- waitForTransactionsToComplete()
    yield groupId

  private def createAllocationGroup(name: String,
                                    level: Int = 0,
                                    maxSliceSize: Option[Int] = None,
                                    isMetadataGroup: Boolean = false): Future[AllocationGroupId] =
    given ExecutionContext = executionContext
    for
      groupId <- client.createAllocationGroup(name, level, maxSliceSize, IDAPolicy.ExactMatch, Some(ida), isMetadataGroup)
      _ <- waitForTransactionsToComplete()
    yield groupId

  private def createDeviceSet(name: String): Future[StorageDeviceSetId] =
    given ExecutionContext = executionContext
    client.createStorageDeviceSet(name, 0, None).flatMap(id => waitForTransactionsToComplete().map(_ => id))

  /** Holds back a creation attempt in the pool group: it has made all its reads, and doesn't commit until released */
  private def holdAttempt(groupPtr: ObjectPointer): HeldPrepares =
    HeldPrepares(net): p =>
      p.txd.allocatingObjects.nonEmpty && p.txd.allReferencedObjectsSet.exists(_.id == groupPtr.id)

  /** Moves the pool group between device sets as one transaction, as an operator's change does */
  private def moveGroup(groupId: StoragePoolGroupId, from: StorageDeviceSetId, to: StorageDeviceSetId): Future[Unit] =
    given ExecutionContext = executionContext
    client.transact: tx =>
      for
        groupPtr <- client.getStoragePoolGroupPointer(groupId)
        fromPtr <- client.getStorageDeviceSetPointer(from)
        toPtr <- client.getStorageDeviceSetPointer(to)
        groupDos <- client.read(groupPtr)
        fromDos <- client.read(fromPtr)
        toDos <- client.read(toPtr)
      yield
        val fromSet = StorageDeviceSetState(fromDos)
        val toSet = StorageDeviceSetState(toDos)
        tx.overwrite(groupPtr, groupDos.revision,
          DataBuffer(StoragePoolGroupState(groupDos).copy(storageDeviceSet = to).toBytes))
        tx.overwrite(fromPtr, fromDos.revision,
          DataBuffer(fromSet.copy(poolGroups = fromSet.poolGroups.filter(_ != groupId)).toBytes))
        tx.overwrite(toPtr, toDos.revision, DataBuffer(toSet.copy(poolGroups = groupId :: toSet.poolGroups).toBytes))

  /** Checks that creating a pool in `groupId` fails, for good, with an `E`, and that it changed nothing */
  private def refused[E <: Throwable: ClassTag](groupId: StoragePoolGroupId): Future[Assertion] =
    given ExecutionContext = executionContext
    def snapshot() =
      for
        group <- client.getStoragePoolGroupState(groupId)
        pools <- client.listStoragePools()
        set <- client.getStorageDeviceSetState(group.storageDeviceSet)
      yield (group, pools, set)
    retryCreates()
    for
      before <- snapshot()
      err <- within(20.seconds, "The refusal")(client.createStoragePool(groupId).failed)
      _ <- waitForTransactionsToComplete()
      after <- snapshot()
    yield
      err shouldBe an[E]
      after should be(before)

  atest("pools are numbered in order and have the group's settings and assignments"):
    given ExecutionContext = executionContext
    val backend = FsifConfig(4096, 1000)
    for
      first <- createAllocationGroup("first", maxSliceSize = Some(2000))
      second <- createAllocationGroup("second", maxSliceSize = Some(2000))
      groupId <- createGroup("file-content", Some(3000), backendConfig = backend, allocationBitmaps = Some(7),
        allocationGroups = List(first, second))
      one <- client.createStoragePool(groupId)
      members <- Future.sequence(List(first, second).map(client.getAllocationGroupState))
      _ <- waitForTransactionsToComplete()
      two <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      group <- client.getStoragePoolGroupState(groupId)
      pools <- Future.sequence(List(one, two).map(client.getStoragePoolState))
      kvos <- client.getStoragePoolPointer(two).flatMap(client.read)
      listed <- client.listStoragePools()
      set <- client.getStorageDeviceSetState(setId)
      device <- client.getStorageDeviceState(StorageDeviceId.BootstrapStorageDeviceId)
    yield
      // Members as soon as the creation returned
      members.map(_.members) should be(
        List.fill(2)(List(AllocationGroupState.Member(AllocationGroupState.MemberType.Pool, one.uuid, 0L, 5000L))))
      group.pools should be(List(one, two))
      group.nextSequence should be(3)
      val stores = Array.fill(3)(StoragePoolState.StoreEntry(device.hostId, net.storageDeviceId))
      pools should be(List(one -> "file-content-1", two -> "file-content-2").map: (id, name) =>
        StoragePoolState(id, name, ida, Some(3000), stores, backend, setId, groupId, 0L, 5000L,
          List(first.uuid, second.uuid)))
      FsifIndexAllocationStrategy.decodeConfig(
        kvos.contents(StoragePoolState.AllocationStrategyConfigKey).value.bytes)._2.size should be(7)
      listed should contain allOf ("file-content-1" -> one, "file-content-2" -> two)
      set.assignedPools should contain allOf (one, two)
      device.stores.keySet.count(_.poolId == two) should be(3)

  atest("a pool group for metadata pools creates metadata pools"):
    given ExecutionContext = executionContext
    for
      poolId <- client.createStoragePool(StoragePoolGroupId.MetadataPoolGroupId)
      _ <- waitForTransactionsToComplete()
      pool <- client.getStoragePoolState(poolId)
      alloc <- client.getAllocationGroupState(AllocationGroupId.DefaultMetadataGroupId)
    yield
      pool.name should be("aspen-metadata-2")
      pool.isMetadataPool should be(true)
      alloc.members.map(_.uuid) should contain(poolId.uuid)

  atest("two pools created at once get different numbers"):
    given ExecutionContext = executionContext
    retryCreates()
    for
      allocId <- createAllocationGroup("shared")
      groupId <- createGroup("racing", allocationGroups = List(allocId))
      ids <- within(20.seconds, "The creations")(
        Future.sequence(List.fill(2)(client.createStoragePool(groupId))))
      _ <- waitForTransactionsToComplete()
      group <- client.getStoragePoolGroupState(groupId)
      names <- Future.sequence(group.pools.map(client.getStoragePoolState(_).map(_.name)))
      alloc <- client.getAllocationGroupState(allocId)
    yield
      group.pools should contain theSameElementsAs ids
      names should be(List("racing-1", "racing-2"))
      group.nextSequence should be(3)
      alloc.members.map(_.uuid) should contain theSameElementsAs ids.map(_.uuid)

  // The second creation finds the name it was about to use taken, which only means the pool group it read is out of date
  atest("a pool created after another creation read the pool group makes that one start again"):
    given ExecutionContext = executionContext
    retryCreates()
    @volatile var overtaken = false
    for
      groupId <- createGroup("overtaken")
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      setPtr <- client.getStorageDeviceSetPointer(setId)
      first = holdAttempt(groupPtr)
      fone = client.createStoragePool(groupId)
      _ <- within(20.seconds, "The first attempt")(first.held)
      // The second creation reads the device set once it has read the pool group. The first commits just then
      _ = net.observeRead = (r: Read) =>
        if !overtaken && r.objectPointer.id == setPtr.id then
          overtaken = true
          first.release()
      two <- within(20.seconds, "The second creation")(client.createStoragePool(groupId))
      one <- fone
      _ <- waitForTransactionsToComplete()
      group <- client.getStoragePoolGroupState(groupId)
      second <- client.getStoragePoolState(two)
    yield
      overtaken should be(true)
      group.pools should be(List(one, two))
      second.name should be("overtaken-2")

  atest("a device set change committed before an attempt that read the old one puts the pool on the new set"):
    given ExecutionContext = executionContext
    retryCreates()
    for
      _ <- net.createSecondDevice()
      newSet <- createDeviceSet("new-set")
      _ <- StorageDeviceSetState.moveDevice(client, net.secondDeviceId, newSet)
      _ <- waitForTransactionsToComplete()
      groupId <- createGroup("moving")
      groupPtr <- client.getStoragePoolGroupPointer(groupId)
      attempt = holdAttempt(groupPtr)
      fpool = client.createStoragePool(groupId)
      _ <- within(20.seconds, "The first attempt")(attempt.held)
      _ <- moveGroup(groupId, setId, newSet)
      _ = attempt.release()
      poolId <- within(20.seconds, "The creation")(fpool)
      _ <- waitForTransactionsToComplete()
      pool <- client.getStoragePoolState(poolId)
      group <- client.getStoragePoolGroupState(groupId)
      oldState <- client.getStorageDeviceSetState(setId)
      newState <- client.getStorageDeviceSetState(newSet)
      oldDevice <- client.getStorageDeviceState(net.storageDeviceId)
    yield
      pool.name should be("moving-1")
      pool.storageDeviceSet should be(newSet)
      pool.stores.map(_.storageDeviceId).toSet should be(Set(net.secondDeviceId))
      group.pools should be(List(poolId))
      newState.assignedPools should be(List(poolId))
      oldState.assignedPools should not contain poolId
      oldDevice.stores.keySet.map(_.poolId) should not contain poolId

  atest("a new pool's size reaches the parents of every allocation group it joins"):
    given ExecutionContext = executionContext
    for
      children <- createAllocationGroup("a").flatMap(a => createAllocationGroup("b").map(b => List(a, b)))
      parents <- createAllocationGroup("over-a", 1).flatMap(a => createAllocationGroup("over-b", 1).map(b => List(a, b)))
      _ <- AllocationGroupState.addGroup(client, children.head, parents.head)
      _ <- AllocationGroupState.addGroup(client, children(1), parents(1))
      groupId <- createGroup("nested", allocationGroups = children)
      _ <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      before <- Future.sequence(parents.zip(children).map(memberSize))
      ran <- runEnrolledUsageTasks()
      _ <- waitForTransactionsToComplete()
      after <- Future.sequence(parents.zip(children).map(memberSize))
    yield
      before should be(List(0L, 0L))
      ran should be(2)
      after should be(List(5000L, 5000L))

  // The usage tasks of AllocationGroupState.addPool and addGroup, which pool creation shares
  atest("adding a pool or a child group to an allocation group reaches the group's parents"):
    given ExecutionContext = executionContext
    for
      groupId <- createGroup("loose")
      poolId <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      withParent <- createAllocationGroup("with-parent")
      parent <- createAllocationGroup("parent", 1)
      filled <- createAllocationGroup("filled")
      middle <- createAllocationGroup("middle", 1)
      top <- createAllocationGroup("top", 2)
      _ <- AllocationGroupState.addGroup(client, withParent, parent)
      _ <- AllocationGroupState.addPool(client, poolId, withParent)
      _ <- AllocationGroupState.addPool(client, poolId, filled)
      _ <- AllocationGroupState.addGroup(client, middle, top)
      _ <- AllocationGroupState.addGroup(client, filled, middle)
      _ <- waitForTransactionsToComplete()
      ran <- runEnrolledUsageTasks()
      _ <- waitForTransactionsToComplete()
      parentSize <- memberSize(parent, withParent)
      topSize <- memberSize(top, middle)
    yield
      ran should be(2)
      parentSize should be(5000L)
      topSize should be(5000L)

  atest("removing a pool or a child group from an allocation group reaches the group's parents"):
    given ExecutionContext = executionContext
    for
      // Each loses one of its two members, so that its parent's record must halve, not vanish
      groupId <- createGroup("loose")
      firstPool <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      secondPool <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      losesPool <- createAllocationGroup("loses-pool")
      parent <- createAllocationGroup("parent", 1)
      filled <- createAllocationGroup("filled")
      alsoFilled <- createAllocationGroup("also-filled")
      losesGroup <- createAllocationGroup("loses-group", 1)
      top <- createAllocationGroup("top", 2)
      _ <- AllocationGroupState.addPool(client, firstPool, losesPool)
      _ <- AllocationGroupState.addPool(client, secondPool, losesPool)
      _ <- AllocationGroupState.addPool(client, firstPool, filled)
      _ <- AllocationGroupState.addPool(client, secondPool, alsoFilled)
      _ <- AllocationGroupState.addGroup(client, filled, losesGroup)
      _ <- AllocationGroupState.addGroup(client, alsoFilled, losesGroup)
      // Joined last, so the parents have the sizes from the start and no task is enrolled
      _ <- AllocationGroupState.addGroup(client, losesPool, parent)
      _ <- AllocationGroupState.addGroup(client, losesGroup, top)
      _ <- waitForTransactionsToComplete()
      before <- Future.sequence(List(memberSize(parent, losesPool), memberSize(top, losesGroup)))
      none <- enrolledTasks()

      _ <- AllocationGroupState.removePool(client, firstPool, losesPool)
      _ <- AllocationGroupState.removeGroup(client, filled, losesGroup)
      _ <- waitForTransactionsToComplete()
      ran <- runEnrolledUsageTasks()
      _ <- waitForTransactionsToComplete()
      after <- Future.sequence(List(memberSize(parent, losesPool), memberSize(top, losesGroup)))
    yield
      before should be(List(10000L, 10000L))
      none shouldBe empty
      ran should be(2)
      after should be(List(5000L, 5000L))

  /** The size `parent` has on record for its member group `child` */
  private def memberSize(parent: AllocationGroupId, child: AllocationGroupId): Future[Long] =
    given ExecutionContext = executionContext
    client.getAllocationGroupState(parent).map(_.members.find(_.uuid == child.uuid).get.maximumSize)

  /** Runs every enrolled system task, all of which must be UpdateAllocationGroupUsageTasks, and gives their number: no
    * host here runs the system task service */
  private def runEnrolledUsageTasks(): Future[Int] =
    given ExecutionContext = executionContext
    for
      executor <- net.smgr.getTaskExecutor()
      enrolled <- enrolledTasks()
      _ <- Future.sequence(enrolled.map: (_, ptr) =>
        client.read(ptr).flatMap: kvos =>
          UpdateAllocationGroupUsageTask.createTask(client, DurableTaskPointer(ptr), kvos.revision, kvos.contents,
            executor).completed)
    yield enrolled.size

  atest("no pool is created on a device set without devices"):
    given ExecutionContext = executionContext
    for
      emptySet <- createDeviceSet("empty-set")
      groupId <- createGroup("homeless", storageDeviceSet = emptySet)
      result <- refused[AllocationError](groupId)
    yield result

  atest("no pool is created when its metadata group has no pools"):
    given ExecutionContext = executionContext
    for
      emptyGroup <- createAllocationGroup("empty-metadata", isMetadataGroup = true)
      groupId <- createGroup("treeless", metadataGroup = Some(emptyGroup))
      result <- refused[AllocationError](groupId)
    yield result

  atest("the bootstrap pool group takes no second pool"):
    refused[AspenClient.BootstrapPoolGroupIsFull](StoragePoolGroupId.BootstrapPoolGroupId)

  atest("an unknown pool group is refused"):
    given ExecutionContext = executionContext
    client.createStoragePool(StoragePoolGroupId(UUID.randomUUID())).failed.map(_ shouldBe a[NoSuchElementException])

package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.internal.allocation.FsifIndexPartition
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, FsifConfig, RocksDBConfig}
import org.scalatest.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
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
      StorageDeviceSetId(UUID.randomUUID()), poolGroup = Some(ids.head))
    StoragePoolState(pool.encode()) should be(pool)
    pool.copy(poolGroup = None) should not be pool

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

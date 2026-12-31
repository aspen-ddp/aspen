package io.github.aspen_ddp.fixtures

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores}
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceSetId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.server.store.backend.{MapBackend, RocksDBConfig}

import scala.concurrent.{ExecutionContext, Future}

/** The pool fixtures the applications' tests use. In a package outside `aspen`, as those are, so that it compiles only
  * while they can use the fixtures too
  */
class PoolFixtureSuite extends IntegrationTestSuite with LaggingStores:

  private given ExecutionContext = executionContext

  private def createAllocationGroup(name: String, maxSliceSize: Option[Int] = None): Future[AllocationGroupId] =
    for
      id <- client.createAllocationGroup(name, 0, maxSliceSize, ida = Some(net.ida))
      _ <- waitForTransactionsToComplete()
    yield id

  private def members(id: AllocationGroupId): Future[Set[PoolId]] =
    client.getAllocationGroupState(id).map(_.members.map(m => PoolId(m.uuid)).toSet)

  /** A metadata pool in `metadataGroup`, which must take Replication(1, 1), with its store served */
  private def servedMetadataPool(metadataGroup: AllocationGroupId): Future[PoolId] =
    for
      poolId <- newPool("trees", Replication(1, 1), allocationGroups = List(metadataGroup), isMetadataPool = true)
      load = net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, 0)), None)
      _ = handleEvents()
      _ <- load
      _ <- waitForTransactionsToComplete()
    yield poolId

  atest("newPool makes a pool group with the settings given and its first pool"):
    val backend = RocksDBConfig(Some(1000))
    for
      allocationGroup <- createAllocationGroup("files", Some(1000))
      poolId <- newPool("content", net.ida, Some(2000), backend, allocationGroups = List(allocationGroup))
      _ <- waitForTransactionsToComplete()
      named <- client.getStoragePoolId("content-1")
      pool <- client.getStoragePoolState(poolId)
      group <- client.getStoragePoolGroupState(pool.poolGroup)
      joined <- members(allocationGroup)
    yield
      named should be(poolId)
      group.name should be("content")
      group.pools should be(List(poolId))
      group.ida should be(net.ida)
      group.maxSliceSize should be(Some(2000))
      group.backendConfig should be(backend)
      group.storageDeviceSet should be(StorageDeviceSetId.BootstrapStorageDeviceSetId)
      group.allocationGroups should be(List(allocationGroup))
      joined should be(Set(poolId))

  atest("newPool makes metadata pools, and pools whose metadata trees are in a given metadata group"):
    for
      metadataGroup <- client.createAllocationGroup("trees", 0, ida = Some(Replication(1, 1)), isMetadataGroup = true)
      _ <- waitForTransactionsToComplete()
      metadataPool <- servedMetadataPool(metadataGroup)
      poolId <- newPool("content", net.ida, metadataGroup = Some(metadataGroup))
      _ <- waitForTransactionsToComplete()
      metadataState <- client.getStoragePoolState(metadataPool)
      group <- client.getStoragePoolState(poolId).flatMap(p => client.getStoragePoolGroupState(p.poolGroup))
    yield
      metadataState.isMetadataPool should be(true)
      group.metadataGroup should be(Some(metadataGroup))

  atest("an allocation group allocates from a served pool created in it"):
    for
      allocationGroup <- createAllocationGroup("files")
      poolId <- servedPool("content", allocationGroups = List(allocationGroup))
      allocator <- client.getAllocator(GroupObjectAllocatorId(allocationGroup))
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               allocator.allocateDataObject(DataBuffer(Array[Byte](42)))
      _ <- waitForTransactionsToComplete()
      dos <- client.read(ptr)
    yield
      ptr.poolId should be(poolId)
      dos.data.getByteArray should be(Array[Byte](42))

  atest("runPoolGroupUpdate applies each assignment and unassignment just made"):
    for
      first <- createAllocationGroup("first")
      second <- createAllocationGroup("second")
      one <- newPool("content", net.ida)
      groupId <- client.getStoragePoolState(one).map(_.poolGroup)
      two <- client.createStoragePool(groupId)
      _ <- waitForTransactionsToComplete()
      _ <- client.assignPoolGroup(groupId, first)
      _ <- runPoolGroupUpdate(groupId)
      assigned <- members(first)
      _ <- client.unassignPoolGroup(groupId, first)
      _ <- client.assignPoolGroup(groupId, second)
      _ <- runPoolGroupUpdate(groupId)
      firstAfter <- members(first)
      secondAfter <- members(second)
      group <- client.getStoragePoolGroupState(groupId)
      pools <- Future.sequence(List(one, two).map(client.getStoragePoolState))
    yield
      assigned should be(Set(one, two))
      firstAfter should be(Set())
      secondAfter should be(Set(one, two))
      group.updateTaskRunning should be(false)
      pools.map(_.allocationGroups) should be(List.fill(2)(List(second.uuid)))

  atest("runPoolGroupUpdate leaves other pool groups alone, and does nothing when no task is enrolled"):
    for
      allocationGroup <- createAllocationGroup("files")
      one <- newPool("one", net.ida)
      two <- newPool("two", net.ida)
      List(groupOne, groupTwo) <- Future.sequence(List(one, two).map(client.getStoragePoolState(_).map(_.poolGroup)))
                                    : @unchecked
      _ <- client.assignPoolGroup(groupOne, allocationGroup)
      _ <- runPoolGroupUpdate(groupTwo)
      before <- members(allocationGroup)
      _ <- runPoolGroupUpdate(groupOne)
      after <- client.getStoragePoolGroupState(groupOne)
      _ <- runPoolGroupUpdate(groupOne)
      again <- client.getStoragePoolGroupState(groupOne)
      joined <- members(allocationGroup)
    yield
      before should be(Set())
      joined should be(Set(one))
      again should be(after)

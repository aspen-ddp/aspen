package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{IDAPolicy, StorageDeviceId, StorageDeviceSetId, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.RocksDBConfig

import io.github.aspen_ddp.aspen.common.objects.{Key, Value}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList

import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{ExecutionContext, Future}

class BootstrapMetadataSuite extends IntegrationTestSuite:

  atest("bootstrap registers the initial metadata pool"):
    given ExecutionContext = executionContext
    for
      poolId <- client.getStoragePoolId(PoolId.InitialMetadataPoolName)
      ps <- client.getStoragePoolState(PoolId.InitialMetadataPoolId)
    yield
      poolId should be(PoolId.InitialMetadataPoolId)
      ps.isMetadataPool should be(true)
      ps.ida should be(net.ida)
      ps.stores.length should be(net.ida.width)
      ps.stores.foreach(_.storageDeviceId should be(StorageDeviceId.BootstrapStorageDeviceId))
      ps.allocationGroups should be(List(AllocationGroupId.DefaultMetadataGroupId.uuid))

  atest("bootstrap registers the default metadata group in the Radicle"):
    given ExecutionContext = executionContext
    for
      defaultId <- client.getDefaultMetadataGroupId()
      namedId <- client.getAllocationGroupId(AllocationGroupId.DefaultMetadataGroupName)
      ags <- client.getAllocationGroupState(AllocationGroupId.DefaultMetadataGroupId)
    yield
      defaultId should be(AllocationGroupId.DefaultMetadataGroupId)
      namedId should be(AllocationGroupId.DefaultMetadataGroupId)
      ags.isMetadataGroup should be(true)
      ags.members.map(_.uuid) should be(List(PoolId.InitialMetadataPoolId.uuid))

  atest("the initial metadata pool's trees live in the bootstrap pool"):
    given ExecutionContext = executionContext
    for
      ptr <- client.getStoragePoolPointer(PoolId.InitialMetadataPoolId)
      kvos <- client.read(ptr)
    yield
      for key <- List(StoragePoolState.ErrorTreeKey, StoragePoolState.AllocationTreeKey) do
        val root = Root(client, kvos.contents(key).value.bytes)
        root.rootKeyValuePointer.get.poolId should be(Radicle.poolId)
        root.nodeAllocator.tiers.head._1 should be(PoolObjectAllocatorId(Radicle.poolId))
      succeed

  private def insertAndGet(tree: TieredKeyValueList, key: Key, value: Value): Future[Unit] =
    given ExecutionContext = executionContext
    val tx = TestTransactions.replaySafe(client.newTransaction())
    for
      _ <- tree.set(key, value)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      got <- tree.get(key)
    yield
      got.map(_.value.bytes.toList) should be(Some(value.bytes.toList))
      ()

  atest("the bootstrap and initial metadata pools have a UnackedCommits tree"):
    given ExecutionContext = executionContext
    Future.sequence(List(PoolId.BootstrapPoolId, PoolId.InitialMetadataPoolId).map: poolId =>
      client.getStoragePool(poolId).flatMap: pool =>
        insertAndGet(pool.unackedCommitsTree, Key(Array[Byte](1, 2)), Value(Array[Byte](3)))
    ).map(_ => succeed)

  atest("a new storage pool has a UnackedCommits tree"):
    given ExecutionContext = executionContext
    for
      poolId <- client.createNewStoragePool("ordinary-tc", Replication(1, 1), None, RocksDBConfig(),
                  StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      _ <- waitForTransactionsToComplete()
      pool <- client.getStoragePool(poolId)
      _ <- insertAndGet(pool.unackedCommitsTree, Key(Array[Byte](1, 2)), Value(Array[Byte](3)))
    yield succeed

  atest("a new metadata pool has a UnackedCommits tree"):
    given ExecutionContext = executionContext
    for
      poolId <- client.createNewMetadataPool("metadata-tc", Replication(1, 1), None, RocksDBConfig(),
                  StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      _ <- waitForTransactionsToComplete()
      pool <- client.getStoragePool(poolId)
      _ <- insertAndGet(pool.unackedCommitsTree, Key(Array[Byte](1, 2)), Value(Array[Byte](3)))
    yield succeed

  atest("the bootstrap device set lists the initial metadata pool"):
    given ExecutionContext = executionContext
    for
      sds <- client.getStorageDeviceSetState(StorageDeviceSetId.BootstrapStorageDeviceSetId)
    yield
      sds.assignedPools should contain theSameElementsAs List(PoolId.BootstrapPoolId, PoolId.InitialMetadataPoolId)

  atest("bootstrap creates a pool group for the bootstrap pool"):
    given ExecutionContext = executionContext
    for
      named <- client.getStoragePoolGroupId("aspen-bootstrap")
      group <- client.getStoragePoolGroupState(StoragePoolGroupId.BootstrapPoolGroupId)
      pool <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      named should be(StoragePoolGroupId.BootstrapPoolGroupId)
      group.name should be("aspen-bootstrap")
      group.purpose should not be empty
      group.pools should be(List(PoolId.BootstrapPoolId))
      group.allocationGroups should be(Nil)
      group.metadataGroup should be(None)
      BootstrapMetadataSuite.checkMatches(pool, group)

  atest("bootstrap creates a pool group for metadata pools, assigned to the default metadata group"):
    given ExecutionContext = executionContext
    for
      named <- client.getStoragePoolGroupId("aspen-metadata")
      group <- client.getStoragePoolGroupState(StoragePoolGroupId.MetadataPoolGroupId)
      poolId <- client.getStoragePoolId("aspen-metadata-1")
      pool <- client.getStoragePoolState(PoolId.InitialMetadataPoolId)
      allocationGroup <- client.getAllocationGroupState(AllocationGroupId.DefaultMetadataGroupId)
    yield
      named should be(StoragePoolGroupId.MetadataPoolGroupId)
      group.name should be("aspen-metadata")
      group.purpose should not be empty
      poolId should be(PoolId.InitialMetadataPoolId)
      pool.name should be("aspen-metadata-1")
      group.pools should be(List(PoolId.InitialMetadataPoolId))
      group.nextSequence should be(2)
      group.allocationGroups should be(List(AllocationGroupId.DefaultMetadataGroupId))
      allocationGroup.poolGroups should be(List(StoragePoolGroupId.MetadataPoolGroupId))
      BootstrapMetadataSuite.checkMatches(pool, group)

  atest("the bootstrap device set lists both bootstrap pool groups"):
    given ExecutionContext = executionContext
    for
      sds <- client.getStorageDeviceSetState(StorageDeviceSetId.BootstrapStorageDeviceSetId)
      listed <- client.listStoragePoolGroups()
    yield
      val ids = List(StoragePoolGroupId.BootstrapPoolGroupId, StoragePoolGroupId.MetadataPoolGroupId)
      sds.poolGroups should contain theSameElementsAs ids
      listed should contain theSameElementsAs List("aspen-bootstrap", "aspen-metadata").zip(ids)

object BootstrapMetadataSuite extends Matchers:

  /** Checks that `pool` names `group` and has all its settings and assignments */
  def checkMatches(pool: StoragePoolState, group: StoragePoolGroupState): Assertion =
    pool.poolGroup should be(Some(group.groupId))
    pool.ida should be(group.ida)
    pool.maxSliceSize should be(group.maxSliceSize)
    pool.backendConfig should be(group.backendConfig)
    pool.maximumStoreSize should be(group.maximumStoreSize)
    pool.isMetadataPool should be(group.isMetadataPool)
    pool.storageDeviceSet should be(group.storageDeviceSet)
    pool.allocationGroups should be(group.allocationGroups.map(_.uuid))
    group.updateTaskRunning should be(false)

class LimitedBootstrapMetadataSuite extends IntegrationTestSuite:

  // Replication's minSliceSize is 1, well below the 4096 limit
  override def testIda: IDA = Replication(3, 2)
  override def testPoolMaxSliceSize: Option[Int] = Some(4096)
  override def testBackendMaxSliceSize: Option[Int] = Some(8192)

  atest("the bootstrap pool groups record the limits of their pools"):
    given ExecutionContext = executionContext
    for
      groups <- Future.sequence(List(StoragePoolGroupId.BootstrapPoolGroupId, StoragePoolGroupId.MetadataPoolGroupId)
        .map(client.getStoragePoolGroupState))
      pools <- Future.sequence(List(PoolId.BootstrapPoolId, PoolId.InitialMetadataPoolId)
        .map(client.getStoragePoolState))
    yield
      groups.foreach: group =>
        group.maxSliceSize should be(Some(4096))
        group.backendConfig should be(RocksDBConfig(Some(8192)))
      pools.zip(groups).foreach((pool, group) => BootstrapMetadataSuite.checkMatches(pool, group))
      succeed

  atest("a limited bootstrap makes the default group ExactMatch with the same limit"):
    given ExecutionContext = executionContext
    for
      ags <- client.getAllocationGroupState(AllocationGroupId.DefaultMetadataGroupId)
    yield
      ags.idaPolicy should be(IDAPolicy.ExactMatch)
      ags.ida should be(Some(net.ida))
      ags.maxSliceSize should be(Some(4096))

  atest("an ordinary pool's tree node size fits the group limit"):
    given ExecutionContext = executionContext
    for
      poolId <- client.createNewStoragePool("ordinary", Replication(1, 1), None, RocksDBConfig(),
                  StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      _ <- waitForTransactionsToComplete()
      ptr <- client.getStoragePoolPointer(poolId)
      kvos <- client.read(ptr)
    yield
      val root = Root(client, kvos.contents(StoragePoolState.ErrorTreeKey).value.bytes)
      root.nodeAllocator.tiers.head._1 should be(GroupObjectAllocatorId(AllocationGroupId.DefaultMetadataGroupId))
      root.nodeAllocator.getMaxNodeSize(0) should be <= NodeAllocator.nodeSizeLimit(net.ida, Some(4096)).get

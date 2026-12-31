package io.github.aspen_ddp.aspen.common.rebalancing

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState, StorageDeviceState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.Insert
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.compute.{DurableTaskPointer, TaskStopped}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.Value

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Duration, MILLISECONDS}

class PoolMigrationPlanningSuite extends IntegrationTestSuite:

  atest("getStateForPoolMigration holds one pool and the store devices plus the destination"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      planning <- State.getStateForPoolMigration(client, poolId, net.secondDeviceId)
      poolState <- client.getStoragePoolState(poolId)
    yield
      planning.pools.keySet should be(Set(poolId))
      planning.pools(poolId).ida should be(poolState.ida)
      planning.pools(poolId).stores.keySet should be(
        poolState.stores.indices.map(i => StoreId(poolId, i.toByte)).toSet)

      planning.devices.keySet should be(
        poolState.stores.map(_.storageDeviceId).toSet + net.secondDeviceId)

      // The destination is empty, so it carries none of the pool's stores.
      planning.devices(net.secondDeviceId).stores should be(empty)

  atest("getStateForPoolMigration attributes each store to its pool device of record"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      poolState <- client.getStoragePoolState(poolId)
      planning <- State.getStateForPoolMigration(client, poolId, net.secondDeviceId)
    yield
      poolState.stores.indices.foreach: i =>
        val storeId = StoreId(poolId, i.toByte)
        val deviceOfRecord = poolState.stores(i).storageDeviceId
        planning.devices(deviceOfRecord).stores.keySet should contain(storeId)
        planning.pools(poolId).stores(storeId).status should be(
          StorageDeviceState.StoreStatus.Active)
      succeed

  atest("getStateForPoolMigration lets TransferSafety approve a transfer to a fresh device"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    for
      _ <- net.createSecondDevice()
      poolState <- client.getStoragePoolState(poolId)
      planning <- State.getStateForPoolMigration(client, poolId, net.secondDeviceId)
    yield
      val storeId = StoreId(poolId, 0.toByte)
      val source = poolState.stores(0).storageDeviceId
      // Replication(3, 2) with three Active stores: 3 - 1 == 2 >= writeThreshold.
      TransferSafety.isSafe(planning, Set.empty,
        Plan.Transfer(storeId, source, net.secondDeviceId)) should be(true)

  /** Write `migration` directly into a pool's config. Task 8 adds the real entry point; these
   *  tests predate it and only need the recorded state. */
  private def setMigration(poolId: PoolId,
                           migration: Option[StoragePoolState.Migration]): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      for
        poolPtr <- client.getStoragePoolPointer(poolId)
        kvos <- client.read(poolPtr, "test migration write")
      yield
        val updated = StoragePoolState(kvos).copy(migration = migration)
        val reqs = List(KeyRevision(StoragePoolState.ConfigKey,
          kvos.contents(StoragePoolState.ConfigKey).revision))
        val ops = List(Insert(StoragePoolState.ConfigKey, updated.encode()))
        tx.update(poolPtr, None, None, reqs, ops)

  atest("getStateForRebalancePlanning omits a pool whose migration is InProgress"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- net.createSecondDevice()
      setState <- client.getStorageDeviceSetState(setId)
      before <- State.getStateForRebalancePlanning(client, setState)

      _ <- setMigration(poolId, Some(StoragePoolState.Migration(
             StorageDeviceSetId(java.util.UUID.randomUUID()),
             StoragePoolState.MigrationStatus.InProgress, java.util.UUID.randomUUID())))
      _ <- waitForTransactionsToComplete()

      after <- State.getStateForRebalancePlanning(client, setState)
    yield
      before.pools.keySet should contain(poolId)
      after.pools.keySet should not contain poolId
      // Its stores also stop being movable candidates on every device.
      after.devices.values.flatMap(_.stores.keys).count(_.poolId == poolId) should be(0)
      // Device capacity is self-reported, so it is unaffected by the exclusion.
      after.devices.keySet should be(before.devices.keySet)

  atest("getStateForRebalancePlanning keeps a pool whose migration is Complete"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    for
      _ <- setMigration(poolId, Some(StoragePoolState.Migration(
             StorageDeviceSetId(java.util.UUID.randomUUID()),
             StoragePoolState.MigrationStatus.Complete, java.util.UUID.randomUUID())))
      _ <- waitForTransactionsToComplete()
      setState <- client.getStorageDeviceSetState(setId)
      planning <- State.getStateForRebalancePlanning(client, setState)
    yield
      planning.pools.keySet should contain(poolId)

  atest("SetRebalanceDurableTask drops a pending transfer whose pool left planning state"):
    given ExecutionContext = executionContext
    val poolId = PoolId.BootstrapPoolId
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId

    for
      _ <- net.createSecondDevice()
      poolState <- client.getStoragePoolState(poolId)
      storeId = StoreId(poolId, 0.toByte)
      source = poolState.stores(0).storageDeviceId

      // Enroll a transfer for the pool, then mark the pool as migrating -- the race the
      // backstop exists for.
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             tx.replaySafe("test")
             for
               setPtr <- client.getStorageDeviceSetPointer(setId)
               dos <- client.read(setPtr)
             yield
               val updated = StorageDeviceSetState(dos).copy(
                 pendingTransfers = List((storeId, source, net.secondDeviceId)))
               tx.overwrite(setPtr, dos.revision, DataBuffer(updated.toBytes))
      _ <- setMigration(poolId, Some(StoragePoolState.Migration(
             StorageDeviceSetId(java.util.UUID.randomUUID()),
             StoragePoolState.MigrationStatus.InProgress, java.util.UUID.randomUUID())))
      _ <- waitForTransactionsToComplete()

      taskPtr <- allocateTaskStateObject()
      task = new SetRebalanceDurableTask(DurableTaskPointer(taskPtr), client, setId,
               Duration(50, MILLISECONDS))
      _ <- task.completed

      finalSet <- client.getStorageDeviceSetState(setId)
    yield
      finalSet.pendingTransfers shouldBe empty

  /** An empty KV object to serve as a durable task's state object. */
  private def allocateTaskStateObject(): Future[io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      for
        pool <- client.getStoragePool(Radicle.poolId)
        allocator = new PoolObjectAllocator(client, pool)
        ptr <- allocator.allocateKeyValueObject(
                 Map(io.github.aspen_ddp.aspen.common.objects.Key(99) -> Value(Array[Byte](0))))
      yield ptr

  atest("getStateForRebalancePlanning counts stores still arriving as each device's incomingSize"):
    given ExecutionContext = executionContext
    val setId = StorageDeviceSetId.BootstrapStorageDeviceSetId
    // Indices no host serves, so no reconcile or usage tracker acts on what is written for them.
    val transferring = StoreId(PoolId.BootstrapPoolId, 8.toByte)
    val rebuilding = StoreId(PoolId.BootstrapPoolId, 9.toByte)
    for
      _ <- net.createSecondDevice()
      _ <- setStoreSize(transferring, 5000L)
      _ <- setStoreSize(rebuilding, 700L)
      _ <- setDeviceState(net.secondDeviceId)(_
             .setStoreEntry(transferring, StorageDeviceState.StoreStatus.TransferringIn,
                            Some(StorageDeviceId.BootstrapStorageDeviceId))
             .setStoreEntry(rebuilding, StorageDeviceState.StoreStatus.Rebuilding, None))
      _ <- waitForTransactionsToComplete()
      setState <- client.getStorageDeviceSetState(setId)
      planning <- State.getStateForRebalancePlanning(client, setState)
    yield
      planning.devices(net.secondDeviceId).incomingSize should be(5700L)
      planning.devices(StorageDeviceId.BootstrapStorageDeviceId).incomingSize should be(0L)

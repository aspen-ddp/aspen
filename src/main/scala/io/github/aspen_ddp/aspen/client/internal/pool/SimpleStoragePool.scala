package io.github.aspen_ddp.aspen.client.internal.pool

import io.github.aspen_ddp.aspen.client.internal.allocation.{AllocationFinalizationAction, AllocationTreeBatcher,
                                                                    DeletionFinalizationAction, PoolObjectAllocator}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, PoolObjectAllocatorId, StoragePool, StoragePoolAllocationStrategy}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.metadata.StoragePoolState
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.util.byte2uuid

import java.util.UUID
import scala.concurrent.ExecutionContext

object SimpleStoragePool:

  def apply(client: AspenClient, kvos: KeyValueObjectState): SimpleStoragePool =
    new SimpleStoragePool(client, kvos, StoragePoolState(kvos))


class SimpleStoragePool(val client: AspenClient,
                        kvos: KeyValueObjectState,
                        initialState: StoragePoolState) extends StoragePool:

  given ExecutionContext = client.clientContext

  val pointer: KeyValueObjectPointer = kvos.pointer
  
  val poolId: PoolId = initialState.poolId
  val ida: IDA = initialState.ida
  val maxSliceSize: Option[Int] = initialState.effectiveMaxSliceSize
  val maxObjectSize: Option[Int] = initialState.maxObjectSize
  
  val allocationTree: TieredKeyValueList = new TieredKeyValueList(client,
    new KVObjectRootManager(client, StoragePoolState.AllocationTreeKey, kvos.pointer))
  
  private[aspen] val allocationTreeInserts: AllocationTreeBatcher[ObjectPointer] =
    AllocationFinalizationAction.batcher(client, poolId, allocationTree)

  private[aspen] val allocationTreeRemovals: AllocationTreeBatcher[Unit] =
    DeletionFinalizationAction.batcher(client, poolId, allocationTree)

  val errorTree: TieredKeyValueList = new TieredKeyValueList(client,
    new KVObjectRootManager(client, StoragePoolState.ErrorTreeKey, kvos.pointer))

  val unackedCommitsTree: TieredKeyValueList = new TieredKeyValueList(client,
    new KVObjectRootManager(client, StoragePoolState.UnackedCommitsTreeKey, kvos.pointer))
  
  private val allocStrategy: Option[UUID] = kvos.contents.get(StoragePoolState.AllocationStrategyKey).map: vs =>
    byte2uuid(vs.value.bytes)
    
  private val allocStrategyConfig: Option[Array[Byte]] = kvos.contents.get(StoragePoolState.AllocationStrategyConfigKey).map(_.value.bytes)

  override lazy val allocationStrategy: StoragePoolAllocationStrategy = allocStrategy match
    case None => StoragePoolAllocationStrategy.Default
    case Some(uuid) =>
      val factory = client.typeRegistry.getType[StoragePoolAllocationStrategy.Factory](uuid).get
      factory.createStrategy(client, this, allocStrategyConfig)
  
  override def allocator: ObjectAllocator =
    client.getCachedAllocator(PoolObjectAllocatorId(poolId)) match
      case Some(allocator) => allocator
      case None =>
        val allocator = new PoolObjectAllocator(client, this)
        client.cacheAllocator(allocator)
        allocator


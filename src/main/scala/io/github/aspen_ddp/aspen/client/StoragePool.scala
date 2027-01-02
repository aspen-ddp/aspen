package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.client.internal.allocation.AllocationTreeBatcher
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.aspen.common.pool.PoolId

trait StoragePool:

  val poolId: PoolId

  val ida: IDA

  /** Largest slice, in bytes, that any store of this pool accepts for a single object. Always `Some`: the pool's
    * effective limit (`StoragePoolState.effectiveMaxSliceSize`), the smaller of the slice limit declared for the pool
    * and the one configured for its backend, clamped to the slice that holds exactly `SizeLimits.MaxObjectBytes`
    * (8 MiB) under the pool's IDA. Fixed when the pool is created. Most code should use `maxObjectSize` instead,
    * which expresses the same limit in terms of object size.
    */
  val maxSliceSize: Option[Int]

  /** Largest object, in bytes, that this pool accepts. Always `Some`, at most `SizeLimits.MaxObjectBytes` (8 MiB).
    * Derived from `maxSliceSize` (the effective limit, including the backend's) and the pool's IDA via
    * `ida.maxObjectSize`: an object of exactly this size encodes to slices no larger than `maxSliceSize`, and one
    * byte more would not. See `StoragePoolState.maxObjectSize`.
    */
  val maxObjectSize: Option[Int]

  def allocator: ObjectAllocator

  private[aspen] def allocationTree: TieredKeyValueList

  /** Inserts the entries of allocated objects into `allocationTree`, in batches (AllocationFinalizationAction) */
  private[aspen] def allocationTreeInserts: AllocationTreeBatcher[ObjectPointer]

  /** Removes the entries of deleted objects from `allocationTree`, in batches (DeletionFinalizationAction) */
  private[aspen] def allocationTreeRemovals: AllocationTreeBatcher[Unit]

  private[aspen] def errorTree: TieredKeyValueList

  private[aspen] def unackedCommitsTree: TieredKeyValueList
  
  /** Supplies ObjectPointers for objects allocated in this pool and is told of their deletion.
    * Created on first use and cached. Applications allocate through `allocator`, which uses it.
    */
  def allocationStrategy: StoragePoolAllocationStrategy = StoragePoolAllocationStrategy.Default

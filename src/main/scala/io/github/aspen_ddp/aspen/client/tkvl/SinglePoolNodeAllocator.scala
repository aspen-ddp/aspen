package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, PoolObjectAllocatorId, StoragePool}
import io.github.aspen_ddp.aspen.common.pool.PoolId

// TODO - Remove this. It's a shim for AmoebaFS which needs proper configuration for its
//        trees
class SinglePoolNodeAllocator(client: AspenClient,
                              poolId: PoolId,
                              maxNodeSize: Int = SinglePoolNodeAllocator.DefaultMaxNodeSize)
  extends NodeAllocator(client, List((PoolObjectAllocatorId(poolId), maxNodeSize)))

object SinglePoolNodeAllocator:
  val DefaultMaxNodeSize: Int = 1 * 1024 * 1024

  /** A single tier in `pool` with nodes of `maxNodeSize`, or the pool's node size limit when that is smaller */
  def forPool(client: AspenClient, pool: StoragePool, maxNodeSize: Int = DefaultMaxNodeSize): SinglePoolNodeAllocator =
    new SinglePoolNodeAllocator(client, pool.poolId,
      NodeAllocator.fittingNodeSize(maxNodeSize, NodeAllocator.nodeSizeLimit(pool.ida, pool.maxSliceSize)))

package io.github.aspen_ddp.aspen.common.rebalancing

import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceState}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** The shared admission rule for starting store transfers, used by every initiator.
 *
 *  A transfer may start only if, after the store being moved goes offline, the pool still has at
 *  least `floor(ida)` online stores. Anything that is not Active is considered offline, so stores
 *  already TransferringOut, Rebuilding, etc. (and stores on offline hosts) all count against the
 *  pool and concurrent transfers in one pool add up correctly.
 *
 *  KNOWN RACE (accepted by design): the check and the start are NOT atomic. `transferStore`
 *  revision-checks only the source and destination device objects, not the other stores of the
 *  pool, so two initiators (rebalance and migration, or two tasks) can both pass `isSafe` against
 *  the same state and together take the pool below the floor. The mitigation is that
 *  `TransferStarter` re-reads state immediately before each start, verifies after the start
 *  commits with `isBelowFloor` (the same floor computation as admission, never the raw write
 *  threshold), and if the pool is below the floor rolls back the transfer it just started and
 *  returns `RolledBack`; its callers then retry with backoff (`TransferBackoff`). The pool is
 *  therefore only ever below the floor very briefly. Do not
 *  treat `isSafe` as a guarantee at the instant of the start.
 *
 *  CATCHING UP. A store that is Active but still missing updates is not a full member of the
 *  pool: an object it missed is readable only from the pool's other stores. A transferred store
 *  always misses some, at least the pool repoint that brings it online (it is not live yet when
 *  that commits). Taking a second store offline before repair has healed the first can leave an
 *  object below the read threshold until the second returns, and for the bootstrap pool that
 *  return itself needs those objects (the repoint reads and writes the bootstrap pool), so
 *  the system deadlocks. `TransferStarter` therefore counts stores it finds catching up as
 *  offline (`catchingUp`): a store repointed within `SettleAfterPoolChange` (before the
 *  missed-update marks of its transit are written), or one with repair entries. */
object TransferSafety:

  /** How long after a transfer's repoint its store counts as catching up whatever the repair trees
   *  say: covers the transaction horizon plus `MaxStartLead` (22 s), past which every update the
   *  store missed in transit has been marked in the pool's ErrorTree or UnackedCommits tree,
   *  where `TransferStarter.catchingUp` sees it. */
  val SettleAfterPoolChange: FiniteDuration = 30.seconds

  /** Minimum number of online stores a pool must keep while transfers are in progress:
   *  `min(writeThreshold + 2, width - 1)`, so at least one store can always be moved. */
  def floor(ida: IDA): Int =
    math.min(ida.writeThreshold + 2, ida.width - 1)

  /** storeId -> the host currently owning it (via its device). */
  private def storeHosts(state: State.PlanningState): Map[StoreId, HostId] =
    state.devices.values.flatMap(d => d.stores.keys.map(sid => sid -> d.hostId)).toMap

  /** Number of the pool's stores that are Active and whose owning host is not offline.
   *  Anything that is not Active is considered offline. Unknown pools count as zero. */
  def onlineCount(state: State.PlanningState,
                  offlineHosts: Set[HostId],
                  poolId: PoolId,
                  catchingUp: Set[StoreId] = Set()): Int =
    val hosts = storeHosts(state)
    state.pools.get(poolId).map: pool =>
      pool.stores.values.count: s =>
        s.status == StorageDeviceState.StoreStatus.Active && !catchingUp.contains(s.storeId) &&
          hosts.get(s.storeId).exists(h => !offlineHosts.contains(h))
    .getOrElse(0)

  /** May this transfer start now? See the race note on the object. Stores in `catchingUp` count
   *  as offline (see CATCHING UP on the object); the candidate itself may be one of them. */
  def isSafe(state: State.PlanningState,
             offlineHosts: Set[HostId],
             transfer: Plan.Transfer,
             catchingUp: Set[StoreId] = Set()): Boolean =
    val hosts = storeHosts(state)
    state.devices.get(transfer.toDevice).exists: toDev =>
      !offlineHosts.contains(toDev.hostId) &&
        state.pools.get(transfer.storeId.poolId).exists: pool =>
          val candidateOnline = pool.stores.get(transfer.storeId).exists: s =>
            s.status == StorageDeviceState.StoreStatus.Active &&
              hosts.get(s.storeId).exists(h => !offlineHosts.contains(h))
          // The candidate is subtracted only when the count included it
          val counted = if catchingUp.contains(transfer.storeId) then 0 else 1
          candidateOnline &&
            onlineCount(state, offlineHosts, pool.poolId, catchingUp) - counted >= floor(pool.ida)

  /** Post-start verification: is the pool now below the floor? */
  def isBelowFloor(state: State.PlanningState,
                   offlineHosts: Set[HostId],
                   poolId: PoolId): Boolean =
    state.pools.get(poolId).exists: pool =>
      onlineCount(state, offlineHosts, poolId) < floor(pool.ida)

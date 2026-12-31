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
 *  the system deadlocks. A host restart, a rebuild or a network cut leaves a store behind in the
 *  same way, and nobody can say reliably that a store was away.
 *
 *  `TransferStarter` therefore asks the hosts of the pool's other stores whether each has completed
 *  a repair sweep that began at least `SettleAfterPoolChange` after it was asked for, and counts
 *  every store whose host does not say yes as offline (`catchingUp`). Such a sweep has repaired all
 *  that the store missed before. Entries added since are of normal operation and do not matter:
 *  under steady writes a pool's trees are never empty. The bootstrap pool, whose objects a transfer
 *  needs in order to land, must pass a stricter check as well: no store repointed within
 *  `SettleAfterPoolChange`, and none with repair entries. */
object TransferSafety:

  /** How long an update a store missed may take to be marked in the pool's ErrorTree or
   *  UnackedCommits tree: covers the transaction horizon plus `MaxStartLead` (22 s). A requested
   *  repair sweep begins this long after the request, so it sees every earlier miss. A store of the
   *  bootstrap pool counts as catching up for this long after a transfer's repoint. */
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

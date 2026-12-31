### System metadata objects
These are the persisted state objects for pools, pool groups, allocation groups, hosts, storage devices and device
sets. Each kind has a tree in the Radicle (`StoragePoolsTreeKey`, `StoragePoolGroupsTreeKey`,
`AllocationGroupsTreeKey`, `HostsTreeKey`, `StorageDevicesTreeKey`, `StorageDeviceSetsTreeKey`), and all of them live
in the bootstrap pool. Every one is protobuf-encoded through `Codec`. Changes are read-modify-write transactions
guarded by a `KeyRevision` on the state key (KV objects) or by the object revision (DataObjects), so a racing writer
aborts rather than overwrites. Hosts poll these objects and act on changes: administration means writing desired state
here, not sending messages.

#### Fixed ids (`fixed_ids`)
- Radicle `UUID(0,0)`, bootstrap pool `(0,1)`, bootstrap device `(0,2)`, bootstrap host `(0,3)`, bootstrap device
  set `(0,4)`, initial metadata pool `(0,5)` (fixed because the CLI creates its store directories before
  `Bootstrap.initialize` runs), default metadata group `(0,6)`, bootstrap pool group `(0,7)`, metadata pool group
  `(0,8)`
- `FailedHostId`/`FailedStorageDeviceId` are `UUID(0,0)`: a tombstoned device has both ids zeroed, but
  `DeviceStatus.Failed` is authoritative; a zeroed id on an Operational device does not make it failed

#### StoragePoolState (KV object)
- Keys: `ConfigKey` (the encoded state), `ErrorTreeKey`, `AllocationTreeKey`, `AllocationStrategyKey`/
  `AllocationStrategyConfigKey`, `RepairPolicyKey`, `UnackedCommitsTreeKey`, plus per-store usage under
  `getStoreUsageKey(poolIndex)` (`sz<idx>`)
- `stores(i)` is a `StoreEntry(hostId, storageDeviceId)`: the pool's record of where store `i` lives. A transfer
  leaves it naming the source until the transfer completes, and the completing transaction rewrites it. Rebuild
  device selection derives the failed device from it, so select before repointing
- `maxSliceSize` (declared) and `backendConfig.maxSliceSize` are both fixed at creation. `declaredMaxSliceSize` is the
  smaller of the two (what group membership compares). Stores enforce `effectiveMaxSliceSize`: that, clamped by
  `SizeLimits.clampSliceSize` so no object exceeds the global 8 MiB cap (`SizeLimits.MaxObjectBytes`); always
  `Some`, and `StoreConfig.effectiveMaxSliceSize` uses the same function. Most code should use `maxObjectSize`, that
  limit converted through the IDA and capped at `MaxObjectBytes`
- `isMetadataPool` is fixed at creation. `allocationGroups` lists the groups the pool belongs to (kept in step with
  the groups' member lists by `AllocationGroupState.addPool`/`removePool`)
- `poolGroup` is the pool group it belongs to, for life. The pool keeps its own copy of the settings and assignments
- `storageDeviceSet` is the set its stores are placed in; `migration` (`InProgress`, then `Complete`, which persists
  as the record of the last migration) tracks a move to another set by `MigratePoolToSetDurableTask`
- Metadata layout: an ordinary pool's ErrorTree/AllocationTree/UnackedCommits trees live in a metadata pool reached
  through a metadata group; metadata pools' trees live in the bootstrap pool; the bootstrap pool's live in itself.
  All pool state objects stay in the bootstrap pool. Metadata pools can't use FSIF
  (`client/internal/allocation/CLAUDE.md`)

#### AllocationGroupState (DataObject)
- Allocate from member pools and child groups (`Member`: type, uuid, usage and maximum size). `level` orders the
  hierarchy: a group may only contain groups of a lower level. `parentGroups` is kept in step with parents' member
  lists by `addGroup`/`removeGroup`
- `selectMemberForAllocation` picks a member weighted by free space (`maximumSize` 0 means unlimited, weight 1)
- `idaPolicy` (`IDAPolicy.ExactMatch` or `AllowAll`) and `ida` (`Some` exactly for `ExactMatch`) are fixed at
  creation. Members of an `ExactMatch` group must have an IDA `==` the group's (type and every parameter;
  `IDA.compare` orders by failure tolerance only and must not be used); otherwise `MemberIDAMismatch`
- An optional `maxSliceSize`, fixed at creation and allowed only with `ExactMatch`, is a floor: members must have no
  limit or one at least as large, and an unlimited group accepts only unlimited members
  (`MemberLimitIncompatible`). `maxSliceSize` is the source of truth for pools and groups; every `maxObjectSize` is
  derived from it and the IDA and never exceeds `MaxObjectBytes` (a group with no limit or IDA reports exactly
  that). The cap is not part of the declared group limit, so it does not affect membership
- `isMetadataGroup` is fixed at creation. A pool or child group may join a group only when its flag equals the
  group's (`MetadataMembershipMismatch`)
- All membership checks throw before any state changes
- Usage propagation: a member's usage or size change enrolls an `UpdateAllocationGroupUsageTask` (in the same
  transaction) for its parent groups. A membership change enrolls one whose child is the changed group itself. A
  transaction that changes several groups enrolls their tasks together (`prepareSystemTasks`), since it can update the
  system task tree only once. The task reads the child's current state when it updates each group, so it
  carries no usage; it reads the group before the child so a later change collides instead of being overwritten.
  It cascades to a group's own parents only when usage or maximum size moved by more than 0.5%
- Bootstrap creates pool `aspen-metadata-1` and group `aspen-default-storage-pool-metadata`; the group id is
  in the Radicle (`DefaultStoragePoolMetadataAllocator`, `AspenClient.getDefaultMetadataGroupId`).
  `createStoragePoolGroup(..., metadataGroup)` defaults to it; its `isMetadataPool` and CLI
  `create-pool-group --metadata`, `create-pool-group --metadata-group`, `create-allocation-group --metadata` build on it

#### StoragePoolGroupState (DataObject)
- The settings and assignments shared by a group of pools, entered once by the operator. Registry namespace
  `pool-group`. Every pool belongs to exactly one, and there is no other way to create, assign or migrate a pool
- Fixed at creation: `name` (never blank), `ida`, `maxSliceSize`, `backendConfig`, `maximumStoreSize`, `isMetadataPool`,
  `metadataGroup` (resolved to an id even when defaulted; `None` when the pools' trees live in the bootstrap pool) and
  `allocationBitmaps`. As settings never change, `AllocationGroupState.checkPoolGroup` passing once holds for every
  present and future pool. Other settings need another pool group
- Changeable: `purpose` (never blank), `allocationGroups`, `storageDeviceSet`. Kept by the system: `pools` (in order of
  creation), `nextSequence` (never reused) and `updateTask` (set while the update task runs, to its id)
- It holds desired state; the pools hold what has taken effect. Likewise `poolGroups` on allocation groups and device
  sets lists what is assigned, while `members` and `assignedPools` list the pools that have followed. The two differ
  while the update task runs, and progress is computed by comparing them, never stored. The running system (data path,
  allocation, rebalancing, repair) reads only the pools' side and must not come to depend on the pool group
- Bootstrap creates `aspen-bootstrap`, whose only pool ever is the bootstrap pool (`BootstrapPoolGroupIsFull`), and
  `aspen-metadata`, which holds `aspen-metadata-1` and accepts more

#### Creating a pool from a pool group
- `AspenClient.createStoragePool(groupId)` is one transaction: it overwrites the pool group at the revision its settings,
  number and device selection were read from, so a stale attempt starts again. Only the pool id is chosen outside the
  retry, and a pool group that lists it says that an attempt reported Unknown committed. The call then succeeds even if
  the hosts to nudge can't be looked up
- An attempt with a stale pool group can also fail before its commit (its name is taken: `KeyAlreadyExists`, permanent
  elsewhere). Such a failure is final only if a settled read finds the pool group unchanged
- The new pool object is allocated with its allocation groups; `AllocationGroupState.stageNewMember` adds the other side

#### Changing what a pool group is assigned to
- `assignPoolGroup`, `unassignPoolGroup` and `movePoolGroupToSet` (`BaseAspenClient.changePoolGroup`) are one transaction
  each: it changes the pool group and the `poolGroups` list of the allocation group or of both sets, sets
  `updateTask` and enrolls `UpdatePoolGroupDurableTask` under that id. If it is already set, the running task applies the
  change; a pool group without pools needs no task and gets none. Every attempt decides this from the state it
  overwrites
- A change already made is a successful no-op, which is also how a retry recognizes its own attempt reported Unknown. As
  no transaction then checks what was read, a settled read confirms it

#### HostState (KV object)
- Keys: `StateKey` (id, name, address, data/http/store-transfer ports, owned `storageDevices`),
  `TaskExecutorRootKey` (the host's DurableTask executor root, inserted by the Host on first start),
  `RepairLimitsKey` (read by `server.repair.HostRepairLimits`)
- `storageDevices` must agree with each device's `hostId`: adoption rewrites the device, its pool entries and both
  HostStates in one transaction (`server/host/CLAUDE.md`)

#### StorageDeviceState (KV object, `StateKey`)
- Owning `hostId`, `currentUsage` (self-reported) and `totalSize`, the device's `storageDeviceSet`, and a store map of
  `StoreEntry(status, transferDevice, transferId, acceptLoss)`
- `StoreStatus`: Initializing, Active, TransferringIn, TransferringOut, Rebuilding, Offline. A `transferId` is shared
  by a transfer's TransferringOut and TransferringIn entries and carried in the on-disk markers, so a copy left by an
  aborted transfer is never mistaken for the current one. On a Rebuilding entry `transferId` is the rebuild episode
  instead (`rebuildEpisode`), fresh at every transition into Rebuilding (`setRebuilding`;
  `server/rebuild/CLAUDE.md`). A TransferringIn entry does not own the store: the source
  does until the transfer completes. `acceptLoss` is an operator's acceptance, on a Rebuilding entry only
  (`AspenClient.acceptRebuildLoss`, `accept-rebuild-loss`), that its rebuild may finish past objects the pool cannot
  supply (`server/rebuild/CLAUDE.md`); `acceptRebuildLoss` keeps the episode. `setStoreEntry` writes a fresh entry,
  so the promoting flip clears both
- `health` / `healthSince` / `healthEvidence`: the hosting host's hang verdict, Healthy (default) or Hung, since when
  (HLC) and a short evidence string (never names a store). Written only by the hosting host (device hang detection);
  every other writer of the state carries them through `copy`. Shown by `show-device` as the Health line
- `DeviceStatus`: Operational; ShuttingDown and Shutdown bracket a planned physical move; Failed is the one-way
  tombstone written by `failStorageDevice`. A failed device stays readable (its store map is the list awaiting
  rebuild) but is in no set or host and is never a destination. `failStorageDevice` is for a physically failed drive
  whose data is unrecoverable, so it deliberately has no pool-health guard (unlike `shutdownStorageDevice`): refusing
  could save nothing. This is by design (systemic-loss-protection.md S10), not a missing check
- `serviceStatus`: every transaction that makes an entry Active (store creation, rebuild or transfer in finishing, a
  transfer out rolled back) reads the state under a KeyRevision and writes this: Active, or Offline while the device
  is ShuttingDown/Shutdown. That is what keeps a shut-down device from ever holding an Active entry; only a restart
  or adoption turns those Offline entries Active (`withOfflineStoresActive`)
- `incomingStores` (transfers in, rebuilds in progress, and planned transfers from the set's `pendingTransfers`) are
  reserved at full size against free space, so concurrent placements cannot all pick one empty device
- `restoreAbandonedTransferSource` puts a source entry back when its destination was declared dead; `None` means a
  racing writer already did it, and writing nothing is then correct

#### StorageDeviceSetState (DataObject)
- Hierarchical grouping of physical storage, parallel to AllocationGroupState. `level` 0 holds `memberDevices`
  only; `level` >= 1 holds `memberSets` only. `parent` is documented but not enforced or maintained
- `assignedPools` lists the pools placed in it, `poolGroups` the pool groups assigned to it; `pendingTransfers` (store,
  from, to) is the set's rebalance plan (`common.rebalancing.SetRebalanceDurableTask`)
- Only level-0 sets hold devices: `moveDevice` moves a device between level-0 sets in one transaction (device state,
  target set, old set; self-healing if the old set did not list it) and refuses a tombstoned device
- Selection walks downward: `selectDevicesForPool` (level 1+ spreads the request round-robin across member sets),
  `selectDeviceForRebuild` (failed device hard-excluded, the pool's other devices soft-excluded, free space
  required), `selectDeviceForStore` (migration). Exclusion is soft so a set narrower than the IDA still fills.
  Non-operational devices are skipped
- `collectMemberDevices` is the "already in the target set?" check for pool migration. It walks downward like
  selection: an upward walk could miss a device selection just used and loop the migration forever

#### Management tasks (`management/`)
All four keep no progress record of their own where they can avoid it: each re-reads the objects it changes, so a
restarted instance picks up where a crashed one stopped.
- `UpdateAllocationGroupUsageTask`: usage propagation, above
- `MigratePoolToSetDurableTask`: moves a pool's stores onto its target set, as many transfers at once as
  `common.rebalancing.TransferSafety` admits. A store is migrated iff its device is in the target set; the target
  is re-read every pass, so a retarget needs no task change. `Complete` also requires that no store of the pool is in
  transfer: one in flight is recorded on its source, and may land outside a set the pool was sent back to. Instances can
  overlap, and a paused one can resume with outdated reads, so starts and completions exclude each other. A start
  (`TransferStarter.startForMigration`, `AspenClient.startTransfer`) guards the pool's `ConfigKey` where it records the
  migration the pass read, checked in every attempt (`StoragePoolState.MigrationChanged`, not retried, no backoff). The
  completion writes that key and guards the state of every device the pool names, which a start changes. Rebalancing
  and `transfer-store` start transfers without that requirement
- Messages to these tasks (`AspenClient.sendSystemTaskMessage`, forwarded by the `SystemTaskExecutorService` to the host
  that runs the task): the host that receives a store of a migrating pool sends one to the pool's migration task
  (`Migration.taskId`), and a completed migration to the pool group's update task (`updateTask`). They are empty and
  mean "look now". Best-effort, so both tasks still poll. The task makes a pass at once and another 5 s later
  (`TaskRecheck`), because the first may be dropped or read old state. The migration task, and the rebalance task too,
  also looks again every 5 s while a start is refused with `StartResult.CatchingUp` (see the gate below): the first ask
  is normally refused, and a sweep that nobody asks about soon enough is dropped or outdated. The rebalance task arms
  that look as its pass ends, since a tick during a pass is dropped
- `UpdatePoolGroupDurableTask`: brings a pool group's existing pools into line with it. Each pass compares every pool with
  the group: allocation groups first (`addPool`/`removePool`), then the device set, by `migratePoolToSet`, one pool at a
  time. It finishes by clearing `updateTask` at the group revision its last pass read, so a later change either
  enrolls a new task or makes the finish collide and is applied by another pass. The last pass uses settled reads, since
  no transaction checks what it read of the pools. Instances can overlap, and a paused one can resume with outdated
  changes, so each change passes the group state it was worked out from (`StoragePoolGroupState.Required`): every attempt
  checks the group's revision (`RevisionChanged`, not retried) and locks it, so no outdated change commits. The task then
  makes another pass at once, or waits for the poll after 10 such passes in a row
- Catching-up gate (`TransferStarter.start`, the one entry point for rebalance, migration and `transfer-store`): a
  transfer is admitted only if `TransferSafety.isSafe` still holds with every other store of the pool that is catching
  up counted offline (`TransferStarter.catchingUp`): one whose host, asked by `AspenClient.isStoreSwept`, does not say
  within 5 s that it has completed a requested repair sweep (`server/repair/CLAUDE.md`), or is known to be offline
  (`AspenClient.offlineHosts`), when it is not asked. All are asked at once; the first ask starts the sweeps, about 30 s
  later. Repair entries alone do not matter: under steady writes there always are some. Only the bootstrap pool must
  also pass the old, stricter check, as landing a transfer needs its objects: no store whose pool repoint key
  (`rp<index>`, `StoragePoolState.getStoreRepointKey`, written with the PoolRepointed step of `DeviceMetadata`) is
  younger than `TransferSafety.SettleAfterPoolChange` (30 s), or that has ErrorTree or UnackedCommits entries. A
  transferred store always misses at least its own repoint write, so moving a second store before the first caught up
  can leave a pool's objects decidable only through a store in transit (seen with the bootstrap pool on a 3-host
  cluster: every Radicle read hung). Refused only for that reason is `CatchingUp`; unknown (the pool cannot be read, or
  not within `CatchingUpReadTimeout`, 30 s) is `Rejected`. The tasks poll again; `transfer-store` waits about 2 minutes
  at most (`TransferStarter.startWhenSwept`). The floor is checked first without them, so a transfer it rules out (most
  passes of a polling task) asks nobody, and again on fresh state after the answers. A store whose placement (pool entry,
  repoint key revision) changed since it was asked about counts as catching up. A TestNetwork's client answers from
  `TestNetwork.sweptStores` (default: all swept), not its hosts
- `FailedStorageDeviceDurableTask`: step 1 tombstones the device (leaves its set and host, status Failed, ids
  zeroed); step 2 moves one store per pass to a device from its pool's set, marked Rebuilding. The tombstone's store
  map is the work list. It skips entries that are stale bookkeeping (TransferringIn, or the pool no longer names this
  device for that index), since rebuilding those would orphan the live copy. It reconstructs no data: the Rebuilding
  entry tells the destination Host to rebuild, and the former host is nudged with `CheckStorageDevice`

#### System services
- Bootstrap registers the system-critical singleton durable services in the Radicle services tree (`ServicesTreeKey`),
  each a `ServiceEntry` naming its state object: `RebalancingDurableService`, `SystemTaskExecutorService`,
  `NetworkCachingService` and `EventLogDurableService` (the system event log, `common/eventlog/CLAUDE.md`; its state
  and its `loggedEvents` root node are allocated at bootstrap)

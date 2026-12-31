# Storage Pool Groups Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Operators create, assign and migrate pools through named pool groups whose settings are entered once.

**Architecture:** A pool group is a DataObject in the bootstrap pool. Pool creation is one transaction that reads its
settings from the group. Later changes are written to the group, and a durable task brings existing pools into line.

**Tech Stack:** Scala 3, ScalaPB (`codec.proto`), scopt CLI, ScalaTest on `IntegrationTestSuite`/`TestNetwork`.

**Spec:** `docs/superpowers/specs/2026-12-30-storage-pool-groups-design.md`

## Global Constraints

- All work is on branch `storage-pool-groups`, never `main`. Each task ends with a commit, and the build and tests pass.
- The data path, allocation, rebalancing and repair don't change. The one exception is the migration fix in Task 1.
- Every pool belongs to exactly one pool group, for life. Its settings always equal the group's.
- Each object is updated at most once per transaction, and every transaction has a pin.
- No backward compatibility with persisted data.
- Tests: correct, then never flaky, then fast. Wait on events, not sleeps. A full run gets 100 seconds.
- What applications need is public, never `private[aspen_ddp]`.
- In names and messages, "pool group" is always written in full; an ObjectAllocator is an "allocation group".
- Paths below are relative to `src/main/scala/io/github/aspen_ddp/aspen/` (tests: `src/test/scala/...`, same package).

## Review Focus

- A pool that can't be created (empty device set, empty metadata group): nothing is written and no number is used. Task 3.
- One unknown name among several `--allocation-group` options: nothing is created, and the error names it. Tasks 2 and 6.
- The same allocation group given twice at creation: it is assigned once. Task 2.
- Assigning a pool group that has no pools: it succeeds, and the running flag is not left set. Task 5.
- Moving to a device set with no devices, then back: the group recovers without help. Task 5.

---

### Task 1: Fix pool migration completing with transfers in flight

**Files:** Modify `common/metadata/management/MigratePoolToSetDurableTask.scala`. Test `MigratePoolToSetSuite.scala`.

- [ ] Write the failing test `"retargeting back with a transfer in flight does not complete until it lands and is moved back"`:
  - Migrate the bootstrap pool to set A. Wait until one store is `TransferringOut`, and complete no transfers.
  - Retarget to the bootstrap set. Wait for two more passes with `testingOnlyCompletedPasses`.
  - Assert `migration` is still `InProgress`. Then `driveUntilCompleteAcross` both sets.
  - Assert every store is on `net.storageDeviceId` and the migration is `Complete`.
- [ ] Run `sbt 'testOnly *MigratePoolToSetSuite'`. The new test fails because the migration is already `Complete`.
- [ ] In `step`, compute `inFlight` before looking at `remaining`. Complete only if both are empty. If only `inFlight` is
  non-empty, wait for the next pass.
- [ ] In `markComplete`, take the pass's `poolState` and throw `MigrationSuperseded` if the pool's `stores` have changed
  since. Otherwise a transfer that lands between the pool read and the device reads would be missed.
- [ ] Run the suite: all pass. Commit `Pool migration: not complete while a store is in transfer`.

### Task 2: The pool group object, its creation, and bootstrap

**Files:**
- Create `common/metadata/StoragePoolGroupState.scala`, and tests `common/metadata/StoragePoolGroupSuite.scala`.
- Modify `codec.proto`, `common/network/Codec.scala`, `common/Radicle.scala`, `common/metadata/fixed_ids.scala`,
  `common/pool/PoolId.scala`, `AllocationGroupState.scala`, `StorageDeviceSetState.scala`, `StoragePoolState.scala`,
  `client/AspenClient.scala`, `client/internal/BaseAspenClient.scala`, `server/store/Bootstrap.scala`.

**Produces:**
- `StoragePoolGroupId(uuid: UUID)`, with `BootstrapPoolGroupId` = `UUID(0,7)` and `MetadataPoolGroupId` = `UUID(0,8)`.
- `StoragePoolGroupState(groupId, name, purpose, ida, maxSliceSize: Option[Int], backendConfig, maximumStoreSize: Long,
  isMetadataPool: Boolean, metadataGroup: Option[AllocationGroupId], allocationBitmaps: Int, storageDeviceSet,
  allocationGroups: List[AllocationGroupId], pools: List[PoolId], nextSequence: Int, updateTaskRunning: Boolean)`,
  with `toBytes` and `declaredMaxSliceSize`.
- New last field `poolGroups: List[StoragePoolGroupId] = Nil` on `AllocationGroupState` and `StorageDeviceSetState`.
- New last field `poolGroup: Option[StoragePoolGroupId] = None` on `StoragePoolState`, also in `contentFields`. Task 7 makes
  it required.
- `AllocationGroupState.checkPoolGroup(group: StoragePoolGroupState, target: AllocationGroupState): Unit`, which applies
  the three existing member checks and throws their existing errors.
- On `AspenClient`:
  - `createStoragePoolGroup(name, purpose, ida, maxSliceSize, backendConfig, storageDeviceSet, maximumStoreSize,
    isMetadataPool = false, metadataGroup = None, allocationBitmaps: Option[Int] = None, allocationGroups = Nil):
    Future[StoragePoolGroupId]`
  - `getStoragePoolGroupId(name)`, `getStoragePoolGroupState(id)`, `listStoragePoolGroups()`,
    `setStoragePoolGroupPurpose(id, purpose): Future[Unit]`, and `private[aspen] getStoragePoolGroupPointer(id)`.

- [ ] Write failing tests:
  - A codec round trip with every field set, for RocksDB and for FSIF.
  - Creation stores every setting, resolves the default metadata group to its id, and gives `pools == Nil`,
    `nextSequence == 1`, `updateTaskRunning == false`. The device set and allocation group both list the pool group.
  - A repeated allocation group is stored once.
  - Refused, with no group listed afterwards: a taken name, a blank purpose, an incompatible IDA (`MemberIDAMismatch`), slice
    limit (`MemberLimitIncompatible`) or metadata flag (`MetadataMembershipMismatch`), an unknown allocation group, FSIF
    for metadata pools, bitmaps without FSIF, and a slice limit below `ida.minSliceSize`.
  - Changing the purpose changes only the purpose.
  - Creation reported Unknown returns the group (in `CommittedUnknownRetrySuite`, like `createAllocationGroup`).
  - In `BootstrapMetadataSuite`: group `aspen-bootstrap` holds `aspen-bootstrap`. Group `aspen-metadata` holds
    `aspen-metadata-1`, has `nextSequence == 2`, and is assigned to `aspen-default-storage-pool-metadata`. Both pools name
    their group, their settings match it, and the bootstrap device set lists both groups.
- [ ] Run `sbt 'testOnly *StoragePoolGroupSuite *BootstrapMetadataSuite *CommittedUnknownRetrySuite'`: they fail.
- [ ] Add the message and fields to `codec.proto` and `Codec`. Reuse the existing backend and IDA encodings.
- [ ] Add `Radicle.StoragePoolGroupsTreeKey` = `Key(Array[Byte](13))` and namespace `pool-group`.
- [ ] Implement creation with `runIdempotentCreate`. Move the setting checks out of `createNewStoragePool`,
  `createNewMetadataPool` and `createNewPool` into one function that both paths call. Invalid arguments now fail the future.
- [ ] Bootstrap both groups. Rename `InitialMetadataPoolName` to `aspen-metadata-1`.
- [ ] Run the three suites, then `sbt test`: all pass. Commit `Pool groups: state, creation and bootstrap`.

### Task 3: Create pools from a group

**Files:** Modify `AspenClient.scala`, `BaseAspenClient.scala`, `AllocationGroupState.scala`. Test `StoragePoolGroupSuite.scala`,
`CommittedUnknownRetrySuite.scala`.

**Produces:**
- `AspenClient.createStoragePool(groupId: StoragePoolGroupId): Future[PoolId]`
- `AspenClient.BootstrapPoolGroupIsFull`, thrown for the bootstrap group.
- `private[aspen] AllocationGroupState.stageNewMember(client, pool: StoragePoolState, target: AllocationGroupId)(using
  Transaction): Future[Unit]`, which adds the member and enrolls the usage task for the target's parents.

- [ ] Write failing tests:
  - Two pools from `file-content` are named `file-content-1` and `file-content-2`. Each has the group's settings, set,
    allocation groups and id. The group lists both in order, and `nextSequence == 3`.
  - The allocation group lists the pool as a member as soon as creation returns.
  - With `retryCreates = true`, two concurrent creations give two pools numbered 1 and 2.
  - A device set change committed between an attempt's reads and its commit puts the pool on the new set.
  - Creation reported Unknown gives one pool, uses one number, and sends its nudges.
  - With an empty device set or an empty metadata group, it fails, and the group and pool list are unchanged.
  - A second pool in the bootstrap group fails with `BootstrapPoolGroupIsFull`.
- [ ] Run both suites: they fail.
- [ ] Implement. Only the pool id is chosen outside the retry. Reading the group, selecting devices, naming the pool and
  building its state all happen inside each attempt. The attempt overwrites the group at the revision it read, which
  is what makes a stale attempt start again. For an attempt that did commit, take the nudges from the stored pool state.
- [ ] Share the staging code with the old creation path, which stays until Task 7.
- [ ] Run both suites, then `sbt test`: all pass. Commit `Pool groups: create pools from a group`.

### Task 4: The update task

**Files:** Create `common/metadata/management/UpdatePoolGroupDurableTask.scala` and `UpdatePoolGroupSuite.scala`. Modify
`common/TypeFactories.scala`.

**Consumes:** `AllocationGroupState.addPool`/`removePool` and `migratePoolToSet`, all existing.

**Produces:** `UpdatePoolGroupDurableTask.prepareSystemTask(client, groupId)(using Transaction): Future[Unit]`, a `@volatile var
pollPeriod` defaulting to 30 seconds, and a completed-passes test hook like the migration task's.

Each pass:
1. Read the group, then all its pools.
2. Make each pool's `allocationGroups` equal the group's, with one `addPool` or `removePool` per difference.
3. If a pool is migrating to a set other than the group's, call `migratePoolToSet` to redirect it.
4. Otherwise, if any pool is migrating, wait.
5. Otherwise, if a pool is on another set, migrate the first such pool, then wait.
6. Otherwise, clear `updateTaskRunning` at the revision read in step 1 and finish. On a collision, run another pass at once.
   If the flag is already clear, just finish.

- [ ] Write failing tests. They write the group state directly:
  - Three pools gain one allocation group and lose another.
  - An instance stopped after the first pool is replaced by a new one, which finishes the job.
  - A set change with three pools never has two pools `InProgress`, and ends with all three on the new set.
  - Changing the set again midway, including back to the original with a transfer in flight, ends with every store there.
  - An allocation group added while a migration is stalled is applied before that migration completes.
  - A change made between the last pass's reads and its finish is applied before the task completes.
  - A transient read failure doesn't end the task.
- [ ] Run `sbt 'testOnly *UpdatePoolGroupSuite'`: it fails.
- [ ] Implement using the migration task's structure: single-flight guard, timer armed first, errors logged and retried. Register
  it in `TypeFactories`.
- [ ] Run the suite 20 times under CPU load: no failures. Commit `Pool groups: update task`.

### Task 5: Assign, unassign and move a group

**Files:** Modify `AspenClient.scala`, `BaseAspenClient.scala`. Test `UpdatePoolGroupSuite.scala`.

**Produces,** all `Future[Unit]`:
- `assignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId)`
- `unassignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId)`
- `movePoolGroupToSet(groupId: StoragePoolGroupId, targetSetId: StorageDeviceSetId)`

- [ ] Write failing tests:
  - Each call updates both sides in one transaction and enrolls one task. A second change while it runs enrolls none.
  - A repeated assign, an unassign of something not assigned, and a move to the current set succeed and enroll nothing.
  - With no pools, a change succeeds, enrolls nothing, and leaves the flag clear.
  - An incompatible assignment throws the existing error and changes nothing.
  - A pool created after an assignment, but before the task runs, is in the allocation group exactly once at the end.
  - A move to an empty set stalls. Moving back then completes with every pool in place and the flag clear.
  - Unassigning leaves existing objects readable, and new allocations avoid those pools.
- [ ] Run the suite: the new tests fail. Implement, retrying on collisions only. Run it again: all pass.
- [ ] Commit `Pool groups: assign, unassign and move`.

### Task 6: Command line

**Files:** Modify `cmdline/Main.scala`, `cmdline/AspenArgs.scala`, `scripts/stability/cluster.sh`. Test `cmdline/MainSuite.scala`.

- [ ] Write failing tests:
  - `create-pool-group` parses all of today's `create-pool` options plus `--purpose`, repeated `--allocation-group`, and
    `--metadata`. It refuses a missing or blank purpose, `--metadata` with `--metadata-group`, and `--metadata` with `fsif`.
  - `create-pool <pool-group>` parses, and its old form doesn't.
  - `create-metadata-pool`, `add-pool-to-group` and `migrate-pool` no longer exist.
  - `formatPoolGroupState` gives the spec's example output exactly, including "2 of 3 pools moved". A pool counts as moved when
    it is on the group's set and not migrating.
  - The pool, allocation group and device set displays name their pool groups.
- [ ] Run `sbt 'testOnly *MainSuite'`: it fails.
- [ ] Add `create-pool-group`, `create-pool`, `assign-pool-group`, `unassign-pool-group`, `move-pool-group-to-set`,
  `set-pool-group-purpose`, `list-pool-groups` and `show-pool-group`, with the spec's arguments. Remove the four old commands.
- [ ] Every "not found" error says which kind of thing and which name. `create-pool` prints the pool's name and id.
- [ ] Update `cluster.sh` to create a group, then a pool. Its pool is now named `load-pool-1`, so fix any later use.
- [ ] Run the suite: all pass. Run a real host in the scratchpad: bootstrap, then use each new command once.
- [ ] Commit `Pool groups: commands`.

### Task 7: Remove the single-pool API

**Files:** Modify `AspenClient.scala`, `BaseAspenClient.scala`, `AllocationGroupState.scala`, `StoragePoolState.scala`,
`IntegrationTestSuite.scala`, `LaggingStores.scala`, and the roughly 20 suites that use the old methods.

**Produces,** in `IntegrationTestSuite`, for Aspen and the applications:
- `newPool(name: String, ida: IDA, maxSliceSize: Option[Int] = None, backendConfig: BackendConfig = RocksDBConfig(),
  storageDeviceSet = the bootstrap set, allocationGroups: List[AllocationGroupId] = Nil, isMetadataPool: Boolean = false,
  metadataGroup: Option[AllocationGroupId] = None): Future[PoolId]`, which makes a pool group and one pool named `<name>-1`.
- `runPoolGroupUpdate(groupId: StoragePoolGroupId): Future[Unit]`, which runs the enrolled task to completion.
- `servedPool` gains `allocationGroups: List[AllocationGroupId] = Nil`.

- [ ] Add the helpers and move every suite to them. Keep what each test checks. Tests of the migration and membership code
  itself keep calling it directly.
- [ ] Remove `createNewStoragePool`, `createNewMetadataPool` and `addPoolToGroup`. Make `migratePoolToSet`,
  `AllocationGroupState.addPool` and `removePool` `private[aspen]`. Make `StoragePoolState.poolGroup` required.
- [ ] Run `grep -rnE 'createNewStoragePool|createNewMetadataPool|addPoolToGroup' src`: no matches.
- [ ] Run `sbt test` three times: all pass. Commit `Pool groups: remove the single-pool API`.

### Task 8: Documentation

**Files:** Modify `docs/Operation.md`, `docs/UsageGuide.md`, `docs/Architecture.md`, `common/metadata/CLAUDE.md`,
`client/CLAUDE.md`, `client/internal/allocation/CLAUDE.md`, `server/host/CLAUDE.md`, `server/store/backend/fsif/DESIGN.md`.

- [ ] In `Operation.md`, replace pool creation with creating a pool group, adding capacity, assigning, and moving to new hardware.
  Explain that settings are fixed, and how to bring in different ones with a second group.
- [ ] In the metadata guide, record the group's fields, why it holds desired state, the flag's race rule, and the fixed ids.
- [ ] Search those files for the removed commands, methods and old pool name: no matches outside dated records.
- [ ] Commit `Pool groups: documentation`.

### Task 9: Applications

Each repository gets its own `storage-pool-groups` branch and commit. Nothing is pushed.

- [ ] Run `sbt publishLocal` in aspen. This replaces the local Aspen that all of these projects build against.
- [ ] amoebafs: `CreationSettingsSuite` and `CreateCommandSuite` pass the allocation group when creating the pool. Run `sbt test`.
- [ ] amoebadisk: `DiskCatalogSuite` assigns the bootstrap pool group and calls `runPoolGroupUpdate`. Update the TCMU setup doc. Run
  `sbt test`.
- [ ] lucene-aspen: `WriterTakeoverSuite`. Run `sbt test`.
- [ ] amoebas3 `scripts/cluster.sh`: create groups, then pools, and use the generated names. Run its cluster start.
- [ ] lucene-aspen-elasticsearch and lucene-aspen-opensearch: update the check scripts and the usage guide. Run the scripts.
- [ ] Report anything that couldn't be run here. `../amoeba-disk` is another checkout of amoebadisk and is left alone.

## Before merging

- [ ] Run `sbt test` once more, plus the new suites under CPU load, then review the whole branch against the spec.
- [ ] Merging to `main` waits for your decision.

# Missed-Update Repair: ErrorTree, UnackedCommits, Reconcile

Paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/` unless they start with `docs/`. Code is cited as
`File.scala` plus the symbol. Thresholds follow [README.md](README.md): `w` width, `t` write threshold, `r` read
threshold. Related documents: [paxos-transactions.md](paxos-transactions.md),
[crash-recovery-log.md](crash-recovery-log.md), [transaction-requirements.md](transaction-requirements.md),
[transaction-recovery.md](transaction-recovery.md) (how a recovered or late commit vote consumes an UnackedCommits
entry), [rebuild-process.md](rebuild-process.md) (whole-store rebuild),
[systemic-loss-protection.md](systemic-loss-protection.md).

Contents: 1 Scope and model, 2 Tree schemas, 3 Entry production, 4 Scheduling and limits, 5 The scan and suspects, 6
Reconcile, 7 Race prevention, 8 Deferral, parking and proofs, 9 Deletes, 10 Other users of the reconcile path, 11
Invariants, 12 Failure scenarios, 13 Accepted limitations, 14 Open weaknesses.

---

## 1. Scope and model

### 1.1 What repair is for

A transaction commits when a write threshold of the stores hosting each of its objects voted commit. The other stores
may not hear the outcome (message loss, host down, slow, admission refusal). Such a store keeps an older copy: a
*missed update*. Repair brings the store's copy back into agreement with what a read of the rest of the system
returns. It is a background, eventually consistent process; reads and writes never wait for it. Reads are correct
without it because they restore from a read threshold (`IDA.consistentRestoreThreshold`, a majority) of agreeing
stores. Repair restores redundancy.

Repair never decides what a committed state is. It copies the state a normal read returns onto one store, under
guards that make the copy safe against concurrent transactions at that store.

### 1.2 Facts the design relies on

| # | Fact | Code |
|---|------|------|
| Q1 | For every IDA the read threshold `r` is a majority and `r <= t <= w` (`t` the write threshold, `w` the width), so `r + t > w`: any read set of `r` stores contains at least one commit voter of any committed transaction. | `common/ida/IDA.scala`; CLAUDE.md |
| Q2 | A store that voted commit holds the transaction's locks until it applies the outcome or the transaction resolves abort. A read reply reports them: locked keys (present keys locked, plus absent-key locks) and an object-level flag (exclusive object lock, content lock, range locks), each including a slot a recovered commit vote took over from another holder (`displacedLocks`). A write locks every key it writes, and an object-level write takes the exclusive lock. Shared revision locks are not reported (they never change the object). | `server/store/ObjectState.scala` `lockedKeys`, `objectLevelLocked`; `RequirementsLocker.lock`, `plannedLocks`; `Frontend.readForNetwork` |
| Q3 | The reader picks the revision held by at least `r` replying stores, whatever its timestamp (at most one revision can reach a majority). It returns once one does. Its read locks are the union over every store that replied with a state. Its timestamp is the maximum over the matching stores. | `client/internal/read/BaseObjectReader.scala` `getStoreStates`, `attemptRestore` |
| Q4 | A KeyValue key is restored from the stores holding a revision of it that `r` segments share. Its timestamp is the newest among the stores matching that revision. It is declared deleted only when at least `r` replying stores lack it and no store holds the lock of any segment's revision; otherwise the read waits (`NotRestorable`). Disagreeing revisions are no proof of deletion: replies come at different times (a re-read is later than the other replies), so a key rewritten between them can show a different revision at every store with no lock held. A committed delete is applied by its `t >= r` voters, so a deleted key reaches `r` lacking stores. | `client/internal/read/KeyValueObjectReader.scala` `resolve` |
| Q5 | A restored object with refcount 0 is `InvalidObject(provesDeletion = true)`. A read fails `InvalidObject` when more than `w - r` stores answered `ObjectNotFound`/`ObjectMismatch`, and `provesDeletion` is set when more than `w - t` did. A store that applied a deletion answers `ObjectNotFound`. | `BaseObjectReader.scala`; `client/ReadError.scala` `InvalidObject` |
| Q6 | Every apply sets the object's timestamp to the later of its current timestamp and the transaction's start (`later`), so object timestamps never decrease. Only revision-bearing requirements (`checkRevision`, a `KeyValueUpdate` with a required revision) check `state.timestamp > txTimestamp`. A `RefcountUpdate` and a key-level `KeyValueUpdate` do not, so two transactions on one object may commit in the opposite order of their starts. | `server/store/RequirementsApplyer.scala`; `RequirementsChecker.checkRevision`, `checkKVRequirements` |
| Q7 | A KeyValue update moves the object revision only when it has a required revision. | `RequirementsApplyer.scala` |
| Q8 | Stores refuse blind writes as `TransactionBuilder` does: a key Delete needs a `KeyRevision` on that key or a content lock; a key Insert a check on its key, a required revision or a content lock; a min/max/left/right change needs a required revision (except an allocation's initial content). So every key delete fails at a store lacking the key (and is marked there), and every object-level change moves the revision. | `common/transaction/BlindWrites.scala` `BlindWrites.violation`, applied by `RequirementsChecker.refuseBlindWrites` and `TransactionBuilder.refuseBlindWrites` |
| Q9 | A store holding recovered transactions (`Frontend.holding`: CRL still loading, a recovered Tx still loading its objects, a recovered Tx that does not relock waiting for every recovered commit vote to relock, or one deciding its vote) drops every client read, as a silent store would. A recovered commit vote retakes its locks before holding ends. | `Frontend.readObjectForNetwork`, `recoveredTransactionLoaded`; `Tx.completeLoad` |

Q1 with Q2 and Q9 is why an unlocked part of a read reflects every transaction committed before the read began
(invariant E1, section 11).

### 1.3 Terms

- **Store**: `StoreId(poolId, poolIndex)`. **Slice**: the store's IDA-encoded part of an object.
- **Entry**: a record in the ErrorTree ("this store may be behind on this object") or the UnackedCommits tree ("this
  store cast a commit vote on this transaction and had not acknowledged applying it").
- **Snapshot**: the store's copy of an object, recorded on its executor before the repair reads (`RepairSnapshot`,
  `server/store/Reconcile.scala`).
- **Install**: writing the repaired state into the store's memory and backend (`Frontend.reconcileSettled`).
- **Deferred**: a part the read reports locked, or the store itself holds locked. Left alone.
- **Pass**: one repair attempt of an entry's object, by a scan or for a suspect.
- **Lap**: one walk over all of a store's entries in one tree, over as many scans as it takes (5.1).
- **Suspect**: an object that made a transaction vote abort at the store, whose copy there may so be behind (5.6).
- **Stale** (result flag): something the repair would change differs from the snapshot, the object is unsettled on
  the store, or the read cannot be used (or is older than the entry's missed timestamp). Left for a later pass.

---

## 2. Tree schemas

Both trees are Tiered Key Value Lists (`TieredKeyValueList`, KeyValue-object nodes, unsigned lexicographic key
order) rooted in keys of the pool's state object.

### 2.1 Where they live

| Item | Value | Code |
|------|-------|------|
| Pool state keys | `ErrorTreeKey=1`, `AllocationTreeKey=2`, `RepairPolicyKey=5`, `UnackedCommitsTreeKey=6` (others: config, allocation strategy) | `common/metadata/StoragePoolState.scala` |
| Pool state object | Always in the bootstrap pool | CLAUDE.md; `common/metadata/CLAUDE.md` |
| Tree handles | `pool.errorTree`, `pool.allocationTree`, `pool.unackedCommitsTree` | `client/internal/pool/SimpleStoragePool.scala` |
| Node placement | Ordinary pool: the pool's metadata group. Metadata pool: the bootstrap pool. Bootstrap pool: itself | `common/metadata/CLAUDE.md`; `server/store/Bootstrap.scala` |
| One tree per pool | A store's entries are the key range `[poolIndex, poolIndex+1)`; keys compare unsigned, and `poolIndex` is below the IDA width (`IDA.MaxWidth`, 127), so `poolIndex+1` never wraps | `StoreRepairer.scan` |

Repair of pool P reads P's trees from a metadata pool M: an unavailable or degraded M stops repair of P (12.7).
Repair of M reads M's trees from the bootstrap pool. Repair of the bootstrap pool reads its own trees, which are also
swept node by node (10.1).

### 2.2 ErrorTree

| Field | Format | Code |
|-------|--------|------|
| Key | 17 bytes: `poolIndex`, `objectId` (msb, lsb, big-endian). One entry per (store, object). | `MissedUpdateMarker.errorKey`; `StoreRepairer.decodeObjectId` |
| Value | `missedTimestamp` (8, `HLCTimestamp.asLong`), object type (1: 0 Data, 1 KeyValue, 2 unknown), `storePointer` bytes (possibly empty) | `MissedUpdateFinalizationAction.encodeErrorEntry`, `decodeErrorEntry`, `ErrorEntry.pointer` |
| `missedTimestamp` | The start timestamp of the newest missed transaction recorded for (store, object). A store that applies it gets at least that object timestamp (Q6), so a read at least that new can reflect the miss (6.4). The key's own tree timestamp belongs to the marker transaction. | same |
| Tree metadata used | `ValueState.revision` (the marker transaction's id) as the compare-and-delete token and part of the deferral key; `ValueState.timestamp` (its start) as the entry's age | `StoreRepairer.repairErrorEntry` |
| Type and store pointer | With the tree's pool and the key's id they rebuild the object's pointer, which repair needs to read an object the AllocationTree no longer lists, and to delete its slice (FSIF needs the store pointer; an empty one means "by ObjectId", RocksDB). Deletion removes the AllocationTree entry, so the entry is then the only copy. The type is unknown only for a commit error on an object the transaction does not reference, which `RequirementsChecker` never reports. | `MissedUpdateFinalizationAction.writeMissedUpdates` |

### 2.3 UnackedCommits tree

| Field | Format | Code |
|-------|--------|------|
| Key | 17 bytes: `poolIndex`, `transactionId`. One entry per (store, transaction). An entry larger than `UnackedCommitEntry.maxEncodedSize` (half the leaf node size less 64 bytes) is written as chunks, each a complete entry for some of the objects: chunk 0 under the 17-byte key, chunk `i` under it plus `i` as 2 big-endian bytes. Lookups name the head only. | `UnackedCommitEntry.key`, `chunks`, `isHeadKey` |
| Value | `timestamp` (8, T's start), `incarnation` (16, the store's `StoreIncarnation` as the driver heard it, the zero UUID meaning unknown), `count` (4), then `count` x (`length` (4), `ObjectPointer` bytes) | `UnackedCommitEntry.encode`, `decode` |
| Objects | Every object of that store that T changes, traced or traceless | `MissedUpdateFinalizationAction.writeMissedUpdates` (`RequirementsApplyer.changedObjects`) |
| Meaning | The store cast a commit vote the commit may have relied on and had not acknowledged applying T when T was finalized (it sent no `TxCommitted`, or one with `keptForReplay`: a failed backend commit keeps T's CRL state for a reload to replay): it is owed T. A recovered, expiring or late commit vote applies T through the entry when the head names the store's own incarnation or none (every Tx that awaits a lookup holds its own commit vote); one naming another incarnation concludes T committed and applies nothing (`Frontend.unackedLookupComplete`; transaction-recovery.md). Then, or when the store has forgotten T, the entry is left for repair, whose reconcile installs the committed state. Chunk keys keep their first writer's value, so chunks of one entry may differ in incarnation; only the head is looked up. | `Frontend.unackedLookupComplete`; `Host.unackedLookup` |

Repair ignores the incarnation: it reconciles the objects themselves, which is right for any incarnation.

### 2.4 AllocationTree (dependency, not repaired)

Key `objectId.toBytes`, value `ObjectPointer.toArray`. Written by `AllocationFinalizationAction`, which
`TransactionBuilder.addAllocatingObject` adds for every allocated object; removed by `DeletionFinalizationAction`.
Repair uses it as a hint: listed means "read it with this pointer"; absent means "deleted, or its allocation not yet
recorded", and a read decides (section 9).

### 2.5 Policy records

| Record | Key | Default | Code |
|--------|-----|---------|------|
| `RepairPolicy` | pool state `RepairPolicyKey` | `scanIntervalFloor` 30 s, `scanIntervalCap` 15 min, `minErrorEntryAgeForDeletion` 60 s, `proofAfterDeferrals` 10, `bootstrapSweepInterval` 60 s (read from the bootstrap pool's policy only). An absent key gives the default; a non-positive field gives that field's default | `server/repair/RepairPolicy.scala` |
| `HostRepairLimits` | host state `RepairLimitsKey` | `maxConcurrentStoreScans` 4, `maxConcurrentRepairs` 16; a non-positive field gives its default | `server/repair/HostRepairLimits.scala` |

### 2.6 Who writes, who deletes

| Operation | By whom | When |
|-----------|---------|------|
| Insert or advance an ErrorTree entry | `MissedUpdateMarker.writeBatch`, from the finalizing client's `MissedUpdateFinalizationAction` | `errorTimeout` (2 s) after the action executes, for each store that did not report a clean commit |
| Insert an UnackedCommits entry | same batch | same, for each counted commit voter (every store when the voters are unknown) that sent no `TxCommitted`, or one with `keptForReplay`, and hosts an object T changes |
| Insert an ErrorTree entry at `HLCTimestamp.Zero` (or rewrite a held one unchanged) | a host, through `MissedUpdateMarker.mark`: a rebuild (`PendingAllocationSweep.markUnsettled`, a restore whose read reported a write lock, `RebuildingStore.recordAcceptedLoss`, each mark built by `RebuildingStore.missMark`) or a rebuilt store's inherited-growth scan (`StoreRepairer.inheritedGrowthScan`, 10.3) | see section 3, marks that name no transaction |
| Delete either kind | `EntryDeleter` only, through `StoreRepairer.deleteEntriesIfUnchanged` (a batch) or `deleteEntryIfUnchanged` (one) | after the object(s) are reconciled completely or proven deleted (5.5) |
| Point lookup of an ErrorTree entry | `StoreRepairer.lookupEntry` | a suspect (5.6) |
| Point lookup of an UnackedCommits head | `Host.unackedLookup` (`server/store/UnackedCommitLookup.scala`) | a recovered, expiring or late commit vote |
| Applied stubs | not repair's: each store writes and expires its own (`Frontend.expireStubs`; `server/transaction/CLAUDE.md`) | |

---

## 3. Entry production

Details are in [transaction-recovery.md](transaction-recovery.md); what repair relies on:

1. `TransactionBuilder` adds a `MissedUpdateFinalizationAction` to every transaction unless tracking is disabled
   (`disableMissedUpdateTracking`; `AspenClient.newRepairTransaction` for repair proofs; `limitTracking` for writes
   to a pool's own trees, which happens only for the bootstrap pool).
2. The marker action executes when T's finalizer is created, in parallel with T's other finalization actions
   (`RegisteredTransactionFinalizerFactory.Finalizer`). `cancel` (T finalized another way, whose finalization wrote
   the same marks) stops a mark not yet handed to the marker; a handed-off one is written regardless
   (`handedOffStores`).
3. `updateCommitErrors`: when every data store replied and no error names a non-lock-only object, the action completes
   with no marks. Otherwise `execute` schedules `markMissedUpdates` after `errorTimeout` (2 s); stores replying
   meanwhile are not marked.
4. `writeMissedUpdates` builds:
   - `MissedUpdate(store, objectId, type, storePointer, txd.startTimestamp)` for every object a silent store hosts,
     except lock-only objects (`TransactionDescription.lockOnlyObjects`), and for every object a store reported a
     commit error on;
   - `MissedUnackedCommit(store, txid, UnackedCommitEntry(start, incarnation, changedObjectsOfStore))` for every store
     that sent no `TxCommitted` or one with `keptForReplay` (`updateCommitErrors`), is a counted voter (or the voters
     are unknown) and hosts an object T changes.
   Uncounted voters and non-voters are repaired by their ErrorTree marks alone.
5. `MissedUpdateMarker.mark` queues per pool, at most one write outstanding per pool. The queue merges ErrorTree marks
   by (poolIndex, objectId), keeping the later `missedTimestamp`, and UnackedCommits entries by (poolIndex, txid).
   A batch holds at most 256 entries, each kind guaranteed half; a queued key keeps its place when merged. So one
   transaction's ErrorTree marks and UnackedCommits entries can land in different batches (written one after
   another, either kind first).
6. `writeBatch` is one `replaySafe` transaction over both trees, retried until it succeeds except on
   `TransactionCreationError` or `NodeSizeExceeded` (then the batch fails and the driver re-runs the finalizer with
   backoff, `FinalizerRunner.start`). Its puts are conditional (`TKVLInsert.replaces`): an ErrorTree mark
   replaces a held one only for a later `missedTimestamp`, and otherwise writes the held value again, which moves
   its revision; an UnackedCommits entry is written only where none is held (otherwise it is dropped from the batch
   with no write and no requirement). A replaced or new key carries a
   key requirement, so two markers racing on one key abort one batch, which retries.
7. The action completes only when the batch commits; T is not finalized (and its stores do not forget it) before.

Properties used later: every entry is written after T committed and at least 2 s after its finalizer started; an
ErrorTree entry's `missedTimestamp` never moves backward; every ErrorTree mark moves the entry's revision, even one
older than the held entry (12.4); an UnackedCommits entry is never rewritten in place, so its revision changes only
by delete and re-create.

Marks that name no transaction: a rebuild and a rebuilt store's inherited-growth scan record objects as missed at
`HLCTimestamp.Zero` (2.6). Such a mark never displaces a newer one (it is written as the held value again, which still
moves the entry's revision), `mayJoinTransaction(Zero)` is false at once, and the completion gate passes for any read.
The entry then says only "this store's copy may be behind a committed state", which a complete pass from a later read
satisfies by E1. The first two properties above hold for transaction marks only.

---

## 4. Scheduling and limits

### 4.1 RepairService

One `RepairService` per host (`server/Host.scala`). `sweep()` is a non-concurrent polling task with a fixed 30 s
tick (`RepairService.TickPeriod`; stall report after 6 h).

```
sweep():
  repairable = target.repairableStoreIds   -- HostCopies.repairable, published in HostStoreView (4.4)
  refreshLimits()                          -- 15 s deadline (MetadataDeadline); keeps the last good value; a raised
                                           -- permit limit serves waiting repairs at once
  due = selectDue(repairable, now)         -- drops state of departed stores; admits new ones (not due this tick);
                                           -- a store is due when its scan is, or (bootstrap pool) its sweep is
  refreshPolicies(pools of due)            -- per pool, 15 s deadline, last good or default
  runBoundedParallel(due, maxConcurrentStoreScans)(scanOne)
scanOne(store):                            -- skipped, and the store stays due, while a scan or part of a requested
                                           -- sweep of it is under way (4.6)
  if scan due:
    kept = keptOf(store)                   -- the store's DeferralState and StoreRepairState
    (found, cutOff) = withDeadline(90 s)(StoreRepairer.scan(store, policy, kept.deferral, control, kept.repair))
      on ScanTimedOut: control.cancel(); (found, cutOff) = (control.sawEntries, true)
      on ReadTimeout: (found, cutOff) = (control.sawEntries, true)          -- a read of the walk gave up (12.7)
      on any other failure: (false, false)
    scanStates[store] = ScanState.advance(prev, now, found, cutOff, policy)
  if sweep due (after the scan settles):
    again = withDeadline(90 s)(sweepBootstrapTrees(...)).needsAnotherPass  -- failure or timeout: true
    sweepDue[store] = ScanState.nextSweep(now, again, policy)
```

A newly seen store is admitted at the floor, due at a random time inside the first floor interval. Because the tick
is 30 s, a floor below 30 s acts as 30 s. Suspects (5.6) wait for neither the tick nor a scan slot.

`HostCopies.repairable` (the host's copy registry, republished into `HostStoreView.repairable` after every change)
holds for a store that is Served here, not Closing, with no Rebuild work Running or Abandoned (`HostCopies.RebuildReads`:
a running rebuild reads everything), no TransferOut work on any device, and not being sent by the store transfer
service. A queued rebuild, or one discarding the lost copy, reads nothing yet and does not stop a served copy's scans.

What a store's repairs keep between scans is in memory only (`RepairService.Kept`): its `DeferralState` (8.1), its
`StoreRepairState` (claims, the two trees' laps and entry deleters, the UnackedCommits entries under way) and its
suspects. A store leaving the set loses it, and its `ScanState`, at the next tick. When repairable again it is admitted
afresh (above), and both its laps start at the beginning.

### 4.2 Pacing (`ScanState`)

| Outcome | Next interval |
|---------|---------------|
| Cut off after seeing an entry: a part's walk stopped by the ErrorTree share (5.1), or the scan, or a read of its walk, timed out | none: due at the next tick, to go on where it stopped |
| Any other scan that saw an entry in either tree (repaired, deferred or skipped), or whose UnackedCommits part was held up by entries of earlier scans (5.3) | floor |
| Clean scan, or a failed one, or one timed out before seeing any entry | `min(2 * current, cap)`, at least floor |

The next due time is `now + interval` jittered by +/-25 %. After a cut-off scan the current interval is the floor. A
bootstrap store's sweep is paced apart from its scan (`sweepDue`), and never moves it:

| Sweep outcome | Next sweep |
|---------------|------------|
| Admitted (new store) | random offset inside `min(floor, bootstrapSweepInterval)` |
| Needs another pass (reconciled, incomplete, walk missed nodes), failed, or timed out | `min(floor, bootstrapSweepInterval)` |
| Clean | `bootstrapSweepInterval` |

Sweep intervals are jittered the same way; like the floor, one below the tick acts as the tick.

### 4.3 Bounds

| Bound | Value | Code |
|-------|-------|------|
| Concurrent store scans per host | 4 by default | `HostRepairLimits` |
| Scan deadline, bootstrap sweep deadline | 90 s each (`ScanDeadline`, `SweepDeadline`): each read times out (12.7), but a scan makes many, and the reads and commit of an entry delete have no limit, so without a bound one sick pool could wedge the single-flight sweep | `RepairService.withDeadline` |
| Metadata reads (policy, limits) | 15 s | `MetadataDeadline` |
| Entries repaired at once by one scan | 8; the walk waits for a free slot. An UnackedCommits entry's objects go one at a time | `StoreRepairer.MaxEntriesPerScan`, `EntrySlots`; `repairUnackedObjects` |
| ErrorTree share of a scan | no ErrorTree entry is started once 60 s of the scan have passed | `StoreRepairer.ErrorTreeShare` |
| Objects repaired at once per host | 16 by default, over scans, suspects and sweeps (4.5) | `RepairPermits`; `HostRepairLimits.maxConcurrentRepairs` |
| One object's repair; each step of an entry delete | given up after 60 s | `StoreRepairer.RepairDeadline`, `RepairDeadlines` |
| One object read | 15 s (12.8) | `StoreRepairer.ObjectReadTimeout` |
| Entry deletes per store and tree | one transaction outstanding, of up to 64 entries; at most one delete waiting per entry key; at most 3 batches before the entries left go singly (5.5) | `EntryDeleter` |
| Suspects per store | 1,024 objects; an object is ignored until 10 s after its last handling ended, which is when its repair has, not its entry's delete (5.6) | `SuspectSet` |
| Suspect lookups | one outstanding per store, 16 per host, each given up after 15 s | `SuspectRepairs` |
| Requested sweeps (4.6) | parts of at most `maxConcurrentStoreScans` stores at once, apart from the tick's scans; each part ends after 90 s | `RequestedSweeps`; `RepairService.sweepPermits` |
| A failing entry callback | logged at error by the walk, which continues | `TierEngine.walk` |

A timed-out scan is cancelled (`ScanControl.cancel`), but what it has begun goes on in the background, since a hung
read cannot be interrupted. It starts no further entry, reads no further node (`foreachInRange`'s `stopWhen`), ends no
lap and prunes nothing, and the store's next scan shares its state. An entry whose repair has started runs to its end,
delete included (for an UnackedCommits entry: its first repair, 5.3). One still waiting for its claim or permit is
passed over. A reconcile in flight at the cancel still records its result, which can bring a proof one pass early
(safe). Why late work loses no entry: 5.7.

### 4.4 Ownership fence and store departure

- **Fence** (`StoreRepairer.OwnershipFence`, `ownedHere`): a scan runs only while the pool's state entry for the store
  names this host and the device the store is loaded from here (`RepairTarget.localDevice`, from
  `HostStoreView.storeDevices`). Each batch of entry deletes re-checks it, sharing one read for `OwnershipRecheck`
  (1 s). A failed check leaves the batch's entries and abandons the rest of the scan. A suspect's repair has a fence of
  its own, checked at its start and before its delete in the same way. A batch asks the fence of its first entry: if
  that is a suspect's, a failed check abandons the suspect's repair, and the scan learns of it at its own next check.
  So a superseded copy (left on a device declared failed, or on another device of the same host) never consumes
  entries the current copy needs. The bootstrap sweep checks once at its start; it deletes nothing.
- **Departure**: the walk checks `abandoned` (cancelled, fence lost, or `!isRepairable`) before it reads a node and
  before it starts an entry, and a repair checks it again before it asks for a permit and once it holds one. A suspect's
  repair also stops for good once the store's kept state (4.1) has been dropped, even if the store has returned. The
  `RepairTarget` operations (`snapshot`, `reconcile`, `repairDelete`) fail with `StoreNotHosted` for a store that has
  left (`StoreRouter.snapshotForRepair` etc.), and with `IllegalStateException` for a fail-stopped store, so a
  departed store is never treated as repaired and its entries stay for its new host.

### 4.5 Permits, claims and deadlines

Every repair of an object, by a scan, a suspect or the bootstrap sweep, goes through `StoreRepairer.repairClaimed`:

1. **Claim** (`ObjectClaims`, one set per store): one repair of an object at a store at a time. An ErrorTree entry whose
   object is claimed is left, by a scan counted deferred, by a suspect to its cooldown. An UnackedCommits object and a
   sweep's node wait for the claim. No one waits for a claim while holding a permit or another claim, so claims cannot
   deadlock. Safety does not rest on it: two reconciles of one object are each checked against their snapshot (7), and
   `DeferralState` narrows a pass by the entry's revision (8.1). It keeps them from displacing each other, and from
   mixing their counts.
2. **Permit** (`RepairPermits`, one set per host): a repair can hold whole copies of an object in memory. A free permit
   goes to a waiting suspect first, but suspects hold at most half of them (at least one), so scans go on. With a limit
   of 1 the two alternate while both wait.
3. **Repair**, given up after `RepairDeadline` (60 s), counted from here. A queued claim or permit cannot be
   withdrawn: a repair whose scan stopped meanwhile takes it and gives it back unused.
4. Both are released, whatever the outcome. The entry's delete (5.5) is queued after that and needs neither.

### 4.6 Requested sweeps

Before a store is taken away, the other stores of its pool must have repaired what they missed. So whoever starts the
transfer asks their hosts whether they are *swept* (`StoreSweptQuery`, `RepairService.isSwept`, `RequestedSweeps`). The
host answers at once, from memory:

```
isSwept(S):                                       -- on the control thread: no blocking, no I/O
  S not repairable here: drop its request and completed sweep; no
  instance = the Store object loaded now          -- a new one with every load, compared by reference
  a sweep of this instance completed <= 2 min ago, and was not too old then: yes
  a request for this instance: note that it was asked about now
  none: record one at R = now (monotonic clock); scan S now, unless a scan is under way;
                                run the sweep from R + 30 s (TransferSafety.SettleAfterPoolChange)
  no
sweep, from R + 30 s, in parts, each with a permit of the sweeps' own gate and no scan of S beside it:
  drop the request if S is not repairable here, is another instance, or its pool records it elsewhere,
    or, before a part starts, if no one has asked about it for 5 minutes (RequestedSweeps.AbandonedAfter)
  wait while S is a rebuilt store whose inherited-growth scan has not succeeded (10.3)
  bootstrap pool only: sweepBootstrapTrees (10.1), until a run is owned, walkComplete and has incomplete == 0
  StoreRepairer.sweepPart, until it returns true
  S still repairable and the same instance:
      <= 2 minutes since the first part began (RequestedSweeps.MaxSweepAge): completed
      else: begin another at once, from the start (tree nodes and entries), under the same request
```

`sweepPart` walks all of the store's entries once, first the ErrorTree and then the UnackedCommits tree, over as many
parts as that takes, and then retries those not repaired until each is (`SweepProgress`). An entry it cannot repair
holds up the pool's transfers. What a sweep waits for is logged at warn once a minute. Callers ask every 5 s while they
want an answer, so the 5 minutes end only sweeps nobody waits for. A part under way then is not interrupted, and still
completes the sweep if it returns true. The next ask starts a new request, with its own 30 s.

**What a completed sweep proves.** Every update that S missed before R, and whose mark was written by R + 30 s, is
repaired at S:

- *Its mark is in a tree when the walk begins*, or a repair has deleted it, having completed the object. A mark is
  normally written at most about 22 s after the transaction started (the horizon plus `MaxStartLead`).
- *The walk finds it.* It covers all of S's keys. A later mark may rewrite the entry but keeps its key, and an entry gone
  by the time it is looked at was deleted by a complete repair.
- *Found, it is repaired, or cannot stand for that miss.* Repaired means that the reconcile was complete, or the object
  proven deleted. The entry itself may stay (5.4). A rewritten entry carries the newest miss, so a complete reconcile
  covers the older ones too. The phase-A shortcut (5.3) can miss only a transaction that committed after the sweep began.
- *S was not away after R.* Being loaded again makes it another instance, for which neither the request nor the sweep
  counts. A reload is noticed at any moment, as the instance is read before R and compared after the last part. A
  network cut is not noticed, but what it made S miss before R is covered.

**How old it may be.** A sweep says nothing of what S missed after R: such misses may be marked behind the walk. One that
stayed open for long, for an entry that could not be repaired, could so complete just after a cut and say yes although
all that S missed during the cut is unrepaired. So it does not count if it took more than 2 minutes. The time that its
parts wait for a permit in between counts toward them.

Two kinds of entry are too young to be repaired, and are passed over:

- An UnackedCommits entry whose transaction S may still join. Its key is the transaction, so it never stands for another
  one. That transaction started within the horizon of now, and now is at least 30 s after R: it is no miss from before R.
- An ErrorTree entry of an object that the AllocationTree does not list, younger than
  `RepairPolicy.minErrorEntryAgeForDeletion` (60 s). The object is still being allocated, so it has no older miss, or it is
  deleted, so nothing of it is missing. An entry the sweep had found unrepaired before is not passed over for this: a
  later mark may have made it look young.

**Limits.** None of these is prevented:

- A mark that could not be written by R + 30 s is not covered. Marks are retried until they succeed, so this takes
  metadata trees that cannot be written, which the sweep can normally not read then either.
- An ordinary miss after R may be left. The next transfer can leave its object with one copy too few.
- So may the misses of a network cut that falls within the sweep's own 2 minutes, or within the 2 minutes for which it
  counts.
- A store whose every full sweep takes longer than 2 minutes is never swept, and holds up its pool's transfers.
- An unlisted object's ErrorTree entry aged between 30 s and 60 s (or whatever `minErrorEntryAgeForDeletion` is set to) is
  passed over although it may be from before R. It matters only if the object is live, so only if the finalization of its
  allocation has been stuck for over 30 s.
- The walk uses ordinary reads. An entry whose commit no store of the metadata pool has applied yet can be missed.
- A sweep that finds more than 1024 unrepaired entries starts over, and forgets which they were. One of an unlisted object
  that was rewritten meanwhile can then pass as too young. This too needs a stuck allocation.

---

## 5. The scan and suspects

### 5.1 Per store

```
scan(store, policy, deferral, control, state):          -- StoreRepairer.scan
  if !fence.stillOwned(): return empty result (warned)
  pool = client.getStoragePool(store.poolId)
  walk(pool.errorTree, state.errorLap, timeUp = 60 s of the scan have passed)(repairErrorEntry)     -- phase A
  walk(pool.unackedCommitsTree, state.unackedLap, timeUp = never)(repairUnackedEntry)               -- phase B
  return ScanResult(seen, repaired, deferred, unackedSeen, cutOff, heldUp)
walk(tree, lap, timeUp)(repair):                        -- phase B: also stopped while 8 or more entries of earlier
                                                        -- scans are under way (5.3): heldUp = true
  if control.cancelled: return
  part = lap.start()                                    -- where the part before it stopped
  tree.foreachInRange(max([poolIndex], part.from), [poolIndex+1], stopWhen = timeUp || abandoned):
      wait for one of 8 slots; start repair(entry) in it; go on with the walk
  wait until every slot is free                         -- also when a tree read failed
  if stopped by time and the part saw an entry: cutOff = true
  if the walk reached the end, nothing was passed over and !control.cancelled:
      lap.finish()                                      -- the next part starts at the beginning
      deferral.endLap(this tree)                        -- drops records of entries not seen in the lap (8.1)
```

An entry holds its slot until its delete has settled. So all of phase A's work, deletes included, has ended before phase
B starts, which its shortcut (5.3) relies on, and a scan completes only once all of its work has settled.

The walk hands each callback the entries of the node it just read, so the `ValueState` the callback holds may be
older than the live value; deletion is therefore guarded by revision (5.5). Entries added during the walk may or may
not be visited. A join that deletes a node the walk was about to read makes it resume from the last key it visited
(`TierEngine.walk`, `MaxJoinRaceRestarts`).

**Laps** (`Lap`, one per store and tree). Each scan's walk of a tree is a part of that tree's lap. The next part
starts at the lowest entry this one began and did not handle, else just after the last one it handled. *Handled* means
that the entry's work has ended, whatever came of it: repaired, deferred, skipped as claimed, failed, malformed or
given up. An UnackedCommits entry is handled as soon as its first repair starts (5.3). An entry passed over (the scan
was cancelled, or the store is not repairable or not owned here) is not handled, and the part does not count as having
reached the end.

A part whose walk read the tree but reached no entry starts its next part at the beginning: its read failed or
timed out. The unreadable node may stay so for long, and the entries before it must not wait for it. A
part that reached an entry keeps the position, even if no permit was free for it, and so does one that never read.

Each tree normally has a share of every scan because ObjectIds are random: under a steady load new ErrorTree entries
keep landing ahead of the walk, and without `ErrorTreeShare` the UnackedCommits entries might wait until the load
stops. The share stops only new entries: ErrorTree work still running at 60 s, such as a repair
parked on a busy store, is waited for and can use up the rest of the scan (13).

### 5.2 ErrorTree entry (phase A): `repairErrorEntry`

```
if abandoned: passed over; return
seen += 1; decode objectId, (missedTs, type, storePointer); entryKey = errorDeferralKey(key)
deferral.seen(entryKey)                                                                -- 8.1
mayJoin = target.mayJoinTransaction(store, missedTs)                                   -- 5.4
if objectId is claimed: deferred += 1; return                                          -- 4.5
under the claim and a permit, for at most RepairDeadline:     -- deferral reads and writes at value.revision (8.1)
  alloc = pool.allocationTree.get(objectId)
  listed:              done = repairListed(store, pointer(alloc), missedTs, entryKey)  -- 6, 9.2
  absent, mayJoin:     done = false
  absent, age(value.timestamp) >= minErrorEntryAgeForDeletion (60 s):
                       done = repairAbsent(store, entry's pointer, missedTs, entryKey, typeKnown)    -- 9.2
  absent, younger:     done = false
  if done: deferral.clear(entryKey)
if done && !mayJoin && deleteIfStillOwned(errorDeleter, value.revision, key):          -- 5.5
     counts.recordCompleted(objectId, missedTs); repaired += 1
else: deferred += 1                                    -- given up, not complete, may join, fence lost, delete timed out
```

The code is `repairEntryObject`, which a suspect's repair shares (5.6).

`repairListed` turns `InvalidObject` and `ReadTimeout` into "not done" (or a deletion, 9.2); `repairAbsent` turns any
failure of its deciding read into "not done". Any other exception in the callback (a decode failure, a
`CorruptedObject` read, `StoreNotHosted`, a fail-stopped store, a failure of `repairAbsent`'s follow-up
`repairUpdate`, a delete that aborts on its revision) leaves the entry, records nothing in `Counts` and is logged at
error, and the other entries go on. A delete that finds the key gone (`RepairEntryGone`: another repair, usually a
suspect's, deleted the entry after the walk read it) is logged at debug, and the entry is neither counted repaired nor
recorded as completed.

### 5.3 UnackedCommits entry (phase B): `repairUnackedEntry`, `repairUnackedObjects`

```
if abandoned: passed over; return
unackedSeen += 1; txid = decodeTransactionId(key); entry = decode(value)
deferral.seen(each of the entry's deferral keys)                   -- 8.1
if target.holdsTransaction(store, txid): deferred += 1; return     -- live Tx, or store loading its CRL or not loaded
if target.mayJoinTransaction(store, entry.timestamp): deferred += 1; return                  -- 5.4
if key in state.unackedUnderWay: deferred += 1; return               -- an earlier scan is still repairing it
for each ptr in entry.objects, one at a time:
    if counts.completedAt(ptr.id) >= entry.timestamp: complete           -- phase A completed it this scan
    else under its claim (waited for) and a permit, for at most RepairDeadline:
         at the entry's first repair: unackedUnderWay += key; the entry is handled in its lap (5.1)
         alloc = allocationTree.get(ptr.id)
         absent and value.timestamp old enough: repairAbsent(store, ptr, entry.timestamp, unackedDeferralKey)
         absent, too young:                     incomplete
         listed:                                repairListed(store, ptr, entry.timestamp, unackedDeferralKey)
if all complete: clear deferral keys; deleteIfStillOwned(unackedDeleter, value.revision, key)
else deferred += 1
unackedUnderWay -= key
```

**Running on.** Once its first repair has started, an entry runs to its end, delete included, even if its scan is
cancelled. Only the store leaving stops it. Its objects go one at a time, so an entry with many, or with some whose
reads time out, may need longer than a scan has. If each scan stopped it and the next resumed at it, the lap would never
get past it. For the same reason it counts as handled from its first repair on. A later scan that reaches it while it is
under way leaves it alone.

Such entries must not pile up scan after scan. While 8 or more entries of earlier scans are under way
(`StoreRepairState.unackedOfEarlierScans`), a scan starts no further one. Its phase B ends there, as if cut off: the lap
does not end, and the next part starts at the entry not begun. A scan's own entries do not count, so a store has at most
15 under way while it keeps its state (4.1): 7 of earlier scans and 8 of the present one. The next scan comes after the floor interval (4.2), not at
the next tick as after a part cut off by time, since the entries in the way may hang for long: each object of theirs may
take up to `RepairDeadline` once it has its claim and permit.

`holdsTransaction` is `Frontend.mayHoldTransaction` (`awaitingCrl || transactions.contains(txid)`), read from the scan
thread through `@volatile` fields (`StoreRouter.holdsTransaction`). A store not loaded at that instant counts as holding
T: it may be served again before the scan acts on the entry, with a recovered commit vote on T that has yet to look the
entry up. While the store holds T, its Tx applies T itself (through the entry when it names the store's incarnation).
Each chunk of a chunked entry is repaired and deleted as an entry of its own; all are skipped while the store holds T.

The phase-A shortcut: phase A records each object it completed with the entry's `missedTimestamp`
(`Counts.recordCompleted`); phase B treats an object recorded at or after the UnackedCommits entry's timestamp as
complete with no allocation-tree read, snapshot or reconcile. A silent voter has both kinds of entry for every
object, so its UnackedCommits entry then costs only its delete. What a suspect's repair completed is not recorded, and
nothing is carried from scan to scan: that costs an extra read. Phase A records an object only once the entry's
delete committed: a mark written between the walk's read of the entry and the delete (including one for an
earlier-started transaction that committed after phase A's object read, 12.4) moves the entry's revision and fails
that delete. A mark may also land after the delete: T's UnackedCommits entry and its ErrorTree marks can be in
different marker batches (section 3, step 5), so phase B can find T's entry while T's mark for an object is still
queued, and the shortcut can then complete the object for T from a phase-A read that preceded T's commit. That mark
still follows: every object of an UnackedCommits entry that the store did not apply also gets an ErrorTree mark from
the same finalization (a store that sent no TxCommitted is marked for every hosted object that is not lock-only, and a
changed object is never lock-only; a `keptForReplay` store reported every object it did not apply as a commit error,
and an object it applied owes nothing), T is not finalized before both are written, and the mark creates a fresh
entry that a later pass repairs from a read after T's commit. (A requested sweep, 4.6, does not wait for that pass: T
committed after phase A's read, so after the sweep began, and is no miss the sweep has to find.) Deleting the UnackedCommits entry early costs nothing
else: S cannot join T any more (5.4), so no Tx of S looks it up.

### 5.4 Waiting until the store can no longer join the transaction

Both kinds of entry are left for a later pass while `RepairTarget.mayJoinTransaction(store, start)` holds: the entry's
transaction T started within the horizon (`TransactionHorizon.Horizon`, 20 s) before now, by this host's wall clock
(`StoreRouter.mayJoinTransaction`). Until then a replayed prepare could still create a Tx for T at the store after the
scan's `holdsTransaction` check, apply T after the reconcile, and the entry would be deleted under that apply.

T's age alone decides, whether or not the store is loaded or would refuse T now. A store refuses every prepare for a
transaction it does not hold that started below its forget floor (`Frontend.receivePrepare`, `refusePrepare`). The
floor (`Frontend.forgetFloorMillis`) is the latest of `now - horizon`, the store's load floor and the status cache's
eviction watermark. The load floor (`loadFloorMillis`) is the load plus `MaxStartLead`, or the join ceiling the store's
previous life on this host ran under when lower (`JoinCeiling.boundAtLoad`), and at least an arrival from another host
plus `RebuildingStore.AcceptorSinceMargin` (10 s); a load within that margin of the arrival uses the load plus the
margin. So the load floor can drop when the store is loaded again on this host: a load 9 s after an arrival gives a
floor 19 s after it, one 5 s later may give a floor 16 s after it. A transaction the first life refused can be joined
by the second. The age is what no later life forgets:

- **On this host**, every life's floor is at least `now - horizon`, by the same clock and the same horizon, and that
  only rises (a clock stepped back aside, as for the forget floor itself). A start below it at the check is below the
  floor of the store as loaded then and after every later load.
- **On another host**, the store arrives after the check, and its floor there is at least the arrival plus 10 s by
  that host's clock. T started more than 20 s before the check, so it is below that floor unless the two clocks differ
  by 30 s, far more than the 8 s of skew the arrival margin allows for.

The one Tx created below the floor is a rebuilt store's muted Tx for a transaction started before its acceptor
(`acceptorSince`, `Frontend.createTx`): it takes no part and applies nothing (`Tx.muted`), at most proving the commit
to its driver, and it is forgotten once its objects load unless proven committed (`Frontend.forgetMuted`); while it
exists, `holdsTransaction` skips the UnackedCommits entry.

The wait is at most the horizon plus `MaxStartLead` (2 s) plus clock skew (the margin is shorter than the horizon).
For an ErrorTree entry the check uses `missedTimestamp`, the newest merged miss; older merged misses started earlier
and are past the horizon too. Only the entry's delete waits: its listed object is still reconciled while the store may
join. A reconcile is safe at any time (installing committed state is what every pass does, and the bootstrap sweep
reconciles with no such gate); what the wait protects is the entry outliving a late apply, and the entry is kept.
Without this, an object written more often than once a horizon keeps its entry joinable for as long as the writes go
on (every mark moves `missedTimestamp` forward) while the store, behind on the object, votes abort on each write:
margin lost to asynchrony alone. An object the AllocationTree does not list still waits whole, since its handling may
delete the store's copy.

### 5.5 Entry deletion and its guard

A repaired entry is queued with its tree's `EntryDeleter` (one per store and tree, shared by scans and suspects), which
has one transaction outstanding at a time and takes up to 64 queued entries into the next. For each batch it
re-checks the fence (4.4), then runs `StoreRepairer.deleteEntriesIfUnchanged`: an ordinary transaction
(`client.newTransaction()`) that deletes the keys through the tree (`TieredKeyValueList.prepareUpdates` with
`deletesAtRevision`), each under the requirement `KeyRevision(key, entryRevision)`, the revision its repair was given.
It deletes every one of them or none. The `KeyRevision`s are also the transaction's pin.

One entry rewritten or gone since its repair fails the whole batch with `KeyNotAtRevision`, and on a busy tree most
batches hold some. The deleter then looks up the revision each of the batch's keys is held at now
(`StoreRepairer.entryRevisions`), fails the entries rewritten (`KeyNotAtRevision`) or gone (`RepairEntryGone`), and
after another fence check deletes the rest as a batch again. The lookup only decides what is left out. A wrong answer
deletes nothing: an entry left out stays for a later pass, and one left in is still deleted only at its own revision.

After `EntryDeleter.MaxBatchAttempts` (3) batches, or if a batch or the lookup fails in any other way, the entries left
are deleted one after another, after another fence check, each in a transaction of its own (`deleteEntryIfUnchanged`,
under the same requirement), and each settles by its own outcome. If a step (fence check, batch, lookup or single
delete) times out after `RepairDeadline`, or a read of the lookup times out (12.7), every entry of the batch not yet
settled fails, without single deletes: a hung transaction may still commit, and they would collide with it, and a tree
that cannot be read would hang them too. Those entries count as still there, and the next
batch runs.

**One waiting delete per key.** An object may be repaired again while its entry's delete waits (5.6), so a key may be
requested twice.
- At the same revision the requests share the waiting delete and its outcome. The delete starts after both requests, so
  after both repairs, and a commit shows that the entry was at that revision until then. So for each caller no mark was
  written between its repair's read and the delete, which is all that `recordCompleted` (5.3) needs. A delete already
  under way is not shared: it may have committed before the later repair read the object.
- At another revision the later request takes the waiting one's place in the queue, and the earlier caller's delete
  settles as not done. At most one of the two could have succeeded, as the entry is at one revision. Revisions have no
  order, so a scan that read the entry before it was rewritten can displace the request at the live revision. Then the
  delete fails, and the entry stays for a later pass.

One at a time matters for the trees' shape, not for safety: two concurrent deletes that take a node's last two keys each
still see the other's key, so neither would start the removal of the emptied node. Deleting through the tree, not the
node, lets an emptied node be joined or removed (the join and tail-removal finalization actions), so the trees shrink as
repair drains them. A node that holds the boundary between two stores' key ranges can still be left empty by their two
deleters (13). The delete is tracked, with
`MissedUpdateFinalizationAction.limitTracking(entryPool, tx)` disabling tracking only when the delete touches the
entry's own pool, which is the bootstrap pool's own trees (a store of the metadata pool that misses it gets an entry
one level closer to the bootstrap pool, so the chain ends there).

If any writer replaced the entry since it was read, the requirement fails and the delete aborts; the next pass
sees the new entry. A delete and a concurrent marker write of the same key collide (both require the key); one
orders first. A key already gone fails with `RepairEntryGone`, costing nothing.

### 5.6 Suspects

Two objects can each have one stale copy, on different stores. A transaction over both then gets too few commit votes
and aborts until repair reaches one of the copies, which in a long backlog can take many minutes. So a copy that makes
transactions abort is repaired out of the scan's order.

**Report.** When a store decides an abort vote by checking the requirements, `Tx.decideDisposition` reports each
object whose own error can mean that the copy is behind (`RequirementError.mayBeBehind`: a revision, refcount,
content, key-existence or range mismatch, or `MissingObject`), once the vote is fixed. Collisions and store-local
refusals are not reported, nor is a vote given unchecked, a recovered vote, or a commit proven instead of voted on.
The report goes through `Frontend.onSuspect` and `DeviceControl.onSuspect` to `RepairService.suspect`. It changes no
vote and no outcome. It runs on the store's executor, takes constant time, waits for no lock, does no I/O and never
throws.

**The set** (`SuspectSet`, one per store). Hot, healthy objects are reported as often as blocked ones, so the cost
must follow the number of objects, not of aborts. An object is in the set from its report until 10 s after its
handling ended, whatever came of it, and is ignored meanwhile. A report that finds 1,024 objects there is dropped.
Neither is remembered: an object that really blocks transactions goes on aborting them, and is reported again.

**Handling** (`SuspectRepairs`, one drain loop per store):

```
for each suspect in order of report, one lookup at a time:
  (key, value) = errorTree.get(errorKey(store, id))       -- one of 16 lookups per host, given up after 15 s
  start the next lookup, and meanwhile:
  if an entry was found: repairSuspect(store, key, value) -- fence, then repairEntryObject (5.2), delete queued
  once the repair has ended (claim and permit released): cooldown of 10 s
```

The handling does not wait for the entry's delete (decided during implementation, 2026-12-28), which on a busy tree can
wait for minutes. The store may miss a newer write meanwhile and block transactions again, and reports of the object
must then count. So the object may be repaired again while its first delete waits: 5.7 says why that delete stays right.

A lookup is a partial read of one key and holds no object, so it takes no repair permit, and slow repairs do not hold
up lookups. `repairSuspect` is the scan's own repair of an ErrorTree entry, with three differences: it takes a
suspect's permit (4.5); it asks the store from its first pass to wait for the object to settle (8.2), since a suspect
is being written; and it does not queue its delete once the store's kept state has been dropped (4.1). An object with
no ErrorTree entry, one that only has an UnackedCommits entry included, is not repaired this way.

Suspects shorten the wait for a repair; nothing depends on them. A report that is ignored, dropped or lost in a restart
leaves the entry to the scan.

### 5.7 Concurrent, late and abandoned work: why no entry is lost

Two things could lose an entry: deleting it without a complete repair, or deleting it when it records a later miss
than the repair covered. Every delete, a scan's or a suspect's, follows a complete result of its own pass (E8) and
requires the revision that pass was given (E9). A mark written on an ErrorTree entry after that revision moves it, so
the delete fails. A repeated mark leaves a held UnackedCommits entry as it is (`MissedUpdateMarker`), and need not
move it: it names the same transaction, which committed before the entry was first written and so before the repair's
read. That leaves these cases:

- **Batched deletes.** A batch requires every entry's own revision and commits whole or not at all, so it deletes no
  entry that a single delete would have left. An entry counts as deleted only once its transaction committed, so
  `recordCompleted` (5.3) keeps its meaning.
- **A repair while an earlier one's delete waits.** A suspect may be repaired again before its entry's delete has run
  (5.6), as a scan may repair an entry whose delete was given up. The waiting delete stays right. It was queued after a
  complete repair at revision R, and so removes only an entry whose every recorded miss that repair settled. Nothing
  later undoes this: the copy never goes back to an older state, and the second repair is checked against its own
  snapshot (E3). If the store misses a newer write, its mark moves the entry from R and the delete fails, or finds the
  entry deleted and writes a fresh one (12.4). If the second repair is given R too and does not complete, the entry may
  still go: what that repair left undone is no miss recorded at R, but a lock or a busy copy it met, or a newer write
  whose own mark is still to come. A narrowing it leaves carries R, which no later entry has (8.1).
- **A repair given up at its deadline.** Its caller gets no result, so it deletes no entry and completes no
  UnackedCommits entry. The abandoned work may still install: it is checked against its own snapshot as any reconcile
  (E3), beside a later pass too, where whichever installs second finds the copy changed and is stale on those parts.
  It may still drop a slice: only on a proven deletion, which stays true. It records nothing more in `DeferralState`
  (`EntryDeferral.giveUp`, called before the claim is released). It may read a narrowing that a later pass of the
  same entry revision recorded, which limits only what it installs.
- **A delete given up at its deadline.** It may commit later, even beside another delete. The entry it then removes is
  still at the revision whose repair was complete, so the delete is right whenever it lands. Its caller treats the entry
  as still there, which costs at most another pass.
- **An entry running on after its scan was cancelled.** Nothing it relies on expires. An UnackedCommits entry's
  transaction was past the horizon, so no life of the store can join it (5.4), and the store did not hold it. What its
  scan's `completedAt` says of an object stays true, since the argument of 5.3 does not depend on when phase B looks.
  Only that scan's phase A writes to it, and that had ended. The fence and the revision guard its delete, and a later
  scan leaves it alone (`unackedUnderWay`), and starts none of its own while too many run on (5.3).
- **Resumed laps.** A lap's position decides only which entries are looked at and when. No entry is removed for being
  before it or not found by a walk. A lost or reset position costs a walk over entries already handled. A cancelled
  scan moves only its own part, which the next part no longer looks at, so it cannot carry the lap past entries it did
  not handle. The end of a lap also drops records of `DeferralState`, perhaps while a pass runs; 8.1 says why that
  narrows no later pass wrongly.
- **Suspects beside scans.** Both use the same repair, under one claim per object, and one deleter. If a suspect
  deletes an entry a scan has read, the scan's delete finds it gone and records nothing, so phase B reads the object
  again. If a scan holds an older `ValueState` of an entry than a suspect repaired, its delete fails on the revision.
- **A store that leaves and returns.** Its entries stay. If a tick (`RepairService.selectDue`) finds it gone, its kept
  state (4.1) is dropped and it returns to a new one, which shares no claims, laps, deleters or deferral records with
  the old. An old repair and a new one can then run at once; each is guarded by its snapshot, and neither narrows the
  other. If it returns between two ticks it keeps its kept state, so its repairs go on under the same claims and laps,
  as if it had not left; 8.1 says why a kept narrowing is still right. A step of an old repair that reaches a store no
  longer here fails (4.4).
- **A delete that lands after the store left.** The fence found the store owned here, and the repair was complete, its
  backend write included, so a copy that moved carries the repaired state. A rebuild needs the entry no more, even one
  that began before the delete landed, or that was paused and resumes from its checkpoint. The entry, at the revision
  deleted, was observed by its repair while the old copy was served here, and a rebuild reads nothing until that copy
  is out of service. Every transaction the entry records had committed by then, so every read of the rebuild reflects
  it (E1), those before a pause included. A checkpoint of an earlier Rebuilding episode, whose reads might be older, is
  discarded (`RebuildingStore.walkPass`). A mark for a later transaction moves the revision, and the delete fails.
  This rests on a copy being out of service before its successor is built, with the exceptions accepted in
  [cross-document-review.md](cross-document-review.md) 2.2.

---

## 6. Reconcile: the per-object algorithm

`StoreRepairer.repairUpdate` runs the steps; `Reconcile.plan` is the pure decision; `Frontend.reconcileForRepair` and
`reconcileSettled` apply it on the store's executor.

### 6.1 Steps

```
repairUpdate(store, ptr, minTimestamp, entryKey, policy, deferral, hold, mayCountProofs, settleFirst):
  snap = target.snapshot(store, ptr)              -- Frontend.snapshotForRepair, on the executor
  snap = snap.copy(only = deferral.deferredKeys(entryKey)            (only with mayCountProofs),
                   minTimestamp = minTimestamp,
                   awaitSettle = settleFirst (a suspect)
                              || staleCount(entryKey) >= ParkAfterStalePasses (3)  (only with mayCountProofs))
  os   = client.read(ptr)                         -- a full read: only full reads report locks
  first = reconcile(snap, os); if os.timestamp < minTimestamp: first.stale = true
          (RepairSlotOccupied: dropOccupant, then stale)                              -- 6.5
  if writeHold.enabled && first is lock-deferred                                      -- 8.4
     && (hold == LockDeferred || the copy differs from os on a deferred part):
      (snap, os, first) = heldAttempt(...)        -- the held read's attempt, or the first one if the attempt
                                                  -- failed at or before its reconcile
  passes = deferral.record(entryKey, first)       -- once per pass
  if mayCountProofs && passes >= policy.proofAfterDeferrals:
      proven = prove(os, first)                    -- section 8
      if proven nonEmpty: result = reconcile(snap.copy(proven = proven), os); deferral.afterProof(entryKey, result)
  if mayCountProofs: deferral.recordStale(entryKey, result)   -- warns every proofAfterDeferrals stale passes
  -- once the repair was given up at its deadline, each change of `deferral` fails instead and ends it (4.5)
```

`snapshotForRepair` gives `RepairSnapshot.of(state)` for a served state, `missing` for an object being deleted, and
otherwise loads it from the backend (`SnapshotRead`). A snapshot is a fresh copy each pass.

"Lock-deferred" means `deferredKeys` non-empty or `objectLevelDeferred`. The held attempt (8.4) takes its own snapshot
and read and reconciles the whole object (`only = None`, `awaitSettle` set), so the triple recorded for the pass is
the one its result came from, and a fallback proof at `proofAfterDeferrals` proves from that same read. The entry
scan holds on any lock-deferred pass (`HoldWhen.LockDeferred`) and counts proofs; the bootstrap sweep (10.1) holds
only when the store's copy differs from the read on a deferred part (`HoldWhen.Behind`, `behindOnDeferred`) and never
runs the counted proof.

### 6.2 What the executor does at install

`Frontend.reconcile` refuses to write unless the object is settled:

```
unsettled = holding || hasPendingCommit(obj) || lockOrderWaiters.contains(obj) || adoptedDataSaves.contains(obj)
         || commitFailed(obj) || committing.contains(obj) || deleting.contains(obj)
         || another in-memory state of the object is the one served or referenced
if unsettled && snapshot.awaitSettle: park (8.2)
elif unsettled: stale, nothing written
else reconcileSettled
```

`hasPendingCommit` covers outstanding transaction commits, repair writes and committed transactions holding their
commit for their turn (`heldCommits`). `lockOrderWaiters` lists committed transactions waiting to apply in lock order
(`Tx.awaitLockOrder`) under every object they change, wherever the locks they wait for lie. `adoptedDataSaves` lists
transactions saving object data adopted from a late client prepare (`Tx.saveAdoptedData`), which a commit waits for,
until the save completes and that commit has applied or taken one of the holds above. A committed transaction
finalized before it applies here relies on the store's ErrorTree mark for its object, and a completed pass would
consume it: its later blind Insert of an absent key could then write back a key a later transaction deleted. `commitFailed` includes objects poisoned by `poisonObject`.

A rebuilt store also answers stale, before any of this, for a KeyValue object under its inherited-vote lock
(`Frontend.inheritedVoteLock`: every object until its first held-vote round completes, then the objects of inherited
transactions not yet released), and turns a complete result into a stale one for an object it
guards against growth unless the pass is whole-object and its snapshot was taken by this instance after the guard was
set (`RepairSnapshot.takenAt`, `takenBy`), when the guard ends (`Frontend.inheritedGrowthRepaired`; 10.3,
cross-document-review.md 2.3). The entry so outlives the guard, which only a repair can end. A stale result defers
nothing by a lock, so the next pass is whole-object.

`reconcileSettled`, all in one executor task:

1. `current` = the store's copy now (`RepairSnapshot.of`, or `missing`).
2. `locks` = the read's reported locks, less the parts a proof covered (`snapshot.proven`), plus the store's own
   (`os.lockedKeys`, `os.objectLevelLocked`): a store that did not answer the read may hold locks of its own.
3. `plan = Reconcile.plan(snapshot, current, read, storeId, locks)`.
4. If the plan changes nothing, record it as an install when its result is complete (below) and return its result. If a KeyValue object holds
   commit votes' slice reservations (`ObjectState.sliceReservations`, transaction-requirements.md R16) and the plan
   changes it, measure the planned state as a vote is measured (`Frontend.repairFitsReservations`,
   `RequirementsChecker.checkKVSliceSize`: the planned slice plus every reservation, the count varint at the summed
   count). If it exceeds the KeyValue limit (`Frontend.maxKVSliceSize`, which the votes' apply re-checks use), write
   nothing and answer stale: a later pass installs once the votes have applied or been released. Otherwise mutate the
   in-memory state (key installs and deletes, min/max/left/right, re-encode, data, metadata), insert it in the object
   cache, retain it, add it to `committing` and count it in `txCommitsInFlight`, then `backend.repair(CommitState)`.
   Transactions on the object wait behind the repair write as behind a commit. On completion `repairWriteComplete`
   releases it and passes the object's turn on (`commitTurnFree`). A failed write restores the fields the plan changed
   to the loaded state the plan was built on (`PreRepairState`: metadata, data, min/max/left/right and the touched
   keys), keeping the same instance, since lock holders reference it and discarding it would fail their committed
   apply (`StaleObjectState`). That state was settled, so it is the backend's, and no transaction locked, checked or
   applied the object while the write was in flight. A repair of an object the store did not hold discards its state
   instead (the next use reloads the backend's). Either way the promise fails, so the entry stays; the object is not
   marked failed, since no transaction relied on the repaired state. While the write is outstanding, reads are served
   the repaired state from memory, a state a quorum read returned; a failed write leaves the store as stale as before
   the repair (12.2).

A repair write whose plan removes keys (`plan.deletes`) reaches the backend only once no CRL state the store holds of
another transaction still holds a blind Insert of one of them that the store applied
(`Frontend.awaitBlindInsertsDurable`, transaction-requirements.md 9.4): such a state is saved again without the
object's update first, or its conclusion made durable. A recovered commit vote therefore never writes back a key
repair removed. The object stays held in memory and counted in flight meanwhile, as for any repair write.

Every repair write records the object timestamp it installs (`Frontend.recordRepairInstall`, `repairInstalls`, kept
until it falls below the forget floor). So does every pass whose plan changes nothing and whose result is complete
(its read at least the entry's minimum timestamp, nothing deferred), at that minimum timestamp
(`RepairSnapshot.minTimestamp`: the newest merged miss's start, or the UnackedCommits transaction's start): such a
pass's entry delete can remove the store's mark for a deletion D of a key the store never held and the read lacks
too, and D's mark, merged into the entry or the entry itself, started no later than the entry's minimum timestamp.
An incomplete pass deletes no entry, and the bootstrap sweep (minimum timestamp zero) deletes none, so neither is
recorded. Every Tx on the object started before the recorded
timestamp, held now or created while the record lasts (`registerReplayHazards`), is told (`Tx.repairInstalled`), and
its apply of a blind Insert of a key absent here reports the object, whether or not it voted commit here
(`Tx.issueCommits`), since the installed or matched state may hold a deletion of the key this store never applied
(transaction-requirements.md 9.4). The record lives in one Frontend instance, so a load loses it. A Tx recovered by a
later instance, and any Tx T started before the load plus `RebuildingStore.AcceptorSinceMargin` (10 s), voter or not,
instead reports when the object's timestamp is past its start (`Tx.blindReinsertObjects`,
`Frontend.installsForgotten`). That covers every install and no-op pass an earlier life recorded:

- The deletion it may hold was read before the load, so T, which it is ordered after, committed before the load. T
  started at most a client clock's lead and skew later than that, which the margin allows for.
- A whole-object pass leaves the object's timestamp at least at the read's, which reflects the deletion, and a complete
  no-op pass at least at the entry's minimum timestamp. Both are past T's start.

It matters because the load floor can admit such a T: a client's clock may lead the store's by more than
`MaxStartLead`, and a floor can drop at the next load (5.4). S would then write the key back alone and acknowledge T
before its finalizer marked S, recording nothing. The cost is a needless report, so a repair pass, for a blind Insert
started within the margin of a load on an object a later-started transaction wrote first. A committed Delete the store applied as a no-op over the absent key is recorded
apart (`Frontend.keyDeletions`), so a non-voter's blind Insert of a key also reports after a deletion of it applied
here. A Tx a no-op pass's record reports writes a mark carrying its own start, below the recorded timestamp, so the
next pass of that mark records no higher: on a hot KeyValue object under concurrent inserts the reports die out
rather than renew the entry, and an inserter started after the entry's newest miss reports nothing.

The recorded timestamp of a write is the installed object's: a pass narrowed to deferred keys (6.3) does not raise it,
so a deletion such a pass installs can be recorded below the deleting transaction D's start. That loses nothing: the
store holds the key at the snapshot's revision and the read lacks it, so the store has not applied D (a key delete
applied there would have removed it, and one it cannot apply fails, Q8), and D's mark of the store exists or follows.
Written before the whole-object pass that narrowed this one read the entry, it set that pass's `minTimestamp` to at
least D's start, and that pass, not stale, raised the store's timestamp to a read at least that new. Written between
the passes, it moved the entry's revision, and this pass is whole-object (`DeferralState.deferredKeys`). Written after
the entry's delete, it is a fresh entry, repaired whole-object from a read reflecting D, which removes a key written
back meanwhile. A narrowed pass that changes nothing needs no such argument: it records the entry's minimum timestamp,
the same for every pass of the entry, and D's start is at most that. A pass may hold the entry at an older revision
than D's mark, as a scan that read it earlier or a pass given up at its deadline, and use a narrowing recorded at that
one. It deletes no entry, so that mark's entry is still there or a later pass completed it, having begun whole-object
at the mark's revision. Such a pass recorded D's start or later, and the latest record stands
(`Frontend.recordRepairInstall`).

### 6.3 `Reconcile.plan`

Early exits: the read is of another pool: stale. `current` missing but the snapshot was not (deleted since): stale,
since installing would resurrect the slice. A partial or metadata-only read, or a `poolIndex` outside the read's IDA
width: stale. Final rule: a copy is created only together with its refcount; otherwise stale.

**Refcount** (`planRefcount`):

```
wanted = current.isMissing || read.refcount.updateSerial > current.refcount.updateSerial
if !wanted: none
elif current.refcount != snapshot.refcount: stale
else: install read.refcount
```

The serial decides (a decrement with a higher serial is installed). A refcount whose serial is not strictly higher is
never installed unless the store has no copy.

**DataObject** (`planData`):

```
if current.isMissing && locks.objectLevel: objectLevelDeferred (the copy cannot be created without its refcount)
refcount = locks.objectLevel ? none : planRefcount
data = locks.objectLevel || read.revision == current.revision:                 none
       read.timestamp < current.timestamp || current.revision != snapshot.revision: none, stale
       else: the store's slice of read.data, with read.revision; read.timestamp when later than current's
result = (no keys, objectLevelDeferred = locks.objectLevel, stale = refcountStale || dataStale)
```

A read older than the store with a differing revision is stale, not caught up: the store may have missed a data
write and applied a later refcount update the read's responders have yet to apply. A DataObject's timestamp moves only
with its data: a pass that installs only the refcount leaves the store's timestamp below the read's. That only makes
`checkRevision` at this store more permissive than at its caught-up peers (a minority vote); the completion gate uses
the read's timestamp, not the store's.

**KeyValueObject** (`planKeyValue`):

```
if current.isMissing && locks.objectLevel: defer everything (keys = locks.keys, objectLevel)
keys = (current.keys ∪ read.keys ∪ snapshot.keys) ∩ snapshot.only (when set)
for each key not in locks.keys:
    if current.ver(key) != read.ver(key):                          -- ver = (revision, entry timestamp)
        if current.ver(key) != snapshot.ver(key): stale              -- the store changed it since the snapshot
        elif read has it: install (slice of the read's value, its revision and timestamp)
        else: delete it
wholeObject = snapshot.only.isEmpty; objectLevelLeft = locks.objectLevel || !wholeObject
refcount = objectLevelLeft ? none : planRefcount
min/max/left/right + revision: objectLevelLeft: none
    equal to the read's, in revision too, and the store has a copy: none
    current differs from snapshot on them or on the revision: stale
    else install the read's (slices of left/right) and read.revision
timestamp = wholeObject && read.timestamp > current.timestamp ? read.timestamp : none
result.deferredKeys = locks.keys (∩ only); objectLevelDeferred = locks.objectLevel && wholeObject
```

A key is compared by revision and entry timestamp (`RepairSnapshot.keyVersions`, `KeyVersion`), not revision alone: a
TKVL move keeps a key's revision at the mover's timestamp, so a store that missed both a move of a key out of a node
and the move back holds the same revision at an older timestamp, and an Exists-checked Insert started between the two
would apply there alone (transaction-requirements.md 2.6). A key's read timestamp is the newest among the stores
matching its revision (Q4, `KeyValueObjectReader.resolve`), so a lagging responder never lowers it. Keys equal in both
are left alone, so a caught-up store installs nothing extra.

A pass narrowed to `only` (the keys an earlier pass deferred) leaves the refcount, object-level parts, timestamp and
other keys alone: they were reconciled by that earlier pass. A whole-object pass that defers some keys still takes the
read's object timestamp: a caught-up store would hold it, key requirements check per-key timestamps, and the entry
stays incomplete until the deferred keys are reconciled. A narrowed pass never touches the timestamp, because its read
also reflects keys outside its scope.

### 6.4 Result and the completion gate

`ReconcileResult.complete = deferredKeys.isEmpty && !objectLevelDeferred && !stale`. Only a complete result lets the
caller treat the object as done. `repairUpdate` also marks the result stale when the read's timestamp is older than
`minTimestamp` (the entry's `missedTimestamp`, or T's start).

The gate is sound in the direction it needs: every object timestamp on a store was set by an apply (`later`, Q6) or
copied from a read (Reconcile installs `read.timestamp` only when higher; a rebuild copies one into its staging store),
and a read's timestamp is the maximum over stores that match its revision, so it is one some store really holds. When
a read reflects the missed transaction, some matching store applied it, so the read's timestamp is at least its start
and the gate passes. A post-install equality test would be weaker: equality with a read says nothing about whether the
read includes the miss. The gate does not show that the read reflects every merged miss; that rests on E1 and on the
read following each miss's commit. Two transactions on one object can commit in the opposite order of their starts
(Q6: a `RefcountUpdate` and a key-level `KeyValueUpdate` check no object timestamp), so a miss older than the held one
can commit after the read. Its mark is written after its commit and moves the entry's revision (section 3, step 6),
so the entry's delete fails (12.4) and the next pass, given the new revision (`DeferralState.deferredKeys`),
reconciles the whole object from a later read.

### 6.5 A foreign occupant of the slot

A repair write that finds another object in the slot (`backend.RepairSlotOccupied`, FSIF slot reuse over a missed
delete) drops the occupant (`StoreRepairer.dropOccupant`) with an id-checked `repairDelete`, but only when the
AllocationTree does not list it and a re-read of the repaired object, taken after the occupant was found, shows it
still live (`stillLive`). Two live objects never share a slot, but the repair's first read shows the object live only
when it was taken: an FSIF deletion frees the index in its own transaction (`FsifIndexAllocationStrategy`), so the
object may since have been deleted and the slot reused by a live allocation the AllocationTree does not list until its
`AllocationFinalizationAction` lands. The re-read closes that: a deletion committed before the occupant's allocation
was voted by at least `w` stores, each holding its exclusive object lock until it applies, and a restoring read
matches at least `r` live stores, so (`t + r > w`) it includes a voter that has not applied and reports an
object-level lock. A re-read restoring the object with no object-level lock therefore proves it was not deleted
first; a reported lock (a deletion, or any refcount or DataObject write) is settled by an object-level proof
(`RepairProofs.proveObjectLevel`) of the re-read, whose commit shows the object live after the occupant was found. A
re-read that fails, or a proof that aborts, leaves the occupant. The cost is one read (and at most one proof) on this
rare path only. Either way the repair is stale, so the entry stays and the next pass installs the object or proves it
deleted. A listed occupant is logged as an error and left.

---

## 7. Race prevention: every mechanism, and what it prevents

| # | Mechanism | Code | Prevents |
|---|-----------|------|----------|
| M1 | Quorum read plus lock reporting (Q1, Q2, Q9) | `BaseObjectReader`; `ObjectState.lockedKeys` | Installing a state older than a committed transaction on a part not reported locked |
| M2 | Snapshot before read; install compares | `StoreRepairer.repairUpdate` | Overwriting anything the store applied after the snapshot |
| M3 | Install only what still matches the snapshot: per key revision and entry timestamp, object revision, refcount, min/max/left/right; a mismatch is stale | `Reconcile.plan*` | Overwriting a newer committed change, including one the read did not see |
| M4 | Install on the executor in one task; refuse while the object is unsettled | `Frontend.reconcile` | A repair write interleaving with a commit's backend write (backend writes of one object are unordered) |
| M5 | The repair write is itself an in-flight commit (retained, `committing`, `txCommitsInFlight`) | `Frontend.reconcileSettled` | A transaction or read seeing the pre-repair backend state while the write is outstanding |
| M6 | The store's own locks defer parts as the read's do | `Frontend.reconcileSettled` | Repairing over a part the store's own voted transaction is about to write |
| M6a | A plan that grows a KeyValue slice installs only if the planned slice plus the held votes' reservations fits the KeyValue limit (`Frontend.maxKVSliceSize`); otherwise stale | `Frontend.repairFitsReservations` | A counted commit voter's apply re-check failing on size (R16) after the install grew the slice under its reservation |
| M7 | Refcount only with a strictly higher `updateSerial`, or when the store has no copy | `Reconcile.planRefcount` | Lowering a refcount; un-deleting |
| M8 | DataObject data only when revisions differ, the read is not older than the store, and the store's revision still equals the snapshot's | `Reconcile.planData` | Installing an older revision over a newer one (revisions are transaction ids, so no ABA) |
| M9 | A copy is never created without its refcount, never while the object level is locked, never if the store deleted it after the snapshot | `Reconcile.plan`, `planData`, `planKeyValue` | Resurrecting a deleted slice |
| M10 | No repair write for an object being deleted on the store; `repairDelete` refused while the object is in use | `Frontend.reconcileForRepair`, `deleteObjectForRepair` | Writing after a deletion; a delete racing a read, commit or transaction |
| M11 | Skip an UnackedCommits entry while the store holds T, is loading its CRL, or is not loaded | `Frontend.mayHoldTransaction`, `StoreRouter.holdsTransaction` | Repair racing the Tx that applies T; deleting an entry a recovered vote still needs to look up |
| M12 | Leave entries while their transaction is within the horizon, so that the store, as loaded now or later, may still join it | `RepairTarget.mayJoinTransaction` | A replay's Tx applying T after the reconcile and the entry being deleted under it |
| M13 | Compare-and-delete on the entry's revision, in a batch too; every mark rewrites an ErrorTree entry (a repeated one for an UnackedCommits entry names the same transaction and leaves it) | `deleteEntriesIfUnchanged`, `deleteEntryIfUnchanged`, `MissedUpdateMarker.writeBatch` | Dropping an entry a mark rewrote after the read, older marks included |
| M14 | Completion requires the read to be at least as new as the entry's timestamp | `repairUpdate` | Dropping an entry when the read cannot reflect the miss |
| M15 | Proof transactions for locked parts: in the same pass under a write hold (M21), else after `proofAfterDeferrals` passes | `RepairProofs.proveHeld`, `prove` | Waiting forever on a hot lock |
| M16 | Parking a persistently stale repair until the object settles, until a complete pass; stale passes keep the lock-deferral count | `Frontend.parkRepair`, `DeferralState.record`/`recordStale` | Retrying forever an object always busy at install, or alternating busy and locked |
| M17 | Absence from the AllocationTree is not a deletion; only `InvalidObject.provesDeletion` drops a slice | `StoreRepairer.repairAbsent`, `repairListed` | Deleting the slice of a live object whose allocation is recorded late |
| M18 | Ownership fence; `StoreNotHosted`; `abandoned` | `OwnershipFence`; `StoreRouter` | A departed or superseded copy consuming entries |
| M19 | A failed backend write restores the pre-repair state (or discards a new copy) and keeps the entry | `Frontend.repairWriteComplete` | Dropping an entry when the install did not reach disk; memory left ahead of the backend |
| M20 | Proofs run untracked and replay-safe; entry deletes run tracked except in the bootstrap pool's own trees | `AspenClient.newRepairTransaction`; `limitTracking` | Entry feedback loops |
| M21 | Write hold: the object's stores withhold the votes of new writers (no locks taken), admit the writers in flight, report them drained; the proofs are exempt | `Frontend.writeHeld`, `WriteHolds`; `StoreRepairer.heldAttempt` (8.4) | A proof losing the lock race against a hot object's writers, so a busy object stays behind pass after pass |
| M22 | A narrowing carries the entry revision of the pass that recorded it, and is used only by a pass given the same; besides, one pass of an entry runs at a time (its object's claim), and one given up at its deadline records nothing more | `DeferralState.deferredKeys`; `ObjectClaims`; `EntryDeferral.giveUp` | Passes of scans, suspects and earlier scans narrowing one another, so that an entry is deleted with keys of a later miss left out (8.1) |

---

## 8. Deferral, parking and proofs

### 8.1 DeferralState

In memory, one per store, shared by its scans, suspects and sweeps, kept across scans by `RepairService` and dropped
when the store leaves the repairable set (`server/repair/DeferralState.scala`). Keys: `errorDeferralKey(key)` (prefix
0), `unackedDeferralKey(key, objectId)` (prefix 1), `sweepDeferralKey(nodeId)` (prefix 2).

- `record(entryKey, result)` counts the passes since the entry's last complete pass that deferred something by a lock
  (`deferredKeys` non-empty or `objectLevelDeferred`). A complete pass forgets the entry and returns 0. A pass that is
  only stale returns 0 and keeps the count as it is: on a hot object stale and lock-deferred passes alternate, and
  only a complete pass shows the locks are gone. It sets `only` to None, so the next pass reconciles the whole
  object. When the pass was neither object-level deferred nor stale, `only` is set to the deferred keys, and the next
  pass reconciles only those. `afterProof` follows the same rules, keeping the count.
- `recordStale` counts stale passes separately. Only a complete pass resets it: a lock-deferred pass keeps it, so
  once parking (8.2) has started for an entry it continues until a complete pass. A parked pass that meets a lock is
  then followed by another parked pass, not by a stale one, and an object busy at every unparked install reaches a
  proof in about `ParkAfterStalePasses + proofAfterDeferrals` passes.
- Only an entry with a count or a narrowing has a record, so the memory used follows the entries that keep being
  deferred by a lock or stale, not the backlog.
- Each record is stamped with the current lap of its tree when its entry is seen (`seen`: by a walk, whatever then
  comes of the entry, or as a suspect) and whenever a pass writes it. `endLap`, at the end of a tree's lap (5.1), drops
  the tree's records not stamped in that lap, since their entries are gone; the other tree's and the sweep's are kept.
  `retainSweep` (a complete sweep walk) prunes sweep keys. A host restart forgets everything; the next pass reconciles
  whole objects and restarts the counts.
- An ErrorTree deferral key is the entry's key alone, so its counts survive a rewrite of the entry: every mark rewrites
  it (section 3, step 6), and a store marked again between passes, as a commit error on a hot key marks it, still
  reaches a proof or parking. A proof is safe at any pass, so a count carried over a rewrite costs nothing in
  correctness. The `only` narrowing does not survive: it carries the revision of the entry that its pass was given, and
  `deferredKeys` returns it only to a pass given the same, since a later mark may name a miss of keys the last pass did
  not defer. The next pass then reconciles the whole object.
- **A narrowed pass leaves out no miss.** A narrowing recorded at revision R comes from a pass that was given the entry
  at R, and so read the object after every miss the entry records at R had committed. That pass was whole, or itself
  narrowed at R, and left nothing undone but the deferred keys. So whichever pass at R uses it, and whatever ran in
  between, everything else the entry records at R is settled. This does not depend on how passes of scans and suspects
  are ordered, on the record being there throughout, or on which `ValueState` is the newer: a scan still holding the
  entry at R while a suspect was given R' neither uses a narrowing of R' nor leaves one for it.
- **A lap may end while a pass runs**, and drop the entry's record: the entry was missing from the tree when the lap's
  walk came by (an earlier pass's delete had landed), and the pass began before the lap did. A record dropped before the
  pass reads its narrowing makes the pass whole-object. One dropped later costs the counts so far; what the pass then
  records carries its own revision, as ever.
- **A store that leaves and returns** has a new `DeferralState` with new claims if a tick found it gone, and nothing is
  narrowed. If it returns between two ticks it keeps both (4.1). Then either the same copy is back, holding what the
  earlier pass settled, or a copy rebuilt in between. For the rebuilt one, the pass that recorded the narrowing was
  given the entry's revision while the old copy was served here, before the rebuild read anything, so every read of the
  rebuild reflects all that the entry records at that revision (5.7, a delete that lands after the store left). A later
  mark moves the revision and ends the narrowing. A kept UnackedCommits narrowing holds for the same reason, as its
  entry only ever names one transaction.
- An UnackedCommits entry needs no revision: it is never rewritten in place, and one written again under the same key
  names the same transaction and so the same miss. A sweep's passes are never narrowed. Pruning either beside a
  running pass loses only counts.
- A lock-deferred pass first escalates to a held attempt in the same pass (8.4), and `record` runs once per pass on
  the result that stands for it: the held reconcile's when the attempt reached it, else the first one's. A held
  attempt that completes the object therefore forgets the entry and counts nothing; only a failed attempt (an
  exceptional case: too few stores answered, the drain or a read timed out, the proof aborted) leaves a lock-deferred
  pass counted toward `proofAfterDeferrals`. With holds in place the count is the fallback, not the normal path.
- The scan reaches an entry once a lap, so while a lap takes several scans the counts grow once a lap, not once a
  scan. A suspect's passes count too.

### 8.2 Parking (persistently stale objects)

A proof cannot help a stale result (the store's own copy is busy or changed). After `ParkAfterStalePasses` (3) stale
passes since the entry's last complete pass, the repair sets `RepairSnapshot.awaitSettle`, and keeps setting it until a
complete pass (8.1). A suspect's repair sets it from its first pass (5.6). An unsettled store then parks the reconcile
(`Frontend.parkRepair`; at most one per object, a newer one replacing an older, which answers stale) instead of
answering stale. `commitTurnFree` runs it first, at the one moment the object is settled, before any waiting
transaction is told (also when a committed transaction's lock-order wait ends, `Frontend.lockOrderWaitWakeVoters`);
the end of holding retries every parked repair too, as does the completion of an adopted-data
save (`Frontend.adoptedDataSaved`) for the objects it changes. It runs once, through the ordinary
snapshot-checked reconcile, so a part the completing commit changed still comes back stale. One that never sees its
object settle answers stale after `Frontend.RepairSettleWait` (1 s), checked on the store heartbeat
(`expireParkedRepairs`); fail-stop and close fail it. The commit path pays one empty-map check while nothing is parked.

### 8.3 When a proof runs

A proof runs on one of two paths:

* **In the same pass, under a write hold** (8.4): the normal path. A pass whose first reconcile is lock-deferred opens
  a hold, waits for the writers in flight to drain, reads again, and proves whatever that read's reconcile still
  defers, with `RepairProofs.proveHeld` under preallocated ids the hold exempts.
* **After `proofAfterDeferrals` lock-deferred passes** (default 10, about 5 minutes at the 30 s floor while a lap
  fits in one scan; 8.1): the fallback,
  reached only when held attempts failed (8.1), or holds are disabled (`WriteHoldPolicy.Disabled`, tests); entry scan
  only, the bootstrap sweep never runs it (10.1). Then
  `prove(read, result)` runs proofs one at a time (parallel proofs of one object would collide).

Every proof is a `replaySafe` transaction from `client.newRepairTransaction()` (tracking off; the held path uses
`newRepairTransaction(id)`, the same with a caller-chosen id):

| Deferred part | Proof | Code |
|---------------|-------|------|
| each deferred key (KeyValue) | an update with no operations requiring `KeyRevision(key, readRevision)`, or `DoesNotExist(key)` when the read lacked it | `RepairProofs.proveKey` |
| all deferred keys of a held object (KeyValue) | one update with no operations holding every key's requirement as above, under `ids.keys` | `RepairProofs.proveHeld` |
| object level (either type) | one transaction: `RefcountUpdate(required = rc, new = rc)` and `SharedRevisionLock(read.revision)` (held path: under `ids.objectLevel`) | `RepairProofs.proveObjectLevel`, `proveHeld` |

`proveHeld` runs the key proof, then the object-level proof, in sequence, never in parallel; each stands alone (the
result holds the keys only if the key proof committed, the object level only if its proof committed). One key proof
for all keys keeps the held attempt to at most two commits, which fits inside the hold's limit; per-key proofs in
sequence would not, for a KeyValue object with several deferred keys. A key requirement on one key collides only with
writers of that key, so a committed update of several proves each key exactly as separate transactions would; the
cost is that one colliding key aborts the proof of all of them, which under a hold is the exceptional case.

Each completes true only on commit; an abort or error is false. A committed proof means a write threshold of stores
agreed with the read on that part at that moment and none held a conflicting lock (the requirements take the same
locks a real write would). Any other committed write of
that part needed a vote from a store in the proof's set, which would have collided or mismatched, so the read was
current on it at proof time. The scan then reconciles from the same read with `snapshot.proven` set: the read's locks
on proven parts are ignored, the store's own locks still defer, and the snapshot check still applies. An object's
object level is its refcount and its revision (a DataObject's data, a KeyValue object's min, max, left and right), and
neither requirement covers the other: a refcount change moves no revision, and a write that moves the revision leaves
the refcount as it was. One transaction requires both, so both are proven as of one moment. That fits the structural
rules: a lock beside an update of one object is refused, but a `RefcountUpdate` is not an update in that sense
(`TransactionBuilder`, `DescriptionValidator`). The `RefcountUpdate`'s X lock already collides with every write lock on
the object, so the revision lock need not be exclusive: the shared one adds only the revision check, and beside the
transaction's own X lock an exclusive one would exclude nothing more.

The revision lock compares the revision only, which suffices because every data write and every min/max/left/right
change moves the revision (Q8). Every requirement on a refcount-0 or missing object fails `MissingObject`
(`RequirementsChecker.loaded`), so no proof revives a deleted object: a proof from a pre-deletion read aborts, the entry
stays, and the next pass's read proves the deletion.

### 8.4 Write holds

**Why.** A store that missed an update to an object written continuously stays behind on it while the writes go on:
each write commits with the other stores, the behind store votes abort, fails its apply and is marked again. A read
of such an object nearly always reports a writer's lock, so every pass defers it, and a proof made after
`proofAfterDeferrals` passes still has to win a lock race against the writers. Meanwhile the pool has no failure
margin on the object, from asynchrony alone. A hot object is a common case, so one repair attempt of it must
succeed: a write hold lets a lock-deferred pass prove and complete the object in that same pass, while its writes
continue after a short pause. Design: `docs/superpowers/specs/2026-12-12-hot-object-repair-write-hold-design.md`.
A store rebuild inherits this: `RebuildingStore` marks a locked object in the ErrorTree (rebuild-process 5.2), and
repair's held attempt catches the rebuilt store up on it.

**At a store** (`Frontend` "Write holds", `WriteHolds`, `Tx.determineDisposition`; all on the store's executor):

* `OpenWriteHold(holdId, object, exempt, limit)` opens a hold on the object (idempotent per id), expiring `limit` after
  it opened, and is answered with `WriteHoldOpened(inFlight)`: the transactions holding locks on the object here
  (`Frontend.inFlightWriters`, `Tx.locksObject`).
* A transaction is **held** when some hold on an object it references here (lock-only references included) does not
  admit it and no hold on that object exempts it (`WriteHolds.holds`; an id exempt in any hold passes every hold on
  the object). Only a live, undecided vote is held: not a recovered Tx's, nor one whose outcome is known or resolved.
  The decisions that come earlier in `determineDisposition` (frozen, muted, no client prepare, invalid description,
  failed commit or inherited vote lock, an expired lock-order wait) are taken as before; the hold test comes just
  before the in-flight-commit wait. A commit that applies is never delayed, and a Tx that already voted is unaffected
  (a commit voter holds its locks, so it is an in-flight writer, and is admitted).
* A held Tx withholds its vote in a wait state of its own (`Tx.heldByWriteHolds`, registered in
  `Frontend.writeHoldWaiters`): no locks, nothing checked, and no timer. It is not a collision wait: entering it clears
  `collisionWaitStart`, `lockOrderBlockStart` and both expired flags, so time held never counts toward the
  collision-wait or lock-order abort, and `checkCollisionWait` never ends it. Any change to a hold on the object (an
  admit, a release, an expiry) wakes its waiters; once none of its held objects is left the vote is decided fresh, as
  the end of a collision wait decides it (`endCollisionWait`), and waits again if a hold still covers it. A collision
  found then gets the ordinary collision handling.
* `AdmitWrites(holdId, admitted)` adds to the hold's admitted set (admitted Txs pass it) and wakes its waiters. The
  store answers `WritesDrained` once the object is drained, checked at the admit, at every lock release and at every
  completion of a backend commit of the object. Drained means no Tx here holds locks on the object and no commit of it
  is pending (`hasPendingCommit`).
* A hold ends at `ReleaseWriteHold` (the normal path) or at its expiry, checked on the store heartbeat
  (`expireWriteHolds`), so a lost release holds writes for at most the limit plus one heartbeat (about 3 s). A release
  or admit for an unknown id is a no-op. A released id is remembered until its original expiry (`endedWriteHolds`): a
  resent open of it is answered but opens nothing.
* Holds are in memory only, never in the CRL; a restart drops them. Close and fail-stop drop the holds and their
  waiters without waking the held Txs: a closed or stopped store's Txs must decide and save no votes, and the
  writers' clients retransmit to the store's next instance, which holds nothing.
* Cost while no hold is open: one emptiness test when a Tx decides its vote. Nothing else per transaction.

**At the client** (`AspenClient.openWriteHold`, `client/internal/WriteHoldSession`): the pool's IDA is resolved first
(a pointer does not carry it); the open goes to every one of the `w` stores, the behind store included, so it too
withholds votes until it has caught up. `opened` completes with the union of the in-flight sets once all `w` stores
answered, or, once `openWait` has passed, at `t` answers (with fewer it fails). Waiting for every store matters: a
writer locked only at the store that answered last would otherwise go unlisted, stay locked there and make the proof
collide. `admit` (at most once per hold) goes to every store and completes at `t` `WritesDrained` from stores other
than the behind one (`drainExcluding`): the behind store holds no locks and votes abort on the proof, so its drain
says nothing; with fewer than `t` other stores the admit fails at once. An open answer arriving after the admit that
names writers not yet admitted adds them: every store is sent the union and every drain is asked for again. Requests
are resent every 100 ms to the stores that have not answered them; a reply arriving after its future completed is
still recorded, so that store is not resent to. `release()` sends `ReleaseWriteHold` to every store, best effort (a
failed send skips no other), and stops the resends.

**The held attempt** (`StoreRepairer.heldAttempt`, `WriteHoldPolicy`: enabled, `limit` 2 s, `openWait` 300 ms,
`drainWait` 1 s), run when a pass's first reconcile is lock-deferred (the entry scan; the bootstrap sweep only when the
store is behind on a deferred part, 10.1):

1. Preallocate the proofs' ids (`HeldProofIds`: one for the key proof, one for the object-level proof) and open the
   hold with both exempt.
2. Wait for `opened` (every store, or a write threshold once `openWait` has passed), admit the in-flight set (late
   open answers admit theirs too), and wait at most `drainWait` for the drain at `t` stores other than the behind one.
3. Take a fresh snapshot (whole object, the entry's minimum timestamp, `awaitSettle` set), read the object again (a
   full read) and reconcile. With the writers drained this read usually reports no locks, and the object then
   completes with no proof. The parts to prove are what this reconcile defers, not the first one.
4. Prove what it still defers (`RepairProofs.proveHeld`, 8.3) and reconcile from the same read with `snapshot.proven`,
   unless `WriteHoldPolicy.proofDeadline` (`limit` less `ProofMargin`, 500 ms) has passed since the open: the attempt
   then skips the proof, as a failed one, rather than hold writers to the end of the limit. `awaitSettle` makes a busy
   copy at the behind store park (8.2) rather than answer stale; nothing new can start there while it is held, so the
   park is short.
5. Release the hold on every outcome, after the last install answered.

The pass's result is the held reconcile's whenever the attempt reached it (a failed proof leaves that reconcile's
result), and the first one's when the attempt failed before it: too few stores opened, the drain timed out, the
snapshot or read failed; a skipped proof (past the deadline) counts as a failed one. The whole attempt is a few round
trips and at most two commits: open (`openWait` 300 ms at most), drain (`drainWait` 1 s at most), a read, the proofs
and their install. Its waits are bounded so that the proof starts at least `ProofMargin` before the 2 s limit, or not
at all; the proofs and install themselves are not bounded by the limit, and a store whose hold expires mid-attempt
only lets writers through, so the proof then collides and aborts, a failed attempt. The release is guarded, so the
attempt never fails.

**It changes no outcome.** A withheld vote is allowed: Paxos lets an acceptor stay silent, and drivers and the client
retransmit. The held Tx takes no locks, and after the hold it votes exactly as it would have, from a fresh decision
with no timer carried across. Its writer is safe in the meantime: the client gives up only at
`TransactionHorizon.clientGiveUp` (22 s), and recovery drivers act only past the horizon, both far above a hold's
bound. Every transaction-recovery and requirement argument is unchanged. Exemption and admission only skip the wait:
an exempt or admitted transaction votes like any other, and an id admitted that is not a writer of the object changes
nothing. Exemption by id alone is enough, since ids are random UUIDs, and a resent or replayed proof is the same
transaction under the same id.

**It trusts no read.** Installing a part a read reported locked still requires a committed proof (8.3). The hold only
makes the proof commit at once, uncontested; a lock-free read after the drain is reconciled exactly as any read is.

**No deadlock.** A held Tx holds no locks, so nothing waits for it. Every writer an answering store reports in flight
is admitted everywhere, those named in answers that arrive after the admit included, so for this hold the drain at
an answering store waits only for transactions it does not block; every writer that decides a vote at an answering
store after the open is held, unless admitted or exempt, or recovered (a recovered Tx that relocks after the open is
not admitted, and at worst makes the drain time out). A writer locked only at a store that never answers is never
listed: it is held at the answering stores, holds no locks there and so delays none of their drains (the proof may
collide with it, a residual below). Another hold can still block an admitted writer (residuals); `drainWait` bounds
that. The proofs are exempt from every hold on the object. Every hold expires.

**Residuals**, each bounded. The first four can fail an attempt (the pass then falls back to 8.1's counting):

* A store that has not answered the open by the time the attempt reads (down, or slower than `openWait` plus the
  drain) holds nothing and may have writers no one listed. If the proof needs it for its write threshold, the proof
  may collide. That is a peer down or slow, an exceptional case. (A slow store's answer that arrives during the drain
  admits its writers and restarts the drain.)
* An admitted writer whose prepare reaches a store after that store answered `WritesDrained` locks there normally
  (likewise a `WritesDrained` already on its way when a late open answer restarted the drain); the proof may collide
  with it, and the attempt falls back.
* Two holds on one object (two repairers, for two behind stores) coexist: a Tx waits for every hold that neither
  admits nor exempts it, and a writer admitted by one hold may still be held by the other, so one drain may time out.
  Two stores of one object behind at once is the exceptional case.
* Holds on two objects can wait on each other: a writer of both, admitted by the hold on one (it is locked there) and
  held by the hold on the other, keeps the first drain waiting, and a writer the other way round does the same to the
  second. Each attempt's wait ends at its `drainWait`, the attempt releases its hold and falls back, which frees the
  writers held by it; bounded.
* A stray hold: an open resent after its hold expired (only released ids are remembered) can recreate one short
  hold, and a client resend racing the release can open a hold at a store that never saw the open. Each delays that
  object's writes for at most one limit (plus a heartbeat).
* A hot object written by tracked writers: the marks of writes that committed while the store was still behind arrive
  `errorTimeout` after their commits, so they can rewrite or re-create the entry after the held pass reconciled it.
  The next pass finds the store current and deletes the entry cheaply (no lock, no hold); nothing is deferred.
* The bootstrap tree sweep (10.1) runs the held attempt too, with minimum timestamp `HLCTimestamp.Zero`, only on a
  store whose copy differs from the read on a deferred part, and never the counted proof: a node whose held attempt fails waits for the next sweep, about one `bootstrapSweepInterval`. A marker
  batch held by such a hold waits at most one limit, then votes as any writer does.

---

## 9. Deletes

### 9.1 How a deletion reaches a store

An object is deleted by a transaction setting its refcount to 0 (a `RefcountUpdate`, traceless), whose
`DeletionFinalizationAction` later removes the AllocationTree entry. A store that applies it removes the object and
answers reads `ObjectNotFound`. A store that missed it keeps a positive refcount. A missed deletion is marked like any
other miss (ErrorTree for silent or erroring stores, UnackedCommits for unacknowledged counted voters).

### 9.2 How a missed delete is repaired

- **Listed** (`repairListed`): the repair read may find the object deleted (its DeletionFinalizationAction has not run
  yet). A read failing `InvalidObject.provesDeletion` drops the slice (`repairDeletion`) with no age gate; an
  `InvalidObject` short of a proof defers the entry.
- **Absent** (`repairAbsent`): absence may be a late `AllocationFinalizationAction`. Once the entry is at least
  `minErrorEntryAgeForDeletion` (60 s) old by the repairing host's HLC (`errorEntryMayBeDeleted`; a future-dated entry
  is ineligible), the object is read through its pool with the entry's pointer. A proven deletion drops the slice; a
  restored read means the object is live and it is reconciled as if listed (logged); anything else keeps the entry.
  An ErrorTree entry of unknown type is acted on only for a proven deletion.
- `provesDeletion` needs more than `w - t` `ObjectNotFound`/`ObjectMismatch` replies, or a majority at refcount 0
  (Q5). A committed live object is on at least `t` stores, and `t >= r`. A commit voter that has not yet applied an
  allocation does not answer `ObjectNotFound`: the read parks there until the allocation applies or aborts
  (`Frontend.parkAllocationRead`, `allocationPending`), so a read inside an allocation's apply window proves nothing,
  and the 60 s gate only paces. Clock skew moves the gate by at most the skew plus `MaxStartLead`; safety does not rest
  on it.
- `repairDeletion` (`Frontend.deleteObjectForRepair`) is refused (`RepairDeleteDeferred`, counted deferred) while the
  store is holding, or the object has a pending backend read, a commit (in flight or held for its turn,
  `hasPendingCommit`), a repair write or a deletion in flight, or a transaction references it. Otherwise it evicts the cache, counts the object in `deleting` (reads, snapshots and
  transactions get `ObjectNotFound`), waits for allocations to be durable (`awaitAllocationsDurable`), then
  `backend.repairDelete`: RocksDB deletes the key; FSIF deletes the extent only if its slot still holds that id. Both
  are idempotent. A stopped or closed store fails it. A `commitFailed` object is not refused: it is gone from the
  rest of the system.

### 9.3 Can a store that missed a delete resurrect the object?

By reads: no. The stores that missed the deletion are at most `w - t`, fewer than `r` (Q1), so they cannot form a
matching set, and more than `w - r` deleters make the read `InvalidObject`. A deleter that has only voted holds its
object lock, which defers repair and makes readers wait.

By repair: a read of a deleted object fails before reconcile runs. A store with no copy gets one only from a read with
a live refcount and no object-level lock (M9). If the store deleted the object after the snapshot, the plan is stale,
and `reconcileForRepair` answers stale for an object being deleted.

Window: a store with no copy can install a pre-deletion read if the deletion commits after the read and had not been
voted at any responder at read time. The deletion cannot apply at that store (no object: `MissingObject`), so the
store reports an error, is marked, and the next pass proves the deletion and drops the slice. The slice is a zombie
until then; reads ignore it (Q4/Q5).

### 9.4 Can a missed key delete resurrect a key?

On reads: no (Q4). On repair: the store is made to match the read key by key; a key the read lacks is deleted at the
store if its revision still equals the snapshot's. Every key delete carries a `KeyRevision` or a content lock (Q8),
each of which fails at a store lacking the key, so a delete never applies there as an invisible
no-op that the snapshot check would miss: it is reported and marked instead.

---

## 10. Other users of the reconcile path

### 10.1 Bootstrap tree sweep

Writes to the bootstrap pool's own ErrorTree and UnackedCommits nodes run untracked (`limitTracking`), so a bootstrap
store that misses one gets no entry. `StoreRepairer.sweepBootstrapTrees` heals it: on its own schedule (4.2, every
`bootstrapSweepInterval`, independent of the scan back-off; after the entry scan settles when both are due), it
reconciles the store's copy of every node of both trees, every tier (`TieredKeyValueList.foreachNode`), through
`repairUpdate` under the node's claim, a permit and `RepairDeadline` (4.5), with no minimum timestamp, never narrowed
to deferred keys (a later missed untracked write records nothing), keyed `sweepDeferralKey`. A node whose reconcile a
lock defers, on a store whose copy differs from the read on a deferred part, gets the held attempt (8.4,
`HoldWhen.Behind`): these nodes are hot whenever a bootstrap-pool object is, since every failed apply of a hot object
re-marks it and so rewrites its node, and the hold keeps the marker writes from voting, so the proof meets none of
them and the store catches up on the node in that sweep. The counted proof after `proofAfterDeferrals` passes never
runs here (`mayCountProofs` false): it holds nothing and would collide with that marker traffic. A held attempt that
fails leaves the node for the next sweep. Every bootstrap store sweeps every node, so a store whose copy already
matches the read on the deferred parts does not hold: it is current as of the read, the lock is a writer in flight
that it applies as any other, and a later sweep catches a miss of it. Holds on a hot node so come only from a behind
store, as in the entry scan (two at once is two behind stores, the exceptional case of 8.4). A node deleted under the
walk, an unreadable node, one whose repair was given up, or one skipped because the store stopped being repairable or
the sweep was cancelled counts as incomplete. `SweepResult.needsAnotherPass` (anything reconciled or incomplete, or a
walk that missed nodes) makes the next sweep come at the floor. A missed untracked write therefore stays unhealed for
at most about one sweep interval (60 s, jittered up to 75 s) plus a tick and the sweep itself, which bounds the window
in which two bootstrap stores stale on different nodes could let a quorum read lose a just-written entry.

### 10.2 No read-driven repair

There is no read-driven repair path: a read never writes a store's copy, and every repair goes through Reconcile.

### 10.3 A rebuilt store's inherited-growth scan and guards

A rebuilt store guards each KeyValue object it may hold without a committed growth its lost incarnation voted for
(`Frontend` "Inherited growth", cross-document-review.md 2.3): a growing update of it votes abort
(`InheritedGrowthLock`) until a repair shows the store holds that growth. Its first held-vote round, past the
inherited-votes gate, finds the objects through `StoreRepairer.inheritedGrowthScan` (the host's
`HeldVoteQuery.growthScan`):

1. Mark, at `HLCTimestamp.Zero` (section 3), every object of the transactions the peers reported that the
   AllocationTree lists in the store's pool and that is a KeyValue object, and wait for the marks to commit. Each such
   object then has an entry whatever its transaction's outcome. An unlisted one is deleted, or an allocation the
   rebuild's pending sweep covers.
2. Walk the store's range of both trees and list every KeyValue object with an entry: an ErrorTree entry typed
   KeyValue (a typeless one is left out: repair acts on it only for a proven deletion, so no repair would end its
   guard), or an object of an UnackedCommits entry. An entry that cannot be decoded, a failed read or a failed mark
   fails the scan; the round is retried.

The listed objects are guarded at once (`growthScanAnswered`). An inherited transaction released later guards those
of its objects the scan listed. Until the first round's scan answers, every object is under the inherited-vote lock,
so every KeyValue reconcile answers stale (6.2) and no KeyValue entry is consumed by a reconcile while the guards are
being found. A guard ends only at a complete whole-object reconcile from a snapshot the store numbered after the guard
was set (`repairSnapshotSeq`, `RepairSnapshot.takenAt`, `inheritedGrowthRepaired`): the repair read began after that
snapshot, so after the transaction committed, and by E1 reflects it. The sequence is the Frontend instance's own and
restarts at 0 in each, while `StoreRouter` routes a repair's snapshot and its reconcile by `StoreId` when each is
posted, so a same-host reopen of the store (cross-document-review.md 2.2) can put them on different instances. Each
instance therefore stamps its snapshots with a random epoch (`Frontend.repairEpoch`, `RepairSnapshot.takenBy`), and a
snapshot from another instance ends no guard: its read may have begun before the new instance's gate, so before the
transaction's last vote. Any other complete result for a guarded object is
turned stale, so its entry stays for a pass that can end the guard. The release does not wait for the entry's
completion gate (6.4), which concerns the entry's own misses, not the guard's transaction. The inherited-votes file
stays while any guard does: a reload repeats the round and finds what is still guarded through the entries the guards
kept. A guarded object whose deletion persists here, a committed refcount-zero update or a missed deletion repaired
by `repairDeletion` (`Frontend.deleteObjectForRepair`), is never reconciled again (its reads fail), so its guard ends
at the deletion instead (`inheritedGrowthDeleted`): a deleted object cannot grow, and the store can hold no copy of it
lacking T's update. It is also dropped from what a later release guards, and a deletion that persists before the first
round's scan answers is kept out of what the scan lists, since the entry the scan saw may be the one the deletion
consumed. The work is three tests per deletion on a store never rebuilt.

---

## 11. Invariants

| ID | Invariant | Enforced by |
|----|-----------|-------------|
| E1 | An unlocked part of a read reflects every transaction committed before the read began. | Q1, Q2, Q9; a voter that lost its vote state: [crash-recovery-log.md](crash-recovery-log.md) |
| E2 | Repair writes a store only on its executor, only when the object is settled, and the write is itself an in-flight write. | M4, M5 |
| E3 | Repair never changes a part of the store's copy that differs from the snapshot taken before the read. | M2, M3, Q8 |
| E4 | Repair never installs a part the read or the store reports locked (unless a proof covered the read's lock). | M6, `Reconcile.planKeyValue` |
| E5 | Repair never lowers a refcount's `updateSerial`, and installs no refcount while the object level is locked. | M7 |
| E6 | Repair never installs an older DataObject revision over a newer one. | M8, Q6 |
| E7 | Repair never creates a copy without its refcount, while the object level is locked, or after the store deleted it. | M9 |
| E8 | An entry is removed only after every object it names was reconciled completely (or was completed by phase A of the same scan at a timestamp at least the entry's), or was proven deleted and dropped. | 5.2, 5.3, 5.7, M17, M22 |
| E9 | An entry is removed only if it has not been rewritten since its repair was given it, and only after the fence, checked before its batch and before a failed batch's single deletes, found that the store's pool entry names this host and device. | M13, M18 |
| E10 | An entry whose repair fails, is deferred, is stale or is given up stays. | 5.2, 5.3, 5.7 |
| E11 | An UnackedCommits entry is not acted on while the store holds T, is loading its CRL or is not loaded; no entry is deleted while the store, in this life or a later one, may still join its transaction, which its age decides (5.4). | M11, M12 |
| E12 | Repair proofs never create entries; entry deletes create entries only one level closer to the bootstrap pool. | M20 |
| E13 | A complete result implies a read at least as new as the entry's timestamp. | M14 |
| E14 | Missing or failed metadata, policy or limits never stops a scan. | `RepairService.refreshPolicies`, `refreshLimits` |
| E15 | Progress: an entry that is not marked again, whose object is readable, not locked at every attempt, and settles within `RepairSettleWait`, is removed within a bounded number of passes. An object whose stores all answer, whose writers drain within the hold's waits and whose held proof commits completes in the first pass that reads it locked, however busy it is. | M15, M16, M21; limits in 13 and 14 |

Assumptions: (A1) a store reports the locks of every transaction it voted commit on and has not applied, for every
locking requirement; (A2) it reports them for the whole interval between vote and apply, across restarts (Q9);
(A3) object timestamps never decrease (Q6); (A4) a store completes a backend commit before it forgets the
transaction. That every merged miss of a deleted ErrorTree entry committed before the read that completed it is not
assumed: a later commit's mark moves the entry's revision and fails the delete (5.3, 12.4).

---

## 12. Failure scenarios

### 12.1 Repair racing with a commit C at store S

| When | Event | Outcome |
|------|-------|---------|
| Before snapshot | C applied at S | Snapshot includes it; the read reflects it (E1). Safe. |
| Snapshot to install | C applies at S | S's key/revision/refcount/object level differs from the snapshot: stale. Safe. |
| Snapshot to install | S voted C (holds locks), not yet applied | S's own locks defer those parts. Safe. |
| During the read | C's voter among the responders applied it or holds its locks | Read reflects C or reports its locks. Safe. |
| Read to install | C commits elsewhere; S has not voted | The install writes the read's state, a state the system had. C's apply at S, or C's mark for S, follows; its requirements then check the repaired state. The mark, even one older than the held entry, moves the entry's revision, so the entry survives (12.4). Safe. |
| At install | A commit's backend write outstanding, or a commit held for its turn or waiting in lock order | Unsettled: stale or parked. Safe. |
| After install, before the backend completes | A new transaction arrives | It waits behind the repair write. Safe. |
| After install | Backend write fails | Pre-repair state restored in memory (a new copy discarded); promise fails; entry kept. Safe. |

### 12.2 Repair reading from lagging peers

Stale peers are a minority of matching responders. A read returns only when `r` responders share a revision (Q3); for
any committed C at least one of them voted commit (Q1) and either shows C or reports its locks (deferring C's parts).
S itself may answer the read; a matching set made only of stores that missed C would need `r` stores outside C's
`t` voters, which do not exist. A read waits while no revision has a majority among the replies. Reads from a store
that is rebuilding or lost its CRL state are covered by [rebuild-process.md](rebuild-process.md) and
[crash-recovery-log.md](crash-recovery-log.md).

### 12.3 Crash mid-repair

| Crash point | After restart | Safe? |
|-------------|---------------|-------|
| Before install | Nothing changed; entry present; DeferralState lost | Yes: the next pass reconciles the whole object |
| After the in-memory mutation, before the backend write completes | Memory lost; the backend has the old or the new state (one backend commit) | Yes: the entry was not deleted |
| After the backend write, before the entry delete | The next pass finds the store in sync; no-op; entry deleted | Yes |
| During or after `repairDelete`, before the entry delete | The backend delete is idempotent; the next pass proves the deletion again | Yes |
| During an entry delete, single or batched | It commits or not, as a whole; guarded by revision | Yes |
| The marker crashes after T committed | Finalization re-runs (at-least-once); entries are written later | Yes |
| The host crashes; the store is adopted elsewhere | The new host's service starts with fresh ScanState, DeferralState, laps and suspects; the old copy is fenced (4.4) | Yes: entries are the only durable state |

### 12.4 Entry deleted while a new mark for the same key is written

Delete D (requires `KeyRevision(key, Rv)`) and mark I:
- I rewrites the entry before D commits: D fails its requirement; the next pass repairs the new entry.
- D commits before I reads the key: I creates a fresh entry.
- D and I concurrent and both writing: they collide; one aborts and retries (the marker retries until success; the
  delete costs one more pass).
- I older (its `missedTimestamp` is not later than the held one): I writes the held value again, under the key's
  revision as I read it, so it orders against D exactly as a newer mark does (one of the cases above). A mark for an
  earlier-started transaction that committed after D's read therefore fails D, though the entry's timestamp does not
  change; the next pass reads after that commit.

### 12.5 Entry for an object that has since been deleted

Listed: the repair read proves the deletion and the slice is dropped, or the entry waits for a proof. Absent: after
60 s a read proves it and the slice is dropped. An object already below `r` live copies through some other loss reads
`InvalidObject`; if more than `w - t` stores lack it, that proves "deletion" and the remaining slices are dropped,
but the object was unreadable already.

### 12.6 Entry whose store has been rebuilt or transferred

- Rebuilding (a Rebuild running or being abandoned) or transferring out: not repairable (4.1); entries stay. After promotion the next scans reconcile them (mostly no-ops, since the
  rebuild copied current state) and remove them, together with the entries the rebuild itself wrote at
  `HLCTimestamp.Zero` (2.6). Entries are keyed by pool index, so a rebuilt store inherits them harmlessly. A rebuilt
  store's KeyValue reconciles answer stale until its first held-vote round has found its growth guards, and a guarded
  object's until a pass that ends its guard (10.3).
- Transferred or adopted: repairable only on the host the pool entry names, on the named device (fence). An in-flight
  `snapshot`/`reconcile`/`repairDelete` fails with `StoreNotHosted`. The entry stays for the new host.

### 12.7 Trees unavailable (metadata pool degraded)

Repair reads the metadata trees, the pool's state (the ownership check, the policy) and the host's (the limits) through
`RepairReads`: each read gives up after `ObjectReadTimeout` (15 s) with `ReadTimeout` and leaves nothing running, so an
outage adds up no reads however long it lasts. A tree descent fails at its first read that times out. The trees are
repair's own, not the StoragePool's: finalization actions and the UnackedCommits lookups of recovered votes read those,
and rely on reads that go on until the tree is readable. The deadlines of whole steps stay (4.3): a step may make
several reads.

- A read of a tree walk times out: the scan ends once the entries it started have settled, and frees its slot. One that
  had seen no entry backs off; one that had is due at the next tick and keeps its DeferralState. A part that had
  reached an entry resumes at the bad node, times out there having reached none, and the part after that starts at the
  beginning (5.1), so the entries before the node are still repaired. An ErrorTree walk that fails so ends the scan
  before its UnackedCommits part (13).
- An `allocationTree.get` times out: the entry is deferred.
- A tree walk fails otherwise (a node read fails other than by a join race or a timeout): the scan ends once the entries it started have
  settled, fails, is logged, and is paced as a clean scan even if it had seen entries: the interval doubles toward the
  cap. Its lap resumes as after a timeout.
- A suspect's lookup times out, or is given up after 15 s (`SuspectLookupTimeout`): the store's next one starts. A
  lookup given up between two reads ends by the timeout of the next.
- A marker write cannot commit: `retryUntilSuccessful`; the transaction stays unfinalized and its stores keep its
  state (the `FINALIZATION STALLED` alarm after 60 s). A permanent error fails the batch and the finalizer is re-run.
  No entry is lost.
- An entry delete fails or hangs: one more pass; a hung one holds up its tree's deleter for at most `RepairDeadline` a
  step. A delete's own reads are not timed (13). Policy or limits unreadable: last good or defaults.

### 12.8 An object whose read never completes

A read of an object below its read threshold, or of a key that stays `NotRestorable`, or of an allocation held
indefinitely (ExpiryTally rule G; the store parks the `AllocationPending` re-read, `Frontend.parkAllocationRead`),
gets no answer. The scan's object reads are timed (`client.withReadTimeout(StoreRepairer.ObjectReadTimeout)`, 15 s):
such a read fails with `ReadTimeout` and stops its driver (`ReadManager.read`, `BaseReadDriver.timeOut`; the one
deadline also covers resolving the pool's IDA when it is not cached, `BaseAspenClient.resolveIdaWithin`), and the
entry is deferred as for an `InvalidObject` short of a deletion proof (`repairListed`; `repairAbsent` defers on any
failure of its deciding read that proves nothing; a timeout of its follow-up `repairUpdate` fails the callback,
logged, with the same effect). Each stuck object so costs one or two bounded waits of one slot and one permit per pass
(`repairAbsent` may read twice), and leaves no read behind. The scan makes one pass over it a lap; as a suspect it may
be tried again after each cooldown. The other slots go on meanwhile, and a scan that runs out of time on stuck objects
resumes after them, so they keep no later entry waiting for good. Tree reads are timed too: 12.7.

### 12.9 More scenarios

| Scenario | Outcome |
|----------|---------|
| Two scans of one store overlap (a timed-out scan's entries still running) | They share the store's claims, deleters and DeferralState: an object still being repaired is skipped or waited for, an UnackedCommits entry under way is skipped (5.7). |
| A repair given up at its deadline still runs beside a later one of the same object | Both are guarded by M3/M4; at most one reconcile parks per object; the late one records nothing and deletes no entry (5.7). |
| An object is reported as a suspect while a scan repairs it | Its claim is taken: the suspect is left to its cooldown. |
| The AllocationTree's pointer differs from the entry's | An ErrorTree entry reads with the listed pointer, and with its own only when absent. An UnackedCommits entry always reads with its own pointer; the tree only decides listed or absent. |
| A malformed entry | The callback fails; logged at error each pass; the entry stays forever. |
| An entry for a pool index beyond the IDA width | Stale every pass; stays forever. Width changes do not exist. |
| FSIF has no free extent at install | `backend.repair` fails; the entry stays. |
| A proof aborts every time | Under a hold a proof contends only with an admitted writer arriving late, a writer at a store that did not open the hold, a recovered Tx, or another repairer's proof (8.4); each aborted held proof leaves the held reconcile's result, and the pass is counted (8.1). At `proofAfterDeferrals`, `prove` returns nothing and the pass's result stands; each later pass retries. A lock held at every attempt starves the part. |
| The repairer dies, or loses its messages, mid-hold | Each store's hold expires within its limit plus a heartbeat (about 3 s); the held writers then vote as they would have. The entry stays for the next pass. |
| Clock skew | The age gate uses this host's HLC against the marker's; `mayJoinTransaction` uses this host's wall clock, the one its stores' forget floors use, against T's start, and across a move relies on two hosts' clocks differing by less than 30 s (5.4). Laps, deadlines and cooldowns use no clock of another host. The reconcile guards use revisions and transaction ids. |

---

## 13. Accepted limitations

- **What a requested sweep does not cover**: 4.6, Limits.
- **Bootstrap tree sweep staleness window** (10.1): a missed untracked write to the bootstrap pool's own trees stays
  unhealed until the store's next sweep, about one `bootstrapSweepInterval` (60 s) plus a tick. It is longer while a
  requested sweep (4.6) of the store works through a large backlog: parts cut off after 90 s follow each other at once, so
  the ticks keep finding one under way, and neither the periodic scans nor the periodic tree-node sweep of the store run
  until the backlog's walk has ended. They can stay out longer than one walk: a sweep that took over 2 minutes does not
  count, and another begins at once in its place, for as long as someone asks. The requested sweep has swept the tree
  nodes itself before it began the entries.
- **Many unreadable objects** (12.8): each holds a slot of its scan and one of the host's permits for one or two
  `ObjectReadTimeout`s a pass, once a lap and, for a suspect, again after each cooldown, which slows the other repairs
  of the host.
- **An unreadable ErrorTree node ends its scan** (12.7): while an ErrorTree node in a store's range stays unreadable, the
  store's UnackedCommits entries are not repaired. Such a node is a metadata object below its read threshold, and both
  trees are in the same pool. ErrorTree work still running when the ErrorTree's share ends can do the same to one scan: a
  repair that hangs is waited for until its `RepairDeadline`.
- **Hung UnackedCommits entries hold up the others of their store** (5.3): while 8 entries of earlier scans are under
  way, the store's other UnackedCommits entries wait. Each object is given up at its `RepairDeadline`, so an entry with
  many objects that all hang takes that long for each. The ErrorTree entries are repaired meanwhile.
- **The reads of an entry delete are not timed** (12.7): a tree's writes read with the client. A delete starts only
  after timed reads of the same trees succeeded, so a full outage starts none beyond those
  already queued. But a node that only a delete reads, such
  as the right neighbor of one it empties, leaves one read running for each try while it alone is unreadable.
- **An empty node at a boundary**: the trees belong to the pool, so the deleters of two stores can race on the node
  that holds the boundary between their key ranges and leave it empty with no removal started. It costs one node.
  Readers step over it, and it is removed when a later entry in its range is deleted. A delete given up at its
  deadline that commits beside a later one can do the same within one store's range.
- **Traceless follow-ups** (Backlog.txt "Traceless commits follow-ups"): UnackedCommits entries are per transaction,
  so a voter that keeps missing `errorTimeout` grows the tree.
- **Large UnackedCommits entries**: a `NodeSizeExceeded` for a node too small for one object's chunk is permanent; the
  transaction stays unfinalized by design (finalizing without the entry would leave its store unrepaired), raised by
  `FINALIZATION STALLED`.
- **Tree space during a long outage**: one ErrorTree entry per (store, object) and one UnackedCommits entry per
  (store, transaction) accumulate in metadata-pool backend space; no bound against a long outage is argued (see
  [systemic-loss-protection.md](systemic-loss-protection.md) and the cross-document capacity argument).
- **Proof starvation**: a part locked at every proof attempt is never proven (12.9). With write holds this needs a
  repeated exceptional failure of the held attempt (8.4 residuals), since the hold keeps new writers off the object.
- **Write-hold pauses** (8.4): a held attempt pauses the object's writes for a few round trips plus at most two
  commits, once per catch-up; a lost release or a stray hold pauses them for at most `WriteHoldPolicy.limit` (2 s)
  plus a heartbeat.
- **Persistently stale objects**: an object whose copy changes under every install, or never settles within
  `RepairSettleWait`, stays stale, warned every `proofAfterDeferrals` stale passes; a parked repair holds its slot
  and permit up to the wait plus one heartbeat.

---

## 14. Open weaknesses

None is known.

Closed: a blind Insert admitted after a second load, over a deletion that repair installed before it, is reported (6.2).

Closed: hot nodes of the bootstrap pool's own trees: the sweep proves under a write hold (10.1).

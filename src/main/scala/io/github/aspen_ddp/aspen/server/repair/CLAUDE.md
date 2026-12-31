### Repair
- Files: `StoreRepairer.scala` (the scan, sweep and per-entry repair, plus `ScanResult`, `SweepResult`, `ScanControl`),
  `DeferralState.scala` (per-entry lock-deferral and stale-pass counts), `RepairService.scala` (scheduling),
  `ScanState`/`RepairPolicy`/`HostRepairLimits` (pacing and limits; `WriteHoldPolicy` lives in `RepairPolicy.scala`),
  `RepairProofs.scala` (with `HeldProofIds`), `RepairTarget.scala`, `RepairReads.scala` (timed reads), `Lap.scala`
  (where each tree's walk is), `SweepProgress.scala` (what a sweep of the entries has still to do),
  `StoreRepairState.scala` (what one store's repairs share), `ObjectClaims.scala`, `RepairPermits.scala`,
  `EntryDeleter.scala` (batched entry deletes), `EntrySlots.scala`, `RepairDeadlines.scala`, `SuspectSet.scala`,
  `SuspectRepairs.scala` (repairs out of the scan's order), `RequestedSweeps.scala` (is a store swept?)
- Inputs: ErrorTree entries for stores that missed `errorTimeout` and UnackedCommits entries
  (`client/internal/transaction/CLAUDE.md`), both kept in the pool's metadata trees
- Repair reconciles exactly (`server.store.Reconcile`): it snapshots the store's copy, reads the object, then
  installs on the executor only what still matches the snapshot: KV objects key by key (by revision and entry
  timestamp: a TKVL move keeps a key's revision at a new timestamp, transaction-requirements 2.6), refcounts by the higher
  serial (never lowered), DataObject data by revision when the read's timestamp is at least the store's (an older
  read with a differing revision is stale, so the entry stays: repair-process 6.3). Keys
  and object-level parts a read reports locked (`ReadLocks`) are deferred; nothing is written while the object has a
  commit in flight
- A scan repairs up to `StoreRepairer.MaxEntriesPerScan` (8) entries at once. The walk goes on once an entry has a slot
  (`EntrySlots`), and the entry holds the slot until its delete settles. All ErrorTree work, deletes included, ends
  before the UnackedCommits walk starts (`Counts.completedAt` relies on it), and the scan completes only once all its
  work has settled, also when a tree read fails. A failing entry is logged and kept, and the others go on. An abandoned
  scan's walk reads no further node (`foreachInRange`'s `stopWhen`)
- Each tree is walked in laps (`Lap`, one per tree in `StoreRepairState`), over as many scans as it takes. A scan's walk
  is a part of the lap: it starts at the lowest entry the part before it began and did not handle, else just after the
  last one handled. Handled is any entry whose work has ended: completed, deferred, skipped as claimed, failed,
  malformed, or given up at its deadline. An entry passed over (scan cancelled, store not repairable or not owned) is
  not, and its walk never counts as having reached the end. A walk that reaches the end finishes the lap:
  `DeferralState.endLap` drops that tree's deferral records whose entries were not seen in it, and the next part starts
  at the beginning. Neither `Lap` nor `DeferralState` may hold anything per entry passed: a backlog can be millions of
  entries. A failed tree
  read fails the scan and keeps the position, and a scan cut off keeps it too. But after a part whose walk read the
  tree and reached no entry (its read failed or timed out) the next one starts at the beginning, so
  an unreadable node does not keep the entries before it waiting. A part that reached an entry keeps the position even
  if no permit was free for it, and so does one that never read. A cancelled scan moves only its own `Lap.Part`: it
  starts no part and finishes no lap, as the next scan may be under way
- `StoreRepairer.sweepPart` runs a sweep of a store's entries in parts: true only once every entry the sweep found has
  been repaired (not to be confused with `sweepBootstrapTrees`, which visits tree nodes). It shares `scan`'s walk and
  entry repairs (`EntryRepairs`), on the laps of its `SweepProgress`, so scans between its parts disturb neither. It
  never calls `DeferralState.endLap`. Once both walks have finished, each part looks up every entry not yet repaired and
  tries it again; one that is gone was repaired. A false "complete" can cost a pool its margin, a false "incomplete"
  only time, so:
  - every entry handled gets an `EntryVerdict`, and one without is `Unrepaired` (claimed, failed, given up, malformed).
    `Repaired` means the object's repair was complete, whatever became of the entry's delete
  - an ErrorTree entry is `TooYoung` only if the AllocationTree does not list its object. The entry of a listed one may
    carry a new miss and hide an old one. `TooYoung` never settles an entry found `Unrepaired` before, for the same
    reason. This does not survive a start-over (below), which forgets what was found (repair-process 4.6, Limits)
  - an UnackedCommits entry is `Unrepaired` from when its repair starts, before the lap passes it: it may run on after
    its part was cancelled, and the next part must not complete without it
  - a walk finishes, and a part returns true, only if the part is not cancelled and the store is still repairable; the
    ownership fence is asked again at the end, as a sweep may have deleted nothing
  - `SweepProgress` remembers 1024 unrepaired entries. With more, the sweep starts over after both walks
- Requested sweeps (`RequestedSweeps`, repair-process 4.6): a host asked by `StoreSweptQuery` answers with
  `RepairService.isSwept`, on its control thread: yes if a requested sweep of the store completed within `SweptFor`
  (2 min), itself within `RequestedSweeps.MaxSweepAge` of its first part. Otherwise it records a request (later asks join
  it), scans the store now, and sweeps it from 30 s after the request on (`TransferSafety.SettleAfterPoolChange`,
  checked on the service's clock: the timer alone proves nothing). A false yes can cost data, a false no only time, so:
  - a request and a completed sweep belong to one `RepairTarget.loadedInstance` (the `Store` object), compared by
    reference, read before the request's time and compared again after the last part. A store loaded again, not
    repairable, or recorded elsewhere by its pool drops its request
  - only the Boolean of `sweepPart` completes a sweep, never `SweepProgress.complete`. Each sweep has a new
    `SweepProgress`
  - a sweep that completes more than `MaxSweepAge` (2 min) after its first part began does not count: the store may have
    been cut off meanwhile without a reload, and its misses since are marked behind the walk. Another begins at once
    under the same request, tree nodes included, without a new 30 s wait
  - a bootstrap store also needs a `sweepBootstrapTrees` run, begun after the 30 s, with `SweepResult.allCurrent`. It
    runs first, as the walk reads those trees. A rebuilt store's sweep waits for its inherited-growth scan
    (`awaitsGrowthScan`)
  - parts: the next follows at once after a cut-off one (`ScanDeadline`), 1 s later when only found entries are left to
    retry, else 5 s later. Each holds a permit of `sweepPermits` (as many as `maxConcurrentStoreScans`), given back in
    between
  - a store has one scan or part at a time (`RepairService.ifIdle`). A tick passes over a store with a part or a
    request's scan under way, which stays due. Neither ever moves the store's `ScanState` or `sweepDue`
  - a request no one has asked about for `RequestedSweeps.AbandonedAfter` (5 min; callers ask every 5 s) is dropped,
    with one info line, before its next part would start. A part under way is not interrupted, and may still complete
    the sweep
- An UnackedCommits entry counts as handled from the moment its first repair starts (claim and permit held), and from
  then on runs to its end, delete included, even after its scan is cancelled; only the store leaving stops it
  (`repairUnackedObjects`). Its objects go one at a time, so a large or slow entry may not fit in a scan, and resuming at
  it each time would pin the lap there. A later scan that reaches an entry still under way
  (`StoreRepairState.unackedUnderWay`) counts it deferred and goes on. While `maxEntriesPerScan` (8) or more of earlier
  scans are under way, a scan starts none (`heldUp` in `walk`), or hung ones would pile up scan after scan: at most 15
  run at once per store while it keeps its state. Its part ends there, without ending the lap, and the next starts at the entry not begun.
  `ScanResult.heldUp` counts as having found entries, so the store is due after the pool's floor interval, not at the
  next tick as a scan cut off by time is
- The ErrorTree part starts no entry once `StoreRepairer.ErrorTreeShare` (60 s) of the scan has passed, waits for those
  under way, and leaves the rest of the scan to the UnackedCommits part: new ErrorTree entries keep landing ahead of the
  walk under load. A scan that saw entries in a part cut off by its share or by the scan's deadline
  (`ScanResult.cutOff`; a `ScanTimedOut`, or a `ReadTimeout` of a walk, that had seen any) is due again at the next tick (`ScanState.advance`)
- Order for each object (`StoreRepairer.repairClaimed`): claim, permit, repair, release both, then queue the entry's
  delete. Never wait for a claim while holding a permit or another claim. An ErrorTree entry whose object is claimed is
  counted deferred and left; an UnackedCommits entry's object and a sweep's node wait for the claim. A queued claim or
  permit cannot be withdrawn, so a cancelled scan waits for it and gives it back unused
- `StoreRepairState` (claims, the UnackedCommits entries under way, one `EntryDeleter` and one `Lap` per tree) is kept
  per store by `RepairService`, created and dropped with the store's `DeferralState`. A tick (`selectDue`) that finds
  the store gone drops them, so it returns to new claims and to laps at the beginning; one that leaves and returns
  between two ticks keeps them all, narrowings included, which stay right even over a copy rebuilt meanwhile
  (repair-process 8.1). One `RepairPermits` serves the whole host (`HostRepairLimits.maxConcurrentRepairs`, 16).
  `RepairService` never calls permits or claims while holding its own lock
- Each object's repair is given up after `StoreRepairer.RepairDeadline` (60 s), counted from when it holds its claim
  and permit: a warning, both released, the entry deferred. The abandoned work may still finish. Its reconcile is
  checked against its snapshot as always, but it may no longer touch the `DeferralState` (`EntryDeferral.giveUp`),
  where its counts would mix with a later repair's
- `DeferralState` narrows an entry's next pass to the keys the last one deferred, and each narrowing carries the
  revision of the entry its pass was given: `deferredKeys` returns it only to a pass given the same (a rewritten entry
  may name a miss of other keys). `EntryDeferral` passes the revision; None for UnackedCommits entries and sweep nodes.
  Records exist only for entries with a count or a narrowing, stamped with their tree's lap when seen (`seen`, by a walk
  or a suspect, before anything decides what comes of the entry) or written. A lap that ends during a pass can cost
  counts, never narrow wrongly (repair-process 8.1)
- Suspects: `RepairService.suspect(storeId, objectId)` reports an object that made transactions abort on the store. The
  stores' abort votes call it (`server/transaction/CLAUDE.md`, Lifecycle) through `Frontend.onSuspect`, `Store` and the
  volatile `DeviceControl.onSuspect`, which `Host` sets once the service exists; `Host.Seams.suspectRepairs` = false
  leaves it a no-op, and TestNetwork does so unless `HostOptions.suspectRepairs` is set. If the object
  has an ErrorTree entry it is repaired at once, without a tick or a scan slot. Hot healthy objects are reported about a
  thousand times a second on the stores' executors, so a report takes constant time, never takes the service's monitor
  (`kept` is a lock-free map for this), does no I/O and never throws. Cost follows distinct objects, never reports:
  `SuspectSet` (one per store, 1,024 objects) ignores an object from its report until 10 s after its repair ended (claim
  and permit released), whatever came of it, and drops reports when full. The entry's delete may still wait then, for
  minutes on a busy tree, so the object may be repaired again meanwhile. That is safe (repair-process 5.7). Do not make
  the handling wait for the delete: reports of a copy behind again would be ignored for as long
- `SuspectRepairs` (one per store) has a single drain loop: one lookup outstanding per store, 16 per host (a
  second `RepairPermits`, taken as a scan's, since suspects may hold only half), each given up after
  `SuspectLookupTimeout` (15 s), its late answer ignored. The next lookup starts once the last has answered, whatever
  the repairs are doing. The loop clears `draining` and then looks at the queue again, or a report could be lost
- An entry found goes through `StoreRepairer.repairSuspect`: ownership fence, then `repairEntryObject`, which is the
  scan's own repair of an ErrorTree entry (claim, permit, repair, delete with the store's `errorDeleter`). Its outer
  future completes once the repair has ended, the inner one, and the log line, once the delete has settled. It differs
  only in taking a suspect's permit and in `settleFirst`, which sets `awaitSettle` on every pass. A claimed object is
  left to its cooldown. It uses the cached policy, marks the entry's deferral record as seen in the lap, and
  records in no scan's `Counts`: `completedAt` holds only what that scan's own pass completed
- A store's suspects are dropped with its `StoreRepairState`. A drain loop still running then passes over what is left
  (`Kept`'s `stopped` compares itself with the store's current one), also if the store has returned meanwhile. So does a
  suspect that waits for its permit, and one whose repair has begun does not queue its entry's delete
- A suspect may delete an entry that a scan has already read. The scan then finds it gone (`RepairEntryGone`), logs that
  at debug, and neither counts it as repaired nor records it in `completedAt`. An entry rewritten since it was read is
  kept, and its failed delete logged at error, as ever
- One `StoreRepairer` scan walks the store's ErrorTree range, then its UnackedCommits range (skipping transactions the
  store holds live, and all while it is not loaded). Each chunk of a chunked UnackedCommits entry is repaired as an
  entry of its own. An entry's object that the same scan's ErrorTree pass completed, with the ErrorTree entry's delete
  committed, at a `missedTimestamp` at or after the entry's timestamp is complete without another read
  (`Counts.completedAt`; repair-process 5.3): a silent voter's entry then costs only its delete. A failed delete
  records nothing: the entry was rewritten, possibly by a mark for a transaction that committed after the read. Both
  kinds of entry are left for a later pass while the store may still join the entry's transaction
  (`RepairTarget.mayJoinTransaction`: T's start, which both carry, within the transaction horizon by this host's
  clock, whether or not the store is loaded or refuses T now: its next load may have a lower floor). Otherwise a
  replay's Tx created after the `holdsTransaction` check could apply T after the reconcile, and the entry would be
  deleted under it (repair-process 5.4). The delay is at most the horizon plus `MaxStartLead` (about 22 s). Only the
  delete waits for an ErrorTree entry: its listed object is reconciled meanwhile (an absent one waits, since its
  handling may delete the store's copy). A mark moves the entry to the newest miss, so the entry of an object written
  more often than every 22 s stays joinable while the writes go on, and the store, behind on it, votes abort on each
  write and is marked again; reconciling lets it catch up, the marks stop, and a later pass deletes the entry. Applied
  stubs are not repair's: each store expires its own (`server/transaction/CLAUDE.md`, transaction-recovery 5.4)
- An entry is deleted through its tree (`prepareUpdates`' `deletesAtRevision`, or `deleteIfPresent` singly, under the entry's `KeyRevision`), not
  through the node the walk handed over, so a delete that empties a node registers the join/tail-removal finalization
  actions and the trees shrink as repair drains them. Those actions run in ordinary (tracked) transactions, as the
  splits of errorTree inserts already do; the entry delete itself is tracked too, with
  `MissedUpdateFinalizationAction.limitTracking(storeId.poolId, tx)` turning tracking off only for the bootstrap
  pool's own trees (an entry about P lives one level closer to the bootstrap pool, so the chain ends).
  `newRepairTransaction` is for repair proofs only
- `EntryDeleter` (one per store and tree) deletes queued entries in batches of up to `MaxDeletesPerBatch` (64)
  (`StoreRepairer.deleteEntriesIfUnchanged`), one transaction outstanding at a time: concurrent deletes of a node's
  last keys would each see the other's key and leave the node empty. Ownership is checked before each batch. A batch
  that fails with `KeyNotAtRevision` holds entries rewritten or gone since their repair, as most do on a busy tree: one
  lookup (`entryRevisions`) finds them, they fail, and the rest go as a batch again. After `MaxBatchAttempts` (3)
  batches, or any other failure, the entries left go singly (`deleteEntryIfUnchanged`), after another ownership check.
  The lookup only decides what is left out; the guard is each delete's own revision. At most one delete per key waits:
  a request at the same revision shares it, one at another revision takes its place and the earlier caller gets false.
  A delete under way is never shared, as it may have committed before the later repair's read
  (`Counts.recordCompleted`). Each step is given up after `StoreRepairer.RepairDeadline` (60 s): its unsettled entries
  then fail with `RepairTimedOut`, without single deletes, and the next batch runs. A `ReadTimeout` of the lookup does
  the same. The abandoned delete may still
  commit, which the entries' revisions make safe
- `StoreRepairer.sweepBootstrapTrees` reconciles one bootstrap store's copy of every node (all tiers,
  `TieredKeyValueList.foreachNode`) of the bootstrap pool's own errorTree and unackedCommitsTree, whose writes run
  untracked so a miss leaves no entry. Each node goes through `repairUpdate` with no minimum timestamp,
  `HoldWhen.Behind` and not `mayCountProofs`: a lock-deferred node whose copy here differs from the read on a deferred
  part (`behindOnDeferred`; a store current on a hot node must not hold it) gets the held attempt (a hot bootstrap-pool
  object makes its ErrorTree node hot, and the hold keeps marker writes off it), never the counted proof, which would
  collide with marker traffic; always over the whole node (never only the keys a lock deferred: a later missed untracked
  write records nothing), keyed `sweepDeferralKey` (prefix 2, left alone by `DeferralState.endLap`; pruned by `retainSweep`
  after a complete walk). It creates and deletes no entries; an unreadable node counts as incomplete.
  `SweepResult.needsAnotherPass` is true when anything was reconciled or left incomplete, or a walk missed nodes
- A scan or sweep cut off by its deadline (`ScanTimedOut`, `SweepTimedOut`) has its `ScanControl` cancelled: it starts
  no further entry or node (an UnackedCommits entry under way runs on), and skips `endLap`/`retainSweep`, so the
  store keeps its DeferralState (repair-process 8.1). A timed-out scan counts as having found entries if it had seen any
  (`ScanControl.sawEntries`): its backlog is resumed at the next tick, while a scan that reached no entry backs off
  (repair-process 4.2). A reconcile in flight at the cancel still records, which can bring a proof one pass early
- `RepairService` sweeps each store of the bootstrap pool on a schedule of its own (`sweepDue`, beside the store's
  `ScanState`), independent of the scan back-off: due every `RepairPolicy.bootstrapSweepInterval` (60 s, read from the
  bootstrap pool's policy; below the 30 s tick it acts as the tick), jittered like scans. A newly admitted store's
  first sweep is due within the shorter of the floor and that interval (`ScanState.admitSweep`), so a store just
  loaded or promoted from a rebuild sweeps promptly. A sweep that needs another pass, failed, or timed out retries at
  that shorter interval (`ScanState.nextSweep`); a node skipped because the store stopped being repairable here counts
  as incomplete too. The sweep never moves the scan's pacing. When a scan and a sweep are both due on a tick,
  `scanOne` runs the sweep after the entry scan settles (success or failure), each under its own deadline
  (`ScanDeadline`, `SweepDeadline`, 90 s), in the same scan slot. A missed untracked write is therefore healed within
  about one sweep interval plus a tick. While the bootstrap pool is unreadable, each sweep ends at its first
  read that times out (15 s)
- Write holds (repair-process 8.4; design `docs/superpowers/specs/2026-12-12-hot-object-repair-write-hold-design.md`):
  an entry-scan pass (`HoldWhen.LockDeferred`; the bootstrap sweep only when behind, `HoldWhen.Behind`) whose first
  reconcile is lock-deferred (`deferredKeys` non-empty or `objectLevelDeferred`) escalates in the same pass to
  `StoreRepairer.heldAttempt`, governed by the constructor's `WriteHoldPolicy` (`Default`: enabled, `limit` 2 s,
  `openWait` 300 ms, `drainWait` 1 s). It preallocates `HeldProofIds` (`keys`, `objectLevel`), opens a hold exempting
  both (`client.openWriteHold`, `drainExcluding` the repaired store; `opened` waits for every store until `openWait`,
  then a write threshold), admits the in-flight set (late open replies admit their writers too) and waits for the drain
  at a write threshold of the other stores, takes a fresh snapshot (whole object, `awaitSettle` set), reads again and
  reconciles; what that reconcile still defers is proven by `RepairProofs.proveHeld` (one key proof for all keys under
  `ids.keys`, then the object-level proof under `ids.objectLevel`, in sequence; each `ReadLocks` part only if its proof
  committed) and reconciled from the same read, unless `WriteHoldPolicy.proofDeadline` (`limit` less `ProofMargin`,
  500 ms) has passed since the open: then the proof is skipped, as a failed one. The hold is released on every outcome
  (the release guarded, so the attempt never fails), after the last install answered. A failure at or before the held
  reconcile (too few opens, drain or read timeout) yields the first attempt; a failed or skipped proof yields the held
  reconcile's result. `DeferralState.record` runs once per pass, on the attempt that stands (its snapshot, read and
  result together, so the fallback proof uses that read). `proofAfterDeferrals` remains the fallback.
  `testingOnlyBeforeReconcile` runs twice on a held pass (first and held read). Tests with locks that never clear
  (`SeamTarget.lockedKeys`/`objectLocked`) are proven by the held proof in their first pass; tests that want per-pass
  deferral pass `writeHold = WriteHoldPolicy.Disabled`. A hot object written by tracked writers may still need one more
  cheap pass: marks of writes committed before the catch-up arrive `errorTimeout` later and can rewrite the entry after
  the held pass; the next pass deletes it (deferred stays 0)
- After `RepairPolicy.proofAfterDeferrals` (10) lock-deferred passes since the last complete one (the fallback: held
  attempts failed, or holds disabled), `RepairProofs` commits a no-op
  transaction proving the read state, and reconciles from it. A deferred object level (either object type: refcount
  plus revision, a DataObject's data or a KeyValue object's min/max/left/right) is proven by one transaction,
  `proveObjectLevel`: `RefcountUpdate(rc -> rc)` beside a `SharedRevisionLock` of the read's revision. Neither
  requirement covers the other's part (a refcount change moves no revision; a data write leaves the refcount). The
  refcount update's X lock already excludes every writer, so the lock need not be exclusive (repair-process 8.3)
- A proof cannot help a `stale` pass (the store's own copy is busy or changed), so stale passes escalate by waiting
  (repair-process 8.2): `DeferralState.recordStale` counts them per entry, and from `StoreRepairer.ParkAfterStalePasses`
  (3) on the repair sets `RepairSnapshot.awaitSettle`, so the store parks the reconcile until the object settles (up to
  1 s; `server/store/CLAUDE.md`). Every `proofAfterDeferrals` stale passes log a warning. Only a complete pass resets
  either count: a stale pass neither counts toward nor resets the lock-deferral count, and a lock-deferred pass keeps
  the stale count, so parking continues once started. A hot object alternating busy and locked passes so reaches a proof
  (repair-process 8.1). An ErrorTree entry's deferral key (`errorDeferralKey`) is its tree key alone, so both counts
  survive the entry's rewrite by a later mark, while its narrowing does not. The bootstrap sweep (`mayCountProofs` false) runs no counted proof,
  parks only inside a held attempt (its `awaitSettle`), counts no stale passes, and never narrows to deferred keys;
  `DeferralState.record` still counts its lock-deferred passes per node (`sweepDeferralKey`), a count nothing reads,
  pruned by `retainSweep`
- The completion gate (`read.timestamp >= missedTimestamp`) is sound (repair-process 6.4): object timestamps never
  decrease, and a copied one (Reconcile, rebuild) is a read's, the max over the stores matching its revision, so a
  read that reflects the missed transaction passes it. A whole-object KeyValue pass that defers a locked key still
  takes the read's object timestamp, as a caught-up store would hold it, since key requirements check per-key
  timestamps. The entry stays incomplete until the key is reconciled (repair-process 6.3, 6.4)
- Absence from the AllocationTree is not a deletion (repair-process 9.2): it may be an AllocationFinalizationAction
  running late. For an entry older than `RepairPolicy.minErrorEntryAgeForDeletion` (60 s), `repairAbsent` reads the
  object through its pool, using the entry's pointer (an UnackedCommits entry's own, or one rebuilt from an ErrorTree
  value, `client/internal/transaction/CLAUDE.md`). Only `InvalidObject.provesDeletion` deletes it from the store: more
  than `width - writeThreshold` `ObjectNotFound`/`ObjectMismatch` replies, or a consistent majority at refcount 0 (a
  live object is on at least writeThreshold ≥ consistentRestoreThreshold stores). A restored read means the object is
  live: it is reconciled as if listed. Any other failure keeps the entry. The age gate only paces (repair-process 9.2):
  a commit voter that has not applied the allocation answers `AllocationPending`, which proves nothing, so a clock
  skewed enough to open the gate early cannot turn a fresh allocation into a deletion. An ErrorTree entry of unknown
  type is acted on only for a proven deletion. A listed object's repair read can find it deleted too (its
  DeletionFinalizationAction not yet run): `repairListed` drops it on the same proof, with no age gate, and defers on an
  `InvalidObject` short of one (repair-process 9.2)
- Timed reads: every read of a repair goes through `RepairReads`, whose reads each time out after `objectReadTimeout` (default
  `StoreRepairer.ObjectReadTimeout`, 15 s, well under `ScanDeadline`). An object that cannot be restored now (below
  its read threshold, an allocation parked past expiry, a key that stays `NotRestorable`) fails with `ReadTimeout`
  and its entry is deferred (`repairListed`, and `repairAbsent`'s catch-all), so it costs one bounded wait per lap
  and the scan goes on to later entries. The metadata trees, the
  ownership check, the policy and the limits are read the same way, so an outage of a metadata pool adds up no reads
  (repair-process 12.7). `RepairReads.trees` are repair's own trees: never read a `StoragePool`'s trees or call the
  client's untimed lookups (`getStoragePoolState`, `getStoragePoolPointer`) in a repair. (`inheritedGrowthScan` is no
  repair and does both on purpose: it needs settled reads.) Those trees must stay untimed, since
  finalization actions and recovered votes rely on it, and trees with different readers cannot share a `TierCache`.
  Entry deletes write through the same trees and read untimed, as all tree writes do
- A repair write that meets a foreign occupant of the object's slot (`backend.RepairSlotOccupied`, FSIF slot reuse
  over a missed delete) drops the occupant with an id-checked `repairDelete` once the AllocationTree does not list it
  and a re-read of the object, taken after the occupant was found, shows it still live (`stillLive`: restored with no
  object-level lock, or else an object-level proof of the re-read commits). Two live objects never share a slot, but
  the first read may predate a deletion that freed the index for a live, not-yet-listed allocation. The entry stays
  (stale), and the next pass installs the object. A listed occupant is logged as an error and left (repair-process 6.5)
- A deletion the store refuses because the object is in use (`Frontend.RepairDeleteDeferred`) counts as deferred: the
  entry stays for a later pass
- Repair fence: a repair scan runs only while the store's pool entry names both this host and the device the store is
  loaded from here (`RepairTarget.localDevice`, from `HostStoreView.storeDevices`; a store with no device here is not
  owned), so a superseded copy, even one on another device of the same host, never consumes the current copy's
  entries. Each batch of entry deletes re-checks it first: one cached ownership read per scan or suspect, redone when
  older than `StoreRepairer.OwnershipRecheck` (1 s, constructor seam `ownershipRecheck`). A check that fails leaves
  its batch and abandons the rest of the scan. The bootstrap sweep checks only at its start (it deletes nothing)
- A rebuilt store's inherited-growth scan (`StoreRepairer.inheritedGrowthScan`, run by the Host for the store's first
  held-vote round, `server/store/CLAUDE.md` Inherited growth): marks the given KeyValue objects the allocation tree
  lists (missed at `HLCTimestamp.Zero`), then lists every KeyValue object with an ErrorTree or UnackedCommits entry
  against the store. Both trees are walked with settled reads (`client.settledReader`, fresh root managers): an
  ordinary read can miss an entry whose commit no store has applied yet (its own marks, or a finalizer's from before
  the round), and an object it misses is never guarded (`InheritedGrowthScanSuite`). A typeless ErrorTree entry is left out (repair acts on it only for a deletion); an undecodable
  entry fails the scan. Such a store answers stale for a guarded object's repair until a whole-object pass whose
  snapshot follows the guard (repair-process 6.2), so its entry outlives the guard

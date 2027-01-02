### Store and Frontend
- `Frontend.incarnation` (a `StoreIncarnation`; default `StoreIncarnation.default(storeId)`, overridden through `Store`'s and `Frontend`'s `incarnationOverride`) is carried by every prepare reply (`TxPrepareResponse.incarnation`)
- `Frontend` owns small single-threaded helpers, all used only on the store's executor: `StoreAdmission` (CRL admission
  charges and the admit decision), `CrlStateRecords` (two instances: allocations and blind inserts whose CRL state may
  still hold an update; deletions wait on them), `AppliedStubs` (stub set and expiry queue), `ParkedReads` (parked
  client reads), `ObjectCounts` (in-flight commits and deletions per object), `WriteHolds` (write holds per object).
  Parked repairs, the write-hold waiters, the wait queues
  (`lockReleaseWaiters`, `inFlightCommitWaiters`, `heldCommits`, `lockOrderWaiters`, described together above
  `txCommitsInFlight`) and the expiry rounds stay in `Frontend`
- Partial reads (`PartialRead`): the store passes its `ObjectState`, and a KeySet read of a KeyValue object is
  answered from `kvState` by map lookups (header bytes of `os.data`, then the present requested keys in request
  order), so it costs the keys requested. This relies on `os.data` always being `kvState.encode()`: every change to
  `kvState` must re-encode `data`. KeyRange reads walk the encoded bytes once (the map is unordered)
- The transaction protocol the Frontend takes part in (votes, proofs, late resolution, UnackedCommits, applied
  stubs, status cache): `server/transaction/CLAUDE.md`. Read both when changing `Frontend` or `Tx`
- Every referenced pool's stores receive the prepare and check only the requirements of the objects they host (plus
  non-object requirements)
- The description itself is checked before the vote (`DescriptionValidator`, transaction-requirements 2.5). The
  store's own pool entry in `poolIDAMap` must be its pool's IDA (`StoreConfig.ida`, written at store creation, passed
  as `Frontend.poolIDA`; `None` skips the check, tests only), so each pool's stores guard their own thresholds. The
  primary object must be referenced, with its pool's IDA, the most failure-tolerant pool, and a leader among its
  stores. Per object: one content update, one `RefcountUpdate`, no lock on an updated object, no shared lock beside
  another. Every `RefcountUpdate` advances the update serial unless it allocates the object or keeps the required
  refcount (`RefcountUpdate.advancesSerial`). And the pin rule must hold from the description alone (`Pins.declared`), or the description must be
  `replaySafe` (a trusted client claim). A key pin is the update's `pinned` flag. The stores holding that object
  refuse a false flag (`FalsePin`, in `RequirementsChecker` beside `UnflaggedDelete`), so a store that does not hold
  it may rely on the flag

#### Requirement locks and collisions
- Stores hold requirement locks from a commit vote until the transaction resolves. `SharedRevisionLock` is a
  non-exclusive requirement on an object's revision: many transactions may hold it, but it collides with any write
  to that object
- `SharedKeyGuard` takes lock class G per item key (`KVObjectState.keyGuards`, many holders, kept apart from `content`
  and `keyLocks`, so an applied Insert or Delete of the key leaves its holders; empty entries dropped). Matrix (design
  `2026-12-11-shared-key-guard-design.md`): a guard collides with X, C, the object window, its keys' windows and both
  the K and the N lock of its keys whatever their presence (ruling R8: N(k) may be held on a key an Insert has since
  made present; `lockHolders` likewise), not with S, R or other guards; key-level requests collide with G on their keys
  and whole-object requests with G on any key, through `sharedCollision` (raised after the request's own checks, and
  opening a preference window, below). G holders are in `lockHolders`, never in `lockedWriteTransactions`. Every G check
  is behind a `keyGuards.nonEmpty` test. Safety argument: transaction-requirements 2.1, 3, 4, R17, 10.5(e)
- Step-2 shared items (`KeyValueUpdate.SharedKeyRevision`/`SharedDoesNotExist`, inside an update that also writes
  the object) take G on their key too (`PlannedLock.Guard`, released by `unlockKV`). Checked in `checkKVRequirements`
  like a standalone item with no `within` (the update carries its own `WithinRange`), then both K/N locks of the key;
  they obey their key's window only, not the object window (the update is a key-level writer). They are not
  `keyLockingRequirement`s, so they never collide with other guards. A shared item on a key the update's own
  operations write fails with `GuardedKeyWritten` (before `refuseBlindWrites`)
- Single-holder lock slots (X, content, present key, absent key) are taken by `RequirementsLocker.take`. A holder
  found there (only a recovered commit vote, which locks without a check, can meet one) is kept in
  `ObjectState.displacedLocks`, and `give` hands the slot back to it when the current holder releases, so two
  recovered votes on one lock both hold it until each releases (transaction-requirements.md 10.5a). Present-key
  locks live in `KVObjectState.keyLocks`, beside `absentKeyLocks`, not in the entries, so listing them
  (`ObjectState.lockedKeys`/`lockedWriteTransactions`, on every read) costs the locks held, not the node's size. Its
  keys are always present keys: taking a Key slot of an absent key takes nothing, and every removal of a key from
  `content` goes through `KVObjectState.removeKey`/`removeKeys`, which drop its lock with the entry (an applied Delete,
  a repair delete, a failed repair write's restore; a repair install replaces the entry unlocked, `putEntry`). An applied Insert keeps the key's
  lock, so a recovered blind write applying again does not unlock a later vote on the key
- Exclusive preference window (`SharedRevisionLock.ExclusivePreferenceWindow`, 250 ms, `ObjectState.exclusiveWaitUntil`):
  a writer that collides with held shared locks makes new shared lockers collide meanwhile, so it gets in on its
  retry. `RequirementsChecker.check` opens it only for a transaction blocked by nothing but shared holders at this
  store; the shared collision is raised after the requirement's own checks, so another failure (a stale revision)
  is what gets reported, and such a writer opens no window (transaction-requirements 4). A writer blocked only by
  `SharedRevisionLock` holders waits for them (`Tx.awaitableHolders`, up to `Tx.CollisionWait`) instead of voting
  abort, behind its window (transaction-requirements 8.4); one blocked by guards votes abort and retries. Two scopes, the same 250 ms
  (`SharedCollision.scope`): a collision with S, or a whole-object request's collision with G, opens the object window,
  which refuses new S lockers and guards; a key-level request's collision with G opens the window of every guarded
  key it names, at once, so a writer of several guarded keys is not starved
  (`KVObjectState.keyGuardWaitUntil`, `nanoTime` deadlines), which refuses new guards on k only (no object window for
  key guards: one hot key must not bounce every writer of the object). A window's collision names the requester
  itself. Test a key's window with `KVObjectState.keyWindowOpen` (removes the key's expired entry); every check of the
  object prunes all expired ones first (`pruneKeyWindows` in `loaded`), so the map stays bounded. Both cost an
  emptiness test while no key window is open. `applying` enforces neither
- A KeyValue update's operations lock what they write, as requirements do (`KVWrites`): each key an
  Insert or Delete names (an absent key through `absentKeyLocks`, shared with `DoesNotExist`/`MayExist`), and the
  whole object for a min/max/left/right change. Concurrent blind writes of one key collide
- Slice-size reservations (transaction-requirements R16): compatible K/N locks let commit votes on disjoint keys of one
  KeyValue object hold at once, so a vote's size check alone could admit votes that fit only one at a time, and the
  later apply would fail its re-check. A commit vote whose update grows its object (`SliceGrowth.grows`, from
  `KVObjectState.growth`: bytes apart from the count varint, and entries) reserves the growth with its locks
  (`ObjectState.sliceReservations`; `Tx.lock` -> `RequirementsChecker.sliceGrowth` -> `RequirementsLocker.lock`,
  dropped by `unlock`, only when the store has a slice limit: every Host-loaded store has one, as the global object
  cap bounds it; only unit tests run without). `RequirementsChecker.checkKVSliceSize`, at vote and at
  the apply re-check, fails a growing update unless the current slice plus every other transaction's positive growth
  plus its own fits, the count varint taken at the summed count. The limit is the KeyValue limit
  `Frontend.maxKVSliceSize` = `IDA.maxKVSliceSize(maxSliceSize)`, `floor(t * (maxSliceSize - 4) / w)` (allocations
  included; DataObjects keep `maxSliceSize`): a store checks only the slice it holds, which lacks commits it did not
  vote for, and this keeps the union of committed updates, which repair and rebuild install unchecked, within
  `maxSliceSize` (transaction-requirements R16; a rebuilt store also guards inherited growth, below). Without a
  `poolIDA` (tests) it is `maxSliceSize`. So a commit voter's apply never fails on size; a committed non-voter that
  no longer fits is skipped and reported. A non-growing update always passes. A repair install that grows a slice
  holding reservations is measured the same way, against `maxKVSliceSize` (`Frontend.repairFitsReservations`), and if
  it does not fit, writes nothing and answers stale (repair-process M6a). The apply-time check stays: FSIF's slice
  limit is its segment payload, so an oversized slice would fail the backend commit. Every store has a limit (the
  global object cap bounds it), so the check runs on every growing KeyValue update: it reads
  `KVObjectState.encodedSize`, cached and dropped by every setter of the slice fields (`min`, `max`, `left`,
  `right`, `content`; `ValueState` is immutable) and refilled by `encode()`, so it costs O(1), not a walk of the
  entries. `KVObjectStateSuite` pins the cache to a fresh walk. `sliceGrowth`'s decode in `Tx.lock` costs the
  update's own size
- Apply is order-independent for what the builder lets through (transaction-requirements 9.3): every key Insert
  carries a check on its key (or a required revision or content lock; refuseBlindWrites, below) and is
  last-writer-wins on (transaction timestamp, revision) (`KVObjectState.insertWins`; `growth` and `encodedSizeAfter` use the same
  rule). A superseded Insert is a no-op, not a skip: no report and no fail-stop. The object timestamp is the max of its
  value and the transaction's. No tombstones, so `TransactionBuilder` refuses blind key deletes and blind object-level
  ops (`BlindKeyValueWrite`), and stores refuse them too (`RequirementsChecker.refuseBlindWrites`, `BlindWrite`, the one rule in `common.transaction.BlindWrites`, at vote
  and apply re-check): unless the transaction allocates the object, a key Delete needs a `KeyRevision` on its key or a
  content lock (a required revision does not cover it: an Insert moves no revision), a min/max/left/right change a
  required revision (a content lock does not move the revision a repair proof locks; repair-process 1.2, Q8), and a key
  Insert a required revision, a content lock or a requirement that checks its key (`KeyValueUpdate.checkedKeys`; not
  `MayExist`): unchecked, it could pass after a later Delete at one store and be superseded at another (R15). A
  re-apply (a recovered commit vote, or one applying through its UnackedCommits entry) never writes back a key deleted
  since: see Key deletion after a blind insert
- A carried key revision (an `Insert` whose `revision` is set: a TKVL move) is refused with `CarriedRevisionRefused`
  at vote and apply re-check (`RequirementsChecker.refuseUnprovenCarries`, the one rule in
  `common.transaction.CarriedRevisions`) unless the update has a required revision or the transaction allocates the
  object, and another object's `KeyRevision` or `FullContentLock` entry in the same description states the carried
  (key, revision). The proofs come from the whole description, not the store's hosted requirements (a move's source
  may be in another pool): `Tx` implements `CarriedRevisions.Proofs` from `txd.requirements` and passes itself to
  `check` and `RequirementsApplyer.apply`; its map is built only when an update hosted here carries a revision, once
  per Tx. An applied carried Insert's entry gets the carried revision and the transaction's timestamp, and competes in
  `insertWins` (and `growth`/`applyOps`) with the carried revision, so a re-apply ties. `RequirementsApplyer.appliedBy`
  takes a KeyValueUpdate without a required revision as applied only by an entry holding both the transaction's
  revision and its start timestamp: a carried entry can hold r in an object r wrote blindly, but at its mover's
  strictly later timestamp (every move site calls `ensureHappensAfter` on the entries it carries). A KeyValue
  allocation moves no revision (the object keeps `ObjectRevision.Allocating`), so an allocated node whose entries are
  all carried shows `appliedBy` no trace: tolerated, since the move's source update (at a required revision) shows it
  and proofs are best-effort. Carry detection rides on `KVWrites.of` (`KVWrites.carries`), so an update that carries
  nothing pays no extra pass. Repair (`Reconcile`) compares each key by revision and entry timestamp
  (`RepairSnapshot.keyVersions`): a store that missed a carrying update is found by the object revision (or by lacking
  an allocated object), and a key it already holds at the carried revision is reinstalled at the mover's timestamp
  (else an Exists-checked Insert started between the two would apply there alone). Carrying onto a key the destination already holds is unsupported
  (transaction-requirements 2.6)
- Allocations (transaction-requirements 9.4): an object in `txd.allocatingObjects` is loaded like any other (cache,
  `deleting`, backend read). Only a backend miss gives the fresh `Allocating` state (`Tx.allocationLoaded`). An
  existing state goes into `Tx.allocatedOver`, and every requirement on it fails with `ObjectExists`, at vote and at
  the apply re-check, so a replayed allocation never overwrites a live object. `appliedBy` counts such an object at
  T's own revision as applied. Residual: no tombstones, so an id whose deletion has persisted can be allocated again
  (an orphan slice)
- A fresh `Allocating` state is known only to its Tx (`retain(shared = false)`), so a client read misses it. On a
  backend miss for a client read, a store that holds a Tx with a commit vote on the object's allocation, not yet
  applied (`Tx.allocationUnapplied`: no `doCommit` yet, not known aborted), answers `AllocationPending`, not
  `ObjectNotFound` (`Frontend.allocationPending`; it scans the held transactions, misses only). A read straight after
  the allocation commits therefore cannot prove the object deleted (transaction-requirements 9.4). The read is
  parked rather than answered (`parkAllocationRead`, Parked reads below), and the client re-reads a store that answers
  `AllocationPending` anyway. Once `doCommit` starts, the in-flight state is served, and a client read's backend
  miss that completes after that (its load was in flight when the commit applied) serves that state rather than
  answering `ObjectNotFound`: the miss predates it
- A prepare that reaches a store after its transaction was finalized is not applied there: the store relies on
  missed-update repair. A collision is an ordinary abort vote, even with an already-completed transaction, except
  one with a lock holder the transaction is built on (it requires the revision the holder writes, of the object or of
  a key under `KeyRevision`), or only with
  `SharedRevisionLock` holders of the object (it gets in once they release, whatever their outcome): the store then
  withholds its vote until the holder releases its locks, or for `Tx.CollisionWait` (500 ms, checked at heartbeat),
  so a single writer's next transaction need not abort while a store is behind on the previous one's outcome. A
  `RevisionMismatch` on the revision of a transaction the store holds but has not applied waits the same way, and a
  committed transaction applies only after such a predecessor (`server/transaction/CLAUDE.md`, Unapplied predecessors)
- Store identity: `StoreIncarnationFile` keeps the store's incarnation UUID in its directory's `incarnation` file (written
  with `DurableFiles.write` by `StoreCreation` when the directory is made, and replaced by a rebuild's `finish`). It
  survives restarts and transfers (the archive is the whole directory) and changes only on a rebuild. A load only reads
  it (`load`: `IncarnationLost` for a file known absent, any other failure thrown as is, never replaced; how the host
  handles each: `server/host/CLAUDE.md`). A backend with no directory (`MapBackend`) gets
  `StoreIncarnation.default(storeId)` and no file. Tests that load a backend from a hand-made directory write one with
  `writeFresh`
- Rebuilt stores: `Frontend.acceptorSince` (from the `acceptor-since` file `RebuildingStore.finish` writes) mutes a
  prepare for an unknown transaction started earlier (`Tx.muted`): proven committed if an object shows its update,
  otherwise forgotten with no promise, vote, accept or CRL save, as if the store were offline. Its old incarnation
  may have accepted in such a transaction, and a fresh promise could let a quorum choose against the chosen value
- Inherited votes (`Frontend.inheritedVoteLock`, cross-document-review.md section 2.3): the old incarnation's commit
  votes still count for their transactions, with none of their locks held here. While the `inherited-votes` file
  (`RebuildingStore.InheritedVotesFile`, passed as `inheritedVotesAfter`) is present, `Tx.determineDisposition` votes
  abort (`InheritedVoteLock`, beside `BackendCommitFailed`) on every object until a query of the peers' held votes
  (`HeldVoteQuery`, Host → `client.heldVotes`, `Store.heartbeat` → `retryHeldVoteQuery`, from the file's time on,
  1 s doubling to 30 s) completes, then on the objects of the reported transactions started before `acceptorSince`.
  A transaction is released when a later query no longer reports it or its `TxResolved`/`TxFinalized` reaches the
  store; with none left, and no inherited growth guard held, the file is removed. Muted Txs are decided first, so only
  transactions started after `acceptorSince` are affected
- Inherited growth (`Frontend.inheritedGrowthLock`, the "Inherited growth" block in Frontend; transaction-requirements
  R16, cross-document-review.md 2.3). Exists only for a rare case: the lost incarnation voted commit for a KeyValue
  growth T, T committed after the rebuild read the object, and another growth of it near the KeyValue limit comes
  before repair; a vote for that would count this store twice in R16's bound, so the union could overfill the slice.
  The first held-vote round, after the peers answer (unresolved votes, and committed unfinalized ones,
  `HeldVote.committed`), runs `HeldVoteQuery.growthScan` (the Host's: `StoreRepairer.inheritedGrowthScan`), which
  marks the reported transactions' KeyValue objects and lists every KeyValue object with an ErrorTree or
  UnackedCommits entry against the store. Those are guarded at once; a reported unresolved T's objects (if listed)
  from its release (`setInheritedVotes`). A guarded object's growing update votes abort (`InheritedGrowthLock`, after
  `RequirementsChecker.check` in `Tx.determineDisposition`, computed with `sliceGrowth` only while a guard is held); a
  non-growing one passes. `reconcileForRepair`: a KeyValue object under the inherited-vote lock (all of them before
  the first round) answers stale; a guarded one's complete result is stale unless the pass is whole-object and its
  snapshot is this instance's and later than the guard (`RepairSnapshot.takenAt`, numbered by `snapshotForRepair`;
  `takenBy`, the instance's `repairEpoch`: the sequence restarts in each instance, and a repair's reconcile can reach a
  later instance after a same-host reopen), which ends the guard (`inheritedGrowthRepaired`). A guarded object's deletion, once it persists (a refcount-zero commit's backend success,
  or `deleteObjectForRepair`), ends its guard instead, since no repair of it follows (`inheritedGrowthDeleted`); one
  persisted before the first round's scan answers is left out of what the scan lists. A failed scan keeps every
  object locked and repeats the round. The file's removal once nothing is inherited or guarded is a job on the store's device lane (`Frontend.deviceIo`), never done on the store's executor. Nothing is persisted beyond the inherited-votes file: a reload repeats the round, the guarded objects' entries still there.
  Until the first round has completed, `Frontend.awaitsGrowthScan` (any thread) holds back a requested sweep of the store
- Start-time lead (`Frontend.MaxStartLead`, 2 s): every store mutes, the same way, a prepare for an unknown transaction
  whose client-chosen start timestamp leads the host's wall clock (`wallClockMillis`, not the JVM-wide HLC, which the
  host's own client ratchets) by more; the designated leader does not drive it (`Store`). The client's retransmission
  is answered once the clock catches up. This is what makes the `acceptorSince` mute independent of client clocks
  (paxos-transactions 10.10), and it caps how far stored timestamps, and so client HLCs, run ahead of the hosts
- Current allocations (`CurrentAllocationsRequest`, rebuild-process 5.3; `StoreRouter` routes it to the store's
  executor): `Frontend.currentAllocations` lists, for every held Tx neither finalized nor known aborted, the objects it
  allocates in this store's pool, and whether it is known committed. Silent while the CRL loads (`awaitingCrl`): it may
  hold transactions it does not know yet. A committed Tx is held until TxFinalized, after its
  AllocationFinalizationAction, so every allocation whose AllocationTree entry may still be missing is listed by each
  store holding it. The reply also carries `Frontend.heldVotes`: each held Tx with outcome unknown, not muted, whose
  vote is commit or undecided, with its objects in this pool (a rebuilt store's inherited votes), and each held Tx
  known committed and not finalized, flagged `committed` (a rebuilt store's inherited growth)
- Status query (`TxStatusRequest`, carrying the transaction's `startTimestamp`; horizon design section 2): every store
  with a final state answers. A store with a Tx replies with `Tx.statusForExpiry`: status, finalized, late,
  `holdsAcceptorState` (false only for a Tx muted for good below the floor), `acceptedAbort` (abort is the only value ever accepted) and
  `votedCommit` (only once the vote's CRL save is durable; a commit voter whose save is in flight is silent, in its
  own expiry round too: `Tx.ownExpiryStatus`). An
  unresolved Tx answers only once frozen (past expiry by its own clock: it promises and accepts nothing more,
  `Tx.frozen`) and its objects are loaded, or muted for good, so the state it reports is final: a frozen Tx decides no
  vote and sends none (`Tx.determineDisposition`, `Tx.sendDelayedPrepare`), so one still undecided then (waiting on an
  in-flight commit, a collision or its client's prepare) is a final non-voter; before that, and for a Tx muted only for
  starting too far ahead (it may yet join), it is silent. A Tx created from a cached outcome (`Tx.outcomeDecided`)
  answers at once with the outcome as the cache now holds it, and keeps it in its own expiry round's reply, so it is
  adopted. With no Tx but a non-Unresolved status-cache entry it replies with that entry. With neither it replies
  `status = None` ("unknown") only when the start is below its forget floor (`belowForgetFloor(HLCTimestamp)`), which
  makes the answer permanent; above the floor it stays silent, as it could still join the transaction. A rebuilt store,
  for T started before its `acceptorSince` (`mayHaveForgottenUndecided`), replies `amnesiac` (with a cached outcome if
  any), never "unknown": its old incarnation may have accepted T (cross-document-review 2.2). How the replies decide:
  `server/transaction/CLAUDE.md`, Expiry
- Forget floor (`Frontend.forgetFloorMillis`, transaction horizon design section 1): a prepare for a transaction the
  store does not hold (no Tx; a finalized status-cache entry has it ignored instead) whose start is below the floor is
  refused, a resolved but unfinalized cache entry included (paxos-transactions 10.2: the host's cache is shared, so
  another store's Tx may have written it after this store forgot T, whose applied stub may have expired): no Tx, no
  promise, vote, reply or CRL save, its admission released, a warning with the lag for a client's prepare (at most once
  per `RefusalLogPeriod`, 10 s, with the count held back). The floor is the latest of `wallClockMillis() - horizon`
  (`TransactionHorizon.Horizon`, 20 s, threaded Host → DeviceControl → StoreLoader → Store → Frontend), the store's load
  on this host plus `MaxStartLead` (`loadedAtMillis`, taken when the Frontend is built: every restart, adoption and
  transfer-in builds a new Store through `StoreLoader`; the lead because before its load the store may have joined, and
  forgotten, a transaction started up to `MaxStartLead` ahead of its clock; a new pool's store the host just created,
  `StoreRebuilds.createNewStore`, has never served and records no load; a load less than
  `RebuildingStore.AcceptorSinceMargin` after the store's arrival from another host, recorded durably in
  `StoreLoader.ArrivedAtFile` by a transfer in or an adoption and passed as `arrivedAt`, adds that 10 s margin instead,
  since it joined there by a clock that may lead this host's by up to the inter-host skew (paxos-transactions 10.10);
  otherwise the load part is lowered to the host's join ceiling the store's previous life ran under, if lower, but never
  below a past arrival plus the margin: `Frontend.joinCeiling`, `server/host/CLAUDE.md`), and the status cache's
  `evictionWatermarkMillis` (which adds the lead too). A Tx the store holds (recovered ones included) is unaffected; a
  prepare whose outcome the cache knows creates a Tx that learns it only above the floor (resolved), and is ignored when
  finalized (the relay). An `acceptorSince` mute is checked first and keeps its muted, possibly proving Tx. The
  designated leader starts no driver for a prepare below the floor it does not hold (`Store`), but does start one when
  the cache holds an outcome not yet finalized: the fast takeover of a dead remote driver (paxos-transactions 10.2, by
  design). A store therefore never rejoins a transaction it may have forgotten; for up to the horizon after a load it
  looks offline to transactions started before the load plus `MaxStartLead`. Accepted cost: on a single host, or after
  most of a pool's stores restart, such transactions end `TransactionOutcomeUnknown` at about 22 s and are retried. With
  the join ceiling, after a restart longer than about 3 s, that covers only what started before the host went down plus
  about 3 s. Stores written by bootstrap are not exempt from the load floor (and a first load on a host has no ceiling)
- Join ceiling gate (`Frontend.startsTooFarAhead`, `JoinCeiling.mayJoin`): an unknown transaction started at or above
  the host's persisted join ceiling is muted as one started too far ahead (warned as a renewal fallen behind), and its
  designated leader does not drive it. It joins once a renewal passes its start
- Expiry (`server/transaction/CLAUDE.md`): `Store.heartbeat` calls `Frontend.expiryHeartbeat`, which queries the
  peers of each Tx unfinalized past the horizon plus `expiryMargin` and decides from their `TxStatusResponse`s
  (`ExpiryTally`): adopt an outcome, decide commit (resolve it at every store, apply it, and have the store's driver
  finalize it: `onExpiryCommit`), keep holding, or discard (`expireTransaction`: locks and objects released, CRL
  state deleted, status cache untouched; a commit vote only once a later UnackedCommits lookup finds no entry; a
  resolved Tx concludes as finalized; a known commit whose whole round held is finalized by the store's driver,
  unless a live driver says it is finalizing it: `onKnownCommitHeld`, `Tx.finalizerAlive`). Then
  `removeExpiredDrivers` stops each driver past the horizon with no outcome whose store holds no Tx for it. Store
  takes `heartbeatPeriod` and a `wallClockMillis` test seam for this

#### Commits
- A store keeps a committed transaction's CRL state until its backend commits succeed; a failed commit keeps it (and
  the pinned object state, still served) while the store is loaded
- One in-flight transaction commit per object (`Frontend.hasPendingCommit`): a transaction touching an object whose
  commit is in flight, whether or not it builds on it, withholds its vote with no locks and no timer until the commit
  persists, then checks its requirements against the state as it is then. A follower resolved committed meanwhile
  holds its commit (queued per object, oldest first) until earlier commits of its objects persist. A held commit is
  in `hasPendingCommit` too, so a prepare built on it waits for it even once a `TxFinalized` has moved it out of
  `transactions` (`deferredFinalizations`, where `holdsLocks` does not look). Locks still
  release when a commit is applied in memory: the in-flight marker orders followers. A committed transaction holding
  no locks here applies in lock order: it waits while another transaction holds locks it collides with on an object
  both change (`Tx.awaitLockOrder`, `RequirementsChecker.lockHolders`; `server/transaction/CLAUDE.md`, Lock order),
  and new votes it would wait for as holders (changing an object it changes, with colliding locks) wait for it, at most `Tx.CollisionWait` before voting abort
  (`lockOrderWaitersOf`, `Tx.lockOrderBlocked`; other votes decide at once; the wait is not in `hasPendingCommit`, which orders held commits). `RequirementsLocker.plannedLocks` is the one
  source of the locks a vote takes, for both `lock` and that test. After a failed backend commit
  every transaction on that object votes abort (`BackendCommitFailed`) until the store reloads. Objects a
  transaction only checks or locks get no backend commit, so concurrent `SharedRevisionLock` holders never wait
- Fail-stop (`Frontend.failStop`, transaction-requirements.md 8.5): a commit voter has dropped its locks before it
  applies, so one that cannot hold the update it voted for must not serve as if it did. An apply that throws, and a
  recovered commit vote whose object fails to load with anything but `ObjectNotFound`, fail-stop the store. A failed
  apply re-check does not (transaction-requirements.md 8.5). A live voter's is an invariant violation (the
  state was invalidated under its locks, or two conflicting commits happened; a later commit over the vote's locks
  waits for it in lock order, so it is no cause): logged at error as `INVARIANT VIOLATION`, naming the transaction
  each object now shows, then skipped and reported. A recovered commit vote's (one applying through its UnackedCommits
  entry included) is taken as already applied, neither reported nor kept: the vote held its locks until it applied
  and relocked them at recovery, so only its update and the writes after it in lock order changed the object
  (superseded, traceless, or its data dropped from the CRL by `persistWithoutUpdateOf`, which a commit voter never
  adopts back from a later prepare: `Tx.adoptObjectUpdates`). A recovered Tx that did not
  vote commit applies nothing on a commit and reports every object it changes (`Tx.doCommit`), since it may have applied
  and acknowledged it before the
  crash. A lock-only object that fails the re-check is skipped and reported only. A fail-stopped store drops every transaction message, read, repair and heartbeat. `Store.onFailStop` posts `Host.StoreFailStopped`, and the
  store is rebuilt as a failed backend is. Never for a full device: a write-frozen store poisons the object instead
  (`poisonObject`, the `BackendCommitFailed` rule) and keeps serving. Every fail-stop is a lost-store declaration
  (Backlog: correlated declarations)
- Deletion after allocation (crash-recovery-log 3.4): a recovered allocating commit vote treats a backend miss as "not
  yet applied" and creates the object from its CRL data, so a deletion must never reach the backend while an
  allocation's CRL state still durably holds the object's update. `Frontend.allocations` (a `CrlStateRecords`) indexes the Txs
  that allocate objects here (registered at both Tx creations) until their CRL state's deletion or stub is durable
  (`CrlStateRecords.concluded` via `stateConcluded`, at `concludeTransactionState`, `deleteTransactionState`, `recordAppliedStub`, `forgetMuted`,
  then a `whenDurable`). `awaitAllocationsDurable` holds a deletion's `backend.commit` (`commit` with refcount 0) and
  `backend.repairDelete` until each covering allocation's state is saved without the object's update
  (`Tx.persistWithoutUpdateOf`, which also covers a forgotten Tx whose state the CRL keeps for a failed commit) or, once
  concluded, its deletion is durable. The deletion's bookkeeping is synchronous, so it is served as in flight meanwhile;
  a store stopped or closed first never issues it and keeps the deleting transaction's CRL state. Inline for every
  object no unconcluded allocation covers. MapBackend keeps a refcount-0 state rather than removing it, unlike RocksDB
  and FSIF, so its tests see no miss: the deletion-after-allocation tests use a removing MapBackend
- Key deletion after a blind insert (transaction-requirements 9.4, 10.5c): a recovered commit vote re-applies an Insert
  of an absent key, which is right only if no deletion of that key followed the update its CRL state holds. So
  `Frontend.blindInserts` (also a `CrlStateRecords`) indexes the Txs whose KeyValue update of an object here has no required
  revision (by shape only, registered beside the allocations by `registerReplayHazards`, dropped once the state's
  deletion or stub is durable, `stateConcluded`), and `awaitBlindInsertsDurable` holds a key deletion's backend write
  (`commit`, whose `deletedKeys` thunk is asked only when the index covers the object, and a repair write whose plan
  removes keys) for each other covering Tx whose update Inserts a deleted key: a concluded one until its deletion is
  durable; one that holds its update of the object here (`Tx.holdsUpdateOf`: it issued its commit, or voted commit,
  whose lock puts the deletion after it; a vote decided with the outcome known is an abort, `OutcomeKnown`) until its state is saved without that update (`persistWithoutUpdateOf`;
  its recovered vote then finds the update missing and takes it as applied). A non-voter that has not applied holds
  an update the store lacks: nothing waits for it. `keyDeletions` keeps, per object and key, the latest start of a
  committed transaction whose Delete of the key applied here (a no-op over an absent key included; recorded by
  `Tx.issueCommits` for updates flagged `deletesKeys`), kept above the forget floor or while a Tx started at or before
  it is held (pruned at `expiryHeartbeat`). A non-voter's apply of a blind Insert of a key absent before it reports the
  object only when such a deletion started at or after its own start (`keyDeletedSince`): a deletion started earlier
  is never ordered after it. So the routine non-voter of pipelined inserts reports nothing and its transaction's
  finalizer stays on the clean fast path. Inline for every object no recent blind write covers
- Late blind Insert after a repair install (transaction-requirements 9.4): a repair write can install a later
  transaction's key deletion at a store that never held the Insert, which a delayed T would then write back at this
  store alone, possibly with no mark (its TxCommitted inside `errorTimeout`). `repairInstalls` keeps the latest object
  timestamp each repair write installed, and for a complete reconcile that changes nothing (its entry delete may still
  clear a mark for a deletion the store never applied, started no later) the entry's minimum timestamp
  (`RepairSnapshot.minTimestamp`, set by the repairer; Zero for the bootstrap sweep, which records nothing; an
  incomplete pass records nothing either), while a transaction started before it
  may still join (pruned below the forget floor at `expiryHeartbeat`), and tells every held Tx of the object, and
  every later-created one, started before it (`Tx.repairInstalled`). An apply of a blind Insert of a key absent before it, on an object so marked,
  applies and reports the object (`Tx.issueCommits`), so the finalizer marks the store. A recovered commit vote
  (its marks lost with the crash) reports the same apply when any write newer than T's start reached the object, and
  so does any T, voter or not, started before the load plus `AcceptorSinceMargin`: the load forgot `repairInstalls`
  (`Frontend.installsForgotten`)
- Ranged-write/append deltas are read through `EncodedAppendDelta`, which parses only the header and region table
  and XORs straight from the encoded buffer, so checking and applying never copy the delta

#### Backpressure (`CrlAdmission`, one per device, shared by its stores)
- `StoreAdmission` (owned by `Frontend`, which delegates `admitPrepare`, `releaseAdmission`, `retainAdmissions`) holds the
  store's share: per-transaction charges, applied-stub charges, and the admission decision
- A store admits a prepare for a transaction it has not seen (not admitted or recovered by its Frontend, nor finalized
  in the host-wide status cache) for its description, object data and CRL record, and drops it silently while the
  device's admitted bytes are at or past its lane's ceiling (`Frontend.admissionTier`, from
  `StoreConfig.admissionTier`): 3/4 of the limit (`SimpleCRL.admissionLimitBytes`) for data pools, 7/8 for metadata
  pools, the whole limit for the bootstrap pool. A transaction that only locks objects at the store
  (`TransactionDescription.locksOnlyIn`, looked at only once the lane is full) is admitted up to 13/16 and 15/16: an
  allocation tree insert locks the new objects, and the allocations that fill the lane wait for it. Marker batches are
  always a tier above what they finalize, so lower-tier load never blocks them (crash-recovery-log 6.1;
  cross-document-review 3, capacity). Object data arriving later for an admitted transaction is charged once per object,
  only below the lane's ceiling (`tryAdmit`); past it the prepare is dropped as `Full` and the client retransmits
  (crash-recovery-log 6.1, A1). Everything else (data-less prepares of known transactions, accepts, resolutions,
  finalizations, heartbeats, status requests) is handled. Bytes are released when the entry is deleted or a Tx is
  forgotten without one; a Tx waiting on an in-flight commit keeps its admission. A closing or replaced store moves its
  bytes into what the device retains for it (`Frontend.retainAdmissions`). Recovered transactions are counted without a
  check (`StoreAdmission.admitRecovered`, data included), and only then is what was retained for the store released
  (`recoverState`, A2: a swap, never a gap). Accepted gap: a retransmit past the mark while a store awaits its
  crl_save.log is dropped
- No save without a charge (A4): an abort whose CRL state was deleted at resolution (`Tx.stateDeleted`) stays in
  `transactions` until `TxFinalized` with no admission; it saves nothing more, answering a prepare or accept with a
  `TxResolved` of the abort, and adopts no late data. `Tx.saveState` requires it
- `Full` asks the CRL to grow: `admitPrepare` calls `crl.requestGrowth()` for both Full cases (a new transaction past the
  tier ceiling, late data past it, A1), never for `Admitted` or `Oversized`. `CrlAdmission`'s limit is an `AtomicLong`
  raised only upward (`raiseLimit`, from the CRL thread after a growth commit); `limitBytes`, `ceiling`, `tryAdmit`,
  `full` and `tryChargeLoaded` read the current value, so the retransmitted prepare meets the raised lane
- Oversized prepares (safety crash-recovery-log 10.20) are a backstop: clients reject a transaction over the
  per-store cap (`SizeLimits.MaxStoreTransactionBytes`, 32 MiB) at build time (`TransactionSizeLimitExceeded`), and
  every production CRL is sized to accept that (`CrlSizingDefaults.MinStreamBytes`), so only a client that bypasses
  the builder reaches it. `Frontend.admitPrepare` returns `PrepareAdmission` (`Admitted`, `Full`, `Oversized`) and
  `Store.receiveTransactionMessage` drops both non-admitted kinds the same way: no reply, no vote, no CRL write.
  `Oversized`: the transaction's counted bytes (for an admitted one, its bytes plus the uncounted data the prepare
  brings) exceed `min(crl.maxTransactionBytes, SizeLimits.MaxStoreTransactionBytes)` (`StoreAdmission`), so the cap
  holds at every store whatever its CRL takes. Nothing is charged; data arriving after a data-less prepare is dropped
  likewise, leaving the store as one that never received it (a commit elsewhere reaches it through missed-update
  repair; the data-less admission is released by the usual paths). Warned once per `OversizedLogPeriod` (10 s) per
  store, naming the transaction and its bytes. Checked after `Full`, so a full lane never serializes

#### Object cache (`cache/`)
- Each store's object cache is its own LRU, owned by its executor, under one host byte budget (`HostObjectCache`): an
  over-budget store evicts its own oldest entries down to the budget, or posts a shed to the store holding the host's
  oldest; a shed frees to `maxBytes / 32` below the budget. `Frontend` pins states held by transactions and
  in-flight commits; a failed backend commit stays pinned and served

#### Backends (`backend/`)
- A backend's commit completion must mean durable: the CRL deletes a committed transaction's record once the backend
  commit completes. RocksDB writes synced, FSIF completes once its batch's DSYNC write to the device journal returns. `MapBackend` is memory only and gives
  no durability (crash-recovery-log 3.4); it is for tests, and no opener constructs it
- A read reports `CorruptedObject` only on evidence of damage, since a recovered commit vote's load failure
  fail-stops the store (systemic-loss D7). RocksDB (`RocksDBBackend.read`): a Corruption status or an undecodable
  value reports at once. FSIF (`FsifBackend.assemble`): a CRC mismatch, no valid header, or a fail-stopped backend
  reports at once. In both, any other failure is retried after each of `RetryScheduler.ReadRetryDelays` (10 ms,
  100 ms, 1 s; FSIF's `FsifTuning.readRetryDelays`) on the host-wide `backend.SharedRetryScheduler` (also FSIF's
  ENOSPC timer), then reported; a closed database or closing FSIF backend is not retried. An FSIF compaction move's
  failed read (a rejected io task included) never fail-stops: the move is abandoned, its target slot released, and
  no move starts until the next of `FsifTuning.moveRetryDelays` has passed (`Compaction.abandonAfterReadFailure`;
  fsif/DESIGN.md 2.8). Tests inject read failures
  by overriding `getValue` (RocksDB) or with `SimulatedFsifFiles.failReads` (FSIF)
- Pluggable: RocksDB, in-memory Map, and FSIF (`backend/fsif`, a flat file of fixed-size segments located by a
  4-byte storePointer, with a checkpointed index; its journal records go to one preallocated FSIF journal per device,
  shared by the device's FSIF stores and written by one thread, so a device's commits share batches and their forces
  change no metadata; a close detaches (its index then needs nothing from the journal); design in
  `backend/fsif/DESIGN.md`). FSIF freezes
  writes on ENOSPC and keeps serving reads. A repair write never overwrites a different occupant of its slot: it
  fails with `backend.RepairSlotOccupied(objectId, occupant)`, which the repairer uses to drop a dead occupant
  (cross-document-review 2.4, repair and transactions). FSIF pools allocate through `FsifIndexAllocationStrategy`
  (`client/internal/allocation/CLAUDE.md`)
- Rebuild entry points (`Backend.rebuildWrite`/`rebuildFlush`) return Futures and never block their caller; no
  `Await` remains on any rebuild path (`RebuildingStoreIoSuite` scans for one). Each backend runs its rebuild calls
  one at a time in call order (`backend.RebuildSequence`), so a flush covers every write called before it. A write's
  Future completes once the write is issued as far as the old blocking call had gone (unforced: RocksDB's plain put,
  FSIF's segment write on `io` with its Mapping buffered); a flush's once everything before it is durable (RocksDB:
  memtable flush waited for; FSIF: data force, Mappings' appends, checkpoint, chained on serial). RocksDB runs both on
  `io.dataEc` without holding the `BufferedConsistentRocksDB` monitor (only `beginOperation`/`endOperation`, so a close
  waits for them). A bad pointer, oversized slice or out-of-space store fails the Future rather than throwing
- Opening is backend-neutral (`BackendOpener`; only `DefaultBackendOpener` names concrete backends): see
  `server/host/CLAUDE.md`
- Backend executors: every `BackendOpener.open`/`create` takes the device's `DeviceIo` and runs as a job on its
  management lane. An FSIF backend does its blocking I/O on that device's `dataEc` and drains its serial executor on
  its `serialEc` (threads `dev-<label>-io-N` / `-serial-N`), and its journal writes go to the device journal's thread
  (`dev-<label>-fjournal-0`), so a hung device stalls only its own stores; its
  `close()` closes the channels on the data pool. Compaction's truncate of free tail slots still runs inline on the
  serial executor (a device thread, so contained to its device; making it asynchronous would race the slot
  allocator). RocksDB's foreground work (reads, the write-batch commit, iteration, close) runs on the device's `dataEc`
  (`RocksDBBackend(path, storeId, io: DeviceIo)`; `BufferedConsistentRocksDB`'s `ec` is `io.dataEc`). RocksJava 8.11.3
  has no per-database or per-device background pool: every database uses `Env.getDefault()`, whose LOW (compaction)
  and HIGH (flush) pools are process-wide. So each database is opened with `setMaxBackgroundJobs(2)` (at most one
  flush and one compaction) and `RocksDBBackend.threadAllocation(openDbs)` sizes the pools to `(openDbs, openDbs)`,
  minimum 1 each, uncapped (there is no `maxBackgroundThreads` setting): a hung device's databases can hold only their
  own slots, so every other database always finds a free thread. The block cache and `WriteBufferManager` stay
  host-wide, so a hung database's unflushable memtables keep their share of write-buffer memory and other databases
  flush earlier: degraded, not hung. `FsifBackend.sharedIo`/`sharedSerial` are for tests only
- Creation is atomic for every backend (`StoreCreation`, systemic-loss-protection 4.1, row D5): `BackendOpener.create`
  builds the store, backend initialized and closed plus its config, in a scratch directory under `<device>/creating/`,
  forces the tree and renames it to the store's path: for a store, a fresh Live copy `<device>/live/<copy>`
  (`CopyLayout.freshLivePath`; `live/` made durably if absent), whose copy id the create's record takes before the
  create. Open never creates: FSIF throws `StoreLost` for a missing
  directory or blank files, RocksDB `RocksDBStateLost` when `CURRENT` is missing, so a store that lost its files is
  rebuilt, never served empty. Only a known absence is lost: those tests (and `NioFsifFiles.exists`/`size`, which
  FSIF recovery decides on) are `server.FileStat`'s, so a failed stat is an `IOException` the host's load retries. A new backend must keep both rules: create only in `init`, and treat an absent or empty
  store as lost
- `Reconcile` (exact repair install): `server/repair/CLAUDE.md`; `ReconcileResult.changed` is true only when the
  install was applied (every deferred, stale or no-op path reports false)
- Suspects (repair-process 5.6): `Frontend.onSuspect` is called on the executor for each object an abort vote found this
  copy possibly behind on (`server/transaction/CLAUDE.md`, Lifecycle). It must take constant time and not throw. The
  host's repair service then looks for an ErrorTree entry (`server/repair/CLAUDE.md`)
- `Frontend.askArrived` is called on the executor with every `TxStatusRequest` an expiry round sends, as a store in
  transfer answers only through the host its copy arrived on (`server/host/ArrivedStores`). It must take constant time
  and not throw. What `receiveStatusRequestWithoutTx` and `Tx.statusForExpiry` report, `ArrivedCopyState` must report too
- Parked repairs (repair-process 8.2): a reconcile whose `RepairSnapshot.awaitSettle` is set, finding its object
  unsettled (`settledForRepair`: a commit or repair write in flight or held, a committed transaction changing it
  waiting in lock order, `lockOrderWaiters`, or saving object data it adopted from a late client prepare,
  `adoptedDataSaves` (a `TxFinalized` meanwhile drops the Tx from `transactions` with its commit still to apply), a
  failed commit, a deletion, holding for recovery), waits in
  `parkedRepairs` (at most one per object, a newer one answers the older stale) instead of answering stale.
  `commitTurnFree` runs it before telling any waiting transaction, so at a settled moment before the next commit starts,
  `adoptedDataSaved` once the adopted data is durable and the commit has moved on, and `releaseHeldMessages` runs all
  of them when holding ends. It runs once, through `reconcileForRepair` with
  `awaitSettle` off. Past `Frontend.RepairSettleWait` (1 s, `expireParkedRepairs` on the store heartbeat) it answers
  stale. Fail-stop and close fail it
- Write holds (repair-process 8.4; `Frontend` "Write holds", `WriteHolds`; routed by `StoreRouter` to the store's
  executor, an unknown store saying nothing): `receiveOpenWriteHold` opens a hold on an object (idempotent per id,
  expiring `limitMillis` after the open, injectable `now`) and answers `WriteHoldOpened` with `inFlightWriters` (Txs
  holding locks on it, `Tx.locksObject`). `writeHeld(oid, txid)`, asked by `Tx.determineDisposition`, is true when a
  hold on the object neither admits the transaction nor, in any hold on it, exempts it; one emptiness test while no
  hold is open. Held Txs wait in `writeHoldWaiters` (no locks, no timer: `server/transaction/CLAUDE.md`), woken by any
  change to a hold on the object: `receiveAdmitWrites` (adds to the admitted set, registers a drain waiter),
  `receiveReleaseWriteHold`, `expireWriteHolds` (store heartbeat). `WritesDrained` is sent once per admit when no Tx
  holds locks on the object and no commit of it is pending (`hasPendingCommit`), checked at the admit, in
  `locksReleased` and at each backend completion of the object. A release or admit for an unknown id is a no-op. A
  released id stays in `endedWriteHolds` until its original expiry, so a resent open of it is answered but opens
  nothing (an open resent after an expiry, or a resend racing a release to a store that never saw the open, can still
  create one short hold, bounded by the limit). Memory only, never in the CRL. Close and fail-stop drop the holds and
  waiters without waking the held Txs (a closed store's Txs must not decide or save votes; writers' clients retransmit
  to the next instance). Drained is only "no lock, no pending commit here now": an admitted writer whose prepare
  arrives after the reply locks normally, and the proof may collide (the attempt falls back)
- Read bound (device-io-isolation design section 6): the device counts its outstanding backend reads
  (`DeviceIo.beginRead`/`endRead`, across all its stores). `Backend.readsOverBound` (default false, readable from any
  thread; FSIF and RocksDB delegate to their `DeviceIo`) is checked only where a client read enters,
  `readObjectForNetwork`, before any state exists (no pending read, no parked read, no answer): over the bound the read
  is dropped and the client reads the other stores. This also drops a read that would be served from the cache, which
  keeps the entry check simple. Internal reads (`TransactionRead`, `SnapshotRead`, `ReconcileRead`, rebuild source
  reads) and writes are never dropped or counted. Logged once per transition into and out of the state per store
  (`dropForReadBound`). Counting: FSIF counts each disk read task from `io.execute` until the task has run (a rejected
  task is ended at once; a retry is a new task), RocksDB counts each `getValue` attempt until its Future completes. Every
  outcome ends the count; the Future always completes (a closed database fails it with `DBClosed`), and FSIF's close
  waits for reads in flight. Limit: `--device-read-bound` (default 4096), threads `--device-io-threads` (default 4, `DeviceIo.defaultDataThreads`: measured with the FSIF device journal, docs/host-threading-measurement.md "FSIF device journal")
- Parked reads (client 1-RTT commit design section 5): a client read whose `Read.awaitCommit` names a transaction
  holding a write lock on the object's in-memory state (`lockedWriteTransactions`) is parked (`parkRead`, keyed by
  object and `readUUID`: a resent read replaces its entry) instead of answered: the client knows that transaction
  committed, or (a settled read, `client/internal/CLAUDE.md`) waits for it to resolve either way, and the reply would
  only show its lock again. Every `Tx.unlock` calls `answerParkedReads(objects)`, which
  answers each parked read on them none of whose named transactions still holds a lock there; so commit, abort,
  expiry discard (`Tx.expire`) and forget all release them. `doCommit` drops its locks before applying, but calls
  `answerParkedReads` only after `issueCommits` applied the update in memory, so the answer shows it. Past
  `Frontend.ParkedReadWait` (1 s; a test seam, `parkedReadWait`; `expireParkedReads` on the store heartbeat) a parked read is answered with the
  state as it is then; one whose named transactions still hold their locks and that has waited `slowOps.threshold`
  since it first parked (a resend keeps `ParkedRead.parkedAt`; across expiries `slowParkedReads`, bounded, written on
  expiry only) is logged once per read UUID at warn with each holder's age and state (`reportExpiredParkedReads`,
  capped per heartbeat by a `SlowOpReport`; format: `docs/diagnosing-slow-operations.md`). At
  `Frontend.MaxParkedReads` (1024) parked a read is answered at once (a settled
  reader then backs off before re-reading, `client/internal/CLAUDE.md`). A read reaching the
  backend is never parked (an uncached object holds no locks). Fail-stop and close drop parked reads unanswered; the
  client retransmits. Safety is unaffected: a parked read only delays its own answer
- Parked allocation reads: a client read that misses in the backend while `allocationPending` holds is parked too
  (`parkAllocationRead`, `ParkedRead.allocation`; `NetworkRead` carries the pointer for it), with no `awaitCommit`: the
  store knows its own unapplied commit vote. `answerParkedReads` answers it once no held Tx has the allocation
  pending (the allocating Tx's unlock: after `doCommit` applied it in memory, so the state is served, or on abort or
  discard, so `ObjectNotFound`). At `parkedReadWait` it is answered `AllocationPending` if still pending, which the
  client re-reads at once; at `MaxParkedReads` it is answered `AllocationPending` at once
- `deleteObjectForRepair` refuses (`Frontend.RepairDeleteDeferred`) while the store holds for recovered transactions or
  the object has a pending backend read, a commit, repair write or deletion in flight, or a transaction referencing it
  (repair-process 9.2); while its backend removal is outstanding the object counts in `deleting`, so reads, snapshots
  and transactions get `ObjectNotFound`

# Stability report: 3-host cluster under mixed load

Date: 2026-12-12. Branch: `stability-hunt` (from `main` at 0d04c583).

## Summary

A 3-host cluster on one machine (QUIC over loopback, NVMe, bootstrap and load pools both Replication(3,2)) was driven
by a new load tool with a mix of reads, snapshots, transactions, allocations and deletes. Nine problems were found.
Six were fixed:
* a rebalance deadlock that wedged the cluster;
* 2 s read stalls;
* two ways a store silently fell permanently behind on objects written in quick succession;
* repair that could not heal those objects while writes continued;
* a name lookup that missed a just-created pool;
* new pools whose stores were never created on some hosts (up to an hour's wait).

Three are documented but not fixed. Finding 7 has since been fixed on branch `hot-object-rebuilds` (one check
left, see Finding 7).

Full default mix, 32 workers, 120 s:

| op | ok/s before | ok/s after | p99 before (ms) | p99 after (ms) | max before (ms) | max after (ms) |
|---|---|---|---|---|---|---|
| overwrite | 386 | 512 | 53.2 | 31.2 | 200 | 128 |
| kv-update | 383 | 509 | 61.2 | 32.2 | 236 | 147 |
| multi | 253 | 341 | 69.3 | 34.7 | 239 | 134 |
| read-data | 637 | 843 | 34.0 | 20.6 | 232 | 98 |
| read-kv | 507 | 676 | 37.4 | 21.5 | 234 | 106 |
| snapshot | 128 | 170 | 158.9 | 92.0 | 779 | 422 |

"Before" here already includes the read-stall fix (Finding 2); without it, reads topped out at about 2,050 ms.
Server side, same comparison: stores logged over 1,300 `SLOW TX` lines per host per run (every one a 2 s finalization
wait) and 72,000 failed commit applies (stale stores). Afterwards: 0 `SLOW TX` and 43 failed applies (all Finding 8).
Every run: 0 hung, 0 failed, 0 stale reads (a worker reading its own object older than its last commit).

## The tool

* `src/main/scala/io/github/aspen_ddp/aspen/loadtest/LoadTest.scala`: `aspen-load-test run <client-config>` with
  `--pool`, `--duration`, `--concurrency`, `--hot-objects`, `--data-size`, `--slow-ms`, `--hang-seconds`,
  `--report-seconds` and `--mix op=weight,...`. The ops:
  * `read-data`, `read-kv`: reads.
  * `overwrite`, `kv-update`: writes to the worker's own objects.
  * `multi`: both of the worker's objects in one transaction.
  * `alloc-delete`: allocate then delete.
  * `hot`: contended writes to shared objects.
  * `snapshot`: `readSnapshot`.

  Each worker owns its objects, so a read older than its own last commit is reported as `LOADTEST STALE-READ`. The
  tool also logs `LOADTEST SLOW`, `HUNG`, `FAILED` and the first 20 `ABORT`s, prints a latency table every interval
  and at the end, and exits 2 if anything hung, 3 if anything failed.
* `scripts/stability/cluster.sh up|load|report|down|restart|start|all`:
  * `up` bootstraps host-a, adds host-b and host-c, rebalances the bootstrap pool until it spans three hosts, and
    creates `load-pool`.
  * `report` groups the warnings, slow lines and errors in the logs.
  * `all` does down, wipe, up, load, report.
  * The cluster lives in `$STABILITY_DIR` (default `/tmp/aspen-stability`).

## Findings

### 1. Rebalance deadlock wedged the whole cluster (fixed)

**Symptom.** Right after `cluster.sh up`, every read of the Radicle hung for good: `SLOW READ ... Radicle ... no
reply: 1`, repeated forever. Nothing could make progress.

**Cause.**
1. Rebalance moved bootstrap store 1:0 to host-b, then 150 ms later moved 1:1 to host-c.
2. A transferred store always misses at least its own pool repoint write, and 1:0 had also missed others while in
   transit.
3. Host-c received 1:1 into `arrived/` but could not bring it live, because its repoint transaction needs
   bootstrap-pool objects.
4. Stores 0 and 2 disagreed on keys of the Radicle and pool-state objects, and only store 1, still in transit, could
   break the tie.

`TransferSafety` counted store 0 as healthy although it was still catching up.

**Fix.** A catching-up gate in `TransferStarter.start`, the single entry point for rebalance, migration and the CLI:
* A transfer is admitted only if `TransferSafety.isSafe` holds with every other store of the pool that is catching
  up counted offline.
* A store counts as catching up if its pool's new `rp<index>` repoint key is younger than 30 s
  (`TransferSafety.SettleAfterPoolChange`), or if it has ErrorTree or UnackedCommits entries.
* `DeviceMetadata` writes the key in the repoint transaction.
* An unknown answer (timed out) means `Rejected`, and the callers poll again.
* The floor is checked first without the catching-up stores, so a transfer it already rules out costs no tree
  reads. The first version read two trees per store on every attempt. That slowed a polling migration task to about
  12 s per pass under full-suite load, and ParallelMigratePoolToSetSuite once timed out on it.

**Result.** The bootstrap pool now spreads over three hosts in about 2 minutes, with no wedge.

**Tests.** Three new TransferStarterSuite cases: rejected after a recent repoint, rejected with repair entries, and
a store that is itself catching up may still move.

### 2. Reads stalled about 2 s while commits were in flight (fixed)

**Symptom.** Under load, read-data and read-kv latencies maxed out at about 2,050 ms.

**Cause.** All three stores answered within milliseconds, but at different revisions, mid-commit. Often no reply held
a lock this client knew had committed, so nothing triggered a re-read. The read sat idle until the full resend
(`initialReadDelay`, 2 s).

**Fix.** `BaseReadDriver.rereadIfStalled`:
* It acts when a threshold of the stores' replies has reached the object reader and the object still cannot be
  restored.
* It re-reads those stores, each naming its last reply's locks in `awaitCommit`, so the store parks the read until
  those locks release.
* The backoff starts at 10 ms and doubles up to 500 ms. Only one re-read is scheduled at a time, and none is sent
  once the read is done.
* Settled reads use it too.
* The `SLOW READ` completion line now counts `Re-reads of disagreeing replies`.

**Result.** Read max fell to about 100–230 ms. Snapshots fell to a 187 ms max in a snapshot-heavy mix.

**Tests.** BaseReadDriverSuite: re-read after a delay naming locks, backoff and cap, the threshold of fresh replies,
replies withheld for other re-reads not counting, and nothing sent after completion.

A first version counted replies that were themselves being re-read for known-committed locks. That broke
FastCommitIntegrationSuite's "without spinning" test, and was corrected to count only replies handed to the reader.

### 3. A store fell permanently behind on an object after any slow vote (fixed, two causes)

**Symptom.**
* Thousands of `cannot apply the committed update ... RevisionMismatch` per object.
* Over 1,300 store-side `SLOW TX` lines per host, every one with ~2 s in "forgotten" (finalization).
* Constant missed-update marking, and about 65 repairs a second per load-pool store.

The client side looked fine, since 2 of 3 stores suffice. But the affected objects lived on only 2 stores: the
write-threshold margin was lost to plain asynchrony.

A single worker writes its objects back to back, and the client commits from the votes of the two fastest stores
(1-RTT commit). The third store often decides neither vote in time. A temporary diagnostic (since removed) logged
every revision-mismatch abort with the predecessor's state at that store. It found two ways the slow store falls one
revision behind, after which every later write of that object fails there in the same way:

* **a. Outcomes overtaking each other.** Transactions N and N+1 have different leaders, so N+1's outcome can reach
  the slow store before N's. N+1 holds no lock there, so it applies at once, fails its re-check, and is skipped.
  * Fix: `Tx.unappliedPredecessors`. A committed transaction holding no locks waits in `awaitLockOrder` for each
    held, unapplied transaction whose revision it requires.
  * It waits through `awaitLocksReleased` only, so no vote waits for it.
  * Sound: N+1 committing proves N committed. The wait ends when N releases its objects.
  * It is never taken once N+1 is queued for its turn behind an in-flight commit. N's own commit would then queue
    behind N+1 and each would wait for the other. Review caught this, and a test proves the deadlock without the
    guard.
* **b. Next prepare before the previous transaction applied.** N+1's prepare can arrive while N is held but not
  applied, and N holds no lock: N decided no vote yet, or voted abort unchecked (`OutcomeKnown`). N+1 then voted
  abort on `RevisionMismatch`.
  * Fix: such a mismatch joins `awaitableHolders`, waiting at most `Tx.CollisionWait` (500 ms), like the existing
    wait for a lock holder.

**Result.** In an overwrite-only run, newly stale (store, object) pairs went from 19–21 to 0. Throughput rose from
1,940 to 2,580 ops/s, and p90 roughly halved. Under the full mix, failed applies fell from 72,000 to 43 and store
`SLOW TX` lines to 0. `multi` aborts fell from 3.7% to 0. Finding 4 below didn't explain them, but they went
away with the stale stores. The likely mechanism is a stale store's abort vote plus one more abort, enough to abort a
two-object transaction.

**Tests.** Five FrontendSuite cases:
* a vote waits for an undecided predecessor, then commits;
* that wait times out to an abort;
* a revision this store holds no transaction for aborts at once;
* a committed transaction resolved before its predecessor applies after it;
* a queued successor does not wait for a later-arriving predecessor.

Each of the first, fourth and fifth was checked to fail without its fix.

A first guess, message reordering across QUIC streams (prepares over 1 KiB use a pool of 4 streams), was ruled out:
small and large payloads diverged equally.

### 4. Repair could not heal a stale store while the object kept being written (fixed)

**Symptom.** With load running, every repair scan of the load pool hit its 90 s deadline (`ScanTimedOut`). A stuck
object was first repaired 30 s after the load stopped.

**Cause.** The scan defers an ErrorTree entry while the store may still join the entry's transaction (start above
the forget floor, about 22 s back), because a replay could apply that transaction after the reconcile and the entry
would be deleted under it (repair-process 5.4). But every new mark moves the entry's `missedTimestamp` to the newest
miss. So an object written more often than every 22 s keeps its entry joinable for as long as the writes continue.
Meanwhile the stale store votes abort on every write and gets marked again. Each such write also adds a mark, a
2 s finalization wait and a repair entry, which is what flooded the scans.

**Fix.** Only the entry's delete has to wait. While the store may still join, the scan now reconciles the listed
object and keeps the entry. Reconciling is safe at any time: the bootstrap sweep has no such gate. An object the
AllocationTree does not list still waits whole, since its handling may delete the store's copy. Once the store has
caught up, marks stop, and a later pass deletes the entry. UnackedCommits entries are unchanged; they are
per-transaction and age out on their own.

**Docs and tests.** `docs/safety/repair-process.md` 5.4 and the repair guide are updated. The StoreRepairerSuite case
now checks that the object is reconciled while the entry is kept.

With Finding 3 fixed this rarely triggers under the load test. It still matters whenever a store falls behind for
another reason: a restart, lost messages, or a burst of collisions.

### 5. `create-pool` followed at once by a lookup could miss the new pool (fixed)

**Symptom.** In `cluster.sh all`, `create-pool` printed "New Pool Created". The `show-pool` right after it said
"pool 'load-pool' not found", and the load test died with `NoSuchElementException`. The name appeared a few seconds
later.

**Cause.** The documented limit of ordinary reads. `create-pool` learned its commit from the votes and exited. The
leader took over 1 s to resolve: a `SLOW TX ... waiting for the leader` line, likely because a just-transferred
bootstrap store refuses transactions for 10 s after arriving. Until then the voters answered with the old registry
node and the transaction's lock, so a second process, not knowing the commit, read the old node.

**Fix.** `Registry.get` confirms a miss with a settled read, through `KVObjectRootManager.readWith`. A hit costs
nothing more.

**Tests.** A FastCommitIntegrationSuite case registers a name with its Accepts dropped, then looks it up, which
fails without the fix.

### 6. A new pool's stores were not created on some hosts for up to an hour (fixed)

**Symptom.** In the final `cluster.sh all` run, `create-pool` succeeded, but the load test's first transaction on
`load-pool` waited 22 s "for more votes" and ended `TransactionOutcomeUnknown`. Stores 1 and 2 never replied. Hosts
b and c never created them, even two minutes later. Host a created store 0 at once.

**Cause.** The same pattern as Finding 5, on the host side.
* A host creates a new pool's store when a device check finds an Initializing entry.
* Device checks run every `CheckStorageDevicesPeriod`, one hour. Prompt creation relies on the `CheckStorageDevice`
  nudges `createNewPool` sends after its commit.
* `create-pool` learned its commit from the votes, sent the nudges and exited. The nudges left the process (no
  "Could not confirm" warning). Hosts b and c read their device state with an ordinary read before any store had
  applied the transaction. They saw the old state, created nothing, and had no reason to check again for an hour.

**Fix.** The host's device-state lookup (`ClientDeviceMetadata.lookupStorageDeviceState`) reads through the settled
reader (new `AspenClient.getStorageDeviceState(id, reader)`). A nudge is sent only after its change committed, so a
settled read begun when the nudge arrives reflects the change. Device checks are rare (nudges, rechecks, the hourly
poll), so the cost of waiting out lock holders doesn't matter.

**Tests.** A FastCommitIntegrationSuite case commits a device-state change with its Accepts dropped. It shows that an
ordinary read returns the old state, and that the settled read waits, then returns the new state.

### 7. A store that missed a hot object stays behind on it while writes continue (fixed, one check left)

**Symptom.** In the final `cluster.sh all` run (after Finding 6's fix), the load itself was clean: 0 hung, failed or
stale, exit 0. The stores, though, logged 24,797 "cannot apply the committed update" lines and 4,409 store `SLOW TX`
lines (2 s finalization waits), against 43 and 0 in the earlier post-fix run. Almost all came from two stores:
* `…05:1` (a metadata pool, on host c): 17,239 failed applies, all on one object, `MissingObject` with no copy on
  the store.
* Bootstrap store `…01:2` (host a): about 6,800, `RevisionMismatch` on two hot tree nodes.

Both rates tracked the load and stopped when it stopped. Once the writes stopped, the next repair scan repaired
everything (13:52:17: 336 repaired, 0 deferred).

**Cause.** Rebalancing was still moving stores when the load began: `…05:1` arrived on host c at 13:49:01, and
`create-pool` ran at 13:49:08.
* A just-arrived store mutes transactions started within its 10 s arrival margin (forget floor). So it missed the
  allocation of a load-pool metadata node, the object above, which every alloc-delete then wrote (about 140/s).
* Each write committed with the other two stores. The behind store voted abort, failed its apply and was marked.
  Each finalizer waited `errorTimeout` for it, hence the `SLOW TX` lines.
* Repair found the entry on every scan, but each pass deferred it. At that write rate a read nearly always reports
  the object locked by an in-flight writer, and locked parts are deferred. The proof that breaks lock deferrals runs
  only after `proofAfterDeferrals` (10) deferred passes, about 5 minutes at the 30 s scan interval. That is longer
  than the 2-minute load.

**Impact.** No data is lost. The object is on the two other stores, which meet the write threshold. But the pool has
no failure margin on that object for as long as the writes continue: losing one more store would block writes to it.
That is margin loss from asynchrony alone (a transfer overlapping a pool creation).

**Status.** Fixed on branch `hot-object-rebuilds`
(design: `docs/superpowers/specs/2026-12-12-hot-object-repair-write-hold-design.md`; safety:
`docs/safety/repair-process.md` 8.4). A repair pass whose read of an object is deferred by a lock now escalates in the
same pass to a write hold. The object's stores withhold the votes of new writers for at most 2 s and let the writers
already in flight drain; the repair then reads again and commits its proof uncontested. The hold only delays votes,
never changes one, and takes no locks.

Rerun (`cluster.sh all --duration 120`, 2026-12-12 17:20-17:22): load clean (hung=0, failed=0, stale-reads=0). The
same shape recurred: store `…05:1` missed a load-pool metadata object (`MissingObject`). It logged 2,842 failed
applies, all in the 26 s between the load's start and that store's first repair scan (17:21:07), which repaired the
object while the load went on writing it for another 94 s; no failure after that. Total failed applies: 3,040 (was
24,797), the rest small counts on bootstrap stores, mostly during setup before the load. Store `SLOW TX` lines:
about 1,500 (was 4,409), none of them `errorTimeout` finalization waits for a behind store. The held path ran once
(store `…05:2`, the same object, "held proof attempt completed"); `…05:1`'s first pass happened to read the object
unlocked. What remains is the scan floor: a store is behind until its first scan (up to 30 s), a stated non-goal.

Bootstrap store `…01:2` logged `RevisionMismatch` on two hot tree nodes in the same run. Whether they were the
bootstrap pool's own tree nodes was not established; either way they are covered now: the bootstrap tree sweep also
escalates a lock-deferred node to a held proof (repair-process 10.1;
`docs/superpowers/specs/2026-12-12-bootstrap-sweep-write-hold-design.md`), and metadata pools' tree nodes are
tracked, so the scan and its holds repair them.

### 8. Deleting a just-allocated object collides with its allocation finalizer (not fixed)

**Symptom.** About 1 in 60 alloc-delete deletes aborts with `TransactionCollision`. Finalizers that run after the
delete fail with `MissingObject`, logged as "cannot apply ... MissingObject".

**Cause.** `AllocationFinalizationAction` takes a `SharedRevisionLock` on the new object while inserting it into the
AllocationTree.

**Status.** Retries succeed and nothing is lost. A fix would change the finalizer's requirements (for example
tolerating a missing object), and the safety arguments behind them belong in their own design pass.

### 9. Other observations (not fixed)

* **The first transaction after a host start can take about 22 s.** A freshly loaded store refuses transactions that
  started before its load plus `MaxStartLead` (forget floor), so on a just-started single host the first ones end
  `TransactionOutcomeUnknown` at about 22 s and are retried. `add-host` took about 25 s this way. This is a
  documented, accepted cost (`server/store/CLAUDE.md`, Forget floor).
* **The UDP buffer limit is below QUIC's request.** `net.core.rmem_max` and `wmem_max` are below the 16 MiB QUIC
  asks for, as logged at startup. This is an environment setting.
* **A QUIC test flake: Netty buffer leak.** In one of the final full runs, QuicNetRoutingSuite and
  QuicConnectionSuite reported "no buffer leaks" failures. A `ByteBuf` was left in a QUIC stream's
  `PendingWriteQueue` (Netty's leak detector is JVM-wide, so the leaking test may be another). This branch doesn't
  touch the QUIC plugin, and the next two full runs passed. It needs its own hunt, since flaky tests are not allowed.
* **Store `SLOW TX` lines include finalization time.** A store reports `SLOW TX` with the 2 s "forgotten" phase
  whenever a finalizer waits `errorTimeout` for a straggler. After Finding 3 there are none under this load, but a
  real straggler would still produce one per transaction. These lines are capped per heartbeat.

## Verification

* `sbt test` on the final code: 5,080 tests. Two of three runs passed; the other failed only the QUIC leak checks
  (Finding 9). Earlier states of the branch passed three runs in a row.
* `sbt publishLocal`, then the amoebafs suite (427 tests) and the amoeba-disk suite (592 tests): all pass.
* Cluster: the 120 s default-mix runs above, and `cluster.sh all` end to end. The first final run hung at setup (Finding 6). After that fix it ran clean:
  exit 0; 0 hung, failed or stale; overwrite 441/s (p99 42 ms), read-data 735/s (p99 26 ms), snapshot 148/s (p99
  116 ms). Throughput was lower than the table above because of Finding 7's stale stores.

## Changes (branch `stability-hunt`)

* New: `loadtest/LoadTest.scala`, `scripts/stability/cluster.sh`.
* Finding 1: `common/rebalancing/TransferSafety.scala`, `TransferStarter.scala`, `common/metadata/StoragePoolState.scala`
  (`getStoreRepointKey`), `server/host/DeviceMetadata.scala`, `cmdline/Main.scala` (rejection message).
* Finding 2: `client/internal/read/BaseReadDriver.scala`.
* Finding 3: `server/transaction/Tx.scala`, `server/store/Frontend.scala` (`holdsUnapplied`).
* Finding 4: `server/repair/StoreRepairer.scala`.
* Finding 5: `client/registries/Registry.scala`.
* Finding 6: `server/host/DeviceMetadata.scala` (`lookupStorageDeviceState`), `client/AspenClient.scala`
  (`getStorageDeviceState(id, reader)`).
* Docs: the module guides for client, client/internal, common/metadata, server/store, server/transaction and
  server/repair; `docs/safety/repair-process.md`; `docs/diagnosing-slow-operations.md`.

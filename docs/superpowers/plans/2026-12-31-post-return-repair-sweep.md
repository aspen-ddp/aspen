# A Repair Sweep Before the Next Store Transfer: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A pool under steady writes can be moved: a store leaves once the pool's other stores have each completed a
requested repair sweep, not once their missed-update trees are empty.

**Architecture:** `TransferStarter` asks the host of each other store whether it is swept. That host's `RepairService`
answers from memory at once, and if the answer is no it schedules a sweep to begin 30 s later. `StoreRepairer` runs the
sweep in parts, tracking which entries it found are not yet repaired. The task asks again every 5 s.

**Tech Stack:** Scala 3, ScalaPB (`codec.proto`), Netty QUIC, ScalaTest on `IntegrationTestSuite`/`TestNetwork`.

**Spec:** `docs/superpowers/specs/2026-12-31-post-return-repair-sweep-design.md`

## Global Constraints

- Work and commit on aspen's local `main`. Nothing is pushed. Every commit builds and passes its tests.
- A deciding sweep begins at least 30 s (`TransferSafety.SettleAfterPoolChange`) after its request. A completed one
  counts for 60 s. No answer within 5 s is a no. Tasks ask again every 5 s. `transfer-store` waits up to 2 minutes.
- At most 1024 unrepaired entries are remembered. What a sweep waits for is logged at warn once a minute.
- Requests and sweeps live in memory only. Nothing is persisted.
- The safety floor, `isBelowFloor` after a start, and the pacing of periodic scans do not change.
- The bootstrap pool also keeps today's check: no repoint within 30 s, no ErrorTree or UnackedCommits entries.
- Nothing blocks a host's control thread. The new messages are not for applications.
- Tests wait on events or injected clocks, never on fixed sleeps. A full `sbt test` gets 100 seconds.
- Paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/`; tests are in the same package under `src/test`.

## Review Focus

- An object missed during the absence and missed again since: its entry carries only the newer time, and must still be
  repaired before a yes. Task 2.
- A store reloaded between a request and its sweep, or between a sweep and the next ask: the answer is no. Task 3.
- The asker runs on the same host as a store it asks about: the reply arrives. Task 1.
- An object that stays locked: the answer stays no, other pools' sweeps still run, and the log names it. Task 3.
- A 9-wide pool with write threshold 5 and one silent host: transfers that the floor allows still start. Task 4.

---

### Task 1: Ask a host whether a store is swept

**Files:**
- Modify `src/main/protobuf/codec.proto`, `common/network/{Message,Codec,MessageHandler}.scala`,
  `common/network/implementations/quic/{QuicMessageCodec,QuicNet}.scala`, `server/network/Messenger.scala`,
  `client/AspenClient.scala`, `client/internal/BaseAspenClient.scala`, `cmdline/ClientSession.scala`,
  `server/Host.scala`, `common/network/CLAUDE.md`.
- Test `QuicMessageCodecSuite`, `QuicNetRoutingSuite`, new `client/internal/StoreSweptQuerySuite.scala`.

**Produces:**
- `StoreSweptQuery(toHost: HostId, fromClient: ClientId, queryId: UUID, storeId: StoreId) extends HostMessage` (field 47)
- `StoreSweptReply(toClient: ClientId, fromHost: HostId, queryId: UUID, storeId: StoreId, swept: Boolean) extends HostResponse` (field 48)
- `MessageHandler.onHostResponseReceived(msg: HostResponse): Unit = ()`; `NetworkBridge` passes it to
  `AspenClient.receiveHostResponse(msg: HostResponse): Unit` (`private[aspen]`)
- `server.network.Messenger.sendHostResponse(msg: HostResponse): Unit = ()`, implemented by `QuicNet`
- `private[aspen] def isStoreSwept(hostId: HostId, storeId: StoreId): Future[Boolean]` on `AspenClient`; never fails;
  `BaseAspenClient.StoreSweptTimeout: FiniteDuration = 5.seconds`

`QuicNet.deliver` records the sender's route for a `StoreSweptQuery`, as it does for a `ClientRequest`. Until Task 3 the
host answers every query with `swept = false`.

- [ ] Write failing codec tests: both messages round-trip, the reply with `swept` true and false.
- [ ] Write failing routing tests in `QuicNetRoutingSuite`: a reply reaches a plain client that has sent the host only this
  query; it also reaches a host's own client that queried its own host.
- [ ] Write failing client tests with a recording `Messenger` and a manual `BackgroundTaskManager`:
  - The future completes with the reply's `swept` value; a reply with an unknown `queryId` is ignored.
  - It completes with false when the 5 s timer fires, and when the send throws. The query is then forgotten.
- [ ] Run `sbt 'testOnly *QuicMessageCodecSuite *QuicNetRoutingSuite *StoreSweptQuerySuite'`. Expected: does not compile.
- [ ] Implement. Pending queries are a `ConcurrentHashMap[UUID, Promise[Boolean]]`, beside `allocationQueries`.
- [ ] Run the same command. Expected: all pass.
- [ ] Commit: `Repair: a client can ask a host whether a store is swept`.

### Task 2: A sweep that knows what it has not repaired

**Files:**
- Create `server/repair/SweepProgress.scala`.
- Modify `server/repair/StoreRepairer.scala`, `server/repair/CLAUDE.md`.
- Test new `SweepProgressSuite`, `StoreRepairerSuite`.

**Produces:**
- `enum EntryVerdict { case Repaired, TooYoung, Unrepaired }`
- `enum RepairTree { case Error, Unacked }`
- `final class SweepProgress(maxUnrepaired: Int = 1024)`, thread-safe, with its own two `Lap`s:
  - `record(tree: RepairTree, key: Key, verdict: EntryVerdict): Unit`
  - `finished(tree: RepairTree): Unit` and `isFinished(tree: RepairTree): Boolean`
  - `unrepaired: Set[(RepairTree, Key)]` and `complete: Boolean`
- `StoreRepairer.sweepPart(storeId: StoreId, policy: RepairPolicy, deferral: DeferralState, state: StoreRepairState, progress: SweepProgress, control: ScanControl): Future[Boolean]`,
  true once `progress.complete`

Rules:
- `complete` means both walks are finished and `unrepaired` is empty. Past `maxUnrepaired`, keys are no longer added and
  the progress is marked overflowed. An overflowed progress whose walks have both finished resets itself to the start.
- `sweepPart` shares the walk and entry repair code of `scan`, but uses the progress's laps, skips a finished walk, and
  does not call `DeferralState.endLap`. Once both walks are finished it looks up each unrepaired key: a missing entry is
  `Repaired`, any other is repaired again.
- Verdicts. ErrorTree: `Repaired` when the object's repair completed, whether or not the entry was deleted; `TooYoung`
  when the AllocationTree does not list the object and the entry is still joinable or younger than
  `minErrorEntryAgeForDeletion`; else `Unrepaired`, including an object claimed by another repair. UnackedCommits:
  `TooYoung` when `mayJoinTransaction`; `Unrepaired` when `holdsTransaction`, already under way, or not every object
  completed; else `Repaired`. An entry whose repair fails is `Unrepaired`.

- [ ] Write failing `SweepProgressSuite` tests: completes only after both walks and all retries; a later `Repaired`
  removes a key; `TooYoung` never holds it up; the 1025th unrepaired entry makes it start over instead of complete.
- [ ] Write failing `StoreRepairerSuite` tests, using its existing seams for locks and joinable transactions:
  - A stale object whose entry carries only a newer, still joinable miss is brought up to date, its entry stays, and the
    part returns true.
  - A locked object (write holds disabled) gives false. Once it is unlocked the next part gives true without
    revisiting the other entries.
  - An entry added below the walk's position after it passed does not hold it up.
  - A joinable UnackedCommits entry does not hold it up. One the store holds live does.
  - An ErrorTree entry for an unlisted, fresh object does not hold it up.
  - A part cancelled midway and followed by another covers every entry once.
  - An ordinary `scan` run between two parts leaves both the sweep's position and its own laps right.
- [ ] Run `sbt 'testOnly *SweepProgressSuite *StoreRepairerSuite'`. Expected: does not compile.
- [ ] Implement, then run it again. Expected: all pass, existing `StoreRepairerSuite` tests unchanged.
- [ ] Commit: `Repair: a sweep that ends once every entry it found is repaired`.

### Task 3: The host sweeps on request

**Files:**
- Modify `server/repair/{RepairService,RepairTarget}.scala`, `server/Host.scala`, `server/host/StoreRouter.scala`,
  `server/store/Frontend.scala`, `server/repair/CLAUDE.md`, `docs/safety/repair-process.md`.
- Test `RepairServiceSuite`, `HostRepairTargetSuite`, new `server/repair/RequestedSweepSuite.scala`.

**Consumes:** `StoreSweptQuery`, `StoreSweptReply`, `sendHostResponse` (Task 1); `sweepPart`, `SweepProgress` (Task 2).

**Produces:**
- `RepairService.isSwept(storeId: StoreId): Boolean`, callable from any thread, never blocks
- `RepairService.SweptFor: FiniteDuration = 60.seconds`
- `RepairTarget.loadedInstance(storeId: StoreId): Option[AnyRef]`: the loaded store object, a new one with every load;
  the trait's default is one constant object, for test targets
- `RepairTarget.awaitsGrowthScan(storeId: StoreId): Boolean = false`: a rebuilt store whose inherited-growth scan has not
  answered yet, from a `@volatile` field of its `Frontend`
- `protected def sweepPart(storeId, policy, progress, control): Future[Boolean]`, overridable as `scanStore` is

Behaviour:
- The service keeps, per store, the request being served and the last completed sweep, each with the `loadedInstance` it
  belongs to. `isSwept` compares by reference and drops what belongs to another instance.
- A new request runs an ordinary scan now, unless one is under way, and schedules the sweep 30 s later with
  `backgroundTasks.schedule`.
- The sweep starts once no scan of the store is running and `awaitsGrowthScan` is false, asked again every 5 s. It takes a
  permit from a new `RepairPermits(() => limits.maxConcurrentStoreScans)`, one part at a time, so a stuck sweep
  does not hold it between parts. Each part gets `ScanDeadline`.
- The next part follows at once after one cut off by its deadline, after 1 s when only retries are left, and after 5 s when
  the part failed.
- For the bootstrap pool, a sweep is complete only after a `sweepBootstrapTrees` run, begun after those 30 s, with
  `incomplete == 0` and `walkComplete`.
- A periodic scan or bootstrap sweep due while a requested sweep is running is skipped and stays due.
- The request is dropped when the store is reloaded, not repairable, or not owned here.

- [ ] Write failing `RequestedSweepSuite` tests, with the injected clock, a manual task manager and a stubbed `sweepPart`:
  - The first ask is false and scans at once. No sweep part starts at 29.9 s; one does at 30 s. After it, true.
  - True until 60 s after completion, then false, and a new request begins.
  - Three asks during one request cause one sweep.
  - A new `loadedInstance` before the sweep, during it, and after it each give false and begin a new request.
  - A store that is not repairable gives false and schedules nothing.
  - A part that returns false is followed by another after 1 s, with the same progress. After a minute, one warning
    names an unrepaired entry.
  - A store whose sweep never completes does not keep another store's from completing, with a limit of one.
  - A due periodic scan does not run beside a part, and runs after it.
  - `awaitsGrowthScan` holds back the start.
  - A bootstrap store stays unswept while its tree sweep reports an incomplete node.
- [ ] Write failing `HostRepairTargetSuite` tests: `loadedInstance` changes when a store is reloaded, and is None for a store
  not loaded; a query to a host is answered with a reply carrying the same `queryId`.
- [ ] Run `sbt 'testOnly *RequestedSweepSuite *HostRepairTargetSuite *RepairServiceSuite'`. Expected: does not compile.
- [ ] Implement. `Host` answers `StoreSweptQuery` with `StoreSweptReply(m.fromClient, hostId, m.queryId, m.storeId, repairService.isSwept(m.storeId))`.
- [ ] Run it again. Expected: all pass.
- [ ] Add to `repair-process.md` section 4 what a completed requested sweep proves: every update missed before the
  request and marked within 30 s of it is repaired; why the two too-young kinds cannot stand for an older miss; and
  the limits: marks that could not be written in time, and ordinary misses after the request.
- [ ] Commit: `Repair: hosts sweep a store on request and say when it is swept`.

### Task 4: The start check uses it

**Files:**
- Modify `common/rebalancing/{TransferStarter,TransferSafety,SetRebalanceDurableTask}.scala`,
  `common/metadata/management/TaskRecheck.scala`, `cmdline/Main.scala`, `common/metadata/CLAUDE.md`.
- Test `TestNetwork`, `TransferStarterSuite`, `SetRebalanceDurableTaskSuite`, `MigratePoolToSetSuite`.

**Consumes:** `AspenClient.isStoreSwept` (Task 1).

**Produces:**
- `TransferStarter.catchingUp(client: AspenClient, storeId: StoreId): Future[Option[Set[StoreId]]]`, over the other stores of
  `storeId`'s pool
- `TransferStarter.startWhenSwept(client: AspenClient, storeId: StoreId, destination: StorageDeviceId, recheck: FiniteDuration = 5.seconds, limit: FiniteDuration = 2.minutes, onWait: () => Unit = () => ()): Future[StartResult]`:
  repeats `start` while it returns `CatchingUp`, calls `onWait` once, and returns the last `CatchingUp` at the limit
- `SetRebalanceDurableTask(..., recheckPeriod: Duration = TaskRecheck.DefaultPeriod)`; `TaskRecheck` becomes `private[common]`
- `TestNetwork.sweptStores: StoreId => Boolean`, a `@volatile var`, `_ => true` by default. Its client's `isStoreSwept`
  answers from it, and records who was asked

- [ ] Write failing `TransferStarterSuite` tests:
  - An ordinary pool: ErrorTree entries for other stores no longer refuse a start; an unswept other store does,
    with `CatchingUp(Set(store1))`; the store being moved is not asked about.
  - A pool of width 9 and writeThreshold 5 (floor 7) starts with one store unswept, and is refused with two.
  - A start the floor rules out asks nobody.
  - The bootstrap pool, all stores swept: still refused on an entry, and on a repoint within 30 s.
  - `startWhenSwept` starts once the store is swept, calls `onWait` once, and gives up at its limit.
- [ ] Rewrite the two existing `CatchingUp` tests there to use the bootstrap pool, and those of `MigratePoolToSetSuite` to use
  `sweptStores`.
- [ ] Write a failing `SetRebalanceDurableTaskSuite` test: with a poll of 1 hour, a transfer refused for an unswept
  store starts after the recheck once it is swept.
- [ ] Run `sbt 'testOnly *TransferStarterSuite *TransferSafetySuite *SetRebalanceDurableTaskSuite *MigratePoolToSetSuite'`. Expected: does
  not compile.
- [ ] Implement. `transfer-store` uses `startWhenSwept`, prints `Waiting for the pool's other stores to be repaired (up to 2 minutes)...`
  in `onWait`, and has a message of its own for `CatchingUp` that names the unswept stores and still offers `--force`.
- [ ] Update the CATCHING UP scaladoc of `TransferSafety`, the scaladoc of `TransferStarter`, and the gate in
  `common/metadata/CLAUDE.md`.
- [ ] Run it again. Expected: all pass.
- [ ] Commit: `Transfers: wait for a repair sweep of the pool's other stores, not for empty trees`.

### Task 5: Prove it on a cluster

- [ ] Run the full suite: `sbt test`, twice. Expected: no failures. Run the changed suites 10 times. Expected: no failures.
- [ ] Run `sbt publishLocal`, then `sbt test` in amoebafs and amoebadisk at the same time. Expected: no failures.
- [ ] Bring up the 3-host cluster (`scripts/stability/cluster.sh up`), add a device set with a device per host, and two more
  pools to `load-pool`. With `cluster.sh load --duration 480 --concurrency 8` running, move the pool group to the new set.
  Expected: all 3 pools move while the load runs, with 30-40 s between stores, and each pool's first store leaving
  30-40 s after the pool's move starts. No `Broken pipe`, stale reads or hung operations.
- [ ] Move it back without load. Expected: about the same times.
- [ ] While idle, kill one host and restart it, then at once run `transfer-store` on a store of a pool it holds. Expected: it
  prints that it is waiting, and starts 30-40 s later.
- [ ] Report the measured times, including any failed load operations. Stop the hosts by their pid files.
- [ ] One fresh reviewer reads the whole change against the spec. Fix what it finds with a failing test first.

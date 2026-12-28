# Stop False Missed-Update Marks: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** Stores no longer re-finalize commits a live driver is finalizing, and a real takeover marks only stores that do not acknowledge the commit.

**Architecture:** `TxHeartbeat` says whether its driver is finalizing, and expiry leaves such a transaction alone. A finalizer that expiry starts sends one prepare to each store, whose `TxCommitted` clears it before the marker writes.

**Tech stack:** Scala 3, ScalaTest, protobuf, sbt.

**Spec:** `docs/superpowers/specs/2026-12-28-false-missed-marks-design.md` (e83763f0). Read it with this plan.

## Global constraints

- Commit on `main`. First copy this plan to `docs/superpowers/plans/2026-12-28-false-missed-marks.md` and commit it.
- No new message, save or wait for a transaction that finalizes normally. No vote, outcome or `ExpiryTally` rule changes.
- A store that missed a transaction is always marked. Only its own `TxCommitted` clears it.
- Silence limit: `Host.txHeartbeatTimeout` (5 heartbeats, 5 s). Marker wait: `errorTimeout` (2 s), unchanged.
- Scala 3 quiet syntax. Unit tests use injected clocks. A full test run gets 100 s.
- Paths below are under `src/main/scala/io/github/aspen_ddp/aspen/`; tests mirror them under `src/test/scala/...`.

## Review focus

Each line has a test in the task named.
- Wall clock steps back after a finalizing heartbeat: the driver counts as silent, so takeover is not blocked (Task 2).
- Driver goes from finalizing to failing: a heartbeat without the flag ends the protection at once (Task 2).
- Two drivers heartbeat, one finalizing and one without an outcome: the second does not cancel the first (Task 2).
- A nack answers the takeover's prepare: the driver stays resolved and its finalizer runs on (Task 3).
- A store acknowledges with `keptForReplay` or an object error: it still gets its entry or mark (Task 3).

### Task 1: The heartbeat carries `finalizing`

**Files:** `common/network/Message.scala`, `common/network/Codec.scala`, `codec.proto` (`bool finalizing = 4` in `TxHeartbeat`), `server/transaction/TransactionDriver.scala`. Tests: `CodecRoundTripSuite`, `QuicMessageCodecSuite`, `TransactionDriverSuite`.

**Produces:** `TxHeartbeat(to, from, transactionId, finalizing: Boolean)`, with no default, so every caller decides.

- [ ] Write failing tests: the codec round trip with `true` and `false`; and "a heartbeat says finalizing only while a resolved commit is being finalized without a failure", asserting `false` before resolution, `true` after commit, `false` after a finalizer failure and after its restart.
- [ ] Run `sbt 'testOnly *CodecRoundTripSuite *QuicMessageCodecSuite *TransactionDriverSuite'`; expect compile failure.
- [ ] Implement. In `TransactionDriver.heartbeat`, inside its existing locked snapshot: `resolved && resolvedValue && !finalized && finalizerRunner.failureCount == 0`. Existing test callers pass `finalizing = false`.
- [ ] Run again; expect all to pass. Commit.

### Task 2: Expiry leaves a finalizing driver alone

**Files:** `server/transaction/Tx.scala`, `server/store/Frontend.scala`, `server/store/Store.scala`. Tests: `FrontendSuite`, `HorizonIntegrationSuite`.

**Consumes:** Task 1's field.
**Produces:** `Tx.finalizerAlive(nowMillis: Long): Boolean`; `Frontend` constructor parameter `driverSilence: FiniteDuration` (default 5 s), which `Store` sets from `txHeartbeatTimeout` as `expiryMargin` does.

- [ ] Extend `FrontendSuite`'s `withExpiryFrontend` to pass `onKnownCommitHeld`, then write failing tests for a Tx that knows T committed and whose rounds hold:
  - finalizing heartbeats keep arriving: `onKnownCommitHeld` is never called;
  - they stop: it is called at the first round to end more than 5 s later, and not before;
  - heartbeats with `finalizing = false` only: it is called as today;
  - a finalizing heartbeat from a secondary pool's store counts, and `lastEventTime` does not move;
  - the first three review-focus lines.
- [ ] Run `sbt 'testOnly *FrontendSuite'`; expect the new tests to fail.
- [ ] Implement. `Tx.receiveHeartbeat` keeps the last finalizing driver's `StoreId` and `frontend.wallClockMillis()`. A `false` heartbeat clears them only if it comes from that same store. `finalizerAlive` is `0 <= now - heard < driverSilence`. Guard only the `onKnownCommitHeld` call in `expiryHeartbeat`.
- [ ] Add to `HorizonIntegrationSuite`: "a commit whose live driver finalizes slowly past expiry is finalized by no other store". Stall store 0's finalizer with `FinalizerFactory.stalled`, go past expiry plus 20 heartbeats, and assert that no other store's driver has an outcome and the ErrorTree and UnackedCommits trees hold no entry for T's object.
- [ ] Run both suites, including the existing "driver dies mid-finalization past expiry" test; expect all to pass. Commit.

### Task 3: A takeover asks before it marks

**Files:** `server/transaction/TransactionDriver.scala`, `server/store/Store.scala`. Tests: `TransactionDriverSuite`, `HorizonIntegrationSuite`.

**Produces:** `TransactionDriver.requestAcknowledgements(): Unit`. Unless finalized, it sends `TxPrepare(to, storeId, txd, proposer.currentProposalId, Nil, fromClient = false)` once to each data store not yet in `commitErrors`. It cannot reuse `sendPrepareMessages`, which sends `TxResolved` once resolved.

- [ ] Write failing driver tests: one prepare per unacknowledged store, none once finalized; clean `TxCommitted`s from all stores reach the finalizer; and the last two review-focus lines.
- [ ] Write failing integration tests, each killing store 0's host mid-finalization as the existing test does:
  - every store applied T: a holder finalizes it, and neither tree gets an entry;
  - store 4 missed T (`droppedTx`): only store 4 is marked;
  - `failing` finalizers while store 0 lives: another holder finalizes T once they stop failing there.
- [ ] Add a test that a commit decided by expiry (`ExpiryTally` rule A) marks only the store that does not acknowledge it.
- [ ] Run `sbt 'testOnly *TransactionDriverSuite *HorizonIntegrationSuite'`; expect the new tests to fail.
- [ ] Implement, calling it at the end of `Store.finalizeExpiryCommit`, after `receiveTxResolved`.
- [ ] Run again, then full `sbt test`; expect all to pass. Commit.

### Task 4: Safety documents

**Files:** `docs/safety/paxos-transactions.md` (10.10), `docs/safety/transaction-recovery.md` (4.1, 5.1, 6, 9, 10.3), `server/transaction/CLAUDE.md`, and the scaladoc of `finalizeHeldCommit`, `finalizeExpiryCommit` and `onKnownCommitHeld`.

- [ ] Replace "a live stalled driver gains duplicate finalizers" with the new rule, the hung-finalizer cost, the takeover delay of up to about 14 s, and the spec's 4.2 safety argument.
- [ ] Run `grep -rn "duplicate finalizer" docs/safety src/main`; expect no statement of the old behavior. Commit.

### Task 5: Verify under load and settle the Todo items

- [ ] Run full `sbt test` 8 times under 30 busy loops, with no other sbt running; expect no new failure.
- [ ] Run `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoebadisk`; expect all to pass. Check first that no running program uses the published jars.
- [ ] Run the bulk delete three times in a clone of `../amoebas3` with `phaseBound` at 75 minutes, using `run.sh` from `.superpowers/sdd/bulk-delete-runs-2026-12-28/`. Ports 7750-7772 must be free.
- [ ] Compare with fix-1 to fix-3: marks from transactions over 28 s old, `finalizeHeldCommit` count, peak queue, drain time, missed deletions repaired, longest failing stretch. The first two must be near zero; if not, stop and report.
- [ ] Remove Todo.txt's first item if no transaction failed for more than about 30 s; otherwise rewrite it with the new numbers and remaining cause. Update the "missed deletions" item the same way. Commit, and report the results.

# An Arrived Store Answers Expiry Queries: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A transaction left undecided because a store is in transfer ends by expiry once the store's copy has arrived, so
a move of a bootstrap-pool store can no longer lock the cluster's metadata for good.

**Architecture:** A new control-thread component, `ArrivedStores`, announces this host's Arrived copies by gossip, and
answers status queries for them from their saved state. Every store's expiry round also asks the announced host.
`StoreTransfers` runs its end-of-transfer metadata updates through a small queue.

**Tech Stack:** Scala 3, ScalaPB (`codec.proto`), Netty QUIC, ScalaTest on `IntegrationTestSuite` and `ControlFixture`.

**Spec:** `docs/superpowers/specs/2027-01-01-arrived-store-status-design.md`

## Global Constraints

- Work on branch `store-votes-before-active`. Nothing is pushed. Each task ends in one commit that builds and passes its
  tests; the red reproduction test is committed with the task that turns it green.
- The arrived copy never votes, promises, accepts, applies or serves a read. `ExpiryTally`, voting and the load floor do
  not change.
- It answers only for T older than `horizon + expiryMargin + AcceptorSinceMargin` (20 + 8 + 10 = 38 s), checked
  **before** the confirming read begins.
- The confirming read is a **plain** read. A `settledReader` waits while a lock holder is undecided, so here it would
  wait for the transactions it is meant to end.
- `StoreArrived`: sent on arrival and every 5 s, kept 30 s, in memory, never through `GossipRetransmitter`, never to clients.
- A waiting bootstrap-pool update starts after at most 5 s.
- Nothing blocks the control thread: files are read by a job on the device's lane.
- No sleeps in tests; injected clocks or conditions. A full `sbt test` gets 100 seconds.
- Paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/`; tests are in the same package under `src/test`.

## Review Focus

- A copy whose transfer was aborted while this host did not hear of it, the source serving again: silence. Task 3.
- A copy that leaves Arrived while its confirming read is out: silence. Task 3.
- A query for a store the host serves itself, or has never heard of: no answer from here. Task 3.
- A receive attempt dropped while its update waits, and a new attempt of the same store queued behind it: only the new
  one runs, once. Task 5.
- An update that throws instead of returning a failed Future: the next one still starts. Task 5.

---

### Task 1: The two messages

**Files:** modify `common/network/Message.scala`, `common/network/Codec.scala`, `src/main/protobuf/codec.proto`,
`common/network/implementations/quic/QuicMessageCodec.scala`, `QuicNet.scala`, `common/network/MessageHandler.scala`,
`common/network/StoreAvailabilityTracker.scala`, `server/GossipRetransmitter.scala` (its `subject` match),
`common/network/CLAUDE.md`. Test: `common/network/CodecRoundTripSuite.scala`, `.../quic/QuicNetLivenessSuite.scala`.

**Produces:**
- `final case class StoreArrived(storeId: StoreId, hostId: HostId, timestamp: HLCTimestamp) extends Gossip`
- `final case class ArrivedStoreStatusRequest(toHost: HostId, fromClient: ClientId, request: TxStatusRequest) extends HostMessage`
- `MessageHandler.onStoreArrived(msg: StoreArrived): Unit = ()`, a default, so applications' handlers still compile
- Protobuf `Message.msg` fields: the next two free numbers of the oneof

- [ ] Write failing tests. `CodecRoundTripSuite`: both messages survive the message codec, and `StoreArrived` also
  `encodeGossip`/`decodeGossip`. `QuicNetLivenessSuite`: "StoreArrived reaches the other hosts' handlers and no
  subscribed client".
- [ ] Run `sbt 'testOnly *CodecRoundTripSuite *QuicNetLivenessSuite'`. Expected: does not compile.
- [ ] Implement. In `QuicNet`, `applyGossip` hands it to `messageHandler.onStoreArrived`; the listener's
  `gossipReceived` and `SrvMessenger.broadcastGossip` skip `forwardToSubscribers` for it.
- [ ] Run again. Expected: all pass. Commit: `Network: messages for a store that has arrived and is not yet served`.

### Task 2: What an arrived copy knows

**Files:** create `server/host/ArrivedCopyState.scala`; test `server/host/ArrivedCopyStateSuite.scala`.

**Produces:**
```scala
/** What an Arrived copy's files say of the transactions its store took part in */
final case class ArrivedCopyState(saved: StoreRecoveryState, acceptorSince: Option[HLCTimestamp]):
  /** The reply's status: None is "unknown". Call only for a T past the answer limit */
  def answer(txid: TransactionId, start: HLCTimestamp,
             cached: Option[TransactionStatusCache.Entry]): Option[TxStatusResponse.TxStatus]
object ArrivedCopyState:
  /** Runs on the device's lane. Throws if a file is there and cannot be read, or the save file is not valid */
  def read(storePath: os.Path, storeId: StoreId): ArrivedCopyState
```

- [ ] Write failing tests of `answer`, one per row of the spec's table, asserting the whole `TxStatus`:
  - saved, `VoteCommit`, nothing accepted: `Unresolved`, `holdsAcceptorState`, `votedCommit`, not `acceptedAbort`
  - saved, undetermined vote, accepted abort: `acceptedAbort`, not `votedCommit`
  - saved with a resolved status: that status, `finalized = false`, `late = false`
  - not saved, cached commit: the entry's status, `finalized` and `late`; with a start before `acceptorSince` also
    `amnesiac` and `holdsAcceptorState`
  - an `Unresolved` cache entry counts as none
  - not saved, before `acceptorSince`: `amnesiac`, `holdsAcceptorState`
  - an applied stub, and nothing at all: `None`
- [ ] Write a failing equivalence test: for each of those states, the answer equals the `TxStatusResponse` of a real
  `Frontend` built from the same saved state, `acceptorSince` and cache, past expiry. Build it as `FrontendSuite` does.
- [ ] Write failing tests of `read`: no files gives `StoreRecoveryState.Empty` and `None`; both files are read; a
  truncated `crl_save.log` throws.
- [ ] Run `sbt 'testOnly *ArrivedCopyStateSuite'`. Expected: does not compile.
- [ ] Implement with `CrashRecoveryLog.loadValidStoreState`, `RebuildDisk.readAcceptorSince` and `FileStat`. Decode each
  saved entry's `txd` once, into a map by transaction id.
- [ ] Run again. Expected: all pass. Commit: `Transfers: what an arrived copy can say of a transaction`.

### Task 3: Announce and answer

**Files:** create `server/host/ArrivedStores.scala`; modify `server/host/DeviceControl.scala`, `server/Host.scala`,
`server/host/StoreTransfers.scala`, `cmdline/Main.scala` (`HostNetworkBridge`). Test `server/host/ArrivedStoresSuite.scala`.

**Consumes:** Tasks 1 and 2. **Produces:**
```scala
/** Control thread, except `ask` and `heard` */
class ArrivedStores(ctx: DeviceControl, answerMargin: FiniteDuration):
  /** A copy arrived for transfer `transferId`, or an earlier one's update is resumed: reads its state, announces it */
  def arrived(storeId: StoreId, sds: LocalStorageDeviceState, fromDeviceId: StorageDeviceId, transferId: Option[UUID]): Unit
  def announce(): Unit                                // every 5 s: each copy still Arrived; forgets the others
  def heard(m: StoreArrived): Unit                    // any thread
  def ask(request: TxStatusRequest): Unit             // any thread: to the host announced for request.to, if any
  def answer(request: TxStatusRequest): Unit          // replies through ctx.net, or stays silent
```
- `Host.receiveStoreArrived(m: StoreArrived): Unit`, called by `HostNetworkBridge.onStoreArrived`
- `Host.Seams.arrivedAnswerMargin: FiniteDuration = RebuildingStore.AcceptorSinceMargin`

- [ ] Write failing tests on `ControlFixture`, staging a transfer with `StagedTransferService` as `TransferIoSuite` does and
  holding its update with `holdTransferOutcomes()`, the wall clock injected:
  - An arrival broadcasts one `StoreArrived`; each `announce()` another; none once the copy is Live.
  - T older than the limit: one `TxStatusResponse` from the store to the asker, with the request's UUID.
  - Silent: T 1 ms younger than the limit; an unreadable save file; a store served here; an unknown store.
  - Silent: the transfer aborted in the tree (`client.abortStoreTransfer`), this host's copy still Arrived.
  - Silent: the entry names a newer transfer of the same store to the same device.
  - Silent: the copy goes Live, or its device is unloaded, while the read is out.
  - Two queries during one read: one pool read, two answers. A query after it: a new read.
  - `ask`: sends one `ArrivedStoreStatusRequest` to the announced host; nothing 30 s after the last announcement; for a
    store that arrived on this host it answers here and sends nothing.
- [ ] Run `sbt 'testOnly *ArrivedStoresSuite'`. Expected: does not compile.
- [ ] Implement. `answer`, in order: a known Arrived copy; its state read; T's age; then `client.getStoragePoolState` and
  `metadata.readTransferSourceState(fromDeviceId)`, started after the age check; then, on the control thread, the copy is
  still Arrived for the same transfer, the pool names `fromDeviceId`, and the source's entry is `TransferringOut` with
  `transferDevice` this device and the same `transferId`. A failed read is silence. The expiry margin is
  `Frontend.expiryMargin(txHeartbeatTimeout, heartbeatPeriod)`, as the stores have it. A query joins only a read that
  began after its own age check passed.
- [ ] Wire: `StoreTransfers` calls `arrived` where it calls `recordTransferIn` (after promotion, and on `Next.Resume`);
  `Host` handles `ArrivedStoreStatusRequest` in `HostMsg`, and schedules `announce` every 5 s on the control thread.
- [ ] Run `sbt 'testOnly *ArrivedStoresSuite *TransferIoSuite'`. Expected: all pass.
- [ ] Commit: `Transfers: an arrived copy answers expiry queries before it is served`.

### Task 4: Expiry rounds ask it, and the deadlock ends

**Files:** modify `server/store/Frontend.scala` (`startExpiryRound`), `server/store/Store.scala`, `server/host/StoreLoader.scala`.
Test `server/host/TransferSplitVoteSuite.scala` (exists, its first test red), `server/store/FrontendSuite.scala`.

**Consumes:** `ArrivedStores.ask`. **Produces:** `Frontend` and `Store` parameter
`askArrived: TxStatusRequest => Unit = _ => ()`, called beside each `TxStatusRequest` a round sends, with the same request.

- [ ] Write a failing `FrontendSuite` test: an expiry round calls `askArrived` once per peer, with the requests it sent.
- [ ] Change `TransferSplitVoteSuite`. It relays, each pump step, `net.takeCapturedGossip()`'s `StoreArrived` to
  `receiveStoreArrived` of every host, and captured `ArrivedStoreStatusRequest`s to the receiving host. `SplitVote` lets
  `TxStatusResponse`s from the moving store pass. `arrivedAnswerMargin` is 500 ms, so the limit is 5.1 s.
- [ ] Run `sbt 'testOnly *TransferSplitVoteSuite *FrontendSuite'`. Expected: does not compile; with the parameter added and not
  called, both the new test and "two transfers complete though their updates split the votes of the stores left" fail.
- [ ] Call it in `startExpiryRound`, and pass `ctx.arrivedStores.ask` in `StoreLoader`.
- [ ] Add: "... with the source's host down after the ship" (its messages dropped), and "... for a store of the same pool on the
  receiving host" (that store learns of the arrival without gossip: the relay skips its host).
- [ ] Run it, then 10 times over. Expected: all pass, every time.
- [ ] Commit: `Transfers: a split vote on a store's own move ends by expiry`.

### Task 5: One metadata update at a time

**Files:** create `server/host/TransferUpdateQueue.scala`; modify `server/host/StoreTransfers.scala`, `server/Host.scala`.
Test `server/host/TransferUpdateQueueSuite.scala`, `server/host/TransferIoSuite.scala`.

**Produces:**
```scala
/** Which end-of-transfer update runs next. Control thread; no I/O and no clock of its own */
final class TransferUpdateQueue(maxBootstrapWait: FiniteDuration):
  def add(storeId: StoreId, attempt: UUID, nowNanos: Long)(run: () => Unit): Unit
  def ended(storeId: StoreId, attempt: UUID, nowNanos: Long): Unit
  /** Starts what may start; `current` tells whether an attempt is still held, and one that is not is forgotten */
  def startDue(nowNanos: Long)(current: (StoreId, UUID) => Boolean): Unit
```
- `Host.Seams.transferUpdatesTogether: Boolean = false` turns the queue off; `TransferSplitVoteSuite` sets it

- [ ] Write failing `TransferUpdateQueueSuite` tests:
  - Two ordinary stores: the second starts only once the first has ended. Order of arrival.
  - A bootstrap-pool store goes before ordinary ones that waited longer.
  - Behind a running update it starts at 5 s and not at 4.999 s; an ordinary store never starts beside a running one.
  - Two running: the next ordinary store waits for both.
  - A dropped attempt is forgotten and never runs; a new attempt of the store runs once.
  - A `run` that throws counts as ended.
- [ ] Run `sbt 'testOnly *TransferUpdateQueueSuite'`. Expected: does not compile. Implement. Expected: all pass.
- [ ] Write failing `TransferIoSuite` tests, with `holdTransferOutcomes()`:
  - Two arrivals: one update is called; after its outcome, the other.
  - A shutdown of the device with one running and one waiting waits for the running one only; the waiting store's copy
    stays Arrived, and its update is never called.
  - The waiting store is still announced, and answers.
- [ ] Use the queue for both `recordTransferIn` calls. `recordingTransfersIn` and stage `Recording` begin when the update
  starts; until then the work stays `Receiving` with its attempt. `current` is: the attempt is the store's
  (`attemptOf`), its device is loaded, its copy is Arrived. Call `startDue` after every `add` and `ended`, after an
  attempt is dropped, and 5 s after a bootstrap-pool store is added (`ctx.scheduler`).
- [ ] Run `sbt 'testOnly *TransferUpdateQueueSuite *TransferIoSuite *TransferSplitVoteSuite *DeviceShutdownSuite'`. Expected: all pass.
- [ ] Commit: `Transfers: a host's end-of-transfer updates run one at a time`.

### Task 6: The safety argument

**Files:** modify `docs/safety/paxos-transactions.md` (10.10 "Status query" and "Expiry", 12), `docs/safety/cross-document-review.md`
if it lists who answers, `server/host/CLAUDE.md`, `server/store/CLAUDE.md`, `common/network/CLAUDE.md`. Test
`server/transaction/ExpiryTallyConsistencySuite.scala`, `server/host/TransferSplitVoteSuite.scala`.

- [ ] Write "a source whose clock is 8 s behind, reloaded after an abort, neither votes nor accepts in a transaction the
  arrived copy answered for", with a saved entry that has no vote. Check that it fails with the margin set to 0.
- [ ] Check `ExpiryTallyConsistencySuite`'s states against the spec's table; add any an arrived copy can report and the
  model lacks. Say in the suite's comment that they are covered.
- [ ] Update the documents: who may answer, the three conditions and why an answer stays true, the plain read, and the
  limitations. Keep each CLAUDE.md addition to a few lines that point to the safety document.
- [ ] Commit: `Docs: an arrived copy's answers in the safety argument`.

### Task 7: Prove it

- [ ] Run `sbt test` twice. Expected: no failures. Run `*TransferSplitVoteSuite`, `*ArrivedStoresSuite` and `*TransferIoSuite`
  10 times. Expected: no failures.
- [ ] One fresh reviewer, on the most capable model, reads the whole change against the spec and tries to break it. Fix what
  they find with a failing test first.
- [ ] In aspen-integration-tests, on a branch: remove the line in `AspenCluster.scala` that disables rebalancing, and the limit
  in `README.md` and the spec. Run `./run-tests` 10 times (about 1 minute each). It builds Aspen from a copy of this
  checkout, and does not write to `~/.ivy2/local`. Expected: all pass, with store moves in the hosts' logs.
- [ ] Ask the user before `sbt publishLocal`, which AmoebaFS and amoebadisk need for their own `sbt test`.

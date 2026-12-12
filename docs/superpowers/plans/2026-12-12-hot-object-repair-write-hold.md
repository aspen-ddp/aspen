# Hot-Object Repair Write Hold Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A repair pass whose read of an object is lock-deferred completes that object in the same pass, by holding new writers of it at its stores while a proof commits uncontested.

**Architecture:** New client-to-store messages open, admit and release a per-object write hold. Stores keep holds in memory (`WriteHolds`). A Tx whose undecided vote touches a held object withholds it, through a wait state of its own that never times out into an abort. `StoreRepairer.repairUpdate` escalates a lock-deferred first reconcile to a held attempt: open, admit the in-flight writers, drain, fresh snapshot and read, reconcile, prove what is still deferred with preallocated, exempt transaction ids, reconcile, then release. On failure, the existing per-pass counting is the fallback.

**Tech Stack:** Scala 3, sbt, ScalaTest, Protocol Buffers (`codec.proto`), Aspen's TestNetwork.

**Spec:** `docs/superpowers/specs/2026-12-12-hot-object-repair-write-hold-design.md` (read it first: section 4 is the design).

Package root below is `src/main/scala/io/github/aspen_ddp/aspen/` (written `aspen/`); tests mirror it under
`src/test/scala/io/github/aspen_ddp/aspen/`. Read `server/store/CLAUDE.md`, `server/transaction/CLAUDE.md`,
`server/repair/CLAUDE.md` and `common/network/CLAUDE.md` before the tasks that touch those modules.

## Global Constraints

- Branch `hot-object-rebuilds`; commit on it after every task.
- A hold only delays a vote: it never aborts or changes one. The hold wait is its own state, separate from the collision wait (`waitingOn`/`collisionWaitStart`/`collisionWaitExpired`), and has no timer of its own.
- `WriteHoldLimit` = 2 s. Expiry is checked on the store heartbeat. Release is the normal end.
- Holds are in memory only: never in the CRL, dropped on restart, released on close and fail-stop.
- Hot-path cost: one emptiness check when a Tx decides its vote. Nothing else per transaction.
- A release or admit for an unknown hold id is a no-op, never an error.
- A proof is exempt from every hold on its object. Admitted transactions pass the hold that admitted them.
- Recovered Txs, Txs whose outcome is known, and commits applying are never held.
- Installing a locked part still requires a committed proof (repair-process 8.3). No new trust in lock-free reads.
- Scala 3 quiet syntax, indented if/then/else. `private[aspen]` is fine for the new client hooks (server-internal use).
- Tests: deterministic, as fast as possible, no flakes. Inject clocks (`now` parameters) rather than sleeping.

## Review Focus

1. An admitted writer whose prepare reaches a store only after that store answered `WritesDrained`: it locks normally, the proof may collide, the attempt falls back, and the hold is still released (Task 6 test "a hold whose proof collides is released and falls back").
2. A hold message for a store that restarted or moved (unknown hold id): admit and release are no-ops and send nothing (Task 3 test "admit and release of an unknown hold are no-ops").
3. Two holds on one object (two behind stores): a writer waits for both, and a proof exempt in either passes both (Task 2 test "a writer waits for every hold on the object; a proof exempt in one passes all").
4. A Tx that already voted, is recovered, or knows its outcome is never held (Task 3 tests "a Tx that voted before the hold opened is not held" and "a recovered Tx is never held").
5. A store closing or fail-stopping with open holds: its held Txs decide their votes, and nothing hangs (Task 3 test "fail-stop ends every hold and its waiters vote").

---

### Task 1: Write-hold messages

**Files:**
- Modify: `aspen/common/network/Message.scala` (beside `CurrentAllocationsRequest`, ~line 234)
- Modify: `src/main/protobuf/codec.proto` (messages beside `CurrentAllocationsRequest`; `Message.msg` oneof fields 40–44)
- Modify: `aspen/common/network/Codec.scala` (encode/decode beside line 943)
- Modify: `aspen/common/network/implementations/quic/QuicMessageCodec.scala` (~lines 107 and 280)
- Test: `src/test/.../common/network/CodecRoundTripSuite.scala`, `src/test/.../common/network/implementations/quic/QuicMessageCodecSuite.scala`

**Interfaces:**
- Produces (all in `common.network`):
  - `final case class OpenWriteHold(toStore: StoreId, fromClient: ClientId, holdId: UUID, objectId: ObjectId, exempt: Set[TransactionId], limitMillis: Long) extends ClientRequest`
  - `final case class WriteHoldOpened(toClient: ClientId, fromStore: StoreId, holdId: UUID, inFlight: Set[TransactionId]) extends ClientResponse`
  - `final case class AdmitWrites(toStore: StoreId, fromClient: ClientId, holdId: UUID, admitted: Set[TransactionId]) extends ClientRequest`
  - `final case class WritesDrained(toClient: ClientId, fromStore: StoreId, holdId: UUID) extends ClientResponse`
  - `final case class ReleaseWriteHold(toStore: StoreId, fromClient: ClientId, holdId: UUID) extends ClientRequest`
  - Each has a short `toString` like its neighbours, with a doc comment pointing to repair-process 8.4.

- [ ] **Step 1: Write the failing tests.** In CodecRoundTripSuite add `test("OpenWriteHold round-trip")`, `"WriteHoldOpened round-trip"`, `"AdmitWrites round-trip"`, `"WritesDrained round-trip"` and `"ReleaseWriteHold round-trip"`, in the style of `"CurrentAllocationsRequest round-trip"` (line 548), each with non-empty transaction-id sets of two ids. Add all five to QuicMessageCodecSuite's message list (line ~64).
- [ ] **Step 2: Run them to see them fail.** `sbt 'testOnly *CodecRoundTripSuite *QuicMessageCodecSuite'` fails to compile (types not defined).
- [ ] **Step 3: Implement.** Add the case classes, the proto messages (UUID/StoreId fields as `CurrentAllocationsRequest` does, `repeated UUID` for id sets, `uint64 limit_millis`), the codec pairs and the QUIC oneof mapping.
- [ ] **Step 4: Run them to see them pass.** Same command: all pass.
- [ ] **Step 5: Commit.** `git commit -m "Write-hold messages: open, admit, release and their replies"`

### Task 2: `WriteHolds`, the per-store hold state

**Files:**
- Create: `aspen/server/store/WriteHolds.scala`
- Test: `src/test/.../server/store/WriteHoldsSuite.scala`

**Interfaces:**
- Produces: `final class WriteHolds` (single-threaded: owned by the store's executor), with:
  - `def open(holdId: UUID, oid: ObjectId, exempt: Set[TransactionId], expiresAtNanos: Long): Unit`. Idempotent: reopening a known id changes nothing (a resent open).
  - `def admit(holdId: UUID, txids: Set[TransactionId]): Option[ObjectId]`. The hold's object, or None for an unknown hold. Adds to the hold's admitted set.
  - `def release(holdId: UUID): Option[ObjectId]`. The released hold's object, or None.
  - `def expire(nowNanos: Long): Set[ObjectId]`. Removes holds with `expiresAtNanos <= nowNanos`, returning their objects.
  - `def clear(): Set[ObjectId]`. Removes everything, returning the objects that had holds.
  - `def holds(oid: ObjectId, txid: TransactionId): Boolean`. True when some hold on `oid` does not admit `txid`, and `txid` is not exempt in any hold on `oid`.
  - `def isEmpty: Boolean` (the hot-path check).
  - `def heldObjects: Set[ObjectId]`.

- [ ] **Step 1: Write the failing tests** in `WriteHoldsSuite` (AnyFunSuite + Matchers):
  - `"an open hold holds every transaction it neither admits nor exempts"`: after `open(h, o, Set(p), 10)`, `holds(o, t1)` is true, `holds(o, p)` is false, and `holds(otherObject, t1)` is false.
  - `"admitted transactions pass, and admit of an unknown hold returns None"`: `admit(h, Set(t1)) == Some(o)`, then `holds(o, t1)` is false. `admit(unknown, Set(t1)) == None`.
  - `"a writer waits for every hold on the object; a proof exempt in one passes all"`: with `open(h1, o, Set(p1), 10)` and `open(h2, o, Set(p2), 10)`, then `admit(h1, Set(t1))`: `holds(o, t1)` is true (h2 still holds it). `holds(o, p1)` and `holds(o, p2)` are false.
  - `"release and expire end holds and report their objects"`: `release(h1) == Some(o)` and `release(h1) == None`. `expire(9)` is empty, `expire(10) == Set(o)`, and `isEmpty` is then true.
  - `"reopening a known hold changes nothing"`: an open, an admit, then a second open with a different exempt set keeps the admitted set and the first exempt set.
  - `"clear ends every hold"`: returns all held objects; `isEmpty` is then true.
- [ ] **Step 2: Run them to see them fail.** `sbt 'testOnly *WriteHoldsSuite'` fails to compile.
- [ ] **Step 3: Implement `WriteHolds`.** A `Map[UUID, Hold]` plus a `Map[ObjectId, Set[UUID]]` index. `Hold` is a private case class `(oid, exempt, admitted, expiresAtNanos)`.
- [ ] **Step 4: Run them to see them pass.**
- [ ] **Step 5: Commit.** `git commit -m "WriteHolds: per-store write-hold state"`

### Task 3: Stores honour holds (Frontend, Tx, StoreRouter, Store heartbeat)

**Files:**
- Modify: `aspen/server/store/Frontend.scala` (beside `receiveCurrentAllocationsRequest`, ~line 411; `locksReleased` ~647; `commitPersisted` wake path; `close` ~1489; `failStop` ~1662)
- Modify: `aspen/server/transaction/Tx.scala` (`withholdingVote` ~771; `determineDisposition` ~1136, a new branch before the `inFlight` branch; a new `writeHoldsEnded`)
- Modify: `aspen/server/host/StoreRouter.scala` (~line 172: route the three requests like `CurrentAllocationsRequest`)
- Modify: `aspen/server/store/Store.scala` (`heartbeat` ~176: call `frontend.expireWriteHolds()`)
- Test: `src/test/.../server/store/FrontendWriteHoldSuite.scala`. Build it on TestNetwork, as FrontendSuite's collision-wait tests do: send the messages through `net.client`'s messenger, or call the Frontend receive methods on the store's executor.

**Interfaces:**
- Consumes: Task 1 messages, Task 2 `WriteHolds`.
- Produces:
  - `Frontend.receiveOpenWriteHold(m: OpenWriteHold): Unit`. Opens the hold (expiry `now + limitMillis`) and replies `WriteHoldOpened` with `inFlightWriters(m.objectId)`. It replies to every open, resends included.
  - `Frontend.receiveAdmitWrites(m: AdmitWrites): Unit`. Admits, wakes the held Txs of the object, records a drain waiter `(holdId, client)`, and replies `WritesDrained` at once if drained. Unknown hold: nothing.
  - `Frontend.receiveReleaseWriteHold(m: ReleaseWriteHold): Unit`. Releases, wakes the held Txs, drops the drain waiter. Unknown hold: nothing.
  - `Frontend.writeHeld(oid: ObjectId, txid: TransactionId): Boolean` = `!writeHolds.isEmpty && writeHolds.holds(oid, txid)`.
  - `Frontend.awaitWriteHolds(oids: Set[ObjectId], tx: Tx): Unit`. Registers the Tx to be woken (`tx.writeHoldsEnded(oid)`) when holds on `oid` change.
  - `Frontend.expireWriteHolds(now: Long = System.nanoTime()): Unit`.
  - Drained for object O means: no Tx here holds locks on O (`tx.locksObject(O)`) and `!hasPendingCommit(O)`. Re-check pending drain waiters of O on `locksReleased` and when a commit of O persists; send `WritesDrained` once per waiter, and again for a resent admit.
  - `Tx.locksObject(oid: ObjectId): Boolean` (holds its locks and references `oid`).
  - `Tx.writeHoldsEnded(oid: ObjectId): Unit`. Drops `oid` from the Tx's held set, and when the set is empty, takes the `endCollisionWait()` path, which decides the vote fresh.
  - `inFlightWriters(oid)`: the ids of Txs here with `locksObject(oid)`.
  - In `determineDisposition`, after the `failed/inherited` and lock-wait-expired branches and before the `inFlight` branch: when `!recovered && oresolution.isEmpty && !outcomeKnown`, compute `held = pointersById.keysIterator.filter(frontend.writeHeld(_, transactionId)).toSet`. If it is non-empty, set `heldByWriteHolds = held`, call `frontend.awaitWriteHolds(held, this)` and return without deciding. `withholdingVote` becomes `waitingForCollision || awaitingInFlightCommits.nonEmpty || heldByWriteHolds.nonEmpty`. `checkCollisionWait` must not touch `heldByWriteHolds`.
  - `close`/`failStop`: `writeHolds.clear()`, then wake every waiter.

- [ ] **Step 1: Write the failing tests** in `FrontendWriteHoldSuite`:
  - `"a writer of a held object withholds its vote and commits once the hold is released"`: open a hold on object O at every store, then start a client write of O. The write's future is not completed after the network settles. Release the hold: the write commits.
  - `"a held writer is never aborted by the hold wait, however long it lasts"`: hold O, start a write, run `checkCollisionWait(now + 10 s)` on every store's Txs (through `Store.heartbeat`-equivalent seams), release: the write commits.
  - `"open replies with the in-flight writers, and admit replies WritesDrained once they release"`: a writer whose commit is held mid-flight (an existing TestNetwork drop rule on its TxAccept), then open: `WriteHoldOpened.inFlight` contains its id. Admit it: no `WritesDrained` yet. Deliver the accept: `WritesDrained` arrives.
  - `"an expired hold lets its writers vote"`: open with `limitMillis = 2000`, start a write, `expireWriteHolds(now + 2 s)` on each store: the write commits.
  - `"admit and release of an unknown hold are no-ops"`: no reply is sent and no exception is thrown.
  - `"a Tx that voted before the hold opened is not held"` and `"a recovered Tx is never held"`.
  - `"fail-stop ends every hold and its waiters vote"`.
- [ ] **Step 2: Run them to see them fail.** `sbt 'testOnly *FrontendWriteHoldSuite'`.
- [ ] **Step 3: Implement** the Frontend, Tx, StoreRouter and Store changes above.
- [ ] **Step 4: Run them to see them pass, plus the neighbouring suites.** `sbt 'testOnly *FrontendWriteHoldSuite *FrontendSuite *WriteHoldsSuite *StoreSuite'`: all pass.
- [ ] **Step 5: Commit.** `git commit -m "Stores withhold votes of writers of a held object"`

### Task 4: Client side: hold sessions and transactions with a preset id

**Files:**
- Create: `aspen/client/WriteHold.scala` (the trait), `aspen/client/internal/WriteHoldSession.scala`
- Modify: `aspen/client/AspenClient.scala` (beside `newRepairTransaction` ~150 and `currentAllocations` ~994), `aspen/client/internal/BaseAspenClient.scala` (implement; `receiveClientResponse` ~766 dispatches `WriteHoldOpened`/`WritesDrained` to sessions by `holdId`), `aspen/client/internal/SimpleAspenClient.scala` (if it does not extend BaseAspenClient), `aspen/client/internal/transaction/TransactionImpl.scala` (line 31: a preset id)
- Test: `src/test/.../client/WriteHoldSessionSuite.scala`

**Interfaces:**
- Produces:
  - `trait WriteHold` with `def holdId: UUID`, `def opened: Future[Set[TransactionId]]` (the union of `inFlight` from `needed` stores' replies), `def admit(txids: Set[TransactionId]): Future[Unit]` (completes once `needed` stores have answered `WritesDrained`), and `def release(): Unit` (sends `ReleaseWriteHold` to every store, best effort, and stops all resends). Callers time-bound the futures themselves.
  - `AspenClient.openWriteHold(pointer: ObjectPointer, exempt: Set[TransactionId], limit: FiniteDuration): WriteHold`, `private[aspen]`. It sends to every store `StoreId(pointer.poolId, i)` for `i < pointer.ida.width`, with `needed = pointer.ida.writeThreshold`. It resends to non-answering stores every 100 ms until answered or released, using `backgroundTaskManager`.
  - `AspenClient.newTransactionWithId(id: TransactionId): Transaction` (abstract, `private[aspen]`) and `private[aspen] def newRepairTransaction(id: TransactionId): Transaction` (tracking off, as the existing one does).
  - `TransactionImpl` gains a constructor parameter `presetId: Option[TransactionId] = None`; `id` uses it when given.

- [ ] **Step 1: Write the failing tests** in `WriteHoldSessionSuite` (TestNetwork):
  - `"opened collects in-flight writers from a write threshold of stores"`.
  - `"admit completes once a write threshold of stores report drained"`.
  - `"a lost open is resent"`: drop the first `OpenWriteHold` to one store via a drop rule. `opened` still completes, with that store counted.
  - `"release unblocks held writers and stops resends"`.
  - `"a transaction with a preset id commits under that id"`: `newRepairTransaction(id)`; the committed transaction's id equals `id`.
  - `"an exempt transaction passes the hold"`: open a hold on O with `exempt = Set(p)`, then commit `newRepairTransaction(p)` writing O. It commits while the hold is open, and a concurrent ordinary writer of O stays withheld until `release()`.
- [ ] **Step 2: Run them to see them fail.** `sbt 'testOnly *WriteHoldSessionSuite'`.
- [ ] **Step 3: Implement** the trait, the session (modelled on `CurrentAllocationsQuery`), the client methods and the preset id.
- [ ] **Step 4: Run them to see them pass.**
- [ ] **Step 5: Commit.** `git commit -m "Client: write-hold sessions and transactions with a preset id"`

### Task 5: `RepairProofs.proveHeld`

**Files:**
- Modify: `aspen/server/repair/RepairProofs.scala`
- Test: `src/test/.../server/repair/RepairProofsSuite.scala`

**Interfaces:**
- Consumes: `newRepairTransaction(id)` (Task 4).
- Produces:
  - `final case class HeldProofIds(keys: TransactionId, objectLevel: TransactionId)` with `def all: Set[TransactionId]` and `object HeldProofIds { def fresh(): HeldProofIds }`.
  - `def proveHeld(client: AspenClient, read: ObjectState, keys: Set[Key], objectLevel: Boolean, ids: HeldProofIds): Future[ReadLocks]`. When `keys` is non-empty, it runs one transaction with id `ids.keys`: a KeyValue `update(ptr, None, None, reqs, Nil)` whose `reqs` holds, for each key, `KeyRevision` or `DoesNotExist` as in `proveKey`. When `objectLevel` is set, it then runs a second transaction with id `ids.objectLevel`, built like `proveObjectLevel`. Both are `replaySafe` with tracking off. The result is `ReadLocks(if keysCommitted then keys else Set(), objectLevelCommitted)`.

- [ ] **Step 1: Write the failing tests:** `"proveHeld proves every deferred key in one transaction under the given id"` (three keys; one transaction id observed committed, equal to `ids.keys`), `"proveHeld proves nothing for the keys when one key changed after the read"` (`ReadLocks(Set(), false)`), `"proveHeld proves the object level under its own id"`.
- [ ] **Step 2: Run them to see them fail.** `sbt 'testOnly *RepairProofsSuite'`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them to see them pass.**
- [ ] **Step 5: Commit.** `git commit -m "RepairProofs.proveHeld: one key proof and one object-level proof under preset ids"`

### Task 6: The held attempt in `StoreRepairer.repairUpdate`

**Files:**
- Modify: `aspen/server/repair/StoreRepairer.scala` (`repairUpdate` ~575; constructor ~84)
- Modify: `aspen/server/repair/RepairPolicy.scala` (or a new `WriteHoldPolicy` beside it)
- Test: `src/test/.../server/repair/StoreRepairerSuite.scala`

**Interfaces:**
- Consumes: Tasks 4 and 5.
- Produces:
  - `final case class WriteHoldPolicy(enabled: Boolean, limit: FiniteDuration, openWait: FiniteDuration, drainWait: FiniteDuration)` with `Default = WriteHoldPolicy(true, 2.seconds, 300.millis, 1.second)` and `Disabled = Default.copy(enabled = false)`.
  - `StoreRepairer` constructor parameter `writeHold: WriteHoldPolicy = WriteHoldPolicy.Default`.
- Flow in `repairUpdate` (with `allowProof`): if `writeHold.enabled` and `first` is lock-deferred (`deferredKeys.nonEmpty || objectLevelDeferred`), run `heldAttempt` before `deferral.record`:
  ```
  ids  = HeldProofIds.fresh()
  hold = client.openWriteHold(ptr, ids.all, writeHold.limit)
  inFlight <- hold.opened                      within openWait
  _        <- hold.admit(inFlight)              within drainWait
  snap2    <- fresh target.snapshot, with only = None, minTimestamp, awaitSettle = true
  os2      <- readObject(ptr)
  r2       <- reconcile(snap2, os2)
  r3       <- if r2 is lock-deferred: proveHeld(client, os2, r2.deferredKeys, r2.objectLevelDeferred, ids)
              then reconcile(snap2.copy(proven = proven), os2), else r2
  finally hold.release()  (on every outcome)
  ```
  Time-bound each wait with `Future.firstCompletedOf` against `client.after(...)`; a timeout fails with a private `WriteHoldTimedOut`. A timeout or failure before the read yields `first`. Otherwise `r3` replaces `first`, and `deferral.record` and the existing `proofAfterDeferrals` fallback apply to it unchanged. Log at info: `"Repair of object X on store S: held proof attempt <completed|left result|failed: cause>"`.

- [ ] **Step 1: Switch the existing proof-counting tests to the fallback path.** Tests that rely on per-pass lock deferral (around lines 1775–2000: the `lockedKeyScenario` tests, re-mark, alternating stale, the aborted-proof and object-lock tests) construct `StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)`. Run `sbt 'testOnly *StoreRepairerSuite'`: all still pass.
- [ ] **Step 2: Write the failing tests:**
  - `"a store missing a hot KeyValue object catches up in one pass while a writer keeps writing"`: allocate a KV object with store 2's messages dropped (so store 2 misses the allocation), then run a background writer inserting keys in a tight loop. Run one `pass(2, ...)`. Then: `result.deferred == 0`, store 2 holds the object, store 2's entry is gone, and every writer commit succeeded (no aborts reported to the writer). Stop the writer.
  - `"a store with a stale copy of a hot DataObject catches up in one pass"`: the same, with a DataObject that store 2 holds at an older revision.
  - `"a held attempt whose read finds no locks completes without a proof"`: the writer stopped before the held read; the proof count is 0 (use the existing `testingOnlyOnProof` seam).
  - `"a hold whose drain never completes is released and falls back to per-pass counting"`: `lockedKeyScenario` with `WriteHoldPolicy.Default.copy(drainWait = 50.millis)`. Then: one deferred pass is counted, and a client write of another key of the object commits right after the pass (the hold was released).
  - `"a hold whose proof collides is released and falls back"`: inject a colliding writer through the `testingOnlyBeforeReconcile` seam after the held read. The pass leaves the entry, the deferral count is 1, and a subsequent write commits.
- [ ] **Step 3: Run them to see them fail.** `sbt 'testOnly *StoreRepairerSuite'`: the new tests fail.
- [ ] **Step 4: Implement** `WriteHoldPolicy` and `heldAttempt`.
- [ ] **Step 5: Run them to see them pass, plus the repair package.** `sbt 'testOnly io.github.aspen_ddp.aspen.server.repair.*'`: all pass.
- [ ] **Step 6: Commit.** `git commit -m "Repair: escalate a lock-deferred pass to a held proof in the same pass"`

### Task 7: Safety docs, module guides, Todo and report

**Files:**
- Modify: `docs/safety/repair-process.md`: a new section 8.4 "Write holds" (the mechanism, why it changes no outcome, why there is no deadlock, the residual of an admitted writer arriving after the drain), 6.1's pseudocode, 8.1/8.3 (in-pass escalation, `proofAfterDeferrals` as fallback only), and 13/14 if their lists change.
- Modify: `docs/safety/transaction-requirements.md`: where vote withholding is listed, add the hold wait.
- Modify: `aspen/server/repair/CLAUDE.md`, `aspen/server/store/CLAUDE.md`, `aspen/server/transaction/CLAUDE.md`, `aspen/client/internal/CLAUDE.md` (hold sessions, preset ids), `aspen/common/network/CLAUDE.md` (new messages).
- Modify: `Todo.txt` item 4 and `StabilityReport.md` item 7: mark fixed, pointing to the spec. Keep open the note about the bootstrap store's hot tree nodes (sweep, out of scope) as a remaining check.

- [ ] **Step 1: Write the docs** as listed, matching each file's existing style.
- [ ] **Step 2: Commit.** `git commit -m "Docs: write holds for hot-object repair"`

### Task 8: Verification

- [ ] **Step 1: Full test suite.** `sbt test`: everything passes. Rerun any failure alone to tell a flake from a regression; a flake is a bug to fix, not to retry past.
- [ ] **Step 2: Downstream.** `AspenClient` changed, so run `sbt publishLocal` here, then `sbt test` in `../amoebafs` and `../amoeba-disk`: both pass.
- [ ] **Step 3: Stability run.** Run `scripts/stability/cluster.sh all`, starting the load while rebalancing still moves stores. Expect "cannot apply the committed update" and store `SLOW TX` counts near zero, not tracking the load, and "held proof attempt completed" log lines. Record the numbers in `StabilityReport.md` item 7 and commit.

# Hot-object repair: a write hold for the repair proof

Status: design, approved approach (2026-12-12). Branch: `hot-object-rebuilds`.
Source: Todo.txt item 4, StabilityReport.md item 7.

## 1. Intent

A store that missed an update to an object that is written continuously stays behind on it for as long as the
writes go on. Each write commits with the other stores; the behind store votes abort, fails its apply and is marked
again. Repair finds the ErrorTree entry on every scan but defers it, because a read of a hot object nearly always
reports a writer's lock, and locked parts are deferred. The proof that breaks lock deferrals runs only after
`RepairPolicy.proofAfterDeferrals` (10) deferred passes, about 5 minutes, and even then it must win a lock race
against the writers.

Meanwhile the pool has no failure margin on that object: one more lost store blocks writes to it. That is margin loss
from asynchrony alone (in the stability hunt, a store transfer overlapping a pool creation), which must be fixed.

The user's requirement: **a hot object is a common case, not an exceptional one, so one repair attempt of a hot
object must succeed.** Repeated passes are acceptable only for exceptional circumstances (a store or peer down, a
transaction left unresolved, the metadata pool unreadable), never because the object is busy. Store rebuilds inherit
this: `RebuildingStore` copies a locked object, marks it in the ErrorTree and leaves the rest to repair
(rebuild-process 5.2), so the same mechanism makes a rebuilt store catch up on its hot objects.

## 2. Goals, non-goals, anti-goals

Goals
- A repair pass whose read of an object is lock-deferred completes that object in the same pass, while writes to the
  object continue, unless something exceptional happens.
- The cost is paid only on that rare path: a hot object's writes pause for about one round trip plus a proof commit,
  once per catch-up. Nothing is added per transaction on the hot path (beyond an empty-map check where the store
  admits a prepare).
- Safety arguments stay as they are: the proof (repair-process 8.3) remains the only thing that licenses installing a
  part a read reported locked.

Non-goals
- Starting catch-up from the failed apply instead of the scan. The scan floor (30 s) still bounds how soon a pass
  starts; a separate change may add an earlier trigger.
- The bootstrap tree sweep (repair-process 10.1), which never proves. See 7.
- The alloc-delete collision (Todo item 6) and the other unrelated stability items.

Anti-goals (a failure even if it technically works)
- A hold that can turn a write's outcome: holding may only delay a vote, never abort or change one.
- A hold that can stall writes for long if the repairer dies: holds are bounded by a short limit at every store.
- Trusting a lock-free read without a proof (approach B below), or installing a locked read (approach C).
- A hot-path cost per transaction for this rare case.

## 3. Approaches considered

A. **Write hold plus the existing proof (chosen).** The repairer asks the object's stores to withhold votes of new
   writers of that object for a short, bounded window, waits for in-flight writers to drain, reads, commits today's
   proof transaction (now uncontested), reconciles from the proven read and releases the hold. A withheld vote is
   allowed by Paxos and holds no lock, so the hold is a liveness mechanism only; safety still rests on the proof.
   Cost: one proof transaction per catch-up, a pause of the object's writes.

B. Write hold plus a "settled" read, no proof. Saves the proof transaction, but needs a new safety argument that a
   read with no locks reported reflects every committed write. Rejected: new safety reasoning for a small saving.

C. No peer hold; the behind store parks its own incoming writes of the object, installs the (locked) read and
   replays them. Other writers never slow down, but it installs a locked read, exactly what the deferral rule forbids
   (the content may predate a commit the store never learned, e.g. one it missed while muted). Rejected: riskiest new
   argument.

Also rejected: proving sooner without a hold (fewer passes, or counting per attempt). At 140 writes/s the proof loses
the lock race nearly always, and multiple passes are not acceptable for this case. A whole-object install for a store
that lacks the object entirely is subsumed: the held proof covers it.

## 4. Design

### 4.1 When a hold is used

In `StoreRepairer.repairUpdate` (with `allowProof`), a first reconcile that is lock-deferred (`deferredKeys`
non-empty or `objectLevelDeferred`) escalates **in the same pass** to a held proof (4.3), instead of waiting for
`proofAfterDeferrals` passes. Only if the held attempt fails does the entry fall back to the existing per-pass
deferral counting, which now exists only for exceptional cases. A cold object read while a lock happens to be held
costs one hold and one proof; that is rare and cheap.

`proofAfterDeferrals` keeps its role for the fallback (an exceptional failure of the held attempt); the builder may
lower its default, since the common case no longer depends on it.

Stale passes (the store's own copy busy or changed: 8.2) are handled inside the held attempt (4.3 step 5) rather
than only after `ParkAfterStalePasses` passes.

### 4.2 The hold at a store

A new store-side state per object: zero or more open holds, each `(holdId, admitted: Set[TransactionId],
exempt: Set[TransactionId], expiresAt)`.

- While a hold is open on object O, a transaction with any requirement or update on O at this store (lock-only
  requirements included: `SharedRevisionLock`, key guards, `KeyRevision`/`DoesNotExist` with no operations, a
  `RefcountUpdate`) that is neither admitted nor exempt **withholds its vote** before deciding it: no vote, no locks
  taken, references kept. It is not an abort. When the last hold on O covering it ends (release or expiry), it decides
  its vote as it would have, through the same path a collision wait ends on (`endCollisionWait`).
- **The hold wait is its own wait state, not the collision wait** (my call, from the review). The collision wait
  (`waitingOn`, `collisionWaitStart`) expires after `Tx.CollisionWait` (500 ms) by setting `collisionWaitExpired`,
  which makes the vote abort. A hold wait must never do that: `withholdingVote` gains a third reason (held by a write
  hold), with no timer of its own. It ends only when the holds covering it end, and the vote is then decided fresh,
  so a collision found at that point gets the ordinary collision handling (including its own 500 ms wait).
- Writers stay safe while withheld: the client retransmits its prepare until an outcome arrives and gives up only at
  `TransactionHorizon.clientGiveUp` (22 s), and recovery drivers act only past the horizon. A hold bounded by about
  2 s (below) is well inside both, so the silence cannot turn an outcome.
- **Admitted** transactions pass through. They are the writers already in flight when the hold opened, at any of the
  object's stores (4.3 steps 1 and 2): they must be let through everywhere, or a writer locked at one store would
  wait forever for a vote that the others withhold.
- **Exempt** transactions pass through: the hold's own proof transaction, whose `TransactionId` the repairer
  allocates before opening the hold and names in it. No new field on the transaction description is needed.
- A hold ends at its release, or at `expiresAt` (`WriteHoldLimit`, 2 s: my call, sized so the whole held attempt
  fits, see 4.3), checked on the store heartbeat (1 s by default, so a dead repairer's hold can last up to about 3 s),
  or sooner if the builder adds a timer. Expiry is the fallback for a repairer that died or lost its messages; the
  normal path is release. A `ReleaseWriteHold` or `AdmitWrites` for an unknown hold id is a no-op (the store
  restarted, the hold expired, or the store moved); nothing treats a missing hold as an error.
- A hold is in memory only. A store restart drops its holds; a store close or fail-stop releases them. The holds
  are never persisted, never in the CRL.
- Several holds on one object (two repairers, for two behind stores of it) may coexist. A transaction waits for every
  hold on O that neither admits nor exempts it. A proof is exempt from every hold on the object (my call), so two
  repairers' proofs can only collide with each other. Two stores of one object behind at once is the exceptional case
  (with a 3-wide pool it already leaves writes with no margin at all), so a fallback pass there is acceptable.
- A recovered Tx (driven by recovery, not a client prepare) and commits of already-decided transactions are never
  held: only a vote not yet decided is withheld. A commit that applies is never delayed by a hold. A Tx that already
  decided its vote (and so holds its locks) is unaffected; it is an in-flight writer and is admitted in step 2.
- Cost on the hot path: one empty-map check when a Tx decides its vote.

Why no deadlock: a held transaction holds no locks, so nothing waits for it. Admitted writers pass this hold, so the
drain (4.3 step 3) waits only on transactions this hold does not block (another hold on an object they also write can
still hold them; the drain wait bounds that). The proof is exempt. Every hold expires.

### 4.3 The held proof, step by step

Run by the repairer (on the behind store's host, through its `AspenClient`) for one object O and the parts the first
reconcile deferred:

1. **Open.** Allocate the proof's `TransactionId` P. Send `OpenWriteHold(O, holdId, exempt = {P}, limit)` to every
   store of O's pool (all `width`, including the behind store, so it too withholds votes until it has caught up).
   Each store opens the hold and answers with the transactions that already hold locks on O there or have been
   admitted to vote on it (its in-flight writers of O).
2. **Admit.** Once every store has answered, or once a short bound (`openWait`) has passed and a write threshold has
   (fewer fail the attempt; missing stores are simply not held), send `AdmitWrites(holdId, union of the answers)` to
   every store. A store admits those transactions; any of them it has withheld meanwhile now decides its vote. Waiting
   for every store when they all answer promptly matters: a writer locked only at a store whose answer came last
   would otherwise never be admitted, and the proof would collide with it there. An open answer that still arrives
   after the admit and names writers not yet admitted sends the union again to every store (stores merge admits), so
   those writers are admitted too, and the drain starts over.
3. **Drain.** Each store answers `WritesDrained(holdId)` once no admitted transaction holds a lock on O there (they
   applied or aborted), bounded by the hold limit. Wait for a write threshold of `WritesDrained` from stores **other
   than the behind store**: it holds no locks and votes abort on the proof, so its drain says nothing about whether
   the proof can gather its votes. If fewer than a write threshold of other stores exist, the attempt fails at once.
4. **Read and reconcile.** Take a fresh snapshot and read O again (an ordinary full read, `readObject`), and
   reconcile from it as usual. With the writers drained this read usually reports no locks, and the object then
   completes with no proof at all. The parts to prove are whatever **this** reconcile defers, not the first one's
   (my call): a key locked now but not before is covered, and one that has since drained needs no proof.
5. **Prove what is still deferred** with one proof transaction under id P (my call: all deferred keys' requirements
   in one `update` of O, plus the object-level `RefcountUpdate`/`SharedRevisionLock` if the structural rules accept
   them beside it; if they do not, a second preallocated, exempt id for the object-level proof). Today's `prove`
   runs one transaction per key in sequence, which would not fit the hold for a KV object with several deferred
   keys. Then reconcile from the proven read (`snapshot.proven`), as today, with `awaitSettle` set, so the behind
   store parks the install until its own copy settles. Its admitted writers have drained and nothing new can start
   there while it is held, so the park is short. It stays bounded by `Frontend.RepairSettleWait` (1 s), and the hold
   stays open until the install answers. The snapshot check still applies.
6. **Release.** Send `ReleaseWriteHold(holdId)` to every store, on every outcome (success, failure, timeout). The
   withheld writers vote; the behind store, now current, votes commit and applies.

Failure of any step (too few answers, drain past the limit, a proof abort, a read timeout) releases the hold and
leaves the entry for the next pass via the existing deferral counting: these are the exceptional cases.

The whole attempt (open, admit, drain, read, one proof commit, install) is a few round trips plus one commit, and
should fit inside `WriteHoldLimit` (2 s). The repairer releases early on any failure, and does not start the proof
once `WriteHoldLimit` less a 500 ms margin has passed since the open (it releases and falls back instead), so writers
are not held to the end of the limit for a proof that may not fit. A store's hold expiring
mid-attempt only lets writers through, and the proof then collides and aborts (a failed attempt, safe).

A store that did not answer the open (down, or slow) holds nothing and may have unlisted writers. If it is one the
proof needs for its write threshold, the proof may collide and the attempt falls back. That is a peer being down or
slow, which is exceptional. The attempt needs a write threshold of answers at steps 2 and 3 and does not otherwise try
to match them to the proof's voters.

How the repairer commits a transaction under a preallocated id: a server-internal client hook
(`private[aspen_ddp]` is fine here; this is not an application need) that builds a repair transaction with a given
`TransactionId`. A retransmitted or replayed proof is the same transaction with the same id. Exemption by id alone
is acceptable: ids are random UUIDs.

### 4.4 Why it is safe

- The hold changes no outcome: a withheld vote is allowed (Paxos permits an acceptor to stay silent), the held Tx
  takes no locks, and once the hold ends it votes exactly as it would have. Every existing transaction-recovery and
  requirement argument is unchanged.
- Installing a locked part is licensed only by a committed proof, exactly as in repair-process 8.3. The hold only
  makes the proof likely to commit at once.
- The pin rule, `replaySafe` marking and tracking-off of proofs are unchanged.
- A hold cannot outlive `WriteHoldLimit` (plus heartbeat granularity) at any store, so a dead repairer delays writes
  of one object by at most that.

### 4.5 Messages

New client-to-store messages (`common.network.Message`, `codec.proto`): `OpenWriteHold`, `AdmitWrites`,
`ReleaseWriteHold`, and store replies `WriteHoldOpened(in-flight ids)`, `WritesDrained`. They follow the store's
existing request/response routing (logical addressing to the DataStore). Retransmission and the exact routing are
the builder's (6).

## 5. What changes, where

- `server/store/Frontend` (and `Tx`): hold state per object, withholding new votes, admitting, draining replies,
  expiry on the heartbeat, release on close/fail-stop. Update `server/store/CLAUDE.md` and
  `server/transaction/CLAUDE.md` (a hold is a new reason to withhold a vote).
- `server/repair/StoreRepairer.repairUpdate`, `RepairProofs` (proof with a preallocated id), `RepairPolicy`
  (`WriteHoldLimit`, and possibly a lower `proofAfterDeferrals`). Update `server/repair/CLAUDE.md`.
- Client side: whatever the repairer needs to send the hold messages and to commit a transaction with a given id.
- Docs: `docs/safety/repair-process.md` section 8 (a new 8.4 "Write holds", 8.1/8.3 updated for in-pass
  escalation), section 13/14 if limitations change; `docs/safety/transaction-requirements.md` where vote withholding
  is listed. Settle the safety text there first, as Todo item 4 asks.
- Todo.txt item 4 and StabilityReport.md item 7: mark fixed when done.

## 6. Left to the builder

- Message shapes and routing; retries of hold messages; whether `WriteHoldOpened` carries the in-flight ids or the
  admit round is folded into the open reply some other way.
- Whether the object-level proof fits in the same transaction as the key proofs (else a second exempt id).
- Timer versus heartbeat checking for hold expiry.
- The wait bounds in steps 2 and 3, any lowered `proofAfterDeferrals`, and tuning `WriteHoldLimit` from measurement.

## 7. Tests and verification

- Unit tests (store): a held object withholds new votes and decides them on release and on expiry; admitted and
  exempt transactions pass; a held Tx takes no locks; recovered Txs and commits are never held; close/fail-stop
  releases holds; `WritesDrained` waits for admitted lock holders.
- Repair tests: a lock-deferred first reconcile completes in the same pass under a continuous writer (a
  FastCommitIntegrationSuite-style setup: allocate an object while one store is muted, then write it in a tight loop
  and require the store's entry to complete in one pass). Cover the MissingObject case (no copy) and the
  RevisionMismatch case (a stale copy), DataObject and KeyValue, object level and keys.
- Failure tests: repairer dies mid-hold (the hold expires, writers proceed); proof aborts (hold released, entry
  stays, fallback counting); a peer down (holds a write threshold, still succeeds).
- End to end: rerun `scripts/stability/cluster.sh all` starting the load while rebalancing still moves stores; expect
  the "cannot apply the committed update" and store SLOW TX counts to stay near zero rather than tracking the load.
- Out of scope but noted: the bootstrap store's hot tree nodes in StabilityReport item 7 (`…01:2`, RevisionMismatch).
  If those are the bootstrap pool's own ErrorTree/UnackedCommits nodes, they are repaired by the sweep, which never
  proves, and this design does not reach them; find out which nodes they were before closing item 4.

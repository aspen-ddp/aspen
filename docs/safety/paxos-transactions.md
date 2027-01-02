# Paxos-based transaction resolution: safety specification

This document specifies how a transaction's outcome is decided, delivered and remembered: the store votes, the
Paxos instance among the primary pool's stores that decides an abort, the commit decided by votes, the client's commit learned from votes, the transaction horizon and
forget floor, and expiry. It states the invariants each mechanism establishes and the safety argument that rests on
them. Paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/` unless they start with `docs/`. Code is cited as
`path/File.scala` plus the symbol.

Designs: `docs/superpowers/specs/2026-11-16-client-1rtt-commit-design.md` (votes to the client, abort-certain tallies,
expiry rules A-G), `2026-12-20-vote-decided-commit-design.md` (commit decided by votes, Accept carries abort only), `2026-11-13-transaction-horizon-design.md` (horizon, forget floor, status cache, expiry),
`2026-11-09-replay-pins-design.md` and its addendum (pins, late commits, prefer-abort, applied stubs),
`2026-11-08-traceless-commits-design.md`, `2026-11-07-per-device-crl-and-commit-ordering-design.md`.

Related safety documents (not duplicated here): `crash-recovery-log.md` (the CRL interface, applied stubs, admission),
`transaction-requirements.md` (requirement checks, locks, commit-in-flight ordering, description validation),
`transaction-recovery.md` (driver and participant recovery, finalizers, the missed-update marker and UnackedCommits
entries), `repair-process.md`, `rebuild-process.md`, `systemic-loss-protection.md`.

Contents: 1 model; 2 protocol overview; 3 invariants; 4 messages; 5 normal-case flow; 6 voting; 7 the driver;
8 persistence ordering; 9 commit application and finalization; 10 edge cases, the horizon and expiry; 11 failure
scenarios; 12 accepted limitations; open weaknesses (last).

---

## 1. Model

### 1.1 Participants

| Role | Who | Notes |
|---|---|---|
| Client | `client/internal/transaction/ClientTransactionDriver`, `SimpleClientTransactionDriver` | Builds the `TransactionDescription` (txd) and each store's object data, sends prepares to every store of every referenced pool, retransmits until the leader's outcome or the give-up point. Learns a commit from the stores' votes (P-VC), never an abort. Not a Paxos participant. |
| Primary pool | the pool of `txd.primaryObject` | Chosen in `TransactionBuilder.buildTransaction` as the object requirement whose pool IDA is greatest (`maxBy(poolIDAMap)`). Its `w` stores are the Paxos acceptors; its IDA's `writeThreshold` is the quorum. |
| Secondary pools | the other pools the txd references | Their stores vote on their own objects and run an `Acceptor` like any Tx, but are not acceptors: the driver feeds only primary-pool promises to its `Proposer` (`TransactionDriver.isValidAcceptor`) and sends `TxAccept` only to `txd.primaryObjectDataStores`. |
| Designated leader | primary-pool store `txd.designatedLeaderUID` | Chosen by the client among stores believed online (`client/internal/transaction/DesignatedLeader`). Its first driver, created by the client's prepare, is the normal-case proposer and learner. |
| Recovery driver | any store whose `Tx` is idle | `Store.heartbeat` drives a Tx idle for more than `Host.txHeartbeatTimeout` (5 heartbeats); `server/SimpleDriverRecoveryMixin` drives one idle for more than the factory's `failedDriverDuration` (`2 * maxDelay`, 6 s in production). Same `TransactionDriver` class. A driver on a secondary-pool store is learn-only (7.6). |
| Store-side participant | `server/transaction/Tx`, one per transaction per store, inside the store's `Frontend` | Owns the acceptor, the vote, the requirement locks and commit application. |

Every `Store`, `Frontend` and `Tx` method runs on that store's executor (`server/CLAUDE.md`); `TransactionDriver`s keep
their own lock and run on timer threads.

### 1.2 Identifiers and values

* `ProposalId(number: Int, peer: Byte)`, ordered by number then peer (`common/paxos/ProposalId`). `peer` is the
  proposing store's pool index (`TransactionDriver.proposer`), which fits a non-negative byte because every IDA's
  width is at most `IDA.MaxWidth` (127). The client's prepare carries
  `ProposalId.initialProposal(designatedLeaderUID) = (1, L)`.
* Paxos values are `Boolean` (true = commit), but only abort is ever proposed or accepted: a commit is decided by votes
  (7.2), so `TxAccept` carries no value and an acceptor's accepted state is "accepted abort at proposal id p". Store votes are `TransactionDisposition` {`Undetermined`, `VoteCommit`,
  `VoteAbort`}; outcomes are `TransactionStatus` {`Unresolved`, `Committed`, `Aborted`}.
* `StoreIncarnation` names one life of a store's data (`Frontend.incarnation`); prepare replies carry it
  (`TxPrepareResponse.incarnation`), and the driver records it per store for the finalizer's UnackedCommits entries
  (`TransactionDriver.recordIncarnation`; a store reporting two incarnations is recorded as unknown for good).

### 1.3 Quorum arithmetic

The acceptors are the primary pool's stores `0..w-1`, quorum `t = writeThreshold`. `Proposer` and `Learner` require
`t >= w/2 + 1`, and the IDA constructors enforce a majority write threshold for Replication, ReedSolomon and
RandomAccessReedSolomon (`common/ida/IDA`). Each changed pool also has a read threshold `r =
consistentRestoreThreshold` (a majority, never `restoreThreshold`), and `majority <= r <= t <= w`, so `t + r > w`.
Any two write quorums intersect, which both Paxos and the "two conflicting transactions cannot both reach `t` commit
votes on one object" argument rely on.

### 1.4 Timers and constants

| Constant | Value | Where |
|---|---|---|
| Horizon | 20 s on `txd.startTimestamp.wallTime` against the host's wall clock | `common/transaction/TransactionHorizon.Horizon` |
| `MaxStartLead` | 2 s | `TransactionHorizon.MaxStartLead` (= `Frontend.MaxStartLead`) |
| Client give-up | horizon + `MaxStartLead` (22 s) on the client's HLC wall time | `TransactionHorizon.clientGiveUp`, `SimpleClientTransactionDriver.pastGiveUp` |
| Status cache life | horizon + `MaxStartLead` + 8 heartbeats (30 s), after the last write; at most 4 M entries | `TransactionHorizon.statusCacheDuration`, `Host.txStatusCacheDuration` (asserted by `Host.checkStatusCacheDuration` to be at least horizon + `MaxStartLead` + `txHeartbeatTimeout` + one heartbeat), `TransactionStatusCache.DefaultMaxEntries` |
| Expiry margin | `MaxStartLead` + `txHeartbeatTimeout` + one heartbeat (8 s) | `Frontend.expiryMargin` |
| Host heartbeat / `txHeartbeatTimeout` | 1 s / 5 s | `cmdline/Main`, `Host.txHeartbeatTimeout` |
| Driver retransmit | first send after 100 ms for the designated leader's first driver, after a random delay below 200 ms for every other (its constructor starts a new round); then every 3 s (`maxDelay`); backoff on a new round doubles up to 3 s, random delay below it | `SimpleTransactionDriver`, `cmdline/Main` |
| Client retransmit | 1 s | `cmdline/ClientSession`, `SimpleAspenClient` |
| Prefer-abort wait | 5 s from the Tx's creation | `Frontend.MissingDataWait` |
| Collision wait | 500 ms, checked at the store heartbeat: a wait for a lock holder built on or a `SharedRevisionLock` holder, or for a colliding commit waiting in lock order | `Tx.CollisionWait` |
| UnackedCommits lookup stall warning | 5 s | `Frontend.UnackedLookupTimeout` |
| Prepare-response cache (no driver yet) | 10 s, 1000 transactions | `Store.prepareResponseCache` |
| Acceptor-since margin | 10 s | `server/rebuild/RebuildingStore.AcceptorSinceMargin` |
| Join ceiling | renewed every 250 ms to now + `MaxStartLead` + 1 s | `server/host/JoinCeiling` |
| Finalizer retry | 1 s doubling to 60 s; stall alarm after 60 s | `TransactionDriver.finalizerRetryDelay`, `FinalizationStallAfter` |
| Missed-update `errorTimeout` | 2 s | `client/internal/transaction/MissedUpdateFinalizationAction` |

---

## 2. Protocol overview

The client sends `TxPrepare((1, L), from = L, fromClient = true)` with each store's object slices to every store of
every referenced pool. Each store loads its objects, decides its vote, takes the requirement locks of a commit vote,
saves the txd, its data, its vote and its acceptor state (`promised = (1, L)`) to its device's CRL, and only when that
save is durable sends a `TxPrepareResponse` (promise plus vote) to the leader and a `TransactionVote` to the client.

* **Client commit in one round trip.** The client completes `Committed` once every referenced object has its pool's
  `t` `VoteCommit`s (`ClientTransactionDriver.commitCertain`). Votes are durable and immutable, so commit is then the
  only possible outcome (P-VC). The client never learns abort from votes.
* **Stores learn a commit from the tally, an abort by Paxos.** The leader tallies the votes. On a commit-certain tally
  it resolves at once: `TxResolved(commit)` to every store and `TransactionResolved` to the client, with no Accept
  round, since the durable votes already make commit the only outcome (P-VC). On an abort-certain tally it sends
  `TxAccept((1, L))` (abort) to the primary pool, its `Learner` sees `t` `Accepted`, and it sends `TxResolved(abort)`.
  On commit it runs the FinalizationActions and then sends `TxFinalized` and `TransactionFinalized`; on abort it
  finalizes at once.
* **Recovery.** Any store whose Tx goes idle drives it. Store-side drivers send data-less, prefer-abort prepares
  (6.2), propose abort only on an abort-certain tally (P7a), and otherwise wait or re-propose a value their promise
  quorum reports.
* **Bounded memory.** Stores forget a transaction (an abort's CRL record at resolution and its Tx at the `TxFinalized`
  its driver sends with it, a commit at `TxFinalized`, the host status cache after 30 s). The forget floor makes a store refuse every prepare for a transaction it may have forgotten
  (10.10), so no transaction is ever decided twice. A Tx left without an outcome past the horizon plus the margin
  decides from its peers' status (expiry, rules A and C-G).

Why commit skips the Accept: a commit-certain tally is a fact about durable, immutable votes, which every later
observer (driver, client, expiry) reaches the same way, so an Accept round adds a CRL write per primary store and a
round trip during which the voters keep their locks, and decides nothing. Abort still needs Paxos: an abort-certain
tally excludes commit, but abort must also be chosen once, durably, so that no later round can commit over it; a
store's abort vote is not that. So Paxos here is an ordinary single-decree instance whose only proposed value is
abort (P2, P8), and commit and abort exclude each other through the tally classes (L1, P-VC). `Acceptor.receiveAccept`
accepts at any id at or above its promise; safety does not rest on any round rule. Do not reason with "aborts need
round 2" or "recovery always aborts": neither is true. Use P-VC and P7a.

---

## 3. Invariants and guarantees

Each is a property that must hold, with where the code establishes it. Items marked **(assumption)** rest on timing or
state retention rather than on the Paxos machinery.

**P1 Quorum intersection.** The acceptor set is the primary pool's `w` stores and every quorum has size `t >= w/2+1`
(1.3).

**P2 Proposal-id uniqueness.** Two proposers never use one `ProposalId` with different values. Only primary-pool stores
propose (`TransactionDriver.mayPropose`), so the pool index identifies the proposer. Only the designated leader's first
driver, the one its client's prepare creates the Tx with (`Store.driveTransaction(initialProposal = true)`), uses
`(1, L)`. Every other driver calls `nextRound` in its constructor (`SimpleTransactionDriver`), starting at round 2 or
above the highest id its own store's acceptor promised or accepted (`TransactionDriver.Start.highestSeen`,
`Tx.highestProposal`). Residuals: a restarted store-side driver of round 2 or more may repeat an id it used in an earlier
life that its own acceptor never saw; and a rebuilt designated leader, whose client prepare for a T started before its
`acceptorSince` creates a muted Tx, still has its Store start a driver at `(1, L)`, the id its old incarnation may have
used. Two such proposers tally the same immutable votes (7.2): a store sends at most one vote value in all its lives
(nothing before durability, 6.4), the rebuilt store's own vote is absent from the new tally, and the classes of 7.2 are
monotone in the votes, so they propose the same value; a restarted host refuses every transaction it may have
forgotten (10.10). P2 is load-bearing because an acceptor accepts an Accept whose id equals its promise. Since every
Accept carries abort, two same-id proposers could only ever send the same value; P2 still keeps the Learner's count
per id meaningful.

**P3 Acceptor durability.** A `Promise`, `Nack` or `Accepted` is sent only after the acceptor state that justifies it
(`promised`, `accepted`) is durable in the device CRL together with the txd, the store's object data and its vote:
`Tx.answerPrepareAsAcceptor`, `Tx.sendDelayedPrepare` (a prepare answered once the objects load) and
`Tx.receiveAccept` send from the completion handler of `crl.save`, which runs only once the entry is durable
(`crash-recovery-log.md`). Handlers run on the CRL's completion thread and only send messages built before the save;
the state changes a save completes (`Tx.voteDurable` in `Tx.saveState`, the release of a commit held for adopted data
in `Tx.saveAdoptedData`, the continuation of `Tx.persistWithoutUpdateOf`) are posted to the store's executor. A CRL that
fails or shuts down runs no handler of an unwritten entry (`CrlFailed`, `CrlClosed`), so no response follows it.

**P4 Vote immutability.** A store's non-`Undetermined` disposition is decided once (`Tx.determineDisposition` decides
only while `Undetermined`) and never recomputed while the Tx lives. A recovered Tx keeps its persisted vote
(`Tx.completeLoad` skips the decision for a recovered Tx with a vote). A Tx frozen past expiry decides no vote at all
(`Tx.undecidedFrozen`).

**P5 Vote and promise are one durable record.** The disposition travels in the same `TxPrepareResponse` as the promise
and is saved in the same `TransactionRecoveryState`. A vote any driver or client has seen survives any crash of its
store.

**P6 Every commit rests on durable commit votes, a proof, or an expiry rule.** Commit is concluded in four ways:
* a driver's tally, with or without a proof: every object has at least its pool's `t` `VoteCommit`s in the current
  round (7.2), resolved at once without an Accept;
* a late commit: a proof plus a post-proof quorum showing no commit vote, or a late message (10.5);
* an expiry commit (10.10, rules A, F), which resolves T at every store without a Paxos round, its driver then
  finalizing it;
* the client's conclusion from votes (P-VC), on the same test the tally uses.

**P7 Abort is a valid free choice for Paxos.** If no value has been chosen any proposer may propose abort: an abort
applies nothing.

**P7a Abort is proposed only on an abort-certain tally.** P7 is not enough once clients learn commit from votes: P-VC
also forbids an abort while every object may still reach `t` commit votes. A driver's local proposal is abort only
when some object is abort-certain (`w - a < t`, `TransactionDriver.receiveTxPrepareResponse`). Otherwise
`Proposer.proposalValue` re-proposes an accepted abort its promise quorum reports, or the driver waits. An undecided
tally never proposes abort, past expiry included; such a T ends by expiry (10.10). TransactionDriverSuite "an
undecided tally never proposes abort", "an abort-certain tally still proposes abort".

**P-VC Vote-decided commit.** If every object of T has `t` commit votes (its pool's write threshold), commit is T's
only possible outcome; recovery and expiry abort or discard T only where that cannot be the case. The client relies on
it: it completes `Committed` on those votes alone (`ClientTransactionDriver.receive(vote)`, `commitCertain` over
`txd.allReferencedObjectsSet`, the set the driver tallies). Why it holds:
* Votes are durable before they are sent, to the leader or to the client: `Tx.sendPrepareResponse` runs only in the
  completion handler of the CRL save that holds the vote. They are immutable (P4) and recovered with the Tx. A rebuilt
  store loses its vote but is muted for T and reports itself `amnesiac`, never a non-voter (10.10).
* A store never casts a second vote: while it holds T's Tx its vote stands, and once it forgot T it refuses every
  prepare for T (the rejoin invariant, 10.10).
* A store has one vote, so `c >= t` commit votes leave at most `w - t` abort votes on that object and no tally is
  abort-certain. By P7a no driver proposes abort, so no abort is ever accepted (lemma L1, 10.10); Paxos, whose only
  value is abort, chooses nothing, and every driver that tallies a quorum of these votes resolves commit.
* Expiry discards only by rules C, D and E, each of which rules out a commit-certain tally or loses the data (10.10).
  10.12 audits every other way T can end as abort.
* Two conflicting transactions cannot both have `t` commit votes on one object: commit votes take locks (P12) and `t`
  is a majority.

**P8 Single outcome.** At most one of {commit, abort} is T's outcome. Paxos among the primary pool's acceptors
chooses abort or nothing: every Accept carries abort (7.2), given P1-P3 and that the acceptor state of a possibly
chosen abort is still held by a quorum-intersecting set (P9). Commit is decided by a commit-certain tally (or a proof
or an expiry rule, P6), never by Paxos. The two exclude each other: an accepted abort exists only where some object's
tally was abort-certain (L1), which no commit-certain tally, proof or expiry commit can coexist with (P-VC, 10.12).
The proposer proposes an accepted abort reported in its promise quorum before it falls back to its local proposal
(`Proposer.proposalValue`), which can itself only be abort.

**P9 Outcome-evidence retention (assumption).** The state an outcome rests on is retained while it can matter: a
commit's votes, an abort's accepted value. A committed Tx's CRL record, with its vote, and its in-memory acceptor live
until `TxFinalized` (or a late outcome, or an expiry conclusion). An aborted Tx's CRL
record is deleted at resolution (`Tx.resolvedAndAllObjectsLoaded` -> `Frontend.deleteTransactionState`), releasing
its CRL admission, but its in-memory Tx lives until `TxFinalized` (`Tx.stateDeleted`). It saves nothing more: a
prepare, an accept or a held prepare response is answered with `TxResolved(committed = false)` to the proposer
(`Tx.answerResolved`), never a promise or acceptance. That is sound because the abort is the chosen value, and an
acceptor that promises and accepts nothing can help choose no other. After a store forgot T, safety is carried by the forget floor: the
store refuses every prepare for T it may have forgotten (10.10), so no driver ever counts the fresh state of an
acceptor that forgot T. A committed T's record may be replaced by an applied stub, which carries no Paxos state, only
"this store holds T's update" (9.1).

**P10 Only the decided outcome is announced.** A driver sends `TxResolved`, `TransactionResolved` and `TxFinalized`
only after a commit-certain tally of its current round (commit, `TransactionDriver.receiveTxPrepareResponse` ->
`onResolution`), after its `Learner` saw a quorum accept one proposal id (abort, `receiveTxAcceptResponse`), or after another party's resolution reached it (`receiveTxResolved`, `receiveTxFinalized`), or on a
late commit (`resolveLate`, 10.5). Three further sources exist: a status-cache relay (`Store.handleTransactionMessage`),
which repeats an outcome a real resolution recorded; a Tx whose aborted state was deleted (`Tx.answerResolved`, P9),
which repeats the abort it learned; and an expiry commit (`Frontend.decideExpiry`), which sends `TxResolved(commit)`
under rules A, F. A store may send a `TxResolved(proof = true)` (P15), which is not an outcome.
Receivers trust every non-proof `TxResolved`.

**P11 Application only on resolution.** A store applies T's update only on a non-late `TxResolved(true)`, a non-late
`TxFinalized(true)`, a found UnackedCommits entry naming its incarnation or none (`Tx.unackedCommitFound`), or a late
commit reaching its own undecided commit vote whose entry is found so (`Tx.lateCommit`). Never on its own vote, an Accept or a
proof: a prover applies nothing (`Tx.applyNothing`). Never at a store holding an applied stub for T, owed nothing by
its entry (`notOwedHere`), or whose Tx was recovered without a commit vote (`recoveredNonVoter`): `Tx.doCommit` applies
nothing and reports T's changed objects in `TxCommitted` (9.1).

**P12 Commit-vote locks.** From the moment a store votes commit until it learns the outcome, T's requirements hold
locks on the store's object states (`Tx.lock`), and a vote that grows a KeyValue object reserves that growth with them
(`ObjectState.sliceReservations`, counted by every other size check), including after a restart: a recovered commit
vote re-takes them, and the Frontend holds all transaction messages until every recovered transaction with objects
here has loaded them and completed its load (`Frontend.recoverTransactions`, `recoveredTransactionLoaded`, `holding`); a recovered Tx that does not relock completes
its load only after every recovered commit vote has relocked, so lock order (9.1) sees every holder. A recovered commit
vote whose saved status restores Committed relocks too, and holds its locks and reservation until it applies. A Tx
created after its outcome is known (`Tx.outcomeDecided`), a live Tx whose resolution arrived before its objects
loaded, a restored abort, and a recovered Tx without a commit vote
take none. Details: `transaction-requirements.md` R13.

**P13 Object data lives in the CRL until the backend commit succeeds.** `crl.dropTransactionObjectData` runs only once
every issued backend commit completed without error (`Tx.allObjectCommitsComplete`). A failed backend commit keeps
the record, with its data, for the life of the loaded store, and the store's `TxCommitted` sets `keptForReplay`
(`Tx.keptForReplay`), so the finalizer gives it an UnackedCommits entry although it reported, and after a reload its
recovered vote, which learns T late, re-applies T through that entry, retrying the commit, instead of applying
nothing. Data
adopted from a later prepare is saved before a commit applies it (`Tx.adoptedDataUnsaved`, `saveAdoptedData`).

**P14 Finalization ordering.** A driver sends `TxFinalized(commit)` and `TransactionFinalized` only after every
FinalizationAction completed (`FinalizerRunner.start`; a failed finalizer is restarted, never skipped).
`TxFinalized(abort)` is sent at resolution. A store deletes a committed T's CRL record only after `TxFinalized` and its
backend commits (`Frontend.transactionFinalized`). A commit `TxFinalized` carries `owed`: the stores the finalizer's
marker handed UnackedCommits entries off for, set with the finalization and empty for aborts and late commits
(`TransactionDriver.onFinalized(committed, owedStores)`). A store named there replaces its record by an applied stub.
A driver reached by another driver's non-late commit `TxFinalized` cancels its own finalizer and finalizes at once with
the received `owed` plus the stores its own markers had handed off (`FinalizerRunner.handedOffStores`, `FinalizerRunner.failedHandedOff`). Its entries
may then become durable after its `TxFinalized`; the ordering holds for the first finalizer to complete, and the
repair scan allows for the rest.

**P15 Proof of commit is sound.** If an object a store hosts shows revision `ObjectRevision(txid)` (or, for a
KeyValueUpdate without a required revision, some entry holds both T's revision and T's start timestamp), T committed,
because only an applied commit writes it (`server/store/RequirementsApplyer.appliedBy`). The timestamp is needed
because a TKVL move carries a key's revision into another object at the mover's strictly later timestamp
(transaction-requirements 2.6). A Tx on the abort path whose acceptor is memoryless
(`Tx.mayProve`: nothing accepted and no Paxos state recovered) and whose objects show the update sends its proposer a
`TxResolved(committed, late = false, proof = true)` instead of a vote (`Tx.proveCommitted`). The proof is not an
outcome: the driver stops proposing abort and starts a post-proof round (10.5); stores ignore proofs. A proof is not
available for traceless changes (refcount-only, key deletions, a KeyValue allocation whose entries are all carried)
or when later transactions overwrote the revision.

**P16 Pin rule.** Every client transaction carries a pin, a write that invalidates its own requirement once applied,
or is marked `Transaction.replaySafe(reason)`; `TransactionBuilder` fails one without with `UnpinnedTransaction`
(`common/transaction/Pins`), and stores check the same rule from the description (`DescriptionValidator`, 6.5). After
a pinned T commits, at most `w - t` stores of the pinned object both hold the pre-T state and do not know T, so a
replay cannot gather `t` commit votes on it. Under the forget floor a replayed or delayed client prepare reaches a fresh
Tx only inside the window in which every store that knew T still remembers it (10.10); the pin rule decides replays
inside that window, for stores that never saw T.

**P17 Status cache (assumption on retention only).** The host-wide `TransactionStatusCache` remembers each transaction's
`Entry(status, finalized, late)` for 30 s after its last write, at most 4 M entries. Stores answer prepares for
transactions found there with `TxResolved`/`TxFinalized` instead of running Paxos (`Store.handleTransactionMessage`,
the finalized relay), and ignore a prepare for a finalized transaction they do not hold (`Frontend.receivePrepare`).
What an entry says is relied on:
* as late-commit evidence: a finalized committed entry is relayed as a late `TxResolved` and a late `TxFinalized`
  (`late = entry.late || entry.finalized`), so a replay's driver runs no finalization actions and stores apply the
  commit only where it is owed (10.5);
* as finalization evidence: a finalized entry makes a store ignore a prepare for a transaction it does not hold, so no
  fresh Tx takes locks or re-applies a blind write.

Both are sound because an entry becomes finalized only from a real `TxFinalized` or a late outcome (proofs and found
UnackedCommits entries record nothing), and `updateStatus` is monotone, atomically: `finalized` and `late` are sticky,
a resolved status never reverts to `Unresolved`, an abort never replaces a commit, and a commit replacing an abort
takes only its own flags. An opposite outcome is logged as a split decision and counted (`splitDecisions`). The cache
is not relied on for retention: an entry that expires, is evicted or dies with its host belongs to a transaction
below the forget floor, whose prepares are refused (10.10). A wrong entry is a safety fault; a missing one is not.

**P18 Client outcome.** The client completes with the first of: a `TransactionResolved` or `TransactionFinalized`,
the commit-certain vote set (P-VC), or `Unknown` at the give-up point. A store's first vote is kept; a different later
one is logged and ignored. Abort and `Undetermined` votes complete nothing. A disagreeing later outcome is logged as a
split decision while the driver is registered: `TransactionManager` keeps a driver until it is `stopped` (the leader's
outcome or the give-up), so a leader's abort after a vote completion is logged. After a vote completion
`SimpleClientTransactionDriver` keeps retransmitting, so a leader that missed the client's prepare still gets a driver
started. A client can see `Committed` before any store has learned or applied it.

**P19 First resolution wins.** `Tx.resolved`, `Tx.receiveFinalized`, `TransactionDriver.onResolution` and the client
keep the first outcome. A conflicting second one is logged as an error and counted in the host status cache's
`splitDecisions` (`Tx.reportConflictingOutcome`, `TransactionDriver.splitDecision`, `TransactionStatusCache.updateStatus`).
A driver that resolved commit ignores an abort `TxFinalized` and keeps finalizing (Committed wins, as in the cache).
Its store keeps it: `Store.handleTransactionMessage` drops a driver on `TxFinalized` only once the driver is finalized
(`TransactionDriver.isFinalized`), so heartbeats, stall reports and `Store.close` still reach it, and its own
`TxFinalized`, which it also sends to its store, removes it.

---

## 4. Messages

| Message | From -> to | Carries | Notes |
|---|---|---|---|
| `TxPrepare` | client or driver -> every store of every referenced pool | txd, proposal id, this store's object updates (client only), `fromClient` | `from` always names the proposer store, the leader for a client prepare. |
| `TxPrepareResponse` | store -> `m.from` | `Left(Nack(promised))` or `Right(Promise(lastAccepted))`, disposition, collisions, incarnation | Sent only after the save holding it is durable. |
| `TransactionVote` | store -> originating client | `VoteCommit` or `VoteAbort` | Sent with every prepare response, promise or nack, from the same save handler (`Tx.sendPrepareResponse`). Never by a muted or frozen Tx (they send no prepare response), never for `Undetermined` or a proof. |
| `TxAccept` | driver -> primary-pool stores | proposal id | Always abort: a commit is resolved without one (7.2). Built only in `TransactionDriver.sendAcceptMessages`; never by a learn-only driver. |
| `TxAcceptResponse` | acceptor -> driver | `Nack` or `Accepted` | After the save. |
| `TxResolved` | driver (commit on a commit-certain tally, abort once a quorum accepted) -> every store plus `notifyOnResolution`; store -> proposer (proof, a deleted abort's answer); store -> itself and the prepare's sender (relay of a resolved cache entry, 10.2); expiring store -> every store (expiry commit) | `committed`, `late`, `proof` | A proof is meant for drivers only. |
| `TransactionResolved` / `TransactionFinalized` | driver (or a store's finalized relay) -> originating client | `committed` | |
| `TxCommitted` | store -> its `lastProposer` | object ids this store could not apply, `keptForReplay` | After the store's backend commits complete. `keptForReplay`: the store keeps T's CRL state past `TxFinalized` (P13), so the finalizer gives it an UnackedCommits entry. |
| `TxFinalized` | driver -> every store; store relay -> proposer | `committed`, `late`, `owed`, `startTimestamp` | `owed` empty for aborts, late commits and relays; `startTimestamp` lets a store with no Tx write a stub. |
| `TxHeartbeat` | driver -> every store | | Resets a Tx's idle timer only from a primary-pool sender (`Tx.fromProposer`). |
| `TxUnknownStore` | router -> sender | | The addressed store is not on this host; the driver drops its endpoint cache (`TransactionDriver.receiveTxUnknownStore`). |
| `TxStatusRequest` / `TxStatusResponse` | expiring Tx -> every other store of T, and back | request id, `startTimestamp`; reply `Option[TxStatus]` (status, finalized, late, `holdsAcceptorState`, `acceptedAbort`, `votedCommit`, `amnesiac`), `None` = "unknown" | 10.10. |

The network may lose, delay, duplicate and reorder messages (the QUIC plugin drops messages over its send budget);
Paxos and the retransmit loops tolerate all of it.

---

## 5. Normal-case flow

Notation: client `C`; primary pool stores `P0..P4`, leader `L = P2`, `t = 3`; one secondary-pool store `Q0`.

```
 C                P0   P1   P2(L)  P3   P4        Q0
 |-- TxPrepare(1,L) data_i, fromClient, from=L -->  (to every store, in parallel)           (hop 1)
 |                 each store: load objects, check requirements, take locks (commit vote),
 |                 crl.save{txd, data, vote, promised=(1,L)}; ON DURABLE ->
 |                 +----+----+----->L<---+----+----+   TxPrepareResponse(Promise(None), vote)  (hop 2)
 |<----------------+----+----+------+----+---------+   TransactionVote(vote), same handler      (hop 2)
 |  C: every object has t VoteCommits -> Committed (abort is never learned here)
 |                                  L: the client's prepare creating the Tx at L started the
 |                                     driver; tally votes at its promise quorum
 |                                  commit-certain: resolved(commit) at once, no Accept round
 |<--- TransactionResolved(commit) - L                                                         (hop 3)
 |                 <-- TxResolved(commit) -- L ----> all stores incl. Q0
 |                                  abort-certain only: setLocalProposal(abort), then
 |                 <-- TxAccept((1,L)) ---- L ----->  (abort; primary pool stores only)        (hop 3)
 |                 each acceptor: receiveAccept; crl.save{..., accepted=(1,L)}; ON DURABLE ->
 |                 +----+----+----->L   TxAcceptResponse(Accepted)                             (hop 4)
 |                                  L: Learner has t Accepted at (1,L) -> resolved(abort)
 |<--- TransactionResolved(abort) -- L, TxResolved(abort) -> all stores                        (hop 5)
 |                 commit: unlock, apply in memory, backend commit, drop CRL data, then
 |                 +----+----+----->L   TxCommitted(errors)
 |                                  L (commit): run FinalizationActions; when all complete:
 |<--- TransactionFinalized -------- L
 |                 <-- TxFinalized(v, owed) -- L ----> all stores: forget Tx, delete CRL record or stub it
```

| # | Step | Code |
|---|---|---|
| 1 | Client builds the txd: `startTimestamp = HLCTimestamp.now`, primary object, designated leader, `originatingClient`. | `TransactionBuilder.buildTransaction` |
| 2 | Client sends the prepares and retransmits all of them every 1 s until the leader's outcome or the give-up point; a transaction already past give-up at `begin()` is never sent. | `ClientTransactionDriver.sendPrepareMessages`, `SimpleClientTransactionDriver.tick` |
| 3 | Store entry: `Store.receiveTransactionMessage` applies CRL admission to prepares of unseen transactions and to prepares bringing uncounted data (`Frontend.admitPrepare`), dropping a `Full` or `Oversized` one without a reply (10.2). `Store.handleTransactionMessage` answers from the status cache (10.6) and, at the designated leader, starts a driver unless T is finalized in the cache, starts too far ahead, or is refused below the floor. The Frontend then finds or creates the Tx. | `Store.handleTransactionMessage`, `Frontend.receivePrepare` |
| 4 | New Tx: reads its hosted objects; once loaded, `completeLoad` decides the vote and locks. | `Frontend.createTx`, `Tx.completeLoad` |
| 5 | The prepare is answered: `acceptor.receivePrepare` in memory, `crl.save`, then `TxPrepareResponse` to `m.from` and `TransactionVote` to the client. Before the objects load the response is held (`delayedPrepare`). | `Tx.answerPrepareAsAcceptor`, `sendDelayedPrepare`, `sendPrepareResponse` |
| 5a | Client keeps each store's first vote; completes `Committed` on a commit-certain vote set. | `ClientTransactionDriver.receive(vote)` |
| 6 | Leader driver takes responses for its current id only, records each vote, feeds primary-pool promises to its `Proposer`, and at a promise quorum tallies: commit-certain resolves commit at once (step 10); abort-certain sets the local proposal (abort) and queues the Accept. | `TransactionDriver.receiveTxPrepareResponse` |
| 7 | Abort only: `TxAccept` to primary-pool stores not yet in `acceptedPeers`. | `sendAcceptMessages` |
| 8 | Abort only: acceptor `receiveAccept`, `crl.save`, then `TxAcceptResponse`. A muted or frozen Tx ignores the Accept; one for an unknown Tx is dropped. | `Tx.receiveAccept` |
| 9 | Abort only: `Learner.receiveAccepted` counts distinct peers at the highest id; at `t` abort is chosen. | `common/paxos/Learner` |
| 10 | `onResolution`: commit starts the finalizer; abort finalizes at once. `TxResolved` to every store plus `notifyOnResolution`; `TransactionResolved` to the client. | `TransactionDriver.onResolution` |
| 11 | Stores apply or abort (9.1). | `Tx.resolved`, `resolvedAndAllObjectsLoaded` |
| 12 | The finalizer completes: `onFinalized(true, handedOffStores)` sends `TxFinalized` to every store and `TransactionFinalized` to the client; the driver shuts down. | `FinalizerRunner.start`, `onFinalized` |
| 13 | Store `TxFinalized`: the Tx is forgotten, the cache entry marked finalized, the CRL record deleted or stubbed once the backend commits are done. | `Tx.receiveFinalized`, `Frontend.transactionFinalized` |

The abort path sends `TxFinalized` (and `TransactionFinalized`) before the `TxResolved` messages, since `onFinalized`
runs inside `onResolution`; the order does not matter, because a `TxResolved` for a transaction the store no longer
holds only updates the monotone cache. In the commit case a fast finalizer's `TxFinalized` may replace the queued but
unsent `TxResolved` (`queueTxMessages` logs it); `TxFinalized(commit)` implies resolution at the store.

---

## 6. Voting

### 6.1 What a store votes on

A Tx considers only the requirements of objects it hosts plus non-object requirements (`Tx.requirements`). Its vote is
decided in `Tx.determineDisposition`, in this order:

0. Frozen (T past expiry by the store's clock) with the outcome unknown here and not muted: nothing is decided, and any
   wait ends. The Tx stays a non-voter for good.
1. Muted (a rebuilt store and T started before its `acceptorSince`, or T started too far ahead of the host's clock,
   10.10): `VoteAbort`, never sent. Requirements are not checked and no locks are taken. It proves the commit if an
   object shows the update, and is otherwise forgotten unanswered once its objects load (`Frontend.forgetMuted`).
2. Outcome known (a resolution that beat its object loads, or a resolved status-cache entry when the Tx was created,
   `outcomeDecided`): `VoteAbort` with `OutcomeKnown`, requirements unchecked. No outcome rests on the vote, and a Tx
   that knows its outcome takes no locks, so it gives no commit vote: every `VoteCommit` holds its locks until it
   applies. A commit still applies here as a non-voter's does.
2a. No client prepare seen (prefer-abort, 6.2): `VoteAbort` with `NoClientPrepare`, requirements unchecked, once the
   wait for the client's prepare is over. It still proves the commit if an object shows it.
3. Invalid description (6.5): `VoteAbort` with `InvalidDescription` for every object.
4. A hosted object whose earlier backend commit failed or that was poisoned (`BackendCommitFailed`), or that a
   rebuilt store's inherited votes may lock (`InheritedVoteLock`, 10.10): `VoteAbort`.
4b. A live, undecided vote (not recovered, outcome unknown) on a hosted object under a write hold that neither admits
   nor exempts it (`Frontend.writeHeld`, repair-process 8.4): the vote is withheld, no locks taken and nothing
   checked, with no timer, until the hold changes (admit, release or expiry); the vote is then decided afresh. Time
   held counts toward no collision-wait or lock-order timer. An abort for an expired lock-order wait (step 5) is
   decided before this test.
5. A hosted object with a commit in flight or held for its turn (`Frontend.hasPendingCommit`), or changed by a committed
   Tx waiting to apply in lock order (9.1) that would wait for this vote (`Tx.lockOrderBlocked`, `wouldWaitFor`: the
   vote changes an object the waiter changes, and its locks collide with the waiter's requirements or writes), outcome
   unknown: the vote is withheld and the Tx registers to be told when the object is free
   (`Frontend.awaitInFlightCommits`). A wait for an in-flight commit has no timer (a backend commit always completes or
   fails); a wait for a colliding lock-order waiter lasts at most `Tx.CollisionWait` (`Tx.checkCollisionWait`), then
   the Tx votes abort with a `TransactionCollision` naming the waiter, which ends any cycle of such waits across
   stores.
6. Otherwise `RequirementsChecker.check`. If every failure is a collision with a lock holder this transaction builds on
   or a `SharedRevisionLock` holder of the object (`Tx.awaitableHolders`: it requires the revision the holder writes,
   of the object or, under `KeyRevision`, of a key,
   or the holder only shares the object's lock; either way the holder still holds its locks), the vote
   is withheld for up to `Tx.CollisionWait`. Otherwise `VoteCommit` (no errors) or `VoteAbort`. Growing KeyValue
   updates are checked against `Frontend.maxKVSliceSize`, and on a rebuilt store that guards an object against
   inherited growth (`Frontend.inheritedGrowthLock`) a growing update of it votes abort (`InheritedGrowthLock`), never
   waited out; an update that grows nothing passes (10.10, the rebuilt store's inherited votes).

Every abort decided at steps 2a-6 (`Tx.decideDisposition`), whatever its cause, proves the commit instead when the
outcome is unknown here (step 2 has the outcome known, so it never proves), the acceptor is memoryless and some loaded object already shows T (6.3).

"Withheld" means no response at all, which Paxos allows; drivers and the client retransmit. A withheld Tx holds no
locks, so waits cannot form cycles. `lock()` runs right after the vote is decided and before it is durable; that is
safe because locks are volatile and a crash before durability discards the vote with them (P3, P5). A Tx whose outcome
was already known when it was created (`outcomeDecided`), or when its objects loaded, takes no locks and votes abort
(step 2), so every commit vote is a locking one.

### 6.2 Prefer-abort driver prepares

A driver's prepare carries no object data and has `fromClient = false`. It is prefer-abort: it never gathers a fresh
commit vote. A Tx with no vote, not muted, that has seen no client prepare (`clientPrepared`, set only by a
`fromClient` prepare) does not check its requirements (`Tx.awaitingClientPrepare`):

1. **Proof first.** Once its objects load, if it may prove and an object shows T's update, the wait ends at once and it
   proves to `lastProposer`, the sender of the latest prepare, so the driver whose prepare created the Tx gets the
   proof.
2. **Otherwise it withholds everything**, promise and vote, until the client's prepare arrives (then it votes as
   usual), the outcome is known, or `MissingDataWait` (5 s from the Tx's creation) passes. It then votes `NoClientPrepare`
   abort, requirements unchecked. The check runs as prepares arrive (`Tx.answerPrepare`), so the abort goes out with the
   first driver retransmit after the wait.
3. A Tx recovered without a vote does not withhold its answer from a driver: the driver's prepare decides its
   `NoClientPrepare` abort at once and the promise carries whatever its acceptor accepted. Loaded within
   `MissingDataWait` of its recovery it stays undecided, so a retransmit of its client's prepare that arrives first is
   checked as usual; loaded later, it decides its `NoClientPrepare` abort at load (`Tx.completeLoad`). A Tx recovered
   with a vote answers with it.

Why this matters: a driver may re-drive a transaction that aborted and was forgotten. A driver decides abort only when
some object's pool has more than `w - t` non-commit votes in one round, and that object's commit votes can never exceed
`t - 1` afterwards: votes are fixed, and a store that forgot T can give a driver only an abort vote (and refuses T
altogether once T is below its floor). The remaining replay source, a delayed duplicate of the client's own prepare,
is closed by the forget floor: inside the window every store that took part still holds its Tx or a finalized cache
entry (an abort is finalized at once) and answers with the abort; past the floor it refuses (HorizonIntegrationSuite
"a delayed client prepare of a forgotten abort does not commit inside or past the horizon").

Effect on healthy transactions: none for a live client, which retransmits every 1 s; a known transaction's retransmit
is admitted without an admission check (`Frontend.admitPrepare`). A client prepare that arrives later is still used:
its data is adopted so a commit decided by the others can be applied (`Tx.adoptObjectUpdates`), and the commit waits
until that data is durable (`commitAwaitsData` includes `adoptedDataUnsaved`). Orphaned data-less transactions
(refcount changes, version bumps, lock-only) abort where a store got no client prepare; so do a live client's
transactions whose prepares to some store are all lost for 5 s. The wait runs from the Tx's creation because a store
never sees the retransmits that are lost, and the first one it sees ends the wait.

### 6.3 Proof of commit on an unknown transaction

If a vote would be abort, the outcome is unknown here, the acceptor is memoryless (`Tx.mayProve`) and an object shows
T's update, the store proves the commit (`Tx.proveCommitted`): one `TxResolved(proof = true)` to `lastProposer`; no
save, no locks, nothing in the status cache, no local resolution. A response already held for the objects to load still
goes out, as the abort vote it now is. The prover stays a live Tx and an ordinary acceptor: later prepares get a
promise with no accepted value plus its abort vote, saved first (`Tx.answerPrepare` -> `answerPrepareAsAcceptor`); a
muted prover re-sends only the proof. Like any acceptor it is forgotten only on `TxFinalized` or a late outcome (a
non-late `TxResolved` changes nothing at it, `Tx.receiveResolved`); then it applies nothing, sends no `TxCommitted` and
records nothing (`Tx.applyNothing`): it holds no commit vote, so it is owed nothing. Its saved abort vote is a true vote (its
requirements fail) and cannot make a tally abort-certain over `t` commit votes: it is not one of the commit voters, so
it counts in `a <= w - c`. A recovered prover has Paxos state, so it no longer proves and answers with its saved vote.

### 6.4 Recovered votes

A Tx recovered from the CRL keeps its persisted disposition and acceptor state and restores a resolution its saved
status records (`Tx.oresolution`; status is saved only incidentally, by a prepare or accept after the resolution). A
recovered resolved Tx needs no lookup and applies its commit (one without a commit vote applies nothing and reports
its objects, 9.1), or deletes its abort's state, once its objects load. A
restored commit with a commit vote relocks (`Tx.lock`: its locks and slice reservation, no check), counts as relocking
in `Frontend.recoveringTransactions` and holds them until `Tx.doCommit` releases them: its backend commit may not have
completed before the crash, and its locks keep a restored commit without a vote here waiting in lock order rather
than applying over it (9.1). A restored abort, and a restored commit without a commit vote, take none. A
resolution learned from the UnackedCommits tree (`unackedCommitFound`, `unackedCommitNotOwed`) is saved as
`Unresolved` (`Tx.savedStatus`): a restart then looks the entry up again and takes the same path, rather than restoring a
resolved commit that would seed the host cache with a non-finalized `Committed` and lose `notOwedHere`.

A recovered unresolved commit vote, of any transaction, looks up its UnackedCommits entry once loaded and again before
accepting any abort (`Tx.needsUnackedCheck`, `holdAbort`, `Frontend.requestUnackedLookup`). Its store drives it as any
idle Tx (1.1), without waiting for the lookup (`Store.driveTransaction` gates only on `Frontend.recoveryPending`, the
store's CRL state still loading). That is safe because, under the forget floor, no store that forgot T answers a driver, so no driver can tally abort over a
decided commit. A found entry naming this incarnation applies the saved update and resolves committed without
forgetting the Tx or writing a cache entry (`Tx.unackedCommitFound`); its driver gets the proof
(`Store.giveProof`, at start or through `Frontend.onCommitProven`). A found entry naming no incarnation (the driver did
not count the voters, or heard two incarnations from the store) applies too (`Frontend.unackedLookupComplete`): the
Tx holds its own commit vote, which may be the counted one, and a vote that did not count is a replay's, which passed
T's pin. A recovered vote's failed re-check there is an update already applied, and its Insert of an absent key one
never applied (9.1). A found entry of another incarnation resolves committed applying
nothing (`Tx.unackedCommitNotOwed`; `notOwedHere`), its objects reported, its driver given the proof. An absent entry from a lookup started after the first
held abort releases the held aborts (a later abort, a driver's retransmit, replaces the held message but does not
push the counting lookup further away). A failed or unanswered lookup keeps them held; a failed one is retried at
heartbeat, an unanswered one awaited (`Frontend.retryUnackedLookups`). Details: `transaction-recovery.md`.

A recovered commit vote whose object fails to load with an error other than `ObjectNotFound` fail-stops the store, or
poisons the object if the store's writes are frozen (`Tx.objectLoadFailed`), since its lock would be missing.

### 6.5 Description validation

A client-prepared Tx checks its description once, before its requirements (`Tx.invalidDescription`,
`server/store/DescriptionValidator`): its pool's IDA (`Frontend.poolIDA`), the primary object and leader, one update
per object, every `RefcountUpdate` advancing the refcount's update serial unless it allocates the object or keeps the
required refcount (`RefcountUpdate.advancesSerial`; `TransactionBuilder` refuses the same with
`RefcountSerialNotAdvanced`), and the pin rule. A refusal votes abort for every object, is never waited out, and logs a warning. It
depends only on the description and the store's pool, so every store of that pool refuses alike. Details:
`transaction-requirements.md`.

---

## 7. The driver

### 7.1 State

`TransactionDriver` holds a `Proposer(self index, w, t)` and a `Learner(w, t)`, both for abort only, `peerDispositions` (votes of the current
round), `acceptedPeers`, `knownResolved`, `resolved`/`resolvedValue`, `late`, `holdsProof`, `commitErrors`,
`keptForReplay`, the finalizer, `peerIncarnations` and `owed`. A new round clears `peerDispositions`, `acceptedPeers` and
`acceptQueuedThisRound` (`TransactionDriver.nextRound`). The local proposal, which can only be abort, is sticky
(`Proposer.setLocalProposal`): votes never change, so a later round would tally the same value.
`Proposer.highestAccepted` (an accepted abort) also survives rounds (P8).

### 7.2 Tally

Run when the proposer has a promise quorum, may propose, and has no local proposal; a proof holder runs it too and
acts only on a commit-certain result (10.5). For each object
pointer, with `w`, `t` of its pool: `c` = stores of that pool whose current-round reply is `VoteCommit`, `a` = those
whose reply is `VoteAbort`. `Undetermined` (a Tx resolved before it voted) is no vote: it counts neither as a reply nor
as an abort. Every object is classified:

| Condition | Class |
|---|---|
| `w - a < t` | abort-certain: the object can no longer reach `t` commit votes |
| otherwise `c < t` | undecided |
| otherwise | commit-certain |

Any abort-certain object makes the local proposal abort and queues the Accept. Otherwise, all commit-certain resolves
commit at once (`onResolution(true)`): no proposal, no Accept. Otherwise the round queues an Accept only if its
promise quorum reports an accepted abort (`Proposer.maySendAccept`), which is always safe to propose, so stores
answering `Undetermined` cannot stall a round whose quorum reports the chosen abort; failing that, the driver waits.
Properties:
* A driver's commit implies `c >= t` on every object (P6).
* Once `c >= t` or `a > w - t` holds it stays true: votes are immutable and only accumulate. Drivers that see the same
  votes agree, and same-id proposers (P2's residual) propose the same value.
* An undecided tally never proposes abort (P7a), whatever the time; such a T ends by expiry.

### 7.3 Rounds, Nacks, backoff

* A Nack for the current id advances the round at once (`onNack`), from any store, secondary-pool ones included.
* `SimpleTransactionDriver.nextRound` doubles a backoff capped at `maxDelay` and sends after a random delay below it.
  The driver re-sends the current prepares or Accept every `maxDelay`, sending prepares before every third Accept so
  that stores that forgot the Tx answer again (a `TxAccept` for an unknown Tx is ignored). Once resolved it re-sends
  `TxResolved` to stores not in `knownResolved`.
* Once a local proposal (abort) is set, a later round skips the tally: the round's first prepare quorum queues the
  Accept at once (`acceptQueuedThisRound`), and later promises of the round queue no second batch. A round whose tally stayed
  undecided tallies again in the next round.

### 7.4 Learner and resolution

`Learner.receiveAccepted` counts distinct peers at the highest proposal id it has seen; the driver feeds it only
responses at its current id from valid acceptors, and it only ever learns abort. A commit resolves from the tally
(7.2). Resolution can also arrive without either:
`receiveTxResolved` calls `onResolution(committed, sendResolutionMessage = false)` for a non-late, non-proof message
(cache relay or another driver); a late commit takes `resolveLate`; a proof sets `holdsProof` (10.5).

### 7.5 Who drives

* The designated leader, on any prepare it receives for a transaction not finalized in the cache, not too far ahead,
  and not refused below its floor (`Store.handleTransactionMessage`). Only a client prepare creating the Tx there gives
  the initial proposal.
* Any store whose Tx is idle (1.1). A client prepare is not activity (`Tx.receivePrepare`), so a dead leader is not
  kept alive by the client; neither are a learn-only driver's prepares and heartbeats (`Tx.fromProposer`).
* An expiry commit at the store (`Store.finalizeExpiryCommit`).
* A driver is created at most once per transaction per store (`Store.driveTransaction`), never while the store's CRL
  state loads (`Frontend.recoveryPending`): a client prepare reaching the designated leader then starts none, and the
  Tx it creates once the held messages are released is driven when idle. It starts at the initial proposal only as the designated leader's first
  driver; every other starts at round 2 or above its own acceptor's highest id (`TransactionDriver.Start`, P2). It
  receives any proof its store's Tx holds (`Store.giveProof`), then the cached prepare responses. It is removed when
  its store receives a `TxFinalized` for T after which the driver is finalized (`TransactionDriver.isFinalized`; one
  that ignored an abort `TxFinalized` stays, P19), or when T is past expiry with no outcome and the store holds no Tx
  for it (`Store.removeExpiredDrivers`, not while the CRL state loads). `Store.close`
  and a reload stop every driver of the store (`shutdownDrivers`); a running finalizer completes.

### 7.6 Learn-only drivers

A driver on a store outside the primary pool (`mayPropose = false`) sends prepares and resolves, proves late and
finalizes from what it hears, but never sets a proposal and never sends an Accept (`currentAcceptMessage` returns
none). It resolves commit on a commit-certain tally of its prepare replies, which needs no proposal (7.2), and
otherwise learns the outcome from a `TxResolved` or `TxFinalized`; an abort-certain tally decides nothing there. `designatedLeader` checks the pool too. With no primary store reachable, the Tx ends by expiry, which counts
only replies.

### 7.7 Finalization failures

A finalizer that cannot be created, or whose `complete` fails, is logged at error and started again from scratch after
a backoff (`FinalizerRunner.failed`, `finalizerRetryDelay`) until one completes, the driver finalizes another way, or it is
shut down. A transaction is never finalized without its actions: the marker's ErrorTree marks and UnackedCommits
entries are what repair and owed stores rely on. `owed` includes the planned stores of failed finalizers
(`FinalizerRunner.failedHandedOff`). A committed transaction unfinalized 60 s after its resolution is a finalization stall
(`finalizationStall`, `Store.stalledFinalizations`, `FinalizationStallReport`).

---

## 8. Persistence ordering

All CRL writes are `crl.save(txid, TransactionRecoveryState, handler)`. A record holds `storeId`, the serialized txd,
the object updates (unless dropped), the disposition, the status and the acceptor's `(promised, accepted)`. A save
replaces the whole record and always carries the then-current acceptor state, so a later save never loses an earlier
promise. The handler runs after the record, and everything saved before it, is durable (`crash-recovery-log.md`), on
the CRL's completion thread (P3). Every save is charged to the device's `CrlAdmission` first: the prepare's admission
(`Frontend.admitPrepare`, held by the store's `StoreAdmission`) counts the description, data and record, and a Tx whose aborted state was deleted saves
nothing more (`Tx.saveState` requires it; P9).

| Message sent | Durable first | Code |
|---|---|---|
| `TxPrepareResponse`, `TransactionVote` | txd, data, disposition, acceptor state | `Tx.answerPrepareAsAcceptor`, `sendDelayedPrepare` |
| `TxAcceptResponse` | acceptor state with `accepted = (id, v)`, the disposition as it then is | `Tx.receiveAccept` |
| `TxResolved`, `TransactionResolved` from a driver | commit: `t` `VoteCommit`s per object, each durable at its store before it was sent; abort: `t` `Accepted`, each durable at its acceptor | `TransactionDriver.onResolution` |
| `TxCommitted` | every backend commit of the store for T completed; the CRL data drop enqueued | `Tx.allObjectCommitsComplete` |
| `TxFinalized(commit)` | every FinalizationAction completed | `FinalizerRunner.start` |

Not durable before sending: a proof (its evidence is the durable backend state), status-cache relays, a deleted
abort's `TxResolved(false)` (`Tx.answerResolved`), `TxCommitted` re-sends, status replies (10.10; a commit vote is
reported only once durable), and an expiry commit's `TxResolved`. A status reply's `acceptedAbort` is the acceptor's
in-memory state, which a save may not have made durable yet: rule C reads it only as evidence that a driver proposed
abort, which traces it to an abort-certain tally (L1) whether or not it survives a crash, and an accept never durable
sent no `TxAcceptResponse`, so it helped choose nothing.

| Event | CRL effect |
|---|---|
| `TxResolved(false)` at a Tx | record deleted at once and its admission released (`Tx.stateDeleted`); the lingering Tx saves nothing more and answers prepares and accepts with the abort |
| a vote decided just before the freeze, its response dropped | saved without a reply (`Tx.saveUndurableVote`) |
| commit applied, every backend commit succeeded | object data dropped, record kept |
| `TxFinalized(true)` and every backend commit succeeded | record deleted, or replaced by an applied stub (9.1) |
| a backend commit failed | record with data kept until the store reloads; `TxCommitted.keptForReplay` earns it an UnackedCommits entry (P13) |
| a deletion of an object the Tx allocated, or of a key its applied blind Insert wrote | record re-saved without that object's update (`Tx.persistWithoutUpdateOf`) |
| expiry discard | record deleted (`Frontend.expireTransaction`) |

What is not persisted: the outcome at a store (saved only incidentally); the proposer's round or local proposal;
driver state; the status cache. After a crash a store knows only its vote and acceptor state, and re-learns the
outcome from a driver, the caches, a proof, a late commit, its UnackedCommits entry, or expiry. A record is saved on
every prepare and accept response, retransmits included: write amplification, not a safety issue. A commit with no
retransmits costs each store one save, its vote; an abort costs a primary store a second, its accept.

---

## 9. Commit application and finalization

### 9.1 Resolution at a store

* `Tx.resolved(c)` sets `oresolution` once, ends any vote wait, records the status in the cache (unless the outcome
  came from an UnackedCommits entry), and if all objects are loaded applies it (`resolvedAndAllObjectsLoaded`);
  otherwise `completeLoad` applies it.
* Abort: delete the CRL state, unlock, release the objects.
* Commit first meets three holds, in this order (`Tx.resolvedAndAllObjectsLoaded`):
  * the commit overtook the data (`commitAwaitsData`: not recovered, no client prepare seen, not finalized, data
    missing, or adopted data not yet durable): held without `TxCommitted`, so the driver does not yet count the store as
    having missed the update. Released by the data's save, a client prepare, or `TxFinalized`; after `TxFinalized` the
    store applies without the data, reports the object as uncommittable and repair restores it. While adopted data is
    being saved its objects are unsettled for repair (`Frontend.adoptedDataSaving`, `adoptedDataSaved`), since a
    `TxFinalized` meanwhile drops the Tx from `transactions` with its commit still to apply;
  * lock order (`Tx.awaitLockOrder`): a committed Tx holding no locks here does not apply while another Tx here holds
    commit-vote locks its requirements or writes collide with (`RequirementsChecker.lockHolders`) on an object both
    change; it waits, holding its references, until each holder releases (`Frontend.locksReleased`), and new votes it
    would wait for in the same way wait for it, up to `Tx.CollisionWait` before voting abort (`Tx.lockOrderBlocked`);
    other new votes, lock-only ones on its objects included, decide at once. Otherwise a non-chaining commit applied
    over a vote's locks would fail that vote's re-check, and the counted vote would stand for neither its lock nor its update. A lock-only holder
    is not waited for, and the wait is outside `hasPendingCommit`, so the holder's own commit never queues behind it
    (`transaction-requirements.md`);
  * an earlier commit of an object it changes is in flight or held (`Tx.holdForTurn`): queued per object in the
    Frontend (`transaction-requirements.md`).
* `Tx.doCommit`: release the locks, then either apply nothing (an applied stub for T, or `notOwedHere`: T's changed
  objects reported in `objectCommitErrors`, so a non-late finalizer marks the store for repair) or `issueCommits`:
  `RequirementsApplyer.apply` re-checks the requirements with `applying = true`, skipping objects that already show T,
  one backend commit per changed object, and `TxCommitted` when all complete. A commit voter whose apply throws
  fail-stops the store (`Frontend.failStop`). A live voter whose re-check fails on a changed object meets an
  invariant violation: it logs it at error, skips and reports the object (`Tx.checkVoteCommitApplied`). A recovered
  voter (through its entry too) takes such an object as already applied, and a passing re-check as an update not yet
  applied, which holds for refcounts because every `RefcountUpdate` advances its update serial (6.5); its Insert of a key now absent applies, since a key's deletion reaches
  the backend only once no CRL state holding an applied blind Insert of it remains
  (`Frontend.awaitBlindInsertsDurable`; transaction-requirements.md 8.5, 9.4). A blind Insert of a key now absent
  still applies but reports the object, so the finalizer marks the store and repair installs the current state, where
  a repair wrote the object at a timestamp past T's start, or found it current completing an entry whose minimum timestamp is past it (`Tx.repairInstalled`,
  `Frontend.recordRepairInstall`), where the Tx did not vote commit here (it held no key lock that kept a later
  deletion out) and a committed Delete of the key started at or after T's start applied here, a no-op over the absent
  key included (`Frontend.keyDeletedSince`, recorded by `Tx.issueCommits` through `recordKeyDeletions`), or, for a
  recovered commit vote, where the object's timestamp is past T's start (`Tx.blindReinsertObjects`). A live non-voter's
  Insert of a key no such deletion reached reports nothing. A non-voter does not count toward `t`, so its report costs
  a repair pass, not margin. A recovered Tx that did not vote commit applies nothing and reports every object it changes
  (`Tx.doCommit`, `recoveredNonVoter`; transaction-requirements.md 8.5): it may have applied and acknowledged T before
  its crash, leaving no ErrorTree mark, and held no lock keeping a later deletion of a key T Inserts out. Its report
  marks it while T's marker has not yet written; once the marker wrote, the store either acknowledged T in its earlier
  life (so its backend held the update) or was marked. A `TxFinalized` listing it in `owed` (voters unknown) still
  writes a stub; below its load floor no Tx for T arises there, so the stub suppresses nothing.
  Objects whose earlier backend commit failed are not applied and are reported.
* **Forgetting a committed T.** Where its CRL record would be deleted (after `TxFinalized` and its backend commits), it
  is replaced by an applied stub if an UnackedCommits entry may name this store: `TxFinalized` listed it in `owed`, or
  it applied T through its entry (`Tx.stubDue`; `Frontend.transactionFinalized`, `concludeTransactionState`). A failed
  backend commit keeps the record until the store reloads, so no stub replaces it. A `TxFinalized` listing a store with
  no Tx writes a stub from `TxFinalized.startTimestamp`. A finalization that arrives while a commit is held (any of the
  holds above) is deferred (`Frontend.finalizationDeferred`); every deferring Tx of the txid is listed, a stub owed
  meanwhile passes to each, and the call that empties the list concludes the state.
* **Stub lifetime.** A stub is dropped (`Frontend.expireStubs`, at heartbeat) once T is past the horizon plus the
  expiry margin and the store holds no Tx for T, live, deferred or awaiting backend commits. Below the
  floor no prepare creates a Tx for T, so the stub can suppress nothing. Stubs are therefore bounded by their rate times
  about 30 s. Encoding: `crash-recovery-log.md`.

### 9.2 Driver after a commit resolution

`onResolution(true)` starts the finalizer, giving it the counted commit voters (`countedCommitVoters`: the current
round's commit voters if they reach `t` on every object, else none, meaning "every silent store") with their
incarnations, and the `commitErrors` and `keptForReplay` stores from `TxCommitted` messages (a `keptForReplay` store
counts as unacknowledged for its UnackedCommits entry). The finalizer runs the txd's FinalizationActions
(at-least-once, idempotent), the missed-update marker among them, all at once; its `complete` waits for every action
and fails with the first failure (`server/RegisteredTransactionFinalizerFactory.Finalizer`). An action whose type
cannot be loaded, whose factory throws (`Finalizer.of`), or whose `execute()` throws (caught in `Finalizer`) is a failed
action, not a failed finalizer creation, so the marker is never orphaned. So
an UnackedCommits entry durable means T committed, not that the other actions are done; only `TxFinalized` implies
that. Missed
updates are recorded in the ErrorTree and UnackedCommits trees by `MissedUpdateFinalizationAction`
(`transaction-recovery.md`).

### 9.3 Heartbeats and lost messages

A driver's `heartbeat` sends `TxHeartbeat` (not on its first tick) or, once finalized, repeats `TxFinalized`. A store
that sees nothing from a primary-pool driver for `txHeartbeatTimeout` drives T itself, which is the recovery path for a
lost `TxFinalized`: the new driver's prepares draw status-cache relays from the stores that finalized. The cache (30 s)
outlasts the horizon plus that detection (P17). A store whose driver still learns nothing past the horizon meets
refusals, and its Tx ends by expiry, a resolved one concluding its known outcome (`Tx.concludeKnownOutcome`) or, while
its peers still hold T, finalizing a known commit itself (10.10, finalization past expiry).

---

## 10. Edge cases, the horizon and expiry

### 10.1 Duplicate prepares

Re-processed idempotently: the acceptor re-promises, the vote is unchanged (P4), the response is saved and sent again.
A committed Tx also re-sends `TxCommitted` to the sender (`Tx.receivePrepare`). `lastProposer` is overwritten by every
prepare, client retransmits included, so a client retransmit after a recovery driver's prepare can redirect this
store's later `TxCommitted` to a dead leader. The recovery driver's finalizer then marks a store that did apply: extra
repair, no safety effect.

### 10.2 Late prepares

* Tx known: as above.
* Tx unknown, cache entry finalized: the Store answers `TxFinalized` (and `TransactionFinalized` to the client), late if
  committed; the Frontend ignores the prepare and releases its admission.
* Tx unknown, cache entry resolved but not finalized, T at or above the floor: the Store sends a `TxResolved` of the
  entry (late if the entry is) to the sender and to itself (once, when the sender is the store itself), and the
  Frontend creates a Tx with `outcomeDecided`: no locks, votes abort (`OutcomeKnown`, 6.1), answers status queries with
  the cached outcome.
  The sender's recovery driver learns the outcome from its copy. The store's own copy arrives after the Tx and any
  driver exist, so the new Tx resolves from it and the store's own driver learns it. The designated leader drives such
  a T on purpose: its deciding driver may have died on another host, and its own copy resolves the new driver at once.
  Neither the copy to itself nor the leader's driver happens, for a non-finalized entry, when the prepare is a driver's
  from this host, the store itself included (`Store.handleTransactionMessage`, `sameHostDriver`, `cachedUnfinalized`):
  the entry is then a same-host sibling's or an earlier instance's of this store, stale news that
  would re-run T's actions, and the sending driver is the takeover (transaction-recovery.md 4.2). A client's prepare
  names its leader as sender and is never such a prepare.
  The same relay is sent whenever a resolved entry exists, also to a store that holds a Tx (a duplicate there), and
  also below the floor, where the Frontend then refuses the prepare and the leader starts no driver. The copy to
  itself is withheld while the store's own Tx for T knows its outcome (`Tx.knownOutcome`): the entry may be that
  Tx's own (`Tx.resolved`), and its idle driver, started after a lost `TxFinalized`, would take it as a non-late
  resolution and re-run T's finalization actions. That driver learns from its peers instead (late from their
  finalized relay, or by their votes while they hold T) and from its own Tx's answer (a promise with its vote, or
  a deleted abort's `TxResolved(false)`). Its own commit vote alone never resolves it: a commit needs a commit-certain
  tally, `t` voters per object still holding T (10.5). The copy to the sender is withheld when the sender is another store of the
  same host (`Store.onThisHost`): it shares the cache, and its own store's copy to itself is decided by the rule
  above. For a finalized entry the copy to itself always goes, late if committed,
  beside the `TxFinalized` to the sender (previous bullet). A non-finalized
  `Committed` entry stems only from a Paxos, relayed or expiry-commit resolution (or one a recovered Tx restores from
  its saved status, `Tx`'s constructor), never from a tree-learned one, whose
  saved status, and status replies until finalized (`Tx.statusForExpiry`), are `Unresolved` (6.4,
  transaction-recovery.md 7.2), so neither a relay nor a peer's expiry adoption spreads a non-late commit known only
  from the tree.
* Tx unknown, no outcome cached, T below the store's floor: refused, no Tx at all (`Frontend.refusePrepare`); the
  designated leader starts no driver. The rebuilt store's `acceptorSince` mute is checked first and still creates its
  muted, possibly proving Tx.
* Tx unknown, no outcome cached, T at or above the floor: a fresh Tx, checked normally. A replay of a committed pinned
  transaction fails its pin; a store showing its update proves it (6.3). Accepted cost: a replay whose requirements pass
  holds commit-vote locks until a driver resolves it.
* Dropped under CRL backpressure (`Frontend.admitPrepare`, delegating to `StoreAdmission.admitPrepare`, `Full`: an unseen transaction while the device's admission
  is at its lane's ceiling, or uncounted object data past it), which asks the CRL to grow (`crl.requestGrowth`): the
  client retransmits, and the rest of the quorum can decide without this store, which repair catches up. A known
  transaction's data-less prepare, and one finalized in the cache, are admitted without a check.
* Dropped as `Oversized`: the transaction's counted bytes here (with data already counted, for a known one) exceed
  `crl.maxTransactionBytes`. Nothing is charged; the store stays as one that never received the prepare (or the
  data), warned once per `Frontend.OversizedLogPeriod` (10 s). Details: `crash-recovery-log.md`.

### 10.3 Duplicate and late accepts

Every `TxAccept` carries abort. A `TxAccept` for an unknown Tx is ignored, so a store that forgot T never acts as an acceptor with fresh state through
an Accept; the driver interleaves prepares for that reason. A duplicate Accept is re-accepted and re-answered;
`acceptedPeers` and the `Learner` bitset make that idempotent. An Accept may reach a store that has not voted yet: it
accepts (Paxos allows it) and saves its then-current, possibly `Undetermined`, disposition. A muted or frozen Tx
ignores an Accept; one whose aborted state was deleted answers it with `TxResolved(false)` (P9).

### 10.4 Data overtaken

A driver's prepare that overtakes the client's makes the store wait for the client's prepare (6.2). A commit that
overtakes the data is held (9.1). A client prepare with data that arrives after `TxFinalized` is ignored with a
warning (`Frontend.receivePrepare`); the store is repaired. A client prepare first reaching a store the slow-op
threshold (1 s) or more after T started is logged (`Tx.reportLateClientPrepare`, within the store's cap on such lines).

### 10.5 Proofs and late commits

* **Proof holder.** A driver receiving a proof sets `holdsProof`, and the first proof starts a new round
  (`receiveTxResolved`): its late condition must rest on promises given after the proof. It never proposes abort and
  sets no local proposal. It tallies as any driver does (7.2), and a commit-certain tally resolves commit normally
  (non-late, finalizing). Commit votes short of that never resolve it: a commit voter that missed `TxFinalized` (a lost
  message, or a crash and recovery) still holds its vote after its peers forgot T, and its own driver's quorum is its
  own `VoteCommit` plus provers and stores that never saw T. Adopting there would re-run the finalizer and re-apply
  T, the replay late resolution exists to prevent; late condition 1 resolves it instead, once more than `w - t` peers
  answer without a commit vote. A commit-certain tally needs `t` voters per object all still
  holding T, the same condition under which a driver without a proof resolves. Otherwise it waits: for more replies,
  a late `TxResolved`/`TxFinalized` (condition 2), or expiry. A replay is not excluded altogether: if `t` voters per
  object all missed `TxFinalized`, any driver, proof holder or not, tallies commit-certain and runs the finalizer
  again, non-late. That is harmless (actions are idempotent; the cost is extra marks and repair passes, section 12),
  as re-proposing an accepted commit was before.
* **Late condition 1.** A proof plus a current-round prepare quorum in which more than `w - t` valid acceptors'
  promises carry no `VoteCommit` (an accepted abort is no evidence either way): `resolveLate`. Argument: a tally
  commit has `t` commit voters in the primary pool (the primary object is there), so at most `w - t` primary stores
  are not among them, and more than `w - t` promises without a commit vote include one of its voters; expiry commits
  are excluded by the horizon gate below, since their voters are frozen and send no promise. A commit voter keeps its
  Tx, and with it answers every prepare with its vote (or its resolution), until `TxFinalized`, a late outcome or an
  expiry conclusion; a muted (rebuilt) voter sends no promise, and a frozen one is past the horizon. So a voter
  promising without its vote means T's finalization completed. A quorum (`t > w - t`) with no commit vote always
  qualifies; counting rather than requiring the whole quorum lets a driver whose own store still holds its commit
  vote, having missed `TxFinalized` or found its UnackedCommits entry, resolve late beside peers that forgot T. A prover is not a commit voter, and its promise
  carries its abort vote (6.3). The argument relies on the commit voters' retention while the decider's finalizer
  runs, which holds for a tally commit; the condition is taken only while T is inside the horizon by the driver's
  own clock (`TransactionDriver.Start.pastHorizon`). An expiry commit
  (`Frontend.decideExpiry`) is accepted by no acceptor: its holders not yet frozen by their own clocks answer
  memoryless promises while the expiry driver's finalizer still writes its marks, and a late outcome would cancel that
  finalizer (`receiveTxFinalized` -> `resolveLate`), leaving stores unmarked and never repaired: its frozen
  voters send no promise, so a post-proof quorum of unfrozen stores may show no commit vote. It is decided only past
  the horizon plus the expiry margin by the decider's clock, and the margin (8 s) covers the inter-host skew
  (`RebuildingStore.AcceptorSinceMargin` less `MaxStartLead`), so it exists only once T is past the horizon by every
  host's clock. Past the horizon the condition would prove nothing in any case: a store that forgot T refuses the
  prepare (forget floor), and inside its own horizon answers by the finalized relay (late condition 2). A proof holder
  past the horizon waits for a `TxFinalized`, a late message or a commit-certain tally, or is stopped with its store's Tx
  (`Store.removeExpiredDrivers`).
* **Late condition 2.** A `TxResolved` or `TxFinalized` with `late = true`, including a store's finalized relay.
* **Late resolution** runs no finalization actions, cancels any it started, finalizes at once, and every
  `TxResolved`/`TxFinalized` it sends carries `late = true` with an empty `owed`. A late commit after an abort
  resolution is a split decision and is ignored.
* **A Tx receiving a late commit** (`Tx.lateCommit`): already resolved committed with a stub due or held, it
  finalizes; resolved committed with neither, it looks its own entry up first (`forgetLookupHeld`), writes a stub if
  found and is forgotten either way (past the horizon plus the margin it is forgotten without waiting,
  `Tx.forgetWithoutStubPastExpiry`). An undecided commit vote with a stub applies nothing; one without a stub looks up
  its entry and applies only if it is found naming its incarnation (`lateCommitHeld`, `unackedCommitFound`,
  `unackedCommitAbsent`). A non-late commit reaching the held vote before its lookup answers (a second driver's
  resent `TxResolved`, a peer's expiry commit) resolves it as any commit does: `Tx.resolved` clears the hold, the
  lookup's answer is dropped (`Tx.awaitsUnackedLookup` no longer holds), the Tx keeps `lateOutcome`, so its cache entry
  and status replies report the commit late, as T was finalized, and it ends by `TxFinalized`, a later late commit (the forget-lookup above) or expiry
  (`Tx.mayExpire`, `concludeKnownOutcome`). Anything else (abort vote, no vote, muted, prover, abort learned) applies
  nothing.
* **Found entry as a proof.** A commit vote that found its entry gives its own driver a proof (`Store.giveProof`).

Under the horizon, proofs and late resolution are optimisations inside the window: a driver without the proof cannot
decide abort for a forgotten commit, because inside the window every store that knew T answers from its Tx or its
finalized cache entry, and past its floor it refuses.

### 10.6 Status cache

* Write sites: the Tx constructor (`Unresolved`, or a recovered status), `Tx.resolved`, `Tx.finalized`,
  `Tx.applyNothing`, and the Frontend's no-Tx `TxResolved` (not proofs; finalized and late if the message is late) and
  `TxFinalized` (finalized) paths. All go through the monotone `updateStatus` (P17).
* Read sites: the Store's relay and its designated-leader check (no driver for a finalized entry),
  `Frontend.admitPrepare` (a finalized entry is admitted without a check), `Frontend.receivePrepare` (ignore if
  finalized; `outcomeDecided` if resolved), `Frontend.receiveStatusRequestWithoutTx`, and `Tx.statusForExpiry` of a
  Tx created from a cached outcome (it reports the entry as the cache now holds it).
* `Tx.resolved` records nothing for an outcome learned from an UnackedCommits entry (`unackedCommitFound`,
  `unackedCommitNotOwed`: `record = false`), so a finalized entry always stems from a real `TxFinalized` or a late
  outcome.
* One cache per host, shared by its stores and keyed by transaction id. An `Unresolved` entry counts as no outcome.
* A size eviction raises the host's eviction watermark (wall clock + `MaxStartLead`) synchronously with the removal
  (`evictionListener`), a floor component, so an evicted entry's absence is never trusted; it is logged at error at
  most once per 10 s with the count. Expiry by time raises nothing: an entry expires only once its transaction is below
  the floor anyway.

### 10.7 Dueling proposers

Contention is resolved by backoff (7.3); stale responses are filtered by proposal id. Nacks carry the promised id, so
a new round starts above it.

### 10.8 Unknown or moved stores

`TxUnknownStore` makes the driver drop its endpoint cache for that store, so the next retransmit looks the endpoint up
again; the transaction proceeds without the store if a quorum remains, and repair catches it up.

### 10.9 Concurrent drivers

* Leader plus recovery drivers all run Paxos with distinct ids (P2). The client's retransmit at `(1, L)` is Nacked by
  acceptors that promised a higher id; the Nack goes to the leader's driver, which moves to a new round. Whichever
  driver learns first announces the outcome; the others learn it from `TxResolved` or `TxFinalized`.
* Several drivers may run FinalizationActions (at-least-once, idempotent). A driver reached by another's non-late
  commit `TxFinalized` cancels its own finalizer and finalizes at once (P14).
* A recovery driver racing a cache relay: the first learned value wins (P19).

### 10.10 Transaction horizon, forget floor and expiry

**What it removes.** A store forgets T's outcome after a bounded time. Without a bound on joining, a prepare reaching
the stores after they all forgot T would start a new Paxos instance for the same txid, which could decide the opposite
outcome: a commit re-decided abort, or an abort re-decided commit. Proofs cannot close that in general (traceless
changes, overwritten revisions), and memory cannot be infinite. The fix is a time bound on joining.

**The forget floor** (`Frontend.forgetFloorMillis`) is the latest of:
* `wallClockMillis() - horizon`;
* the load part, `Frontend.loadFloorMillis`. Every restart, adoption and transfer-in builds a new Frontend through
  `StoreLoader`. Normally it is `min(load + MaxStartLead, JoinCeiling.boundAtLoad)`: before its load the store may have
  joined, and forgotten, a T started up to `MaxStartLead` ahead of its clock, but never one at or above the join ceiling
  its previous life on this host ran under (below). A store that arrived from another host (a transfer in,
  `StoreTransfers.bringArrivedLive`; an adoption, `DeviceDiscovery.bringIntoService`, which records it in each store's `live/`, `outbound/`, `rebuilt/` or `parked/`
  copy before it rewrites `owning-host`, and a store directory whose stat fails leaves the adoption to the next scan;
  a transfer's copy is `arrived/` until `bringArrivedLive` records it and moves it `live/`) durably writes `StoreLoader.ArrivedAtFile`
  before it can load here, and a stat or read of that file that fails counts as an
  arrival now (`StoreLoader.readArrivedAt`); a load less than `AcceptorSinceMargin` (10 s) after the arrival uses `load + AcceptorSinceMargin`,
  and a later one keeps `arrival + AcceptorSinceMargin` as a lower bound, covering the other host's clock lead. A store
  this process just created for a pool's Initializing slot (`StoreRebuilds.createNewStore`, `StoreLoader.newStores`)
  has never served and gets load time 0;
* the host's eviction watermark (`TransactionStatusCache.evictionWatermarkMillis`).

A prepare for a transaction the store does not hold (no Tx, no non-`Unresolved` cache entry) whose start is below the
floor is refused: no Tx, promise, vote, reply or CRL save, its admission released, a rate-limited warning for a client
prepare (`Frontend.receivePrepare`, `refusePrepare`). A resolved but unfinalized cache entry does not exempt it (another
store's Tx on the host may have written it after this store forgot T). The designated leader starts no driver for it.
A held Tx, recovered ones included, is unaffected.

**The join ceiling** (`server/host/JoinCeiling`). The host keeps a durable upper bound on the start of every T any of
its stores joined, renewed every 250 ms to now + `MaxStartLead` + 1 s and only ever raised. A store joins an unknown T
only if T started below the ceiling already persisted (`Frontend.startsTooFarAhead`, the same mute as a start too far
ahead). So every T a store joined in an earlier life on this host started below the ceiling that life ran under: the
previous process's (`JoinCeiling.atStart`) for a store's first load in a process, the current one for a reload. A
ceiling that cannot be read bounds nothing (the load floor applies alone). A failed renewal removes the file and stops
gating; if the removal fails too, the stale ceiling keeps gating, at a liveness cost only.

**Muting a start too far ahead.** A prepare for an unknown T whose start leads the host's wall clock by more than
`MaxStartLead`, or is at or past the join ceiling, creates a muted Tx (no promise, vote, accept or save; it may still
prove), forgotten once its objects load. The client's retransmission is answered once the clock catches up; the
designated leader does not drive such a T meanwhile, so no prefer-abort round aborts it. The bound uses the host's
wall clock, not the JVM-wide HLC, which the host's own client ratchets forward from the timestamps it reads. Since every
accepted start, and so every object timestamp, is at most a host's wall clock plus 2 s, client HLCs ratcheted from
them are capped the same way.

**The rebuilt store's mute.** A rebuilt store has `acceptorSince` (`RebuildingStore.writeAcceptorSince`: the HLC at
the rebuild's finish plus 10 s). A prepare for an unknown T started before it creates a muted Tx, below the floor too.
The old incarnation stopped before the rebuild began, so every T it joined started before
`wall_old(stop) + MaxStartLead`, which is before `acceptorSince` unless the old host's clock led the new one's by more
than 8 s plus the rebuild's duration.

**The rebuilt store's inherited votes.** The mute keeps the rebuilt store out of T, but a commit vote its old
incarnation cast still counts: a driver keeps a vote in `peerDispositions` until a nack or a proof starts a new round,
and a muted store sends neither; a client's vote count (`ClientTransactionDriver`) is final. The rebuilt store holds none of T's locks, so it votes abort (`InheritedVoteLock`) on every object
until it knows which transactions its old votes may still back, then on their objects until each is decided
(`Frontend.inheritedVoteLock`; rebuild-process.md, the rebuilt store's acceptor state). Otherwise, with `2t - w = 1`
(Replication(3,2), (5,3)), the rebuilt store plus T's abort voter commit a conflicting T' on a lock-only object and T
then commits with its lock requirement broken. The release does not end every effect: a released T that grew a
KeyValue object may have committed after the rebuild read it, so the rebuilt copy lacks its growth while T still
counts the store among its commit voters. The store then votes abort on any growing update of each such object, and
of every KeyValue object its first held-vote round finds marked against it, until a whole-object repair from a later
snapshot releases it (`InheritedGrowthLock`, `Frontend.inheritedGrowthLocks`; transaction-requirements.md R16). Abort
votes, so P-VC is untouched.

**Why the floor timing is safe without cross-host clock agreement.** A store writes its cache entry for T after it saw
T, when by `MaxStartLead` its clock read at least `start - 2 s`. The entry lives 30 s past its last write, so when it
expires the store's clock reads past `start + 28 s`, beyond the 20 s horizon: the store already refuses T. A restart or
size eviction loses memory at a moment that raises the floor past every T the store might have joined before it on
this host. A transfer-in or adoption loses the previous host's memory; every T the store joined there started at most
`MaxStartLead` plus the inter-host skew ahead of this host's clock at the arrival, within `AcceptorSinceMargin` under
the 8 s skew bound. So a store never forgets T while it would still join it. Same-host reasoning uses only the store's
own clock; client clocks enter only through `MaxStartLead`.

**Rejoin invariant.** Once a store discards or forgets T, its floor makes it refuse every later prepare for T: a
forgetful acceptor is indistinguishable from an offline one, and Paxos is safe with offline acceptors. A store never
rejoins a transaction it forgot. FrontendSuite "after expiry, a later prepare for T creates no Tx"; HorizonIntegrationSuite
"a host restart does not let its stores rejoin a transaction they forgot", "a store transferred to another host does
not rejoin a transaction it forgot".

**Status query.** `TxStatusRequest` carries `startTimestamp`. A store with a Tx answers with `Tx.statusForExpiry`, but
an unresolved Tx answers only once its reported state is final: frozen with its objects loaded, or muted for good
(amnesiac, or below the floor). A commit vote is final only once durable: `votedCommit` is reported, and a Tx's own
expiry round counts its own vote, only after a CRL save holding the vote completed (`Tx.voteDurable`; a recovered vote
is durable), and an unresolved commit voter whose save is still in flight is silent until it completes, to others and
to its own expiry round alike (`Tx.ownExpiryStatus`, which also issues the save if none holds the vote): counted as a
replied non-voter, its own round could discard by rule D or E a commit whose vote, once durable, still reaches the
client or a peer's rule A. As silent it holds (rule G) until a later round counts the vote.
Rules A and F count each `votedCommit` as a voter holding T's locks, so the vote and its locks must survive a crash. A
resolved Tx answers at once, and so does a Tx created from a cached outcome (`Tx.outcomeDecided`, which holds no locks): it reports
that outcome as the cache now holds it, in its own expiry round too, so it is adopted (rule 1) and its vote is never
counted. A Tx whose resolution came from its UnackedCommits entry answers at once too, but until finalized reports what
its CRL saves (`Tx.savedStatus`): `Unresolved`, with its commit vote, so observers decide by their tallies and
none adopts a non-late commit known only from the tree. That state is final in every way that matters: the vote is
fixed, and T is committed, so by L1 it never accepts an abort. A store without a Tx answers from a non-`Unresolved`
cache entry; a rebuilt store for T before its `acceptorSince` answers `amnesiac` (with any cached outcome); otherwise it
answers `None` ("unknown") only if T is below its floor, which makes the answer permanent, and stays silent above it
(`Frontend.receiveStatusRequestWithoutTx`). A store still loading its CRL holds the request with every other message.

**An arrived store's answer** (`server/host/ArrivedStores`, `ArrivedCopyState`). A store in transfer is silent from the
source's close until the destination has loaded it, which waits for the pool update that ends the transfer. For a store
of the bootstrap pool that update is a transaction of the store's own pool: if the two stores left split their votes on
it, rule G would hold it for as long as the store is silent, and the store would be silent until it committed. So the
destination answers a status query for the store while its copy is still Arrived, from the copy's save file,
`acceptorSince` and the host's status cache: what the store would answer once loaded, compared with a loaded Frontend in
ArrivedCopyStateSuite. The copy is not served: it votes, accepts, applies and proves nothing. The destination announces
it by gossip (`StoreArrived`, on arrival and every 5 s), and each query of an expiry round whose store has been announced
within 30 s is sent there as well (`Frontend.askArrived`, `ArrivedStoreStatusRequest`). Gossip is a hint only.

It answers only if all of these hold, and is silent otherwise:
1. T started more than `horizon + expiryMargin + AcceptorSinceMargin` (20 + 8 + 10 = 38 s) ago by its host's wall clock
   (`ArrivedStores.answerLimit`).
2. The copy is Arrived, for transfer X, on a loaded device, and its files could be read.
3. A read of the pool state and of the source's device state, begun after 1 held, shows that the pool names the source,
   and that the source's entry is TransferringOut to this device with transfer X. 2 is checked again after it.

*Why the answer stays true.* It would become false only if a copy of the store later voted or accepted in T. A loaded
store does neither, by its own host's clock, once T is below its forget floor (T not held: at most 20 s after T's start)
or frozen (T held, a recovered Tx included: 28 s after it). The floor does not cover held transactions, so 1 is measured
from the freeze.
* This copy, loaded here or by a host that adopts the device: T is past both on any clock less than 10 s behind this
  host's, and 8 s is the most assumed.
* The source's copy is served again only once the tree shows its entry Active without a transfer (`CopyDecision`,
  ReinstateOut; an adoption alike). By 3 that had not happened when T was already 38 s old, so the same margin covers
  every later load of it. Without 3 a host that had not heard of an abort would answer for a store served at its source.
* A rebuilt copy needs the entry changed first, which 3 excludes up to the read; afterwards `acceptorSince` mutes it.

An applied stub is answered as "unknown": a loaded store drops one of that age (`Frontend.expireStubs`). The reads are
plain ones. One that waited for undecided transactions to settle (`AspenClient.settledReader`) could wait for the very T
that the answer is to end.

ArrivedCopyStateSuite "a source whose clock is 8 s behind, reloaded after an abort, neither votes nor accepts once it was
answered for"; ArrivedStoresSuite (each condition); TransferSplitVoteSuite "transfer updates that split the votes of the
stores left end while the moving store is offline".

**Freeze.** A Tx past T's expiry by its own store's clock (`Tx.frozen` = `Frontend.pastExpiry`) promises and accepts
nothing more, as if offline, which Paxos allows. A frozen Tx decides no vote and sends no delayed prepare response, so
one still undecided then (an in-flight commit, a collision, a client prepare arriving late) is a final non-voter. A
vote decided just before the freeze whose response is then dropped is still saved (`Tx.saveUndurableVote`), so its
status reply reports it once durable instead of staying silent.
Derived from the host's wall clock, so a reload cannot thaw it; a backward step of that clock can (12).

**Expiry.** A Tx still unfinalized past the horizon plus the expiry margin (`Tx.mayExpire`: not finalized, loaded, no
late commit or forget-lookup pending; unresolved, or resolved and waiting for a `TxFinalized` that may never come)
queries every other store of T at store heartbeat, at once and then after 1, 2, 4 and every 8 heartbeats, each round
with a fresh request id counting only its own replies plus the Tx's own state (`Frontend.expiryHeartbeat`,
`startExpiryRound`). The pure `ExpiryTally.decide` decides.

Rule 1, **Adopt**: a reply with an outcome is adopted, commit over abort. A commit is adopted through `TxResolved`
(late if finalized or late, so a commit voter looks up its entry), an abort as a finalized abort. A Tx that knows its
outcome (`known`) adopts only a finalized or late commit of a known commit, and otherwise concludes once more than
`w - t` primary stores are non-holders (no acceptor state and not amnesiac; a commit is forgotten only at
`TxFinalized`), or holds (`ExpiryTally.decideKnown`).

*Lemma.* It follows from immutable votes and P7a.
* **L1.** Every accepted abort traces back to an abort-certain tally: a local proposal is abort only on one;
  `Proposer.proposalValue` otherwise re-proposes an accepted abort; a proof holder proposes nothing; expiry and late
  resolution send no Accept. So if any store holds an accepted abort, some object never had `t` commit votes: no
  commit was decided by a tally, and no client was told commit.
No value but abort is ever accepted, so a store's accepted state is evidence of abort only.

*Counts*, per pool of every referenced object (changed or lock-only), with that pool's `t`: `vc` replied and voted
commit (`votedCommit`); `k` amnesiac; `s` silent. Every other replier is a provable non-commit-voter: "unknown", or a
reported Tx that did not vote commit. In the primary pool `aa` stores report an accepted abort as their latest
accept (amnesiac ones excluded), `k_p` is its `k`, and `n_p` stores replied "unknown". Each changed pool has its `r`.

Rules A and C-G, in order (`ExpiryTally.decideUnknown`). There is no rule B: it committed on an accepted commit,
which no longer exists (every Accept carries abort).
* **A. Commit by votes.** Every referenced pool has `vc >= t`. No tally was abort-certain, so by L1 no abort was
  accepted, and `vc >= t >= r` holders can restore the update.
* **C. Discard, accepted abort.** `aa >= 1`. By L1 no commit was chosen or reported.
* **D. Discard, data lost.** Some changed pool has `vc + s < r`: the update can never be restored. `dataLost`, logged
  as an error, when a commit may have been decided or reported: every pool has `vc + k + s >= t`.
* **E. Discard, commit impossible.** Some pool has `vc + k + s < t`: no tally was ever commit-certain.
* **F. Commit by survivors.** No store of T is silent, every pool has `vc + k >= t` and `vc > w - t`, `k_p + n_p < t`,
  and every changed pool has `vc >= r`. C did not fire, so every primary store that still holds T and is not
  amnesiac accepted nothing; only the amnesiac and "unknown" stores, fewer than a quorum, could hide an accepted abort,
  so no abort was chosen and no client heard one. Frozen acceptors and muted rebuilt stores accept nothing more. A
  conflicting commit would need `t` votes in some pool of T, but T's `vc` voters there hold its locks and `vc + t > w`;
  a changed pool has `vc > w - t` from `vc >= r`, a lock-only pool needs it stated, since its amnesiac stores hold no
  lock. ("Unknown" counts with `k_p` because a store that accepted, decided and forgot T and let its cache entry expire
  answers "unknown" too; with a changed primary object `n_p` never matters, since `vc_p >= r` leaves at most
  `w - r < t` others.)
* **G. Hold** otherwise: some store is silent (transient), or, every store replied, `k_p + n_p >= t` (with a changed
  primary object D fires first, so only a lock-only primary object reaches it) or some lock-only pool has
  `vc <= w - t`. Both are logged `UNDECIDABLE TRANSACTION`, then every `Frontend.UndecidableLogRounds` rounds.

*Actions.* A commit (`Frontend.decideExpiry`, Commit) sends non-late `TxResolved(commit)` to every other store of T and
to itself, and has a driver of its store finalize it (`Store.finalizeExpiryCommit`), whose missed-update marks repair
the stores that never applied it. That driver tallied no votes, so its finalizer treats every store not acknowledging
as a possibly counted voter (9.2), and a store that applies sends its `TxCommitted` to its own `lastProposer`, which
need not be that driver: the marks and entries may name stores that did apply, at the cost of repair passes and
applied stubs on a rare path. Applying late is safe: a commit voter's locks have held its locked parts unchanged
since its vote (in memory, or through its CRL record and the recovery hold), repair defers to a store's own locks even
with a proof (`server/store/Reconcile` `RepairSnapshot.proven`), a conflicting commit would need a locked voter, and writes T does
not lock are order-independent. A discard (C, D, E) releases locks and objects, deletes the CRL state, forgets the Tx
and leaves the status cache alone (`Frontend.expireTransaction`). An abort voter, a Tx with no vote, a prover or a muted
Tx is discarded at once; a commit voter first looks up its UnackedCommits entry (`Tx.decideExpiryDiscard`): none found
by a lookup started after the decision discards it, one found applies T as a late commit, a failed lookup keeps it
holding; it never discards on a failure. A Tx that knows its outcome concludes instead (`Tx.concludeKnownOutcome`): an
entry-applied commit as finalized with its stub, another commit as a late commit of a transaction applied here, an
abort as finalized. An expiring commit vote also holds an abort for a lookup, as a recovered one does, and its store
drives it meanwhile.

*"Unknown" on the discard side.* "Unknown" only lowers `vc`, so it can push a tally toward discard, never toward commit,
and a discard at the asking store is safe in every case: if T aborted, discarding is right; if T committed and was
finalized, a counted commit voter that never acknowledged has an UnackedCommits entry, written before any acceptor
forgot T (P14), which its pre-discard lookup finds; every other asker holds nothing it is owed and is repaired from its
ErrorTree mark.

*Consistency across observers.* No two observers reach a commit (A, F) and a discard (C, D, E). Reported states are
final, and a store leaves a count only by deciding, after which it reports its outcome (rule 1), so observers differ
only in which stores are silent to them and which have since forgotten T:
* A against C: L1 and the exclusion of the two tallies.
* A against E: a tally was commit-certain, so every pool truly has `t` commit voters, each still voting, amnesiac
  or silent to the other observer, unless it has forgotten T, which a voter does only after T is decided (here commit),
  the safe discard-side case.
* A or F against D: the commit needs `vc >= r` at its observer, D needs `vc + s < r` at its own, and a store silent to
  one observer only adds to the other's `vc + s`.
* F against C: F's observer sees every primary store and finds no accepted abort; C needs one reported by a
  non-amnesiac store still holding T. One divergence remains, accepted: C's observer saw an abort accepted by fewer than
  a quorum (never chosen), the accepter then discarded or was finalized and forgot T, and F's observer later counts it
  "unknown". No client was told abort, F's voters exclude a conflicting commit, and the commit's missed-update marks
  repair the discarder.
* F against E: F's observer has no silence, so its `vc + k` counts every commit voter still holding or amnesiac, and E's
  observer counts at least that in `vc + k + s`.

*Why a rebuilt store counts as amnesiac.* Its acceptor state was lost with T undecided; counted as "unknown", it would
let the last holders of a decided commit discard it beside one store that never heard of T. HorizonIntegrationSuite
"holders of a chosen commit apply it past expiry though a rebuilt store forgot it".

*Liveness* with every store replied and none amnesiac: every store is a commit voter or a provable non-voter, so A or E
fires. Holding is the answer while stores are silent, and with every store replied only when `k_p + n_p >= t` or some
lock-only pool has `vc <= w - t`.

*Finalization past expiry.* A committed T must still be finalized if its driver dies past expiry. Its holders are
frozen, so a takeover driver's prepares draw no promises (only `TxCommitted`), and once the status caches forget T
(30 s after the resolution's write) no relay tells it the outcome, nor does a holder's own store relay its own entry
(10.2). The holders' expiry rounds hold, `decideKnown` seeing at least `t` holders. So when a whole round of a Tx that
knows T committed holds (checked as the next round starts, its peers given a heartbeat to answer), its store gives
its driver the Tx's own resolution, unless a driver of the store already holds the outcome
(`Frontend.onKnownCommitHeld` -> `Store.finalizeHeldCommit` -> `finalizeExpiryCommit`), and that driver finalizes T;
its `TxFinalized` ends T at every holder. Safe: the Tx's resolution is a real outcome, and finalization actions are
idempotent and at-least-once. Not gated on the Tx being idle, since the other holders' outcome-less takeover drivers
keep it busy. A finalization whose `TxFinalized` was lost here runs again (with marks and entries for stores that
forgot T, the cost of repair passes), only on this path. HorizonIntegrationSuite "a committed transaction whose driver
dies mid-finalization past expiry is finalized by its holders".

*A live finalizer is left to finish.* A finalization can outlast expiry with its driver alive (a bulk delete's
deletions wait their turn). `TxHeartbeat.finalizing` says that its sender resolved T committed, has not finalized it,
and no finalizer of its has failed. A holder that heard one, from a store of any pool, within `Frontend.driverSilence`
(`Host.txHeartbeatTimeout`, 5 s) does not call `onKnownCommitHeld` (`Tx.finalizerAlive`). Nothing else in expiry
depends on the flag: the freeze, the queries, every `ExpiryTally` rule. Safe: it only delays a takeover that no
argument needs at any given moment, and changes no vote, outcome or discard.
- Its driver dies: the heartbeats stop, and a holder takes over at the first round to end more than 5 s later. Rounds
  are at most 8 heartbeats apart, so within about 14 s.
- Its finalizer fails: the flag is off for good once an attempt has failed, and the holders finalize T as above, up to
  one each. An attempt fails only when its last action has settled, so one doomed early by an action that cannot run
  still says it is finalizing while a deletion of the same transaction waits its turn: its takeover is later.
- Its finalizer hangs without failing: no other store finalizes T while its host lives. It is alarmed
  (`FINALIZATION STALLED`). Accepted (section 12).

*A finalizer that takes over asks before it marks.* The stores may have acknowledged T long ago, to another driver, so
the marker of a finalizer started by `finalizeExpiryCommit` (a held commit, or one decided by expiry) could take every
store as having missed T. Its driver therefore sends a `TxPrepare` to every data store it has no `TxCommitted` from
(`TransactionDriver.requestAcknowledgements`), and the marker counts the answers that arrive within its `errorTimeout`
(2 s). A store that applied T and holds it answers `TxCommitted`, frozen or not; one still applying T answers when done;
one that forgot T and has its outcome cached as finalized relays it, and the driver finalizes late, writing nothing; one
that forgot T altogether, missed it or is down does not answer, and is marked. Safe:
- only a store's own `TxCommitted` clears it, under the rules a first driver uses;
- the prepare cannot change the outcome: the driver is resolved, so it sends no Accept whatever the answers. Usually
  none is a promise either, since the stores are frozen or below their floor; but both go by each store's own clock, and
  a slower one may still promise, nack or join T, which changes nothing;
- the late relay comes only from a real `TxFinalized` or late outcome, so another finalizer completed every action;
- a lost prepare or a late answer costs a needless mark, never a missing one, so it is sent once. A store still applying
  T acknowledges only the last driver that asked, so of several that take over at once the others mark it needlessly.

HorizonIntegrationSuite "a commit whose live driver finalizes slowly past expiry is finalized by no other store until it
dies", "a takeover past expiry marks a store that missed the transaction", "a live driver whose finalizers fail does not
keep the other holders from finalizing past expiry" and "a commit decided by expiry marks only the store that missed the
transaction".

*Drivers and the client past expiry.* A driver past the horizon plus the margin with no outcome is stopped and removed
once its store holds no Tx for T (`Store.removeExpiredDrivers`); one with an outcome keeps finalizing.
`SimpleClientTransactionDriver` stops at its clock's start + horizon + `MaxStartLead` and completes `Unknown` (or keeps
the `Committed` it learned from votes); `TransactionImpl` fails the commit with `TransactionOutcomeUnknown` and records
nothing in the client's status cache. `TransactionAborted` is final. `StopRetrying.unlessCollision` and the other retry
sites retry Unknown as they do an abort (10.11).

*Tests.* ExpiryTallySuite (one test per rule, `dataLost`, the forgotten-primary and lock-only cases);
ExpiryTallyConsistencySuite (exhaustive over the true final states of small pools, changed and lock-only, with
forgotten stores: no observer commits over a chosen abort or where a conflicting commit was possible, and no split
other than the accepted C-then-F one); FrontendSuite and StoreSuite floor and expiry tests; HorizonIntegrationSuite;
FastCommitIntegrationSuite; TransactionDriverSuite.

### 10.11 Retried unknowns

`TransactionOutcomeUnknown` may mean committed, and every `transactUntilSuccessful*` call re-runs its `prepare` with
fresh reads against what that attempt wrote. Safety is not at stake (a retry whose reads predate the commit's apply
collides with it and re-reads); the question is what the re-run does with work already done.
`StopRetrying.collisionRetry()` returns a `CollisionRetry` that records whether an earlier attempt ended Unknown
(`mayHaveCommitted`). A site that is not naturally idempotent accepts its own post-commit state as success only then
and stages nothing; "its own" is decided by an id or key fixed outside the retry closure, or by the exact state the call
writes, and post-commit announcements the committed attempt's `tx.result` would have made are made by the retry.
Guarded this way: `HostServices.initializeTaskExecutor` (an existing root is used), `BaseAspenClient.failStorageDevice`
and `createSystemDurableTask` (one task id per call), `SimpleTaskExecutor.allocateTaskNow` (one key per call),
`StoreRebuilds.requestRebuild`, `DeviceMetadata.adoptDevice`, `AspenClient.abortStoreTransfer`, `transferStore`,
`replaceRebuild`, the `BaseAspenClient` creates (`runIdempotentCreate`), and
`DeviceMetadata.updateStateForTransferredStore`/`markRebuiltStoreActive`. Tests: CommittedUnknownRetrySuite,
DeviceAdoptionSuite, SimpleTaskExecutorSuite; `TestNetwork.reportCommitAsUnknown` has stores commit while the client is
told Unknown. Accepted residuals are listed in 12.

### 10.12 Abort paths audit

P-VC says that once every object of T has `t` commit votes, T resolves only as commit. Let `c_o >= t` be the commit votes
on each object `o`; each store has one vote, so `a_o <= w - c_o <= w - t`.

| Path | Why it cannot abort T once `c_o >= t` everywhere | Code |
|---|---|---|
| Driver tally, abort-certain | Needs `a_o > w - t` on some object | `TransactionDriver.receiveTxPrepareResponse` |
| Driver tally, undecided | Never proposes abort (P7a) | same |
| `Proposer.proposalValue` adopting an accepted abort | Every proposal source is the tally (above) or a re-proposal of an accepted abort (recursively the same); proof holders, expiry and late resolution propose nothing (L1) | `Proposer.proposalValue` |
| Proof holders and late resolution | A proof means T committed; a proof holder resolves commit only (a commit-certain tally, or `resolveLate`) and never proposes abort | `TransactionDriver.resolveLate` |
| Status-cache relays | Repeat an outcome a real resolution wrote; the cache is monotone, Committed never replaced | `Store.handleTransactionMessage`, `TransactionStatusCache.updateStatus` |
| Expiry rule 1 | Repeats a reported outcome; commit preferred | `ExpiryTally.decide` |
| Expiry C, D, E | C needs an accepted abort (L1: impossible). E needs `vc + k + s < t`, impossible while each voter holds T, is amnesiac or silent; a voter answers "unknown" only after T was decided (commit, finalized), the safe discard side. D fires only below the read threshold: a loss beyond tolerance, logged `dataLost`, or stores that forgot a finalized commit | 10.10 |
| Expiry discard of a store owed the commit | A commit voter makes its UnackedCommits lookup before discarding; a finalized commit's entries are durable before any acceptor forgot T | `Frontend.decideExpiry`, `Tx.needsUnackedCheck` |
| UnackedCommits held aborts | An abort proposal exists only as above (L1) | `Tx.heldAborts` |
| `NoClientPrepare` votes | Cast only by stores that never saw the client's prepare, so not among the `c_o` voters; they count in `a_o <= w - c_o` | `Tx.awaitingClientPrepare` |
| `OutcomeKnown` votes | Cast only by a Tx that had no vote when it learned the outcome, so not among the `c_o` voters; they count in `a_o <= w - c_o`, and a store with a commit vote never casts one | `Tx.determineDisposition` |
| `InvalidDescription` votes | Every store of the pool votes abort, so `c_o = 0` there | `Tx.invalidDescription` |
| A prover's saved abort vote | Not a commit voter; T committed; counts in `a_o` | `Tx.proveCommitted` |

`TxResolved(false)` and `TransactionResolved(false)` are sent only by a driver whose `Learner` saw a quorum accept abort,
or as a relay of one (P10). The client never completes `Aborted` on votes. The one divergence the expiry rules admit
(C-then-F over an unchosen abort) involves no abort a client was told or Paxos chose. On the commit side, F commits only
where every pool has more than `w - t` live commit voters holding T's locks; a reported commit vote is durable, so
its locks survive a crash of its store.

---

## 11. Failure scenarios

"Safe" = no split decision, no loss of a decided commit, no applied update of an aborted transaction. "Live" = the
transaction eventually resolves without operator action given a healthy quorum.

### 11.1 Message-level faults

| Fault | Outcome | Why |
|---|---|---|
| Client `TxPrepare` lost to some stores | Safe, live | The client retransmits; a store that has seen no client prepare withholds up to 5 s, then votes abort; commit needs `t` commit votes per object. |
| `TxPrepare` lost to the leader | Live after a delay | Other stores' responses wait in the Store's prepare-response cache (10 s) for a later driver; the client retransmits; an idle Tx starts a recovery driver after 5 heartbeats. |
| `TxPrepareResponse` lost | Safe, live | The driver retransmits; the store re-answers with its persisted vote. |
| `TxAccept` / `TxAcceptResponse` lost (abort only) | Safe, live | Retransmitted; the learner needs `t` distinct acceptors. |
| `TxResolved` lost | Safe, live | The driver re-sends it to stores not in `knownResolved`; `TxFinalized` carries the outcome too. |
| `TxFinalized` lost | Safe, live | The idle store's driver asks within the cache's life (5-6 s idle < 30 s); past it, peers refuse and the Tx concludes its outcome by expiry. It holds its locks meanwhile (a resolved commit holds none). |
| `TxCommitted` lost | Safe | The finalizer marks the store; repair reconciles exactly. |
| `TransactionResolved`/`Finalized` lost to the client | Safe | A commit is still learned from votes (FastCommitIntegrationSuite "the client learns commit from votes while every leader outcome to it is dropped"); a retransmit inside the horizon is answered from a Tx or the cache; past give-up the client reports `TransactionOutcomeUnknown`. |
| `TransactionVote` lost | Safe, live | Re-sent with every prepare response; the leader's outcome completes the client anyway. |
| Duplicates, reordering | Safe | 10.1-10.3; proposal ids filter stale responses; a `TxResolved` before any prepare only reaches the cache, so the later Tx learns at `TxFinalized`. |
| Message to a store on another host | Safe | `TxUnknownStore`; the endpoint is looked up again. |

### 11.2 Slow or partitioned clients and stores

| Case | Outcome |
|---|---|
| Client prepare reaches a store after a driver's | Promise and vote withheld up to 5 s, then abort; late data still adopted if the others commit (6.2). |
| Data reaches a store after the commit decision | Commit held until the data or `TxFinalized` (9.1). |
| Client partitioned longer than the cache life | It stops at give-up and reports Unknown; a retransmit landing past a store's floor is refused, so no store re-decides T. |
| Client clock ahead | A start more than `MaxStartLead` ahead of a store's clock is muted there until the clock catches up. |
| Client clock behind | A start more than the horizon behind is refused, logged with the lag. |
| Slow store | Votes late or never; the quorum decides without it; marked for repair if it missed the commit. |
| Leader partitioned from some stores | Its driver waits; recovery drivers start after 5 heartbeats of idleness; dueling resolved by Paxos. |
| Minority of acceptors partitioned | Proceeds. A larger partition: no progress, no unsafe decision. |
| A secondary pool below `t` reachable, or a silent store whose vote would decide | An abort-certain object decides abort at once; otherwise the driver waits and never proposes abort. Past the horizon plus the margin the holders decide by rules A and C-G, holding while a store stays silent; commit-vote locks are held meanwhile. |

### 11.3 Crash at each step

| Crash point | State after restart | Outcome |
|---|---|---|
| Client, before any prepare reaches a store | Nothing | Nothing happened. |
| Client, after some prepares | Stores that got its prepare hold Txs; an idle one starts a recovery driver (data-less, round >= 2) | Commits only if stores that got the client's prepare supply `t` commit votes per object; the others vote abort after 5 s. The client never learns (acceptable). |
| Store, before the vote's save completes | No record, or an older one; nothing was sent to a driver or the client | As if it never saw the prepare. T is below its load floor: the store joined T only below the join ceiling it ran under and below its clock plus `MaxStartLead`, the two bounds the floor takes the lesser of, so a retransmit is refused. |
| Store, vote saved, response not sent | Record with vote and acceptor state; a commit vote re-locks | Retransmitted prepares get the persisted vote. |
| Store, after an (abort) Accept is saved | Acceptor state recovered | P8 holds. |
| Store, after learning commit, before applying | Recovered, usually `Unresolved`, with its vote and data; re-locks | Re-learns from a driver (its own once idle), the caches, a proof or its UnackedCommits lookup. If every other store finalized and forgot, its entry applies it, and without one it acknowledged or did not count, so a late commit applies nothing. Past the floor its Tx ends by expiry, applying T through an entry. |
| Store, after the in-memory apply, before the backend commit is durable | Data still in the CRL (P13) | As above. |
| Store without a commit vote, after learning commit | Recovered with its abort or no vote | Applies nothing on the commit and reports its changed objects (9.1): it was marked unless it acknowledged a durable apply before the crash. |
| Store, after the backend commit, before the CRL data drop | Recovered; objects show the update | `doCommit` skips already applied objects. |
| Leader/driver, before its tally decided | Driver state lost | A recovery driver (round >= 2, above its own acceptor's ids) after the idle timeout. |
| Leader, after a commit-certain tally, before `TxResolved` reached the stores | Durable commit votes at `t` stores per object | A recovery driver tallies the same immutable votes and resolves commit (7.2). |
| Leader, after a quorum accepted abort, before `TxResolved` | Accepted abort at `t` acceptors | A recovery driver's promise quorum intersects it and re-proposes abort (P8). |
| Leader, during FinalizationActions | Stores hold the resolved commit and their records | A recovery driver learns it from relays or from the voters' retained votes and re-runs the finalizer (at-least-once). |
| Driver, after `TxFinalized` partly sent | Some stores finalized | The others recover through their own drivers and the cache relay. |
| Backend commit failure | Record kept; the store votes abort on that object until it reloads; its `TxCommitted` sets `keptForReplay` | After the reload the recovered vote finds its UnackedCommits entry and retries the commit (`Frontend.commitFailed`, P13). |
| CRL thread death | The store stalls | Liveness only. |

---

## 12. Accepted limitations

* **Post-load refusal.** After a reload a store refuses, for good, every T it does not hold started before its load
  floor. With a join ceiling that is at most about 3 s past the host going down; without one (a first load on a new
  host, bootstrap stores, a ceiling that cannot be read) it is `load + MaxStartLead`; within the arrival margin of a
  transfer or adoption it is `load + 10 s`. Such Ts see the store as offline and usually commit through the others; on
  a single host, or after most of a pool restarts, they end `TransactionOutcomeUnknown` at about 22 s and are retried.
* **A split on a transfer's own pool update** locks that metadata for about 45 s: its stores' expiry rounds are at 28, 29,
  31, 35 and 43 s after its start, and the arrived copy answers from 38 s (10.10). A host runs the updates of the stores
  it receives one at a time (`TransferUpdateQueue`; beside one that has not ended after 60 s, or 5 s for a store of the
  bootstrap pool), so it takes the updates of two hosts, or one and another metadata
  transaction. An arrived copy whose files cannot be read answers nothing, and such a split then lasts until it is served.
* **Size eviction** can raise the floor to about "now" on its host, making its stores refuse every not-yet-held
  transaction started before it. It needs about 130 k transactions/s per host sustained; it fails safe and is counted
  and logged. The refusal warning is limited to once per 10 s per store (`Frontend.RefusalLogPeriod`).
* **Backward wall-clock steps.** The cache's expiry runs on `nanoTime`, the floor on the wall clock; a host clock
  stepped backward by more than about 8 s (30 - 20 - 2) between a store joining T and its entry expiring reopens the
  window for that T. A backward step after T's freeze (`Tx.frozen`, `Frontend.pastExpiry`) thaws its Txs, which may
  then vote or accept after a status reply reported their state as final, so expiry observers can disagree. An
  inter-host skew beyond the 8 s bound breaks the arrival margin and the rebuilt-store mute in the same way; so would a
  zombie old copy of a rebuilt store (`systemic-loss-protection.md`).
* **Slow client clocks.** A client clock more than 20 s slow has its transactions refused.
* **Undecidable transactions.** Rule G with every store replied holds T, its locks and its CRL state indefinitely,
  logged `UNDECIDABLE TRANSACTION`. Reached only after rebuilds or forgotten stores reach a primary quorum with a
  lock-only primary object, or a lock-only pool with too few live commit voters. A repair read of a held allocation times
  out, and its entry is deferred at every pass (repair-process.md 12.8).
* **Data lost at expiry.** Rule D with `dataLost` discards a T that may have committed, because its update is held by
  fewer than the read threshold of a changed pool (rebuilds beyond `t - r` of the commit voters).
* **C-then-F divergence.** One store may discard by C over an abort accepted by fewer than a quorum while another later
  commits by F; no client heard abort, and the commit's marks repair the discarder.
* **Prefer-abort aborts.** Orphaned data-less transactions, and a live client's transactions whose prepares to a store
  are all lost for 5 s, abort there; the client retries. A recovery driver after a client crash may wait up to 5 s for
  promises from stores reached only by its own prepares.
* **Stuck waits.** An in-flight commit to a hung device withholds votes on that object for as long as it hangs
  (Backlog.txt, "Isolate every device's I/O"); expiry then treats the Tx as a non-voter once frozen. Commit-vote locks
  of an undecided T wait up to the horizon plus the margin (about 28 s) while a silent store's vote would decide, and a
  committed Tx waiting in lock order (9.1) waits as long as those locks (for good behind an undecidable holder); new
  votes colliding with it wait at most `Tx.CollisionWait`, then vote abort.
* **Finalization stalls.** A finalizer failing on every attempt keeps its transaction unfinalized (alarmed after 60 s).
  One that hangs without failing does too, while its host lives: its driver says it is finalizing, so past expiry no
  other holder takes over (10.10).
* **`lastProposer` redirect.** A client retransmit can redirect a store's `TxCommitted` to a dead leader; the store
  then gets an extra ErrorTree mark and repair (10.1).
* **Re-adoption inside the horizon.** If `t` commit voters per object all miss `TxFinalized` (lost messages, or
  crashes and recovery) while the stores that never saw T still answer prepares inside the window, a driver's tally
  is commit-certain again and resolves commit non-late; the finalization actions then re-run (idempotent; the
  allocation action records nothing for an object deleted meanwhile, cross-document-review.md 2.6), and T applies
  only at never-saw stores, which are owed it. A single voter that missed `TxFinalized` resolves late (10.5).
* **Expiry without rule B.** Past expiry with its driver lost, a committed T whose commit voters dropped below `t` in a
  pool (a rebuilt voter, counted amnesiac) holds (rule G) while any store of T is silent, where an accepted commit used
  to let rule B commit it at once; once every store replies, F decides. Holding through transient silence is intended.
* **Retried unknowns.** `FailedStorageDeviceDurableTask` (`tombstone`, `moveStore`) and
  `MigratePoolToSetDurableTask.markComplete` detect their own commit by throwing, which each step handles (a misleading
  log line, a lost best-effort nudge, one extra poll). amoebadisk's `DiskCatalog.takeOwnership` may bump the fence epoch twice
  (harmless). `RebalancingDurableService.enroll` could enroll a stale plan again only if the task finished between the
  attempts. The "done" checks of `requestRebuild`, `transferStore`, `replaceRebuild` and `abortStoreTransfer` accept a
  state someone else produced, but only after an Unknown. Durable tasks enrolled by a larger transaction
  (`UpdateAllocationGroupUsageTask`, `FsifReleaseIndicesTask`, `MigratePoolToSetDurableTask`) mint a task id per attempt;
  their callers' own guards keep a retry from enrolling again.

---

## Open weaknesses

(none)

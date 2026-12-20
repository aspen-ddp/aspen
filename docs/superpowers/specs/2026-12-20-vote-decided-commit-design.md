# Vote-decided commit: Accept carries abort only

## Intent

Every committed transaction today pays for a Paxos Accept phase that decides nothing. Once every object has its
pool's `t` `VoteCommit`s, commit is already T's only possible outcome (P-VC, `docs/safety/paxos-transactions.md`), and
the client completes `Committed` on those votes alone. The leader driver nevertheless sends `TxAccept`, each
primary-pool acceptor does a durable CRL save (`Tx.receiveAccept`), and only after `t` `Accepted` replies does the
driver send `TxResolved(commit)`.

That Accept save is a second durable CRL write per primary-pool store on every commit, plus a network round trip,
during which every commit voter keeps holding T's requirement locks. The goals, in order:

1. Remove the Accept CRL write from every commit: less I/O, less per-transaction latency at the stores.
2. Shorten lock hold time (stores apply one round trip plus one CRL write earlier), which reduces collisions on hot
   objects such as TKVL tier-0 nodes under amoebas3-style insert streams.

The client-visible commit latency does not change: the client already completes on votes.

## Goals

- A commit-certain tally resolves T directly: the driver sends `TxResolved(commit)` (and `TransactionResolved`) and
  starts finalization with no Accept.
- `TxAccept` only ever carries abort. The commit-Accept machinery and the reasoning that depends on accepted commits
  are deleted, not left dormant.
- The safety documents are rewritten so that every commit rests on votes, a proof, or an expiry rule, and every
  argument that used "a quorum accepted commit" uses "the commit voters hold T until `TxFinalized`" instead.

## Non-goals

- No change to the abort path: an abort-certain tally still proposes abort through ordinary Paxos, acceptors still
  save it, and Learner still decides it.
- No change to the client (`ClientTransactionDriver` already completes on votes).
- No change to voting, locks, CRL format beyond the acceptor's accepted value, finalization, or UnackedCommits.
- No backward compatibility with persisted CRL state or mixed-version clusters (`CLAUDE.local.md`).

## Anti-goals

- Any weakening of P-VC, L1, or the forget-floor argument. If a step in the rewrite cannot be argued as cleanly as
  today's, stop and bring it back rather than patching around it.
- Any new per-transaction cost on the commit path (e.g. a new CRL save to record "resolved").
- A late resolution that can cancel a finalizer whose marks are still owed (the failure mode below).

## Approaches considered

1. **Skip the Accept only at a commit-certain tally**, leaving re-proposal of accepted commits, proof holders
   adopting an accepted commit, expiry rule B and lemma L2 in place. Smallest code diff, but all of that becomes
   unreachable, and proof holders would wait for an accepted commit that never comes, resolving only through the late
   conditions or a `TxFinalized` (a hidden slow path).
2. **Accept carries abort only** (chosen). Everything in 1, plus deletion of the commit-Accept paths and the
   accepted-commit reasoning; proof holders decide on commit votes instead. More code and more safety-doc change, but a
   simpler protocol with a shorter safety argument, and no dead reasoning about states that cannot occur.
3. Rejected: send `TxResolved` in parallel with the Accept. Shortens lock hold time but keeps the CRL write, the
   primary goal.

The user picked 2.

## Design

### Driver: commit-certain resolves directly

In `TransactionDriver.receiveTxPrepareResponse`, the tally's all-commit-certain branch calls
`onResolution(committed = true, sendResolutionMessage = true)` instead of `setLocalProposal(true)` +
`queueAcceptMessages()`. The tally runs exactly as today (promise quorum reached, may propose, no proof, no local
proposal); only the action changes.

Consequences:
- The local proposal can only ever be abort. A later round re-queues an Accept only for an abort.
- `Proposer.proposalValue` / `maySendAccept` can only ever see accepted aborts. The undecided-tally branch that queues
  an Accept because the quorum reports an accepted value now only ever re-proposes an abort, which is still safe (L1).
- Learner only ever learns abort; `receiveTxAcceptResponse` only ever resolves abort.
- `TxCommitted` already goes to the Tx's `lastProposer`, which `Tx.receivePrepare` sets; nothing depended on the
  Accept for it.
- A commit resolution saves nothing to the CRL (today it does not either; the saved status changes only when a later
  prepare or accept re-saves). The commit path is left with exactly one durable write per store: the vote. Verify
  this while building; if any commit-path save remains, report it.

### Protocol and acceptor state: no commit value

Make "Accept carries abort only" structural rather than conventional:
- `TxAccept` loses its `value` field; `TxAcceptResponse.Accepted` loses its value (`codec.proto`, `Message.scala`,
  `Codec`).
- The acceptor's accepted state becomes "accepted abort at proposal id p" (`Option[ProposalId]`) rather than
  `Option[(ProposalId, Boolean)]`, in `common.paxos` (`Acceptor`, `Promise.lastAccepted`, `Proposer.highestAccepted`)
  and in `TransactionRecoveryState`'s persisted acceptor state.
- `TxStatusResponse.TxStatus.accepted` becomes a boolean "accepted abort".
- Whether `common.paxos` keeps a generic value type with the driver always passing abort, or is specialized to
  abort-only, is the builder's call; prefer whichever leaves less code and makes a commit Accept unrepresentable at
  the message and CRL layers.

### Proof holders decide on commit votes

Today a proof holder (paxos-transactions 10.5) adopts an accepted commit reported in its post-proof round (resolving
non-late and finalizing), or, given a current-round promise quorum with no accepted commit, resolves late inside the
horizon (late condition 1), on the argument "the proof shows a quorum accepted commit; an acceptor forgets a
committed T only on `TxFinalized` or a late outcome; so a quorum without it means T was finalized".

With no accepted commits, the same structure holds with commit votes in place of accepted commits:

- **Adopt:** a proof holder resolves commit non-late (`onResolution(true, ...)`) and finalizes only on a
  commit-certain tally of its current round: the same evidence any other driver resolves on. It runs the tally it
  skips today (the prover's own abort vote counts in `a`, which cannot make the tally abort-certain while `c >= t`).
  An undecided tally that shows some commit votes waits: for more replies, a late `TxResolved`/`TxFinalized` (late
  condition 2, e.g. the finalized relay of a store that forgot T), or expiry. *Designer's call, after review:* adopting
  on any single commit vote was rejected. A commit voter that missed `TxFinalized` (lost message, or a crash and
  recovery) still holds its vote after its peers forgot T; its own driver's quorum would contain its own `VoteCommit`
  plus provers, and adoption would re-run the finalizer and re-apply T, the replay that late resolution exists to
  prevent (`resolveLate`, the replay-pins design). Requiring a commit-certain tally keeps that case on the late path,
  as today, where such a voter holds no accepted commit. Non-late resolution then needs `t` voters per object all
  still holding T, the same condition under which today's non-proof drivers resolve non-late, so this adds no new
  replay case.
- **Late condition 1:** a current-round promise quorum of valid primary-pool acceptors none of which carries
  `VoteCommit` resolves late, inside the horizon by the driver's clock only (unchanged guard).
  Argument to write into 10.5: every commit outcome rests on `t` primary commit voters (commit-certain tally) or on
  more than `w - t` of them (expiry rule F; rule A has `vc >= t`), so the commit voters intersect every primary
  quorum. A commit voter keeps T (and answers a prepare with its vote or its resolution, never as memoryless) until
  `TxFinalized`, a late outcome, or an expiry conclusion; a rebuilt voter is muted. So a quorum showing no commit vote
  means T's finalization completed. Expiry commits keep their existing horizon argument (they exist only past
  horizon + margin), unchanged.
- The tracking moves from `Proposer` (`roundHasAcceptedCommit`, `prepareQuorumWithoutAcceptedCommit`,
  `commitProven`, the proof branch of `proposalValue`) to the driver, which already records each round's
  dispositions in `peerDispositions`. `Proposer` loses those members.
- A proof holder still never proposes abort.

Checked against the code during review: a Tx holding a commit vote always reports it in its promise
(`Tx.answerPrepareWithState`); it is silent only when muted (rebuilt, counted amnesiac) or frozen (past horizon plus
margin, which never overlaps the in-horizon late condition). A cached committed outcome is relayed as
`TxResolved(commit)`, late only when the entry is finalized or late. `peerDispositions` resets each round and also
records non-primary and invalid acceptors, so late condition 1 must count only valid primary-pool promises.

Other readers of the accepted value, all to update: `ExpiryTally` (`ac`, `aa`), the status codec (`acceptedCommit`),
the `LogContent` mask bit, and `Tx.mayProve` / `Tx.highestProposal` (which only test whether anything was accepted).
Nothing in repair, rebuild or UnackedCommits reads it.

### Expiry (`ExpiryTally`, paxos-transactions 10.10)

- Delete rule B (commit by an accepted commit) and lemma L2; delete the `ac` count.
- Rule D's `dataLost` condition loses its `ac >= 1 ||` disjunct.
- Rules A, C, E, F, G and rule 1 are unchanged; C's `aa` is the boolean "accepted abort".
- Known liveness cost: rule B used to commit an expired T with `ac >= 1` and `vc >= r` while some store was silent;
  without it such a T holds (G) until the silence ends, then F decides. This only arises past expiry with a lost
  driver and a rebuilt or silent commit voter, and holding through transient silence is the intended behavior.
  State it in the doc's accepted limitations.

### Things deleted

- The commit branch of the tally's Accept, commit re-proposal, proof-holder adoption of accepted commits.
- `Proposer`'s accepted-commit tracking and `commitProven`.
- Expiry rule B, lemma L2, `ac`.
- Any comment, CLAUDE.md line, or safety-doc sentence that describes a commit being accepted.

## Documents to update

- `docs/safety/paxos-transactions.md`: section 2 (overview, normal-case flow: hops 3-4 now abort-only; the "Why not
  self-generated Accepts" paragraph is replaced by the vote-decided commit rationale), P2's residual (now about abort
  proposals only), P6, P8 (Paxos chooses only abort; commit is decided by votes; they exclude each other by L1 and the
  tally's classes), P10 (driver announces commit on a commit-certain tally), P-VC, 5 (flow diagram and table), 7.1-7.4,
  10.3, 10.5 (rewritten as above), 10.10 (rule B, L2, D), 10.12 audit, 11.3 crash-at-each-step rows for Accept,
  12 accepted limitations (the rule-B liveness note).
- `docs/safety/transaction-recovery.md`, `crash-recovery-log.md`, `cross-document-review.md`, `rebuild-process.md`:
  every reference to an accepted commit or to the Accept save on commit.
- `server/transaction/CLAUDE.md` (Paxos, Proofs and late resolution, expiry rules), `server/crl/CLAUDE.md` if it
  describes the accept save; `common/network/CLAUDE.md` if it lists `TxAccept`'s fields.
- Remove the item from `Todo.txt`.

## Testing

- Existing suites that expect a commit `TxAccept` (TransactionDriverSuite and others) change to expect direct
  resolution; tests of accepted-commit adoption and rule B are removed or rewritten to the vote-based rules.
- New TransactionDriverSuite cases: a commit-certain tally sends `TxResolved(commit)` and no `TxAccept`; a proof
  holder with a commit-certain tally resolves non-late and runs its finalizer; a proof holder whose quorum is its own
  store's `VoteCommit` plus provers (a voter that missed `TxFinalized`) does not adopt, and resolves late from a
  finalized relay; a proof holder with a quorum lacking commit votes resolves late inside the horizon and waits past
  it; an abort-certain tally still goes through Accept.
- ExpiryTallySuite: rule B cases removed; D's `dataLost` without `ac`.
- An integration test where the leader's `TxResolved` is lost to one store: that store's driver re-tallies the
  immutable votes and resolves commit without Accept.
- The full suite must pass under normal load, and stay flake-free under the loaded-run procedure in `Todo.txt`.

## Measuring success

Run `KVInsertBenchmark` (insert, insert-paused-5ms, overwrite-small, overwrite-node rows) before and after, and
report the change in commit latency percentiles and split-collision counts. Also report CRL writes per committed
transaction before and after (expected: from 2 to 1 at primary-pool stores). Expected: store-side commit time and lock
hold time drop by roughly one network round trip plus one CRL save; client-observed commit latency is unchanged.

## Left to the builder

- Generic vs abort-specialized `common.paxos` types.
- How the driver tracks commit votes in the current round's valid primary-pool promises.
- Test fixture changes and naming.
- The order of code and doc changes, provided the safety doc rewrite of 10.5 and 10.10 is done and reviewed before
  the driver change is considered complete.

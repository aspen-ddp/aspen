# Stopping false missed-update marks at their source

Status: design, awaiting approval (2026-12-28). Source: Todo.txt, first item.

## 1. Intent

A copy that blocks transactions should be repaired within about 30 s. Repair finds it only once its ErrorTree entry is
written, and under a bulk delete the entry waits behind 10,000 to 38,000 others in `MissedUpdateMarker`'s queue.

Most of those are false. In the three logged runs of 269a9b4e, at least 68 to 88% of marks came from transactions about
30 s old, not the 2 s of `errorTimeout`:
1. A delete commits everywhere, but its `DeletionFinalizationAction` waits behind the limit of 16 per pool and host
   (`FinalizationGates`), so its driver, alive and heartbeating, has not finalized it.
2. At 28 s (horizon plus expiry margin) its other holders begin expiry. A round that holds makes each finalize the
   transaction itself (`Store.finalizeHeldCommit`), since a heartbeat does not say whether its driver knows the outcome.
   This happened to 23,000 to 25,000 transactions a run, nearly always on two hosts each.
3. The stores' `TxCommitted`s went to the first driver. The new finalizers hear none, so after 2 s they mark every
   object on every store, and write UnackedCommits entries for every store that hosts a changed object.

Each duplicate finalizer also queues the deletion again on its own host, which probably lengthens the backlog.

## 2. Goals, non-goals, anti-goals

Goals
- A committed transaction whose driver is alive and finalizing it gets no second finalizer, however long that takes.
- A finalizer started by expiry marks only stores that do not acknowledge the commit.

Non-goals
- The order or batching of the marker's queue, cheaper deletions, the limit of 16, and ordinary contention.
- A guarantee of 30 s. The runs decide what is left to do.

Anti-goals
- A store that missed a transaction going unmarked.
- A committed transaction left unfinalized because its driver died.
- Any new message, save or wait for a transaction that finalizes normally.

## 3. Approaches

1. The heartbeat says its driver is finalizing. Removes the duplicates, but after a host dies with many deletions queued
   the survivors still mark falsely.
2. A finalizer that takes over asks the stores what they applied. Makes marks accurate, but each deletion is still done
   up to three times.
3. **Both (chosen by the user).** They cover each other's gap, at the cost of two changes to the recovery arguments.

## 4. Design

### 4.1 The heartbeat says the driver is finalizing

`TxHeartbeat` gains `finalizing: Boolean`: the driver resolved T committed, has not finalized it, and none of its
finalizers has failed. A `Tx` remembers when it last received one with the flag set, from a store of any pool, since a
learn-only driver finalizes too. What counts as driver activity (`Tx.lastEvent`, `fromProposer`) does not change.

`Frontend.expiryHeartbeat` calls `onKnownCommitHeld` only if the Tx has received no such heartbeat within
`Host.txHeartbeatTimeout` (5 s). Everything else in expiry stays: the freeze, the queries, every `ExpiryTally` rule.

- **Driver dies:** its heartbeats stop, and a holder takes over at the first expiry round to end more than 5 s later.
  Rounds are at most 8 heartbeats apart, so within about 14 s; today it can be up to 8 s.
- **Finalizer fails** (an action type its host lacks, say): the flag is off once an attempt has failed, which is when
  its last action settles; other holders then take over as today.
- **Finalizer hangs without failing:** no second finalizer starts while its host lives. It is alarmed as
  `FINALIZATION STALLED`, as today. This is the accepted cost.

Safety: this only delays a takeover that is itself optional at any given moment. No vote, outcome or discard changes.

### 4.2 A finalizer that takes over asks first

`Store.finalizeExpiryCommit` serves both a held commit and a commit decided by expiry. After giving its driver the
resolution, it has the driver send one `TxPrepare` (`fromClient = false`) to every data store of T. The finalizer's
marks already wait `errorTimeout` (2 s), and use every `TxCommitted` that arrives before then.

| The store | Its answer | Result |
|---|---|---|
| applied T, still holds it | `TxCommitted`, with its errors and `keptForReplay` | marked only for what it reports |
| is still applying T | `TxCommitted` to its last proposer, now this driver, when done | not marked if within 2 s |
| forgot T, outcome cached as finalized | the existing late relay | this driver finalizes late and writes nothing |
| forgot T, nothing cached | none: T is below its forget floor | marked, as today |
| missed T, or is down | none | marked, as today |

Safety:
- Only a store's own `TxCommitted` clears it, under the rules a first driver uses.
- The prepare cannot change the outcome: the driver is already resolved and proposes nothing, a frozen acceptor
  promises nothing, and no store below its floor joins T.
- The late relay comes only from a real `TxFinalized` or late outcome, so another finalizer has completed every action.
- A lost prepare or a late answer costs a false mark, as today, never a missing one. So it is sent once, not repeated.

## 5. Testing

Deterministic, in the existing suites:
- a stalled finalizer whose driver heartbeats past expiry: no other store finalizes T, and nothing is marked;
- its host then dies: a holder finalizes T, and no store that applied T is marked or given an UnackedCommits entry;
- the same with one store that missed T: that store is marked, and only that one;
- a failing finalizer clears the flag, and another holder finalizes T;
- a commit decided by expiry marks only the stores that do not acknowledge it;
- the codec round trip of the new field, and a finalizing heartbeat from a secondary pool's driver;
- HorizonIntegrationSuite's existing "driver dies mid-finalization past expiry" still passes.

Then `sbt publishLocal` with the amoebafs and amoebadisk tests, and three runs of the Todo item's bulk delete, compared
with fix-1 to fix-3: marks from transactions over 28 s old, `finalizeHeldCommit` count, peak queue, drain time, missed
deletions repaired, and the longest time a clean-up transaction kept failing. Success for this change is that the first
two fall to near zero. The last decides whether the Todo item is closed or rewritten with what remains.

## 6. Documentation

`docs/safety/paxos-transactions.md` 10.10 ("Finalization past expiry"), `docs/safety/transaction-recovery.md` (4.1, 5.1,
6, 9, 10.3), `server/transaction/CLAUDE.md`, and both affected Todo items (this one and the missed deletions).

## 7. Left to the builder

Names, where the time of the last finalizing heartbeat is kept, how the driver exposes the prepare, and log wording.

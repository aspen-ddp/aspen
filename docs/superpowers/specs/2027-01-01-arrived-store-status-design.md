# An arrived store answers expiry queries before it is served

Status: approved 2027-01-01.

## Intent

A store is offline from its close at the source until `updateStateForTransferredStore` commits. For a store of the
bootstrap pool that update is a transaction of the store's own pool. If the two stores left (Replication(3,2)) split
their votes on it, one commit and one abort, nothing ends it:

- by votes: the third store's vote is needed, and it is offline;
- by expiry (`docs/safety/paxos-transactions.md` 10.10): rule G holds while a store is silent, and it is silent;
- by the store's return: it is loaded only after the update commits.

Two stores arriving together on one host did this in the integration suite: both updates write the same two device
states. Cluster metadata was then locked for good. `TransferSplitVoteSuite` reproduces it.

Loading the store early would not let it vote: it refuses every transaction started before its load floor. What ends
the transactions on its return is its answer to `TxStatusRequest`. So the arrived copy gives that answer, and only that.

## Goals

- A transaction left undecided because a store is in transfer ends by expiry once the store's copy has arrived.
- Two metadata updates of one receiving host do not collide with each other.

## Non-goals

- Deciding such a transaction before expiry. A split still locks its objects for about 45 s.
- A store whose bytes are still being shipped. It has no complete copy to answer from until it arrives.
- A store offline for another reason (host down, rebuild, shelved device).

## Anti-goals

- The arrived copy must not vote, promise, accept, apply, or serve a read. A transfer stays abortable to the source.
- No change to `ExpiryTally`, to voting, or to the load floor.

## Approaches considered

1. **Serve the store before its update commits.** The original choice. It works only through expiry too, and once the
   copy has accepted a write, an abort back to the source loses it. Needs a durable point of no return agreed by two
   hosts.
2. **The source answers** from its closed copy, as the pool still names it. Rejected: a source that has not heard of the
   update's commit could answer "unknown" for a transaction the served copy has voted on.
3. **The arrived copy answers** (chosen by the user). The answer is the one the store would give if loaded at that moment.

## Design

### 1. What the arrived copy answers

For T, the answer is what the store, loaded here now, would report. The first row that applies:

| The arrived copy's state | Answer |
|---|---|
| A saved transaction entry for T | its saved status, commit vote and accepted abort, `holdsAcceptorState = true` |
| The host's status cache has T's outcome | that outcome; also amnesiac if T started before the copy's `acceptor-since` |
| T started before the copy's `acceptor-since` | amnesiac |
| Otherwise, an applied stub for T included | "unknown" |

A loaded store has dropped a stub of that age (`expireStubs`), so it too answers "unknown". Silence would hold a peer
that missed `TxFinalized` for good.

The saved state is `crl_save.log` and `acceptor-since`, read once by a job on the device's lane when the copy has arrived
and kept in memory until the copy leaves Arrived. If either cannot be read, the copy answers nothing.

Votes cast before the transfer matter as well: a transaction the store voted on just before it closed can hold the same
locks, and its vote may never have reached a driver.

### 2. When it may answer

All of these, else it is silent, as today:

1. T started more than `horizon + expiryMargin + AcceptorSinceMargin` before this host's wall clock: 20 + 8 + 10 = 38 s
   by default.
2. The copy is Arrived, for transfer X, and has not begun its move to Live.
3. After 1 held, a fresh read of the pool state and the source's device state showed that the pool still names the
   source, and that the source's entry is TransferringOut to this device with transfer X. One read serves all queries
   waiting for it.

**Why an answer stays true.** It is wrong only if some copy of the store later votes or accepts in T. Two rules stop a
loaded store from doing so, each by its own host's clock: a T it does not hold is refused below the forget floor, at
most 20 s after T's start; a T it does hold, one recovered from its save file included, is frozen 28 s after T's start
(`Tx.frozen`). The floor does not cover held transactions, so the limit in 1 is measured from the freeze.

- *This copy*, loaded here or by a host that adopts the device first: T is past both on any clock less than 10 s behind
  this one. The system already assumes at most 8 s between hosts.
- *The source's copy*: it is served again only once the tree shows its entry Active with no transfer
  (`CopyDecision`, ReinstateOut; adoption applies the same test). The read in 3 shows that had not happened when T was
  already 38 s old, so the same margin covers any later load there.
- *A rebuilt copy*: a rebuild needs the entry changed first, which 3 excludes up to the read; afterwards
  `acceptor-since` mutes it for T.

Without condition 3, a host that missed an abort would answer for a store that is being served at the source.

**The read cannot itself be stuck.** It needs the read threshold, two of three stores, and no vote. A read parked behind
an undecided commit is answered after `ParkedReadWait`.

### 3. How the question reaches it

The pool names the source, so `TxStatusRequest` goes there and is dropped. Forwarding by the source would fail if the
source host died, which is one tolerated failure. Instead:

- While a host holds an Arrived copy whose update has not finished, it gossips `StoreArrived(storeId, hostId, timestamp)`
  on arrival and every 5 s. Hosts keep it in memory for 30 s. Clients ignore it. It does not go through
  `GossipRetransmitter`, where it would replace a pending `StoreMoved` or `StoreOffline` of the store.
- Gossip is not delivered to its sender, so the host also records its own arrivals: a store it serves may hold T.
- An expiry round sends each request as today, and for a store with a live `StoreArrived` also sends that host an
  `ArrivedStoreStatusRequest`, a new `HostMessage` carrying the same request.
- The answer is an ordinary `TxStatusResponse` from the store. Nothing else is routed by `StoreArrived`.

The gossip is a hint: a stale or lost one costs a wasted or missing message. Safety rests on section 2 alone.

### 4. One metadata update at a time

A host runs its `updateStateForTransferredStore` calls one at a time, in order of arrival, with these rules:

- A waiting bootstrap-pool store goes before the others, and waits at most 5 s: then it starts beside the running update.
  The running one may be waiting for a read that only this store's return completes, so an unbounded wait could
  deadlock.
- Any other store waits at most 60 s, as a failing update is retried without end. (Added after the review.)
- A waiting store is not yet recording. An abandon, an abort, or its device's shutdown or unload removes it, and its
  copy stays Arrived as after a crash. Its turn starts by checking that the copy is still this transfer's.
- While it waits, its receive attempt stays registered, so no second one starts, and its copy answers queries.

This removes the common cause. Updates of two hosts, or an update and a management transaction, can still split, and then
sections 1 to 3 end them.

## Accepted limitations

- A split costs about 45 s of locked metadata: peers ask at 28, 29, 31, 35 and 43 s, and the copy answers from 38 s.
  Clients see `TransactionOutcomeUnknown` at 22 s and retry.
- While a store's bytes are still being shipped, a split holds until they have arrived.
- If the receiving host dies after arrival, a split holds until it is back.

## Tests

1. `TransferSplitVoteSuite`, first test: fails today, must pass. It runs the updates together, so it also needs a seam
   that turns section 4 off. The suite's second test stays.
2. The same with the source host down after the ship.
3. A store of T's pool on the receiving host itself also ends T.
4. Two arrivals on one host: the second update starts only after the first ends; a bootstrap-pool store goes first, and
   starts after 5 s beside an update that does not end; a shutdown removes a waiting one.
5. Each row of the table in section 1, and an unreadable save file.
6. Silence: T younger than the limit; the transfer aborted with this host unaware and the source serving; another
   transfer's copy; a copy moving to Live. Also a saved entry with no vote, reloaded by a source whose clock is 8 s
   behind: it must be frozen.
7. `ExpiryTallyConsistencySuite`: an arrived copy's answers are among the states it already covers; extend it if not.
8. The integration suite with automatic rebalancing on again.

The 38 s limit needs a seam, as the horizon has, so tests stay fast.

## Documents to change

`docs/safety/paxos-transactions.md` 10.10 and 12, `docs/safety/cross-document-review.md` if it lists who may answer,
`server/host/CLAUDE.md`, `server/store/CLAUDE.md`, `common/network/CLAUDE.md`.

## Left to the builder

Class and file names, the protobuf field numbers, and how queries waiting for one read are grouped.

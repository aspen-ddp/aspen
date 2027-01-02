# Diagnosing slow operations

Aspen logs a line when a read, a transaction or a process is slow, and the line names the operation, so a slow
operation can be followed from the client to every host that took part. This guide lists every such line: its exact
prefix, its fields, and when it fires. Design: `docs/superpowers/specs/2026-12-11-slow-operation-diagnostics-design.md`.

Every line for an operation carries its transaction ID (`Tx <id>`) or read UUID, so `grep` on the ID finds them all.
Lines are logged at warn unless noted, so the default `info` level shows them.

## Flags

The flags are accepted by `aspen` and every program built on the `cmdline` toolkit, in any position:

| Flag | Effect |
|---|---|
| `--log-level=<level>` | Default level (trace, debug, info, warn, error). Default info. Repeatable |
| `--log-level=<package>=<level>` | Overrides one package or class prefix, above or below the default |
| `--slow-op-threshold=<duration>` | Age at which an unfinished operation is first reported, e.g. `250ms` or `2s`. Default 1 s |
| `--no-slow-op-reports` | Turns off every report below that is tied to the policy, including the process detectors |

Examples: `--log-level=debug` for everything; `--log-level=io.github.aspen_ddp.aspen.server.transaction=trace` for one
package; `--slow-op-threshold=250ms` to catch shorter stalls.

## Reporting rules

- **Threshold and backoff.** An unfinished operation is first reported when it is as old as the threshold (the line's
  `age`), then again after the threshold, then after doubling gaps (2x, 4x, ...) capped at 30 s. A finished operation
  is not reported again.
- **Completion lines.** A transaction or read that took the threshold or longer logs one more line when it finishes,
  with where the time went (phases).
- **Cap per pass.** At most 5 operations are described in detail per check pass, oldest first. The rest are summarized
  in one line: `and N more slow <kind>, oldest <ms>ms` (kind is `transactions`, `reads`, `transactions on store S`,
  `transaction drivers on store S` or `parked reads on store S`). `N` counts every slow operation of the kind not
  described in that pass, including those described in an earlier pass and not yet due again under the backoff, and
  `oldest` is the oldest of them. The summary of a kind is logged at most once per 10 s, with the latest count.
- **Cap on completion lines.** After a stall clears, every operation in flight would finish slowly at once. A client
  logs at most 5 completion lines per sweep, and a store at most 5 per heartbeat, counting its `Late client prepare`
  and `Late TxResolved|TxFinalized` warns among them. The rest are counted, and the next sweep or heartbeat logs, at
  most once per 10 s: `and N more slow completions not shown` (client) or `and N more slow completions or
  late-message warnings on store S not shown` (store).
- **Phases** read `label 12ms, label 950ms, ...`, in the order the milestones were reached (which can differ from the
  order listed for each line below: a store can vote on a driver's prepare before the client's prepare arrives).
  Each duration is measured from the previous milestone reached, the first from the operation's start. A milestone
  never reached is left out, which is itself information.
- **Cost.** A fast operation only writes a few `Long` fields. Strings are built only when a report is due.
- Where checks run: the client's sweep runs on the client's background scheduler every quarter of the threshold
  (clamped to 100 ms to 1 s). A store's checks run in its heartbeat on its own executor.

## Client lines

### `SLOW TX <txid> age <ms>ms: <state>; votes <v>; no reply: <stores>; retransmits <n>; leader <s>; give-up in <ms|n/a>; objects <desc>`

An unfinished client transaction, past the threshold and due under the backoff. `state` is one of `waiting for votes`,
`waiting for more votes` (some arrived), `outcome known from votes; waiting for the leader`. `votes` lists each
store's vote and how long ago it arrived (`index=disposition@<ms>ms ago`, e.g. `0=VoteCommit@1830ms ago`); `no reply`
lists the stores that have not voted; store names are pool indexes when
all are in one pool, otherwise the full store ID. `retransmits` counts prepare resends, `leader` is the designated
leader, `give-up in` is the time before the client reports an Unknown outcome. `objects` describes the transaction's
objects.

### `SLOW TX <txid> completed <outcome> in <ms>ms: <phases>`

A client transaction that finished and took the threshold or longer, from `TransactionImpl.commit`. Phases: `send`,
`first vote`, `outcome from votes`, `leader outcome`, `completed`.

### `SLOW READ <readUUID> <type> <objectId> age <ms>ms, resends <n>, comment "<text>": <replies>; no reply: <stores>`

An unfinished client read. `replies` is each store's last reply and how long ago it arrived:
`index: <revision>@<timestamp> locks=<count>[ids], <ms>ms ago` (at most a few lock IDs shown) or
`index: <error>, <ms>ms ago`. `no reply` lists stores never heard from. A store showing locks is held
behind a transaction in flight: look that transaction up (below).

### `SLOW READ <readUUID> of object <id> took <ms>ms and <outcome>. Retries: <n>. Re-reads for locks of committed transactions: <n>. Re-reads of disagreeing replies: <n>. Phases: <p>. Last replies: <r>`

A read that finished or timed out slowly. `Re-reads of disagreeing replies` counts the rounds in which a threshold of
stores had answered but could not be restored (commits in flight) and every answering store was read again
(`BaseReadDriver.rereadIfStalled`). Phases: `to first request`, `to first response`, `to threshold` (read
threshold reached), `to completion`. `Last replies` reads as in the snapshot above, the ages measured at completion.

## Host lines (one per store involved)

### `Stuck Tx <txid> on store <store>, blocking <n>. Blockers: <list>. Age: ...`

A transaction at a store that has not been applied past the threshold while it holds locks, holds a commit, waits for
lock holders, in-flight commits or lock order, or has a backend commit in progress, or while it has neither voted nor
learned the outcome. The last is the store's side of a client's `no reply`: `ClientPrepared: false` means it awaits
the client's prepare (which carries its object data), `PendingLoads` above 0 that its objects are still being read
from the backend. `blocking n` counts the store's
transactions waiting on this one. Each blocker reads `blocker <txid> age <ms>ms locked=<b> committing=<b>
resolution=<r>` (or `<txid> (no Tx here)`), one level deep; an in-flight backend commit is resolved to its committers.
The state summary fields: `Age`, `Idle` (since the last event), `Vote`, `Resolution`, `Finalized`, `Locked`,
`CommitHeld`, `Committing`, `Committed`, `PendingLoads`, `PendingCommits`, `ClientPrepared`, `Recovered`, `Waiting on`,
`Awaiting commits of`, `Commit queued`, `Apply waits for`, `Held aborts`, `Last proposer`, `Object revisions`.
Follow the chain: grep the blocker's ID.

### `Stuck driver of Tx <txid> on store <store>. Age: ... Resolved: ... Value: ... Votes: ... Accepted: ... Stores not known resolved: ... Finalizer: ...`

The store's Paxos/finalization driver for a transaction has not finalized past the threshold. `Votes` lists
`disposition=count` pairs of the peers' votes (e.g. `VoteCommit=2,VoteAbort=1`), `Accepted` the peers that accepted, `Stores not known resolved` lists the stores (pool indexes) not yet
known to have the outcome, `Finalizer` is the finalizer runner's status.

### `SLOW TX <txid> on store <store> finished in <ms>ms: <phases>`

A store's transaction took the threshold or longer, logged as the store forgets it. Phases: `client prepare` (the
client's prepare arrived), `voted`, `outcome`, `applied`, `backend committed`, `forgotten`. The last runs from the
previous milestone until the store forgot the transaction: usually the wait for its finalization.

### `Late client prepare for Tx <txid> on store <store>, <ms>ms after the transaction started. <state>`

The client's prepare, which carries the store's object data, first reached the store threshold-late. The store may be
unable to vote or apply and be behind on the object until it is repaired. A cause is a stall on the client or its
network (see the process lines). Capped with the completion lines (Reporting rules).

### `Late TxResolved|TxFinalized from <store> for Tx <txid> on store <store>. <state>`

An outcome reached a store while it still held the transaction's locks, unresolved, with the transaction at least the
threshold old (its age since the store created it, not the time its locks were held). Capped with the completion
lines (Reporting rules).

### `Parked read <readUUID> of <objectId> on store <store> answered after waiting <ms>ms with its commits still locked: <blockers>`

A read the store parked waiting for named committing transactions (`Frontend.parkedReadWait`, 1 s) was answered at
the end of the wait with those transactions still holding locks, having waited the threshold or longer since the
store first parked it. A client parks the same read again after each such answer, so the wait counts from the first
park, and each read UUID is reported once. Each blocker is described as in `Stuck Tx`. Only reads whose holders are
still locked are reported.

### `FINALIZATION STALLED: store <store> drives <n> committed transactions unfinalized for over 60s; oldest <txid> <s>s, <n> finalizer failures, last: <error>; others: <ids>`

Logged at error, at most once per minute per store while a committed transaction stays unfinalized for over 60 s:
a finalization action keeps failing, a metadata pool cannot take the marker, or an entry is too large. `others` lists
up to 10 more, then `and N more`. This is not governed by the threshold.

The actions that record an allocation or a deletion in a pool's allocation tree retry by themselves, so they show here
with 0 finalizer failures. Their cause is in the next message.

### `Allocation tree <inserts|removals> of pool <pool>: <n> failed 5 times or more and will be tried again. <key> failed <n> times, now with: <error>`

Logged at warning by the host running the actions, at most once a minute per pool and kind, while entries of the pool's
allocation tree cannot be recorded. Usually the pool holding the tree, or for inserts the objects' own pool, is
unavailable. Nothing is lost: the transactions stay in the CRL until their entries are recorded.

### `Abort votes over <ms>ms: <n>. <Reason>: <errors> from <t> transactions on <o> objects (most: <objects>); Collision waits: ...`

Logged at info about once a second while abort votes happen, one per host. Per failed requirement type: error count,
distinct transactions, distinct objects and the three most-hit objects. `Collision waits: n (outcome=count), average
<ms>ms, max <ms>ms` summarizes transactions that waited for a lock holder rather than voting abort. A hot object
(collisions) appears here.

### `Backend timing over <ms>ms. <stage>: <count> avg <ms> max <ms>[, avg size <n>]; ...`

Logged at info about once a second while writes happen, one per host. Stages: the store's commit view, `rocksdb pool
wait`, `rocksdb write (ops)`, `rocksdb commit`, `fsif` journal write, batch, data force, copy-on-write and backpressure,
`crl write`, `crl handlers`. A stage whose max is large points at the slow disk or queue.

## Process lines

These say the process itself was stalled, which explains many otherwise unrelated slow lines in the same second.

| Line | Meaning |
|---|---|
| `JVM pause, timer overshoot <ms>ms (period 50ms)` | A daemon thread sleeping in 50 ms steps woke at least 200 ms late: a JVM pause or starved scheduler. At most one every 5 s, with `(N more like it since the last report)` |
| `GC pause: <collector> (<action>, <cause>) took <ms>ms` | A garbage collection pause of 200 ms or more (concurrent-cycle beans are skipped) |
| `<name> queue delay <ms>ms` | A task sat 100 ms or more in an executor's queue before running. Names: `aspen-control`, `store <storeId>`, `client executor`, `quic event loop <i>` (a stalled loop delays every send and receive on its connections). At most one per name every 5 s. Hosts probe each second (`Host.startLagProbes`), clients every sweep period |
| `QUIC connection <host>: longest wait for a stream write over <ms>ms. stream i: <ms>ms, <n> MiB queued, <n> writes; ...; small-message stream: ...` | In the last second a message waited too long for QUIC to accept it: over 500 ms on a large-message stream, or over 100 ms on the small-message stream (which carries only small messages, so a wait there is a stall) |
| `QUIC send of <type> to <store/host> failed: <error>` | A send that threw, rate-limited to once per 10 s with `(N more like it since the last report)`. A normal drop does not throw |

## Worked example: following a transaction

A client reports:

```
WARN SLOW TX 8f1c...-... age 2210ms: waiting for more votes; votes 0=VoteCommit@2190ms ago,1=VoteCommit@2185ms ago; no reply: 2; retransmits 3; leader 0; give-up in 27790ms; objects ...
```

1. The transaction is slow because store 2 has not voted. Take the ID and grep every host's log:

   ```
   grep 8f1c...-... /var/log/aspen/*.log
   ```

2. Host lines for the ID show what happened at each store. For example:

   ```
   host2: WARN Late client prepare for Tx 8f1c... on store <pool>:2, 2150ms after the transaction started. Age: 2151ms...
   host2: WARN Stuck Tx 8f1c... on store <pool>:2, blocking 0. Blockers: blocker 77ab... age 3400ms locked=true committing=false resolution=None. ...
   ```

   The prepare arrived 2.15 s late (look at the client host's process lines at that time: `JVM pause`, `GC pause`,
   `client executor queue delay`, `quic event loop <i> queue delay`, or a `QUIC ... longest wait for a stream write`), and the store is blocked on another
   transaction, `77ab...`.

3. Repeat with the blocker: `grep 77ab... /var/log/aspen/*.log`. Its own `Stuck Tx` or `Stuck driver` lines name the
   stores it waits for. If nothing mentions it, it holds locks with no Tx lines: check for `FINALIZATION STALLED` or
   for a client that died.
4. After it completes, the `SLOW TX ... completed ... phases` lines (client) and `SLOW TX ... on store ... finished in`
   lines (each store) show where the time went.
5. If one host's lines cluster around a process line (`GC pause`, `JVM pause`, `store N queue delay`), the process,
   not the protocol, was the cause. If `Backend timing` shows a large max for the same second, suspect the disk.

For reads, grep the read UUID from `SLOW READ`; the stores whose replies show `locks=` name the transactions to
follow as above.

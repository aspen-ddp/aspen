### Client Internals
- Largely a collection of Managers and Drivers used to overcome message loss to and from DataStores.
  - Drivers track response state and re-issue messages to slow/offline stores until the individual operation concludes
  - Managers track the drivers and deliver messages to them as they arrive from the network
- There are two key Managers:
  - ReadManager - Ensures reads complete
  - TransactionManager - Ensures transactions complete
- `SlowOpSweeper` (started by `BaseAspenClient` on its BackgroundTaskManager every `slowOps.sweepPeriod`, never when
  the policy is disabled) logs `SLOW TX` / `SLOW READ` lines for in-flight drivers at warn: the managers' `inFlight`
  copies are taken under their locks and released before any driver is read, and a driver younger than the threshold
  costs only its age check (no candidate, no closure). Each kind has its own `SlowOpReport` (at most `maxDetailed`
  detailed lines per sweep, then an "and N more" summary of every slow driver not shown, at most once per 10 s). Each
  driver's `slowSnapshot(now)` owns a `SlowOpThrottle` allocated on first check; snapshots give each store's vote or
  last reply with how long ago it arrived (one Long stored per reply). A driver that finishes slowly logs one completion
  line with phase timings (milestone fields set with `SlowOp.Unset` as "not reached"), admitted by the client's
  `ReadDriverClient.slowCompletions` (`maxDetailed` per sweep; each sweep starts the next period and reports the lines
  held back). Lines: `docs/diagnosing-slow-operations.md`
- `GossipDispatcher` (one per client) runs the gossip listeners, one task per listener on the client's
  ExecutionContext, and drops repeats by message id. A sent message's id is recorded before the send, so its echo from
  a relay is a repeat
- Subpackages with their own guides: `transaction/` (builder, pin rule, missed-update marking), `allocation/`
- Write-hold sessions (`WriteHoldSession`, repair-process 8.4; public face `client.WriteHold`, opened by the
  `private[aspen]` `AspenClient.openWriteHold`): `BaseAspenClient` resolves the pool's IDA first (a pointer does not
  carry it; a failure fails both futures), then `start`s the session on all `width` stores, needing `writeThreshold`
  answers. Sessions are keyed by hold id in `BaseAspenClient.writeHolds`, which routes `WriteHoldOpened` and
  `WritesDrained` to them. One retry task resends every `ResendPeriod` (100 ms) the open to stores that have not
  answered it and, once `admit` was called (at most once; a second call throws), the admit to stores not yet drained.
  `opened` completes with the union of the in-flight sets once all `width` stores answered, or, once `openWait` (a
  timer from `start`) has passed, at the threshold; at `openWait` with fewer it fails (`OpenTimedOut`). A later reply
  is still recorded, so its store stops being resent to (otherwise resends would renew the hold past its limit), and
  if `admit` was already called and the reply names writers not yet admitted, they join the admitted set, every store
  is sent the union and every drain is asked for again (a store's earlier drain predates them). The drain counts only
  stores other than `drainExcluding` (the behind store a repair targets: it holds no locks); with fewer than the
  threshold of such stores `admit` fails at once (`TooFewDrainingStores`). `release()` (best effort, on every path,
  before `start` too; each send guarded, so it never throws) sends `ReleaseWriteHold` to every store, stops the
  resends and the timer, and removes the session. The drain is not time-bounded: the caller bounds it
  (`StoreRepairer.heldAttempt`)
- Preset transaction ids: `TransactionImpl` takes an optional `presetId`; `AspenClient.newTransactionWithId(id)` and
  `newRepairTransaction(id)` (tracking off, as `newRepairTransaction()`) build a transaction committing under a
  caller-chosen id, so a write hold's exempt set can name a proof before it exists. A resent or replayed proof is the
  same transaction under the same id. `private[aspen]`: server-internal, not an application need
- `ReadManager` releases a read the moment its result completes. A response that arrives after that is dropped
  (logged at trace), except that a late `StoreNotFound` still drops the sender's cached endpoint. Stale stores found by
  a read are not repaired by the read: repair is the server's job (`server/repair`). The client keeps no object
  cache, and a `TxPrepare` carries only the transaction's object updates (no pre-transaction rebuilds).
- A timed read (`ReadManager.read(..., timeout)`, finite) schedules one task on the client's
  `backgroundTaskManager`; when it fires on an incomplete read it calls `ReadDriver.timeOut()` (fails the read with
  `ReadTimeout` and runs `onComplete`, cancelling `SimpleReadDriver`'s retransmits) and releases the read. A read
  that completes first cancels the task. The task captures only the read's id, never the driver: a cancelled task
  stays queued in BackgroundTaskManager's scheduler until its delay, and must not retain a completed read's slices.
  The one exception is a settled read's delayed re-read (`BaseReadDriver.rereadSettling`, below): it captures the
  driver, bounded by its delay of at most `ParkedReadWait` (1 s), and only settled reads schedule one.
  An untimed read (`Duration.Inf`, the default) schedules nothing.
  `BaseAspenClient`'s read bodies take the timeout; the public `ObjectReader` methods pass `Duration.Inf`
- A stale pointer or cached state of a deleted object can neither read nor revive it, even through a store that
  missed the deletion (a zombie slice): ids are never reused, every requirement on a missing or refcount-0 object
  fails `MissingObject`, and zombies are short of both thresholds (cross-document-review 2.6)
- A read chooses the revision `consistentRestoreThreshold` (always a majority) replies hold, whatever its timestamp,
  at object level (`BaseObjectReader.getStoreStates`) and per key (`KeyValueObjectReader.resolve`): timestamps are not
  monotone in commit order (a refcount or revision-less KV update raises a stale store's timestamp; blind key writes
  commit out of timestamp order). The restored timestamp is the max over the matching stores, for the object and per
  key (a TKVL move keeps a key's revision at a new timestamp; repair compares key timestamps, transaction-requirements
  2.6). A key is deleted only when a threshold of the replies lack it and no store holds the lock of any segment's
  revision (repair-process 1.2, Q4). Revisions that merely disagree prove nothing: replies are taken at different
  times (re-reads), so a key rewritten between them can show a different unlocked revision at every store
- `InvalidObject.provesDeletion` counts only `ObjectNotFound`/`ObjectMismatch` replies (or a consistent majority at
  refcount 0). `StoreNotFound` and `AllocationPending` (a commit voter that has not applied the object's allocation,
  `server/store/CLAUDE.md`) prove nothing. `BaseReadDriver` does not even hand either to the object reader: it
  re-reads that store at once (the store parks an `AllocationPending` re-read until the allocation applies or aborts,
  `Frontend.parkAllocationRead`). So a read of an object whose allocation committed waits for it to apply and never
  fails or proves it deleted, which a client that learned the commit from the votes (before any store applied it)
  needs to read its own new object. Callers that drop or skip an object on absence (repair, rebuild, the allocation
  and split finalization actions) act only on the proof
- `ClientTransactionDriver.result` is a `ClientOutcome` (`Committed`, `Aborted(cause)`, `Unknown`). The cause
  (`AbortCause`, carried by `TransactionAborted`) comes from the abort votes received before the outcome: `Stale`
  when every one is marked `stale` (the transaction lost to one that already committed), `Other` when any is not,
  `Unknown` when none arrived. `ExponentialBackoffRetryStrategy` caps its window after a `Stale` abort at
  `staleBackoffLimit` (256 ms) instead of `backoffLimit` (60 s): a retry from a fresh read usually succeeds, while
  contenders that each lose in turn otherwise backed off up to a minute. `SimpleClientTransactionDriver`
  stops retransmitting and completes `Unknown` once the client's clock is past `startTimestamp + horizon + MaxStartLead`
  (`TransactionHorizon.clientGiveUp`), checked at each retransmit tick. A transaction already that late at `begin()`
  fails fast with `Unknown` without sending. `TransactionImpl` maps `Unknown` to `TransactionOutcomeUnknown`.
  Commit is also learned from the stores' `TransactionVote`s: `Committed` once every referenced object has
  `writeThreshold` `VoteCommit`s from its pool's stores (a store's first vote counts; a differing later one is logged
  and ignored). Abort votes never complete it: `Aborted` comes only from the leader's `TransactionResolved`/
  `TransactionFinalized`. After a vote-completion `SimpleClientTransactionDriver` keeps retransmitting until the
  leader's outcome arrives or the give-up point (`result` stays `Committed`; it logs no "HUNG" line meanwhile, and at
  the give-up point logs at info that the leader's outcome never arrived rather than warning "outcome unknown").
  `TransactionManager` forgets a driver on `ClientTransactionDriver.stopped` (leader outcome heard, or the give-up
  point; with no retransmits it completes with `result`), not on `result`, so a leader abort after a vote-completion
  reaches the driver and is logged as a split decision
- Size: `TransactionBuilder` rejects a transaction over the 8 MiB object cap (`ObjectSizeLimitExceeded`) or over
  the 32 MiB per-store cap (`TransactionSizeLimitExceeded`) at build time, and every production CRL accepts a
  transaction of that cap, so no transaction this client builds is dropped for size (`client/CLAUDE.md`). A
  transaction every store drops (a full device that stays full, or a prepare over a store's bound from a client that
  bypasses the builder, `server/store/CLAUDE.md` Oversized) gets no reply at all: no vote, no `TxPrepareResponse`, no
  leader outcome. `SimpleClientTransactionDriver` retransmits the prepare every `txRetransmitDelay`, logging `HUNG
  Client Transaction` at info every third tick, until the client's clock passes `startTimestamp + Horizon +
  MaxStartLead` (22 s). Then it logs a warning ("past the transaction horizon: outcome unknown"), completes
  `Unknown`, and the commit Future fails with `TransactionOutcomeUnknown`; nothing is recorded in the client's status
  cache. Nothing committed, but the client cannot tell this from an unknown outcome: retry helpers treat it as
  transient (`StopRetrying.unlessCollision`, `CollisionRetry.mayHaveCommitted` turns true). Stores only warn,
  rate-limited, naming the transaction and its bytes
- `BaseReadDriver` re-reads a store whose reply holds a lock of a known-committed transaction at once; that `Read`
  carries `awaitCommit` (the known-committed txids among the locks) so the store can park the reply until it applies
  them (`Frontend.parkRead`, `server/store/CLAUDE.md`), so the re-read is answered once with the applied commit
  rather than spinning on the lock. A store that answers it anyway (cap, `ParkedReadWait`) is re-read again as before.
  First reads and full resends carry it empty
- Re-reads of disagreeing replies (`BaseReadDriver.rereadIfStalled`): once at least `consistentRestoreThreshold`
  stores' replies have gone to the object reader and the object still cannot be restored (stores answered within
  milliseconds at different revisions while commits were in flight, often with no lock this client knows committed),
  the driver re-reads each of those stores, naming that store's last reply's locks in `awaitCommit` (the store parks
  it until they release), after a backoff of `StallRereadStart` (10 ms) doubling to `StallRereadMax` (500 ms). A
  round needs a threshold of fresh reader replies; replies withheld for another re-read (known-committed locks,
  settling, `AllocationPending`, `StoreNotFound`) do not count. At most one is scheduled, on `backgroundTaskManager`;
  it sends nothing once the read completed. Without it such a read idled until the full resend (`initialReadDelay`,
  2 s). Settled reads use it too. Counted in the `SLOW READ` completion line
- Settled reads (`ReadManager.read(..., settled = true)`, `BaseReadDriver.settle`; public forms `AspenClient.settledReader`
  (untimed) and `settledReaderBy(deadline)` (every read ends by one deadline), both `internal/ClientObjectReader`):
  the result reflects every transaction that committed before the read began, even one no store has applied and this
  client does not know committed. An ordinary read can miss such a T: a client that learned T only by seeing it applied on another object (in another pool) gets `consistentRestoreThreshold` matching
  replies at the revision T replaces, from voters that hold T's lock but have not applied it. A settled read hands the
  object reader no store's reply until that store holds none of the write locks its first reply held: such a reply is
  re-read with `awaitCommit` naming them (the store parks it until they release, `Frontend.parkRead`). Locks taken
  after the first reply are not waited for, so a busy object cannot hold the read beyond one resolution of each first
  lock holder. That is not bounded by the horizon: the read waits until each first-reply lock holder resolves at that
  store, which lasts as long as a store of that transaction is silent (expiry rule G, `server/transaction/CLAUDE.md`:
  e.g. Replication(3,2), A voted commit and holds the lock, B voted abort, C is down; B alone is below the read
  threshold and A+C may have committed, so the read must wait for C, possibly for hours). The wait is required for
  soundness, so a settled read never returns early; a caller that must not wait forever uses `settledReaderBy` and
  fails. A store at `Frontend.MaxParkedReads` answers the awaiting re-read at once, still locked; re-sending at once
  would ping-pong at network speed on an overloaded store for as long as the holder stays undecided, so a reply to an
  awaiting re-read that still holds an awaited lock and came back sooner than `ParkedReadWait` after it was sent (not
  parked: a parked re-read is answered early only once none of its locks holds, so round-trip time does not matter)
  delays the next re-read by the store's backoff (`BaseReadDriver.rereadSettling`: per store, 10 ms doubling to
  `ParkedReadWait`, reset once the store settles; at most one delayed re-read per store, on `backgroundTaskManager`).
  A reply at or past `ParkedReadWait` (a parked read answered at its expiry), or the first, is re-read at once; one
  after a full resend is re-read at once only when no backoff is pending and no awaiting re-read was sent within
  `ParkedReadWait`. Only the settled path backs off: ordinary reads and the
  known-committed re-read are unchanged. Sound because a commit voter holds T's locks until it applies T
  (`Tx.doCommit` releases and applies in one executor step), T committed means `writeThreshold` voters per object,
  and the stores that neither applied T nor held its lock number at most `width - writeThreshold`, below the read
  threshold. Cost is on the settled reader only; used by the system event log reader (`common/eventlog/DESIGN.md` 6.1)
  and by a new amoebadisk owner (`DESIGN.md` section 4 in the amoebadisk repository), among others
- Snapshot reads (`AspenClient.readSnapshot`, `read/SnapshotReader`; design
  `docs/superpowers/specs/2026-12-08-snapshot-read-design.md`): pass 1 reads every object with an ordinary reader.
  Each later pass starts only once every read of the one before completed, and covers every object: a DataObject
  flagged for a data re-read is read again (a fresh candidate); every other object is validated with a settled read
  (`MetadataOnly` for Data and Metadata requests, the request's own read type for KeyValue ones). A validation that
  does not match (`SnapshotMatch`) marks the object changed: a KeyValue or Metadata validation becomes the candidate,
  a DataObject is flagged for a data re-read. The read ends at the first pass with no re-read and no change; with a
  deadline, a pass about to start past it fails `SnapshotNotStable`. Match: revision and refcount (every `DataUpdate`
  moves the revision, every refcount change advances `updateSerial`, revisions never repeat), and for a KeyValue
  object each read key's presence, revision and timestamp (a blind Insert moves no object revision; a TKVL move keeps
  the key revision at a new timestamp). A timestamp may differ only because the ordinary read restored from voters
  not yet applied: a false mismatch costs a pass, never a wrong result. Sound because every candidate reflects only
  transactions committed before the final pass began (stores serve applied state only, and its reply came first),
  and a settled read reflects every transaction committed before it began (Settled reads above), so a matched
  candidate is its object's committed state at the final pass's start

KeyValue reply decoding is a pure function of the reply bytes, so byte-equal replies share one `kvoss`. The Replication fast path in `KeyValueObjectReader` returns that shared decoding when every data-carrying reply shares it and there are at least `threshold` of them, which gives the same result as `resolve`; changes to `kvoss` or the decoder must preserve both properties. Under other IDAs replies differ only in their value segments: a reply whose bytes equal the first decoded reply's everywhere outside the values (`KeyValueObjectStoreState.alignedTo`, checked against that reply's `Layout`) is not decoded on arrival, and when every data-carrying reply is that base or aligned with it and there are at least `threshold` of them, `alignedContents` restores each entry by position from their segments. Any other mix falls back to the general merge, which decodes aligned replies on demand. This relies on stores holding the same entries encoding them in the same order (immutable `HashMap` iteration order is a function of the key set, but for keys of equal hash).

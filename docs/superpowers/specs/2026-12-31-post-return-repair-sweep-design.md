# A repair sweep, not empty trees, before the next store transfer

Status: approved

## Why

A store that was away (in transfer, its host down, cut off) misses updates that commit at the write threshold without
it. Until repair brings it up to date, those objects have no margin: take a second store of the pool away and they may
become unwritable, or unreadable, until a store returns. So `TransferStarter.start` counts a store that is catching up
as offline. Today "catching up" means that the store landed less than 30 s ago, or has *any* entry in the pool's
ErrorTree or UnackedCommits tree.

Entries also appear in normal operation. On a 3-host cluster under steady writes, about one update every 10 s was
missed, while a store is scanned every 30-60 s. The trees were never empty when the check looked: a pool move stood
still for almost 5 minutes and went on only when the load stopped. A busy pool could wait forever.

What matters is that everything a store missed while it was away has been repaired. One complete repair sweep, begun
once those misses have been recorded, ensures that. Entries added during or after the sweep are irrelevant.

## Goals

- A pool under steady writes can be moved. Rounds take a little over 30 s, as they do for an idle pool. The first
  store of a pool also waits about 30 s, which is new and accepted.
- Before a store is taken away, every other store of the pool that the safety floor relies on has completed a full
  repair sweep, begun at least 30 s after it was asked for. So everything missed before then is repaired, whatever
  the reason: a transfer, a host restart, a rebuild, a network cut, or a store that hung for a few seconds.
- Repair starts at once when a transfer waits for it, not at the next periodic scan.
- The same check for all who start transfers: pool migration, rebalancing, `transfer-store`.

## Non-goals and anti-goals

- No shorter settling wait. A miss may be recorded up to about 22 s after the update (transaction horizon plus
  `MaxStartLead`), so the 30 s of `TransferSafety.SettleAfterPoolChange` stay.
- No guarantee that no object is behind when a store leaves. A miss from normal operation just before the start
  is possible, and such an object of a 3-wide pool may stall until the transfer ends. This is accepted.
- No bound on marks that cannot be written. They are retried until they succeed, so while a pool's metadata trees
  cannot be written a miss may be recorded late, after the sweep. The sweep cannot read those trees then either.
- No change to the safety floor, to the check after the start, or to the pacing of periodic scans.
- No persisted state, and no writes when a host starts.
- Not a filter on entry age. A newer miss overwrites an object's entry, so a recent entry can hide a miss
  from the time away. Only repairing what the sweep finds is safe.

## Approaches considered

- **A. Ask the hosts (chosen).** The starter asks the host of each other store whether it has been swept; the host
  sweeps if not. The knowledge stays in the memory of the host that has it, and a restarted host has rightly forgotten
  it. Costs a request and reply, and a small sweep of each other store per transfer.
- **B. Record returns and sweeps in the pool state.** Durable and visible, but a host restart writes for every store it
  holds, and until "returned" is written an old "swept" looks valid.
- **C. The starter waits for the tree entries it saw to go.** No messages, but an object that keeps missing updates
  keeps its entry though it is repaired, so a busy pool can still stall, and a backlog can be millions of entries.

## Decided with the owner

- The condition is a completed sweep after the return, not empty trees.
- Any return counts, not only transfers. Returns are not detected: a host cannot tell that it was away for less than
  the time its peers take to declare it offline (about 10 s on 3 hosts). Instead every sweep waits 30 s after the
  request, whether or not the store was away.
- Approach A.
- The bootstrap pool keeps the strict check as well (below).

## Design

### What a completed sweep is

A walk of all of the store's entries, first in the ErrorTree and then in the UnackedCommits tree, from the first key to
the last, begun at least `SettleAfterPoolChange` (30 s) after the request for it, in which every entry found has been *repaired*:
- its object was reconciled completely (`ReconcileResult.complete`), or proven deleted and dropped;
- whether or not the entry itself is gone. An ErrorTree entry whose transaction the store may still join is reconciled
  now and deleted later. That is enough here;
- an entry that has gone by the time it is looked at counts as repaired.

Two kinds of entry are too young for repair to act on, and are passed over without holding up the sweep, because they
cannot stand for a miss from the time away:
- an UnackedCommits entry whose transaction the store may still join (repair leaves it before any reconcile). Its key is
  the transaction, so it is never merged with an older miss, and the transaction started less than about 22 s ago;
- an ErrorTree entry whose object the AllocationTree does not list yet and that is too young to be proven deleted. Such
  an object is either being allocated, so it has no older miss, or deleted.

An entry that could not be repaired (locked, busy, claimed by another repair, its transaction still live here, its read
timed out) is remembered and tried again, alone, until it is repaired. The walk is not repeated for it. At most 1024
are remembered. With more, the sweep starts over once it has reached the end. A store that is loaded again, or stops being
repairable or owned here, abandons its sweep and forgets its requests.

An object that can never be repaired holds up the pool's transfers, as its entry does today. The sweep logs at
warn what it is waiting for, once a minute.

### The host's side

`RepairService` keeps, per store and in memory only, the request being served and the last completed sweep. Asked "is this
store swept?", it answers at once:
- yes, if a requested sweep of the store completed no longer than 2 minutes ago, and the store has not been loaded since;
- otherwise no. If no request is being served, this one is recorded: an ordinary scan runs now to work off the
  backlog, and 30 s later the sweep starts by itself, outside the 30 s tick. Later requests join it;
- no, and nothing is started, if the store is not repairable or not owned here.

A sweep that completes more than 2 minutes after it began does not count, and another begins at once under the same request:
the store may have been cut off meanwhile without being loaded again, and its misses since are marked behind the walk. A
store whose every full sweep takes longer is never swept.

A request that nobody has asked about for 5 minutes is dropped before its next part would start.

Loading a store clears both, so a request made before a store landed, or before its host restarted, never counts.

Requested sweeps obey the host's repair permits and object claims. They have a gate of their own, as large as the limit on
concurrent store scans, because that limit applies within one tick of the periodic scans. A store
has at most one scan or sweep at a time; a periodic scan that falls due during a sweep is skipped. A sweep continues
over as many parts as it needs, each within `ScanDeadline`, with its own `Lap` positions. Nothing blocks the
host's control thread.

### The messages

A `HostMessage` request (host, client, request id, store) and a `HostResponse` (client, host, request id, store, yes or
no). `HostResponse` exists but has no kinds, and `QuicNet` drops it, so this adds its encoding, its route back to the asker
(recorded today only for `ClientRequest`), its handler, and its delivery when the asker runs on the store's own host.
Best effort, never retransmitted. The client exposes it as a call returning a Future of whether the store is
swept; no answer within 5 s is a no. A late answer is ignored.

### The check

`TransferStarter.catchingUp` asks the hosts of all other stores of the pool, in parallel, instead of reading the trees.
Those that do not answer yes are the stores catching up, counted offline as now. So a wide pool with enough margin does
not wait for one slow store. A store on a host known to be offline is not asked and counts as catching up at once:
every start in its pool would otherwise wait 5 s for it, and a long pass outlives the sweeps. The floor is still checked
first, without them, so a transfer it rules out asks nobody.
An error reading the pool stays `Rejected`.

For a store of the bootstrap pool a sweep also includes every node of that pool's own ErrorTree and UnackedCommits
tree (`sweepBootstrapTrees`): writes to those are untracked, so a miss leaves no entry, and today's check does not see
it either. A rebuilt store's sweep begins only after its inherited-growth scan has written its marks.

The bootstrap pool must pass both: the sweep, and today's check (no repoint within 30 s, no entries). An object that one
of its stores has missed can be unreadable while another is away, and landing a transfer reads and writes the
bootstrap pool, so such an object could keep the store from ever landing. Its traffic is light enough for empty trees.

The migration task rechecks every 5 s while refused with `CatchingUp`, as now. The other callers need the same, since
the first ask is now normally refused: the rebalance task gets that recheck, and `transfer-store` says that it is
waiting for repair and asks every 5 s for up to 2 minutes, then gives up with the reason. Interrupting it is harmless.

### Expected timeline, 3-wide pool under load

    0 s     the migration task asks the stores 1 and 2: no, no. Both scan now
    30 s    both sweep by themselves
    30-35 s the task asks again: yes, yes. Store 0 leaves
    35 s    store 0 lands and wakes the task, which asks: store 0 no, store 2 yes
    65 s    store 0 sweeps
    65-70 s the task asks again: yes, yes. Store 1 leaves

## Testing

- Sweep: an object missed while away and again since is repaired before a yes; a deferred entry holds the answer until
  it is repaired; entries added behind the walk do not; a still-joinable entry that was reconciled does not; more
  than 1024 unrepaired entries; a load during a sweep abandons it; a young UnackedCommits entry does not hold it up.
- Requests: a sweep never begins within 30 s of its request; loading the store voids an earlier request and sweep; a
  completed sweep counts for 2 minutes; concurrent requests share one sweep.
- Check: the pool moves while other stores have fresh entries; a lost request or silent host refuses; a wide pool
  proceeds without a silent store; the bootstrap pool still refuses on any entry, and on a stale tree node.
- Callers: rebalancing and `transfer-store` go on once the sweeps are done.
- On the 3-host cluster, as before: a pool group move under the load test completes, with rounds of 30-40 s.

## Documentation

`TransferSafety` (CATCHING UP) and `TransferStarter` scaladoc, `common/metadata/CLAUDE.md` (the gate),
`server/repair/CLAUDE.md`, and `docs/safety/repair-process.md` (requested sweeps, what completing one proves).

## Left to the builder

Names, where the unrepaired entries are kept, how the sweep shares code with `StoreRepairer.scan`, how a
load reaches `RepairService`, and log wording.

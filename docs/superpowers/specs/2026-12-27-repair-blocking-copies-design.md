# Repairing the copies that block transactions sooner

Status: design, approved (2026-12-27). Source: Todo.txt, first item.

## 1. Intent

Two objects can each have one stale copy, on different stores. Each can still be updated alone, but a transaction over
both gets one commit vote of three (width 3, write threshold 2) and aborts until repair reaches one of the copies. TKVL
joins, tail removals and batches over neighboring leaves are such transactions. In amoebas3's bulk deletes they failed
for 10 to 26 minutes, because the repair scan takes entries one at a time in ObjectId order and the stale copies waited
behind thousands of missed deletions.

The same wait hurts objects no transaction trips over: at width 3 and threshold 2 an object with one stale copy is lost
if one more store is. So the scan itself must also get through its backlog much sooner.

The user's requirements:
- fix both: repair a blocking copy out of order, and make the scan faster and resumable;
- **hot objects may trigger many simultaneous ErrorTree lookups, and the design must take that into account.**

What the logs show (`../amoebas3/target/bulk-delete-stall/`):
- A host logged up to about 1,300 stale-type requirement errors a second, on at most about 110 distinct objects in one
  report. Most are probably ordinary contention. Any cost per abort is wrong; a cost per object is affordable.
- The two traced nodes were refused as stale almost only on the store that was behind, nearly always with
  `RevisionMismatch`, but at first with `MissingObject` and `ContentMismatch`.
- A store repaired 500 to 1,200 entries a minute, one at a time. After each 90 s timeout it did nothing for 30 to 60 s.

## 2. Goals, non-goals, anti-goals

Goals
- A copy that makes transactions abort is normally repaired within about 15 s of its ErrorTree entry being written, as
  long as transactions keep trying, and however long the backlog is. This is a target, not a bound: a failed attempt
  costs another cooldown, and an unreadable metadata pool or many slow repairs at once can delay it further.
- Lookup cost is bounded by the number of distinct objects, never by the number of aborts, and has a fixed ceiling per
  store and per host.
- The scan drains a backlog several times faster, and both trees make progress in every scan, also while new entries
  keep arriving.
- No new message, no change to any vote or outcome, no new safety argument for installing data: every repair still goes
  through `StoreRepairer`'s existing path.

Non-goals
- Why so many deletions are missed (its own Todo item).
- Making a deletion's finalization cheaper (its own Todo item).
- Repairing updates before deletions. An entry does not say which it is.
- Out-of-order repair of a store that has only an UnackedCommits entry for the object. The scan now reaches those.

Anti-goals (a failure even if it technically works)
- Any I/O, lock wait or unbounded work on a store's executor because of an abort.
- A hot, healthy object causing repeated lookups faster than its cooldown.
- Suspects starving the scan, or scans delaying suspects by a scan's length.
- Host memory growing with the backlog or with the abort rate.

## 3. Approaches

How an abort leads to a repair:

1. **Suspect list on the store's host (chosen by the user).** An abort adds the object to a small in-memory set;
   a background worker looks up its ErrorTree entry and repairs it. No protocol change. Costs one small read per hot
   object per cooldown.
2. In-memory index of each store's entries, refreshed by a walk. No lookups for hot objects, but new entries go unseen
   until the next walk, and memory grows with the backlog, worst after a long outage.
3. A `RepairNow` message from the driver, which sees that a store voted abort while its peers voted commit. Filters out
   much contention, but needs a new message, the store must remember which object failed (votes do not say), and it
   still needs approach 1's limits, since contention splits votes too.

The scan changes (section 5) are the same for all three.

## 4. Suspects

### 4.1 What makes an object a suspect

In `Tx.decideDisposition`, when the vote is an abort decided by checking the requirements (not `OutcomeKnown`,
`NoClientPrepare` or another unchecked abort), each object whose error can mean "this copy is behind" is reported:
every error for which `RequirementError.stale` holds, plus `MissingObject`. Collisions and store-local refusals are not.

The report is a callback given to the `Frontend` (as `onFailStop` is), defaulting to nothing. The host wires it to
`RepairService.suspect(storeId, objectId)`. It runs on the store's executor, so it does only a constant-time
in-memory check and insert, and at most hands the worker's start to the repair service's execution context.

### 4.2 The suspect set

One per store, in the repair service, holding at most `MaxSuspects` (1,024) objects. An object is in one state:

| State | A new abort on it |
|---|---|
| absent | adds it as waiting |
| waiting for its lookup | ignored |
| being looked up or repaired | ignored |
| cooling down (`SuspectCooldown`, 10 s, from the end of its repair) | ignored |

- 1,000 simultaneous aborts on one object therefore cost 1,000 map checks and one lookup.
- An ignored abort is not remembered. A really blocked object keeps aborting, so it is reported again.
- When the set is full, expired cooldowns are removed; if it is still full the report is dropped, for the same reason.
  Every object leaves the set after its cooldown, so healthy hot objects cannot keep a blocked one out for long.
- The cooldown is the same whatever the lookup or repair found. An entry is written at least 2 s after its transaction
  commits, so a first lookup may be too early; the next comes 10 s later.
- The set is dropped when the store stops being repairable here. Reports for such a store are ignored.
- Nothing is persisted. After a restart the aborts fill it again.

### 4.3 Handling a suspect

Suspects are taken in arrival order. **Each store has at most one lookup outstanding.** For each:

1. `errorTree.get(errorKey(storeId, objectId))`, bounded by `SuspectLookupTimeout` (15 s). It is a partial read of one
   key, so it takes no repair permit (slow repairs must not stop lookups); a host runs at most `MaxSuspectLookups` (16)
   at once over all its stores. No entry, a failure or a timeout: start the cooldown.
2. Entry found: the store's next lookup may start, and this suspect waits for a repair permit (section 6).
3. It goes through the scan's own ErrorTree-entry repair (`repairErrorEntry`'s body): the ownership fence,
   `mayJoinTransaction` (reconcile now, keep the entry; it holds until the entry's transaction is past the horizon,
   whatever the store's load floor and whether or not it is loaded: decided during implementation, 2026-12-28), write
   holds, `repairAbsent` and its age gate, `DeferralState`, and the guarded entry delete. One difference: a suspect
   asks the store to wait for the object to settle (`RepairSnapshot.awaitSettle`, at most about 1 s) on its first
   pass, where the scan does so only after 3 stale passes. A suspect is by definition being written, so its copy is
   often busy.
4. Release the permit, queue the entry's delete, start the cooldown. The handling ends with the repair, not with the
   delete, which on a busy tree may wait for minutes: a copy that falls behind again meanwhile must be looked up again.
   The log line with the result waits for the delete (decided during implementation, 2026-12-28).

A suspect whose store has left this host since does not queue its entry's delete, even if the store has returned
(decided during implementation, 2026-12-28).

Only an object with an ErrorTree entry is ever repaired this way, so contention on a healthy object costs its lookup
and nothing else. An entry found is logged at info, with the result.

Suspect handling does not wait for the 30 s tick or for a scan slot.

Lookups cannot feed themselves: they are reads. Entry deletes may abort and report ErrorTree nodes of the metadata
pool as suspects of that pool's stores; those are bounded by the same sets, and the chain ends at the bootstrap pool.

## 5. The scan

### 5.1 Several entries at once

A scan repairs up to `MaxEntriesPerScan` (8) entries of its store at once. The walk hands over the next entry only when
one of the 8 is free, so at most 8 entries are held beyond the node being walked. Within a scan, all of
the ErrorTree part's work, its entry deletes included, ends before the UnackedCommits part starts, so that
`Counts.completedAt` keeps saving reads. The
objects of one UnackedCommits entry are still repaired one at a time.

### 5.2 One repair of an object at a time

Two repairs of one object at one store displace each other (`Frontend.parkRepair`) and would share a `DeferralState`
record. So each store has a set of claimed objects, shared by its scan, its suspects and the bootstrap sweep:
- a suspect whose object is claimed is dropped into its cooldown;
- an ErrorTree entry whose object is claimed is skipped and counted as deferred;
- an UnackedCommits object, or a sweep's node, whose object is claimed waits for the claim. No one holds one claim
  while waiting for another, so this cannot deadlock. A permit is not held while waiting.

Claims keep work from being wasted. Nothing rests on them for safety: reconciles are checked against their snapshot,
entry deletes against the entry's revision, and the narrowing of a pass to the keys an earlier one deferred carries the
entry's revision (5.4, repair-process 8.1; decided during implementation, 2026-12-28).

### 5.3 Deleting entries in batches

Today each repaired entry is deleted in its own transaction. Run concurrently, two deletes that take a node's last two
keys each still see the other's key, so neither starts the empty node's removal and the trees stop shrinking.

So each store has one deleter per tree, shared by its scan and its suspects, with **one delete transaction outstanding
at a time**. Repaired entries queue; each transaction takes up to `MaxDeletesPerBatch` (64) of them, using
`TieredKeyValueList.prepareUpdates(deletesAtRevision = ...)`, which requires each entry's scanned revision and removes
emptied nodes. It checks the ownership fence first, and applies `limitTracking` as now.

If a batch fails with `KeyNotAtRevision`, some of its entries were rewritten by a newer mark or are gone. On a busy tree
that is most batches. One lookup of the batch's keys finds them, they fail, and the rest go as a batch again. After 3
batches (`MaxBatchAttempts`) the entries left go singly (decided during implementation, 2026-12-28).

At most one delete per key waits. A later request at the same revision shares it. One at another revision takes its
place, and the earlier caller's delete settles as not done (decided during implementation, 2026-12-28).

If a batch fails in any other way, each of its entries is deleted on its own, one after another, by today's
`deleteEntryIfUnchanged`: one entry must not keep the others. An entry whose own delete fails stays, as today. A batch
that times out fails its entries instead of deleting them singly, because a single delete could overlap the hung batch,
which may still commit (decided during implementation, 2026-12-28). An entry counts as repaired, and is recorded in
`completedAt`, only once its delete has committed.

One case remains, as today: the trees belong to the pool, so deleters of two stores can race on a node that holds the
boundary between their key ranges and leave it empty. This is accepted. It costs one empty node at a boundary, readers
step over it, and it is removed when a later entry in its range is deleted.

### 5.4 Resuming

The two trees are walked in laps of their own. The repair service keeps in memory, per store and tree, the key to resume
at. It keeps no set of the entries seen in a lap, which would grow with the backlog: a deferral record is stamped with
the lap its entry was last seen in, and only entries with something to remember have one (decided during implementation,
2026-12-28).

- **Each tree gets a share of every scan.** The ErrorTree part starts no new entry once `ErrorTreeShare` (60 s) of the
  90 s has passed; the UnackedCommits part then runs in what is left. ObjectIds are random, so under a steady load new
  ErrorTree entries keep landing ahead of the walk, and without a share the UnackedCommits entries might wait until the
  load stops.
- A part cut off by its share or by `ScanDeadline` records the lowest key it had not finished handling. Completed,
  deferred and failed all count as handled. That tree's next part starts there.
- A part that reaches the end of its range finishes that tree's lap: the tree's deferral records whose entries were not seen
  in the lap (by the scan or a suspect) are dropped, and its next part starts at the beginning. This may happen while a
  pass runs. It costs at most counts: the narrowing of a pass to the keys an earlier one deferred carries the entry's
  revision, and is used only by a pass given the same (decided during implementation, 2026-12-28).
- A part that fails (a tree read failed) keeps the position it had reached, and the store backs off as now.
- A part that ends without its walk having reached any entry, because its tree read failed or hung, starts its next part
  at the beginning, so that an unreadable node does not keep the entries before it waiting (decided during
  implementation, 2026-12-28).
- Once the repair of an UnackedCommits entry's first object has started, the entry counts as handled in its lap and
  runs to its end even if its scan is cancelled. Otherwise an entry too slow for one scan would be resumed at for
  good, and the lap would never get past it (decided during implementation, 2026-12-28).
- While `MaxEntriesPerScan` or more UnackedCommits entries of earlier scans still run, a scan starts no further one:
  its part ends there, the next starts at the entry not begun, and the store is due again after the floor interval, not
  at the next tick. Otherwise entries that hang would pile up over many scans (decided during implementation,
  2026-12-28).
- A part that is cut off reads no further nodes: `foreachInRange` gets the `stopWhen` that `foreach` already has.
- `completedAt` is not carried from scan to scan. That costs an extra read, never a wrong delete.
- Losing a position (restart, store moved) only starts a new lap.
- `proofAfterDeferrals` still counts passes over an entry, which during a long backlog come once a lap rather than every
  30 s. That is only the fallback: a write hold normally completes a locked object in its first pass, and a suspect's
  passes count too.

After a part cut off by time that had seen entries, the store is due at the next tick, with no jittered 30 s interval added. Other
pacing is unchanged.

### 5.5 A repair that hangs

Object reads time out after 15 s but tree reads never do, so a repair could hold its permit, claim and place in the lap
for good. Each object's repair is therefore given `RepairDeadline` (60 s). Past it the permit and claim are released,
the entry counts as failed and stays, and a warning is logged. The abandoned work may still finish later; that is safe
for the reasons in 5.2. The entry delete has the same deadline, so a hung batch does not block a deleter forever.

## 6. Limits

Each repair can hold whole copies of an object in memory, so all repairs of a host share one set of permits:
`HostRepairLimits.maxConcurrentRepairs`, default 16, stored beside `maxConcurrentStoreScans` (zero or unset means the
default). At the 8 MiB object limit and three stores' replies, 16 repairs can hold roughly 500 MiB; typical objects are
far smaller, and an operator can lower it.

- A free permit goes to a waiting suspect first.
- Suspects hold at most half the permits (at least one), so scans always progress. With a limit of 1 the two alternate.
- A permit covers one object's repair, not an entry's delete and not a wait for a claim.
- A changed limit applies to permits given from then on.

| Constant | Value |
|---|---|
| `MaxSuspects` per store | 1,024 |
| `SuspectCooldown` | 10 s |
| `SuspectLookupTimeout` | 15 s |
| Lookups outstanding per store, per host (`MaxSuspectLookups`) | 1, 16 |
| `MaxEntriesPerScan` | 8 |
| `ErrorTreeShare` of a scan | 60 s |
| `MaxDeletesPerBatch` | 64 |
| `MaxBatchAttempts` | 3 |
| `RepairDeadline` | 60 s |
| `maxConcurrentRepairs` per host | 16 (configurable) |

Only the last is configurable by an administrator; the rest are constants that tests can set.

## 7. Testing

Deterministic, with an injected clock, no real waits:
- a transaction over two objects, each stale on a different store, with a backlog ahead of both: it aborts, a suspect
  repair runs, and a retry commits without any scan;
- many simultaneous aborts on one healthy object: one lookup per cooldown, and none queued behind it;
- many distinct healthy hot objects: never more than one lookup outstanding per store, and the set never exceeds its
  limit;
- each error of 4.1 reports a suspect; collisions, unchecked aborts and store-local refusals do not;
- suspects get permits ahead of scans, and scans still progress under a constant stream of suspects;
- the scan's concurrency limit, and the ErrorTree pass ending before the UnackedCommits pass starts;
- claims: scan against suspect, two UnackedCommits entries naming one object, sweep against suspect;
- concurrent repairs of one store that empty tree nodes leave no empty nodes;
- a batch with one rewritten entry keeps that entry and deletes the rest;
- a cut-off part resumes where it stopped, and prunes its tree's `DeferralState` keys only at its lap's end;
- UnackedCommits entries are repaired while new ErrorTree entries keep arriving;
- a suspect whose copy is busy at first is repaired in the same pass once it settles;
- a hung repair releases its permit and claim.

Final check, by running it: amoebas3's bulk-delete reproduction from the Todo item. No transaction should fail for more
than about 30 s, and the backlog should drain several times faster than 500 to 1,200 entries a minute. It depends on
timing (two of three runs showed the problem), so it takes several runs.

## 8. Documentation

Update `server/repair/CLAUDE.md`, `docs/safety/repair-process.md` (sections 4, 5, 13), and `server/transaction/CLAUDE.md`
for the report from the vote. Remove the item from Todo.txt.

## 9. Left to the builder

File layout and names, the permit and claim data structures, log wording and any counters, how `repairErrorEntry` is
split so that scan and suspects share it, and the order of the work.

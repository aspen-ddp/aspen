# Bounded repair reads while a metadata pool cannot be read

Approved 2026-12-29. Small change.

## Intent

Repair gives up a suspect's lookup after 15 s, a scan or sweep after 90 s and an object's repair after 60 s, but the
tree reads they started have no timeout and run until the pool is readable. They add up for as long as an outage
lasts. Afterwards, a repair read that cannot complete ends by itself, and the number outstanding stays bounded.

## Goals

- Every repair read of the ErrorTree, UnackedCommits tree and AllocationTree ends within a fixed time
- So do repair's ownership, policy and limits reads, which leak the same way while the bootstrap pool is unreadable

Non-goals: timing the reads of entry deletes; changing the step deadlines; timing anyone else's tree reads.

Must not happen: finalization actions or a recovered commit vote's UnackedCommits lookup (`Host.unackedLookup`)
getting timed reads. They rely on reads that go on until the tree is readable.

## Constraints found

- `TierEngine.fetchNode` takes any failed read for a bad node and tries the next candidate to the left. With a timeout
  alone, a descent in an outage would try every candidate in turn, then fail with `BrokenTree`, which clears the tier
  cache and descends again.
- A cached root carries the reader it was read with, and a read descends with it. Trees with different readers must
  not share a `TierCache`.
- `RepairService.scanEntries` paces a scan that failed, other than by `ScanTimedOut`, as a clean one, even if it had
  seen entries.
- `TierEngine.foreachNode` reads with the client, whatever reader the tree has.

## Approaches

1. **Timed trees of repair's own (picked).** Repair reads through its own trees, with a timed reader and their own
   cache, and a timeout fails a descent at once. Costs a second set of cached upper-tier nodes per pool, and stale ones
   cost only reads.
2. Time the pool's shared trees. Less code, but breaks the callers that rely on untimed reads.
3. Start no lookup while an abandoned one still runs. Needs no timeout, but one unreadable node blocks all of a
   store's suspects, and it does not cover `allocationTree.get`.

## Design

1. A `ReadTimeout` fails a tree descent at once: no other candidate is tried, and nothing is evicted or cleared for it.
   Other read failures behave as before.
2. `StoreRepairer` keeps timed trees per pool, reading with its existing timed reader (`ObjectReadTimeout`, 15 s a
   read), for lookups, walks, `allocationTree.get` and the bootstrap sweep. Entry deletes write through them too or
   through the pool's; either way they read with the client.
3. The ownership check, `RepairPolicy.read` and `HostRepairLimits.read` get read timeouts.
4. A scan that fails with `ReadTimeout` is paced as one cut off by its deadline: due at the next tick if it had seen
   entries, else backing off. It frees its scan slot after about 15 s rather than 90 s.
5. The existing deadlines stay: they bound whole steps, which may make several reads.
6. Entry deletes stay untimed. They start only after successful tree reads, so a full outage starts no new ones. The
   leftover case, a single unreadable node that only a delete reads, is noted in repair-process.md section 13.

## Tests

- Outstanding reads return to zero during an outage after a lookup, a scan, an `allocationTree.get` and a sweep
- A timed-out descent of a multi-tier tree makes no read of another candidate, and leaves the cache as it was
- A scan ended by a `ReadTimeout` after it saw entries is due at the next tick; one that saw none backs off
- The pool's shared trees still read without a limit

## Documentation

`server/repair/CLAUDE.md`, `client/tkvl/CLAUDE.md`, repair-process.md 12.7, 12.8 and 13, the comments that say tree
reads are untimed, and removal of the Todo item.

## Left to the builder

Where the timed trees live and how `foreachNode` is given its reader.

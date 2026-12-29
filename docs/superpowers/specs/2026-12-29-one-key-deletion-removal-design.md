# Removing a deleted object's allocation tree entry with a one-key read

Status: removals (sections 1 to 7) approved and built 2026-12-29. Allocations (section 8), added at the user's request
once the baseline showed their queue as long as the removals', await approval. Source: Todo.txt, first item.

## 1. Intent

Every deleted object gets a `DeletionFinalizationAction`, which removes one entry (about 76 bytes) from its pool's
allocation tree. To do so it reads the whole tier-0 node, up to 1 MiB from every store. A burst of deletions filled 2 GB
and 6 GB host heaps until the actions were limited to 16 at once per pool and host. The limit bounds the memory, but
removals are no cheaper: lucene-aspen's commits go from about 120 to 270 ms while files are being freed.

In a small pool it is worse. A tree of one node has that node as its root, which is never cached, and
`TierEngine.prepareUpdates` reads the root three times per removal: for the descent, the allocator and the node size.

## 2. Goals, non-goals, anti-goals

Goals
- A removal from a node that stays well filled reads its key, not the node, whatever the size of the pool.
- Measurements before and after, which decide whether batching stays in Todo.txt.

Non-goals
- Allocations: at first left out by the user, now section 8.
- Fewer transactions: there is still one per deleted object.
- Changing the limit of 16, or `TieredKeyValueList.delete` for its other callers.

Anti-goals
- A node left empty, or an entry left behind, in any case where today's removal would not leave it.
- Any new message, wire field or persisted format.

## 3. Approaches

1. **One-key removals (chosen by the user).** Same gain at any pool size, and commit and retry stay as they are. Still one
   transaction per object.
2. Batched removals: a host applies a pool's pending removals together, one full read per node. Fewer transactions, but
   keys are random UUIDs, so batches share fewer nodes as the pool grows (by calculation, 64 removals touch about 47 of
   100 nodes), and one failing removal fails its batch.
3. Both. The most saved, for all of 2's machinery. 1 is its first half, so it stays open.

## 4. Design

### 4.1 A partial read reports the object's size

Stores already send the object's full size in every read reply (`ReadResponse.CurrentState.sizeOnStore`); the client
drops it for KeyValue objects. `KeyValueObjectStoreState` keeps it, and `KeyValueObjectState` gets a new field holding
the smallest and largest size among the replies that match the restored revision. The existing `KeyValueObjectState.sizeOnStore` is
computed from `contents`, so on a partial state it counts only the keys read. The new field has its own name and that
difference is documented.

### 4.2 The removal

A new `private[aspen]` operation of `TieredKeyValueList`, used only by `DeletionFinalizationAction`:
1. Find the tier-0 node through the cached upper tiers, reading it for the key alone, as `get` does. When no root is
   cached, read the stored root without its node (`readStoredRoot`). If that root is tier 0, read it for the key alone.
2. Key absent: nothing to do, as today.
3. Node larger than `SmallNode` (64 KiB): stage `Delete(key)` requiring the key's `KeyRevision` as read. This is exactly
   the update today's removal stages for a node that keeps other entries, so its pin, locks and collisions are the same.
4. Otherwise, or if anything about the partial path does not fit (an empty tree, a deleted node, a broken descent): run
   today's `delete`, which reads the whole node and handles joins and tail removal.

### 4.3 Why it is safe

- A split or join that moves the key between the read and the commit makes the `KeyRevision` requirement fail on the old
  node, or finds that node deleted. The action retries, as today.
- 64 KiB is about 800 allocation tree entries. Today, removals running together can each see the others' keys and
  together empty a node none of them planned to empty. The one-key path does not widen that: the removals in flight
  number at most 16 per host, so emptying such a node this way would take about 50 hosts all removing from that one node
  at once. Smaller nodes take today's path.
- A size that is out of date only picks the path. Neither path relies on it for correctness of the entry removed.

## 5. Testing

- The reported size of a partial read equals the whole object's, under Replication and Reed-Solomon.
- Removal from a large node, both as a tier-0 root and below upper tiers, reads no whole tier-0 node and removes only its
  entry.
- Removal from a small node, of a node's last key, of an absent key and from an empty tree end as today's do.
- A split or join between the read and the commit: the retry removes the entry.
- The existing `DeletionFinalizationActionSuite` stays green, as do `sbt test` here and, after `sbt publishLocal`, in
  AmoebaFS and amoebadisk.

## 6. Measurement

The same runs on the commit before the change and on the change, same machine, three runs each:
- lucene-aspen commits in a row with small files on, as in the 2026-12-26 runs: commit median and p99 with and without
  files being freed, the number of files waiting to be freed, host heap.
- amoebas3's `delete-beside` bench, for the same question in another application.
- Host counters around the removals: how many ran, how long each took, how many waited. Temporary, not committed.

No script for the 2026-12-26 runs was found in the repositories, so the first harness is written anew.

The "before" runs come first, so that they also confirm the harness reproduces the 120 to 270 ms slowdown. The results
go in this document. If commits still slow noticeably, Todo.txt keeps batching with the new numbers; otherwise the item
is removed.

## 7. Left to the builder

Names, where the one-key descent lives in `TierEngine`, and the measuring scripts. My calls, not the user's: the 64 KiB
bound, keeping `TieredKeyValueList.delete` as it is, and using both benches.

## 8. Allocations

### 8.1 Why

The baseline of 2026-12-29 (lucene-aspen commits in a row, one host, before any change) did not show commits slowing
while files are freed: 97 to 100 ms before, 96 to 116 ms during, and 97 against 99 ms over 2,200 commits. It did show
both queues growing. After 900 commits about 3,000 removals and 3,000 allocations waited their turn, after 2,200 about
6,200 and 5,700, each for about 70 s. Success is therefore judged by actions finished per second, time per action, queue
length, wait and heap, with commits no slower than before.

`AllocationFinalizationAction` reads the node whole for its insert, up to three times when the node is the root, and once
more when it looks for an entry already there, if the node is the root.

### 8.2 The insert

A second `private[aspen]` operation, `insertByKeyRead`, used only by `AllocationFinalizationAction`. It finds the node as
the removal does, and takes `maxNodeSize` from the root it already read.
1. Key absent, and the largest reported size plus the new entry (and the growth of the entry count's encoding) stays
   below `maxNodeSize`: stage `Insert` requiring `WithinRange` and `DoesNotExist` of the key. This is the update `set`
   stages for an insert that fits.
2. Otherwise run today's `set`, which reads the whole node and splits it: a node about to split, a key already there,
   an empty tree, or a tree that changed under the read.

The action's first step, looking for an entry an earlier run left, uses the same one-key read. The object's metadata
read, the shared lock on its revision and the replay-safe mark stay as they are.

### 8.3 Why it is safe

- The requirements are those `set` stages, so replays, collisions and a split moving the range fail as today.
- Today each insert is sized against the node as it read it, so inserts running together can overfill a node by what is
  in flight, and the next whole read splits it. That stays true: an overfull node is always over the bound in 8.2, so
  the next insert into it takes the `set` path. Stores still refuse growth past the pool's slice limit.
- The largest size is used because a store that has not applied a removal yet, or has applied an insert early, only makes
  the estimate higher: at worst a node is read whole without need.

### 8.4 Approaches

1. **One-key inserts, splits through today's `set` (recommended).** Only an insert that finds the node full reads it.
2. Stores report the size and the median key, so that a split needs no whole read. More protocol, and a split must read
   the entries it moves anyway.
3. Always insert, and let a separate action split overfull nodes. Every tree reader and the stores' limits would have to
   live with overfull nodes for longer.

### 8.5 Testing

- An insert into a node with room, as the root and below upper tiers, reads no tier-0 node whole and adds its entry.
- An insert that does not fit splits the node as `set` does; many inserts through this path keep every node within
  `maxNodeSize` once they have run one at a time.
- An insert into an empty tree, of a key already there, and one overtaken by a split, end as `set`'s do.
- `AllocationFinalizationActionSuite` stays green; a burst of allocations into a large node reads it whole for none.
- The measurements of section 6 again, for removals alone and for both.

# Removing a deleted object's allocation tree entry with a one-key read

Status: removals (sections 1 to 7) approved and built 2026-12-29 (`aec64665`). They finish about 30% more removals a
second, but the limit is the node's commits, not its reads, so one-key inserts were dropped in favour of batching:
`2026-12-29-allocation-tree-batching-design.md`. Source: Todo.txt, first item.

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
- Allocations (decided by the user; see the batching design).
- Fewer transactions: there is still one per deleted object.
- Changing the limit of 16, or `TieredKeyValueList.delete` for its other callers.

Anti-goals
- A node left empty, or an entry left behind, in any case where today's removal would not leave it.
- Any new message, wire field or persisted format.

## 3. Approaches

1. **One-key removals (chosen by the user).** Same gain at any pool size, and commit and retry stay as they are. Still
   one
   transaction per object.
2. Batched removals: a host applies a pool's pending removals together, one full read per node. Fewer transactions, but
   keys are random UUIDs, so batches share fewer nodes as the pool grows (by calculation, 64 removals touch about 47 of
   100 nodes), and one failing removal fails its batch.
3. Both. The most saved, for all of 2's machinery. 1 is its first half, so it stays open.

## 4. Design

### 4.1 A partial read reports the object's size

Stores already send the object's full size in every read reply (`ReadResponse.CurrentState.sizeOnStore`); the client
drops it for KeyValue objects. `KeyValueObjectStoreState` keeps it, and `KeyValueObjectState` gets a new field holding
the smallest and largest size among the replies that match the restored revision. The existing
`KeyValueObjectState.sizeOnStore` is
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
- Removal from a large node, both as a tier-0 root and below upper tiers, reads no whole tier-0 node and removes only
  its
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

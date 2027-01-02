# Recording allocations and deletions in batches

Status: built and measured (2027-01-01, section 8). Source: Todo.txt, first item. Follows
`2026-12-29-one-key-deletion-removal-design.md`, whose section 8 it replaces.

## 1. Intent

Every allocated object is recorded in its pool's allocation tree by an `AllocationFinalizationAction`, and every deleted
one removed from it by a `DeletionFinalizationAction`, each with a transaction of its own. A store persists the commits
to one object one at a time, so while a pool's tree is one node all of them queue for that node.

Measured 2026-12-29 (lucene-aspen commits in a row, one host): removals and inserts together finish about 90 to 110 a
second, about 10 ms each, which is about one disk write. With 32 allowed to run at once each takes about 300 ms. After
2,200 commits about 6,200 removals and 5,700 inserts were waiting, about 70 s each, and both queues were still growing.
Cheaper reads do not help: with the one-key read cut from 280 to 3 ms in a trial build, a removal still took 326 ms.
Commits did not slow (97 against 99 ms), but every waiting action keeps its transaction in the CRL.

## 2. Goals, non-goals, anti-goals

Goals
- One commit of a node carries every entry waiting for it, up to a cap, so the queues drain instead of growing.
- A lone entry is recorded as soon as today.
- Memory bounded as now: a fixed number of node reads at once per pool.

Non-goals
- Batching across hosts. Hosts updating one node contend as they do today.
- The BatchingTKVL of Todo.txt. The grouping by node (4.2) is written in the tree code so that it can use it later.

Anti-goals
- An action that completes before the transaction holding its entry has committed.
- One entry that cannot be recorded holding back the others.
- Any new message, wire field or persisted format.

## 3. Approaches

1. **A batch per node (recommended).** Waiting entries are grouped by the tier-0 node that holds their key, and each
   node has at most one batch at a time. Each transaction updates one node, as a rule, whatever the size of the tree.
2. A batch per pool: the oldest waiting entries, whichever nodes they fall on. Simpler, and the same while the tree is
   one node. But keys are random, so by calculation 64 entries over 100 nodes touch about 47 of them: one transaction
   that reads up to 47 MiB from every store, and fails whole when any one of those nodes is contended.
3. Several entries per action, grouped by the transaction that allocated or deleted them. Little code, but it gains
   nothing from the backlog: a transaction with one object still costs one commit.

## 4. Design

### 4.1 The batcher

`AllocationTreeBatcher`, in `client/internal/allocation`, one for each client, pool and kind (insert or removal). An
action's `execute` hands it its entry and completes with it. The batcher keeps waiting entries in arrival order and
repeats: group them by node; for each node with no batch in flight, oldest entry first, start a batch of at most
`MaxBatch` (64) of its entries, while fewer than `MaxNodes` (16) batches run. It never waits to fill a batch: entries
that arrive during a node's batch form its next one.

The two kinds are not mixed. An insert batch locks its new objects in their own pool, so it needs CRL admission there; a
removal writes only the tree's pool. Mixed, a removal would wait on admission to the pool whose backlog it is clearing,
although a removal depends only on a higher tier (`CrlAdmission`).

### 4.2 Grouping

A new `private[aspen]` operation of the tree maps keys to the tier-0 node each belongs to, from the cached upper tiers,
reading no tier-0 node. While the root is tier 0 every key is in one group. A stale answer is harmless: `prepareUpdates`
finds the real nodes and updates each once.

### 4.3 A batch

Both kinds use the existing `prepareUpdates`: one update of the node, with its splits, joins and empty nodes.
- **Removals:** `deletes` of the keys. A key already gone stages nothing. A batch of one uses `deleteByKeyRead`.
- **Inserts:** each object's metadata is read, in parallel. One proven deleted has nothing to record and its action
  completes, as today. The others are inserted, unless the entry is already there with this pointer, each with its
  shared lock on the object's revision. The transaction is replay-safe for today's reason: a deleted object's lock fails.

When the transaction commits, the actions of all its entries complete.

### 4.4 Failures

- A metadata read that fails without proving deletion sends that entry alone back to wait; the batch goes on.
- A failed transaction sends its entries back, each to be tried next in a batch at most half that size. An entry that
  cannot commit is so left in a batch of one after at most six failures, and the others are recorded without it.
- Entries sent back wait out the client's usual retry backoff. New ones are not delayed by them.
- An action cancelled while waiting leaves the queue and fails, as one cancelled at its gate does. One already in a
  batch runs to its end.
- After a crash nothing is lost: the transactions are still in the CRL and their actions run again, as today.

### 4.5 What goes away

With no action left that asks for a gate, `FinalizationGates`, `FinalizationAction.limitKey` and the host setting
`finalization-concurrency` are removed. If they stayed, at most 16 entries could ever wait in the batcher.

## 5. Why it is safe

- Each entry has the requirements it has today: a removal its key's revision, an insert its key's absence or revision
  and its object's revision lock. Sharing a transaction only makes them succeed or fail together.
- At-least-once still holds, and entries are idempotent: an insert finds its entry, a removal finds none.
- An insert and a removal of one object may wait at once. The removal exists only once the deletion has committed, so
  the insert then finds the object deleted, or its lock fails. This does not depend on their order.
- Memory: 16 node reads per kind and pool at most, as with today's 16 actions. A waiting entry is a pointer and a promise.
- Size: 64 entries of about 76 bytes, and for inserts 64 locks, are far below the transaction caps.

## 6. Testing

- Entries that arrive while a batch is in flight commit in one transaction; a lone entry starts at once.
- Entries of two nodes run side by side; those of one node never do; no more than 16 batches run.
- No action completes before its batch commits, and all of a batch's do after it.
- A batch that splits its node, and one that empties it, leave the tree as single updates would.
- An object deleted before its insert, during the batch, and one whose metadata cannot be read: the others complete.
- An entry that can never commit ends alone, and entries arriving meanwhile are recorded.
- Randomized: allocations and deletions of many objects leave exactly the live objects in the tree.
- `AllocationFinalizationActionSuite` and `DeletionFinalizationActionSuite` stay green.

## 7. Measuring success

The lucene-aspen runs of 2026-12-29, unchanged: three of 900 commits and one of 2,200, against the baseline.
- Neither queue grows from commit 900 to 2,200.
- Commits, and the host's peak heap, no worse than the baseline.

Also amoebas3 `delete-beside`, three runs before and three after. If a batch of one gains nothing from `deleteByKeyRead`,
that method is removed. The results go here, and the item leaves Todo.txt.

## 8. Results

Measured 2027-01-01 against `main` as of that day (40734721), since `main` had moved 75 commits since the first baseline:
lucene-aspen commits in a row, one host, builds alternating, three runs of 900 commits and two of 2,200 each. Times are
from an action's creation to its completion.

| | Before | After |
|---|---|---|
| Insert, 900 commits | 20.7 to 22.3 s | 61 to 82 ms |
| Insert, 2,200 commits | 49.3 and 51.7 s | 81 and 94 ms |
| Removal, all runs | 15.1 to 26.8 s | 60 to 100 ms |
| Inserts waiting at most, 900 / 2,200 commits | 3,177 / 5,549 | 12 / 24 |
| Removals waiting at most, 900 / 2,200 commits | 2,545 / 3,406 | 126 / 127 |
| Commit p50 while files are freed, per run | 110, 100, 108, 122, 108 ms | 76, 121, 76, 94, 121 ms |
| Heap after a collection, at most (2,200 commits) | 359 MB | 195 MB |
| Heap in use, sampled peak (same run) | 475 MB | 477 MB |

- Neither queue grows from commit 900 to 2,200. Before, the insert queue levelled off at about 5,000 to 5,500 rather than
  growing for ever.
- Commits are no slower on average (110 against 98 ms), but the runs vary: two of the five pairs were slower after.
- Insert batches held 5.5 entries on average and about 1% failed; removal batches held 41 to 45 and none failed. So the
  locks on a batch's new objects cost little in this workload. One that writes its objects again at once is not measured.
- `deleteByKeyRead` stays: lone removals from a tree of 10,000 entries took 18 ms with it and 34 to 41 ms without.
- amoebas3 `delete-beside` was not repeated: its one baseline run predates the changes on `main`.

Decided while building: a batch's metadata reads are limited to 5 s, so that one object whose stores are silent does not
hold up its node. Its entry is tried again after a backoff.

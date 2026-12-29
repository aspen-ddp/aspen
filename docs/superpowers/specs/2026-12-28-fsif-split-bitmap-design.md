# Design: split the FSIF allocation bitmap over several objects

Date: 2026-12-28. Status: implemented; see Results. Extends `archive/2026-10-30-fsif-allocation-strategy-design.md`.

"Decided" marks what the user decided; "my call" a choice made while writing this, open to correction.

## Intent

Concurrent allocations and deletions in one FSIF pool should seldom wait for or abort one another, and should read less.

The bitmap is one KeyValue object of 1024-bit keys. Transactions already lock single keys, and an allocating
transaction already stays on one random key. But a store persists the commits of one *object* one at a time
(`Frontend.txCommitsInFlight`), so every allocation and deletion of a pool still queues on that object, and each reads
all of it. amoebas3's overwrites and data frees are held back by this (its several-cleanup-queues design, Results).

## Goals

- A pool's bitmap is split over a configurable number of objects, 25 by default (decided)
- A transaction allocates from one bitmap, chosen at random, and leaves it only when it has no free index (decided)
- A transaction reads only the bitmaps it allocates from or frees in, each at most once
- Everything the strategy promises today holds: no index is handed out twice, leaked or freed early

## Non-goals

- Changing the number of bitmaps of an existing pool, or reading pools made before this change
- Steering a client away from bitmaps its own open transactions use (approach B; can be added later without a format
  change)
- Faster large deletions that are scattered over many bitmaps and do not defer their release

## Approaches

- **A. Fixed bitmaps, random pick (decided).** Smallest change. Random picks still overlap: 16 concurrent allocators
  use about 12 of 25 bitmaps, against 1 today
- **B. A, but a client avoids its own busy bitmaps.** Less overlap within one process, but needs a reliable end of
  every transaction, abandoned ones included, and shared state
- **C. A growable set behind a directory object.** The count could change later, for one more lookup and a
  rebalancing step. FSIF pools cannot be resized anyway

## Design

**Layout.** With `n = min(configured count, segmentCount)`, the index space is divided into `n` contiguous ranges whose
sizes differ by at most one. Each range has its own KeyValue object in today's format: keys numbered from 0, bits
relative to the start of the range. An index alone gives its bitmap, key and bit. The strategy config in the pool state
becomes the index count and the list of bitmap pointers; the number of bitmaps is the list's length and is stored
nowhere else (my call). Pool creation allocates all of them from the metadata group in its one transaction, as it does
the single one. The object size limit now applies to each bitmap, so larger pools become possible.

**Allocation.** A transaction's first allocation in a pool draws a random order of the bitmaps and reads the first.
Later allocations, concurrent ones included, use the same bitmap. When it has no free index that the transaction has
not already handed out, the transaction moves to the next in its order. `IndicesExhausted` is raised only after all
have been read. Within a bitmap, the choice of key stays as it is today.

**Commit.** One update per touched bitmap, each guarded by the `KeyRevision` of every key it touches, as today.

**Deletion.** Atomic with the deleting transaction, which updates every bitmap its objects came from (decided). It waits
its turn on each.

**Deferred release.** Still one `FsifReleaseIndicesTask` per transaction, covering all its FSIF pools, but it frees the
indices of one bitmap per step, each step its own transaction (decided). Its state holds one entry per pool and bitmap.
The step's commit records it done, so a crash neither repeats nor skips one. `SteppedDurableTask` has a fixed list of
steps today and needs a small addition so that the number of steps can follow from the task's state; existing tasks are
unaffected.

**Configuration.** `create-pool` gains `--allocation-bitmaps <n>`, 1 to 256, valid only with `--backend fsif` (name and
cap are my call; "segment" already means a slot in `--segment-count`). `AspenClient.createNewStoragePool` gains a
matching optional parameter, which fails for other backends. It is not part of `FsifConfig`, since stores do not need it.

## Testing

- Unit: ranges cover every index exactly once, for counts below, equal to and not divisible by the bitmap count
- Strategy: a transaction stays on one bitmap and reads no other; moves on when full; exhaustion after all; concurrent
  allocations within one transaction get distinct indices from one bitmap; a deletion over two bitmaps is atomic; two
  transactions on different bitmaps both commit
- Release task: one bitmap per step, and a restart between steps frees the rest once
- The existing suites, with one bitmap where a test depends on collisions. No test may depend on a random pick
- `sbt publishLocal`, then the tests of amoebafs and amoebadisk
- amoebas3's overwrites (64 KiB, 16 clients) and drain of 64 KiB objects, before and after on the same machine. The
  results are recorded here; no target is set

## Documents

`client/internal/allocation/CLAUDE.md`, `docs/Operation.md` (FSIF Pools), and the item leaves `Todo.txt`.

## Left to the builder

Names, the config's encoding, the shape of the per-transaction state, and how `SteppedDurableTask` takes its steps.

## Results

Measured 2026-12-28 with amoebas3 4fed6b1 on the development desktop: three hosts on its one drive, a data pool of
65,536 segments (width 3, write threshold 2), 16 clients. Before is f74658a6, after is this change with 25 bitmaps.
Before and after alternated, twice each on a fresh cluster, two repeats a cluster, points of 10 s. No sbt ran beside
them; the load average was about 10 throughout, most of it the benchmark's own. Four values a cell, in run order:

| | Before | After |
|---|---|---|
| Overwrites of 64 KiB a second, drainer on | 1.2, 29.4, 4.6, 41.2 | 48.8, 154.0, 112.1, 78.1 |
| The same, no drainer | 29.1, 31.1, 48.3, 48.4 | 175.7, 172.4, 88.9, 93.1 |
| PUTs of 32 MiB a second, same keys | 5.2, 4.4, 6.2, 4.4 | 5.7, 5.2, 6.1, 6.0 |
| The same, distinct keys | 5.0, 4.0, 3.9, 6.2 | 3.0, 5.8, 6.7, 6.7 |

Entries drained a second, 600 of deleted 64 KiB objects, eight runs each (both sides of the pattern are the same here):

- Before: 14.4, 21.8, 14.8, 15.8, 14.2, 14.2, 14.1, 14.5
- After: 32.0, 33.3, 32.7, 32.2, 65.2, 32.7, 31.8, 32.4. A trial of the new code alone gave 17.1, 32.7, 32.5, 17.7

What they show:

- **Overwrites are about three to five times as fast**, by the medians: 17 to 95 a second with the drainer, 40 to 133
  without. Single points vary a lot, on both sides
- **Draining data is about twice as fast.**
- **Large PUTs gain little if anything**: the medians rise, but within the spread of the points
- **Retries per overwrite did not fall** (medians of about 0.3 before and 0.25 after). Which object the aborted ones
  collided on was not looked into
- Frees still abort at times, all with `TransactionAborted`, and amoebas3's drainer then put the entry off for 5 s,
  doubling with each failure in a row. The drain times near 9, 18 and 34 s fit one, two and three such failures of the
  last entries (5, 15 and 35 s): they show the wait for a few stragglers, not the rate at which most entries drain.
  amoebas3 has since been changed to handle an aborted entry again at once, and to put it off only if that keeps failing
- One overwrite failed in a run of the old code, none with the new. The drain pattern was made for this in a scratch
  copy of amoebas3 and not kept

The tests of Aspen (5,497), amoebafs (429) and amoebadisk (592) pass.

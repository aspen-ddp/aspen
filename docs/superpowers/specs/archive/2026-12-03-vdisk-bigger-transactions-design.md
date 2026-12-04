# vdisk: bigger transactions under random writes

## Why

A transaction costs the host a roughly fixed ~380M instructions (measured 2026-11-24, RocksDB) however few 4 KiB writes
it carries. A faster host therefore commits more, smaller transactions, and on a co-located machine starves
vdisk-server: RocksDB randrw without fsync is 15-25% slower at 12 device data threads
(`docs/host-threading-measurement.md`, "RocksDB latency follow-up").

In that job (512 MiB file, ~100 blocks, ~10k writes/s by the read IOPS and the 50/50 mix) a block gets ~2 writes per
20 ms coalescing window, and ~100 per second.

## Goals

- A steadily, randomly written block commits about once a second.
- No pass over all of a block's pieces per read, nor one per write within a commit.

Non-goals: RocksDB rewriting whole slices on ranged writes; a disk-wide writeback scheduler; smoothing bursts of commits.

Constraints: FLUSH, FUA and UNMAP semantics do not change, nor do the transactions' contents, their retries and their
resolution. A write that is never flushed may stay only in memory for about a second (decided by the user); a crash of
vdisk-server loses it, as a disk's volatile write cache may.

## Approaches

- **A. A longer window per block (chosen by the user).** `coalesceWindow` goes from 20 ms to 1 s. One setting, and the
  commit paths stay as they are. A lone write to an idle block also waits the second.
- **B. A minimum interval between a block's commits**, with a short wait for an idle block's first write. Lone writes
  commit sooner, but it needs a second setting, and writes scattered over idle blocks stay tiny transactions.
- **C. A disk-wide scheduler** choosing blocks by age and size. It can smooth bursts, but the 1 s limit sets the batch
  size either way, and it adds scheduling races to UNMAP, block creation and FLUSH. Reconsider it if fio shows latency
  spikes about a second apart. It could replace the timers behind `kick`.

## Scheduling (`VirtualDisk`, `VDiskConfig`)

1. **Window.** `coalesceWindow` defaults to 1 second. The timer still starts at the first dirty write of an idle block
   whose map entry is known. Dirty data left when a commit ends starts a new window, so a write that arrives during a
   commit waits for the rest of it plus the window.
2. **Full blocks.** A block whose dirty bytes reach `blockObjectSize` is kicked at once. Pieces do not overlap, so the
   byte count suffices. A short last block just waits out its window.
3. **FLUSH.** `pendingFlushes` is removed. FLUSH already kicks every dirty block and registers a waiter on it, and
   `hasWaiters` keeps the block urgent through a lookup, a commit in flight or a retry. Blocks written after the FLUSH
   began keep their window.
4. **Soft limit.** `dirtySoftLimit` (64 MiB) now bounds the dirty bytes of blocks waiting on a timer, kept as a running
   total. When a write takes the total above it, blocks are kicked fullest first until it is at most 3/4 of the limit.
   The margin makes one scan of the blocks pay for many writes. Kicked blocks beyond `maxInFlightDataTx` queue in
   `awaitingData` and keep collecting writes.
5. **Hard limit.** Unchanged: `dirtyTotal` at `dirtyHardLimit` throttles writers and kicks every waiting block.

The running total must stay right wherever a timer is armed, fires or is cancelled, and wherever a waiting block's dirty
data changes (write, UNMAP, stop). Keep those updates in one or two helpers.

## Full passes

| Where | Today | Change |
|---|---|---|
| `readSegment`: `st.dirty.snapshot`, `SegmentSnapshot.overlay` | every dirty piece, per read | Snapshot only the pieces overlapping `[from, fetchEnd)`, from the `TreeMap`. The range includes the readahead, since `fetchOnce` computes its gaps up to `fetchEnd` |
| `BlockCommitter.runDataTx`: `clean.filter(... writes.exists ...)` | clean pieces x writes | One walk over the two sorted lists |
| `RangedWriteState.oldBytes`: `pieces.find` | pieces, per write | Indexed pieces and a binary search. Check that every constructor's pieces are sorted and do not overlap |
| `dataCommitted`: `CleanBlock.merge` per committed piece | clean pieces x writes, under the monitor | Merge all of a commit's sorted pieces in one pass. Fetches use it too |

One linear pass per commit (`snapshot`, `removeUpTo`, the merge) is fine.

## Testing

- **Scheduling:** tests in `VirtualDiskSuite` with the existing `commitGate` and `stats`, using a long window so that
  nothing depends on real time:
  - a full block commits without waiting; a partial one does not;
  - a block written while a FLUSH is held in flight is not committed by it, and the FLUSH completes;
  - a FLUSH still covers a block in lookup or with a commit in flight;
  - above the soft limit the fullest blocks commit and the others keep waiting;
  - the running total returns to 0 after commits, UNMAP and stop.
- **Passes:** compare each new lookup and merge with the simple version on randomized pieces, as `PieceGapsSuite` does.
- **Existing tests:** any that relied on the 20 ms default must flush or set a window, not wait a second.
- **Measurement (needs root, so run by the user):** the randrw job without fsync and the stock `smoke.fio`, before and
  after, at 4 and 12 device data threads. Expected: far fewer transactions per second, and the 12-thread gap closed.
  Watch fsync latency: a FLUSH may find more dirty blocks, and SYNCHRONIZE CACHE times out at 30 s.

## Docs

Update vdisk `CLAUDE.md` (known full passes), `DESIGN.md` section 5 (urgency, window, soft limit), the `VDiskConfig` and
`VirtualDisk` comments, and remove the item from `Todo.txt`.

## Left to the builder

Names, the helpers' shape, and whether the piece walks share code with `VirtualDisk.gaps`.

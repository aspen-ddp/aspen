# KeyValue read path performance: measure, then fix the cheap wins

Date: 2026-12-05. Source: top item of `Todo.txt`.

## Why

A TKVL lookup costs ~4-5 ms in process (janusgraph backend, `janusgraph-aspen/FINDINGS.md`: 200 `getSlice`s in
957 ms single-threaded), where BerkeleyJE answers in microseconds. Every lookup reads a whole 64 KiB tier-0 node, and
tier-0 nodes are never cached. The janusgraph store-level suites take ~22 minutes per class against BerkeleyJE's ~1;
`testStandardIndexVertexPropertyReads` is disabled because of it. The suspicion, not yet measured, is that most of
the time is the client decoding the node (`KeyValueObjectReader.restoreObject`), and the Todo also asks how much
erasure decoding contributes.

## Goals

1. Find out where the time in a KV object read goes, stage by stage, with repeatable numbers.
2. Answer how big a factor erasure decoding is (Replication vs ReedSolomon pools).
3. Fix the cheap wins: changes that keep the stored and wire formats as they are.
4. If the profile shows format changes are worth it, write a detailed proposal that justifies them with the numbers.

## Non-goals

- Implementing any format change. That needs the user's approval of the proposal and is built on a separate branch
  (high risk). Backward compatibility of persisted data is not required when it happens.
- Caching tier-0 nodes (reads must be current; see `client/tkvl/CLAUDE.md`).
- Write path / commit latency, collision behaviour.

## Anti-goals

- No timing code, counters or logging added to production read paths (no hot-path cost for measurement).
- No correctness loosening: the per-key revision resolution in `KeyValueObjectReader.resolve` (blind writes, deleted
  vs not-yet-restorable keys, locked-write checks) must keep exactly its current outcomes.
- No benchmark that runs in the normal `sbt test` (test speed is a priority).

## What exists today (the read path)

1. Each store reads the object, `PartialRead.filter` reduces it for partial reads (decode + re-encode server side),
   and the reply travels through the codec.
2. Client, per reply: `KeyValueObjectReader.createObjectState` builds a `KeyValueObjectStoreState`, which eagerly
   decodes the whole reply into an immutable `Map[Key, ValueState]` (`StoreState.scala`).
3. After each reply, `BaseObjectReader.restore` -> `attemptRestore` groups stores by revision and, once a threshold
   agrees, calls `restoreObject`. A `NotRestorable` result means the whole restore is redone on the next reply.
4. `restoreObject` folds every store's entries into an immutable `Map[Key, List[Segment]]`, groups each key's
   segments by revision (`resolve`), then calls `ida.restoreArray` once per key and builds a third immutable map.
   Under Replication `restoreArray` returns the first copy; under ReedSolomon/RandomAccessReedSolomon it is one
   Reed-Solomon decode per value, i.e. hundreds per node.
5. `KeyValueListNode.apply` wraps the result's `contents` map; `TieredKeyValueList.get` does `contents.get(key)`.

`TieredKeyValueList.get` and range walks read the full node; the client already supports `readKeys` / `readKeyRange`
(partial reads that keep min, max, left and right), but TKVL never uses them.

## Approaches considered

1. **Benchmark in Aspen + profiler run (chosen).** A test-scope benchmark that writes realistic tier-0 nodes through
   the in-process test network and times single-key reads, plus per-stage timings and a JFR flame graph. Repeatable,
   gives before/after numbers for every fix, and compares Replication with ReedSolomon side by side.
2. Profile the janusgraph suites directly. Most realistic, but minutes per run, cross-repo, and no repeatable number
   inside Aspen. Used once at the end only, to confirm the gains carry over.
3. Timers built into the read path. Rejected: a permanent cost on every production read.

## Design

### Part 1: benchmark

- `src/test/scala/io/github/aspen_ddp/aspen/bench/KVReadBenchmark.scala`, a `runMain` object in the style of
  `common/ida/IDABenchmark.scala` (warmup, median of timed trials, run with `Test / run / fork := true`). Not a
  test suite, so `sbt test` never runs it.
- Workload: a node filled to the tier-0 size limit with janusgraph-like entries. Entry shape (key and value sizes)
  is the builder's call; it should resemble a janusgraph column (small keys, small-to-medium values) and be
  parameterised so a few-large-entries and many-small-entries node can both be run.
- Pools: Replication(3, 2) (what janusgraph runs on: `TestNetwork`'s default IDA, so erasure decoding is not part of
  its 4-5 ms), a ReedSolomon pool and a RandomAccessReedSolomon pool (both required, to answer goal 2).
- End-to-end measurement: `TieredKeyValueList.get` of a random existing key through `TestNetwork` in the threaded
  configuration janusgraph uses (`StoreThreadPool` host, `clientStatusCache = true`; see
  `../janusgraph/janusgraph-aspen` `InProcessAspenProvider`), from one caller thread. Stage timings are not expected
  to sum to the end-to-end figure (threads, queueing and executor hand-offs are in it only); the findings report the
  gap as "unattributed".
- Run like `IDABenchmark`: `sbt 'set Test / run / fork := true' 'Test/runMain ...'`, JFR flags passed with
  `set Test / run / javaOptions` on the command line. No `build.sbt` change (builder's call).
- Stage measurements, on captured reply bytes (no network), so each is isolated:
  - store side: object read + `PartialRead.filter` + reply encode (as far as reachable from test code);
  - codec: encode/decode of a `ReadResponse` carrying the node;
  - per-reply decode: `KeyValueObjectStoreState` construction;
  - merge/resolve: `restoreObject` with IDA restore stubbed out (or a Replication IDA) to isolate it;
  - IDA restore: the per-key `restoreArray` calls alone;
  - node build: `KeyValueListNode.apply`.
- Also measure a `readKeys` (KeySet) read of the same key, to size the partial-read candidate below.
- One JFR recording of the end-to-end loop (`-XX:StartFlightRecording`), summarised with `jfr print --events
  jdk.ExecutionSample` / `jfr summary`; async-profiler is not installed and is not required.

### Part 2: findings

A short findings section appended to this document: a table of per-stage ns/op for each pool and node shape, the
JFR top frames, and the answer on erasure decoding. Committed with the benchmark.

### Part 3: cheap wins (on main, each its own commit with before/after numbers)

Candidates, to be kept or dropped by what the numbers show:

- **One-pass merge.** Replace the three immutable-map passes in `restoreObject` with one mutable map from key to the
  stores' segments, then resolve each key once. Same outcomes as `resolve` today.
- **Lazy / shared reply decode.** Keep each reply's raw bytes and decode only when a restore is attempted, rather
  than in `createObjectState`; under Replication, when the agreeing stores' replies are byte-identical, decode one
  of them and use it for all (per-key resolution then trivially agrees). `lastUpdateTimestamp`,
  `appliedTransactions` and `debugLogStatus` must still work (they may decode on demand).
- **No repeated work across replies.** A failed `attemptRestore` must not redo decoding already done for earlier
  replies.
- **Cheaper per-entry decode.** Avoid per-entry allocations that profiling shows to matter (e.g. `UUID` / revision
  objects, the `Map` builder), within the current format.
- **Partial reads for lookups.** Have `TieredKeyValueList.get` (and possibly range walks) read the tier-0 node with
  `readKeys` / `readKeyRange` instead of a full read. Not a format change, but it changes TKVL behaviour: the
  `TierEngine` walk must still work on a partial node (it keeps min, max and right), the result must never be cached
  or handed to a write path that needs full contents, and the server pays a decode/re-encode in `PartialRead`.
  Decided (user, 2026-12-05): this is treated like the other cheap wins and done on main when the keep rule below is
  met. It must come with tests for an absent key, a key at a node's minimum/maximum boundary and a key that moved
  right after a split, and `client/tkvl/CLAUDE.md` is updated to describe the partial-node rule.

Keep rule (builder's call): a candidate is committed when it improves the stage it targets by >= 20% or end-to-end
`get` by >= 5%, in both cases by more than the spread of the trials; the rule and the measured spread are recorded in
the findings. `KeyValueObjectStoreState`, `KeyValueObjectReader` and `BaseObjectReader` live in
`client.internal.read` and may change shape freely (callers updated); the public `ObjectState` /
`KeyValueObjectState` API stays as it is.

Every change keeps the existing reader suites green; a new focused test covers any new branch (e.g. byte-identical
replies vs differing ones, a key whose revisions differ between stores).

### Part 4: format-change proposal (only if warranted)

If decoding remains dominant after Part 3, write
`docs/superpowers/specs/2026-12-XX-kv-format-change-proposal.md` with: what the numbers say the remaining cost is,
each candidate change (e.g. erasure-coding the node's values as one block instead of per value, a sorted
offset-indexed encoding that allows lookup without full decode), the expected gain backed by a prototype measurement
where possible, what it touches (stores, CRL, rebuild, repair, partial reads, TKVL size arithmetic), and the risks.
Nothing is implemented until the user approves it; implementation then happens on its own branch.

### Part 5: confirmation

The janusgraph backend is `../janusgraph` (module `janusgraph-aspen`, README gives the build: `sbt publishLocal
publishM2` here, then Maven there). Run one store-level suite class (e.g. `AspenFixedLengthKCVSTest`) and compare its
time with the ~22 minutes per class recorded in `janusgraph-aspen/FINDINGS.md`; the `getSlice` figures there (200
slices in 957 ms single-threaded) are the per-read baseline. Re-measure the baseline on the pre-change commit if the
machine differs.

## Left to the builder

- Exact entry shapes and node fill, IDA parameters for the RS pool, warmup/trial lengths.
- How each stage is invoked from test code (helper access may need `private[aspen]` test hooks; prefer existing
  public API).
- Order of the cheap wins, guided by the profile.
- Remove the Todo item, or reduce it to the format-change follow-up, when Part 3 lands.

## Findings (baseline, 0e27ff07)

Measured 2026-12-05 on commit `0e27ff07` (read path unchanged; the benchmarks are the only addition). Machine: Intel
i9-12900K (8 P-cores with HT, CPUs 0-15, plus 8 E-cores, CPUs 16-23), 62 GiB, Linux 7.3, `powersave` governor
(intel_pstate, `balance_performance`), OpenJDK 25.0.5.1, default G1 heap. Desktop load average 1.5-4.5 during the runs.
All rows are the median of 7 trials with the spread (max - min) of the 7.

### Per-stage timings (KVReadBenchmark, full run)

`sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVReadBenchmark'`. One node filled
to 64 KiB; `small` = 16-byte keys and 40-byte values, `large` = 16-byte keys and 1000-byte values. Single-threaded, on
captured replies. Since the fix below, a full run first restores every IDA's small node for 2 s (JVM warmup).

| IDA | shape | reply-decode | merge-resolve (computed) | ida-restore | restore-total | node-build | codec (1 reply) |
|---|---|---|---|---|---|---|---|
| Replication(3,2) | small | 113.71 us ±2.80 | 382.56 us ±19.73 | 2.74 us ±0.04 | 499.00 us ±16.90 | 5 ns | 24.09 us ±1.97 (65,646 B) |
| Replication(3,2) | large | 14.51 us ±4.14 | 18.27 us ±7.95 | 125 ns ±4 | 32.90 us ±3.81 | 5 ns | 23.61 us ±1.62 (65,754 B) |
| RS(5,3,4) | small | 166.68 us ±13.33 | 502.27 us ±38.29 | 18.78 us ±1.06 | 687.73 us ±23.90 | 5 ns | 16.19 us ±1.15 (44,846 B) |
| RS(5,3,4) | large | 13.65 us ±1.21 | 22.65 us ±3.72 | 5.40 us ±0.54 | 41.70 us ±1.97 | 5 ns | 8.24 us ±0.46 (23,796 B) |
| RARS(5,3,4) | small | 167.07 us ±8.61 | 505.75 us ±46.04 | 22.23 us ±0.75 | 695.05 us ±36.68 | 5 ns | 16.63 us ±0.70 (46,446 B) |
| RARS(5,3,4) | large | 13.47 us ±0.20 | 25.61 us ±2.90 | 10.59 us ±0.58 | 49.67 us ±2.12 | 6 ns | 8.10 us ±0.11 (23,922 B) |

(± is the spread.) Before the warmup was added, the Replication/small row was the first stage the JVM ran and its
spread was about its median in three runs (reply-decode medians 134-163 us, spreads 131-169 us; restore-total spreads
34-586 us); with the warmup its spreads are 2-4% of the median. This run is 10-15% faster on every row than the three
earlier runs of the same code (e.g. RS/small restore-total 688 us here, 777-791 us before, each with a spread under
40 us): run-to-run drift on this desktop exceeds the in-run spread, so before/after comparisons must come from the same
session. Cost scales with the entry count, not the bytes: the small node (~600 entries) costs 14-17x the large one
(~60 entries). Reply decode is ~55-57 us per reply (two replies under Replication, three under RS/RARS).

### End to end (KVGetBenchmark)

`sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark <rep|rs|rars>'`.
TestNetwork in janusgraph's InProcessAspenProvider configuration (StoreThreadPool(maxThreads = 3), clientStatusCache,
heartbeat every second, 8-thread fixed pool as the client's ExecutionContext), one caller thread, 2,400 small entries
in 64 KiB nodes, root at tier 1 (tier-0 nodes of 585-607 entries). Trials of 1 s after a 3 s warmup. `get-full` is
`tree.get` of a random key; `read-full` is `client.read` of one tier-0 node; `get-readKeys` is `client.readKeys` of one
key of that node.

| IDA | get-full | read-full | get-readKeys | get-full latency p10 / p50 / p90 / p99 |
|---|---|---|---|---|
| rep, as specified | 2.28 ms ±0.37 | 2.04 ms ±0.90 | 163.25 us ±3.02 | 0.60 / 2.57 / 3.41 / 4.00 ms |
| rs, as specified | 2.57 ms ±1.31 | 2.49 ms ±0.99 | 190.76 us ±4.59 | 0.85 / 3.52 / 5.23 / 6.10 ms |
| rars, as specified | 3.47 ms ±1.74 | 2.01 ms ±1.08 | 188.22 us ±18.87 | 0.89 / 3.86 / 5.27 / 5.96 ms |
| rep, `taskset -c 0-3` | 609.73 us ±118.39 | 572.95 us ±28.67 | 198.98 us ±7.85 | 0.53 / 0.58 / 0.64 / 0.74 ms |
| rs, `taskset -c 0-3` | 875.87 us ±187.02 | 824.25 us ±26.22 | 253.52 us ±4.53 | 0.75 / 0.82 / 0.99 / 1.25 ms |
| rars, `taskset -c 0-3` | 891.64 us ±125.54 | 825.69 us ±39.88 | 248.05 us ±3.08 | 0.75 / 0.82 / 0.99 / 1.09 ms |

`get-full` for `rep` (2.28 ms) is within an order of magnitude of FINDINGS.md's ~4.8 ms (957 ms / 200 `getSlice`s).

**Bimodal latency, unpinned.** Unpinned, a full read takes either ~0.55 ms or ~3.3 ms. In sequence the latencies ramp
from ~0.6 ms to ~3.3 ms over a few dozen reads, stay there for 0.1-0.4 s and drop back abruptly; the drops do not line
up with GC pauses or deoptimizations (none during the phase), and the checker thread per read (below) is not the
cause (replacing it changed nothing here). JFR samples split by the latency of the read in flight show the same
profile in both modes but ~0.5 ms of sampled CPU per fast read against ~3.2 ms per slow one: the same work runs ~6x
slower. Per-CPU `scaling_cur_freq` sampled every 50 ms during the run sits mostly at 0.7-2 GHz with brief 4.9 GHz
spikes. Probable cause: the read's work hops between the 8 client threads and 3 store threads on many lightly loaded
cores, which the governor clocks down (cache migration may add to it; not separated). Pinning the JVM to 4 CPUs
(`taskset -c 0-3`) makes it unimodal; 8 CPUs (`0-7` or `0-15:2`) do not. Single-threaded KVReadBenchmark stages keep
one core busy and show no such modes. CPUs 0-3 are 2 physical P-cores and their HT siblings, so the pinned runs also
change core sharing, not only the number of cores. The governor was not varied (no `performance`-governor run), so
frequency scaling is the probable cause, not a demonstrated one. Hypothesis, not measured: the janusgraph figure is
inflated the same way.

**Unattributed gap** (`get-full` - `restore-total` - `codec`, small shape; codec is one reply's), with the Task 1
medians of the table above:

| IDA | as specified | `taskset -c 0-3` |
|---|---|---|
| rep | 2.28 ms - 499 - 24 us = ~1.76 ms | 610 - 499 - 24 us = ~0.09 ms |
| rs | 2.57 ms - 688 - 16 us = ~1.87 ms | 876 - 688 - 16 us = ~0.17 ms |
| rars | 3.47 ms - 695 - 17 us = ~2.76 ms | 892 - 695 - 17 us = ~0.18 ms |

The subtraction mixes conditions: the stage medians come from a single-threaded run on one busy core, the end-to-end
ones from 12 threads sharing 4 CPUs (pinned) or spread over all 24 (unpinned), and the stage medians alone drift by
10-20% between runs (rep/small restore-total 499-599 us across four runs). So the pinned gap is only known to be small,
roughly 0.1-0.2 ms (14-20% of the get), not to the microsecond. It covers the store-side read and reply encoding (on
store threads, partly overlapping the client's decoding), the hand-offs, the tree descent through the cached upper tier
(`get-full` - `read-full`: ~35-65 us) and whatever the shared CPUs cost the client's restore. Unpinned, most of the
gap is probably the clock/placement effect above.

### JFR profile (rep, as specified)

`-XX:StartFlightRecording=...,settings=profile`, `jdk.ExecutionSample` cut to the `get-full` trials after warmup
(7.1 s, 631 samples; aggregated by a scratch script over `jfr print --events jdk.ExecutionSample`). 93% of samples are
on the client's ExecutionContext threads, 6% on store threads. A second window (the latency phase, 823 samples) gives
the same ranking.

Top frames (self):

| # | frame | samples |
|---|---|---|
| 1 | scala.runtime.BoxesRunTime.equals2 | 16.8% |
| 2 | scala.collection.immutable.HashMap.updated | 9.0% |
| 3 | jdk.internal.util.ArraysSupport.hashCode | 8.7% |
| 4 | scala.runtime.Statics.anyHash | 7.6% |
| 5 | scala.collection.immutable.ChampBaseIterator.searchNextValueNode | 5.1% |
| 6 | KeyValueObjectStoreState$StoreKeyValueObjectContent$.apply$$anonfun$1 | 4.9% |
| 7 | scala.collection.immutable.BitmapIndexedMapNode.copyAndMigrateFromInlineToNode | 4.4% |
| 8 | scala.collection.immutable.BitmapIndexedMapNode.updated | 4.0% |
| 9 | scala.collection.immutable.HashMapBuilder.update | 3.7% |
| 10 | scala.collection.immutable.ChampBaseIterator.hasNext | 3.2% |
| 11 | scala.collection.immutable.BitmapIndexedMapNode.copyAndInsertValue | 2.9% |
| 12 | scala.collection.immutable.List.map | 1.7% |
| 13 | scala.collection.mutable.HashMap$HashMapIterator.hasNext | 1.6% |
| 14 | scala.collection.immutable.HashMapBuilder.insertValue | 1.6% |
| 15 | scala.collection.IterableOnceOps.foldLeft | 1.6% |

Where it lands in our code (first `io.github.aspen_ddp` frame, with line):

- 26.2% `StoreState.scala:145`, `content += getContent`: each reply decoded into an immutable `Map` (reply-decode).
  Inclusive, `createObjectState` is 29.5%.
- 11.6% `KeyValueObjectReader.scala:85` and 3.8% + 3.3% at lines 80-81: the fold into `Map[Key, List[Segment]]`.
- 8.1% line 87 (`.map(... resolve ...)`) and 6.2% + 1.3% in `resolve` (lines 116-118, `groupBy` by revision).
- 8.4% + 1.3% lines 94-95: the third map, of restored values.
- 8.7% `Key.hashCode` (`Key.scala:16`): `Arrays.hashCode` recomputed on every map operation; `Key` does not cache it.
  The 16.8% in `BoxesRunTime.equals2` is presumably the maps' key equality (`==` on `Any`, which calls `Key.equals`).
- Inclusive, `restoreObject` is 55.9% and `BaseReadDriver.receiveReadResponse` (synchronized: a read's replies decode
  one after another, on whichever client thread delivers them) 88.6%.
- Store side ~6%: `Frontend.readObjectForNetwork`, mostly `ObjectState.lockedKeys` / `lockedWriteTransactions` (3.3%).

### How big a factor is erasure decoding

Under Replication it is nil: `restoreArray` returns the first copy, 2.74 us of a 499 us restore (0.5%), and none of
janusgraph's time. Under RS/RARS it is secondary. With the threshold's replies being the data slices (stores 0-2, as
KVReadBenchmark feeds them), `ida-restore` is 18.78 us of 688 us (2.7%) for RS and 22.23 of 695 us (3.2%) for RARS on
small entries, 12.9% (RS) and 21.3% (RARS) on large ones. When a parity slice is among the slices restored, every value
pays a decode-matrix inversion (`ReedSolomon.recoverDataShards` -> `decodeMissing`, `Matrix.gaussianElimination`): a
throwaway probe of `restoreArray` over one node's values (not committed) measured 135-152 us (RS) and 131-146 us (RARS)
per small node with any of stores 3-4 among the three, against 14-18 us with stores 0-2, and 43-53 us against 5-11 us
per large node. That puts the upper bound at about a fifth of the restore for small entries and about half for large
ones, when every restore uses a parity slice. How often a real get restores from a parity slice depends on which
stores answer first and was not measured. The real-world estimate is the end-to-end JFR for `rs`: 7.8% of samples in
`ReedSolomon.restoreArray` (6.9% in `recoverDataShards`). The RS/RARS end-to-end premium over Replication (pinned:
+266 us / +282 us) is mostly the third reply to decode and merge (restore-total +189 / +196 us), not the Reed-Solomon
arithmetic.

### Caveats

- Unpinned `get-full` / `read-full` carry spreads of 16-54% of the median (probably clock scaling, above), too wide to show a 5%
  end-to-end gain. Pinned (`taskset -c 0-3`) spreads are 14-21% for `get-full`, 3-5% for `read-full`, 1-4% for
  `get-readKeys`. Pinned, 4 CPUs serve 3 store threads, 8 client threads and the caller, so `get-readKeys` is slower
  pinned (199 vs 163 us).
- TestNetwork's client uses `BaseReadDriver.noErrorRecoveryReadDriver`, which starts a thread per read (it sleeps
  100 ms and exits). Replacing it, as an uncommitted experiment, with a shared scheduler cut `get-readKeys` from
  ~146 to ~112 us and left `get-full` unchanged within noise. Production clients use `SimpleReadDriver`, so about
  35 us of every TestNetwork read (about a fifth of `get-readKeys`) is test-harness cost. The janusgraph in-process
  setup pays it too.
- Garbage: the GC log of one run shows ~1 GB/s allocated during `get-full` (~2 MB per get) and ~6.8 GB/s during
  `get-readKeys` (~1 MB per partial read, presumably the stores' decode and re-encode in `PartialRead`; not
  attributed). Young pauses were 1-13 ms, every 0.2-1.4 s.
- KVGetBenchmark's setup commits 1-3 transactions that abort (the first ones, competing with the bootstrap's own
  writes) and retries them.

### After Task 4 (one-pass merge)

Same session, back-to-back, base `1d31a5b5` vs the one-pass merge in `KeyValueObjectReader.restoreObject` (medians,
spread in parentheses). KVReadBenchmark full; `rep` get-full pinned with `taskset -c 0-3`.

| Row | before | after |
|---|---|---|
| Replication(3,2) small merge-resolve | 378.46 us (25.03) | 189.07 us (18.06) |
| Replication(3,2) small restore-total | 493.83 us (20.56) | 320.96 us (11.61) |
| RS(5,3,4) small merge-resolve | 511.38 us (19.04) | 269.75 us (40.20) |
| RS(5,3,4) small restore-total | 695.36 us (12.24) | 476.47 us (26.20) |
| RARS(5,3,4) small merge-resolve | 502.80 us (38.46) | 268.03 us (39.99) |
| RARS(5,3,4) small restore-total | 692.12 us (28.95) | 477.96 us (27.02) |
| Replication(3,2) large merge-resolve | 17.75 us (2.96) | 8.75 us (2.21) |
| rep get-full, pinned | 562.04 us (23.48) | 393.68 us (70.75) |

Kept: merge-resolve improves ~50% (spread well under the gain) and pinned get-full ~30%.

### After Task 5 (shared decode of identical replies, Replication fast path)

Same session, back-to-back, base `85ae9883` vs the change (medians, spread in parentheses). KVReadBenchmark full;
`rep` get-full pinned with `taskset -c 0-3`.

| Row | before | after |
|---|---|---|
| Replication(3,2) small restore-total | 294.43 us (9.92) | 56.79 us (3.50) |
| Replication(3,2) small reply-decode (one standalone decode per reply; no sharing in this stage) | 113.61 us (5.59) | 110.52 us (2.61) |
| Replication(3,2) large restore-total | 22.62 us (1.44) | 8.86 us (0.75) |
| RS(5,3,4) small restore-total | 434.12 us (17.78) | 437.53 us (22.17) |
| RARS(5,3,4) small restore-total | 443.15 us (20.80) | 433.98 us (10.94) |
| rep get-full, pinned | 378.93 us (130.81) | 176.00 us (40.34) |
| rep latency get-full, pinned, p50 | 364.31 us | 168.03 us |

The benchmark's `reply-decode` stage times a standalone decode of every reply it uses and so cannot show the
sharing; its `merge-resolve` is computed as restore-total minus reply-decode and goes negative for Replication
(-56 us), which only says restore-total now holds one decode (~55 us) instead of two plus the merge. Read
restore-total. RS and RARS do not change (their replies never repeat; the fast path is Replication-only).

Kept: Replication small restore-total improves 81% and pinned get-full 54%, both far above their spreads.

### After Task 6 (profile-driven decode trims)

Re-profile (rep, `taskset -c 0-3`, JFR `settings=profile`, `get-full` trials after warmup, 733 samples) on `468290e0`:
`StoreKeyValueObjectContent.apply` is 63% inclusive (the `Map` built entry by entry). Top self frames:
`BitmapIndexedMapNode.updated` 18.3%, `StoreKeyValueObjectContent.apply$$anonfun$1` 15.0%, `ChampBaseIterator.hasNext` 7.5%,
`copyAndInsertValue` 7.4%, `Statics.anyHash` 7.1%, `searchNextValueNode` 4.8%, `HashMap.updated` 4.8%,
`copyAndMigrateFromInlineToNode` 4.4%, `ArraysSupport.hashCode` 4.0% (`Key.hashCode` 4.0% first-frame), `BoxesRunTime.equals2`
0.4%. Candidates at >= 5%: the immutable-`Map` build and tuple (kept below), Key hashing (anyHash + ArraysSupport, ~11%;
tried below). `equals2` fell from 16.8% to 0.4% after Tasks 4-5 (the merge maps are gone): skipped, 0.4%. `HLCTimestamp` and
revision `UUID` construction do not show as frames of their own: skipped, under 5%.

Same session, back-to-back, KVReadBenchmark full; `rep` get-full pinned with `taskset -c 0-3` (medians, spread):

| Candidate | Row | before | after | outcome |
|---|---|---|---|---|
| HashMap builder, no per-entry tuple (`4eeeb696`) | Rep small reply-decode | 112.44 us (5.06) | 76.19 us (2.08) | kept (-32%) |
| | Rep small restore-total | 57.44 us (2.60) | 39.45 us (2.03) | |
| | RS small reply-decode | 159.61 us (7.21) | 110.09 us (14.33) | |
| | RS small restore-total | 438.79 us (10.95) | 347.65 us (4.49) | |
| | RARS small restore-total | 438.88 us (25.79) | 350.24 us (20.88) | |
| | rep get-full, pinned | 178.02 us (37.29) | 147.04 us (17.07) | -17%, within spread; kept on the stage rule |
| Cache `Key.hashCode` in a private field | Rep small reply-decode | 89.34 us (3.98) | 89.09 us (7.11) | dropped |
| | Rep small restore-total | 46.35 us (2.73) | 46.30 us (1.61) | |
| | rep get-full, pinned | 151.03 us (27.43) | 153.52 us (39.84) | |

The cache does not help because each decoded `Key` is a fresh object hashed once on insertion; there is no repeated
hashing of the same instance now that the merge maps are gone. Reverted, `Key` unchanged. Re-profile after the builder
(604 samples): the `HashMapBuilder` operations (`addOne`/`update`/`insertValue`/`migrateFromInlineToNodeInPlace`) are
~49% self and `Key` hashing 8.5%; what remains is the cost of building a CHAMP `Map` per reply, which only a different
`contents` type would remove (a public-API-adjacent change, not done here). The sized-builder item has no effect to
measure: `HashMapBuilder` has no size hint.

### Task 7: partial reads for get — pre-measurement

Before writing any code, KVGetBenchmark ran at `c2b04d32` (after Tasks 4-6), `taskset -c 0-3`, one session, rep then rs
then rars (medians of 7 trials, spread in parentheses; percentiles from 4,000 single ops):

| IDA | get-full | read-full | get-readKeys | get-full p10 / p50 / p90 / p99 | get-readKeys p10 / p50 / p90 / p99 |
|---|---|---|---|---|---|
| rep, pinned | 150.25 us (22.36) | 132.59 us (16.54) | 186.88 us (2.02) | 127 / 141 / 176 / 264 us | 169 / 179 / 215 / 291 us |
| rs, pinned | 494.05 us (115.95) | 482.16 us (20.64) | 250.64 us (3.13) | 390 / 430 / 619 / 676 us | 212 / 246 / 291 / 386 us |
| rars, pinned | 486.13 us (64.89) | 455.26 us (23.63) | 224.65 us (2.33) | 370 / 413 / 584 / 636 us | 194 / 218 / 267 / 340 us |
| rep, unpinned, run 1 | 514.99 us (76.48) | 477.93 us (67.68) | 141.23 us (5.10) | 128 / 608 / 813 / 1010 us | 123 / 133 / 172 / 260 us |
| rep, unpinned, run 2 | 512.63 us (288.89) | 450.73 us (192.58) | 138.99 us (3.01) | 135 / 654 / 811 / 1030 us | 123 / 135 / 177 / 527 us |

`get-readKeys` is `client.readKeys` of one key of a fixed tier-0 node: it leaves out the tree descent that a partial
`get` would still pay (`get-full` - `read-full`: ~15-40 us), so it is an upper bound on what Task 7 could gain.

Measured pinned for Replication alone, a partial `get` would be at best ~24% slower than today's `get-full` (187 vs
150 us). Tasks 4-6 cut the client's full-node restore so far that the stores' cost of a partial read (each decodes the
node and re-encodes the matching key in `server/store/PartialRead`, ~1 MB of garbage per read in the Task 2 GC log) now
exceeds what it saves there. The first reading dropped the task on that row alone; the controller reversed it, since the
end-to-end keep rule is met by the other rows:
- RS and RARS, pinned: the bound is about half of `get-full` (251 vs 494 us, 225 vs 486 us), far beyond the spreads.
  Their full restore still decodes and merges three distinct replies (Task 5's shared decode is Replication-only).
- Replication, unpinned (janusgraph's configuration): `get-readKeys` stays unimodal (~139 us, spread 3-5 us) while
  `get-full` keeps its bimodal latency (p10 ~130 us, p50 ~610-650 us), giving a bound of ~73% faster in both runs. Its
  fast mode matches the pinned one; the slow mode is the clock/placement effect described above, which the larger
  read appears to trigger and the partial read does not. Not investigated further.

### After Task 7 (TKVL get reads its tier-0 node with readKeys)

`TieredKeyValueList.get` / `TierEngine.get` read the tier-0 node (and any tier-0 right scan) with
`NodeEncoding.readForKey`, a `readKeys` of the key alone for KeyValue-object trees; root, upper-tier and restart reads
stay full, and partial nodes are never cached or handed to `getContainingNode*` or a write. Same session, back-to-back,
base `9b08985a` vs the change, KVGetBenchmark (medians of 7, spread in parentheses). `get-full` is the row that
changes (it is `tree.get`); `read-full` and `get-readKeys` call the client directly and serve as controls.

| Run | get-full before | get-full after | change | get-full p50 / p90 / p99 before | after |
|---|---|---|---|---|---|
| rep, pinned | 147.98 us (30.48) | 207.85 us (3.49) | +40% (regression) | 140 / 174 / 264 us | 202 / 238 / 313 us |
| rs, pinned | 497.90 us (67.46) | 270.48 us (3.43) | -46% | 425 / 594 / 656 us | 264 / 333 / 422 us |
| rars, pinned | 483.39 us (77.82) | 272.10 us (18.84) | -44% | 423 / 611 / 671 us | 262 / 323 / 415 us |
| rep, unpinned, run 1 | 518.76 us (94.32) | 153.02 us (4.17) | -71% | 626 / 771 / 938 us | 145 / 181 / 270 us |
| rep, unpinned, run 2 | 511.28 us (224.45) | 168.42 us (1.38) | -67% | 486 / 787 / 979 us | 162 / 199 / 303 us |

Controls (before -> after): `get-readKeys` rep pinned 184.87 -> 185.78 us, rs 239.23 -> 238.46 us, rars 241.60 ->
238.93 us, rep unpinned 157.15 / 156.77 -> 143.63 / 160.04 us; `read-full` within its spread on every row. After the
change `get-full` sits ~20-35 us above `get-readKeys`, the tree descent through the cached tier 1.

Kept: the end-to-end keep rule (>= 5% beyond spread) holds for rs and rars pinned and for rep unpinned (janusgraph's
configuration), with gains of 44-71%, far beyond every spread, and the unpinned bimodality of `get` is gone (p50
486-626 -> 145-162 us). Pinned Replication regresses by 60 us (+40%, beyond both spreads): there the client restores a
full node cheaply since Task 5 (one shared decode, ~40 us), while a partial read makes each store decode the whole
node and re-encode the one key (`PartialRead.reduce`), on 4 CPUs that the 3 store threads share with the client. That
setting is the least representative of the change: client and stores share 2 physical cores, so work moved to the
stores is not parallel and the 64 KiB replies saved cost little in-process. A cheaper store-side `PartialRead` (seek
the key without decoding the whole node) would recover it; not attempted here.

### Final numbers (Task 8)

Each cell is from the session named; sessions differ (this desktop drifts 10-20% between runs), so read the columns as
orders of magnitude, not exact ratios. Baseline = Findings above (`0e27ff07`, Task 1 session). Final restore-total = After
Task 6 session (`4eeeb696`, small shape, full-node restore); final get-full = After Task 7 session (`8ec81900`).

| Row | baseline | final | change |
|---|---|---|---|
| rep small restore-total | 499.00 us | 39.45 us | -92% |
| rs small restore-total | 687.73 us | 347.65 us | -49% |
| rars small restore-total | 695.05 us | 350.24 us | -50% |
| rep get-full, pinned (`taskset -c 0-3`) | 609.73 us | 207.85 us (147.04 us at Task 6, before the partial read) | -66% |
| rs get-full, pinned | 875.87 us | 270.48 us | -69% |
| rars get-full, pinned | 891.64 us | 272.10 us | -69% |
| rep get-full, unpinned (janusgraph's configuration) | 2.28 ms | 153.02 / 168.42 us (two runs) | -93% |

Confirmation (Part 5), `8ec81900`: full `sbt test` 4752 tests passed; amoebafs (427 tests) and amoeba-disk (592 tests)
pass against the freshly published jar. janusgraph `AspenFixedLengthKCVSTest` (30 tests, 2 skipped, 0 failures): 453.8 s
(7 min 45 s with Maven start-up) against ~22 minutes per store-level class in `janusgraph-aspen/FINDINGS.md`, about 2.9x
faster. The baseline was not re-run on the pre-change commit (it would take ~22 minutes more); the comparison is against
the recorded figure, and the machine is the same desktop as the other measurements.

### Part 4 condition (format-change proposal)

Task 9 writes a proposal only if reply-decode + merge-resolve + ida-restore are still >= 50% of get-full in any IDA. By
the stage table they would be: full-node restore-total is 39 us (rep, 19% of 208 us pinned), 348 us (rs) and 350 us
(rars) against get-full of 270 and 272 us (129%). But that comparison is invalid: after Task 7 `get` no longer restores
a full node. It restores a one-key `readKeys` reply, so the stages measured on 600-entry replies are not in its path.
What `get` costs now is bounded below by the `get-readKeys` control (rep 186 us, rs 239 us, rars 239 us pinned; 144-160 us
rep unpinned), and `get-full` is only ~20-35 us above it. That floor is store-side partial-read work
(`PartialRead.reduce` decodes the whole node and re-encodes one key), messaging and thread hand-offs, with a small
client decode of one entry; none of it is in the three stages. No measurement shows decode/merge/restore at >= 50% of
`get`, so the condition is judged not to hold and no format proposal is warranted. It is a judgment from the control
rows, not a measured stage share (the profile of the partial `get` that follows replaces it).

### Part 4 condition, restated with a profile of the partial get (Task 8 fix)

Scope. The condition above was evaluated for `get` only (the TKVL lookup, which is what janusgraph's `getSlice` pays).
Full-node reads remain on other paths (root and upper tiers, writes, restarts, range walks, `read` of a whole node) and
their cost is unchanged by Task 7: full-node restore-total is rep 39 us, rs 348 us, rars 350 us (After Task 6 session),
so for RS/RARS a full-node read is still dominated by reply-decode + merge-resolve + ida-restore. Not evaluating those
paths is a scoping choice (the plan's goal is the lookup), not a finding that they are cheap.

Profile. KVGetBenchmark rep at HEAD `1a95172f` (code of `8ec81900`), `taskset -c 0-3`, JFR `settings=profile`, the
`get-full` phase only (10 s, 1,464 `jdk.ExecutionSample`s, aggregated with the scratch `jfrtop.py`). That run's medians:
get-full 224.96 us, get-readKeys 200.50 us (session drift versus the 207.85 us above). Samples by thread: 91.9% store
threads (`aspen-store`), 8.0% client ExecutionContext threads, 0.1% heartbeat. Inclusive: `PartialRead.reduce`/`filter`
73.6%, of which `KVObjectState.decode` 61.9% (the whole node decoded into a `Map`: top self frames
`BitmapIndexedMapNode.updated` 17.3%, `Statics.anyHash` 7.6%, `copyAndInsertValue` 6.2%, `ArraysSupport.hashCode` 4.6%),
the filter itself (`BitmapIndexedMapNode.filterImpl` 10.9%) and `getContent` 9.0%; `ObjectState.lockedKeys` /
`lockedWriteTransactions` 9.4% (computed over the whole node's keys on a read). Client-side reply decode, merge and
restore of the one-key reply are in the 8%; `KVObjectState.encode` is 0.2-0.3%. Hand-offs and messaging cost CPU samples
only where they run on a thread, and do not stand out (`AbstractQueuedSynchronizer` 0.7%); time spent waiting between
threads is not sampled, so latency outside CPU (the part of get-full not on a CPU) is not attributed by this profile.

Verdict. The literal condition (client-side reply-decode + merge-resolve + ida-restore >= 50% of get-full) does not hold:
those are ~8% of samples. But the profile contradicts the earlier attribution: the get floor is not mostly messaging, it
is the store-side full decode of the 64 KiB node (62%) to return one key. That is now the dominant remaining cost of
`get`, and the natural next step. Part of it needs no format change: decode-and-filter in one pass over the bytes
without building the node's `Map`, and computing locked keys only for the requested keys. Seeking to a key without
scanning the node would need an offset-indexed node encoding, which is a format change and overlaps Part 4's candidates
(sorted offset-indexed encoding). Recommended: try the format-free one-pass filter first; write the format-change
proposal (Task 9) only if a one-pass scan remains dominant after that. Not measured: how much of get-full the one-pass
filter would remove. (Concurrent throughput, measured later, shows the cost of this store-side work for Replication: see
"Concurrent throughput (final review)" below.)

Commands: `taskset -c 0-3 sbt 'set Test / run / fork := true' 'set Test / run / javaOptions ++= Seq("-XX:StartFlightRecording=filename=<scratchpad>/final.jfr,settings=profile")' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark rep'`,
then `jfrtop.py final.jfr <get-full phase start> <read-full phase start>`.

### Concurrent throughput (final review)

Why. Task 7's single-caller latency win hid a cost shift: each store's `PartialRead.reduce` decodes, filters and
re-encodes the whole 64 KiB node, so a Replication(3,2) `get` now does about 3 full node decodes on the shared stores
(one per replying store), where before Task 7 the client did one shared decode (Task 5). Store CPU per get rose; the
Task 8 JFR (91.9% of samples on store threads) shows it. Only single-caller latency had been measured.

Method. `KVGetBenchmark <ida> conc`: N caller threads (4 and 8) issue `tree.get` on random keys; 3 s warmup, then 7 trials of
2 s each, gets/s, median and spread (max-min). Measured back-to-back in one session at `9b08985a` (pre-Task-7, the new
benchmark file copied into a git worktree, force-removed afterwards) and at HEAD. Pinned = `taskset -c 0-3`.

| IDA | CPUs | callers | pre-Task-7 gets/s (spread) | HEAD gets/s (spread) | change |
|---|---|---|---|---|---|
| rep  | pinned   | 4 | 9109 (1085) | 5649 (85)  | -38% |
| rep  | pinned   | 8 | 9744 (341)  | 6159 (179) | -37% |
| rep  | unpinned | 4 | 10557 (748) | 8202 (254) | -22% |
| rep  | unpinned | 8 | 10487 (1191)| 8477 (429) | -19% |
| rs   | pinned   | 4 | 2751 (364)  | 3916 (134) | +42% |
| rs   | pinned   | 8 | 2821 (116)  | 3973 (123) | +41% |
| rs   | unpinned | 4 | 4237 (227)  | 5093 (111) | +20% |
| rs   | unpinned | 8 | 4315 (226)  | 5047 (471) | +17% |
| rars | pinned   | 4 | 2738 (217)  | 3989 (67)  | +46% |
| rars | pinned   | 8 | 2809 (363)  | 4033 (74)  | +44% |
| rars | unpinned | 4 | 4123 (541)  | 4991 (167) | +21% |
| rars | unpinned | 8 | 4216 (132)  | 4939 (141) | +17% |

All differences exceed the trial spreads. Reading: concurrent Replication throughput fell 19-38% with Task 7 (and
saturates at 4 callers: 8 callers add under 10%), while ReedSolomon and RandomAccessReedSolomon throughput rose 17-46%
(for them the full-node client restore was the larger cost. Before Task 7 a store did no node decode for a get: it
returned its stored slice. Task 7 added a whole-node decode per replying store, which for RS/RARS cost less than the
three-reply client restore it removed).
So Task 7 trades Replication throughput for Replication single-caller latency (pinned rep single-caller also regressed,
147.98 -> 207.85 us, consistent with this). Pinned Replication is CPU-bound and so representative of throughput-limited
deployments; the stores' whole-node decode is the cost to remove (see Todo.txt: a one-pass decode-and-filter). Whether to
gate Task 7 for Replication is left to the controller; it was not changed here. Raw trials are in the final-fix report.

Command: `[taskset -c 0-3] sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark <rep|rs|rars> conc'`.

### Option 1: one-pass store filter

Change (`2ccf1e39`). `server/store/PartialRead` reduces a KeyValue node for KeySet and KeyRange reads in one pass over
its encoded bytes instead of decoding it into a `KVObjectState`, filtering the `Map` and re-encoding: the header (mask,
min, max, left, right) is copied verbatim, each entry's key is matched in place (KeySet: by length, then
`ByteBuffer.mismatch` against up to 8 distinct keys, or a hash set beyond that; KeyRange: the ordering's `compare`, as
before), and the matching entries' stored bytes follow in stored order, in one allocation. No format change; the reply
decodes to the old one. Entries keep their stored order rather than the old re-encode's `Map` order, so stores with
identical stored bytes still return identical bytes and the client's shared decode (Task 5) still applies. Malformed
nodes fail with `KVObjectState.decode`'s exceptions.

Method. KVGetBenchmark, one session, back-to-back per configuration: before = `51929fd5` (a force-removed git worktree),
after = the change. Medians of 7 trials, spread (max-min) in parentheses.

Single caller, `get-full` (the TKVL `get`), with the `get-readKeys` control:

| Run | get-full before | get-full after | change | p10 / p50 / p90 / p99 before | after | get-readKeys before -> after |
|---|---|---|---|---|---|---|
| rep, pinned | 214.15 us (2.93) | 107.40 us (1.51) | -50% | 195 / 212 / 255 / 340 us | 83 / 95 / 161 / 282 us | 199.85 -> 100.24 us |
| rs, pinned | 276.42 us (11.10) | 126.36 us (1.10) | -54% | 231 / 263 / 329 / 426 us | 94 / 121 / 177 / 256 us | 246.02 -> 114.49 us |
| rars, pinned | 282.54 us (9.55) | 129.58 us (5.04) | -54% | 233 / 266 / 333 / 423 us | 95 / 122 / 179 / 276 us | 245.79 -> 115.49 us |
| rep, unpinned | 154.79 us (11.15) | 227.13 us (53.92) | +47% | 135 / 148 / 187 / 277 us | 84 / 265 / 462 / 684 us | 145.41 -> 254.86 us |
| rep, unpinned, repeat 1 | 155.98 us (1.88) | 226.77 us (86.48) | +45% | 139 / 156 / 200 / 307 us | 95 / 232 / 458 / 748 us | 146.05 -> 238.84 us |
| rep, unpinned, repeat 2 | 156.16 us (5.34) | 188.14 us (99.44) | +20% | 134 / 147 / 184 / 272 us | 73 / 124 / 309 / 526 us | 143.43 -> 234.99 us |
| rs, unpinned | 179.01 us (11.50) | 108.06 us (30.23) | -40% | 153 / 169 / 212 / 277 us | 70 / 87 / 185 / 505 us | 156.35 -> 106.77 us |
| rars, unpinned | 181.64 us (4.05) | 119.62 us (22.69) | -34% | 156 / 171 / 202 / 257 us | 70 / 84 / 156 / 246 us | 156.63 -> 115.53 us |

Concurrent gets/s (`conc`), 4 and 8 callers:

| IDA | CPUs | callers | pre-Task-7 (other session, above) | before | after | change (before -> after) |
|---|---|---|---|---|---|---|
| rep  | pinned   | 4 | 9109  | 5678 (99)   | 11644 (246) | +105% |
| rep  | pinned   | 8 | 9744  | 6182 (271)  | 12602 (362) | +104% |
| rep  | unpinned | 4 | 10557 | 10045 (76)  | 12063 (793) | +20% |
| rep  | unpinned | 8 | 10487 | 9960 (90)   | 11789 (899) | +18% |
| rs   | pinned   | 4 | 2751  | 3983 (38)   | 9845 (304)  | +147% |
| rs   | pinned   | 8 | 2821  | 4024 (134)  | 10874 (221) | +170% |
| rs   | unpinned | 4 | 4237  | 5802 (94)   | 11739 (645) | +102% |
| rs   | unpinned | 8 | 4315  | 5824 (42)   | 11907 (502) | +104% |
| rars | pinned   | 4 | 2738  | 3700 (383)  | 9982 (97)   | +170% |
| rars | pinned   | 8 | 2809  | 4006 (145)  | 10821 (234) | +170% |
| rars | unpinned | 4 | 4123  | 5656 (112)  | 11880 (832) | +110% |
| rars | unpinned | 8 | 4216  | 5597 (132)  | 11735 (523) | +110% |

Reading.
- Every pinned row and every concurrent row improves far beyond its spread (single caller -50 to -54%, throughput
  +18 to +170%), so the keep rule holds. Pinned single-caller Replication `get` (107 us) is now below its pre-Task-7
  148 us, and RS/RARS (126-130 us) are close to it.
- Replication throughput is recovered and exceeded: pinned 11644 / 12602 gets/s against 9109 / 9744 before Task 7
  (+28% / +29%), unpinned 12063 / 11789 against 10557 / 10487 (+14% / +12%). The pre-Task-7 figures are from another
  session (this desktop drifts 10-20% between sessions), but the pinned gap is beyond that drift; the unpinned one is
  at its edge, so "recovered, probably exceeded" is what it shows there.
- Unpinned single-caller Replication regresses in the median (155 -> 188-227 us over three before/after pairs, spreads
  54-99 us after against 2-11 before). It is the bimodal clock/placement effect of the baseline Findings, now on the
  other side: the fast mode is much faster (p10 135 -> 73-95 us, min 114-122 -> 56-59 us), but a large share of gets
  fall in a slow mode (p90 187-200 -> 309-462 us). The same appears in the `get-readKeys` control (145 -> 235-255 us),
  whose only changed work is the same, cheaper, store filter: consistent with the clock effect rather than added work. With less
  work per get the threads idle more between hand-offs on many lightly loaded, clocked-down cores (governor
  `powersave`). Concurrent load (any caller count) and pinning remove it. Not investigated further; this is the one
  configuration (janusgraph's single-threaded in-process tests) where the median got worse. RS/RARS unpinned improved
  in the median, though their slow tail grew too (rs p99 277 -> 505 us).

Profile after the change (rep get-full pinned, JFR `settings=profile`, get-full phase, 357 samples in 10 s against 1,464
at Task 8; that run's get-full 118.90 us): store threads 70.3%, client threads 28.6%. `PartialRead.filter` is 9.8%
inclusive (was 73.6%; `PartialRead.skip` 6.2% of it). The store floor is now `ObjectState.lockedKeys` (34.7%) and
`lockedWriteTransactions` (22.4%), which a read computes over every key of the node (`Frontend.readForNetwork` builds
`ReadResponse.CurrentState`); computing them only for the keys a partial read returns is the next format-free step. The
one-pass scan is not dominant, so this does not by itself call for the offset-indexed format proposal.

Commands: `[taskset -c 0-3] sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark <rep|rs|rars> [conc]'`.

### Store lock listing

Change (`3ce295f0`). A present key's exclusive lock moved from its `server/store/ValueState` entry into
`KVObjectState.keyLocks`, beside `absentKeyLocks`, so `ObjectState.lockedKeys` and `lockedWriteTransactions`, which
every read computes for its reply, cost the locks held rather than a walk of every entry of the node. Semantics are
unchanged: `keyLocks` holds only present keys (taking a Key slot of an absent key takes nothing, an applied Delete
drops the key's lock with its entry, an Insert keeps it), and `KeyLocksSuite` checks a per-step lock-state digest of
300 random lock/unlock/apply sequences against the one computed before the change.

Method. KVGetBenchmark, one session, back-to-back: before = `ba6a584b` (a force-removed git worktree), after = the
change. Medians of 7 trials, spread (max-min) in parentheses. Pinned = `taskset -c 0-3`; "P-cores" = `taskset -c 0-15`
(the 8 hyperthreaded performance cores of this i9-12900K; CPUs 16-23 are efficiency cores); unpinned = all 24 CPUs.

Single caller, `get-full`:

| Run | before | after | change | p10 / p50 / p90 before | after |
|---|---|---|---|---|---|
| rep, pinned | 112.92 us (8.87) | 95.95 us (3.40) | -15% | 87 / 100 / 180 us | 62 / 75 / 167 us |
| rs, pinned | 131.19 us (5.41) | 103.80 us (12.08) | -21% | 93 / 119 / 178 us | 71 / 90 / 173 us |
| rars, pinned | 130.43 us (8.60) | 103.88 us (9.92) | -20% | 99 / 128 / 190 us | 71 / 89 / 171 us |
| rep, P-cores | 98.29 us (9.12) | 105.76 us (43.81) | +8% | 78 / 106 / 173 us | 62 / 131 / 240 us |
| rs, P-cores | 84.79 us (0.68) | 96.52 us (8.45) | +14% | 67 / 78 / 127 us | 64 / 82 / 159 us |
| rars, P-cores | 86.19 us (4.01) | 99.55 us (13.99) | +16% | 69 / 79 / 128 us | 70 / 92 / 163 us |
| rep, unpinned (3 pairs) | 152.92 / 245.72 / 151.04 us | 242.56 / 250.84 / 194.26 us | bimodal | | |
| rs, unpinned (3 pairs) | 124.16 / 110.68 / 114.10 us | 223.05 / 178.88 / 192.99 us | bimodal | | |
| rars, unpinned (3 pairs) | 107.88 / 124.05 / 116.21 us | 221.82 / 255.99 / 222.09 us | bimodal | | |

Concurrent gets/s, 4 / 8 callers:

| IDA | CPUs | before | after | change |
|---|---|---|---|---|
| rep | pinned | 11862 (344) / 11860 (2399) | 13164 (515) / 14246 (1158) | +11% / +20% |
| rs | pinned | 9915 (141) / 10717 (688) | 12129 (329) / 12499 (994) | +22% / +17% |
| rars | pinned | 9916 (183) / 10797 (235) | 11631 (934) / 13206 (946) | +17% / +22% |
| rep | P-cores | 15605 (552) / 16599 (1145) | 15465 (666) / 17390 (1846) | -1% / +5% |
| rs | P-cores | 15420 (762) / 16197 (797) | 15678 (546) / 17690 (1266) | +2% / +9% |
| rars | P-cores | 15134 (937) / 16024 (1142) | 15515 (728) / 17503 (1888) | +3% / +9% |
| rep | unpinned, 4 pairs | 11803 / 11717 / 11690 / 11408 ; 11819 / 12144 / 11651 / 11724 | 10379 / 8080 / 8517 / 8833 ; 6295 / 6119 / 7629 / 9374 | -11..-31% ; -20..-50% |
| rs | unpinned, 4 pairs | 11705 / 11639 / 11544 / 11460 ; 11750 / 11811 / 11822 / 11788 | 10256 / 10316 / 10115 / 10015 ; 9536 / 9658 / 9444 / 9855 | -12..-13% ; -16..-20% |
| rars | unpinned, 4 pairs | 11368 / 11525 / 11866 / 11625 ; 11602 / 11628 / 11791 / 11790 | 10518 / 10369 / 10162 / 10178 ; 10269 / 9834 / 10078 / 9766 | -7..-14% ; -11..-17% |

Reading.
- Pinned, where the keep rule is measured, every row improves beyond its spread: single-caller `get` -15 to -21%,
  throughput +11 to +22%. Pinned single-caller Replication `get` is now 96 us (Option 1: 107-113 us).
- Unpinned on all 24 CPUs, throughput falls, reproducibly over four alternating before/after pairs (rep 8 callers
  from ~11.8k to 6.1-9.4k gets/s). Restricted to the 16 performance-core CPUs, the same runs are much faster on both
  sides (15-17.7k) and the change is neutral to +9%. The change only removes work from store threads, so this is
  consistent with the scheduler placing the now lighter store threads on efficiency cores (and with the powersave
  clock effect of the earlier Findings), not with added work. Not investigated further: it is a property of this
  hybrid desktop's scheduling, but it is what an unpinned deployment on such a CPU would see.
- Single-caller medians off the 4 pinned CPUs are bimodal on both sides (spreads up to 128 us): the fast mode is
  faster after (min 60 -> 44-48 us, p10 lower), the slow mode is larger. Same clock/placement effect as Option 1.

Profile after the change (rep get-full pinned, JFR `settings=profile`, get-full phase; that run's get-full 109.14 us):
182 samples in 10 s (Option 1: 357). Store threads 40.1% (was 70.3%), client threads 58.2%. `lockedKeys` and
`lockedWriteTransactions` are ~3% together (were 34.7% + 22.4%). The store's read is now mostly
`PartialRead.filter` (31.9% of all samples, ~80% of store samples: `keySetMatcher` 18.1%, `skip` 7.7%, varints 5%);
the rest of a get is the client (read driver setup, reply delivery, TierEngine descent) and thread hand-offs.

Commands: as above, plus `taskset -c 0-15` for the P-core rows.

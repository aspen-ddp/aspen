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
captured replies.

| IDA | shape | reply-decode | merge-resolve (computed) | ida-restore | restore-total | node-build | codec (1 reply) |
|---|---|---|---|---|---|---|---|
| Replication(3,2) | small | 137.47 us ±168.94 | 432.42 us ±755.06 | 1.94 us ±0.42 | 571.83 us ±585.71 | 5 ns | 29.11 us ±3.23 (65,646 B) |
| Replication(3,2) | large | 17.96 us ±1.78 | 20.51 us ±4.91 | 131 ns ±5 | 38.60 us ±3.13 | 6 ns | 28.61 us ±3.52 (65,754 B) |
| RS(5,3,4) | small | 191.61 us ±31.26 | 568.15 us ±70.56 | 20.65 us ±0.91 | 780.41 us ±38.40 | 6 ns | 19.60 us ±1.95 (44,846 B) |
| RS(5,3,4) | large | 16.68 us ±2.67 | 25.91 us ±6.29 | 6.68 us ±1.09 | 49.27 us ±2.53 | 6 ns | 9.92 us ±0.58 (23,796 B) |
| RARS(5,3,4) | small | 192.52 us ±14.74 | 558.84 us ±46.37 | 23.51 us ±0.79 | 774.87 us ±30.84 | 6 ns | 20.49 us ±0.97 (46,446 B) |
| RARS(5,3,4) | large | 17.25 us ±2.67 | 28.14 us ±8.13 | 11.25 us ±0.53 | 56.64 us ±4.93 | 6 ns | 9.93 us ±0.33 (23,922 B) |

(± is the spread.) Two reruns agree on the stable rows. The Replication/small row is the first stage the JVM runs and
its reply-decode spread is about its median in all three runs (137 / 134 / 163 us medians; the reruns gave
restore-total 558 us ±270 and, pinned to CPUs 2-3, 599 us ±34). Use it with that caveat. Cost scales with the entry
count, not the bytes: the small node (~600 entries) costs 12-16x the large one (~60 entries).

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
one core busy and are not affected. The janusgraph figure is most likely inflated the same way.

**Unattributed gap** (`get-full` - `restore-total` - `codec`, small shape; codec is one reply's):

| IDA | as specified | `taskset -c 0-3` |
|---|---|---|
| rep | 2.28 ms - 571.83 - 29.11 us = 1.68 ms | 609.73 - 571.83 - 29.11 = 8.8 us |
| rs | 2.57 ms - 780.41 - 19.60 us = 1.77 ms | 875.87 - 780.41 - 19.60 = 75.9 us |
| rars | 3.47 ms - 774.87 - 20.49 us = 2.67 ms | 891.64 - 774.87 - 20.49 = 96.3 us |

Pinned, the end-to-end get is the client's restore plus well under 0.1 ms: store-side reads and reply encoding run on
store threads alongside the client's decoding, and the tree descent (cached upper tier) adds ~35-65 us
(`get-full` - `read-full`). Unpinned, the gap is the clock/placement effect above.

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

Under Replication it is nil: `restoreArray` returns the first copy, 1.94 us of a 572 us restore (0.3%), and none of
janusgraph's time. Under RS/RARS it is secondary. With the threshold's replies being the data slices (stores 0-2, as
KVReadBenchmark feeds them), `ida-restore` is 20.65 us of 780 us (2.6%) for RS and 23.51 of 775 us (3.0%) for RARS on
small entries, 13.6% (RS) and 19.9% (RARS) on large ones. But a get restores from the first replies to arrive, which
often include a parity slice, and then every value pays a decode-matrix inversion (`ReedSolomon.recoverDataShards` ->
`decodeMissing`, `Matrix.gaussianElimination`): a probe of `restoreArray` over one node's values measured 135-152 us
(RS) and 131-146 us (RARS) per small node with any of stores 3-4 among the three, against 14-18 us with stores 0-2;
43-53 us against 5-11 us per large node. That would be ~17-19% of restore-total (small) and up to about half (large)
in the worst case. The end-to-end JFR for `rs` puts 7.8% of samples in `ReedSolomon.restoreArray` (6.9% in
`recoverDataShards`). The RS/RARS end-to-end premium over Replication (pinned: +266 us / +282 us) is mostly the third
reply to decode and merge (restore-total +203-209 us), not the Reed-Solomon arithmetic.

### Caveats

- Unpinned `get-full` / `read-full` carry spreads of 16-54% of the median (clock scaling, above), too wide to show a 5%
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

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

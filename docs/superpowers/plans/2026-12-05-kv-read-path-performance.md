# KeyValue Read Path Performance Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure where a KeyValue object read spends its time, then cut that time with changes that keep the stored and wire formats unchanged.

**Architecture:** A `runMain` benchmark (test scope, never part of `sbt test`) times each stage of a read on captured reply bytes, plus end-to-end `TieredKeyValueList.get` on a threaded `TestNetwork`. A differential test suite freezes today's `KeyValueObjectReader.restoreObject` as an oracle before the reader is changed. Fixes land one per commit with before/after numbers: one-pass merge, shared decode of identical replies with a Replication fast path, profile-driven decode trims, and partial (`readKeys`) reads for TKVL lookups.

**Tech Stack:** Scala 3, sbt, ScalaTest, JFR (`/usr/bin/jfr`, JDK 25).

**Spec:** `docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md`

## Global Constraints

- No timing code, counters or logging added to production read paths.
- `KeyValueObjectReader.resolve` outcomes stay exactly as today: blind writes, deleted vs not-yet-restorable keys, locked-write checks.
- No benchmark runs in `sbt test`. Benchmarks are `object`s with `main`, run like `IDABenchmark`: `sbt 'set Test / run / fork := true' 'Test/runMain <fqcn>'`. JFR and heap flags are passed with `set Test / run / javaOptions ++= Seq(...)` on the command line. No `build.sbt` change.
- Keep rule: a candidate fix is committed only if it improves the stage it targets by >= 20%, or end-to-end `get` by >= 5%, in both cases by more than the trial spread (max - min of the 7 trials). Record before/after numbers and spread in the commit message and in the spec's Findings section.
- `client.internal.read` classes (`KeyValueObjectStoreState`, `KeyValueObjectReader`, `BaseObjectReader`) may change shape. The public `ObjectState` / `KeyValueObjectState` API stays as it is.
- Format changes (stored or wire) are out of scope on main. A proposal only, per Task 9.
- Commit directly on main. Full `sbt test` runs use a 100 s hang timeout under normal load.
- Each commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A corrupt reply (`ObjectEncodingError`) must still turn into `CorruptedObject` for that store at the moment the reply arrives. That's why Task 5 keeps decoding eager. Pinned by a test in Task 5.
2. Under Replication, a store lagging on one key's revision (a blind write it has not applied) must not take the identical-replies fast path, and the key's outcome must match the oracle. Pinned in the Task 3 generator and a Task 5 test.
3. A reply with no object data (`objectData = None`) next to replies with data must behave as today. Pinned in the Task 3 generator.
4. A partial `get` for a key the node does not hold, a key equal to the node's minimum, the node's last key, and a key above the last node's maximum must return what a full-read `get` returns. Pinned in Task 7.
5. A partial `get` racing a split, where the key moves to a new right node, must still find the key via the kept `maximum` / right link. Pinned in Task 7 using the `StaleOnceRootManager` pattern from `TKVLSuite`.

---

### Task 1: Stage benchmark on captured replies

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/aspen/bench/KVReadBenchmark.scala`

**Interfaces:**
- Produces: `object KVReadBenchmark` with `main(args: Array[String])`. Args: optional `quick`, which runs 1 warmup + 3 trials of 20 ms for smoke checks. Prints one table row per (IDA, shape, stage) as `ns/op` plus the trial spread.
- Produces, for later tasks' before/after runs: stage names `reply-decode`, `merge-resolve`, `ida-restore`, `restore-total` (createObjectState for each reply + receiveReadResponse until a result), `node-build`, `codec`.

- [ ] **Step 1: Write the benchmark**

Reuse `IDABenchmark.time` / `fmt`. Copy them, since `IDABenchmark` is an `object` in another package; either import or copy is fine. Fixtures:
- IDAs: `Replication(3, 2)`, `ReedSolomon(5, 3, 4)`, `RandomAccessReedSolomon(5, 3, 4)`.
- Shapes: `small` = entries of 16-byte keys and 40-byte values until the encoded node reaches 64 KiB (about 800 entries); `large` = 16-byte keys and 1,000-byte values until 64 KiB (about 60 entries). Random bytes with a fixed seed.
- Per-store reply bytes come from `server.store.KVObjectState.encodeIDA(ida, min, max, left, right, contents)` (see `Bootstrap.scala:126`), or `encode` for Replication. Every entry has the same revision and timestamp across stores (the common case).
- Stages, each driving existing code on the captured bytes:
  - `reply-decode`: `new KeyValueObjectStoreState(...)` per reply.
  - `restore-total`: a fresh `KeyValueObjectReader` fed `ReadResponse`s built as `KeyValueObjectReaderSuite.TestReader.ok` builds them, until it returns a result.
  - `ida-restore`: `ida.restoreArray` over each key's slices alone.
  - `merge-resolve`: `restore-total` minus the decode and IDA stages, computed rather than measured separately (state this in the output).
  - `node-build`: `KeyValueListNode(reader, ptr, ByteArrayKeyOrdering, kvos)`. Use any `ObjectReader` stub; it is not called.
  - `codec`: `Codec` encode and decode of one `ReadResponse` carrying the reply.
- If `KeyValueObjectReader` or `KeyValueListNode.apply` is not reachable from package `bench`, add `private[aspen]` only where necessary, never wider.

- [ ] **Step 2: Smoke run**

Run: `sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVReadBenchmark quick'`
Expected: a table with all 3 IDAs × 2 shapes × 6 stages, no exception.

- [ ] **Step 3: Confirm `sbt test` does not run it**

Run: `sbt 'testOnly *KVReadBenchmark*'`
Expected: "No tests to run" (it is not a suite).

- [ ] **Step 4: Commit**

```bash
git add src/test/scala/io/github/aspen_ddp/aspen/bench/KVReadBenchmark.scala
git commit -m "KVReadBenchmark: per-stage timing of KeyValue reads on captured replies"
```

### Task 2: End-to-end benchmark, JFR profile, findings

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/aspen/bench/KVGetBenchmark.scala`
- Modify: `docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md` (append `## Findings`)

**Interfaces:**
- Consumes: `IDABenchmark`-style `time`.
- Produces: `object KVGetBenchmark` with `main(args)`. Args: IDA name (`rep` | `rs` | `rars`) and optional `quick`. Prints ns/op for `get-full` and `get-readKeys`.

- [ ] **Step 1: Write the benchmark**

- Network: `new TestNetwork(ec, ida = <ida>, threading = _ => new StoreThreadPool(maxThreads = 3), hostOptions = TestNetwork.HostOptions(clientStatusCache = true))`, the configuration janusgraph's `InProcessAspenProvider` uses. A daemon thread calls `net.heartbeat()` every second. `ec` is a fixed thread pool, as janusgraph's is.
- Tree: allocate a KV object and `KVObjectRootManager.createNewTree(...)` as `TKVLSuite` "Create new tree" does, with `new SinglePoolNodeAllocator(client, Radicle.poolId, 64 * 1024)`. Then `tree.set` about 2,400 `small`-shape entries, sequentially and awaited. Assert at setup that the root's tier is >= 1, so lookups descend to tier 0 as janusgraph's do.
- `get-full`: `Await.result(tree.get(randomExistingKey), 10.seconds)` from the main thread.
- `get-readKeys`: find the key's tier-0 node once with `tree.getContainingNode(key)`, then time `client.readKeys(nodePointer, List(key))` on it. This sizes Task 7 before it is built.

- [ ] **Step 2: Run all three IDAs**

Run: `sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark rep'` (then `rs`, `rars`)
Expected: `get-full` for `rep` lands within an order of magnitude of FINDINGS' ~4.8 ms (957 ms / 200). Then rerun Task 1 in full (no `quick`).

- [ ] **Step 3: JFR profile**

Run: `sbt 'set Test / run / fork := true' 'set Test / run / javaOptions ++= Seq("-XX:StartFlightRecording=filename=/tmp/claude-1000/s/924728334223/scratchpad/kvget.jfr,settings=profile")' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark rep'`
Then summarise the top frames with `jfr print --events jdk.ExecutionSample` (aggregate by top frame with a short script in the scratchpad).
Expected: a ranked list of hot methods.

- [ ] **Step 4: Write Findings**

Append `## Findings (baseline, <commit>)` to the spec with:
- Task 1's table.
- Task 2's `get-full` / `get-readKeys` per IDA.
- JFR top 15 frames with sample %.
- The unattributed gap: `get-full` minus `restore-total` minus `codec`.
- One paragraph answering how big a factor erasure decoding is: `ida-restore` share under `rs` / `rars`, and nil under Replication.

- [ ] **Step 5: Commit**

```bash
git add src/test/scala/io/github/aspen_ddp/aspen/bench/KVGetBenchmark.scala docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md
git commit -m "KVGetBenchmark and baseline findings for the KeyValue read path"
```

### Task 3: Oracle suite for the KV reader

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueRestoreOracle.scala`
- Create: `src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueRestoreEquivalenceSuite.scala`

**Interfaces:**
- Produces: `object KeyValueRestoreOracle` with `def restore(reader inputs...)`. It is a verbatim copy of today's `restoreObject` + `resolve` logic (commit it before Task 4 touches the reader), taking `(ida, threshold, width, matching: List[KeyValueObjectStoreState], all: List[KeyValueObjectStoreState])` and returning `Either[String, (min, max, left, right, Map[Key, ValueState])]`, where `Left` means `NotRestorable`.

- [ ] **Step 1: Write the suite**

Randomised with a fixed seed list (e.g. 500 seeds), `AnyFunSuite`, one `test` per scenario class, each looping its seeds:
- IDAs `Replication(3,2)`, `Replication(5,3)`, `ReedSolomon(5,3,4)`.
- Per case: a base node of 0-20 keys. Each store's copy is derived by optional perturbations: drop a key (not applied yet), an older revision of a key (lagging blind write), an extra key (applied insert), `objectData = None`, plus a locked-write transaction id for one revision. Replies arrive in a random order and include 1..width of them.
- Feed the replies to `KeyValueObjectReaderSuite.TestReader` (`ok` / `okLocked`) and compare each `receiveReadResponse` result against the oracle run on the same states: same restorable/not-restorable decision and same min, max, left, right, contents (bytes, revision, timestamp).
- Explicit tests for Review Focus 2 and 3: a key lagging on one Replication store, and a `None`-data reply among data replies.

- [ ] **Step 2: Run it against today's code**

Run: `sbt 'testOnly *KeyValueRestoreEquivalenceSuite'`
Expected: PASS. The oracle is today's code, so any failure is a harness bug; fix the harness.

- [ ] **Step 3: Commit**

```bash
git add src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueRestore*.scala
git commit -m "KeyValueRestoreEquivalenceSuite: freeze today's KV restore as an oracle"
```

### Task 4: One-pass merge in `restoreObject`

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueObjectReader.scala:31-140`

**Interfaces:**
- Consumes: Task 3's suite as the regression gate.
- Produces: unchanged `restoreObject` signature.

- [ ] **Step 1: Replace the three immutable-map passes**

Use one `java.util.HashMap[Key, Array[Segment]]` (or a `mutable.HashMap`) sized from the first state's entry count. Each key collects one slot per store index. Resolve each key once: count by revision with a small linear scan over at most `width` segments, not `groupBy`. Build `contents` with `Map.newBuilder`, or a `HashMap` builder sized up front. `resolve`'s decision order and the `NotRestorable` messages stay as they are.

- [ ] **Step 2: Run the oracle and reader suites**

Run: `sbt 'testOnly *KeyValueRestoreEquivalenceSuite *KeyValueObjectReaderSuite *BaseReadDriverSuite'`
Expected: PASS

- [ ] **Step 3: Measure**

Run Task 1 (full) for `merge-resolve` / `restore-total`, and Task 2 `rep`. Apply the keep rule. If it fails the rule, `git checkout` the file and record "dropped: <numbers>" in Findings.

- [ ] **Step 4: Commit with numbers**

```bash
git add src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueObjectReader.scala
git commit -m "KV restore merges store replies in one pass (<stage> X -> Y ns/op)"
```

### Task 5: Shared decode of identical replies and the Replication fast path

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/StoreState.scala` (`KeyValueObjectStoreState`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueObjectReader.scala`
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueObjectReaderSuite.scala`

**Interfaces:**
- Produces: `KeyValueObjectStoreState` gains a constructor parameter `shared: Option[KeyValueObjectStoreState]`. When given, `kvoss` is that state's `kvoss` (same instance) and no decode happens. It also exposes `val rawData: Option[DataBuffer]`.

Decision: decoding stays eager in `createObjectState`, not lazy as the spec first suggested, so a corrupt reply still fails at arrival (Review Focus 1). Duplicate replies skip decoding instead.

- [ ] **Step 1: Write the failing tests** in `KeyValueObjectReaderSuite`

```scala
test("identical Replication replies decode once and restore the same contents") {
  // 3 stores, same bytes; after the 2nd reply, states(1).kvoss eq states(0).kvoss
  // and the restored contents equal the oracle's
}
test("a corrupt reply after an identical pair is still CorruptedObject for that store") {
  // replies 0 and 1 identical, reply 2 truncated bytes -> responses(store 2) == Left(CorruptedObject)
}
test("a Replication store lagging on one key does not take the fast path") {
  // store 2 holds key k at r0, stores 0,1 at r1 -> k restores at r1, same as oracle
}
```

Assertions: `eq` on `kvoss` for the first test, `Left(CommonReadError.CorruptedObject)` in the second, oracle equality in the third. Expose `responses` / states to the suite via the `TestReader` subclass if they are not already visible.

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *KeyValueObjectReaderSuite -- -z "identical Replication"'`
Expected: FAIL (no `eq` sharing yet)

- [ ] **Step 3: Implement**

- In `createObjectState`, look among earlier `Right` states for one whose `rawData` equals this reply's byte for byte (`DataBuffer` content comparison, length check first). If found, pass it as `shared`.
- Fast path in `restoreObject`: when `ida` is a `Replication`, every state in `allStoreStates` with data shares one `kvoss` instance, and their count >= `threshold`, then `contents` is that `kvoss.contents` used directly. min/max/left/right are still computed exactly as today. Otherwise take the Task 4 path.
- No repeated work: each reply is already decoded once, at arrival. A `NotRestorable` attempt redoes only the merge. That's accepted unless Task 2's profile shows `restoreObject` running more than once per read on average, in which case cache the per-key segment table across attempts in the reader.

- [ ] **Step 4: Run tests**

Run: `sbt 'testOnly *KeyValueObjectReaderSuite *KeyValueRestoreEquivalenceSuite *BaseReadDriverSuite'`
Expected: PASS

- [ ] **Step 5: Measure, apply the keep rule, and commit with numbers**

```bash
git add src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/ src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/KeyValueObjectReaderSuite.scala
git commit -m "KV reader decodes identical replies once; Replication fast path (<numbers>)"
```

### Task 6: Profile-driven decode trims (conditional)

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/StoreState.scala` (`StoreKeyValueObjectContent.apply`)

Do this task only for items the post-Task-5 JFR profile shows at >= 5% of samples; otherwise record "skipped: <profile share>" in Findings. Candidates, each its own measured commit:
- Build `contents` with a builder sized from `ncontents`, instead of `content += getContent` on an immutable `Map`.
- Avoid the intermediate `(Key, ValueState)` tuple per entry.
- Read the revision UUID's two longs straight into `ObjectRevision(TransactionId(new UUID(...)))`. This is already done, so check whether `HLCTimestamp` or `Key` construction shows up instead.

- [ ] **Step 1: Re-profile** (Task 2 Step 3 command), and list the candidates that meet 5% in Findings.
- [ ] **Step 2: For each one: change, run `sbt 'testOnly *KeyValueObjectReaderSuite *KeyValueRestoreEquivalenceSuite'` (PASS), measure, apply the keep rule, commit with numbers.**

### Task 7: Partial reads for TKVL `get`

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/NodeEncoding.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/KeyValueNodeEncoding.scala:23-28`
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/TierEngine.scala` (`containingNode`, `fetchContainingNode`, `fetchContainingNodePath`, `descend`, `fetchNode`, `scanToContainingNode`, `get`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/TieredKeyValueList.scala:25-26` (`get`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/CLAUDE.md`
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/TKVLPartialGetSuite.scala` (create)

**Interfaces:**
- Produces: in `NodeEncoding`:
  `def readForKey(reader: ObjectReader, pointer: ObjectPointer, minimum: Key, ordering: KeyOrdering, key: Key, comment: String): Future[ListNode] = read(reader, pointer, minimum, ordering, comment)`.
  `KeyValueNodeEncoding` overrides it with `reader.readKeys(ptr, List(key), comment)`. The resulting node holds at most `key`, plus the full minimum, maximum and right link.
- Produces: `TierEngine.fetchContainingNode` / `fetchContainingNodePath` / `descend` / `scanToContainingNode` take `lookupOnly: Boolean = false`. When true, reads of tier-0 nodes (`fetchNode` with tier 0, and right scans at tier 0) use `readForKey(target)`. Tier >= 1 reads, root reads and restart refreshes stay full reads.
- Produces: only `TierEngine.get` and `TieredKeyValueList.get` pass `lookupOnly = true`. `getContainingNode`, `getContainingNodeForWrite` and the walks stay full reads (their callers use the node's contents or write).

- [ ] **Step 1: Write the failing suite** `TKVLPartialGetSuite extends IntegrationTestSuite`

Build a 2-tier tree with a small `SinglePoolNodeAllocator` max node size (e.g. 1 KiB, so tier 0 has several nodes), as `TKVLSuite` does. Tests, each comparing `tree.get(k)` with the full-read value (`tree.getContainingNode(k)` then `.get(k)` on its `KeyValueListNode`), including the revision:
- `get of an absent key returns None`
- `get of a tier-0 node's minimum key`
- `get of a node's last key`
- `get of a key above the last node's maximum returns None`
- `get after a split moved the key right through a stale root` (`StaleOnceRootManager`, `TKVLSuite.scala:555` pattern)
- `get reads tier-0 nodes with KeySet`: wrap the client's reader so it counts `readKeys` vs `read` calls by pointer, and assert the tier-0 read used `readKeys`.
- `a partial tier-0 node is never cached`: after a `get`, the root manager's `TierCache` holds no tier-0 entry (`cache.node(0, id) == None`).

- [ ] **Step 2: Run to verify the counting test fails**

Run: `sbt 'testOnly *TKVLPartialGetSuite'`
Expected: `get reads tier-0 nodes with KeySet` FAILS. The rest pass today.

- [ ] **Step 3: Implement** per the Interfaces block. A partial node's `keyInRange` relies only on minimum, maximum and link, which `PartialRead.filter` keeps. Confirm this in `KeyValueListNode`.

- [ ] **Step 4: Run TKVL and tier suites**

Run: `sbt 'testOnly io.github.aspen_ddp.aspen.client.tkvl.*'`
Expected: PASS

- [ ] **Step 5: Measure**

Run Task 2 `rep` / `rs` / `rars`: `get-full` before vs after. Apply the keep rule. If it fails, revert and record it.

- [ ] **Step 6: Document in `client/tkvl/CLAUDE.md`**

Add one bullet: "`get` reads its tier-0 node with `readKeys` (partial: holds at most the key; minimum, maximum and link are kept). A partial node is never cached, never returned from `getContainingNode*`, and never reaches a write path."

- [ ] **Step 7: Commit with numbers**

```bash
git add src/main/scala/io/github/aspen_ddp/aspen/client/tkvl/ src/test/scala/io/github/aspen_ddp/aspen/client/tkvl/TKVLPartialGetSuite.scala
git commit -m "TKVL get reads its leaf node with readKeys (<numbers>)"
```

### Task 8: Full test run, confirmation, Todo

**Files:**
- Modify: `docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md` (Findings: final numbers)
- Modify: `Todo.txt`

- [ ] **Step 1: Full suite**

Run: `sbt test`, with the 100 s hang timeout from CLAUDE.local.md.
Expected: all pass. Any failure is investigated, never retried away.

- [ ] **Step 2: Publish and confirm in janusgraph**

Run: `sbt publishLocal publishM2`, then in `../janusgraph`, per `janusgraph-aspen/README.md`: `mvn -Paspen -pl janusgraph-aspen test -Dtest=AspenFixedLengthKCVSTest`.
Expected: wall time well under the ~22 min per class in `FINDINGS.md`. Record it. If the machine differs from the baseline's, first re-run the baseline on the pre-Task-4 commit.

- [ ] **Step 3: Applications**

Since `client` changed, run `sbt test` in `../amoebafs` and `../amoeba-disk` against the published jar.
Expected: PASS

- [ ] **Step 4: Findings and Todo**

Add a final numbers table to Findings. In `Todo.txt`, replace the read-path item with either nothing (target met) or a one-line pointer to Task 9's proposal.

- [ ] **Step 5: Commit**

```bash
git add Todo.txt docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md
git commit -m "KV read path: final findings"
```

### Task 9: Format-change proposal (conditional)

Do this only if, after Task 8, `reply-decode` + `merge-resolve` + `ida-restore` still make up >= 50% of `get-full` in any IDA. Otherwise note "not warranted" in Findings.

**Files:**
- Create: `docs/superpowers/specs/2026-12-XX-kv-format-change-proposal.md`

- [ ] **Step 1: Write the proposal**, with sections:
  - remaining cost, with numbers
  - candidates: one IDA block per node instead of per value; a sorted, offset-indexed layout allowing lookup without a full decode; others the profile suggests
  - expected gain, from a throwaway prototype measured with `KVReadBenchmark` where feasible
  - what each touches: stores, CRL, rebuild, repair, `PartialRead`, TKVL size arithmetic (`IDA.maxKVSliceSize`), `KVObjectState.encodedSize*`
  - risks
  - a branch plan
- [ ] **Step 2: Commit the proposal on main (doc only) and stop.** Implementation waits for the user's approval and happens on its own branch.

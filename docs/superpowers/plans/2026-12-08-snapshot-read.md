# Snapshot Read Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `AspenClient.readSnapshot` reads several objects and returns their committed state as of one moment.

**Architecture:** A client-only loop (`SnapshotReader`, in `client/internal/read`) reads every object with an ordinary
reader, then validates all of them with a settled reader, and repeats until a pass needs no data re-read and finds
every object unchanged. It works through two `ObjectReader`s it is given, so unit tests can drive it with scripted
readers and integration tests with real ones. No server, codec or transaction changes.

**Tech Stack:** Scala 3, ScalaTest (`AsyncFunSuite` via `IntegrationTestSuite`, plain `AnyFunSuite` for unit tests),
sbt.

**Spec:** `docs/superpowers/specs/2026-12-08-snapshot-read-design.md` (read it first; its "Why approach 1 is sound"
and "What matches means" sections are the requirements for Tasks 1 and 2).

## Global Constraints

- No server, network message, codec, or transaction-path change. Writers pay nothing.
- The loop never returns before a settled validation pass that needed no data re-read and found every object matching.
- Untimed by default. With a deadline, every read in every pass is bounded by that one `scala.concurrent.duration.Deadline`.
- Any read failure (including `InvalidObject` for a deleted object, in any pass) fails the whole snapshot read with
  that error. No partial results.
- Duplicate pointers in one request: `IllegalArgumentException`.
- No backoff between passes.
- Public API in package `io.github.aspen_ddp.aspen.client` (applications use it; never `private[aspen_ddp]`).
- Scala 3 quiet syntax; indented if/then/else.
- Tests deterministic and fast; no flaky tests. Full runs: `timeout 100 sbt test`.
- After Task 3: `sbt publishLocal` here, then `sbt test` in `../amoebafs` and `../amoeba-disk`.
- Commit directly on `main`. End each commit message with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Not tested here

The spec's "a lock of an undecided transaction during validation waits, both outcomes" is the settled read's own
behavior, already pinned by `BaseReadDriverSuite` and the settled-read tests. The loop's part is only that validation
goes through the settled reader, which `quiet objects take two passes` (Task 2) checks.

## Review Focus

1. A KeyValue object changed only by a blind key `Insert` between passes (object revision unchanged). Expected:
   detected as a change. Pinned by Task 1 `kv key timestamp change does not match` and Task 3
   `a blind key insert between passes is detected`.
2. An object deleted after pass 1 read it successfully. Expected: the snapshot read fails with `InvalidObject`. Pinned by
   Task 2 `a validation failure fails the snapshot read` and Task 3 `an object deleted between passes fails the read`.
3. The masked case: T wrote A and B, then T2 wrote only B, and pass 1 saw A before T. Expected: result has A at T.
   Pinned by Task 3 `a masked transaction is not missed`.
4. Objects under continuous writes. Expected: fails with `SnapshotNotStable` at the deadline, never hangs. Pinned by
   Task 2 `never-stable objects fail with SnapshotNotStable at the deadline`.
5. Empty request or a single object. Expected: empty request returns an empty result with no reads; a single object
   still gets a validation pass. Pinned by Task 2 `empty request reads nothing` and `a single object is validated`.

---

### Task 1: Public types and the match rule

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/aspen/client/SnapshotRead.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/ReadError.scala` (add `SnapshotNotStable`)
- Create: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/SnapshotMatch.scala`
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/SnapshotMatchSuite.scala`

**Interfaces:**
- Produces (package `client`):
  ```scala
  sealed abstract class SnapshotRead[S <: ObjectState]:
    def pointer: ObjectPointer
  object SnapshotRead:
    final case class Data(pointer: DataObjectPointer) extends SnapshotRead[DataObjectState]
    final case class KeyValue(pointer: KeyValueObjectPointer) extends SnapshotRead[KeyValueObjectState]
    final case class Keys(pointer: KeyValueObjectPointer, keys: List[Key]) extends SnapshotRead[KeyValueObjectState]
    final case class KeyRange(pointer: KeyValueObjectPointer, start: Key, end: Key, ordering: KeyOrdering)
      extends SnapshotRead[KeyValueObjectState]
    final case class Metadata(pointer: ObjectPointer) extends SnapshotRead[MetadataObjectState]

  /** States in request order; `passes` is the number of passes the read took (2 when quiet) */
  final class SnapshotResult(val states: Vector[ObjectState], val passes: Int, requests: Vector[SnapshotRead[?]]):
    def apply[S <: ObjectState](request: SnapshotRead[S]): S   // NoSuchElementException for a request not in it
  ```
  `class SnapshotNotStable(val pointer: ObjectPointer) extends TransientReadError("SnapshotNotStable")` in `ReadError.scala`.
- Produces (package `client.internal.read`): `object SnapshotMatch { def matches(candidate: ObjectState, validation: ObjectState): Boolean }`.

- [ ] **Step 1: Write the failing tests** in `SnapshotMatchSuite` (`AnyFunSuite`, building states with the
  `DataObjectState`/`MetadataObjectState`/`KeyValueObjectState` constructors, see `ObjectStateEqualitySuite` for
  examples):
  - `data candidate matches metadata with same revision and refcount`: `matches(data(rev1, rc(1,1)), meta(rev1, rc(1,1)))` is true.
  - `data revision change does not match`: `rev2` in validation, false.
  - `refcount change does not match`: same revision, `ObjectRefcount(2,1)` vs `ObjectRefcount(1,1)`, false.
  - `metadata candidate matches metadata`: true for equal revision/refcount.
  - `kv identical contents match`: same revision, refcount, contents `{a -> (r1,t1)}`, true (values may differ in bytes: only revision and timestamp per key are compared).
  - `kv key timestamp change does not match`: object revision equal, key `a` at `(r1,t2)` vs `(r1,t1)`, false.
  - `kv key revision change does not match`: `(r2,t1)` vs `(r1,t1)`, false.
  - `kv key appears or disappears does not match`: contents `{a}` vs `{a, b}` and the reverse, false.
  - `kv object revision change does not match`: contents equal, revision differs, false.

- [ ] **Step 2: Run to verify it fails**

  Run: `sbt 'testOnly *SnapshotMatchSuite'` — Expected: compile failure (`SnapshotMatch` not found).

- [ ] **Step 3: Implement** the types above and `SnapshotMatch.matches`. Rule (spec "What matches means"):
  revision and refcount equal always; for two `KeyValueObjectState`s also
  `candidate.contents.view.mapValues(v => (v.revision, v.timestamp)).toMap == ` the same of the validation. Any other
  pairing of a KeyValue state with a non-KeyValue state is a programming error: throw `IllegalStateException`.
  Min/max/left/right need no comparison: every change to them requires and moves the object revision.

- [ ] **Step 4: Run to verify it passes** — `sbt 'testOnly *SnapshotMatchSuite'`, all PASS.

- [ ] **Step 5: Commit** — `git commit -m "Snapshot reads: public request/result types and the match rule"`.

### Task 2: The pass loop

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/read/SnapshotReader.scala`
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/internal/read/SnapshotReaderSuite.scala`

**Interfaces:**
- Consumes: Task 1's `SnapshotRead`, `SnapshotResult`, `SnapshotNotStable`, `SnapshotMatch.matches`.
- Produces:
  ```scala
  object SnapshotReader:
    def run(reads: Seq[SnapshotRead[?]], plain: ObjectReader, settled: ObjectReader,
            deadline: Option[Deadline])(using ExecutionContext): Future[SnapshotResult]
  ```

Loop (spec "Loop", plus its pass-barrier paragraph):
- Validate up front: duplicate `pointer.id` → failed Future with `IllegalArgumentException`. Empty `reads` →
  `SnapshotResult(Vector(), 0, Vector())` with no reads.
- Pass 1: every request read with `plain` using its own read type (`Data`→`read`, `KeyValue`→`read`,
  `Keys`→`readKeys`, `KeyRange`→`readKeyRange`, `Metadata`→`readMetadata`). Every object now has a candidate.
- Each later pass, started only after every read of the previous pass completed: for each object, if it is flagged
  for a data re-read, read it with `plain` (its own read type) and take the result as its new candidate (fresh);
  otherwise validate it with `settled`: `readMetadata` for `Data` and `Metadata` requests, the request's own read type
  for KeyValue requests. A validation that does not `matches` its candidate makes the object changed: a KeyValue
  object's validation state becomes its candidate (fresh); a `Data` object is flagged for a data re-read next pass.
  A `Metadata` request's validation state becomes its candidate.
- Done when a pass had no fresh candidates and no changed objects: return the candidates in request order and the
  pass count.
- Before starting any pass after the first, if `deadline.exists(_.isOverdue())` fail with
  `SnapshotNotStable(pointer of a changed object from the last pass)`.
- Any read failure fails the result with that failure (use `Future.sequence` per pass).

- [ ] **Step 1: Write the failing tests** in `SnapshotReaderSuite` (`AsyncFunSuite`). Write a test-only
  `ScriptedReader extends ObjectReader` (in the suite file) whose `read`/`readKeys`/`readKeyRange`/`readMetadata`
  answer from a mutable `Map[ObjectId, ObjectState]` (metadata reads return a `MetadataObjectState` of the stored
  state's revision/refcount), record each call as `(method, objectId)`, and throw for the unused methods. Use two
  instances (`plain`, `settled`) over one shared map so a test can change an object between passes by changing the map
  inside a call hook (`onCall: (String, ObjectId) => Unit`).
  - `quiet objects take two passes`: Data A + KeyValue B; result `passes == 2`; `plain` saw `read A`, `read B` once
    each; `settled` saw `readMetadata A` and `read B` once each; `result(SnapshotRead.Data(a))` is A's state.
  - `a data object changed between passes is re-read and validated`: hook changes A's revision on the first
    `settled` call for A; `passes == 4`; result A has the new revision; `plain` saw `read A` twice.
  - `a kv object changed between passes takes its validation as the candidate`: hook changes B's key timestamp on
    the first settled call for B; `passes == 3`; `plain` saw `read B` once; result B has the new timestamp.
  - `every object is validated again after any change`: three objects, A changes in pass 2; pass 3 and 4 validate
    all three (count settled calls per object: B and C each validated in passes 2, 3 and 4).
  - `a single object is validated`: one Data request; `passes == 2`, one `settled` call.
  - `empty request reads nothing`: `passes == 0`, no calls.
  - `duplicate pointers are refused`: the Future fails with `IllegalArgumentException`, no calls.
  - `a validation failure fails the snapshot read`: settled `readMetadata A` returns `Future.failed(InvalidObject(a, true))`;
    the result fails with that `InvalidObject`.
  - `never-stable objects fail with SnapshotNotStable at the deadline`: hook changes A on every settled call;
    `deadline = Some(50.millis.fromNow)`; fails with `SnapshotNotStable` whose `pointer` is A, within 5 s.

- [ ] **Step 2: Run to verify they fail** — `sbt 'testOnly *SnapshotReaderSuite'`: compile failure.

- [ ] **Step 3: Implement `SnapshotReader.run`** as specified above.

- [ ] **Step 4: Run to verify they pass** — `sbt 'testOnly *SnapshotReaderSuite'`, all PASS.

- [ ] **Step 5: Commit** — `git commit -m "Snapshot reads: the read-then-validate pass loop"`.

### Task 3: Client API, end-to-end tests, docs

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/AspenClient.scala` (declare `readSnapshot` beside `settledReaderBy`)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/BaseAspenClient.scala` (implement it)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/CLAUDE.md` (API entry)
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/client/internal/CLAUDE.md` (mechanism + soundness, beside "Settled reads")
- Test: `src/test/scala/io/github/aspen_ddp/aspen/client/SnapshotReadSuite.scala` (`extends IntegrationTestSuite`)

**Interfaces:**
- Consumes: `SnapshotReader.run` (Task 2).
- Produces: `def readSnapshot(reads: Seq[SnapshotRead[?]], deadline: Option[Deadline] = None): Future[SnapshotResult]`
  on `AspenClient`. `BaseAspenClient` passes `plain = deadline.fold(this)(d => new ClientObjectReader(this, Limit.By(d), settled = false))`,
  `settled = deadline.fold(settledReader)(settledReaderBy)`, `given ExecutionContext = clientContext`. Scaladoc on the
  trait states the guarantee (snapshot as of the final validation pass's start), the cost (two passes when quiet, waits
  for in-flight writers, as `settledReader` does) and the failure modes (`SnapshotNotStable`, `ReadTimeout`, read errors).

- [ ] **Step 1: Write the failing integration tests** in `SnapshotReadSuite`. Allocate objects as
  `BasicIntegrationSuite.allocateFiveKeyObject` and its `Allocate data object` test do (`TestTransactions.replaySafe`
  for allocation-only transactions). For the between-pass tests, call `SnapshotReader.run` directly with `settled =
  client.settledReader` and a `plain` reader built from `InterceptingReader` (extend it with a `readMetadata`/
  `readKeys` pass-through if needed) that serves the scripted stale state or commits a transaction before answering.
  - `quiet objects read in two passes`: Data A, KeyValue B, `client.readSnapshot(...)`; `passes == 2`; states equal
    ordinary reads of A and B.
  - `a write between passes is detected`: `plain` on A's first read reads A, then commits an overwrite of A, then
    returns the old state; result A has the overwrite's revision; `passes == 4`.
  - `a masked transaction is not missed`: capture A's state; commit T updating A and B; commit T2 updating B only;
    `plain` serves the captured A for A's first read; result A has T's revision and B T2's.
  - `a blind key insert between passes is detected`: KeyValue B read with `SnapshotRead.Keys(b, List(k1, k2))`;
    `plain` on B's first read reads B, then commits a blind `Insert` of `k1` with an `Exists(k1)` check (no object
    revision requirement), then returns the old state; result B's `k1` has the insert's revision; `passes == 3`.
  - `an object deleted between passes fails the read`: `plain` on A's first read reads A, then deletes A (refcount to
    0), then returns the old state; the snapshot read fails with `InvalidObject`.
  - `a deadline in the past fails at once`: `client.readSnapshot(List(Data(a)), Some(Deadline.now - 1.second))` fails
    with `ReadTimeout`.

- [ ] **Step 2: Run to verify they fail** — `sbt 'testOnly *SnapshotReadSuite'`: compile failure on `readSnapshot`.

- [ ] **Step 3: Implement `readSnapshot`** in `AspenClient`/`BaseAspenClient` as in the Interfaces block.

- [ ] **Step 4: Run to verify they pass** — `sbt 'testOnly *SnapshotReadSuite'`, all PASS. Run it 10 times
  (`for i in $(seq 10); do sbt 'testOnly *SnapshotReadSuite' || break; done`) to show it is not flaky.

- [ ] **Step 5: Update the module guides.** `client/CLAUDE.md`: one paragraph on `readSnapshot` (request kinds,
  result, deadline, errors). `client/internal/CLAUDE.md`: the pass loop, the match rule (why KeyValue compares per-key
  revision and timestamp), and the soundness argument from the spec, pointing at "Settled reads" for the settled
  guarantee.

- [ ] **Step 6: Full test run** — `timeout 100 sbt test`: all PASS.

- [ ] **Step 7: Applications** — `sbt publishLocal`; then `sbt test` in `../amoebafs` and in `../amoeba-disk`: all PASS.

- [ ] **Step 8: Commit** — `git commit -m "Snapshot reads: AspenClient.readSnapshot"`.

# Bootstrap Tree Sweep Held Proofs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A bootstrap tree sweep pass whose reconcile of a node is deferred by a lock catches the store up on that node
in the same pass, through the existing held attempt.

**Architecture:** `StoreRepairer.repairUpdate`'s `allowProof` flag splits into `mayHold` and `mayCountProofs`. The entry
scan passes both; `sweepBootstrapTrees` passes `mayHold` only, so it runs `heldAttempt` but never the counted proof.

**Tech Stack:** Scala 3, ScalaTest (AsyncFunSuite), sbt.

**Spec:** `docs/superpowers/specs/2026-12-12-bootstrap-sweep-write-hold-design.md`

## Global Constraints

- The sweep never runs the counted (unheld) proof after `proofAfterDeferrals` passes: it would collide with marker
  traffic.
- `heldAttempt` is unchanged; the sweep calls it with minimum timestamp `HLCTimestamp.Zero`.
- Everything `allowProof` gates today other than the held attempt (narrowing to deferred keys, `awaitSettle` after
  stale passes, the counted proof, stale-count recording and warnings, the per-entry log wording) stays gated exactly
  as before, now by `mayCountProofs`.
- Work on `main`. Tests must not be flaky (project rule); a full `sbt test` runs under a 100 s-scale timeout.

## Review Focus

- A sweep held attempt that fails (drain timeout, colliding proof) must leave the node incomplete for the next sweep and
  must not fall through to the counted proof: covered by Task 1's Disabled test plus the unchanged gating.
- Existing sweep tests that inject a permanent lock (`SeamTarget.lockedKeys`) would now prove and complete through the
  held path; tests whose point is something else must pin `WriteHoldPolicy.Disabled` so they keep testing it.

---

### Task 1: The sweep runs the held attempt

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/aspen/server/repair/StoreRepairer.scala` (`sweepBootstrapTrees` ~205-260,
  its scaladoc ~194-203, `repairUpdate` ~568-650 and its scaladoc, the two entry-scan call sites ~491 and ~502)
- Test: `src/test/scala/io/github/aspen_ddp/aspen/server/repair/StoreRepairerSuite.scala` (sweep section ~2461-2635)

**Interfaces:**
- Produces: `repairUpdate(storeId, ptr, minTimestamp, entryKey, policy, deferral, mayHold: Boolean,
  mayCountProofs: Boolean): Future[ReconcileResult]` (private).

- [ ] **Step 1: Write the new test** in the sweep section, modelled on "a store missing a hot KeyValue object catches up
  in one pass while a writer keeps writing":

  `test("a bootstrap store behind on a hot errorTree node catches up in one sweep while a writer keeps writing")`
  - Store 2 misses an untracked errorTree write (`untrackedErrorTreeWrite`); find the tier-0 `holder` node.
  - `val target = FirstReadLocked(keys = Set(key)); target.target = Some(holder.id)`;
    `val repairer = StoreRepairer(client, target)` (default `WriteHoldPolicy`); `val opens = countHoldOpens()`.
  - A `Writer` whose step inserts a fresh errorTree key (`buildErrorKey(1.toByte, ObjectId(new UUID(14, n)))`, small
    value) through `tree.set` in `client.newRepairTransaction()` (untracked, like real marker writes to these trees).
  - `result <- stoppingWriter(writer)(writer.untilCommits(3).flatMap(_ => sweep(2, repairer, DeferralState())))`, then
    `settle()`.
  - Assert: `opens.get should be > 0`; `writer.failures shouldBe Nil`; `writer.commits should be >= 3`;
    `result.incomplete shouldBe 0`; `nodeKeys(2, holder.id) should contain (key)`;
    `nodeCopy(2, holder.id) shouldBe nodeCopy(0, holder.id)`.

- [ ] **Step 2: Rework the two existing tests the change would otherwise turn green for the wrong reason**
  - Rename "a sweep runs no proofs" to `"a sweep never runs the counted proof"` and build its repairer with
    `writeHold = WriteHoldPolicy.Disabled`; assertions unchanged (`proofs shouldBe 0`, every result incomplete, the key
    still missing at store 2 after `proofAfterDeferrals + 1` sweeps).
  - "a sweep after a lock deferral reconciles the whole node, not only the deferred key": build its repairer with
    `writeHold = WriteHoldPolicy.Disabled` (its subject is whole-node reconcile, which needs the first sweep to stay
    deferred).

- [ ] **Step 3: Run the sweep tests and see the new one fail**

  Run: `sbt 'testOnly *StoreRepairerSuite -- -z "sweep"'`
  Expected: the new test FAILS (`opens.get` is 0 / `result.incomplete` is 1); the others pass.

- [ ] **Step 4: Implement** in `StoreRepairer.scala`: replace `allowProof` with `mayHold` and `mayCountProofs`. The held
  attempt's condition becomes `mayHold && writeHold.enabled && lockDeferred(firstResult)`; every other use of
  `allowProof` becomes `mayCountProofs`. Entry-scan call sites pass `mayHold = true, mayCountProofs = true`;
  `sweepNode` passes `mayHold = true, mayCountProofs = false`. Rewrite both scaladocs: the sweep proves only under a
  write hold (repair-process 8.4, 10.1), which keeps marker writes off the node, and never runs the counted proof,
  which would collide with them.

- [ ] **Step 5: Run the suite**

  Run: `sbt 'testOnly *StoreRepairerSuite'`
  Expected: all pass. Then loop the new test 10 times under CPU load (`-z "hot errorTree node"`) to rule out a flake.

- [ ] **Step 6: Commit**

  ```bash
  git add src/main/scala/io/github/aspen_ddp/aspen/server/repair/StoreRepairer.scala \
          src/test/scala/io/github/aspen_ddp/aspen/server/repair/StoreRepairerSuite.scala
  git commit -m "Repair: the bootstrap tree sweep escalates a lock-deferred node to a held proof"
  ```

### Task 2: Docs and full verification

**Files:**
- Modify: `docs/safety/repair-process.md` (8.3 first bullet, 8.4 last residual, 10.1, 13 "Bootstrap tree sweep
  staleness window" if affected, 14 "Hot bootstrap tree nodes"), `src/main/scala/io/github/aspen_ddp/aspen/server/repair/CLAUDE.md`
  (sweep description), `Todo.txt` item 4, `StabilityReport.md` item 7 if it names the sweep gap.

- [ ] **Step 1: Update the docs.** 10.1: the sweep runs the held attempt for a lock-deferred node (the hold keeps marker
  writes from voting, so the proof meets no marker traffic) and never the counted proof. 8.4: replace the bootstrap
  residual with a line that the sweep uses the held attempt too, with HLC Zero as its minimum timestamp, and that a held
  marker batch waits at most one limit. 14: remove "Hot bootstrap tree nodes" (fixed); 13: add nothing new unless a
  wording points at it. Todo item 4: mark done (date 2026-12-12) with a pointer to the design doc; drop the "remaining
  check". Grep for "never proves" / "no write holds" / "never holds" across `docs/` and the CLAUDE.md files and fix
  every stale statement.

- [ ] **Step 2: Full test run**

  Run: `timeout 300 sbt -batch test`
  Expected: all tests pass.

- [ ] **Step 3: Commit**

  ```bash
  git add docs/safety/repair-process.md src/main/scala/io/github/aspen_ddp/aspen/server/repair/CLAUDE.md Todo.txt \
          StabilityReport.md docs/superpowers/specs/2026-12-12-bootstrap-sweep-write-hold-design.md \
          docs/superpowers/plans/2026-12-12-bootstrap-sweep-write-hold.md
  git commit -m "Docs: the bootstrap tree sweep proves under a write hold"
  ```

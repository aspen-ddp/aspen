# Slow-Operation Diagnostics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every Aspen process reports, on its own, the state of any read or transaction that becomes slow, plus
stalls that belong to no single operation. Per-operation log noise goes, and log levels become configurable.

**Architecture:** One `SlowOpPolicy` (threshold 1 s) with an owner-thread backoff throttle and a capped report
builder. The client runs one sweeper on an existing `BackgroundTaskManager` periodic task, over the in-flight maps
that `ReadManager` and `TransactionManager` already keep. Servers extend the existing `reportIfStuck` calls in the
store heartbeat. Drivers and `Tx` record milestone timestamps as `Long` fields, so an operation that finishes slowly
logs one line of phase timings. Process-level detectors (JVM pause, GC, executor lag) are started by `cmdline` only,
so test fixtures never run them.

**Tech Stack:** Scala 3, scribe 3.19, scopt, ScalaTest, sbt.

**Spec:** `docs/superpowers/specs/2026-12-11-slow-operation-diagnostics-design.md`

## Global Constraints

- Fast path: a fast operation costs a few `Long` field writes. No allocation, string building or logging.
- Unset milestones are `SlowOp.Unset = Long.MinValue`, never `0`: `System.nanoTime()` can be zero or negative.
- Default threshold 1 s. Repeat backoff: threshold, then doubling gaps, capped at 30 s. At most 5 detailed snapshots
  per check pass, then one summary line. Pause detector reports at 200 ms overshoot. Executor lag probes report at
  100 ms.
- Server threading: server checks run in the store heartbeat on the store's executor. Nothing blocks the control
  thread. No callbacks on a shared pool.
- `cmdline` toolkit code may not use `server` (`ProgramBoundarySuite`).
- Report tests use injected clocks. No real-time thresholds in tests (`CLAUDE.local.md`: no flaky tests, tests as
  fast as possible).
- Every report line carries the transaction ID or read UUID.
- Full test run: `sbt test` with a 100 s hang timeout. After any public `client`/`common`/`cmdline`/test-fixture
  change: `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoeba-disk`.
- Commit directly on main. Quiet-mode Scala 3 syntax.

## Review Focus

1. **Whole-system stall.** Thousands of operations go slow at once. Output per sweep or heartbeat stays at 5
   snapshots plus one summary. Pinned in Task 3 (`SlowOpReportSuite` "caps at maxDetailed"), Task 6 and Task 7.
2. **The sweeper races completion.** A driver completing while the sweeper snapshots it must log no snapshot, and
   must never throw. Pinned in Task 4 and Task 5 ("no snapshot once completed").
3. **A `nanoTime` of zero or a negative value** must not read as "milestone unset". Pinned in Task 3
   (`SlowOpSuite` "phases treats 0 and negative times as set").
4. **Disabled policy.** No sweeper task is scheduled, no completed-slowly lines, no detectors. Pinned in Task 3
   ("disabled policy is never due") and Task 6 ("disabled schedules nothing").
5. **A KV object with thousands of keys:** the read snapshot stays short and never restores the object. Pinned in
   Task 5 ("snapshot of a large KV object is bounded").

---

## File Structure

| File | Responsibility |
|---|---|
| `cmdline/LogSettings.scala` (new) | Parse `--log-level` specs; apply to scribe |
| `cmdline/GlobalOptions.scala` (new) | Extract program-wide flags from argv before scopt |
| `cmdline/CommandSupport.scala` | `configureLogging` uses `GlobalOptions.current` |
| `cmdline/CommandLineProgram.scala` | `execute` extracts global options; help lists them |
| `common/util/SlowOp.scala` (new) | `SlowOpPolicy`, `SlowOpThrottle`, `SlowOp.phases`, `SlowOpReport` |
| `common/util/StallDetectors.scala` (new) | `PauseMonitor`, `PauseDetector`, `GcPauseListener`, `ExecutorLagProbe` |
| `client/internal/SlowOpSweeper.scala` (new) | Client sweeper over in-flight reads and transactions |
| `client/internal/transaction/*Driver.scala`, `TransactionImpl.scala` | Milestones, snapshot, completion line |
| `client/internal/read/BaseReadDriver.scala` | Milestones, snapshot, policy threshold |
| `server/transaction/Tx.scala`, `TransactionDriver.scala`, `StuckReportThrottle.scala` | Policy throttle, blockers, completion line |
| `server/store/Store.scala`, `Frontend.scala` | Heartbeat cap, parked-read expiry report, policy plumbing |
| `docs/diagnosing-slow-operations.md` (new) | Every report line and how to follow an ID across logs |

All `main` paths below are relative to `src/main/scala/io/github/aspen_ddp/aspen/`, and tests mirror them under
`src/test/scala/io/github/aspen_ddp/aspen/`.

---

### Task 1: Log level configuration and global CLI options

**Files:**
- Create: `cmdline/LogSettings.scala`, `cmdline/GlobalOptions.scala`
- Modify: `cmdline/CommandSupport.scala:23-33` (`configureLogging`), `cmdline/CommandLineProgram.scala`
  (`execute`, `topLevelHelp`)
- Test: `cmdline/LogSettingsSuite.scala`, `cmdline/GlobalOptionsSuite.scala`

**Interfaces:**
- Produces:
  - `final case class LogSettings(default: scribe.Level, overrides: Map[String, scribe.Level])`
  - `object LogSettings { val Default: LogSettings /* Info, no overrides */; def parse(specs: Seq[String]): Either[String, LogSettings]; def apply(settings: LogSettings, extra: Option[scribe.writer.Writer]): Unit }`
  - `final case class GlobalOptions(log: LogSettings = LogSettings.Default, slowOps: SlowOpPolicy = SlowOpPolicy.Default)`
  - `object GlobalOptions { @volatile var current: GlobalOptions; def extract(args: Seq[String]): Either[String, (GlobalOptions, Seq[String])] }`
  - Flags, accepted anywhere in argv: `--log-level=<LEVEL>` or `--log-level=<package>=<LEVEL>` (repeatable),
    `--slow-op-threshold=<duration>` (e.g. `250ms`, `2s`), `--no-slow-op-reports`.
- Consumes: `SlowOpPolicy` from Task 3. Do Task 3 first, or stub the type in this task and finish it in Task 3.

- [ ] **Step 1: Write failing tests**

```scala
// LogSettingsSuite
"parse default and package overrides" in:
  LogSettings.parse(Seq("debug", "io.github.aspen_ddp.aspen.client.internal.read=trace")) shouldBe
    Right(LogSettings(scribe.Level.Debug, Map("io.github.aspen_ddp.aspen.client.internal.read" -> scribe.Level.Trace)))
"parse rejects an unknown level" in:
  LogSettings.parse(Seq("chatty")).isLeft shouldBe true
"an override lets trace through for its package only, and disabled lines are not evaluated" in:
  // Apply Info with an override on a test-only package; log trace from a class in that package and one outside it.
  // Assert: captured lines = the override package's trace line only. A side-effecting message on the dropped trace
  // line runs zero times (pins scribe laziness).
// GlobalOptionsSuite
"extract removes global flags wherever they appear" in:
  GlobalOptions.extract(Seq("host", "--log-level=debug", "/dir", "--slow-op-threshold=250ms")) shouldBe
    Right((GlobalOptions(LogSettings(scribe.Level.Debug, Map()), SlowOpPolicy.Default.copy(threshold = 250.millis)),
      Seq("host", "/dir")))
"--no-slow-op-reports disables the policy" in:
  GlobalOptions.extract(Seq("--no-slow-op-reports")).map(_._1.slowOps.enabled) shouldBe Right(false)
"a bad duration is an error naming the flag" in:
  GlobalOptions.extract(Seq("--slow-op-threshold=soon")).left.map(_.contains("--slow-op-threshold")) shouldBe Left(true)
```

The "applies" test must swap only a named test logger, through `LogCapture`'s lock. Root replacement races other
suites (see `LogCapture` scaladoc), so `LogSettings.apply`'s per-package part must be callable on a named logger.

- [ ] **Step 2: Run them and see them fail.** `sbt 'testOnly *LogSettingsSuite *GlobalOptionsSuite'`. Expected:
  compile errors.
- [ ] **Step 3: Implement.**
  - `configureLogging(extra)` calls `LogSettings.apply(GlobalOptions.current.log, extra)` and stops forcing Trace.
  - `execute` calls `GlobalOptions.extract` before `helpRequest`. On `Left`, it prints `Error: <msg>` and returns 1.
    On success, it sets `GlobalOptions.current` and continues with the remaining args.
  - `topLevelHelp` lists the three flags.
  - Verify how scribe applies a parent's level filter to a child's records, and use per-package minimum levels or
    filters so a package override can go *below* the default.
- [ ] **Step 4: Run them and see them pass,** plus `sbt 'testOnly *CommandLineProgram* *ProgramBoundarySuite'`.
- [ ] **Step 5: Commit.** `git commit -m "cmdline: configurable log levels and slow-op flags"`

---

### Task 2: Cleanup — stack capture, printlns, per-operation info lines

**Files:**
- Modify:
  - `client/internal/transaction/TransactionImpl.scala:40,379,381`
  - `common/util/package.scala:~80-86`
  - `common/util/WeightedSelector.scala:46-49`
  - `client/internal/allocation/AllocationFinalizationAction.scala:87`
  - `server/transaction/TransactionDriver.scala:240,243,245,625,635,639,782`
  - `client/internal/read/BaseReadDriver.scala:25,184,208,291,298-302`
- Test: affected suites among the `LogCapture` users (`ClientTransactionDriverSuite`, `FrontendSuite`,
  `FrontendReadBoundSuite`, `TransactionStatusCacheSuite`, `SimpleCRLSuite`, `DeviceHealth*Suite`,
  `StorageDeviceSetIntegrationSuite`, `QuicTestPeer`)

**Interfaces:** none produced.

- [ ] **Step 1: Delete** `TransactionImpl.stack` and its use in `TX FAILURE`. Delete `getStack`/`printStack` from
  `common/util/package.scala` if `grep -rn "getStack\|printStack" src` then finds no user. Delete the
  `WeightedSelector` example `println`s and the commented-out `println`/logger lines listed above.
- [ ] **Step 2: Make `TransactionDriver.printState`'s `print` parameter required** (no `println` default) and fix
  its callers.
- [ ] **Step 3: Change levels.**
  - `BaseReadDriver` "Beginning read", "Successfully read …" (all five), and "Failed to read": `info` → `trace`.
  - "Timed out reading": stays `info`. It is rare, and `reportIfSlow` follows it.
  - `TransactionDriver` "Driving transaction to completion": `info` → `trace`.
  - `TX SUCCESS` → `trace`, with the duplicated `shortString` removed.
  - `TX FAILURE` → `debug`, without the stack.
- [ ] **Step 4: Run** `sbt test`. Update any assertion on a demoted line so the test lowers that logger's level for
  its capture instead of deleting the assertion. Expected: all pass.
- [ ] **Step 5: Commit.** `git commit -m "Remove per-transaction stack capture, stray printlns, per-operation info logging"`

---

### Task 3: SlowOp core — policy, throttle, phases, capped report

**Files:**
- Create: `common/util/SlowOp.scala`
- Modify: `server/transaction/StuckReportThrottle.scala` (deleted; its callers move to `SlowOpThrottle` in Task 7)
- Test: `common/util/SlowOpSuite.scala`, `common/util/SlowOpReportSuite.scala`

**Interfaces:**
- Produces (all public, in `io.github.aspen_ddp.aspen.common.util`):

```scala
final case class SlowOpPolicy(enabled: Boolean = true,
                              threshold: FiniteDuration = FiniteDuration(1, SECONDS),
                              maxRepeat: FiniteDuration = FiniteDuration(30, SECONDS),
                              maxDetailed: Int = 5,
                              pauseReportAt: FiniteDuration = FiniteDuration(200, MILLISECONDS),
                              lagReportAt: FiniteDuration = FiniteDuration(100, MILLISECONDS)):
  def sweepPeriod: FiniteDuration   // threshold / 4, clamped to [100 ms, 1 s]
object SlowOpPolicy:
  val Default: SlowOpPolicy
  val Disabled: SlowOpPolicy        // Default.copy(enabled = false)

object SlowOp:
  val Unset: Long = Long.MinValue
  /** "label 12ms, label 950ms, ..." from successive set marks; unset marks are skipped, each duration is from the previous set mark */
  def phases(start: Long, marks: Seq[(String, Long)]): String

/** Owner-thread backoff: due at threshold, then after gaps of threshold, 2x, 4x ... capped at maxRepeat */
final class SlowOpThrottle(startNanos: Long):
  def due(policy: SlowOpPolicy, now: Long): Boolean   // true counts as a report
  def reported: Boolean

object SlowOpReport:
  final case class Candidate(ageNanos: Long, render: () => Option[String])
  /** Oldest first: up to maxDetailed rendered lines (render returning None is skipped), then one
    * "and N more slow <kind>, oldest <ms>ms" line counting the rest. Empty input gives Nil. */
  def lines(policy: SlowOpPolicy, kind: String, candidates: Seq[Candidate]): List[String]
```

- [ ] **Step 1: Write failing tests**

```scala
"throttle is due at threshold, then at doubling gaps capped at maxRepeat" in:
  val p = SlowOpPolicy(threshold = 1.second, maxRepeat = 4.seconds); val t = SlowOpThrottle(0L)
  val s = 1_000_000_000L
  t.due(p, s - 1) shouldBe false; t.due(p, s) shouldBe true      // report at 1 s
  t.due(p, 2*s - 1) shouldBe false; t.due(p, 2*s) shouldBe true  // gap 1 s
  t.due(p, 4*s) shouldBe true                                    // gap 2 s
  t.due(p, 8*s) shouldBe true                                    // gap 4 s
  t.due(p, 11*s) shouldBe false; t.due(p, 12*s) shouldBe true    // capped at 4 s
"disabled policy is never due" in:
  SlowOpThrottle(0L).due(SlowOpPolicy.Disabled, 100_000_000_000L) shouldBe false
"phases skips unset marks and treats 0 and negative times as set" in:
  SlowOp.phases(-5_000_000L, Seq("sent" -> 0L, "vote" -> SlowOp.Unset, "done" -> 10_000_000L)) shouldBe
    "sent 5ms, done 10ms"
"sweepPeriod clamps" in:
  SlowOpPolicy(threshold = 100.millis).sweepPeriod shouldBe 100.millis
  SlowOpPolicy(threshold = 10.seconds).sweepPeriod shouldBe 1.second
// SlowOpReportSuite
"caps at maxDetailed, oldest first, and summarizes the rest" in:
  val cs = (1 to 8).map(i => SlowOpReport.Candidate(i * 1_000_000_000L, () => Some(s"op$i")))
  SlowOpReport.lines(SlowOpPolicy(maxDetailed = 2), "transactions", cs) shouldBe
    List("op8", "op7", "and 6 more slow transactions, oldest 6000ms")
"a candidate rendering None is skipped and not counted" in:
  SlowOpReport.lines(SlowOpPolicy(maxDetailed = 5), "reads",
    Seq(SlowOpReport.Candidate(2L, () => None), SlowOpReport.Candidate(1L, () => Some("r")))) shouldBe List("r")
```

- [ ] **Step 2: Run them and see them fail.** `sbt 'testOnly *SlowOpSuite *SlowOpReportSuite'`
- [ ] **Step 3: Implement** in `common/util/SlowOp.scala`. The summary's "oldest" is the oldest candidate not
  shown in detail.
- [ ] **Step 4: Run them and see them pass.**
- [ ] **Step 5: Commit.** `git commit -m "SlowOp: policy, backoff throttle, phase timing, capped report"`

---

### Task 4: Client transactions — milestones, snapshot, completed-slowly line

**Files:**
- Modify: `client/internal/transaction/ClientTransactionDriver.scala`, `SimpleClientTransactionDriver.scala:50-66`,
  `TransactionImpl.scala` (`commit`), `client/ReadDriverClient.scala`
- Test: `client/internal/transaction/ClientTransactionDriverSuite.scala` (replace the "HUNG" test at ~270-284)

**Interfaces:**
- Consumes: Task 3 types.
- Produces:
  - `ReadDriverClient`: `def slowOps: SlowOpPolicy = SlowOpPolicy.Default`
  - `ClientTransactionDriver`:
    - `def commitCalledNanos: Long` (settable once by `TransactionImpl`, via `private[transaction] def markCommitCalled(at: Long): Unit`)
    - `def ageNanos(now: Long): Long` (from `commitCalledNanos`, else from driver creation)
    - `private[internal] def slowSnapshot(now: Long): Option[String]` (None once `result` is completed and `stopped`, or when its throttle is not due under `client.slowOps`)
  - Milestones (`Long`, `SlowOp.Unset` until reached): `created`, `firstSent`, `firstVote`, `outcomeFromVotes`,
    `leaderOutcome`, `completed`.

- [ ] **Step 1: Write failing tests** (use the suite's existing lockstep and fake-time helpers; inject `now`)

```scala
"slow snapshot names silent stores, votes, retransmits and the leader" in:
  // 3-store txd; deliver a commit vote from store 0 only; snapshot at now = start + 1.5 s
  val s = d.slowSnapshot(start + 1_500_000_000L).get
  s should (include(d.txd.transactionId.toString) and include("no reply: 1,2") and include("0=VoteCommit")
    and include("retransmits") and include("leader") and include("give-up in"))
"no snapshot once completed" in:
  // complete via TransactionFinalized; snapshot at start + 5 s
  d.slowSnapshot(start + 5_000_000_000L) shouldBe None
"waiting only on the leader is said so" in:
  // commit quorum of votes delivered, no TransactionResolved
  d.slowSnapshot(start + 1_500_000_000L).get should include("outcome known from votes; waiting for the leader")
"completing over the threshold logs one phase line" in:
  // fake clock: sent at +0, first vote at +900 ms, finalized at +1200 ms
  logNaming(txid)(...).map(_._2).filter(_.contains("SLOW TX")) should have size 1
  // and that line includes "first vote 900ms"
"completing under the threshold logs nothing" in: ...
"tick no longer logs HUNG" in:
  logNaming(txid)((0 until 3).foreach(_ => d.tick())).exists(_._2.contains("HUNG")) shouldBe false
```

- [ ] **Step 2: Run them and see them fail.** `sbt 'testOnly *ClientTransactionDriverSuite'`
- [ ] **Step 3: Implement.**
  - The driver takes a `nanoClock: () => Long = System.nanoTime` parameter, threaded through
    `SimpleClientTransactionDriver.factory`, for tests.
  - Snapshot format, one line: `SLOW TX <id> age <ms>ms: <state>; votes <store=disp,...>; no reply: <stores>;
    retransmits <n>; leader <store>; give-up in <ms>ms; objects <txd.shortString objects>`.
    `give-up in` comes from the HLC start, as `pastGiveUp` computes it.
  - The completion line is `SLOW TX <id> completed <outcome> in <ms>ms: <SlowOp.phases(...)>`, logged at `warn`
    from `complete`, only if `client.slowOps.enabled` and the total is at least the threshold.
  - Delete the HUNG line in `tick()`. Append the snapshot (bypassing the throttle) to both give-up messages.
  - `TransactionImpl.commit` calls `markCommitCalled(nanoTime)` on the driver it creates.
- [ ] **Step 4: Run them and see them pass.**
- [ ] **Step 5: Commit.** `git commit -m "Client transactions: slow snapshot and phase timings replace HUNG line"`

---

### Task 5: Client reads — milestones, snapshot, policy threshold

**Files:**
- Modify: `client/internal/read/BaseReadDriver.scala` (`SlowReadMillis`, `reportIfSlow`, `HungAfter` thread in
  `noErrorRecoveryReadDriver`), `client/internal/read/ReadDriver.scala`
- Test: `client/internal/read/BaseReadDriverSuite.scala` (create it if absent; follow `ClientTransactionDriverSuite`'s
  fixture style)

**Interfaces:**
- Consumes: Task 3; `ReadDriverClient.slowOps` from Task 4.
- Produces:
  - `ReadDriver`: `def ageNanos(now: Long): Long = 0L` and `def slowSnapshot(now: Long): Option[String] = None`
    (defaults keep other implementations compiling)
  - `BaseReadDriver` overrides both. Milestones: `started`, `firstSent`, `firstResponse`, `thresholdReached`,
    `completed`.

- [ ] **Step 1: Write failing tests**

```scala
"slow snapshot lists each store's last reply or silence" in:
  // width 3, replies from stores 0 and 2 only; snapshot at start + 1.5 s
  r.slowSnapshot(start + 1_500_000_000L).get should (include(readUUID.toString) and include("no reply: 1")
    and include("locks=") and include("resends"))
"snapshot of a large KV object is bounded" in:
  // replies carry a KV state with 10_000 keys
  r.slowSnapshot(start + 1_500_000_000L).get.length should be < 2000
"no snapshot once completed" in: ...
"completed-slowly line uses the policy threshold and phases" in:
  // client.slowOps = SlowOpPolicy(threshold = 500.millis); complete at +600 ms: one "SLOW READ" line naming "first response"
```

- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
  - `reportIfSlow` uses `client.slowOps.threshold` and appends `SlowOp.phases`. Delete `SlowReadMillis`. The
    committed-lock re-read check at line ~254 uses the policy threshold too.
  - The snapshot is built from `responseSummary` plus the stores never heard from, and never calls
    `debugLogStatus`.
  - Format: `SLOW READ <uuid> <type> <objectId> age <ms>ms, resends <n>, comment "<comment>": <summary>; no reply: <stores>`.
  - Replace the `HungAfter` branch's `debugLogStatus` with `slowSnapshot`, bypassing the throttle.
- [ ] **Step 4: Run them and see them pass,** plus `sbt 'testOnly *Read*'`.
- [ ] **Step 5: Commit.** `git commit -m "Client reads: slow snapshot and phase timings under the slow-op policy"`

---

### Task 6: Client sweeper and policy plumbing

**Files:**
- Create: `client/internal/SlowOpSweeper.scala`
- Modify:
  - `client/internal/BaseAspenClient.scala` (constructor param, start the sweeper, `slowOps` override, stop it in
    `shutdown`)
  - `client/internal/SimpleAspenClient.scala`
  - `client/internal/read/ReadManager.scala`, `client/internal/transaction/TransactionManager.scala`
  - `cmdline/ClientSession.scala:155`
  - `src/test/.../TestNetwork.scala:177` (`TClient`)
- Test: `client/internal/SlowOpSweeperSuite.scala`; integration in `BasicIntegrationSuite.scala` or a new
  `SlowOpIntegrationSuite.scala`

**Interfaces:**
- Consumes: Tasks 3–5.
- Produces:
  - `BaseAspenClient(..., slowOps: SlowOpPolicy = SlowOpPolicy.Default)` and the same trailing param on
    `SimpleAspenClient`.
  - `ReadManager.inFlight: Iterable[ReadDriver]` and `TransactionManager.inFlight: Iterable[ClientTransactionDriver]`
    (snapshots taken under each manager's lock).
  - `final class SlowOpSweeper(policy: SlowOpPolicy, reads: () => Iterable[ReadDriver], txs: () => Iterable[ClientTransactionDriver], nanoClock: () => Long)`
    - `def sweep(): List[String]`: transactions first, then reads, each through `SlowOpReport.lines`
    - `def start(btm: BackgroundTaskManager): BackgroundTaskManager.ScheduledTask`: periodic at `policy.sweepPeriod`;
      logs each line at `warn`; when disabled, schedules nothing and returns a no-op task
  - `TestNetwork`'s client takes `slowOps: SlowOpPolicy = SlowOpPolicy.Disabled`.

- [ ] **Step 1: Write failing tests**

```scala
"sweep reports transactions and reads, capped per kind" in:
  // 7 fake slow tx drivers and 1 slow read (stub ReadDriver/ClientTransactionDriver subclasses returning fixed age/snapshot)
  sweeper(SlowOpPolicy(maxDetailed = 5)).sweep() should have size 7  // 5 tx + summary + 1 read
"disabled schedules nothing" in:
  // a BackgroundTaskManager subclass counting schedulePeriodic calls
  SlowOpSweeper(SlowOpPolicy.Disabled, ...).start(countingBtm); countingBtm.periodicCalls shouldBe 0
// SlowOpIntegrationSuite (TestNetwork, slowOps = SlowOpPolicy(threshold = 200.millis))
"a transaction with one store's messages dropped is reported naming that store" in:
  // net.dropTxMessage drops every TxPrepare to store 2 for this txid; commit; await the client's sweep output
  // through LogCapture until a SLOW TX line naming the txid and "no reply: 2" appears, then release the drop
```

The integration test must wait on the log line itself, not on a fixed sleep. Its bound is the suite's ordinary
await bound.

- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.** `ClientSession.createAspenClient` passes `GlobalOptions.current.slowOps`.
  `BaseAspenClient.slowOps` overrides `ReadDriverClient.slowOps`.
- [ ] **Step 4: Run them and see them pass,** then `sbt test` (100 s timeout).
- [ ] **Step 5: Commit.** `git commit -m "Client slow-op sweeper over in-flight reads and transactions"`

---

### Task 7: Server — policy throttle, heartbeat cap, contention detail, completion line, parked reads

**Files:**
- Modify:
  - `server/transaction/Tx.scala:20-21,631-664` (and milestones where prepare, vote, outcome, apply and backend
    commit happen)
  - `server/transaction/TransactionDriver.scala:276-292`
  - `server/store/Store.scala:175-195` (heartbeat)
  - `server/store/Frontend.scala` (constructor `slowOps`, `expireParkedReads` at 1911)
  - `server/Host.scala`, `server/host/StoreLoader.scala:770-792`
  - `cmdline/Main.scala` (`startHost` passes `GlobalOptions.current.slowOps`)
- Test: `server/transaction/TxStuckReportSuite.scala` (new, or extend the existing suite that covers `reportIfStuck`:
  `grep -rln reportIfStuck src/test`), `server/store/FrontendSuite.scala`

**Interfaces:**
- Consumes: Task 3.
- Produces:
  - `Frontend(..., slowOps: SlowOpPolicy = SlowOpPolicy.Default)` and `Store(..., slowOps: SlowOpPolicy = SlowOpPolicy.Default)`,
    passed to `Frontend`. Same param on `Host` and the store-load context next to `heartbeatPeriod`.
  - `Tx.slowSnapshot(now: Long): Option[String]` and `TransactionDriver.slowSnapshot(now: Long): Option[String]`
    replace `reportIfStuck`. They return the line instead of logging it. Each still uses its stuck predicate and a
    `SlowOpThrottle(startNanos)` under `frontend.slowOps`.
  - `Tx.ageNanos(now)` and `TransactionDriver.ageNanos(now)`.
  - `Tx.StuckReportAfter`/`StuckReportEvery` are deleted. `Tx.LateClientPrepareAfter` and the late-outcome check use
    `frontend.slowOps.threshold`.

- [ ] **Step 1: Write failing tests**

```scala
"stuck Tx snapshot names its blockers with age and state" in:
  // Frontend fixture: T1 locks object O and stays unresolved; T2 collides and waits on T1; now = T2 start + 1.5 s
  tx2.slowSnapshot(now).get should (include(s"Waiting on: ${t1}") and include("blocker") and include("locked"))
"a lock holder's snapshot counts its waiters" in:
  tx1.slowSnapshot(now).get should include("blocking 1")
"heartbeat logs at most maxDetailed stuck Txs plus a summary" in:
  // 8 stuck Txs on one store, policy maxDetailed = 5: captured "Stuck Tx" lines = 5, plus one "and 3 more" line
"a Tx finishing over the threshold logs one phase line" in:
  // contains "SLOW TX" with "vote", "outcome", "applied"
"a parked read answered at expiry while still locked is logged with the holder" in:
  // park a read behind T1's lock; advance wallClock past parkedReadWait without resolving T1; expireParkedReads()
  // captured line includes the read UUID, object id, T1 and T1's age
```

- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
  - **Heartbeat.** It builds `SlowOpReport.Candidate`s from `frontend.transactions` (kind "transactions") and
    `transactionDrivers` (kind "transaction drivers") and logs each resulting line at `warn`.
  - **Blockers.** For each id in `waitingOn ++ awaitingInFlightCommits`, look it up in `frontend.transactions` and
    append `<id> age <ms>ms locked=<b> committing=<b> resolution=<r>`, or `<id> (no Tx here)`. One level only.
    "blocking N" counts the Txs whose `waitingOn` contains this id, computed only on the report path.
  - **Completion line.** Milestones: `prepared`, `voted`, `outcomeLearned`, `applied`, `backendCommitted`. Log
    `SLOW TX <id> on store <s> finished in <ms>ms: <phases>` when the Tx is removed, if it reached the threshold.
  - **Parked reads.** `expireParkedReads` logs one `warn` per expired read whose `awaitCommit` locks are still held:
    read UUID, object, holder ids with age and state. A store's per-heartbeat count is capped by
    `SlowOpReport.lines`.
  - Delete `StuckReportThrottle.scala` and update `server/transaction/CLAUDE.md`'s mention of it.
- [ ] **Step 4: Run them and see them pass,** then `sbt test`. Update tests that relied on the 2 s / 5 s timing.
- [ ] **Step 5: Commit.** `git commit -m "Server: stuck reports under the slow-op policy, with blockers, completion timing, parked reads"`

---

### Task 8: Process-level stall detectors

**Files:**
- Create: `common/util/StallDetectors.scala`
- Modify:
  - `cmdline/ClientSession.scala` (start the JVM detectors and the client probe)
  - `cmdline/Main.scala` (`run_host`: JVM detectors; the host's control-thread and store probes go through a
    `server` entry point)
  - `server/Host.scala` (`def startLagProbes(policy: SlowOpPolicy): Unit`, scheduled on the control thread)
  - `common/network/implementations/quic/StreamDelayReport.scala`, `QuicConnection.scala:79`
- Test: `common/util/StallDetectorsSuite.scala`, `common/network/implementations/quic/StreamDelayReportSuite.scala`
  (extend it if it exists)

**Interfaces:**
- Consumes: `SlowOpPolicy`.
- Produces:
  - `final class PauseMonitor(periodNanos: Long, reportAtNanos: Long) { def observe(expectedWake: Long, actualWake: Long): Option[String] }`
  - `object PauseDetector { def ensureStarted(policy: SlowOpPolicy): Unit }`: one daemon thread per JVM, period
    50 ms. Idempotent. No-op when disabled.
  - `object GcPauseListener { def ensureInstalled(policy: SlowOpPolicy): Unit }`: GC MXBean notifications, logs
    collections with duration ≥ `pauseReportAt`, once per JVM.
  - `final class ExecutorLagProbe(name: String, executor: java.util.concurrent.Executor, reportAtNanos: Long, minGapNanos: Long, nanoClock: () => Long)`
    - `def probe(): Unit`: submits a runnable that calls `record`
    - `def record(queuedAt: Long, ranAt: Long): Option[String]`: logs `<name> queue delay <ms>ms` at most once per
      `minGapNanos` (5 s)
  - `StreamDelayReport` takes per-stream report bounds. The small-message stream reports at 100 ms. Large-message
    streams keep 500 ms, since bulk transfers legitimately queue.

- [ ] **Step 1: Write failing tests**

```scala
"pause monitor reports overshoot at or above the bound only" in:
  val m = PauseMonitor(50_000_000L, 200_000_000L)
  m.observe(0L, 199_000_000L) shouldBe None
  m.observe(0L, 250_000_000L).get should include("250ms")
"lag probe records once per gap" in:
  val p = ExecutorLagProbe("aspen-control", _.run(), 100_000_000L, 5_000_000_000L, () => 0L)
  p.record(0L, 150_000_000L).get should include("aspen-control queue delay 150ms")
  p.record(1_000_000_000L, 1_200_000_000L) shouldBe None        // inside the 5 s gap
  p.record(6_000_000_000L, 6_200_000_000L).isDefined shouldBe true
"small-message stream reports at 100 ms, large streams at 500 ms" in: ...
```

- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
  - **Host probes** (`Host.startLagProbes`): every second on the control thread, probe the control EC and each
    store's executor from `StoreRouter`'s map. Each probe runnable only reads the clock and maybe logs, so it is
    safe on a store executor.
  - **Client probe** (`ClientSession`): probes the client EC from the sweeper's existing periodic task. The
    sweeper also logs its own timer lateness (actual minus expected interval ≥ `lagReportAt`) as
    `client timer delay`. To support that, add `SlowOpSweeper.onTick(hook: () => Unit)`, or pass the probe in; this
    choice is the builder's.
  - Nothing in `Host`'s or `BaseAspenClient`'s constructors starts detectors. `TestNetwork` never runs them.
- [ ] **Step 4: Run them and see them pass,** then `sbt 'testOnly *ProgramBoundarySuite *DeviceIoUsageSuite'`.
- [ ] **Step 5: Commit.** `git commit -m "Process stall detectors: JVM pause, GC, executor lag; small-stream send delay at 100ms"`

---

### Task 9: Log statement sweep

**Files:** every file under `server/`, `client/`, `common/`, `compute/` with `logger.info` or `logger.warn`
(~460 calls).

**Interfaces:** none.

**Rule** (spec §6):
- **info:** rare lifecycle events (host/device/store start, move, transfer, rebuild)
- **warn / error:** anomalies
- **debug:** per-operation on rare paths
- **trace:** per-operation on normal paths

Any line that can fire per read, per transaction, or per message at info or warn is demoted, or rate-limited if it
is an anomaly that can repeat per operation.

- [ ] **Step 1: List the candidates.** Run `grep -rn "logger\.\(info\|warn\)" src/main/scala --include=*.scala |
  grep -v /cmdline/` and write the list to the scratchpad. For each file, record the decision per line: keep,
  demote to level X, rate-limit, or delete.
- [ ] **Step 2: Apply it, package by package** (`client`, `common`, `compute`, `server/store`, `server/transaction`,
  `server/host`, the rest of `server`). After each package, run its tests (`sbt 'testOnly io.github.aspen_ddp.aspen.<pkg>.*'`).
  Expected: pass.
- [ ] **Step 3: Confirm** that no line reached from `Frontend.readObjectForNetwork`, `Tx` message handlers,
  `TransactionDriver` message handlers, `BaseReadDriver.receiveReadResponse` or the QUIC send/receive paths logs
  above debug on a normal (non-anomalous) path. Do this by reading those call paths.
- [ ] **Step 4: Run** `sbt test`. Expected: pass.
- [ ] **Step 5: Commit, once per package.** For example, `git commit -m "Log sweep: server/store per-operation lines to trace"`.
  Each commit message lists the demoted lines.

---

### Task 10: Docs and downstream verification

**Files:**
- Create: `docs/diagnosing-slow-operations.md`
- Modify: `client/internal/CLAUDE.md`, `client/internal/transaction/CLAUDE.md`, `server/CLAUDE.md` (Periodic
  diagnostics paragraph), `server/transaction/CLAUDE.md`, `server/store/CLAUDE.md`,
  `common/network/implementations/quic/CLAUDE.md`, `client/CLAUDE.md` (the `slowOps` client param)

- [ ] **Step 1: Write `docs/diagnosing-slow-operations.md`.** For every report line, give the exact prefix, each
  field's meaning, and when it fires:
  - `SLOW TX` (client and server forms), `SLOW READ`, `Stuck Tx`, `Stuck driver`, the parked-read line
  - pause, GC, `queue delay`, `client timer delay`, stream write delay
  - `Late client prepare`, `FINALIZATION STALLED`, `AbortVoteReport`, `BackendTiming`

  Also cover the flags (`--log-level`, `--slow-op-threshold`, `--no-slow-op-reports`) and a worked example:
  following one transaction ID from the client's `SLOW TX` line to each host's `Stuck Tx`/`Late client prepare`
  lines with `grep`.
- [ ] **Step 2: Update the module guides listed above** (one or two lines each). Point `server/CLAUDE.md`'s
  diagnostics paragraph to the new doc.
- [ ] **Step 3: Run** `sbt test` (100 s timeout). Expected: pass.
- [ ] **Step 4: Run** `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoeba-disk`. Expected: both pass.
  Fix any break caused by the new trailing params or the demoted logging.
- [ ] **Step 5: Commit.** `git commit -m "Docs: diagnosing slow operations; module guides"`

---

## Order and dependencies

Task 3 comes first (Task 1 consumes `SlowOpPolicy`). Then Task 1, Task 2, Task 4 → 5 → 6, then 7, 8, 9, 10.
Task 9 can run any time after Task 2, but it goes after 7 so it does not fight the server edits.

# Slow-operation diagnostics: design

Date: 2026-12-11

## Intent

Aspen's unit and integration tests are solid, but full-system runs (real processes, real network) show
`HUNG Client Transaction` lines and unexplained delays in operations that should take milliseconds. The machine is
lightly loaded, with NVMe and no swap, so there is no legitimate reason for a slow read or transaction. Today the
logs cannot answer *why*: the per-operation output is noise, and the "hung" line carries only a transaction ID.

This work makes every process report, on its own, the state of any read or transaction that becomes slow, cheaply
enough to stay on all the time, and quietly enough that normal traffic produces no output. It also clears out log
noise and leftover debugging code. The next step after this work is running a full system to hunt slowdown bugs;
these reports are the tool for that hunt.

## Goals

- When a client read or transaction passes a slow threshold, its process logs a snapshot of that operation's current
  state: what it is waiting for, and from whom. While it stays slow, the snapshot repeats with backoff.
- An operation that finishes over the threshold logs one "completed slowly" line with its phase timings, so delays
  that resolve before a snapshot fires are still visible.
- Server-side reports cover the same ground for `Tx`, `TransactionDriver`, and reads parked behind locks, including
  who is blocking whom (contention), one level deep.
- Process-level detectors report stalls that belong to no single operation: JVM pauses, executor queueing delay, and
  network send-queue delay.
- Per-operation info logging is moved down to trace or deleted; dead `println`s and commented-out logging are removed;
  log levels become configurable.
- Every report line carries the transaction ID or read UUID, so each process's view can be found by grep.

## Non-goals

- A combined cross-process timeline for one operation (approach B below). Added later only if per-process reports
  prove insufficient.
- A per-operation event history (approach 2 below). Added later, behind a flag, only if snapshots prove insufficient
  to root-cause the issues found.
- Metrics export (Prometheus etc.), dashboards, distributed trace IDs.
- Fixing the hangs themselves, including the three open investigations in `Todo.txt`. This work builds the tool.

## Anti-goals (failure even if it "works")

- Any per-operation allocation, logging, or string building on the fast path. A fast operation costs a few `Long`
  field writes and nothing else (memory: no hot-path cost for rare cases).
- A log flood when the whole system stalls and thousands of operations go slow together. Output must stay bounded.
- Flaky tests. Report logic is tested with injected clocks, never real-time thresholds.
- Reports that need their own unbounded work, e.g. restoring an object and printing every key (what
  `debugLogStatus` does today).

## Constraints

- Server threading (`server/CLAUDE.md`): each piece of state has one owner thread. Server checks run where they
  already run, in the store heartbeat on the store's executor. Nothing blocks the control thread.
- Client drivers keep their own locks. Client slow checks run in one sweeper per client on one existing
  `BackgroundTaskManager` periodic task, scanning the in-flight maps `ReadManager` (`outstandingReads`) and
  `TransactionManager` (`transactions`) already keep. No new registration on the fast path, no thread per operation.
- Logging is scribe 3.19. The message argument must stay lazy so disabled trace lines cost nothing. The builder
  verifies scribe's laziness rather than assuming it, and wraps call sites only if needed.
- `cmdline`'s toolkit (`CommandLineProgram`, `ClientSession`) is shared with AmoebaFS and amoeba-disk and may not use
  `server`. Configuration added there must work for those programs. After public API changes: `sbt publishLocal`, then
  `sbt test` in both applications.
- Crash-only: no shutdown hooks or flush-on-exit logic.

## Approaches considered

Each process reports its own view (chosen) rather than gathering a combined timeline from every host. This is
enough because every host can tell independently that a transaction is old (each transaction carries an HLC start
timestamp), and matching IDs across log files is easy. Revisit if it proves insufficient.

How each process gathers detail about a slow operation:

1. **Snapshot when slow (chosen).** A cheap periodic check compares each in-flight operation's age with a threshold,
   then logs the operation's existing live state. A few fixed milestone timestamps give a "completed slowly" line.
   Fast-path cost is a handful of `Long` fields. It shows where an operation is stuck now, not the full history of
   how it got there.
2. **Per-operation event log, printed only if slow.** Records full history, but allocates per event on every
   operation. Deferred; the fallback if snapshots cannot root-cause what the hunt finds.
3. **Trace everywhere plus level config, filtered afterwards.** Free when off, but hangs are intermittent, so it is
   off when one happens, and the volume is unmanageable when it is on under load. Rejected as the primary tool;
   trace lines remain for targeted use.

## Design

### 1. One slow-op policy

A small `SlowOpPolicy` value in `common` (public, so applications can set it):

- `threshold`: when an operation counts as slow. Default **1 s** (decided; adjustable from the CLI).
- Repeat backoff while still slow: at threshold, then 2×, 4× … capped at 30 s between snapshots of one operation.
- `enabled`: when false, no snapshot checks and no completed-slowly lines. Milestone fields are still written (too
  cheap to gate).
- A per-tick report cap: one check pass logs at most `maxDetailed` full snapshots (oldest first, default 5), followed
  by one summary line counting the rest ("and 812 more slow transactions, oldest 14.2 s"). This is the flood guard.

Client: set in code through the `AspenClient` construction path, plus a CLI flag in `CommandLineProgram`; not in
`aspen-client-config.yaml` (builder's call). Host: a flag on `aspen host`. Existing server constants (`Tx.StuckReportAfter` 2 s,
`StuckReportEvery` 5 s) are replaced by the policy, and `StuckReportThrottle` becomes the policy's backoff throttle.

### 2. Client transactions

`ClientTransactionDriver` / `SimpleClientTransactionDriver` record milestones as `Long` nanos: driver created, first
prepares sent, first vote received, outcome known from votes, leader outcome received, completed. `TransactionImpl`
records when `commit()` was called, so the client-side preparation before the driver exists is a phase too.

- The client sweeper (Constraints) does the slow check, oldest first under the per-tick cap; it calls a
  `slowSnapshot(now)` on each driver past its backoff, which takes the driver's own lock. Age is measured from
  `commit()` on the local monotonic clock; time left before give-up uses the HLC start timestamp, as `pastGiveUp`
  does. The `***** HUNG Client Transaction` line in `tick()` is deleted and replaced by a snapshot: transaction ID, age, retransmit count, designated leader, objects (short form),
  per-store state (vote and how long ago, or no reply yet), whether the outcome is known from votes and only the
  leader's reply is missing, and time left before the horizon give-up.
- The existing give-up messages remain, with the same snapshot appended.
- Completed over the threshold: one line with phase durations
  (prep → sent → first vote → outcome known → leader outcome → delivered).

### 3. Client reads

`BaseReadDriver` already has `SlowReadMillis` (2 s) and logs stores holding committed locks. This becomes the policy
threshold. Milestones: started, first request sent, first response, threshold of matching responses reached,
completed.

- The slow check runs in the same client sweeper, over `ReadManager`'s outstanding reads: read UUID, object ID and type, comment, age, resend count,
  and per store: last reply (revision, lock summary via `lockSummary`, how long ago) or no reply.
- A new cheap summary on `ObjectReader`/`StoreState` replaces `debugLogStatus` in reports. It never restores the
  object or prints keys. `debugLogStatus` stays for explicit trace use only.
- Completed over the threshold: one line with phase durations and the stores that answered last.
- The test-only "HUNG READ" thread in `noErrorRecoveryReadDriver` uses the same snapshot.

### 4. Server side

Extend what exists; don't rebuild it.

- `Tx.reportIfStuck` / `TransactionDriver.reportIfStuck` move to the policy threshold and backoff, and fall under the
  per-tick cap of their store heartbeat. Server age stays measured from the store's local receipt (`startNanos`), as
  now; HLC-based lateness stays with the late-prepare warning. Tests that depend on the old 2 s / 5 s timing are
  updated.
- Contention: when a stuck `Tx` is `Waiting on` or `Awaiting commits of` other transactions, the report adds each
  blocker's age and short state (locked / committing / resolution), looked up in `frontend.transactions`, one level
  deep. A stuck `Tx` that holds locks adds how many transactions are waiting on it.
- Completed slowly: `Tx` records milestones (prepare received, vote cast, outcome learned, commit applied, backend
  commit done). A `Tx` that finishes over the threshold logs one phase-timing line.
- Parked reads: a read parked behind locks for longer than the threshold is logged once with the blocking
  transactions, checked in the heartbeat alongside `expireParkedReads`.
- `AbortVoteReport`, `BackendTiming`, `FinalizationStallReport`, and the late-prepare and late-outcome warnings stay
  as they are.

### 5. Process-level stall detectors

These answer "the operation waited, but why?" when no single operation's state explains it. All are low volume and
on whenever the slow-op policy is enabled. Ownership (builder's call): `aspen host` starts the pause detector, GC
listener, and probes for its control thread, store mailboxes and network; each `AspenClient` starts probes for its
own execution context and timer, and the pause detector and GC listener once per JVM (a process-wide singleton, so
a host with an embedded client runs one). A probe's periodic submit runs on the owner's existing timer (the host's
control-thread scheduling, the client's `BackgroundTaskManager`); the probe runnable itself runs on the probed
executor and only reads a timestamp and, rarely, logs, so it does not break single-owner rules. Test fixtures
(`LockstepThreading`, `TestNetwork`) leave detectors and probes off; their logic is unit-tested with injected time.

- **JVM pause detector:** one daemon thread per process sleeps on a short fixed period and logs when it wakes much
  later than asked (default report at ≥ 200 ms overshoot), plus a GC MXBean notification listener that logs GC pauses
  over the same bound. These catch GC, safepoint, and whole-host stalls.
- **Executor lag probes:** periodically submit a timestamped no-op to the control thread, each store mailbox, the
  client's execution context, and the `BackgroundTaskManager` timer. Log the executor's name when its queueing delay
  passes a bound (default 100 ms), rate-limited per executor.
- **Network send-queue delay:** in the QUIC plugin, measure the time from a message being handed to the plugin to its
  being written to the stream, and log destinations where that passes the bound, rate-limited. The builder
  identifies the measurement points (send budget, stream backlog; see `quic/CLAUDE.md`). Message arrival lateness
  on servers is already covered by the late-prepare warning, which uses the transaction's HLC start time.

### 6. Cleanup

- Per-operation info lines move to trace, or are deleted where they add nothing: `BaseReadDriver` begin and success
  lines, `TransactionDriver` "Driving transaction to completion", `TransactionImpl` `TX SUCCESS` / `TX FAILURE`
  (the latter stays at debug without its stack).
- Delete the per-transaction stack capture in `TransactionImpl` (`common.util.getStack`), along with `printStack` /
  `getStack` if nothing else uses them.
- Delete the `println`s in `WeightedSelector`, the commented-out `println` and logging lines (e.g.
  `AllocationFinalizationAction`, `TransactionDriver`, `BaseReadDriver`), and `printState`'s `println` default.
- Systematic sweep of all ~460 info/warn lines in `server`, `client`, `common` and `compute`, by this rule:
  - **info:** rare lifecycle events (host/device/store start, move, transfer, rebuild)
  - **warn / error:** anomalies
  - **debug:** per-operation events on rare paths
  - **trace:** per-operation events on normal paths

  Anything that can fire per read, per transaction, or per message at info or warn is demoted or rate-limited. The
  plan gives the rule and a per-file checklist; the exact line list is produced during execution. Tests asserting on
  demoted lines (about ten suites use `LogCapture`) are updated in the same step.
- Log level configuration: `configureLogging` in `cmdline` stops forcing Trace. It takes a default level (info) and
  per-package overrides, from CLI flags shared by `aspen` and `CommandLineProgram`-based programs (e.g.
  `--log-level=info --log-level=io.github.aspen_ddp.aspen.client.internal.read=trace`). Tests keep
  `TestLoggingConfig`.

### 7. Testing

- Unit tests with injected clocks: backoff schedule, per-tick cap and summary line, completed-slowly phase math,
  snapshot contents (via `LogCapture`).
- Integration (TestNetwork): a transaction with one store's messages dropped produces a client snapshot naming that
  store as silent; a read behind a held lock produces client and server reports naming the lock holder; a fast
  workload produces no slow-op lines.
- Pause detector and lag probe logic tested with injected time, not real sleeps.
- All within the suite's speed and reliability rules (`CLAUDE.local.md`).

### 8. Docs

- Update the module guides touched: `client/internal`, `server/transaction`, `server/store`, `server`, `quic`,
  `cmdline` notes.
- Add `docs/diagnosing-slow-operations.md`: every report line, what each field means, and how to follow one
  transaction across client and host logs by ID.

## Decided

- Default slow threshold 1 s for all operation kinds, for the near term.
- AmoebaFS and amoeba-disk output may change: their programs default to info, and slow-op reports and detectors are
  on in their clients by default.

## Calls made (builder's, open to correction)

- Pause detector 200 ms; lag probes 100 ms.
- One client sweeper over the existing in-flight maps, for the per-tick cap.
- Detector ownership: host starts its own; each client probes its own executors; one JVM-wide pause detector and GC
  listener; off in test fixtures.
- `SlowOpPolicy` set in code and CLI, not in `aspen-client-config.yaml`.
- Server stuck reports move from 2 s / every 5 s to the shared policy.
- Process-level detectors and QUIC send-queue measurement are in scope, because "store 3 never replied" is only
  actionable if you can tell a busy executor, a JVM pause, and a slow network apart.
- `TX FAILURE` stays at debug without its stack.

## Left to the builder

- Exact names and signatures, and where `SlowOpPolicy` lives in client configuration.
- The precise milestone set per driver, as long as each phase between them is distinguishable.
- QUIC measurement points.
- Whether scribe's laziness needs call-site wrapping.

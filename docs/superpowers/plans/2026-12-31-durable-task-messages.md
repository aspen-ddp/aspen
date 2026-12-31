# Messages to Running System Tasks: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A message to a system task goes only to the host running it, and replaces the gossip wake-ups.

**Architecture:** A sender addresses a task by id. `SystemTaskExecutorService` forwards the message to the host it assigned
the task to, and that host's `SystemTaskRunner` hands it to the task. Pools and pool groups record their task's id.

**Tech Stack:** Scala 3, ScalaPB (`codec.proto`), ScalaTest on `IntegrationTestSuite`/`TestNetwork`.

**Spec:** `docs/superpowers/specs/2026-12-31-durable-task-messages-design.md`

## Global Constraints

- Work and commit on aspen's local `main`. Nothing is pushed. Every commit builds and passes its tests.
- Messages are best effort: never queued or resent. The 2-minute and 30-second polls stay.
- Content is limited to 8 KiB (8192 bytes).
- `sendSystemTaskMessage` and `DurableTaskMessageReceiver` are public. The new network message is not for applications.
- Existing persisted data is not converted.
- Tests wait on events, never on fixed sleeps. A full `sbt test` gets 100 seconds.
- Paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/`; tests are in the same package under `src/test`.

## Review Focus

- A message for a task that has just finished: dropped, with no error and no restart of the task. Task 1.
- A task whose `receiveMessage` throws: it keeps running and gets later messages. Task 1.
- No host has claimed the service: sending returns normally and sends nothing. Task 1.
- A migration retargeted midway: landed stores still message the running task, because its id is kept. Task 2.
- The pool group can't be read when a migration ends: the migration still completes. Task 2.

---

### Task 1: Send a message to a running system task

**Files:**
- Create `compute/DurableTaskMessageReceiver.scala`.
- Modify `codec.proto`, `common/network/{Message,Codec}.scala`, `common/network/implementations/quic/QuicMessageCodec.scala`,
  `compute/systemtask/{SystemTaskMessage,SystemTaskExecutorService,SystemTaskRunner}.scala`, `client/AspenClient.scala`,
  `client/internal/BaseAspenClient.scala`, `server/Host.scala`, `server/host/HostServices.scala`, `common/network/CLAUDE.md`.
- Test `SystemTaskRunnerSuite`, `SystemTaskExecutorServiceSuite`, `HostSystemTaskSuite`, `QuicMessageCodecSuite`.

**Produces:**
- `trait DurableTaskMessageReceiver { def receiveMessage(content: Array[Byte]): Unit }`, mixed into a `DurableTask`
- `AspenClient.sendSystemTaskMessage(taskId: UUID, content: Array[Byte]): Unit`
- `MessageForSystemTask(taskId: UUID, content: Array[Byte]) extends SystemTaskMessage`, with `MaxContentSize = 8192`
- `DeliverSystemTaskMessage(toHost: HostId, fromClient: ClientId, taskId: UUID, content: Array[Byte]) extends HostMessage`
- `SystemTaskRunner.receive(msg: DeliverSystemTaskMessage): Unit`

Both case classes compare `content` by value, as `ServiceMessage` does.

- [ ] Write failing runner tests, with a never-completing test task that records its messages per client:
  - A running task gets the content unchanged.
  - A task without the trait, and an unknown task id, ignore a message without error.
  - A task that throws on its first message still gets the second.
  - A message to a completed `CountingSystemTask` changes nothing, and the registry stays empty.
- [ ] Write failing service tests:
  - With the service claimed and a task dispatched, a sent message is captured as one `DeliverSystemTaskMessage` to that host.
  - An unknown task id is forwarded nowhere.
  - With a second host and a 300 ms stall timeout, resend until a delivery goes to a host other than the first one assigned.
  - With the service unclaimed, sending returns and nothing is captured. 8192 bytes are accepted and 8193 refused with
    `IllegalArgumentException`.
- [ ] Write a failing `HostSystemTaskSuite` test: a `Host` given `DeliverSystemTaskMessage` passes it to its running task.
- [ ] Add `DeliverSystemTaskMessage` to the `QuicMessageCodecSuite` samples, and a `SystemTaskMessage` round trip.
- [ ] Run `sbt 'testOnly *SystemTask* *QuicMessageCodecSuite'`: they fail, at first because the new types don't exist.
- [ ] Implement:
  - `sendSystemTaskMessage` checks the size, copies the content and uses `sendServiceMessage`. Every failure, thrown or
    in the future, is logged at debug.
  - The service looks up `tracking(taskId).assignedHost` under its lock and sends outside it.
  - The runner calls `receiveMessage` outside its lock and logs a `NonFatal` error as a warning.
  - Dropped messages are logged at debug by whoever drops them.
- [ ] In the scaladoc of the trait and the send call, state: any thread, may repeat, may be lost, send after commit. Only system
  tasks receive messages, not those of a `SimpleTaskExecutor`. A process about to exit may lose what it just sent.
- [ ] Run the same suites, then `sbt test`: all pass. Commit `System tasks: messages to a running task`.

### Task 2: Use messages for migrations and pool group updates

**Files:**
- Create `common/metadata/management/TaskRecheck.scala`. Delete `compute/systemtask/SystemTaskWakeup.scala`.
- Modify `codec.proto`, `Codec.scala`, `common/metadata/{StoragePoolState,StoragePoolGroupState}.scala`,
  `common/metadata/management/{MigratePoolToSetDurableTask,UpdatePoolGroupDurableTask}.scala`, `compute/DurableTask.scala`,
  `SystemTaskRunner.scala`, `BaseAspenClient.scala`, `AspenClient.scala` (scaladoc), `server/host/DeviceMetadata.scala`,
  `server/store/Bootstrap.scala`, `cmdline/Main.scala`, `common/metadata/CLAUDE.md`.
- Test `MigratePoolToSetSuite`, `UpdatePoolGroupSuite`, `CommittedUnknownRetrySuite`, `CodecRoundTripSuite`, `MainSuite`,
  `IntegrationTestSuite`, and the suites that build a `Migration` or read `updateTaskRunning`.

**Consumes:** everything Task 1 produces.

**Produces:**
- `StoragePoolState.Migration(targetSet: StorageDeviceSetId, status: MigrationStatus, taskId: UUID)`
- `StoragePoolGroupState.updateTask: Option[UUID]`, in place of `updateTaskRunning`
- `prepareSystemTask(client, poolId, taskId: UUID)` and `prepareSystemTask(client, groupId, taskId: UUID)`
- `TaskRecheck.DefaultPeriod` (5 seconds) and `TaskRecheck.soon(recheckPeriod, pollPeriod)`, moved unchanged
- In `IntegrationTestSuite`: `claimSystemTaskService(): Future[Unit]`, which marks the service as owned by the bootstrap host
  without running it, and `takeSystemTaskMessages(): List[UUID]`, the task ids of the captured messages

- [ ] Write failing tests:
  - `migratePoolToSet` records the id of the task it enrolled. A retarget keeps it. A migration after a completed one gets a
    new id.
  - A pool group change with pools sets `updateTask` to the enrolled task's id. A second change keeps it, the task's end
    clears it, and with no pools it stays `None`.
  - Switch the three wake-up tests to messages: a landed store messages the migration's task only while the pool is
    migrating, and both tasks finish with a one-hour poll. Feed them through `receiveMessage(Array())`.
  - The end of a migration messages the group's `updateTask`, and sends nothing when it is `None`.
  - If reading the pool group fails at that point, the migration still completes.
  - A migration from start to finish leaves `takeCapturedClientGossip()` empty.
  - Round trips cover `Migration.taskId`, and `updateTask` both set and `None`.
- [ ] Run `sbt 'testOnly *MigratePoolToSetSuite *UpdatePoolGroupSuite *CommittedUnknownRetrySuite *CodecRoundTripSuite *MainSuite'`:
  they fail.
- [ ] Implement:
  - Write the task id in the same transaction that enrolls the task.
  - `announceRepointed` sends an empty message to `migration.taskId` if the migration is `InProgress`.
  - `markComplete` finishes the task without waiting for the message. It then reads the group and sends to `updateTask`.
  - Both tasks mix in the trait, and `receiveMessage` does what `onWakeup` did, without the subject check.
  - Remove `DurableTask.onWakeup`, the runner's gossip listener and `SystemTaskWakeup`.
  - `show-pool-group` prints `running` or `not running` as now.
- [ ] Existing assertions on a whole `Migration` compare its target and status, plus the id where the test is about the task.
- [ ] Run `grep -rnE 'SystemTaskWakeup|onWakeup|updateTaskRunning' src docs --exclude-dir=superpowers`: no matches.
- [ ] Update the wake-up and `updateTaskRunning` paragraphs in `common/metadata/CLAUDE.md`.
- [ ] Run the suites, then `sbt test`: all pass. Commit `Migrations and pool group updates: messages instead of gossip`.

### Task 3: Check everything together

- [ ] Run the `*SystemTask*`, migration, pool group and `CommittedUnknownRetrySuite` tests 10 times under CPU load: no failures.
- [ ] Run `sbt publishLocal`, which replaces the local Aspen the applications build against.
- [ ] Run `sbt test` in amoebafs and amoebadisk: all pass. If one needs a change, report it before committing there.
- [ ] Search the other applications for `updateTaskRunning`, `Migration(` and `onWakeup`, and report any use.
- [ ] Copy this plan to `docs/superpowers/plans/2026-12-31-durable-task-messages.md` and commit it.
- [ ] Have a fresh reviewer check the whole change against the spec, and fix what it finds.

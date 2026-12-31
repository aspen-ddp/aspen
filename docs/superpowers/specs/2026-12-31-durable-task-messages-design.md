# Messages to running system tasks

Status: approved and implemented

## Why

A pool's migration task and a pool group's update task are woken by client gossip (`SystemTaskWakeup`), which goes to
every host and client although only one host runs the task. A message should go only where it is needed.

## Goals and non-goals

- A system task can opt in to receiving messages, and anyone who knows its task id can send it one.
- The migration task and the pool group's update task use this, and `SystemTaskWakeup` is deleted.
- Not included: tasks run by a client (`SimpleTaskExecutor`). None needs messages yet.
- Not included: reliable delivery. A message only makes a task do sooner what its polling would do anyway.

## Approaches

1. **A TKVL from task id to host or client endpoint** (first proposal). Senders contact the task directly, and client-run
   tasks are covered. Costs a write whenever a task starts, moves or finishes, and removal of what crashed clients leave.
2. **Forwarding by `SystemTaskExecutorService`** (chosen). The service already assigns every system task to a host and
   remembers which. No location is stored, so none goes stale in storage. Costs one more hop, and messages are lost
   while the service changes hosts.
3. **Gossip** (today). Reaches everyone.

The trait and the send call do not mention hosts, so approach 1 could replace the forwarding later without changing them.

## Design

    sender --ServiceMessage(SystemTaskMessage)--> SystemTaskExecutorService --HostMessage--> SystemTaskRunner --> task

**Receiving.** `compute.DurableTaskMessageReceiver`, a trait a `DurableTask` mixes in, has
`receiveMessage(content: Array[Byte]): Unit`. It may be called on any thread, repeatedly, and in any order. The runner
catches and logs what it throws. `DurableTask.onWakeup` is removed.

**Sending.** `AspenClient.sendSystemTaskMessage(taskId: UUID, content: Array[Byte]): Unit` is public, like the other send
calls. It returns at once and reports no delivery failure. Content over 8 KiB is refused with `IllegalArgumentException`,
as for gossip and client messages. To announce a change, send after its transaction commits.

**Forwarding.** `SystemTaskMessage` gains a case with the task id and content. The service looks the task up in its
tracking map and sends the assigned host a new `HostMessage`. The runner there passes it on if it runs the task and the
task mixes in the trait.

**When a message is dropped** (logged at debug, never queued):
- The service does not track the task: it has finished, is just being dispatched, or the service has just moved.
- The assigned host does not run the task. A starting task reads the current state anyway.
- Two instances of a task can run for a while after a reassignment. Only the one the service last assigned gets
  messages. Either can do the work, and the other still polls.

**Task ids.** Senders know the pool or pool group, not the task, so their states record it:
- `StoragePoolState.Migration` gains `taskId`. A retarget keeps the id, since it keeps the running task.
- `StoragePoolGroupState.updateTaskRunning: Boolean` becomes `updateTask: Option[UUID]`, set and cleared where the flag
  is now. `show-pool-group` prints the same as before.

Both are written in the transaction that enrolls the task. This changes the persisted format; existing systems are not
converted.

**Switching the two tasks.**
- The host that receives a store of a pool with a migration in progress messages that migration's `taskId`.
- A completed migration reads its pool group and messages `updateTask`, if set. A failed read is only logged.
- The content is empty: the message means "look now". Both tasks react as today, with a pass at once and another 5 s
  later. Their polls and the 5 s recheck while stores catch up are unchanged. The recheck constants move out of
  `SystemTaskWakeup`.

## Tests

- A message reaches a running task that mixes in the trait, through the service, also when both are on one host.
- It is ignored, without error, by a task without the trait, for an unknown task, and by a host not running the task.
- A `receiveMessage` that throws harms neither the runner nor the task. Oversized content is refused.
- After a reassignment, messages go to the new host.
- A migration and a pool group update finish on messages alone, with the poll set to an hour (today's tests, switched).
- A retarget keeps the task id, a new migration gets a new one, and a pool group's id is cleared when its task finishes.
- No client gossip is sent by a migration.
- Codec round trips for the new and changed messages and states.

Afterwards: `common/metadata/CLAUDE.md` and `common/network/CLAUDE.md` are updated, then `sbt publishLocal`, and
`sbt test` in amoebafs and amoebadisk.

## Left to the builder

Names of the new messages and their protobuf fields, and where the recheck constants go.

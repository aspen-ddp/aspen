package io.github.aspen_ddp.aspen.compute

/** Mixed into a [[DurableTask]] that wants messages while it runs (`AspenClient.sendSystemTaskMessage`).
  *
  * Only system tasks get messages (`AspenClient.createSystemDurableTask`). A task run by a
  * `compute.impl.SimpleTaskExecutor` never gets any.
  *
  * Best-effort: a message can be lost, for one while the task is being started or moves to another host, and nobody is
  * told. So use messages only to do sooner what the task would do anyway, by polling for one.
  */
trait DurableTaskMessageReceiver:

  /** Called for each message that reaches this task, on any thread, possibly on several at once. A message can come more
    * than once, and messages can come in another order than they were sent. It must not block. What it throws is logged,
    * and does not end the task.
    */
  def receiveMessage(content: Array[Byte]): Unit

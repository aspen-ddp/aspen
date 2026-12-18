package io.github.aspen_ddp.aspen.compute

import java.util.UUID

import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}

import scala.concurrent.Future
import scala.language.implicitConversions

object DurableTask {
  val TaskTypeKey = Key(0xFF) // Corresponds to TaskType UUID

  val ReservedFromKeyId = 0xF0

  val IdleTaskType = new UUID(0,0)
  // Make a TaskGroup must be able to immediately start task (cause it returns a handle to result)
  // Could make one in terms of remote executor + tcp connection or via insert task and poll for
  // result
  // Ultimately need a UUID based tree similar to object allocators?
}

trait DurableTask {

  val taskPointer: DurableTaskPointer

  def completed: Future[Option[AnyRef]]

  /** Begins the task's work. Executors call it once, after `DurableTaskFactory.createTask` returns. A task class that
    * may be subclassed must start here, not in its constructor: work started there may run on another thread before
    * a subclass's constructor has set its fields
    */
  def start(): Unit = ()

  @volatile protected var isStopped: Boolean = false

  final def stop(): Unit =
    isStopped = true
    onStop()

  protected def onStop(): Unit = ()
}

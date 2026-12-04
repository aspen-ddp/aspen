package io.github.aspen_ddp.aspen.compute

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import scala.concurrent.{ExecutionContext, Future}

/** Another process finished this task. Its object was freed, and may hold another task by now */
class TaskSuperseded extends Exception("Another process finished this task")

/** Which task an object holds. Task objects are reused, and two processes can run the same task: one that starts up
  * resumes every pending task, also those a live process is running. So each copy must tell its own task from a later
  * one in the same object. Only an enrollment writes the task type's key, so the key's revision names the enrollment.
  *
  * @param typeRevision the revision of the type's key when the task was instantiated
  */
class TaskEnrollment(client: AspenClient, pointer: DurableTaskPointer, typeRevision: Option[ObjectRevision]):

  def isCurrent(kvos: KeyValueObjectState): Boolean = typeRevision == TaskEnrollment.typeRevision(kvos.contents)

  /** Fails with TaskSuperseded if the object no longer holds this task */
  def requireCurrent()(using ExecutionContext): Future[Unit] =
    client.read(pointer.kvPointer).map(isCurrent).recover:
      case e: InvalidObject if e.provesDeletion => false
    .map: current =>
      if !current then throw new TaskSuperseded

object TaskEnrollment:
  /** The enrollment of the task instantiated from `state`, its object's contents */
  def apply(client: AspenClient, pointer: DurableTaskPointer, state: Map[Key, ValueState]): TaskEnrollment =
    new TaskEnrollment(client, pointer, typeRevision(state))

  private def typeRevision(state: Map[Key, ValueState]): Option[ObjectRevision] =
    state.get(SimpleTaskExecutor.TaskTypeKey).map(_.revision)

package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskMessageReceiver, DurableTaskPointer, TaskExecutor}

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.Future

/** Never completes. Records the messages its instances get, by client: suites run in parallel */
object MessageRecordingTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("0b9e5f0d-6c0f-4a43-9f3a-2d1d53a3c5b8")

  /** A message that `receiveMessage` records and then throws on */
  val Poison: List[Byte] = List(66, 6)

  private val messages = new ConcurrentHashMap[AspenClient, List[List[Byte]]]()

  /** Oldest first */
  def received(client: AspenClient): List[List[Byte]] = messages.getOrDefault(client, Nil)

  def createTask(client: AspenClient, pointer: DurableTaskPointer, revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState], taskExecutor: TaskExecutor): DurableTask =
    new DurableTask with DurableTaskMessageReceiver:
      val taskPointer: DurableTaskPointer = pointer
      def completed: Future[Option[AnyRef]] = Future.never
      def receiveMessage(content: Array[Byte]): Unit =
        messages.merge(client, List(content.toList), _ ++ _)
        if content.toList == Poison then throw new Exception("test")


/** Never completes, and receives no messages */
object DeafTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("0b9e5f0d-6c0f-4a43-9f3a-2d1d53a3c5b9")

  def createTask(client: AspenClient, pointer: DurableTaskPointer, revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState], taskExecutor: TaskExecutor): DurableTask =
    new DurableTask:
      val taskPointer: DurableTaskPointer = pointer
      def completed: Future[Option[AnyRef]] = Future.never

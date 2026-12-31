package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, RegisteredTypeFactory}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{ClientGossip, DeliverSystemTaskMessage, ExecuteSystemTask}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, ServiceEntry, TaskExecutor}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, MILLISECONDS}

/** Never completes. Records the wake-ups its instances get, by client: suites run in parallel */
object WakeupRecordingTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("0b9e5f0d-6c0f-4a43-9f3a-2d1d53a3c5b7")

  private val subjects = new java.util.concurrent.ConcurrentHashMap[AspenClient, Set[UUID]]()

  def woken(client: AspenClient): Set[UUID] = subjects.getOrDefault(client, Set())

  def createTask(client: AspenClient, pointer: DurableTaskPointer, revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState], taskExecutor: TaskExecutor): DurableTask =
    new DurableTask:
      val taskPointer: DurableTaskPointer = pointer
      def completed: Future[Option[AnyRef]] = Future.never
      override def onWakeup(subject: UUID): Unit = subjects.merge(client, Set(subject), _ ++ _)


class SystemTaskRunnerSuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] = 
    List(CountingSystemTask, WakeupRecordingTask, MessageRecordingTask, DeafTask)

  private def serviceStatePtr(): Future[io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer] =
    given ExecutionContext = executionContext
    val servicesTkvl = TieredKeyValueList(client,
      KVObjectRootManager(client, Radicle.ServicesTreeKey, Radicle.pointer))
    servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID)).map: vs =>
      ServiceEntry.decode(vs.get.value.bytes).statePointer

  private def pollUntil(cond: () => Future[Boolean], timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      cond().flatMap: ok =>
        if ok then Future.unit
        else if System.nanoTime() > deadline then Future.failed(new AssertionError("timed out"))
        else
          val p = Promise[Unit]()
          client.backgroundTaskManager.schedule(Duration(50, MILLISECONDS))(p.success(()))
          p.future.flatMap(_ => loop())
    loop()

  atest("runner executes an assigned task to completion and removes it from the registry"):
    given ExecutionContext = executionContext
    for
      statePtr <- serviceStatePtr()
      // Enroll a task that completes after 2 bumps.
      _ <- client.createSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(2))
      enrolled <- SystemTaskServiceState.scan(client, statePtr)
      (taskId, taskStatePtr) = enrolled.head
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      _ = runner.receive(ExecuteSystemTask(HostId.BootstrapHostId, client.clientId, taskId, taskStatePtr))
      _ <- pollUntil(() => SystemTaskServiceState.scan(client, statePtr).map(_.isEmpty),
                     Duration(5000, MILLISECONDS))
      finalScan <- SystemTaskServiceState.scan(client, statePtr)
    yield
      runner.shutdown()
      finalScan shouldBe empty

  atest("a running task hears wake-ups, both those of this host and those of others"):
    given ExecutionContext = executionContext
    val local = UUID.randomUUID()
    val remote = UUID.randomUUID()
    for
      statePtr <- serviceStatePtr()
      _ <- client.createSystemDurableTask(WakeupRecordingTask.typeUUID, Map())
      (taskId, taskStatePtr) <- SystemTaskServiceState.scan(client, statePtr).map(_.head)
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      _ = runner.receive(ExecuteSystemTask(HostId.BootstrapHostId, client.clientId, taskId, taskStatePtr))
      // Sent until heard: the task starts some time after the message
      _ <- pollUntil(() =>
             SystemTaskWakeup.send(client, local)
             Future.successful(WakeupRecordingTask.woken(client).contains(local)),
             Duration(60000, MILLISECONDS))
      _ = client.receiveClientGossip(ClientGossip(UUID.randomUUID(), SystemTaskWakeup.MessageType, Array[Byte](1)))
      _ = client.receiveClientGossip(ClientGossip(UUID.randomUUID(), SystemTaskWakeup.MessageType, uuid2byte(remote)))
      _ <- pollUntil(() => Future.successful(WakeupRecordingTask.woken(client).contains(remote)),
             Duration(60000, MILLISECONDS))
    yield
      runner.shutdown()
      net.takeCapturedClientGossip().map(_.messageType).toSet should be(Set(SystemTaskWakeup.MessageType))
      WakeupRecordingTask.woken(client) should be(Set(local, remote))

  /** Enrolls a task and has `runner` run it. Results in the task's id */
  private def run(runner: SystemTaskRunner, taskType: DurableTaskFactory,
                  state: Map[Key, Array[Byte]] = Map()): Future[UUID] =
    given ExecutionContext = executionContext
    for
      before <- SystemTaskServiceState.scan(client, runner.serviceStatePtr)
      _ <- client.createSystemDurableTask(taskType.typeUUID, state)
      after <- SystemTaskServiceState.scan(client, runner.serviceStatePtr)
      (taskId, taskStatePtr) = after.filterNot(t => before.exists(_._1 == t._1)).head
      _ = runner.receive(ExecuteSystemTask(HostId.BootstrapHostId, client.clientId, taskId, taskStatePtr))
    yield taskId

  private def message(taskId: UUID, content: List[Byte]) =
    DeliverSystemTaskMessage(HostId.BootstrapHostId, client.clientId, taskId, content.toArray)

  /** Sends until heard: the task starts some time after it is assigned */
  private def sendUntilHeard(runner: SystemTaskRunner, taskId: UUID, content: List[Byte]): Future[Unit] =
    pollUntil(() =>
      runner.receive(message(taskId, content))
      Future.successful(MessageRecordingTask.received(client).contains(content)),
      Duration(60000, MILLISECONDS))

  atest("a running task gets its messages, also after it threw on one"):
    given ExecutionContext = executionContext
    for
      statePtr <- serviceStatePtr()
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      taskId <- run(runner, MessageRecordingTask)
      _ <- sendUntilHeard(runner, taskId, List(1, 2, 3))
      before = MessageRecordingTask.received(client)
      _ = runner.receive(message(taskId, MessageRecordingTask.Poison))
      _ = runner.receive(message(taskId, Nil))
    yield
      runner.shutdown()
      MessageRecordingTask.received(client) should be(before ++ List(MessageRecordingTask.Poison, Nil))

  atest("messages to an unknown task and to one that receives none are ignored"):
    given ExecutionContext = executionContext
    for
      statePtr <- serviceStatePtr()
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      deafId <- run(runner, DeafTask)
      taskId <- run(runner, MessageRecordingTask)
      _ <- sendUntilHeard(runner, taskId, List(1))
      _ = runner.receive(message(UUID.randomUUID(), List(2)))
      _ = runner.receive(message(deafId, List(3)))
      _ = runner.receive(message(taskId, List(4)))
    yield
      runner.shutdown()
      MessageRecordingTask.received(client).filterNot(_ == List(1)) should be(List(List(4)))

  atest("a message to a task that has finished does not start it again"):
    given ExecutionContext = executionContext
    for
      statePtr <- serviceStatePtr()
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      taskId <- run(runner, CountingSystemTask, CountingSystemTask.initialState(1))
      _ <- pollUntil(() => SystemTaskServiceState.scan(client, statePtr).map(_.isEmpty), Duration(60000, MILLISECONDS))
      _ = runner.receive(message(taskId, List(1)))
      _ <- waitForTransactionsToComplete()
      enrolled <- SystemTaskServiceState.scan(client, statePtr)
    yield
      runner.shutdown()
      enrolled shouldBe empty

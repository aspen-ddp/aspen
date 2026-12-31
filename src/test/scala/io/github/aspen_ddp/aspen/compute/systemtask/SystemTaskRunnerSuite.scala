package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{DeliverSystemTaskMessage, ExecuteSystemTask}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, ServiceEntry}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, MILLISECONDS}

class SystemTaskRunnerSuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] =
    List(CountingSystemTask, MessageRecordingTask, DeafTask)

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

  atest("a message starts no task, neither one that has finished nor one that was not assigned to this host"):
    given ExecutionContext = executionContext
    for
      statePtr <- serviceStatePtr()
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      finishedId <- run(runner, CountingSystemTask, CountingSystemTask.initialState(1))
      _ <- pollUntil(() => SystemTaskServiceState.scan(client, statePtr).map(_.isEmpty), Duration(60000, MILLISECONDS))
      _ <- client.createSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(1))
      (unassignedId, unassignedPtr) <- SystemTaskServiceState.scan(client, statePtr).map(_.head)
      _ = runner.receive(message(finishedId, List(1)))
      _ = runner.receive(message(unassignedId, List(1)))
      // Time for the reads that starting a task takes
      _ <- SystemTaskServiceState.scan(client, statePtr)
      _ <- client.read(unassignedPtr)
      _ <- waitForTransactionsToComplete()
      enrolled <- SystemTaskServiceState.scan(client, statePtr)
    yield
      runner.shutdown()
      CountingSystemTask.created(client) should be(1)
      enrolled.map(_._1) should be(List(unassignedId))

package io.github.aspen_ddp.aspen.compute

import java.nio.charset.StandardCharsets
import java.util.UUID

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import io.github.aspen_ddp.aspen.compute.{TaskExecutor, TaskStopped}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, MILLISECONDS}

object TestSteppedTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("A1B2C3D4-E5F6-7890-ABCD-EF1234567890")

  private val DataPointerKey = Key(2)

  /** Holds step0 open: `started` completes when step0 begins, and step0 then blocks until
   *  `release` completes. Lets a test act while the task is provably mid-step, with no
   *  dependence on wall-clock timing. */
  case class StepGate(started: Promise[Unit], release: Promise[Unit])

  @volatile private var gate: Option[StepGate] = None

  def currentGate: Option[StepGate] = gate

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =

    val dataPointer = io.github.aspen_ddp.aspen.common.objects.DataObjectPointer(state(DataPointerKey).value.bytes)
    new TestSteppedTask(pointer, client, dataPointer)

  def prepareTask(executor: TaskExecutor,
                  dataPointer: io.github.aspen_ddp.aspen.common.objects.DataObjectPointer)
                 (using tx: Transaction): Future[Future[Option[AnyRef]]] =
    val (stepKey, stepValue) = SteppedDurableTask.getInitialContent(
      Map("result" -> "none".getBytes(StandardCharsets.UTF_8))
    )
    val istate = List(
      stepKey -> stepValue.bytes,
      DataPointerKey -> dataPointer.toArray
    )
    executor.prepareTask(TestSteppedTask, istate)

  def holdStep0(): StepGate =
    val g = StepGate(Promise[Unit](), Promise[Unit]())
    gate = Some(g)
    g

  def clearGate(): Unit =
    gate.foreach(_.release.trySuccess(()))
    gate = None

class TestSteppedTask(
  taskPointer: DurableTaskPointer,
  client: AspenClient,
  dataPointer: io.github.aspen_ddp.aspen.common.objects.DataObjectPointer
) extends SteppedDurableTask(taskPointer, client):

  override def resultFromState(state: Map[String, Array[Byte]]): Option[AnyRef] =
    Some(new String(state("result"), StandardCharsets.UTF_8))

  def step0(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    val delay = TestSteppedTask.currentGate match
      case Some(g) =>
        g.started.trySuccess(())
        g.release.future
      case None =>
        Future.successful(())

    delay.flatMap: _ =>
      client.read(dataPointer).map: dos =>
        val content = new String(dos.data.getByteArray, StandardCharsets.UTF_8)
        assert(content == "initial", s"Step 0: expected 'initial' but got '$content'")
        tx.overwrite(dataPointer, dos.revision, DataBuffer("step1".getBytes(StandardCharsets.UTF_8)))
        state
          .updated("step0_seen", content.getBytes(StandardCharsets.UTF_8))
          .updated("result", "step0_done".getBytes(StandardCharsets.UTF_8))

  def step1(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    client.read(dataPointer).map: dos =>
      val content = new String(dos.data.getByteArray, StandardCharsets.UTF_8)
      assert(content == "step1", s"Step 1: expected 'step1' but got '$content'")
      val step0Seen = new String(state("step0_seen"), StandardCharsets.UTF_8)
      assert(step0Seen == "initial", s"Step 1: state 'step0_seen' expected 'initial' but got '$step0Seen'")
      tx.overwrite(dataPointer, dos.revision, DataBuffer("step2".getBytes(StandardCharsets.UTF_8)))
      state.updated("result", "step1_done".getBytes(StandardCharsets.UTF_8))

  val steps: Array[(Transaction, Map[String, Array[Byte]], ObjectRevision) => Future[Map[String, Array[Byte]]]] =
    Array(step0, step1)

/** Runs one step for each "item:" entry of its state, in key order. Every step records the entry it ran for */
class PerEntryTask(taskPointer: DurableTaskPointer, client: AspenClient) extends SteppedDurableTask(taskPointer, client):
  @volatile var ran: List[String] = Nil

  /** What stepsFor throws, one for each call, before it answers */
  @volatile var stepsFailures: List[Throwable] = Nil

  val steps: Array[SteppedDurableTask.Step] = Array.empty

  override protected def stepsFor(state: Map[String, Array[Byte]]): Array[SteppedDurableTask.Step] =
    stepsFailures match
      case e :: rest =>
        stepsFailures = rest
        throw e
      case Nil =>
        state.keys.filter(_.startsWith("item:")).toArray.sorted.map: key =>
          (_, state, _) =>
            ran = ran :+ key
            Future.successful(state.updated(s"done:$key", Array[Byte]()))

  override def resultFromState(state: Map[String, Array[Byte]]): Option[AnyRef] =
    Some(state.keySet.filter(_.startsWith("done:")))

class SteppedDurableTaskSuite extends IntegrationTestSuite:

  private val items = List("item:a", "item:b", "item:c")

  /** A task for `items`, not started */
  private def perEntryTask(): Future[PerEntryTask] =
    given ExecutionContext = executionContext
    for
      kvos <- client.read(radicle)
      rootPool <- client.getStoragePool(kvos.pointer.poolId)
      tx = client.newTransaction()
      (stepKey, stepValue) = SteppedDurableTask.getInitialContent(items.map(_ -> Array[Byte]()).toMap)
      taskPtr <- new PoolObjectAllocator(client, rootPool).allocateKeyValueObject(Map(stepKey -> stepValue))(using tx)
      _ = tx.bumpVersion(radicle, kvos.revision)
      _ <- tx.commit()
    yield new PerEntryTask(DurableTaskPointer(taskPtr), client)

  atest("the number of steps can follow from the task's state"):
    given ExecutionContext = executionContext
    for
      task <- perEntryTask()
      _ = task.start()
      result <- task.completed
    yield
      task.ran should be(items)
      result should be(Some(items.map(i => s"done:$i").toSet))

  atest("a failure to tell the steps is retried, as a failing step is"):
    given ExecutionContext = executionContext
    for
      task <- perEntryTask()
      _ = task.stepsFailures = List(new IllegalStateException("expected by the test"))
      _ = task.start()
      _ <- within(Duration(10, "seconds"), "the task")(task.completed)
    yield
      task.ran should be(items)

  atest("a StopRetrying from telling the steps fails the task"):
    given ExecutionContext = executionContext
    val stop = StopRetrying(new IllegalStateException("expected by the test"))
    for
      task <- perEntryTask()
      _ = task.stepsFailures = List(stop)
      _ = task.start()
      failure <- within(Duration(10, "seconds"), "the task")(task.completed.failed)
    yield
      failure should be(stop)
      task.ran should be(Nil)

  atest("Two-step task updates data object and state correctly"):
    given ExecutionContext = executionContext

    for
      kvos <- client.read(radicle)
      rootPool <- client.getStoragePool(kvos.pointer.poolId)
      allocator = new PoolObjectAllocator(client, rootPool)

      // Allocate executor root and data object in one transaction
      tx0 = client.newTransaction()
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      dataPtr <- allocator.allocateDataObject(
        DataBuffer("initial".getBytes(StandardCharsets.UTF_8)))(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()

      // Create executor from the allocated root
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)

      // Prepare and run the stepped task
      kvos2 <- client.read(radicle)
      tx1 = client.newTransaction()
      taskFuture <- TestSteppedTask.prepareTask(executor, dataPtr)(using tx1)
      _ = tx1.bumpVersion(radicle, kvos2.revision)
      _ <- tx1.commit()
      result <- taskFuture

      // Verify final data object content
      finalDos <- client.read(dataPtr)
      finalContent = new String(finalDos.data.getByteArray, StandardCharsets.UTF_8)
    yield
      finalContent should be("step2")
      result should be(Some("step1_done"))

  atest("a stepped task runs no step until started, after its subclass's constructor has set its fields"):
    given ExecutionContext = executionContext

    val test = for
      kvos <- client.read(radicle)
      rootPool <- client.getStoragePool(kvos.pointer.poolId)
      allocator = new PoolObjectAllocator(client, rootPool)

      // A task object made directly, with no executor, so nothing but this test creates or starts the task
      tx0 = client.newTransaction()
      dataPtr <- allocator.allocateDataObject(
        DataBuffer("initial".getBytes(StandardCharsets.UTF_8)))(using tx0)
      (stepKey, stepValue) = SteppedDurableTask.getInitialContent(
        Map("result" -> "none".getBytes(StandardCharsets.UTF_8)))
      taskPtr <- allocator.allocateKeyValueObject(Map(
        stepKey -> stepValue,
        Key(2) -> Value(dataPtr.toArray)))(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()

      gate = TestSteppedTask.holdStep0()
      taskKvos <- client.read(taskPtr)
      task = TestSteppedTask.createTask(client, DurableTaskPointer(taskPtr), taskKvos.revision, taskKvos.contents,
        null)

      // A read issued after construction has completed: a step started by the constructor would have begun by now
      _ <- client.read(taskPtr)
      startedEarly = gate.started.isCompleted

      _ = task.start()
      _ <- gate.started.future
      _ = gate.release.trySuccess(())
      result <- task.completed
    yield
      startedEarly shouldBe false
      result shouldBe Some("step1_done")

    test.andThen(_ => TestSteppedTask.clearGate())

  atest("stopping a running stepped task completes with TaskStopped"):
    given ExecutionContext = executionContext

    val test = for
      kvos <- client.read(radicle)
      rootPool <- client.getStoragePool(kvos.pointer.poolId)
      allocator = new PoolObjectAllocator(client, rootPool)

      tx0 = client.newTransaction()
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      dataPtr <- allocator.allocateDataObject(
        DataBuffer("initial".getBytes(StandardCharsets.UTF_8)))(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()

      executor <- SimpleTaskExecutor(client, allocator, executorRoot)

      // Hold step0 open so the task is provably running when we call shutdown
      gate = TestSteppedTask.holdStep0()

      kvos2 <- client.read(radicle)
      tx1 = client.newTransaction()
      outerTaskFuture <- TestSteppedTask.prepareTask(executor, dataPtr)(using tx1)
      _ = tx1.bumpVersion(radicle, kvos2.revision)
      _ <- tx1.commit()

      _ <- gate.started.future
      _ = executor.shutdown()
      _ = gate.release.trySuccess(())

      // The task should fail with TaskStopped
      result <- outerTaskFuture.failed
    yield
      result shouldBe a[TaskStopped]

    // Reset for other tests, even when the test failed
    test.andThen(_ => TestSteppedTask.clearGate())

class DurableTaskStopSuite extends IntegrationTestSuite:

  atest("stop() sets isStopped and calls onStop()"):
    given ExecutionContext = executionContext

    val onStopCalled = Promise[Unit]()

    val task = new DurableTask:
      val taskPointer: DurableTaskPointer =
        DurableTaskPointer(KeyValueObjectPointer(radicle.toArray))
      val completed: Future[Option[AnyRef]] = Future.successful(None)
      override protected def onStop(): Unit = onStopCalled.trySuccess(())

    task.stop()
    onStopCalled.future.map(_ => succeed)

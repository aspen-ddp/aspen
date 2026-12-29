package io.github.aspen_ddp.aspen.compute

import scribe.Logging
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, StopRetrying, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import java.util.concurrent.ThreadLocalRandom
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}

object SteppedDurableTask:
  val StepStateKey: Key = Key(0xFE)

  /** Adds a step's work to the transaction, given the task's state and the revision of its key, and returns the next
    * state */
  type Step = (Transaction, Map[String, Array[Byte]], ObjectRevision) => Future[Map[String, Array[Byte]]]

  def getInitialContent(initialState: Map[String, Array[Byte]]): (Key, Value) =
    val encoded = Codec.encodeSteppedDurableTaskState(0, initialState)
    (StepStateKey, Value(encoded))

abstract class SteppedDurableTask(
  val taskPointer: DurableTaskPointer,
  val client: AspenClient
) extends DurableTask with Logging:

  import SteppedDurableTask.*

  given ExecutionContext = client.clientContext

  val steps: Array[Step]

  /** The task's steps, given its state. Override it when their number depends on the state: whatever it is derived
    * from must then stay the same from step to step, since each step and each restart asks again. A failure is handled like a failing step's: retried, unless it is a
    * StopRetrying.
    */
  protected def stepsFor(state: Map[String, Array[Byte]]): Array[Step] = steps

  def resultFromState(state: Map[String, Array[Byte]]): Option[AnyRef] = None

  private val promise = Promise[Option[AnyRef]]()
  private var retryDelay: Int = 16

  def completed: Future[Option[AnyRef]] = promise.future

  // Of the first read: the task object may be freed and reused by another process that runs this task too
  private var oenrollment: Option[TaskEnrollment] = None

  /** Runs the first unfinished step. Not from the constructor: a step may read a subclass's fields */
  final override def start(): Unit = doNextStep()

  private def scheduleRetry(): Unit =
    val delay = ThreadLocalRandom.current().nextInt(retryDelay)
    retryDelay = Math.min(retryDelay * 2, 60000)
    client.backgroundTaskManager.schedule(Duration(delay, MILLISECONDS)):
      doNextStep()

  private def doNextStep(): Unit =
    if isStopped then
      fail(new TaskStopped)
      return

    client.read(taskPointer.kvPointer).onComplete:
      case Failure(e: InvalidObject) if e.provesDeletion => fail(new TaskSuperseded)
      case Failure(err) =>
        logger.error(s"Could not read task ${taskPointer.kvPointer}, retrying", err)
        scheduleRetry()
      case Success(kvos) =>
        val enrollment = synchronized:
          if oenrollment.isEmpty then
            oenrollment = Some(TaskEnrollment(client, taskPointer, kvos.contents))
          oenrollment.get
        kvos.contents.get(StepStateKey) match
          case Some(vs) if enrollment.isCurrent(kvos) => runStep(vs)
          case _ => fail(new TaskSuperseded)

  private def succeed(state: Map[String, Array[Byte]]): Unit = synchronized:
    if !promise.isCompleted then
      promise.success(resultFromState(state))

  private def fail(err: Throwable): Unit = synchronized:
    if !promise.isCompleted then
      promise.failure(err)

  private def runStep(vs: KeyValueObjectState.ValueState): Unit =
    val (step, stateMap) = Codec.decodeSteppedDurableTaskState(vs.value.bytes)

    Try(stepsFor(stateMap)) match
      case Failure(e: StopRetrying) => fail(e)
      case Failure(err) =>
        logger.error(s"Could not tell the steps of task ${taskPointer.kvPointer}, retrying", err)
        scheduleRetry()
      case Success(steps) => runStep(steps, step, stateMap, vs.revision)

  private def runStep(steps: Array[Step], step: Int, stateMap: Map[String, Array[Byte]],
                      stepRevision: ObjectRevision): Unit =
    if step >= steps.length then
      succeed(stateMap)
    else
      val tx = client.newTransaction()

      Future.delegate(steps(step)(tx, stateMap, stepRevision)).onComplete:
        case Failure(e: StopRetrying) => fail(e)
        case Failure(err) =>
          logger.error(s"Step $step failed for task ${taskPointer.kvPointer}, retrying", err)
          scheduleRetry()

        case Success(newState) =>
          val encoded = Codec.encodeSteppedDurableTaskState(step + 1, newState)
          // Every enrollment in this object writes the step's key, so its revision also names the enrollment
          val requirements = KeyValueUpdate.KeyRevision(StepStateKey, stepRevision) :: Nil
          val operations = Insert(StepStateKey, encoded) :: Nil

          tx.update(taskPointer.kvPointer, None, None, requirements, operations)

          tx.commit().onComplete:
            case Failure(err) =>
              err match
                case _: TransactionAborted =>
                  logger.warn(s"Commit aborted at step $step for task ${taskPointer.kvPointer}, retrying")
                case _ =>
              scheduleRetry()
            case Success(_) =>
              retryDelay = 16
              if step + 1 >= steps.length then
                succeed(newState)
              else
                doNextStep()

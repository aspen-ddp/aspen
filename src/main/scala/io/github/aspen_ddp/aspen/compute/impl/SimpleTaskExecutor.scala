package io.github.aspen_ddp.aspen.compute.impl

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskPointer, DurableTaskFactory, TaskEnrollment, TaskExecutor}
import scribe.Logging
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager.{NoTask, ScheduledTask}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, runSequentially, uuid2byte}

import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

object SimpleTaskExecutor:

  val TaskTypeKey = Key(UUID.fromString("f13fbfd4-85fa-449c-b279-9859ee5e7de0"))

  /** With `resume` false, the executor resumes its pending tasks only once `resumeTasks` is called: for an owner
    * whose task factories need it set up first
    */
  def apply(client: AspenClient,
            taskStateAllocator: ObjectAllocator,
            executorObject: KeyValueObjectPointer,
            resume: Boolean = true): Future[SimpleTaskExecutor] =

    given ExecutionContext = client.clientContext

    client.read(executorObject).map: kvos =>
      val executor = new SimpleTaskExecutor(client, taskStateAllocator, kvos)
      if resume then
        executor.resumeTasks()
      executor

  def createNewExecutor(client: AspenClient,
                        executorAllocator: ObjectAllocator,
                        taskStateAllocator: ObjectAllocator)
                       (using t: Transaction): Future[(KeyValueObjectPointer, SimpleTaskExecutor)] =

    given ExecutionContext = client.clientContext

    for
      executor <- executorAllocator.allocateKeyValueObject(Map())
      kvos <- client.read(executor)
    yield
      val ex = new SimpleTaskExecutor(client, taskStateAllocator, kvos)
      ex.resumeTasks()
      (executor, ex)


class SimpleTaskExecutor(val client: AspenClient,
                         val taskStateAllocator: ObjectAllocator,
                         kvos: KeyValueObjectState) extends TaskExecutor with Logging:

  import SimpleTaskExecutor._

  given ExecutionContext = client.clientContext

  private val executorObject: KeyValueObjectPointer = kvos.pointer
  private var executorRevision: ObjectRevision = kvos.revision

  protected var active: Map[DurableTaskPointer, DurableTask] = Map.empty
  /** Task objects free for reuse, each with its revision as last read or written by this executor. prepareTask's write
    * requires that revision, which pins the enrolling transaction. Executors of other processes that started on the same
    * executor object may hold the same ones: the first to use one keeps it, and the others drop it when their own use
    * fails
    */
  protected var inactive: List[(DurableTaskPointer, ObjectRevision)] = Nil

  /** For tests */
  private[compute] def activeCount: Int = synchronized(active.size)
  private[compute] def inactiveCount: Int = synchronized(inactive.size)

  private var takeOverTimer: ScheduledTask = NoTask

  def shutdown(): Unit = synchronized:
    takeOverTimer.cancel()
    active.values.foreach(_.stop())

  /** Looks every `period` for tasks that another process enrolled and nobody runs (`takeOverTasks`). For an executor
    * object that several processes share: one that dies leaves its tasks to the others. Every task type enrolled must
    * allow two processes to run the same task.
    */
  def takeOverTasksEvery(period: Duration): Unit = synchronized:
    takeOverTimer.cancel()
    takeOverTimer = client.backgroundTaskManager.scheduleNonConcurrentPollingTask("take-over-tasks", period):
      takeOverTasks()

  private var resumed = false

  /** Resumes the pending tasks the executor object lists, once (later calls do nothing). Each resumed task's object is
    * freed for reuse when it completes, as a prepared one's is. Called by `SimpleTaskExecutor.apply` unless its owner
    * defers it until the tasks' factories can run.
    */
  def resumeTasks(): Unit = synchronized:
    if !resumed then
      resumed = true
      kvos.contents.valuesIterator.foreach: vs =>
        val taskPointer = DurableTaskPointer(KeyValueObjectPointer(vs.value.bytes))
        client.read(taskPointer.kvPointer).onComplete:
          case Failure(err) =>
            logger.error(s"Task ${taskPointer.kvPointer} could not be read; it is neither resumed nor reused", err)
          case Success(kvos) => resume(taskPointer, kvos)

  /** The tasks that the last `takeOverTasks` found and this executor was not running */
  private var foundPending: Map[DurableTaskPointer, TaskEnrollment] = Map.empty

  /** Runs the tasks that this executor does not run and that the previous call found too. The process that enrolled one
    * has had the time between the calls to finish it, so it is most likely dead. If it is only slow, both run the task, as
    * when a process starts up (see TaskEnrollment).
    */
  private[compute] def takeOverTasks(): Future[Unit] =
    def pendingTask(taskPointer: DurableTaskPointer): Future[Option[(DurableTaskPointer, KeyValueObjectState)]] =
      if synchronized(active.contains(taskPointer)) then
        Future.successful(None)
      else
        client.read(taskPointer.kvPointer).map: kvos =>
          if kvos.contents.contains(TaskTypeKey) then Some((taskPointer, kvos)) else None
        .recover:
          case err =>
            logger.warn(s"Task ${taskPointer.kvPointer} could not be read; it is not taken over for now: $err")
            None

    client.read(executorObject).flatMap: root =>
      val taskPointers = root.contents.valuesIterator.map(vs => DurableTaskPointer(KeyValueObjectPointer(vs.value.bytes)))
      runSequentially(taskPointers.toList)(pendingTask)
    .map: found =>
      synchronized:
        val pending = found.flatten.filterNot((taskPointer, _) => active.contains(taskPointer))
        val (abandoned, recent) = pending.partition: (taskPointer, kvos) =>
          foundPending.get(taskPointer).exists(_.isCurrent(kvos))
        foundPending = recent.map((ptr, kvos) => ptr -> TaskEnrollment(client, ptr, kvos.contents)).toMap
        abandoned.foreach: (taskPointer, kvos) =>
          logger.info(s"Taking over task ${taskPointer.kvPointer.id}, which another process left pending")
          // Once free again, it is listed with its new revision
          inactive = inactive.filterNot(_._1 == taskPointer)
          resume(taskPointer, kvos)
    .recover:
      case err => logger.warn(s"Looking for tasks to take over failed: $err")

  private def resume(taskPointer: DurableTaskPointer, kvos: KeyValueObjectState): Unit = synchronized:
    if kvos.contents.isEmpty || !kvos.contents.contains(TaskTypeKey) then
      inactive = (taskPointer, kvos.revision) :: inactive
    else
      val taskType = byte2uuid(kvos.contents(TaskTypeKey).value.bytes)

      client.typeRegistry.getType[DurableTaskFactory](taskType) match
        case None =>
          // Neither resumed nor reusable: the task is pending state this client cannot interpret,
          // and reusing it would overwrite that state.
          logger.error(s"Task ${taskPointer.kvPointer} has unregistered type $taskType; it is neither resumed nor reused")

        case Some(dtt) =>
          try
            run(taskPointer, kvos, dtt)
          catch case err: Throwable =>
            logger.error(s"Task ${taskPointer.kvPointer} of type $taskType could not be resumed", err)

  /** Completes when the latest allocation started at this executor has finished, successfully or not */
  private var allocationChain: Future[Unit] = Future.unit

  /** Allocates a task object and records it in the executor object. The executor object's update requires its
    * revision (cached, and refreshed after a collision), which pins the transaction: the new key alone
    * (`DoesNotExist`) would not. Completes with the object and its revision once allocated.
    *
    * Allocations run one at a time: concurrent ones would all update the executor
    * object at the same cached revision, and all but one would collide and retry, O(n^2) attempts for n of them. Each
    * starts once the previous one has committed and moved the cached revision. Collisions with other processes'
    * executors on the same object are left to the retry strategy's backoff.
    */
  private def allocateTask(): Future[(DurableTaskPointer, ObjectRevision)] = synchronized:
    val next = allocationChain.transformWith(_ => allocateTaskNow())
    allocationChain = next.transform(_ => scala.util.Success(()))
    next

  private def allocateTaskNow(): Future[(DurableTaskPointer, ObjectRevision)] =
    // One key for every attempt. An attempt that committed but was reported TransactionOutcomeUnknown leaves it in the
    // executor object, which onFail re-reads anyway; the retry then returns that attempt's task object instead of
    // allocating another (paxos-transactions 10.11). Its pointer is the key's value
    val taskKey = Key(UUID.randomUUID())
    @volatile var committed: Option[KeyValueObjectPointer] = None

    // Only a collision is retried, after refreshing the executor's revision. Anything else -- an
    // unreadable executor object, an executor object grown past its size limit -- is permanent.
    def onFail(err: Throwable): Future[Unit] = err match
      case _: TransactionAborted | _: TransactionOutcomeUnknown =>
        client.read(executorObject).map: kvos =>
          synchronized:
            executorRevision = kvos.revision
            committed = kvos.contents.get(taskKey).map(vs => KeyValueObjectPointer(vs.value.bytes))
      case e => throw StopRetrying(e)

    client.transactUntilSuccessfulWithRecovery[(DurableTaskPointer, ObjectRevision, ObjectRevision)](onFail): tx =>
      given Transaction = tx
      synchronized:
        committed match
          case Some(ptr) =>
            // Nothing staged: the empty transaction succeeds. executorRevision was refreshed by onFail's read
            Future.successful((DurableTaskPointer(ptr), executorRevision, executorRevision))
          case None =>
            val kreqs = KeyValueUpdate.DoesNotExist(taskKey) :: Nil
            val requiredRevision = executorRevision
            for
              ptr <- taskStateAllocator.allocateKeyValueObject(Map())
            yield
              tx.update(executorObject, Some(requiredRevision), None, kreqs, Insert(taskKey, ptr.toArray) :: Nil)
              (DurableTaskPointer(ptr), requiredRevision, tx.revision)
    .flatMap: (taskPointer, requiredRevision, newRevision) =>
      // Committed. Updated here, so the next allocation in the chain starts from the new revision
      synchronized:
        if executorRevision == requiredRevision then
          executorRevision = newRevision
      // A new KeyValue object's revision is not the allocating transaction's, so it is read
      client.readMetadata(taskPointer.kvPointer).map(m => (taskPointer, m.revision))

  /** Empties a completed task's object for reuse. The write requires the object's revision as read, which pins it,
    * and its contents as read: a key Delete needs a KeyRevision on its key or a content lock (transaction-requirements
    * 2.5), since an Insert moves no revision.
    *
    * An object that no longer holds the completed task is left alone: another process that ran the task too has
    * already freed it, and may have enrolled another task in it.
    */
  private def deallocateTask(task: DurableTaskPointer, enrollment: TaskEnrollment): Unit =
    client.transactUntilSuccessful[Unit]: tx =>
      given Transaction = tx

      client.read(task.kvPointer).map: kvos =>
        if !enrollment.isCurrent(kvos) then
          synchronized:
            active -= task
        else
          val deletes = kvos.contents.keys.map(k => Delete(k)).toList
          val contentLock = KeyValueUpdate.FullContentLock(
            kvos.contents.iterator.map((k, vs) => KeyValueUpdate.KeyRevision(k, vs.revision)).toList)
          tx.update(task.kvPointer, Some(kvos.revision), Some(contentLock), Nil, deletes)
          tx.result.foreach: _ =>
            synchronized:
              active -= task
              inactive = (task, tx.revision) :: inactive

  /** The task's write requires the reused object's revision, as this executor last saw it, which pins `tx`. The task
    * runs if `tx` commits, also if this client is told that the outcome is unknown. If it does not, the inner
    * future fails as `tx` did
    */
  override def prepareTask(taskType: DurableTaskFactory,
                           initialState: List[(Key, Array[Byte])])
                          (using tx: Transaction): Future[Future[Option[AnyRef]]] = synchronized:
    val initial = initialState.map(t => Insert(t._1, t._2))

    val ins = Insert(TaskTypeKey, uuid2byte(taskType.typeUUID)) :: initial

    val fptr =
      if inactive.isEmpty then allocateTask()
      else
        val p = inactive.head
        inactive = inactive.tail
        Future.successful(p)

    for
      (taskPointer, taskRevision) <- fptr
    yield
      tx.update(taskPointer.kvPointer, Some(taskRevision), None, Nil, ins)

      tx.result.transformWith:
        case Success(_) => client.read(taskPointer.kvPointer).flatMap(run(taskPointer, _, taskType))
        case Failure(err) =>
          // The transaction may have committed all the same (TransactionOutcomeUnknown), and then nothing else runs the
          // task until an executor next starts up. Settled, so that the read shows it
          client.settledReader.read(taskPointer.kvPointer).transformWith:
            case Success(kvos) => kvos.contents.get(TaskTypeKey) match
              case None =>
                // Free, but if its revision has moved, another process's executor has used the object and will again:
                // each use by either would fail the other's next one
                if kvos.revision == taskRevision then
                  synchronized:
                    inactive = (taskPointer, kvos.revision) :: inactive
                Future.failed(err)
              case Some(vs) if vs.revision == tx.revision => run(taskPointer, kvos, taskType)
              case Some(_) =>
                // Dropped from this executor's lists, since reusing the object would overwrite the task
                logger.warn(s"Task object ${taskPointer.kvPointer.id} holds another writer's task; not reused")
                Future.failed(err)
            case Failure(readErr) =>
              logger.warn(s"Task object ${taskPointer.kvPointer.id} could not be read after a failed prepare; not reused", readErr)
              Future.failed(err)

  /** Runs the task that `kvos`, its object's state, holds. The object is freed for reuse when the task completes */
  private def run(taskPointer: DurableTaskPointer,
                  kvos: KeyValueObjectState,
                  taskType: DurableTaskFactory): Future[Option[AnyRef]] = synchronized:
    val task = taskType.createTask(client, taskPointer, kvos.revision, kvos.contents, this)
    active += taskPointer -> task
    task.completed.foreach: _ =>
      deallocateTask(taskPointer, TaskEnrollment(client, taskPointer, kvos.contents))
    task.start()
    task.completed

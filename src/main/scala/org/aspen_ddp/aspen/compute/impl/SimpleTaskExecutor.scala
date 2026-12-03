package org.aspen_ddp.aspen.compute.impl

import java.util.UUID

import org.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import org.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import org.aspen_ddp.aspen.compute.{DurableTask, DurableTaskPointer, DurableTaskFactory, TaskEnrollment, TaskExecutor}
import scribe.Logging
import org.aspen_ddp.aspen.common.util.{uuid2byte, byte2uuid}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

object SimpleTaskExecutor:

  val TaskTypeKey = Key(UUID.fromString("f13fbfd4-85fa-449c-b279-9859ee5e7de0"))

  /** With `resume` false, the executor resumes its pending tasks only once `resumeTasks` is called: for an owner
    * whose task factories need it set up first (an amoebafs FileSystem registered, say)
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
  /** Task objects free for reuse, each with its revision as last read or written by this executor, its only writer.
    * prepareTask's write requires that revision, which pins the enrolling transaction
    */
  protected var inactive: List[(DurableTaskPointer, ObjectRevision)] = Nil

  /** For tests */
  private[compute] def activeCount: Int = synchronized(active.size)
  private[compute] def inactiveCount: Int = synchronized(inactive.size)

  def shutdown(): Unit = synchronized:
    active.values.foreach(_.stop())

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
            val task = dtt.createTask(client, taskPointer, kvos.revision, kvos.contents, this)
            active += taskPointer -> task
            task.completed.foreach: _ =>
              deallocateTask(taskPointer, TaskEnrollment(client, taskPointer, kvos.contents))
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

  /** The task's write requires the reused object's revision, as this executor last saw it, which pins `tx` */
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

      // Not written by this transaction. Re-read: a stale revision would fail every later use. Free again only if it
      // still holds no task; if one is there (the transaction committed after all, or another writer used the object)
      // it is dropped from this executor's lists, since reusing it at its new revision would overwrite that task
      tx.result.failed.foreach: _ =>
        client.read(taskPointer.kvPointer).foreach: kvos =>
          if !kvos.contents.contains(TaskTypeKey) then
            synchronized:
              inactive = (taskPointer, kvos.revision) :: inactive
          else
            logger.warn(s"Task object ${taskPointer.kvPointer.id} holds a task after a failed prepare; not reused")

      tx.result.flatMap: _ =>
        client.read(taskPointer.kvPointer).flatMap: kvos =>
          synchronized:
            val task = taskType.createTask(client, taskPointer, kvos.revision, kvos.contents, this)

            active += taskPointer -> task
            task.completed.foreach: _ =>
              deallocateTask(taskPointer, TaskEnrollment(client, taskPointer, kvos.contents))
            task.completed

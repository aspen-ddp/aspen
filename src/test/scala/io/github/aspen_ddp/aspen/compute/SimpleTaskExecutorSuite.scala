package io.github.aspen_ddp.aspen.compute

import java.lang.reflect.{InvocationTargetException, Proxy}
import java.util.UUID

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectAllocator, RegisteredTypeFactory, TransactionOutcomeUnknown, TypeRegistry}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.uuid2byte
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

object SimpleTaskExecutorSuite:
  /** A task that never completes, so its state stays pending in the executor object */
  object PendingTaskFactory extends DurableTaskFactory:
    val typeUUID: UUID = UUID.fromString("5d3e7a10-9b2c-4f68-8a1d-0c4e6b7f2a93")
    val MarkerKey: Key = Key(7)

    def createTask(client: AspenClient,
                   pointer: DurableTaskPointer,
                   revision: ObjectRevision,
                   state: Map[Key, KeyValueObjectState.ValueState],
                   taskExecutor: TaskExecutor): DurableTask =
      new DurableTask:
        val taskPointer: DurableTaskPointer = pointer
        val completed: Future[Option[AnyRef]] = Promise[Option[AnyRef]]().future

  /** A task that completes at once, so the executor deallocates its state object for reuse */
  object CompletingTaskFactory extends DurableTaskFactory:
    val typeUUID: UUID = UUID.fromString("b1c7d0e2-4f3a-4b9e-9d6c-2a8f5e1c7b34")

    def createTask(client: AspenClient,
                   pointer: DurableTaskPointer,
                   revision: ObjectRevision,
                   state: Map[Key, KeyValueObjectState.ValueState],
                   taskExecutor: TaskExecutor): DurableTask =
      new DurableTask:
        val taskPointer: DurableTaskPointer = pointer
        val completed: Future[Option[AnyRef]] = Future.successful(None)

  /** Counts the tasks it creates; each completes at once */
  object CountingTaskFactory extends DurableTaskFactory:
    val typeUUID: UUID = UUID.fromString("e4a2c9b1-7d3f-4e58-a6b0-91c2d8f4e3a7")
    val created = new java.util.concurrent.atomic.AtomicInteger(0)

    def createTask(client: AspenClient,
                   pointer: DurableTaskPointer,
                   revision: ObjectRevision,
                   state: Map[Key, KeyValueObjectState.ValueState],
                   taskExecutor: TaskExecutor): DurableTask =
      created.incrementAndGet()
      new DurableTask:
        val taskPointer: DurableTaskPointer = pointer
        val completed: Future[Option[AnyRef]] = Future.successful(None)

  /** Writes a pending task of `factory` into `executorRoot`, the state a process that crashed before running it
    * leaves. Returns the task object.
    */
  def enrollPending(client: AspenClient,
                    allocator: ObjectAllocator,
                    executorRoot: KeyValueObjectPointer,
                    factory: DurableTaskFactory,
                    state: List[(Key, Array[Byte])] = Nil)(using ExecutionContext): Future[KeyValueObjectPointer] =
    val tx = client.newTransaction()
    val contents = ((SimpleTaskExecutor.TaskTypeKey -> uuid2byte(factory.typeUUID)) :: state)
      .map((k, v) => k -> Value(v)).toMap
    for
      root <- client.read(executorRoot)
      taskPtr <- allocator.allocateKeyValueObject(contents)(using tx)
      // The required revision pins the transaction
      _ = tx.update(executorRoot, Some(root.revision), None, Nil, List(Insert(Key(UUID.randomUUID()), taskPtr.toArray)))
      _ <- tx.commit()
    yield
      taskPtr

  /** Tasks that complete when the test says so */
  object GatedTaskFactory extends DurableTaskFactory:
    val typeUUID: UUID = UUID.fromString("0c9d4b7e-35a1-4e0f-9b64-7f1d2e8c5a06")
    private var tasks: List[(KeyValueObjectPointer, Promise[Option[AnyRef]])] = Nil

    /** The tasks created so far in object `ptr`, oldest first */
    def tasksIn(ptr: KeyValueObjectPointer): List[Promise[Option[AnyRef]]] = synchronized:
      tasks.reverse.collect { case (p, promise) if p.id == ptr.id => promise }

    def createTask(client: AspenClient,
                   pointer: DurableTaskPointer,
                   revision: ObjectRevision,
                   state: Map[Key, KeyValueObjectState.ValueState],
                   taskExecutor: TaskExecutor): DurableTask =
      val done = Promise[Option[AnyRef]]()
      synchronized { tasks = (pointer.kvPointer, done) :: tasks }
      new DurableTask:
        val taskPointer: DurableTaskPointer = pointer
        val completed: Future[Option[AnyRef]] = done.future

class SimpleTaskExecutorSuite extends IntegrationTestSuite:
  import SimpleTaskExecutorSuite.*

  override def userTypeFactories: List[RegisteredTypeFactory] = List(PendingTaskFactory, CompletingTaskFactory, CountingTaskFactory, GatedTaskFactory)

  /** The test client with a registry that lacks PendingTaskFactory. A second TClient cannot be built (replies
   *  reach only the TestNetwork's own client), so this forwards everything else to it.
   */
  private def clientWithoutFactory(): AspenClient =
    val registry = TypeRegistry(
      io.github.aspen_ddp.aspen.common.TypeFactories.factories,
      io.github.aspen_ddp.aspen.client.TypeFactories.factories,
      io.github.aspen_ddp.aspen.server.TypeFactories.factories)
    Proxy.newProxyInstance(getClass.getClassLoader, Array(classOf[AspenClient]), (_, method, args) =>
      if method.getName == "typeRegistry" && method.getParameterCount == 0 then
        registry
      else
        try method.invoke(client, (if args == null then Array.empty[AnyRef] else args)*)
        catch case e: InvocationTargetException => throw e.getCause
    ).asInstanceOf[AspenClient]

  atest("a task of an unregistered type is neither resumed nor reused"):
    given ExecutionContext = executionContext
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      kvos <- client.read(radicle)
      tx0 = client.newTransaction()
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()

      executor <- SimpleTaskExecutor(client, allocator, executorRoot)
      kvos2 <- client.read(radicle)
      tx1 = client.newTransaction()
      _ <- executor.prepareTask(PendingTaskFactory, List(PendingTaskFactory.MarkerKey -> Array[Byte](1, 2, 3)))(using tx1)
      _ = tx1.bumpVersion(radicle, kvos2.revision)
      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      rootAfterEnroll <- client.read(executorRoot)
      pendingPtr = DurableTaskPointer(io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer(
        rootAfterEnroll.contents.values.head.value.bytes))
      pendingBefore <- client.read(pendingPtr.kvPointer)

      // A restarted process whose registry lacks the type
      executor2 <- SimpleTaskExecutor(clientWithoutFactory(), allocator, executorRoot)
      _ <- client.read(pendingPtr.kvPointer) // lets the constructor's reads settle

      kvos3 <- client.read(radicle)
      tx2 = client.newTransaction()
      _ <- executor2.prepareTask(PendingTaskFactory, List(PendingTaskFactory.MarkerKey -> Array[Byte](9)))(using tx2)
      _ = tx2.bumpVersion(radicle, kvos3.revision)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()

      rootAfter <- client.read(executorRoot)
      pendingAfter <- client.read(pendingPtr.kvPointer)
    yield
      rootAfter.contents.size should be (2)
      pendingAfter.revision should be (pendingBefore.revision)
      pendingAfter.contents(PendingTaskFactory.MarkerKey).value.bytes.toList should be (List[Byte](1, 2, 3))

  /** Polls until the task object holds nothing, as deallocateTask leaves it, failing after a 30 s deadline */
  private def awaitDeallocated(ptr: KeyValueObjectPointer,
                               until: Long = System.nanoTime() + 30_000_000_000L): Future[Unit] =
    given ExecutionContext = executionContext
    client.read(ptr).flatMap: kvos =>
      if kvos.contents.isEmpty then Future.unit
      else if System.nanoTime() > until then Future.failed(new AssertionError(s"task ${ptr.id} was never deallocated"))
      else
        Future(Thread.sleep(10))(using ExecutionContext.global)
          .flatMap(_ => waitForTransactionsToComplete())
          .flatMap(_ => awaitDeallocated(ptr, until))

  atest("allocating, preparing, deallocating and reusing a task object are each pinned"):
    given ExecutionContext = executionContext
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      tx0 = client.newTransaction()
      kvos <- client.read(radicle)
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)

      audit = new PinAudit(client)
      // Only the task's own writes: prepareTask must pin the transaction by itself
      tx1 = client.newTransaction()
      _ <- executor.prepareTask(CompletingTaskFactory, Nil)(using tx1)
      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()
      root <- client.read(executorRoot)
      taskPtr = KeyValueObjectPointer(root.contents.values.head.value.bytes)
      _ <- awaitDeallocated(taskPtr)
      deallocated <- client.read(taskPtr)

      tx2 = client.newTransaction()
      _ <- executor.prepareTask(CompletingTaskFactory, Nil)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      rootAfter <- client.read(executorRoot)
    yield
      audit.unpinned shouldBe empty
      // allocateTask's update of the executor object requires its revision
      audit.touching(executorRoot).exists(_.description.requirements.exists:
        case kvu: KeyValueUpdate => kvu.objectPointer.id == executorRoot.id && kvu.requiredRevision.isDefined
        case _ => false) shouldBe true
      // The reused task object is written at the revision its deallocation left
      audit.built.find(_.description.transactionId == tx2.id).get.description.requirements.exists:
        case kvu: KeyValueUpdate => kvu.objectPointer.id == taskPtr.id && kvu.requiredRevision == Some(deallocated.revision)
        case _ => false
      .shouldBe(true)
      rootAfter.contents.size shouldBe 1

  // Concurrent allocations at one executor would all update the executor object at
  // the same cached revision, and all but one collide and retry. They run one at a time instead
  atest("concurrent task allocations at one executor each commit on their first attempt"):
    given ExecutionContext = executionContext
    val n = 4
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      tx0 = client.newTransaction()
      kvos <- client.read(radicle)
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)

      audit = new PinAudit(client)
      txs = (1 to n).map(_ => client.newTransaction()).toList
      _ <- Future.sequence(txs.map(tx => executor.prepareTask(PendingTaskFactory, Nil)(using tx)))
      _ <- Future.sequence(txs.map(_.commit()))
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      rootAfter <- client.read(executorRoot)
    yield
      // Each allocation is the one transaction that updates the executor object
      val allocations = audit.touching(executorRoot)
      allocations.size shouldBe n
      rootAfter.contents.size shouldBe n
      rootAfter.contents.values.map(_.value.bytes.toList).toSet.size shouldBe n

  atest("an allocation that committed but was reported Unknown is not repeated by its retry"):
    given ExecutionContext = executionContext
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      tx0 = client.newTransaction()
      kvos <- client.read(radicle)
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)

      // The allocation's commit, the only transaction updating the executor object, is reported Unknown
      _ = net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == executorRoot.id))
      kvos1 <- client.read(radicle)
      tx1 = client.newTransaction()
      _ <- executor.prepareTask(PendingTaskFactory, List(PendingTaskFactory.MarkerKey -> Array[Byte](1)))(using tx1)
      _ = tx1.bumpVersion(radicle, kvos1.revision)
      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()
      root <- client.read(executorRoot)
      taskPtr = KeyValueObjectPointer(root.contents.values.head.value.bytes)
      task <- client.read(taskPtr)
    yield
      net.pendingUnknownCommits should be (0)
      root.contents.size should be (1)
      task.contents(PendingTaskFactory.MarkerKey).value.bytes.toList should be (List[Byte](1))

  private def newExecutorRoot()(using ExecutionContext): Future[(ObjectAllocator, KeyValueObjectPointer)] =
    for
      pool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, pool)
      tx0 = client.newTransaction()
      kvos <- client.read(radicle)
      executorRoot <- allocator.allocateKeyValueObject(Map())(using tx0)
      _ = tx0.bumpVersion(radicle, kvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()
    yield
      (allocator, executorRoot)

  atest("a task resumed at startup has its object freed for reuse when it completes"):
    given ExecutionContext = executionContext
    for
      (allocator, executorRoot) <- newExecutorRoot()
      taskPtr <- enrollPending(client, allocator, executorRoot, CompletingTaskFactory)
      _ <- waitForTransactionsToComplete()
      // A restarted process
      _ <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- awaitDeallocated(taskPtr)
    yield
      succeed

  atest("an executor created without resume resumes its pending tasks only at resumeTasks"):
    given ExecutionContext = executionContext
    for
      (allocator, executorRoot) <- newExecutorRoot()
      taskPtr <- enrollPending(client, allocator, executorRoot, CountingTaskFactory)
      _ <- waitForTransactionsToComplete()
      before = CountingTaskFactory.created.get
      executor <- SimpleTaskExecutor(client, allocator, executorRoot, resume = false)
      _ <- client.read(taskPtr) // lets any read the constructor issued settle
      _ <- waitForTransactionsToComplete()
      deferred = CountingTaskFactory.created.get - before
      _ = executor.resumeTasks()
      _ = executor.resumeTasks() // a second call resumes nothing more
      _ <- awaitDeallocated(taskPtr)
    yield
      deferred should be (0)
      CountingTaskFactory.created.get - before should be (1)

  /** Polls until `cond`, failing after a 30 s deadline */
  private def eventually(cond: => Boolean, until: Long = System.nanoTime() + 30_000_000_000L): Future[Unit] =
    given ExecutionContext = executionContext
    if cond then Future.unit
    else if System.nanoTime() > until then Future.failed(new AssertionError("condition never held"))
    else
      Future(Thread.sleep(5))(using ExecutionContext.global)
        .flatMap(_ => waitForTransactionsToComplete())
        .flatMap(_ => eventually(cond, until))

  atest("a task whose enrollment committed but was reported Unknown runs, and its object is freed for reuse"):
    given ExecutionContext = executionContext
    for
      (allocator, executorRoot) <- newExecutorRoot()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)
      before = CountingTaskFactory.created.get
      tx = client.newTransaction()
      _ = net.reportCommitAsUnknown(_.transactionId == tx.id)
      fcompleted <- executor.prepareTask(CountingTaskFactory, Nil)(using tx)
      _ <- recoverToSucceededIf[TransactionOutcomeUnknown](tx.commit())
      completed <- fcompleted
      root <- client.read(executorRoot)
      taskPtr = KeyValueObjectPointer(root.contents.values.head.value.bytes)
      _ <- awaitDeallocated(taskPtr)
      _ <- eventually(executor.inactiveCount == 1)
    yield
      completed should be (None)
      CountingTaskFactory.created.get - before should be (1)
      executor.activeCount should be (0)

  atest("a task whose enrollment aborted does not run, and its object is free for reuse"):
    given ExecutionContext = executionContext
    for
      (allocator, executorRoot) <- newExecutorRoot()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)
      before = CountingTaskFactory.created.get
      tx = client.newTransaction()
      fcompleted <- executor.prepareTask(CountingTaskFactory, Nil)(using tx)
      _ = tx.abort(new Exception("not wanted"))
      err <- fcompleted.failed
      _ <- eventually(executor.inactiveCount == 1)
    yield
      err.getMessage should be ("not wanted")
      CountingTaskFactory.created.get should be (before)
      executor.activeCount should be (0)

  // Each would otherwise make the other's next use of the object fail, and the transaction enrolling the task with it
  atest("two executors that start with one free task object share it only until both have used it"):
    given ExecutionContext = executionContext
    /** Enrolls a task, and waits for its object to be free again. Yields the attempts it took */
    def enroll(executor: SimpleTaskExecutor, attempts: Int = 1): Future[Int] =
      val tx = client.newTransaction()
      executor.prepareTask(CompletingTaskFactory, Nil)(using tx).flatMap: fcompleted =>
        tx.commit().flatMap(_ => fcompleted).transformWith:
          case Success(_) => eventually(executor.activeCount == 0).map(_ => attempts)
          case Failure(_) => fcompleted.failed.flatMap(_ => enroll(executor, attempts + 1))
    for
      (allocator, executorRoot) <- newExecutorRoot()
      first <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- enroll(first)
      a <- SimpleTaskExecutor(client, allocator, executorRoot)
      b <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- eventually(a.inactiveCount == 1 && b.inactiveCount == 1)
      attempts <- List(a, b, a, b, a, b).foldLeft(Future.successful(List[Int]())): (f, executor) =>
        f.flatMap(l => enroll(executor).map(n => l :+ n))
      root <- client.read(executorRoot)
    yield
      attempts should be (List(1, 2, 1, 1, 1, 1))
      root.contents.size should be (2)

  atest("a task that nobody runs is taken over once two looks have found it, and its object is freed for reuse"):
    given ExecutionContext = executionContext
    for
      (allocator, executorRoot) <- newExecutorRoot()
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)
      taskPtr <- enrollPending(client, allocator, executorRoot, GatedTaskFactory)
      _ <- waitForTransactionsToComplete()
      _ <- executor.takeOverTasks()
      afterOne = GatedTaskFactory.tasksIn(taskPtr).size
      _ <- executor.takeOverTasks()
      afterTwo = GatedTaskFactory.tasksIn(taskPtr).size
      // Running here now
      _ <- executor.takeOverTasks()
      afterThree = GatedTaskFactory.tasksIn(taskPtr).size
      _ = GatedTaskFactory.tasksIn(taskPtr).head.success(None)
      _ <- awaitDeallocated(taskPtr)
      _ <- eventually(executor.inactiveCount == 1)
      _ <- executor.takeOverTasks()
      _ <- executor.takeOverTasks()
    yield
      (afterOne, afterTwo, afterThree) should be ((0, 1, 1))
      GatedTaskFactory.tasksIn(taskPtr).size should be (1)
      (executor.activeCount, executor.inactiveCount) should be ((0, 1))

  // A server that works on enrolls task after task in the same object
  atest("a task enrolled since the last look is not taken over"):
    given ExecutionContext = executionContext
    def enroll(executor: SimpleTaskExecutor): Future[Unit] =
      val tx = client.newTransaction()
      executor.prepareTask(GatedTaskFactory, Nil)(using tx).flatMap(_ => tx.commit()).map(_ => ())
    for
      (allocator, executorRoot) <- newExecutorRoot()
      other <- SimpleTaskExecutor(client, allocator, executorRoot)
      executor <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- enroll(other)
      root <- client.read(executorRoot)
      taskPtr = KeyValueObjectPointer(root.contents.values.head.value.bytes)
      _ <- eventually(GatedTaskFactory.tasksIn(taskPtr).size == 1)
      _ <- waitForTransactionsToComplete()
      _ <- executor.takeOverTasks()
      _ = GatedTaskFactory.tasksIn(taskPtr).head.success(None)
      _ <- eventually(other.inactiveCount == 1)
      _ <- enroll(other)
      _ <- eventually(GatedTaskFactory.tasksIn(taskPtr).size == 2)
      _ <- waitForTransactionsToComplete()
      _ <- executor.takeOverTasks()
      active = executor.activeCount
      _ <- executor.takeOverTasks()
    yield
      active should be (0)
      // Two looks have now found the second task
      executor.activeCount should be (1)

  // The second executor is another server's: it starts while the first still runs the task, so both run it
  atest("a task that another executor finished and replaced leaves the new task alone"):
    given ExecutionContext = executionContext
    def enroll(executor: SimpleTaskExecutor): Future[Unit] =
      val tx = client.newTransaction()
      executor.prepareTask(GatedTaskFactory, Nil)(using tx).flatMap(_ => tx.commit()).map(_ => ())
    for
      (allocator, executorRoot) <- newExecutorRoot()
      a <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- enroll(a)
      root <- client.read(executorRoot)
      taskPtr = KeyValueObjectPointer(root.contents.values.head.value.bytes)
      _ <- eventually(GatedTaskFactory.tasksIn(taskPtr).size == 1)
      b <- SimpleTaskExecutor(client, allocator, executorRoot)
      _ <- eventually(GatedTaskFactory.tasksIn(taskPtr).size == 2)
      _ = GatedTaskFactory.tasksIn(taskPtr).head.success(None)
      _ <- awaitDeallocated(taskPtr)
      _ <- eventually(a.inactiveCount == 1)
      _ <- enroll(a)
      _ <- eventually(GatedTaskFactory.tasksIn(taskPtr).size == 3)
      enrolled <- client.read(taskPtr)
      _ = GatedTaskFactory.tasksIn(taskPtr)(1).success(None)
      _ <- eventually(b.activeCount == 0)
      _ <- waitForTransactionsToComplete()
      after <- client.read(taskPtr)
    yield
      enrolled.contents.keySet should be (Set(SimpleTaskExecutor.TaskTypeKey))
      after.revision should be (enrolled.revision)
      after.contents.keySet should be (enrolled.contents.keySet)
      b.inactiveCount should be (0)

package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{ExecuteSystemTask, ServiceMessage}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}

class SystemTaskExecutorServiceSuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] =
    List(SystemTaskExecutorService, CountingSystemTask)

  private def makeExecutor(): SimpleDurableServiceExecutor =
    new SimpleDurableServiceExecutor(
      client, HostId.BootstrapHostId, client.backgroundTaskManager,
      leaseDuration        = Duration(2000, MILLISECONDS),
      renewalInterval      = Duration(200, MILLISECONDS),
      minScanInterval      = Duration(40, MILLISECONDS),
      maxScanInterval      = Duration(80, MILLISECONDS),
      claimDelayPerService = Duration(0, MILLISECONDS))

  private def serviceStatePtr(): Future[io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer] =
    given ExecutionContext = executionContext
    val servicesTkvl = TieredKeyValueList(client,
      KVObjectRootManager(client, Radicle.ServicesTreeKey, Radicle.pointer))
    servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID)).map: vs =>
      ServiceEntry.decode(vs.get.value.bytes).statePointer

  private def sleep(d: Duration): Future[Unit] =
    val p = Promise[Unit]()
    client.backgroundTaskManager.schedule(d)(p.success(()))
    p.future

  atest("service dispatches an enrolled task and a runner completes it"):
    given ExecutionContext = executionContext
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.monitorPeriod   = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.firstCheckDelay = Duration(200, MILLISECONDS)
    SystemTaskExecutorService.stallTimeout    = Duration(1000, MILLISECONDS)
    val exec = makeExecutor()
    for
      statePtr <- serviceStatePtr()
      runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      _ <- client.createSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(2))
      // Only stops a hang: claiming the service, its first reconcile, the dispatch, the task and its cleanup take
      // under a second idle but many seconds on a loaded machine, and the wait ends once the registry is empty
      _ <- driveUntilEmpty(statePtr, runner, Duration(60000, MILLISECONDS))
      finalScan <- SystemTaskServiceState.scan(client, statePtr)
    yield
      exec.shutdown()
      runner.shutdown()
      resetTuning()
      finalScan shouldBe empty

  atest("service reassigns a task whose heartbeat stalls (no runner)"):
    given ExecutionContext = executionContext
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.monitorPeriod   = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.firstCheckDelay = Duration(150, MILLISECONDS)
    SystemTaskExecutorService.stallTimeout    = Duration(300, MILLISECONDS)
    val exec = makeExecutor()
    for
      statePtr <- serviceStatePtr()
      _ <- client.createSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(5))
      dispatches <- countDispatchesUntil(2, Duration(60000, MILLISECONDS))
    yield
      exec.shutdown()
      resetTuning()
      dispatches should be >= 2

  atest("systemTasksAnnounced waits for the wake-up of a task whose transaction is under way"):
    given ExecutionContext = executionContext
    val exec = makeExecutor()
    @volatile var duringTx: Option[Future[Unit]] = None
    @volatile var completedDuringTx = true
    def awaitClaim(): Future[Unit] =
      client.getServiceHost(SystemTaskExecutorService.ServiceUUID).flatMap:
        case Some(_) => Future.unit
        case None => sleep(Duration(20, MILLISECONDS)).flatMap(_ => awaitClaim())
    def announcements() = net.takeCapturedHostMessages().collect:
      case m: ServiceMessage if m.serviceUUID == SystemTaskExecutorService.ServiceUUID =>
        SystemTaskMessage.decode(m.encodedContent)
    for
      _ <- client.systemTasksAnnounced // Nothing to wait for
      _ <- within(FiniteDuration(60, "s"), "The claim")(awaitClaim())
      _ = announcements()
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             tx.replaySafe("test")
             client.prepareSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(0)).map: _ =>
               val f = client.systemTasksAnnounced
               completedDuringTx = f.isCompleted
               duringTx = Some(f)
      _ <- within(FiniteDuration(60, "s"), "The announcement")(duringTx.get)
      sent = announcements()
    yield
      exec.shutdown()
      completedDuringTx should be(false)
      sent.collect { case m: NewSystemTaskAdded => m }.size should be(1)

  atest("systemTasksAnnounced does not wait for a transaction that failed"):
    given ExecutionContext = executionContext
    for
      _ <- client.transact: tx =>
             given Transaction = tx
             client.prepareSystemDurableTask(CountingSystemTask.typeUUID, CountingSystemTask.initialState(0))
               .map(_ => throw new Exception("test"))
           .failed
      _ <- within(FiniteDuration(60, "s"), "systemTasksAnnounced")(client.systemTasksAnnounced)
    yield succeed

  private def resetTuning(): Unit =
    SystemTaskExecutorService.reconcilePeriod = SystemTaskExecutorService.DefaultReconcilePeriod
    SystemTaskExecutorService.monitorPeriod   = SystemTaskExecutorService.DefaultMonitorPeriod
    SystemTaskExecutorService.firstCheckDelay = SystemTaskExecutorService.DefaultFirstCheckDelay
    SystemTaskExecutorService.stallTimeout    = SystemTaskExecutorService.DefaultStallTimeout

  /** Poll: deliver any captured ExecuteSystemTask messages to the runner, then check emptiness. */
  private def driveUntilEmpty(statePtr: io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer,
                              runner: SystemTaskRunner,
                              timeout: Duration): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      net.takeCapturedHostMessages().foreach:
        case m: ExecuteSystemTask => runner.receive(m)
        case _ => ()
      SystemTaskServiceState.scan(client, statePtr).flatMap: active =>
        if active.isEmpty then Future.unit
        else if System.nanoTime() > deadline then Future.failed(new AssertionError(s"not empty: $active"))
        else sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  /** Count distinct ExecuteSystemTask dispatch messages captured until `target` have been seen
   *  or `limit` elapses. Waiting on the count, not a fixed window, keeps the test independent
   *  of how late a starved process runs the service's timers. */
  private def countDispatchesUntil(target: Int, limit: Duration): Future[Int] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + limit.toNanos
    def loop(count: Int): Future[Int] =
      val n = count + net.takeCapturedHostMessages().count(_.isInstanceOf[ExecuteSystemTask])
      if n >= target || System.nanoTime() > deadline then Future.successful(n)
      else sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop(n))
    loop(0)

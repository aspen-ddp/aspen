package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{DeliverSystemTaskMessage, ExecuteSystemTask, HostMessage, ServiceMessage}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}

class SystemTaskExecutorServiceSuite extends IntegrationTestSuite:

  override def userTypeFactories: List[RegisteredTypeFactory] =
    List(SystemTaskExecutorService, CountingSystemTask, DeafTask)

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

  /** Hands the captured service messages to `exec`, as the network and the host would, and results in the others */
  private def passServiceMessages(exec: SimpleDurableServiceExecutor): List[HostMessage] =
    val (toService, others) = net.takeCapturedHostMessages().partition(_.isInstanceOf[ServiceMessage])
    toService.foreach:
      case m: ServiceMessage => exec.deliverMessage(m)
      case _ => ()
    others

  /** Sends `content` to the task, again and again, until a delivery that `wanted` accepts has been forwarded. Results
    * in every message the service sent meanwhile */
  private def sendUntilForwarded(exec: SimpleDurableServiceExecutor, taskId: UUID, content: Byte)
                                (wanted: DeliverSystemTaskMessage => Boolean): Future[List[HostMessage]] =
    given ExecutionContext = executionContext
    def loop(seen: List[HostMessage]): Future[List[HostMessage]] =
      val all = seen ++ passServiceMessages(exec)
      if all.exists { case m: DeliverSystemTaskMessage => wanted(m); case _ => false } then
        Future.successful(all)
      else
        client.sendSystemTaskMessage(taskId, Array(content))
        sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop(all))
    within(FiniteDuration(60, "s"), "The forwarded message")(loop(Nil))

  atest("the service forwards a message to the host it assigned the task to, once"):
    given ExecutionContext = executionContext
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    val exec = makeExecutor()
    val unknown = UUID.randomUUID()
    def awaitDelivery(content: Byte, seen: List[HostMessage] = Nil): Future[List[HostMessage]] =
      val all = seen ++ passServiceMessages(exec)
      if all.exists { case m: DeliverSystemTaskMessage => m.content.toList == List(content); case _ => false } then
        Future.successful(all)
      else
        sleep(Duration(20, MILLISECONDS)).flatMap(_ => awaitDelivery(content, all))
    def deliver(taskId: UUID, content: Byte) =
      client.sendSystemTaskMessage(taskId, Array(content))
      within(FiniteDuration(60, "s"), "The delivery")(awaitDelivery(content))
    for
      statePtr <- serviceStatePtr()
      _ <- client.createSystemDurableTask(DeafTask.typeUUID, Map())
      taskId <- SystemTaskServiceState.scan(client, statePtr).map(_.head._1)
      // From here on the service tracks the task
      _ <- sendUntilForwarded(exec, taskId, 1)(_ => true)
      _ = client.sendSystemTaskMessage(unknown, Array[Byte](2))
      first <- deliver(taskId, 3)
      second <- deliver(taskId, 4)
      deliveries = (first ++ second).collect { case m: DeliverSystemTaskMessage => m }
    yield
      exec.shutdown()
      resetTuning()
      deliveries.filterNot(_.content.toList == List[Byte](1)) should be(List[Byte](3, 4).map(b =>
        DeliverSystemTaskMessage(HostId.BootstrapHostId, client.clientId, taskId, Array(b))))

  atest("after a reassignment, messages go to the new host"):
    given ExecutionContext = executionContext
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.monitorPeriod   = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.firstCheckDelay = Duration(150, MILLISECONDS)
    SystemTaskExecutorService.stallTimeout    = Duration(300, MILLISECONDS)
    for
      _ <- client.createHost("second", "localhost", 1, 2, 3)
      _ <- waitForTransactionsToComplete()
      statePtr <- serviceStatePtr()
      _ <- client.createSystemDurableTask(DeafTask.typeUUID, Map())
      taskId <- SystemTaskServiceState.scan(client, statePtr).map(_.head._1)
      exec = makeExecutor()
      sent <- sendUntilForwarded(exec, taskId, 1)(_ => true)
      firstHost = sent.collectFirst { case m: DeliverSystemTaskMessage => m.toHost }.get
      // Nobody runs the task, so it is reassigned, to a host picked at random, until the other one is picked
      after <- sendUntilForwarded(exec, taskId, 1)(_.toHost != firstHost)
    yield
      exec.shutdown()
      resetTuning()
      // The reassignment may have been captured together with the first delivery
      (sent ++ after).collect { case m: ExecuteSystemTask => m.toHost }.exists(_ != firstHost) should be(true)

  atest("sending a message while no host runs the service does nothing, and an oversized one is refused"):
    given ExecutionContext = executionContext
    for
      host <- client.getServiceHost(SystemTaskExecutorService.ServiceUUID)
      _ = net.takeCapturedHostMessages()
      _ = client.sendSystemTaskMessage(UUID.randomUUID(), new Array[Byte](8192))
      _ <- client.getServiceHost(SystemTaskExecutorService.ServiceUUID)
      _ <- waitForTransactionsToComplete()
    yield
      host should be(None)
      net.takeCapturedHostMessages() should be(Nil)
      an[IllegalArgumentException] should be thrownBy
        client.sendSystemTaskMessage(UUID.randomUUID(), new Array[Byte](8193))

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

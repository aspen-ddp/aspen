package io.github.aspen_ddp.aspen.common.rebalancing

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState,
                                            StorageDeviceState, fixed_ids}
import io.github.aspen_ddp.aspen.common.metadata.management.FailedStorageDeviceTestHarness
import io.github.aspen_ddp.aspen.common.objects.Insert
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.compute.DurableTaskPointer

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, HOURS, MILLISECONDS, SECONDS}
import scala.util.Random

/** Drives SetRebalanceDurableTask directly over a hand-written `pendingTransfers` list, so each
 *  test controls exactly which transfers are planned and to where. */
abstract class SetRebalanceDurableTaskSuiteBase extends IntegrationTestSuite
                                                   with FailedStorageDeviceTestHarness:

  protected val setId: StorageDeviceSetId = StorageDeviceSetId.BootstrapStorageDeviceSetId
  protected val boot: StorageDeviceId = StorageDeviceId.BootstrapStorageDeviceId

  protected type Transfer = (StoreId, StorageDeviceId, StorageDeviceId)

  private var tasks: List[SetRebalanceDurableTask] = Nil

  // Runs on failure and timeout too, so a failed test cannot leave a task polling.
  override def subFixtureSetup(): Unit = tasks = Nil

  override def subFixtureTeardown(): Unit =
    tasks.foreach(_.stop())
    tasks = Nil

  protected def storeId(i: Int): StoreId = StoreId(Radicle.poolId, i.toByte)

  /** The task is constructed and driven directly, as RebalancingDurableService does. Its task
   *  pointer is only an identity, so any KV pointer serves. */
  protected def startTask(rng: Random = new Random(),
                          pollPeriod: Duration = fastPoll,
                          recheckPeriod: Duration = fastPoll): SetRebalanceDurableTask =
    val task = new SetRebalanceDurableTask(DurableTaskPointer(Radicle.pointer), client, setId,
                                           pollPeriod, rng, recheckPeriod)
    trackTask(task)

  /** `task`, which is stopped when the test ends */
  protected def trackTask(task: SetRebalanceDurableTask): SetRebalanceDurableTask =
    tasks ::= task
    task

  protected def writePending(transfers: List[Transfer]): Future[Unit] =
    given ExecutionContext = executionContext
    client.getStorageDeviceSetPointer(setId).flatMap: setPtr =>
      client.transactUntilSuccessful: tx =>
        given Transaction = tx
        client.read(setPtr).map: dos =>
          val updated = StorageDeviceSetState(dos).copy(pendingTransfers = transfers)
          tx.overwrite(setPtr, dos.revision, DataBuffer(updated.toBytes))

  protected def pendingTransfers(): Future[List[Transfer]] =
    given ExecutionContext = executionContext
    client.getStorageDeviceSetState(setId).map(_.pendingTransfers)

  /** Complete in-flight transfers until the task finishes (pendingTransfers drained). */
  protected def driveToCompletion(task: SetRebalanceDurableTask): Future[Unit] =
    given ExecutionContext = executionContext
    awaitUntil("the task to drain pendingTransfers and complete"):
      net.completeInFlightTransfers(setId).map(_ => task.completed.isCompleted)
    .flatMap(_ => task.completed.map(_ => ()))

/** Default Replication(3, 2): floor 2, so one transfer of the pool may be in flight at a time. */
class SetRebalanceDurableTaskSuite extends SetRebalanceDurableTaskSuiteBase:

  /** Rewrite one device's state object in place. Metadata only: no Host reacts to it here. */
  private def updateDevice(deviceId: StorageDeviceId)
                          (f: StorageDeviceState => StorageDeviceState): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        ptr <- client.getStorageDevicePointer(deviceId)
        kvos <- client.read(ptr)
      yield
        val updated = f(StorageDeviceState(kvos))
        tx.update(ptr, None, None,
          List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
          List(Insert(StorageDeviceState.StateKey, updated.encode())))

  /** Tombstone `deviceId` (which holds no stores) through the real failure path. */
  private def tombstone(deviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = executionContext
    for
      _ <- client.failStorageDevice(deviceId)
      _ <- waitForTransactionsToComplete()
      task <- taskForEnrolled(deviceId)
      _ <- withTimeout(task.completed.map(_ => ()), Duration(60000, MILLISECONDS), "tombstone")
      state <- client.getStorageDeviceState(deviceId)
    yield
      state.isFailed should be(true)

  atest("a transfer aborted with abortStoreTransfer is started again and drains"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      task = startTask()
      _ <- awaitUntil("the transfer to start")(
             statusOf(boot, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringOut)))
      _ <- client.abortStoreTransfer(s0)
      // Only a restarted transfer can be completed: completeInFlightTransfers finds nothing
      // while the store sits Active on its source.
      _ <- driveToCompletion(task)
      remaining <- pendingTransfers()
      dst <- statusOf(net.secondDeviceId, s0)
      src <- statusOf(boot, s0)
    yield
      remaining shouldBe empty
      dst should be(Some(StorageDeviceState.StoreStatus.Active))
      src should be(None)

  atest("a transfer held back only by an unswept store is tried again soon, without a wake-up or the poll"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      _ = net.sweptStores = _ != storeId(1)
      task = startTask(pollPeriod = Duration(1, HOURS))
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 3)
      heldBack <- countTransferringOut(boot)
      _ = net.sweptStores = _ => true
      _ <- awaitUntil("the transfer to start")(countTransferringOut(boot).map(_ == 1))
    yield
      heldBack should be(0)
      task.completed.isCompleted should be(false)

  /** A task whose first pass meets a CatchingUp for store 0 and then takes until `gate` over `last`, its other
   *  transfer, which then ends as `outcome` of the real step says. The test fires the task's timers itself. */
  private class LongPass(outcome: (=> Future[Unit]) => Future[Unit]):
    val last: StoreId = StoreId(PoolId.InitialMetadataPoolId, 0)
    val poll: Duration = Duration(1, HOURS)
    val recheck: Duration = Duration(5, SECONDS)
    val timers = new TestNetwork.HeldTimers(poll, recheck)
    val gate: Promise[Unit] = Promise[Unit]()
    @volatile var reachedLast = false

    /** The running task, once its first pass is past the refused transfer */
    def start(): Future[SetRebalanceDurableTask] =
      given ExecutionContext = executionContext
      net.client.heldTimers = Some(timers)
      net.sweptStores = _ != storeId(1)
      for
        _ <- net.createSecondDevice()
        _ <- writePending(List((storeId(0), boot, net.secondDeviceId), (last, boot, net.secondDeviceId)))
        task = trackTask(new SetRebalanceDurableTask(DurableTaskPointer(Radicle.pointer), client, setId, poll,
                 recheckPeriod = recheck):
                   override private[rebalancing] def advance(t: SetRebalanceDurableTask.Transfer,
                                                             setState: StorageDeviceSetState,
                                                             planningState: State.PlanningState): Future[Unit] =
                     if t._1 == last then
                       reachedLast = true
                       gate.future.flatMap(_ => outcome(super.advance(t, setState, planningState)))
                     else
                       super.advance(t, setState, planningState))
        _ <- awaitUntil("the pass to reach its last transfer")(Future.successful(reachedLast))
      yield task

    /** Lets the pass end */
    def finish(task: SetRebalanceDurableTask): Future[Unit] =
      gate.success(())
      awaitUntil("the pass to end")(Future.successful(task.testingOnlyCompletedPasses == 1))

  for (how, outcome) <- List[(String, (=> Future[Unit]) => Future[Unit])](
      "ends" -> (step => step),
      "fails" -> (_ => Future.failed(new Exception("expected by the test")))) do
    atest(s"a pass that outlasts the recheck period after a CatchingUp asks again one recheck period after it $how"):
      given ExecutionContext = executionContext
      val pass = new LongPass(outcome)
      for
        task <- pass.start()
        // A recheck armed at the refusal falls due during the pass
        _ = pass.timers.fire(pass.recheck)
        _ <- pass.finish(task)
        // One timer, not the poll beside it
        _ = pass.timers.armed should be(List(pass.recheck))
        _ = net.sweptStores = _ => true
        _ = pass.timers.fire(pass.recheck)
        _ <- awaitUntil("the next pass")(Future.successful(task.testingOnlyCompletedPasses == 2))
        s0 <- statusOf(boot, storeId(0))
      yield
        s0 should be(Some(StorageDeviceState.StoreStatus.TransferringOut))

  atest("nothing is armed once the task has completed"):
    given ExecutionContext = executionContext
    val pass = new LongPass(step => step)
    for
      task <- pass.start()
      _ <- pass.finish(task)
      _ <- waitForTransactionsToComplete()
      _ <- writePending(Nil)
      _ <- waitForTransactionsToComplete()
      _ = pass.timers.fire(pass.recheck)
      _ <- awaitUntil("the next pass")(Future.successful(task.testingOnlyCompletedPasses == 2))
    yield
      task.completed.isCompleted should be(true)
      pass.timers.armed should be(Nil)

  atest("nothing is armed by the end of a pass that met a CatchingUp, once the task was stopped"):
    given ExecutionContext = executionContext
    val pass = new LongPass(step => step)
    for
      task <- pass.start()
      _ = task.stop()
      _ <- pass.finish(task)
    yield pass.timers.armed should be(Nil)

  atest("a transfer held back by an unswept store holds back none of another pool"):
    given ExecutionContext = executionContext
    val other = StoreId(PoolId.InitialMetadataPoolId, 0)
    for
      _ <- net.createSecondDevice()
      _ <- writePending(List((storeId(0), boot, net.secondDeviceId), (other, boot, net.secondDeviceId)))
      _ = net.sweptStores = _ != storeId(1)
      task = startTask(pollPeriod = Duration(1, HOURS), recheckPeriod = Duration(1, HOURS))
      _ <- awaitUntil("the first pass")(Future.successful(task.testingOnlyCompletedPasses == 1))
      held <- statusOf(boot, storeId(0))
      started <- statusOf(boot, other)
    yield
      held should be(Some(StorageDeviceState.StoreStatus.Active))
      started should be(Some(StorageDeviceState.StoreStatus.TransferringOut))

  atest("a pending transfer to a tombstoned device gets a new destination and completes"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- tombstone(net.secondDeviceId)
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      task = startTask()
      // The only usable non-pool device left in the set is the third one.
      _ <- awaitUntil("the destination to be replaced")(
             pendingTransfers().map(_ == List((s0, boot, net.thirdDeviceId))))
      _ <- driveToCompletion(task)
      remaining <- pendingTransfers()
      dst <- statusOf(net.thirdDeviceId, s0)
    yield
      remaining shouldBe empty
      dst should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("a pending transfer whose destination has no room left gets a new destination"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    // A store at an index no host serves, already on its way to the second device and larger
    // than all of it: what another initiator could have started after this plan was made.
    val phantom = storeId(9)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- setStoreSize(phantom, 2_000_000L)
      _ <- updateDevice(net.secondDeviceId)(_.setStoreEntry(phantom,
             StorageDeviceState.StoreStatus.TransferringIn, Some(boot)))
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      _ = startTask()
      _ <- awaitUntil("the destination to be replaced")(
             pendingTransfers().map(_ == List((s0, boot, net.thirdDeviceId))))
      dst <- statusOf(net.secondDeviceId, s0)
    yield
      dst should be(None)

  atest("rebalance does not treat a Shutdown device as usable"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.secondDeviceId)(_.copy(status = StorageDeviceState.DeviceStatus.Shutdown))
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      task = startTask()
      // Re-targeted to the only operational non-pool device, never started onto the shut-down one.
      _ <- awaitUntil("the destination to be replaced")(
             pendingTransfers().map(_ == List((s0, boot, net.thirdDeviceId))))
      _ <- driveToCompletion(task)
      onSecond <- statusOf(net.secondDeviceId, s0)
      onThird <- statusOf(net.thirdDeviceId, s0)
    yield
      onSecond should be(None)
      onThird should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("a pending transfer to a Shutdown device is left pending when nothing else is selectable"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    val planned = (s0, boot, net.secondDeviceId)
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.secondDeviceId)(_.copy(status = StorageDeviceState.DeviceStatus.Shutdown))
      _ <- writePending(List(planned))
      task = startTask()
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      remaining <- pendingTransfers()
      src <- statusOf(boot, s0)
    yield
      remaining should be(List(planned))
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("a replacement destination avoids another pending destination of the same pool"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    val s1 = storeId(1)
    val fourthDeviceId = StorageDeviceId(new java.util.UUID(0, 102))
    // shuffle never reorders when nextInt(n) always returns n - 1, so selection tries the set's
    // members in list order: boot, second, third, fourth. Without s1's planned destination in
    // the exclude set the replacement for s0 would therefore land on third.
    val noShuffle = new Random(new java.util.Random:
      override def nextInt(bound: Int): Int = bound - 1)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- net.createDevice(fourthDeviceId)
      _ <- tombstone(net.secondDeviceId)
      _ <- writePending(List((s0, boot, net.secondDeviceId), (s1, boot, net.thirdDeviceId)))
      task = startTask(noShuffle)
      _ <- awaitUntil("the destination to be replaced")(
             pendingTransfers().map(!_.contains((s0, boot, net.secondDeviceId))))
      remaining <- pendingTransfers()
    yield
      remaining should contain((s0, boot, fourthDeviceId))
      remaining should not contain((s0, boot, net.thirdDeviceId))

  atest("a pending transfer is kept, not dropped, when no new destination is selectable"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    val planned = (s0, boot, net.secondDeviceId)
    for
      _ <- net.createSecondDevice()
      // With the second device gone the set holds only the source device, which selection can
      // return only as a soft-excluded fallback and which is not a legal destination.
      _ <- tombstone(net.secondDeviceId)
      _ <- writePending(List(planned))
      task = startTask()
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      remaining <- pendingTransfers()
      src <- statusOf(boot, s0)
    yield
      remaining should be(List(planned))
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      task.completed.isCompleted should be(false)

  atest("classify treats a source-death rebuild onto the planned destination as InFlight"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      // The state FailedStorageDeviceDurableTask leaves after rebuilding a store whose transfer
      // source died: the source is a tombstone that no longer lists the store, and the planned
      // destination holds a Rebuilding entry for it.
      _ <- updateDevice(net.secondDeviceId)(_.copy(hostId = fixed_ids.FailedHostId, status = StorageDeviceState.DeviceStatus.Failed))
      _ <- updateDevice(net.thirdDeviceId)(
             _.setStoreEntry(s0, StorageDeviceState.StoreStatus.Rebuilding, None))
      phase <- SetRebalanceDurableTask.classify(client, (s0, net.secondDeviceId, net.thirdDeviceId))
    yield
      phase should be(SetRebalanceDurableTask.Phase.InFlight)

  atest("classify treats a store that landed Offline on a shutting-down destination as Completed"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      // What updateStateForTransferredStore leaves when the destination was asked to shut down
      // while the bytes were in flight: the source no longer lists the store, and the
      // destination's entry is Offline rather than Active.
      _ <- updateDevice(net.thirdDeviceId)(st =>
             st.setStoreEntry(s0, StorageDeviceState.StoreStatus.Offline, None)
               .copy(status = StorageDeviceState.DeviceStatus.ShuttingDown))
      phase <- SetRebalanceDurableTask.classify(client, (s0, net.secondDeviceId, net.thirdDeviceId))
    yield
      phase should be(SetRebalanceDurableTask.Phase.Completed)

  // ---- Device death mid-transfer, through the real FailedStorageDeviceDurableTask ------

  /** The TransferringIn and TransferringOut entries on `deviceId`: the halves of transfers. */
  private def transferEntries(deviceId: StorageDeviceId): Future[Map[StoreId, StorageDeviceState.StoreEntry]] =
    given ExecutionContext = executionContext
    client.getStorageDeviceState(deviceId).map: ds =>
      ds.stores.filter: (_, e) =>
        e.status == StorageDeviceState.StoreStatus.TransferringIn ||
        e.status == StorageDeviceState.StoreStatus.TransferringOut

  atest("a destination dying mid-transfer restores the source and the transfer is retried elsewhere"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- writePending(List((s0, boot, net.secondDeviceId)))
      task = startTask()
      _ <- awaitUntil("the transfer to start")(
             statusOf(net.secondDeviceId, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringIn)))

      // The drain disowns the destination's TransferringIn entry and puts the source back.
      _ <- failAndDrain(net.secondDeviceId)
      srcAfterDrain <- client.getStorageDeviceState(boot)

      // The only usable non-pool device left in the set is the third one.
      _ <- awaitUntil("the destination to be replaced")(
             pendingTransfers().map(_ == List((s0, boot, net.thirdDeviceId))))
      _ <- driveToCompletion(task)
      remaining <- pendingTransfers()
      dst <- statusOf(net.thirdDeviceId, s0)
      src <- statusOf(boot, s0)
      dead <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      // The task polls every 50 ms, so by the time this is read it may already have restarted
      // the transfer toward the third device. What must not survive is the half naming the
      // dead device.
      srcAfterDrain.stores(s0) should not be
        StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringOut, Some(net.secondDeviceId))
      remaining shouldBe empty
      dst should be(Some(StorageDeviceState.StoreStatus.Active))
      src should be(None)
      dead.stores.get(s0) should be(None)

  atest("a source dying mid-transfer is waited out while it rebuilds, then the task finishes"):
    given ExecutionContext = executionContext
    val s0 = storeId(0)
    val planned = (s0, net.secondDeviceId, net.thirdDeviceId)
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      // Put store 0 on the second device so that failing it costs one replica, not three.
      _ <- net.simulateTransferComplete(s0, boot, net.secondDeviceId)
      _ <- writePending(List(planned))
      task = startTask()
      _ <- awaitUntil("the transfer to start")(
             statusOf(net.thirdDeviceId, s0).map(_.contains(StorageDeviceState.StoreStatus.TransferringIn)))

      // The drain owns store 0 (TransferringOut, pool names the second device) and rebuilds it.
      // The set now holds the bootstrap device, soft-excluded as a pool device, and the third
      // device, so the rebuild lands on the planned destination.
      _ <- failAndDrain(net.secondDeviceId)
      rebuilding <- statusOf(net.thirdDeviceId, s0)

      // Many passes while the store rebuilds. Nothing may start, replace, or drop anything.
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      duringRebuild <- pendingTransfers()
      bootTransfers <- transferEntries(boot)
      thirdTransfers <- transferEntries(net.thirdDeviceId)
      stillRebuilding <- statusOf(net.thirdDeviceId, s0)
      doneEarly = task.completed.isCompleted

      // The destination host finishes the rebuild, as Host.markRebuiltStoreActive does.
      _ <- completeRebuild(net.thirdDeviceId, s0)
      _ <- driveToCompletion(task)
      remaining <- pendingTransfers()
      dst <- statusOf(net.thirdDeviceId, s0)
    yield
      rebuilding should be(Some(StorageDeviceState.StoreStatus.Rebuilding))
      duringRebuild should be(List(planned))
      bootTransfers shouldBe empty
      thirdTransfers shouldBe empty
      stillRebuilding should be(Some(StorageDeviceState.StoreStatus.Rebuilding))
      doneEarly should be(false)
      remaining shouldBe empty
      dst should be(Some(StorageDeviceState.StoreStatus.Active))

/** Replication(10, 6): floor min(6 + 2, 10 - 1) = 8, so two of the ten stores may be in flight at
 *  once. (The harness needs writeThreshold > width / 2, which rules out narrower pools that admit
 *  two transfers.) */
class ParallelSetRebalanceDurableTaskSuite extends SetRebalanceDurableTaskSuiteBase:
  override def testIda: IDA = Replication(10, 6)

  atest("several admissible transfers are in flight at once, bounded by the floor"):
    given ExecutionContext = executionContext
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- writePending(List(
             (storeId(0), boot, net.secondDeviceId),
             (storeId(1), boot, net.thirdDeviceId),
             (storeId(2), boot, net.secondDeviceId)))
      task = startTask()
      _ <- awaitUntil("two transfers to be in flight together")(countTransferringOut(boot).map(_ >= 2))
      // Several more passes: the third must still be held back by the floor.
      _ <- awaitPasses(task.testingOnlyCompletedPasses, 5)
      inFlight <- countTransferringOut(boot)
      _ <- driveToCompletion(task)
      remaining <- pendingTransfers()
    yield
      inFlight should be(2)
      remaining shouldBe empty

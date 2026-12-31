package io.github.aspen_ddp.aspen.common.metadata.management

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceSetId}
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.aspen.compute.DurableTask

import scala.concurrent.{ExecutionContext, Future}

/** Shared by the suites that run pool migrations: stops every task a test started, and makes migration targets */
trait MigrationTestHarness extends IntegrationTestSuite with FailedStorageDeviceTestHarness:

  private var tasks: List[DurableTask] = Nil

  // Runs on failure and timeout too, so a failed test cannot leave a task polling.
  override def subFixtureSetup(): Unit = tasks = Nil

  override def subFixtureTeardown(): Unit = synchronized:
    tasks.foreach(_.stop())
    tasks = Nil

  /** `task`, which is stopped when the test ends */
  protected def stopAtEnd[T <: DurableTask](task: T): T = synchronized:
    tasks ::= task
    task

  /** Whether a client's transaction changes the object, rather than only locking it */
  protected def updates(p: TxPrepare, ptr: ObjectPointer): Boolean =
    p.fromClient && p.txd.allReferencedObjectsSet.exists(_.id == ptr.id) && !p.txd.lockOnlyObjects.contains(ptr.id)

  /** A new level-0 set holding only the new device `deviceId`, ready to be a migration target. */
  protected def targetWithDevice(deviceId: StorageDeviceId, name: String): Future[StorageDeviceSetId] =
    given ExecutionContext = executionContext
    for
      _ <- net.createDevice(deviceId)
      _ <- waitForTransactionsToComplete()
      targetSetId <- client.createStorageDeviceSet(name, level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.moveDeviceToSet(deviceId, targetSetId)
      _ <- waitForTransactionsToComplete()
    yield targetSetId

  protected def targetWithSecondDevice(name: String): Future[StorageDeviceSetId] =
    targetWithDevice(net.secondDeviceId, name)

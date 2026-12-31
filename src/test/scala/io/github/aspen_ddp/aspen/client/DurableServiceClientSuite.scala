package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores, PinAudit, TestNetwork}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyAlreadyExists, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.DoesNotExist
import io.github.aspen_ddp.aspen.compute.ServiceEntry

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}

/** AspenClient's registration of DurableServices in the caller's transaction. No host here runs an executor, so nothing
  * claims the services
  */
class DurableServiceClientSuite extends IntegrationTestSuite with LaggingStores:

  private given ExecutionContext = executionContext

  // For LaggingStores
  override def testHostOptions: TestNetwork.HostOptions = TestNetwork.HostOptions(clientStatusCache = true)

  private val typeUUID = UUID.fromString("5e0c1f0a-52b4-4c55-9d2c-3d5f0a1b7c11")
  private val stateKey = Key("state")
  private val initialState = Map(stateKey -> Array[Byte](1, 2, 3))

  // Stands for an object of the caller's
  private val callerKey = Key(Array[Byte](99))

  private def servicesTkvl: TieredKeyValueList =
    TieredKeyValueList(client, KVObjectRootManager(client, Radicle.ServicesTreeKey, radicle))

  private def entry(serviceUUID: UUID): Future[Option[ServiceEntry]] =
    servicesTkvl.get(Key(serviceUUID)).map(_.map(vs => ServiceEntry.decode(vs.value.bytes)))

  private def writeCallerKey()(using tx: Transaction): Unit =
    tx.update(radicle, None, None, List(DoesNotExist(callerKey)), List(Insert(callerKey, Array[Byte](1))))

  private def callerKeyWritten(): Future[Boolean] =
    client.read(radicle).map(_.contents.contains(callerKey))

  private def register(serviceUUID: UUID): Future[KeyValueObjectPointer] =
    for
      ptr <- client.transact(tx => client.prepareRegisterDurableService(typeUUID, serviceUUID, initialState)(using tx))
      _ <- waitForTransactionsToComplete()
    yield ptr

  private def unregister(serviceUUID: UUID): Future[Unit] =
    for
      _ <- client.transact(tx => client.prepareUnregisterDurableService(serviceUUID)(using tx))
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("registration commits with the caller's transaction"):
    val id = UUID.randomUUID()
    val audit = new PinAudit(client)
    for
      ptr <- client.transact: tx =>
        given Transaction = tx
        writeCallerKey()
        client.prepareRegisterDurableService(typeUUID, id, initialState)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      written <- callerKeyWritten()
      found <- client.getDurableServiceState(id)
      registered <- entry(id)
      state <- client.read(ptr)
    yield
      written shouldBe true
      found shouldBe Some(ptr)
      registered shouldBe Some(ServiceEntry(typeUUID, ServiceEntry.UnclaimedHostId, HLCTimestamp.Zero, ptr))
      ptr.poolId shouldBe Radicle.poolId
      state.contents.keySet shouldBe Set(stateKey)
      state.contents(stateKey).value.bytes shouldBe initialState(stateKey)
      // The caller's insert is no pin, so the registration is
      audit.unpinned shouldBe empty

  atest("an aborted transaction registers nothing"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      _ <- client.prepareRegisterDurableService(typeUUID, id, initialState)(using tx)
      _ = tx.abort(new Exception("the caller gave up"))
      _ <- waitForTransactionsToComplete()
      found <- client.getDurableServiceState(id)
    yield
      found shouldBe None

  atest("a second registration of one id fails"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      ptr <- register(id)
      err <- client.prepareRegisterDurableService(typeUUID, id, initialState)(using tx).failed
      // Aborted, so what else the caller stages cannot commit
      aborted <- tx.result.failed
      found <- client.getDurableServiceState(id)
    yield
      err shouldBe a[KeyAlreadyExists]
      aborted shouldBe a[KeyAlreadyExists]
      found shouldBe Some(ptr)

  // A replay carries the requirements of a registration decided before the service existed, as this late commit does.
  // The id is free again when it arrives, so only the pin on the tree node refuses it. A re-delivery of the committed
  // transaction's own messages would not test that: stores refuse those by its id
  atest("a replayed registration after unregistering adds nothing"):
    val id = UUID.randomUUID()
    val late = client.newTransaction()
    for
      _ <- client.prepareRegisterDurableService(typeUUID, id, initialState)(using late)
      _ <- register(id)
      _ <- unregister(id)
      err <- late.commit().failed
      _ <- waitForTransactionsToComplete()
      found <- client.getDurableServiceState(id)
    yield
      err shouldBe a[TransactionAborted]
      found shouldBe None

  atest("unregistering removes the entry and the state object"):
    val id = UUID.randomUUID()
    for
      ptr <- register(id)
      audit = new PinAudit(client)
      _ <- client.transact: tx =>
        given Transaction = tx
        writeCallerKey()
        client.prepareUnregisterDurableService(id)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      written <- callerKeyWritten()
      found <- client.getDurableServiceState(id)
      registered <- entry(id)
      err <- client.read(ptr).failed
    yield
      written shouldBe true
      found shouldBe None
      registered shouldBe None
      err shouldBe an[InvalidObject]
      audit.unpinned shouldBe empty

  atest("unregistering an unknown id stages nothing"):
    val tx = client.newTransaction()
    for
      _ <- client.prepareUnregisterDurableService(UUID.randomUUID())(using tx)
      stagedNothing = tx.isEmpty
      _ <- tx.commit()
    yield
      stagedNothing shouldBe true

  atest("a lease renewal under an unregistration aborts it, and the retry succeeds"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      ptr <- register(id)
      _ <- client.prepareUnregisterDurableService(id)(using tx)
      // The entry as its owner's renewal rewrites it
      renewed = ServiceEntry(typeUUID, UUID.randomUUID(), HLCTimestamp.now, ptr)
      _ <- client.transact(tx => servicesTkvl.set(Key(id), Value(renewed.encode()))(using tx))
      _ <- waitForTransactionsToComplete()
      err <- tx.commit().failed
      _ <- waitForTransactionsToComplete()
      kept <- entry(id)
      state <- client.read(ptr)
      _ <- unregister(id)
      found <- client.getDurableServiceState(id)
    yield
      err shouldBe a[TransactionAborted]
      kept shouldBe Some(renewed)
      state.contents.keySet shouldBe Set(stateKey)
      found shouldBe None

  atest("a registration no store has applied yet is found"):
    val id = UUID.randomUUID()
    for
      release <- undecided:
        client.transact(tx => client.prepareRegisterDurableService(typeUUID, id, initialState)(using tx)).map(_ => ())
      waiting = Promise[Unit]()
      _ = net.observeRead = r => if r.awaitCommit.nonEmpty then waiting.trySuccess(())
      finding = client.getDurableServiceState(id)
      // The settled read waits for the registration. Without one, `finding` would complete first, with None
      _ <- Future.firstCompletedOf(List(waiting.future, finding))
      _ = net.observeRead = _ => ()
      _ = release()
      found <- finding
    yield
      found shouldBe defined

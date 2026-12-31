package io.github.aspen_ddp.aspen.client

import com.github.benmanes.caffeine.cache.Ticker
import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LaggingStores, PinAudit, TestNetwork}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, Root, SinglePoolNodeAllocator, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{Read, ServiceMessage}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyAlreadyExists, KeyValueObjectPointer,
  ObjectId, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.compute.ServiceEntry

import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}

/** AspenClient's registration of DurableServices in the caller's transaction, and its messages to them. No host here runs
  * an executor, so nothing claims the services but the tests
  */
class DurableServiceClientSuite extends IntegrationTestSuite with LaggingStores:

  private given ExecutionContext = executionContext

  // The client's clock for cached hosts of services. Only the tests move it
  private val clientNanos = new AtomicLong(0)
  private val clientTicker: Ticker = () => clientNanos.get

  // The status cache is for LaggingStores
  override def testHostOptions: TestNetwork.HostOptions =
    TestNetwork.HostOptions(clientStatusCache = true, clientTicker = clientTicker)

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

  /** Replaces the services tree with an empty one whose tier-0 nodes have room for one service each */
  private def useOneEntryNodes(): Future[Unit] =
    val allocator = PoolObjectAllocatorId(Radicle.poolId)
    val nodeAllocator = new NodeAllocator(client,
      List((allocator, 220), (allocator, SinglePoolNodeAllocator.DefaultMaxNodeSize)))
    for
      kvos <- client.read(radicle)
      _ <- client.transact: tx =>
        given Transaction = tx
        Root.create(client, ByteArrayKeyOrdering, nodeAllocator).map: root =>
          tx.update(radicle, None, None, List(KeyRevision(Radicle.ServicesTreeKey,
            kvos.contents(Radicle.ServicesTreeKey).revision)), List(Insert(Radicle.ServicesTreeKey, root.encode())))
      _ <- waitForTransactionsToComplete()
    yield ()

  // Removing the only entry of a node reads the node to its right, to join with it. Here that node goes between the
  // read of its link and the read of the node itself, as its own service is unregistered
  atest("unregistering survives the removal of the neighboring node"):
    val id = new UUID(1, 0)
    val neighborId = new UUID(2, 0)
    val reading = Promise[Unit]()
    @volatile var heldRead: Option[UUID] = None
    var held = List[Read]()
    val tx = client.newTransaction()
    for
      _ <- useOneEntryNodes()
      ptr <- register(id)
      _ <- register(neighborId)
      node <- servicesTkvl.getContainingNode(Key(id)).map(_.get)
      neighbor <- servicesTkvl.getContainingNode(Key(neighborId)).map(_.get)
      _ = node.keys shouldBe Set(Key(id))
      _ = neighbor.keys shouldBe Set(Key(neighborId))
      neighborPtr = KeyValueObjectPointer(ObjectId(neighbor.nodeUUID), Radicle.poolId)

      // Hold back the unregistration's first read of the neighbor
      _ = net.observeRead = r =>
        if heldRead.isEmpty && r.objectPointer.id == neighborPtr.id then
          heldRead = Some(r.readUUID)
      _ = net.dropClientRequest =
        case r: Read if heldRead.contains(r.readUUID) =>
          held = r :: held
          reading.trySuccess(())
          true
        case _ => false
      unregistering = client.prepareUnregisterDurableService(id)(using tx)
      _ <- Future.firstCompletedOf(List(reading.future, unregistering))
      sawNeighbor = reading.isCompleted

      _ <- unregister(neighborId)
      gone <- client.read(neighborPtr).failed
      _ = net.dropClientRequest = _ => false
      _ = net.observeRead = _ => ()
      _ = held.foreach(r => net.hostFor(r.toStore).receiveClientRequest(r))
      _ = handleEvents()

      _ <- unregistering
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      found <- client.getDurableServiceState(id)
      err <- client.read(ptr).failed
    yield
      sawNeighbor shouldBe true
      gone shouldBe an[InvalidObject]
      found shouldBe None
      err shouldBe an[InvalidObject]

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

  private val message = Array[Byte](4, 5, 6)

  private def setEntry(serviceUUID: UUID, encoded: Array[Byte]): Future[Unit] =
    for
      _ <- client.transact(tx => servicesTkvl.set(Key(serviceUUID), Value(encoded))(using tx))
      _ <- waitForTransactionsToComplete()
    yield ()

  /** Rewrites the service's entry as a claim by `host` does */
  private def claim(serviceUUID: UUID, host: HostId, statePointer: KeyValueObjectPointer): Future[Unit] =
    setEntry(serviceUUID, ServiceEntry(typeUUID, host.uuid, HLCTimestamp.now, statePointer).encode())

  /** The hosts that messages to the service were sent to, in order */
  private def messagedHosts(serviceUUID: UUID): List[HostId] =
    net.capturedHostMessages.collect:
      case m: ServiceMessage if m.serviceUUID == serviceUUID => m.toHost

  /** Runs `body` and counts its reads of the services tree node that holds the service's entry */
  private def countEntryReads(serviceUUID: UUID)(body: => Future[Unit]): Future[Int] =
    var reads = Set[UUID]()
    for
      node <- servicesTkvl.getContainingNode(Key(serviceUUID)).map(_.get)
      _ = net.observeRead = r => if r.objectPointer.id.uuid == node.nodeUUID then reads += r.readUUID
      _ <- body
      _ = net.observeRead = _ => ()
    yield reads.size

  atest("100 messages read the services tree once"):
    val id = UUID.randomUUID()
    val host = HostId(UUID.randomUUID())
    for
      ptr <- register(id)
      _ <- claim(id, host, ptr)
      reads <- countEntryReads(id):
        (1 to 100).foldLeft(Future.unit)((previous, _) => previous.flatMap(_ => client.sendServiceMessage(id, message)))
    yield
      reads shouldBe 1
      messagedHosts(id) shouldBe List.fill(100)(host)

  atest("messages sent at once to one service share a lookup"):
    val id = UUID.randomUUID()
    val host = HostId(UUID.randomUUID())
    for
      ptr <- register(id)
      _ <- claim(id, host, ptr)
      reads <- countEntryReads(id):
        Future.sequence(List.fill(100)(client.sendServiceMessage(id, message))).map(_ => ())
    yield
      reads shouldBe 1
      messagedHosts(id) shouldBe List.fill(100)(host)

  atest("an unclaimed service is not cached"):
    val id = UUID.randomUUID()
    val host = HostId(UUID.randomUUID())
    for
      _ <- client.sendServiceMessage(id, message) // Not registered yet
      ptr <- register(id)
      _ <- client.sendServiceMessage(id, message)
      sentUnclaimed = messagedHosts(id)
      _ <- claim(id, host, ptr)
      _ <- client.sendServiceMessage(id, message)
    yield
      sentUnclaimed shouldBe Nil
      messagedHosts(id) shouldBe List(host)

  atest("a failed lookup is not cached"):
    val id = UUID.randomUUID()
    val host = HostId(UUID.randomUUID())
    for
      ptr <- register(id)
      _ <- setEntry(id, Array[Byte](1)) // Cannot be decoded
      err <- client.sendServiceMessage(id, message).failed
      _ <- claim(id, host, ptr)
      _ <- client.sendServiceMessage(id, message)
    yield
      err shouldBe a[java.nio.BufferUnderflowException]
      messagedHosts(id) shouldBe List(host)

  atest("after expiry a moved service is found"):
    val id = UUID.randomUUID()
    val oldHost = HostId(UUID.randomUUID())
    val newHost = HostId(UUID.randomUUID())
    for
      ptr <- register(id)
      _ <- claim(id, oldHost, ptr)
      _ <- client.sendServiceMessage(id, message)
      _ <- claim(id, newHost, ptr)
      _ = clientNanos.addAndGet(5.seconds.toNanos - 1)
      _ <- client.sendServiceMessage(id, message)
      current <- client.getServiceHost(id)
      _ = clientNanos.addAndGet(1)
      _ <- client.sendServiceMessage(id, message)
    yield
      messagedHosts(id) shouldBe List(oldHost, oldHost, newHost)
      // Its other callers see the move at once
      current shouldBe Some(newHost)

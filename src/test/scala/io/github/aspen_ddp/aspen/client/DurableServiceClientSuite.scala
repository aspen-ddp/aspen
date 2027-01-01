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

  /** Whether the service was registered */
  private def unregister(serviceUUID: UUID): Future[Boolean] =
    for
      removed <- client.transact(tx => client.prepareUnregisterDurableService(serviceUUID)(using tx))
      _ <- waitForTransactionsToComplete()
    yield removed

  /** Runs `op`, and `meanwhile` between `op`'s first read of the object being sent and its stores receiving it. Fails
    * if `op` completes without reading the object
    */
  private def whileReading[T](pointer: KeyValueObjectPointer)(op: => Future[T])(meanwhile: => Future[Unit]): Future[T] =
    val reading = Promise[Unit]()
    @volatile var heldRead: Option[UUID] = None
    var held = List[Read]()
    net.observeRead = r =>
      if heldRead.isEmpty && r.objectPointer.id == pointer.id then
        heldRead = Some(r.readUUID)
    net.dropClientRequest =
      case r: Read if heldRead.contains(r.readUUID) =>
        held = r :: held
        reading.trySuccess(())
        true
      case _ => false
    val running = op
    for
      _ <- Future.firstCompletedOf(List(reading.future, running))
      _ = withClue("The object was not read: "):
        reading.isCompleted shouldBe true
      _ <- meanwhile
      _ = net.dropClientRequest = _ => false
      _ = net.observeRead = _ => ()
      _ = held.foreach(r => net.hostFor(r.toStore).receiveClientRequest(r))
      _ = handleEvents()
      result <- running
    yield result

  /** Deletes a service's state object and leaves its entry, as unregistering never does */
  private def deleteState(pointer: KeyValueObjectPointer): Future[Unit] =
    for
      state <- client.read(pointer)
      _ <- client.transact: tx =>
        tx.setRefcount(pointer, state.refcount, state.refcount.decrement())
        Future.unit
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
      removed <- client.transact: tx =>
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
      removed shouldBe true
      written shouldBe true
      found shouldBe None
      registered shouldBe None
      err shouldBe an[InvalidObject]
      audit.unpinned shouldBe empty

  atest("unregistering an unknown id stages nothing"):
    val tx = client.newTransaction()
    for
      removed <- client.prepareUnregisterDurableService(UUID.randomUUID())(using tx)
      stagedNothing = tx.isEmpty
      _ <- tx.commit()
    yield
      removed shouldBe false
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

      removed <- whileReading(neighborPtr)(client.prepareUnregisterDurableService(id)(using tx)):
        for
          _ <- unregister(neighborId)
          gone <- client.read(neighborPtr).failed
        yield gone shouldBe an[InvalidObject]
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      found <- client.getDurableServiceState(id)
      err <- client.read(ptr).failed
    yield
      removed shouldBe true
      found shouldBe None
      err shouldBe an[InvalidObject]

  atest("unregistering succeeds if another unregistration commits after the entry was read"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      ptr <- register(id)
      removed <- whileReading(ptr)(client.prepareUnregisterDurableService(id)(using tx)):
        unregister(id).map(_ => ())
      stagedNothing = tx.isEmpty
      _ <- tx.commit()
      found <- client.getDurableServiceState(id)
    yield
      removed shouldBe false
      stagedNothing shouldBe true
      found shouldBe None

  atest("unregistering a service whose state object is gone removes its entry alone"):
    val id = UUID.randomUUID()
    for
      ptr <- register(id)
      _ <- deleteState(ptr)
      audit = new PinAudit(client)
      removed <- unregister(id)
      _ = audit.stop()
      registered <- entry(id)
      again <- unregister(id)
    yield
      removed shouldBe true
      registered shouldBe None
      again shouldBe false
      audit.unpinned shouldBe empty

  atest("a renewal of a service whose state object is gone does not keep its entry"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      ptr <- register(id)
      removed <- whileReading(ptr)(client.prepareUnregisterDurableService(id)(using tx)):
        for
          _ <- deleteState(ptr)
          _ <- claim(id, HostId(UUID.randomUUID()), ptr)
        yield ()
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      registered <- entry(id)
    yield
      removed shouldBe true
      registered shouldBe None

  atest("unregistering removes a service registered again after the entry was read"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    val registeredAgain = Promise[KeyValueObjectPointer]()
    for
      ptr <- register(id)
      removed <- whileReading(ptr)(client.prepareUnregisterDurableService(id)(using tx)):
        for
          _ <- unregister(id)
          newPtr <- register(id)
        yield registeredAgain.success(newPtr)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      newPtr <- registeredAgain.future
      registered <- entry(id)
      err <- client.read(newPtr).failed
    yield
      newPtr should not be ptr
      removed shouldBe true
      registered shouldBe None
      err shouldBe an[InvalidObject]

  atest("an entry that cannot be decoded is neither removed nor taken for an unknown id"):
    val id = UUID.randomUUID()
    val tx = client.newTransaction()
    for
      _ <- register(id)
      _ <- setEntry(id, Array[Byte](1))
      err <- client.prepareUnregisterDurableService(id)(using tx).failed
      aborted <- tx.commit().failed
      lookupErr <- client.getDurableServiceState(id).failed
      kept <- servicesTkvl.get(Key(id))
    yield
      err shouldBe a[AspenClient.CorruptServiceEntry]
      err.asInstanceOf[AspenClient.CorruptServiceEntry].serviceUUID shouldBe id
      aborted shouldBe err
      lookupErr shouldBe a[AspenClient.CorruptServiceEntry]
      kept shouldBe defined

  /** Makes every read of the services tree fail */
  private def breakServicesTree(): Future[Unit] =
    for
      kvos <- client.read(radicle)
      _ <- client.transact: tx =>
        tx.update(radicle, None, None, List(KeyRevision(Radicle.ServicesTreeKey,
          kvos.contents(Radicle.ServicesTreeKey).revision)), List(Insert(Radicle.ServicesTreeKey, Array[Byte](1))))
        Future.unit
      _ <- waitForTransactionsToComplete()
    yield ()

  // The state object is staged by then. The caller ignores the failure, and has a transaction that could commit
  atest("a failed registration or unregistration aborts the transaction"):
    def failing(stage: Transaction => Future[Any]): Future[(Throwable, Throwable)] =
      val tx = client.newTransaction()
      writeCallerKey()(using tx)
      tx.replaySafe("test")
      for
        err <- stage(tx).failed
        aborted <- tx.commit().failed
      yield (err, aborted)
    for
      _ <- breakServicesTree()
      (registerErr, registerAborted) <- failing: tx =>
        client.prepareRegisterDurableService(typeUUID, UUID.randomUUID(), initialState)(using tx)
      (unregisterErr, unregisterAborted) <- failing: tx =>
        client.prepareUnregisterDurableService(UUID.randomUUID())(using tx)
      written <- callerKeyWritten()
    yield
      registerAborted shouldBe registerErr
      unregisterAborted shouldBe unregisterErr
      written shouldBe false

  atest("a second service in one transaction is refused, and not retried"):
    val id = UUID.randomUUID()
    val other = UUID.randomUUID()
    val registered = UUID.randomUUID()
    val attempts = new AtomicLong(0)

    def refused(second: Transaction => Future[Any]): Future[Throwable] =
      within(10.seconds, "The refusal"):
        client.transactUntilSuccessful: tx =>
          attempts.incrementAndGet()
          for
            _ <- client.prepareRegisterDurableService(typeUUID, id, initialState)(using tx)
            _ <- second(tx)
          yield ()
        .failed

    for
      // Each service has a tree node of its own, so that nothing else refuses the second one
      _ <- useOneEntryNodes()
      _ <- register(registered)
      registerErr <- refused(client.prepareRegisterDurableService(typeUUID, other, initialState)(using _))
      unregisterErr <- refused(client.prepareUnregisterDurableService(registered)(using _))
      _ <- waitForTransactionsToComplete()
      found <- Future.sequence(List(id, other, registered).map(client.getDurableServiceState))
    yield
      registerErr shouldBe MultipleDurableServices(other)
      unregisterErr shouldBe MultipleDurableServices(registered)
      attempts.get shouldBe 2
      found.map(_.isDefined) shouldBe List(false, false, true)

  atest("a transaction that found nothing to unregister can register a service"):
    val id = UUID.randomUUID()
    for
      _ <- client.transact: tx =>
        given Transaction = tx
        for
          _ <- client.prepareUnregisterDurableService(UUID.randomUUID())
          _ <- client.prepareRegisterDurableService(typeUUID, id, initialState)
        yield ()
      _ <- waitForTransactionsToComplete()
      found <- client.getDurableServiceState(id)
    yield
      found shouldBe defined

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

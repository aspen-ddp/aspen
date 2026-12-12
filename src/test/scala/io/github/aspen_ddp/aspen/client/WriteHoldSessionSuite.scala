package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.WriteHoldSession
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.network.{AdmitWrites, ClientId, ClientRequest, OpenWriteHold, WriteHoldOpened, WritesDrained, TxMessage, TxPrepare, TxPrepareResponse}
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.objects.{ObjectId, Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionId}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS, SECONDS}

/** Write-hold sessions (hot-object repair design, section 4): the client opens a hold at the stores of an object,
  * collects the writers in flight, admits them and releases, and a transaction can commit under an id chosen before it
  * exists. The stores' side is covered by FrontendWriteHoldSuite
  */
class WriteHoldSessionSuite extends IntegrationTestSuite:

  private val k0 = Key(Array[Byte](0))
  private val limit = FiniteDuration(60, SECONDS)

  private def newId(): TransactionId = TransactionId(UUID.randomUUID())

  private def kvObject(): Future[KeyValueObjectPointer] =
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(k0 -> Value(Array[Byte](0))))
               yield p
      _ <- net.waitForTransactionsToComplete()
    yield ptr

  /** An ordinary writer of `ptr` (rewrites k0) under `tx`, committing. Not awaited by the caller until it matters */
  private def writer(ptr: KeyValueObjectPointer, tx: Transaction): Future[Unit] =
    client.read(ptr).flatMap: kvos =>
      tx.update(ptr, None, None, List(KeyValueUpdate.KeyRevision(k0, kvos.contents(k0).revision)), List(Insert(k0, Array[Byte](9))))
      tx.commit().map(_ => ())

  /** A refcount no-op proof of `ptr` under `tx`, as RepairProofs.proveObjectLevel builds one */
  private def proof(ptr: KeyValueObjectPointer, tx: Transaction): Future[Unit] =
    tx.replaySafe("test proof")
    client.read(ptr).flatMap: read =>
      tx.setRefcount(ptr, read.refcount, read.refcount)
      tx.sharedLockRevision(ptr, read.revision)
      tx.commit().map(_ => ())

  /** Starts a writer of `ptr` under `wid` that stays in flight: its prepares reach the stores, which vote and lock, but
    * every later message of it is dropped (and recorded, to replay with `resumeWriter`) */
  private def stallWriter(ptr: KeyValueObjectPointer, wid: TransactionId): Future[Unit] =
    stalled = Nil
    net.recordTxMessage = m => m.transactionId == wid && !m.isInstanceOf[TxPrepare]
    net.dropTxMessage = m => m.transactionId == wid && !m.isInstanceOf[TxPrepare]
    client.read(ptr).map: kvos =>
      val tx = client.newTransactionWithId(wid)
      tx.update(ptr, None, None, List(KeyValueUpdate.KeyRevision(k0, kvos.contents(k0).revision)),
        List(Insert(k0, Array[Byte](9))))
      tx.commit()
      net.handleEvents()
    .flatMap(_ => awaitVotes(wid))

  /** What the stalled writer's messages were, oldest first */
  private var stalled: List[TxMessage] = Nil

  /** Completes once every store has voted on `wid`: the writer then holds its locks everywhere */
  private def awaitVotes(wid: TransactionId): Future[Unit] =
    stalled = stalled ::: net.takeRecordedTxMessages()
    if stalled.collect { case r: TxPrepareResponse => r.from }.toSet.size >= 3 then
      Future.unit
    else
      client.after(FiniteDuration(5, MILLISECONDS)).flatMap(_ => awaitVotes(wid))

  private def resumeWriter(): Unit =
    net.dropTxMessage = _ => false
    stalled.foreach(net.deliverTransactionMessage)
    stalled = Nil

  test("opened collects in-flight writers from a write threshold of stores"):
    val wid = newId()
    for
      ptr <- kvObject()
      _ <- stallWriter(ptr, wid)
      hold = client.openWriteHold(ptr, Set(), limit)
      inFlight <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
    yield
      hold.release()
      inFlight shouldBe Set(wid)

  test("admit completes once a write threshold of stores report drained"):
    val wid = newId()
    for
      ptr <- kvObject()
      _ <- stallWriter(ptr, wid)
      hold = client.openWriteHold(ptr, Set(), limit)
      _ <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
      admitted = hold.admit(Set(wid))
      _ = net.handleEvents()
      _ = admitted.isCompleted shouldBe false // the writer still holds its locks
      _ = resumeWriter()
      _ <- within(FiniteDuration(10, SECONDS), "admit")(admitted)
    yield
      hold.release()
      succeed

  test("a lost open is resent"):
    val dropped = new AtomicInteger(0)
    for
      ptr <- kvObject()
      // Two of three stores miss the first open, so a write threshold of answers needs a resend
      _ = net.dropClientRequest = {
        case r: OpenWriteHold if r.toStore.poolIndex < 2 && dropped.get < 2 =>
          dropped.incrementAndGet()
          true
        case _ => false
      }
      hold = client.openWriteHold(ptr, Set(), limit)
      inFlight <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
    yield
      hold.release()
      dropped.get shouldBe 2
      inFlight shouldBe Set()

  test("release unblocks held writers and stops resends"):
    val opens = new AtomicInteger(0)
    for
      ptr <- kvObject()
      // Store 2 never hears the open, so the session keeps resending to it until it is released
      _ = net.dropClientRequest = {
        case r: OpenWriteHold if r.toStore.poolIndex == 2 =>
          opens.incrementAndGet()
          true
        case _ => false
      }
      hold = client.openWriteHold(ptr, Set(), limit)
      _ <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
      w = writer(ptr, client.newTransaction())
      _ = net.handleEvents()
      _ = w.isCompleted shouldBe false
      _ = hold.release()
      _ <- within(FiniteDuration(10, SECONDS), "writer")(w)
      before = opens.get
      _ <- client.after(FiniteDuration(350, MILLISECONDS))
    yield
      before should be >= 1
      opens.get shouldBe before

  test("a transaction with a preset id commits under that id"):
    val id = newId()
    for
      ptr <- kvObject()
      _ = net.recordTxMessage = m => m.transactionId == id
      tx = client.newRepairTransaction(id)
      _ <- proof(ptr, tx)
      _ <- net.waitForTransactionsToComplete()
    yield
      tx.id shouldBe id
      val recorded: List[TxMessage] = net.takeRecordedTxMessages()
      recorded.exists(_.isInstanceOf[TxPrepare]) shouldBe true

  test("an exempt transaction passes the hold"):
    val pid = newId()
    for
      ptr <- kvObject()
      hold = client.openWriteHold(ptr, Set(pid), limit)
      _ <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
      w = writer(ptr, client.newTransaction())
      _ <- within(FiniteDuration(10, SECONDS), "exempt proof")(proof(ptr, client.newRepairTransaction(pid)))
      _ = net.handleEvents()
      _ = w.isCompleted shouldBe false // the ordinary writer is still withheld
      _ = hold.release()
      _ <- within(FiniteDuration(10, SECONDS), "writer")(w)
      _ <- net.waitForTransactionsToComplete()
    yield succeed

  test("a store whose open reply arrives after opened completed is not resent the open"):
    var tick: () => Boolean = () => true
    val timers = new BackgroundTaskManager(scala.concurrent.ExecutionContext.parasitic):
      override def retryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)
                                              (fn: => Boolean): BackgroundTaskManager.ScheduledTask =
        tick = () => fn
        BackgroundTaskManager.NoTask
    val sent = scala.collection.mutable.ListBuffer[ClientRequest]()
    val me = ClientId(new UUID(1, 1))
    val oid = ObjectId(new UUID(1, 2))
    val stores = List.tabulate(3)(i => StoreId(PoolId.BootstrapPoolId, i.toByte))
    val session = new WriteHoldSession(me, sent += _, timers, oid, Set(), limit, _ => ())
    session.start(stores, 2)
    def opensTo(s: StoreId) = sent.count { case r: OpenWriteHold => r.toStore == s; case _ => false }
    tick()
    opensTo(stores(2)) shouldBe 1
    session.receive(WriteHoldOpened(me, stores(0), session.holdId, Set()))
    session.receive(WriteHoldOpened(me, stores(1), session.holdId, Set()))
    session.opened.isCompleted.shouldBe(true)
    // The third store answers late, after opened completed
    session.receive(WriteHoldOpened(me, stores(2), session.holdId, Set()))
    (1 to 5).foreach(_ => tick())
    opensTo(stores(0)) shouldBe 1
    opensTo(stores(2)) shouldBe 1
    // Likewise a late WritesDrained ends the admit resends
    session.admit(Set())
    val admitsBefore = sent.count(_.isInstanceOf[AdmitWrites])
    admitsBefore shouldBe 3
    stores.foreach(s => session.receive(WritesDrained(me, s, session.holdId)))
    (1 to 5).foreach(_ => tick())
    sent.count(_.isInstanceOf[AdmitWrites]) shouldBe admitsBefore
    session.release()
    Future.successful(succeed)

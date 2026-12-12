package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.WriteHoldSession
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.network.{AdmitWrites, ClientId, ClientRequest, OpenWriteHold, ReleaseWriteHold,
  WriteHoldOpened, WritesDrained, TxMessage, TxPrepare, TxPrepareResponse}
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
  private val openWait = FiniteDuration(300, MILLISECONDS)

  private def newId(): TransactionId = TransactionId(UUID.randomUUID())

  /** A hold on `ptr` that counts every store's drain */
  private def open(ptr: KeyValueObjectPointer, exempt: Set[TransactionId]): WriteHold =
    client.openWriteHold(ptr, exempt, limit, openWait, None)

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
  private def awaitVotes(wid: TransactionId,
                         until: Long = System.nanoTime() + FiniteDuration(10, SECONDS).toNanos): Future[Unit] =
    stalled = stalled ::: net.takeRecordedTxMessages()
    if stalled.collect { case r: TxPrepareResponse => r.from }.toSet.size >= net.stores.size then
      Future.unit
    else if System.nanoTime() > until then
      Future.failed(new AssertionError(s"not every store voted on $wid"))
    else
      client.after(FiniteDuration(5, MILLISECONDS)).flatMap(_ => awaitVotes(wid, until))

  private def resumeWriter(): Unit =
    net.dropTxMessage = _ => false
    stalled.foreach(net.deliverTransactionMessage)
    stalled = Nil

  test("opened collects in-flight writers from every store"):
    val wid = newId()
    for
      ptr <- kvObject()
      _ <- stallWriter(ptr, wid)
      hold = open(ptr, Set())
      inFlight <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
    yield
      hold.release()
      inFlight shouldBe Set(wid)

  test("admit completes once a write threshold of stores report drained"):
    val wid = newId()
    for
      ptr <- kvObject()
      _ <- stallWriter(ptr, wid)
      hold = open(ptr, Set())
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
      hold = open(ptr, Set())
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
      hold = open(ptr, Set())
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
      hold = open(ptr, Set(pid))
      _ <- within(FiniteDuration(10, SECONDS), "opened")(hold.opened)
      w = writer(ptr, client.newTransaction())
      _ <- within(FiniteDuration(10, SECONDS), "exempt proof")(proof(ptr, client.newRepairTransaction(pid)))
      _ = net.handleEvents()
      _ = w.isCompleted shouldBe false // the ordinary writer is still withheld
      _ = hold.release()
      _ <- within(FiniteDuration(10, SECONDS), "writer")(w)
      _ <- net.waitForTransactionsToComplete()
    yield succeed


  // ---- The session alone, with its timers driven by hand ------------------------------------------------------------

  /** A session on three stores, `needed` 2, whose resend loop and openWait timer run only when a test calls `tick` and
    * `openWaitElapses`, and whose sends are recorded (or thrown by `failSend`)
    */
  private class Manual(drainExcluding: Option[StoreId] = None, width: Int = 3):
    var tick: () => Boolean = () => true
    var openWaitElapses: () => Unit = () => ()
    var failSend: ClientRequest => Boolean = _ => false
    val timers: BackgroundTaskManager = new BackgroundTaskManager(scala.concurrent.ExecutionContext.parasitic):
      override def retryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)
                                              (fn: => Boolean): BackgroundTaskManager.ScheduledTask =
        tick = () => fn
        BackgroundTaskManager.NoTask
      override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
        openWaitElapses = () => fn
        BackgroundTaskManager.NoTask
    val sent = scala.collection.mutable.ListBuffer[ClientRequest]()
    val me: ClientId = ClientId(new UUID(1, 1))
    val oid: ObjectId = ObjectId(new UUID(1, 2))
    val stores: List[StoreId] = List.tabulate(width)(i => StoreId(PoolId.BootstrapPoolId, i.toByte))
    val session = new WriteHoldSession(me, r => if failSend(r) then throw new RuntimeException("send") else sent += r,
      timers, oid, Set(), limit, openWait, drainExcluding, _ => ())
    session.start(stores, 2)

    def opensTo(s: StoreId): Int = sent.count { case r: OpenWriteHold => r.toStore == s; case _ => false }
    def admitsTo(s: StoreId): List[AdmitWrites] = sent.toList.collect { case r: AdmitWrites if r.toStore == s => r }
    def opened(i: Int, inFlight: Set[TransactionId] = Set()): Unit =
      session.receive(WriteHoldOpened(me, stores(i), session.holdId, inFlight))
    def drained(i: Int): Unit = session.receive(WritesDrained(me, stores(i), session.holdId))

  test("opened waits for every store until openWait, then completes at a write threshold"):
    val m = Manual()
    m.opened(0)
    m.opened(1, Set(TransactionId(new UUID(2, 1))))
    m.session.opened.isCompleted shouldBe false
    m.openWaitElapses()
    m.session.opened.value.flatMap(_.toOption) shouldBe Some(Set(TransactionId(new UUID(2, 1))))
    m.session.release()
    Future.successful(succeed)

  test("opened completes at once when every store answered"):
    val m = Manual()
    (0 until 3).foreach(i => m.opened(i))
    m.session.opened.value.flatMap(_.toOption) shouldBe Some(Set())
    m.session.release()
    Future.successful(succeed)

  test("opened fails at openWait when fewer than a write threshold answered"):
    val m = Manual()
    m.opened(0)
    m.openWaitElapses()
    m.session.opened.value.exists(_.isFailure) shouldBe true
    m.session.release()
    Future.successful(succeed)

  test("an open reply after the admit admits its new writers at every store and needs fresh drains"):
    val w1 = TransactionId(new UUID(2, 1))
    val late = TransactionId(new UUID(2, 2))
    val m = Manual()
    m.opened(0, Set(w1))
    m.opened(1)
    m.openWaitElapses()
    val admitted = m.session.admit(Set(w1))
    m.drained(0)
    m.session.receive(WriteHoldOpened(m.me, m.stores(2), m.session.holdId, Set(late, w1)))
    withClue("every store is sent the union: "):
      m.stores.map(s => m.admitsTo(s).last.admitted) shouldBe List.fill(3)(Set(w1, late))
    // Store 0's drain predates the late writer: it counts no more
    m.drained(1)
    admitted.isCompleted shouldBe false
    m.drained(0)
    admitted.isCompleted shouldBe true
    m.session.release()
    Future.successful(succeed)

  test("the drain of the excluded store does not count"):
    val m = Manual(drainExcluding = Some(StoreId(PoolId.BootstrapPoolId, 2)))
    (0 until 3).foreach(i => m.opened(i))
    val admitted = m.session.admit(Set())
    m.drained(2)
    m.drained(0)
    admitted.isCompleted shouldBe false
    m.drained(1)
    admitted.isCompleted shouldBe true
    m.session.release()
    Future.successful(succeed)

  test("an admit fails at once when too few stores other than the excluded one exist"):
    val m = Manual(drainExcluding = Some(StoreId(PoolId.BootstrapPoolId, 1)), width = 2)
    (0 until 2).foreach(i => m.opened(i))
    val admitted = m.session.admit(Set())
    admitted.value.exists(_.isFailure) shouldBe true
    m.session.release()
    Future.successful(succeed)

  test("a release whose send fails for one store still releases the others"):
    val m = Manual()
    m.failSend =
      case r: ReleaseWriteHold => r.toStore == m.stores(0)
      case _ => false
    m.session.release()
    m.sent.collect { case r: ReleaseWriteHold => r.toStore }.toSet shouldBe Set(m.stores(1), m.stores(2))
    Future.successful(succeed)

  test("a store whose open reply arrives after opened completed is not resent the open"):
    val m = Manual()
    m.tick()
    m.opensTo(m.stores(2)) shouldBe 1
    m.opened(0)
    m.opened(1)
    m.openWaitElapses()
    m.session.opened.isCompleted.shouldBe(true)
    // The third store answers late, after opened completed
    m.opened(2)
    (1 to 5).foreach(_ => m.tick())
    m.opensTo(m.stores(0)) shouldBe 1
    m.opensTo(m.stores(2)) shouldBe 1
    // Likewise a late WritesDrained ends the admit resends
    m.session.admit(Set())
    val admitsBefore = m.sent.count(_.isInstanceOf[AdmitWrites])
    admitsBefore shouldBe 3
    (0 until 3).foreach(m.drained)
    (1 to 5).foreach(_ => m.tick())
    m.sent.count(_.isInstanceOf[AdmitWrites]) shouldBe admitsBefore
    m.session.release()
    Future.successful(succeed)

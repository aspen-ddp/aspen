package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.client.internal.network.Messenger as ClientMessenger
import io.github.aspen_ddp.aspen.client.{AbortCause, ReadDriverClient, TransactionStatusCache}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.{ClientId, ClientRequest, HostMessage, TransactionFinalized, TransactionResolved, TransactionVote, TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRefcount}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{RefcountUpdate, TransactionDescription, TransactionDisposition, TransactionHorizon, TransactionId}
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOp, SlowOpPolicy}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.concurrent.ExecutionContext

class ClientTransactionDriverSuite extends AnyFunSuite with Matchers:

  private val horizon = 500.millis
  private val retransmit = 20.millis
  private val giveUp = TransactionHorizon.clientGiveUp(horizon)

  private val poolId = PoolId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
  private val pointer = DataObjectPointer(ObjectId(new UUID(0, 1)), poolId, Array[Byte]())
  private val ida = Replication(3, 2)
  private val client0 = ClientId(new UUID(0, 1))

  private class CountingMessenger extends ClientMessenger:
    val prepares = new AtomicInteger(0)
    def sendClientRequest(msg: ClientRequest): Unit = ()
    def sendTransactionMessage(msg: TxMessage): Unit =
      msg match
        case _: TxPrepare => prepares.incrementAndGet()
        case _ =>
    def sendTransactionMessages(msg: List[TxMessage]): Unit = msg.foreach(sendTransactionMessage)
    def sendHostMessage(msg: HostMessage): Unit = ()
    def dropCacheForStore(storeId: StoreId): Unit = ()

  private class TestClient(msgr: CountingMessenger, val tasks: BackgroundTaskManager) extends ReadDriverClient:
    val clientId: ClientId = ClientId(new UUID(0, 1))
    var policy: SlowOpPolicy = SlowOpPolicy.Default
    override def slowOps: SlowOpPolicy = policy
    val txStatusCache: TransactionStatusCache = TransactionStatusCache.NoCache
    def clientContext: ExecutionContext = ExecutionContext.global
    def backgroundTaskManager: BackgroundTaskManager = tasks
    private[client] val messenger: ClientMessenger = msgr
    private[aspen] def getSystemAttribute(key: String): Option[String] = None

  /** A transaction that started at `startMillis` */
  private def mktxd(startMillis: Long): TransactionDescription =
    val requirements = RefcountUpdate(pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 2)) :: Nil
    val start = HLCTimestamp(startMillis << 16)
    TransactionDescription(TransactionId(UUID.randomUUID()), start, pointer, 0, requirements, Nil, None, Nil, Nil, ida,
      Map(poolId -> ida))

  /** The driver's clock is `now`, and its periodic task never fires (an hour's delay): tests call `tick()` */
  private class Fixture:
    val tasks = new BackgroundTaskManager(ExecutionContext.global)
    val msgr = new CountingMessenger
    val client = new TestClient(msgr, tasks)
    var now = 1_000_000L
    var nanos = 5_000_000_000L
    def driver(age: FiniteDuration): SimpleClientTransactionDriver =
      val txd = mktxd(now - age.toMillis)
      SimpleClientTransactionDriver.factory(1.hour, horizon, () => now, () => nanos)(client, txd, Map())
        .asInstanceOf[SimpleClientTransactionDriver]
    def done(): Unit = tasks.shutdown(Duration.Zero)

  test("a client gives up with Unknown once the transaction is past the horizon plus MaxStartLead"):
    val f = new Fixture
    try
      val d = f.driver(giveUp - 1.milli)
      d.begin()
      val sent = f.msgr.prepares.get
      sent should be > 0
      d.tick()
      f.msgr.prepares.get should be > sent
      d.result.isCompleted should be(false)
      f.now += 2
      d.tick()
      d.result.value.get.get should be(ClientOutcome.Unknown)
      val after = f.msgr.prepares.get
      d.tick()
      f.msgr.prepares.get should be(after)
    finally f.done()

  test("a client still past the horizon at begin fails fast without sending"):
    val f = new Fixture
    try
      val d = f.driver(giveUp + 1.second)
      d.begin()
      d.result.value.get.get should be(ClientOutcome.Unknown)
      d.tick()
      f.msgr.prepares.get should be(0)
    finally f.done()

  test("a resolution before the give-up completes Committed or Aborted, and a later give-up changes nothing"):
    val f = new Fixture
    try
      val d = f.driver(giveUp - 1.milli)
      d.begin()
      d.receive(TransactionResolved(client0, StoreId(poolId, 1), d.txd.transactionId, committed = true))
      d.result.value.get.get should be(ClientOutcome.Committed)
      f.now += 1000
      d.tick()
      d.result.value.get.get should be(ClientOutcome.Committed)

      val d2 = f.driver(0.millis)
      d2.begin()
      d2.receive(TransactionResolved(client0, StoreId(poolId, 1), d2.txd.transactionId, committed = false))
      d2.result.value.get.get should be(ClientOutcome.Aborted(AbortCause.Unknown))
    finally f.done()

  private val pool2 = PoolId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
  private val pointer2 = DataObjectPointer(ObjectId(new UUID(0, 2)), pool2, Array[Byte]())
  private val ida2 = Replication(5, 3)

  private def mktxd2(startMillis: Long): TransactionDescription =
    val requirements = RefcountUpdate(pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 2)) ::
      RefcountUpdate(pointer2, ObjectRefcount(0, 1), ObjectRefcount(1, 2)) :: Nil
    TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp(startMillis << 16), pointer, 0, requirements,
      Nil, None, Nil, Nil, ida, Map(poolId -> ida, pool2 -> ida2))

  private def vote(d: ClientTransactionDriver, pool: PoolId, idx: Int,
                   disp: TransactionDisposition.Value = TransactionDisposition.VoteCommit,
                   stale: Boolean = false): Unit =
    d.receive(TransactionVote(client0, StoreId(pool, idx.toByte), d.txd.transactionId, disp, stale))

  private def resolved(d: ClientTransactionDriver, committed: Boolean): Unit =
    d.receive(TransactionResolved(client0, StoreId(poolId, 1), d.txd.transactionId, committed))

  test("two commit votes complete Committed; one does not"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0)
      d.result.isCompleted shouldBe false
      vote(d, poolId, 1)
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Committed))
    finally f.done()

  test("each object needs its own pool's write threshold"):
    val f = new Fixture
    try
      val d = SimpleClientTransactionDriver.factory(1.hour, horizon, () => f.now, () => f.nanos)(f.client, mktxd2(f.now), Map())
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      vote(d, pool2, 0); vote(d, pool2, 1)
      d.result.isCompleted shouldBe false
      vote(d, pool2, 2)
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Committed))
    finally f.done()

  test("abort votes never complete the driver"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      (0 until 3).foreach(i => vote(d, poolId, i, TransactionDisposition.VoteAbort))
      d.result.isCompleted shouldBe false
      resolved(d, false)
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Aborted(AbortCause.Other)))
    finally f.done()

  test("an abort whose received abort votes are all stale is Stale; one other abort vote makes it Other"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0, TransactionDisposition.VoteAbort, stale = true)
      vote(d, poolId, 1, TransactionDisposition.VoteCommit)
      vote(d, poolId, 2, TransactionDisposition.VoteAbort, stale = true)
      resolved(d, false)
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Aborted(AbortCause.Stale)))

      val d2 = f.driver(0.millis)
      d2.begin()
      vote(d2, poolId, 0, TransactionDisposition.VoteAbort, stale = true)
      vote(d2, poolId, 1, TransactionDisposition.VoteAbort)
      resolved(d2, false)
      d2.result.value shouldBe Some(scala.util.Success(ClientOutcome.Aborted(AbortCause.Other)))
    finally f.done()

  test("a duplicate vote counts once"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 0)
      d.result.isCompleted shouldBe false
    finally f.done()

  test("Undetermined is no vote"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1, TransactionDisposition.Undetermined)
      d.result.isCompleted shouldBe false
    finally f.done()

  test("after a vote-completion the driver keeps retransmitting until the leader's outcome"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      d.result.isCompleted shouldBe true
      d.stopped.isCompleted shouldBe false
      val sent = f.msgr.prepares.get
      d.tick()
      f.msgr.prepares.get should be > sent
      resolved(d, true)
      d.stopped.isCompleted shouldBe true
      val after = f.msgr.prepares.get
      d.tick()
      f.msgr.prepares.get shouldBe after
    finally f.done()

  test("after a vote-completion the driver stops at the give-up point with its result unchanged"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      f.now += giveUp.toMillis + 1
      d.tick()
      d.stopped.isCompleted shouldBe true
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Committed))
    finally f.done()

  /** The log lines, at Info or above, that name `txid`, with their levels.
    *
    * Captured on the driver's own logger (`scribe.Logging` names it by class) through `LogCapture`, never by swapping
    * root handlers: see `LogCapture`.
    */
  private def logNaming(txid: TransactionId)(f: => Unit): List[(scribe.Level, String)] =
    val lines = new java.util.concurrent.LinkedBlockingQueue[(scribe.Level, String)]()
    val handler = scribe.handler.LogHandler(scribe.Level.Debug): r =>
      val text = r.logOutput.plainText
      if text.contains(txid.toString) then lines.add((r.level, text))
    LogCapture.during(classOf[SimpleClientTransactionDriver].getName, handler)(f)
    lines.toArray(Array.empty[(scribe.Level, String)]).toList

  test("a leader abort after a vote commit is logged as a split, and the result stays Committed"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      val log = logNaming(d.txd.transactionId)(resolved(d, false))
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Committed))
      d.stopped.isCompleted shouldBe true
      log.map(_._1) shouldBe List(scribe.Level.Error)
      log.head._2 should include("Split decision")
    finally f.done()

  test("a differing second vote from the same store is logged and ignored"):
    val f = new Fixture
    try
      // Commit first: the later abort is ignored, so store 0's commit still counts toward the write threshold
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0)
      val log = logNaming(d.txd.transactionId)(vote(d, poolId, 0, TransactionDisposition.VoteAbort))
      log.map(_._1) shouldBe List(scribe.Level.Error)
      log.head._2 should include("ignoring the later vote")
      vote(d, poolId, 1)
      d.result.value shouldBe Some(scala.util.Success(ClientOutcome.Committed))

      // Abort first: the later commit is ignored, so one commit vote is short of the write threshold
      val d2 = f.driver(0.millis)
      d2.begin()
      vote(d2, poolId, 0, TransactionDisposition.VoteAbort)
      logNaming(d2.txd.transactionId)(vote(d2, poolId, 0)).map(_._1) shouldBe List(scribe.Level.Error)
      vote(d2, poolId, 1)
      d2.result.isCompleted shouldBe false
    finally f.done()

  test("after a vote-completion a retransmit tick logs no hung transaction, and a give-up warns of no unknown outcome"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      // Three ticks reach the "HUNG" log of an undecided transaction
      logNaming(d.txd.transactionId)((0 until 3).foreach(_ => d.tick())) shouldBe Nil
      f.now += giveUp.toMillis + 1
      val log = logNaming(d.txd.transactionId)(d.tick())
      d.stopped.isCompleted shouldBe true
      log.map(_._1) shouldBe List(scribe.Level.Debug)
      log.head._2 should not include "outcome unknown"
    finally f.done()

  test("an undecided transaction warns that its outcome is unknown at give-up, with a snapshot"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      f.now += giveUp.toMillis + 1
      val log = logNaming(d.txd.transactionId)(d.tick())
      val warn = log.filter((level, text) => level == scribe.Level.Warn && text.contains("outcome unknown"))
      warn should have size 1
      warn.head._2 should (include("SLOW TX") and include("no reply: 0,1,2"))
    finally f.done()

  private val sec = 1_000_000_000L
  private val ms = 1_000_000L

  test("slow snapshot names silent stores, votes, retransmits and the leader"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0)
      d.tick()
      val s = d.slowSnapshot(f.nanos + 3 * sec / 2).get
      s should (include(d.txd.transactionId.toString) and include("no reply: 1,2") and
        include("votes 0=VoteCommit@1500ms ago") and
        include("retransmits 1") and include("leader") and include("give-up in"))
    finally f.done()

  test("a snapshot is throttled: due at the threshold, then after a doubled gap"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      d.slowSnapshot(f.nanos + 500 * ms) shouldBe None
      d.slowSnapshot(f.nanos + sec).isDefined shouldBe true
      d.slowSnapshot(f.nanos + sec + 500 * ms) shouldBe None
      d.slowSnapshot(f.nanos + 2 * sec).isDefined shouldBe true
    finally f.done()

  test("no snapshot once completed and stopped"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      resolved(d, true)
      d.slowSnapshot(f.nanos + 5 * sec) shouldBe None
    finally f.done()

  test("waiting only on the leader is said so"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      vote(d, poolId, 0); vote(d, poolId, 1)
      d.slowSnapshot(f.nanos + 3 * sec / 2).get should include("outcome known from votes; waiting for the leader")
    finally f.done()

  test("a disabled policy gives no snapshot"):
    val f = new Fixture
    try
      f.client.policy = SlowOpPolicy.Disabled
      val d = f.driver(0.millis)
      d.begin()
      d.slowSnapshot(f.nanos + 5 * sec) shouldBe None
    finally f.done()

  test("age counts from the commit call when marked"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.commitCalledNanos shouldBe SlowOp.Unset
      d.ageNanos(f.nanos + 10 * ms) shouldBe 10 * ms
      d.markCommitCalled(f.nanos - 5 * ms)
      d.commitCalledNanos shouldBe f.nanos - 5 * ms
      d.ageNanos(f.nanos + 10 * ms) shouldBe 15 * ms
    finally f.done()

  test("completing over the threshold logs one phase line"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      val txid = d.txd.transactionId
      val log = logNaming(txid):
        f.nanos += 900 * ms
        vote(d, poolId, 0)
        f.nanos += 300 * ms
        d.receive(TransactionFinalized(client0, StoreId(poolId, 1), txid, true))
      val slow = log.filter(_._2.contains("SLOW TX"))
      slow should have size 1
      slow.head._1 shouldBe scribe.Level.Warn
      slow.head._2 should (include("completed Committed in 1200ms") and include("first vote 900ms"))
    finally f.done()

  test("the client logs at most maxDetailed slow completions per sweep period, and counts the rest"):
    val f = new Fixture
    try
      f.client.policy = SlowOpPolicy(maxDetailed = 1)
      val ds = List(f.driver(0.millis), f.driver(0.millis))
      ds.foreach(_.begin())
      f.nanos += 2 * sec
      val lines = ds.flatMap: d =>
        logNaming(d.txd.transactionId):
          d.receive(TransactionFinalized(client0, StoreId(poolId, 1), d.txd.transactionId, true))
      lines.count(_._2.contains("SLOW TX")) shouldBe 1
      f.client.slowCompletions.newPeriod(f.nanos) shouldBe Some("and 1 more slow completions not shown")
    finally f.done()

  test("completing under the threshold logs nothing"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      val txid = d.txd.transactionId
      logNaming(txid):
        f.nanos += 900 * ms
        d.receive(TransactionFinalized(client0, StoreId(poolId, 1), txid, true))
      .shouldBe(Nil)
    finally f.done()

  test("tick no longer logs HUNG"):
    val f = new Fixture
    try
      val d = f.driver(0.millis)
      d.begin()
      logNaming(d.txd.transactionId)((0 until 3).foreach(_ => d.tick())).exists(_._2.contains("HUNG")) shouldBe false
    finally f.done()

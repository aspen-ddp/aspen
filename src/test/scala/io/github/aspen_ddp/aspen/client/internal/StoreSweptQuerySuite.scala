package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.internal.network.Messenger
import io.github.aspen_ddp.aspen.cmdline.NetworkBridge
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.util.Success

class StoreSweptQuerySuite extends AnyFunSuite with Matchers:

  /** Runs a task only when the test says so */
  private class ManualTimers extends BackgroundTaskManager(ExecutionContext.parasitic):
    final class Task(val delay: Duration, fn: () => Unit) extends BackgroundTaskManager.ScheduledTask:
      var cancelled = false
      def cancel(): Unit = cancelled = true
      def fire(): Unit = if !cancelled then fn()

    var tasks: List[Task] = Nil

    override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
      val task = new Task(delay, () => fn)
      tasks = tasks :+ task
      task

  private class RecordingMessenger extends Messenger:
    var sent: List[HostMessage] = Nil
    var failSends = false

    def sendHostMessage(msg: HostMessage): Unit =
      if failSends then throw new RuntimeException("send failed")
      sent = sent :+ msg

    def sendClientRequest(msg: ClientRequest): Unit = ()
    def sendTransactionMessage(msg: TxMessage): Unit = ()
    def sendTransactionMessages(msg: List[TxMessage]): Unit = ()
    def dropCacheForStore(storeId: StoreId): Unit = ()

  private class Fixture:
    val timers = new ManualTimers
    val messenger = new RecordingMessenger
    val client = new TestNetwork.TClient(ExecutionContext.parasitic, messenger, Radicle.pointer, Replication(3, 2)):
      override lazy val backgroundTaskManager: BackgroundTaskManager = timers

    val hostId: HostId = HostId(UUID.randomUUID())
    val storeId: StoreId = StoreId(PoolId(UUID.randomUUID()), 1)

    def query: StoreSweptQuery = messenger.sent match
      case List(q: StoreSweptQuery) => q
      case other => fail(s"expected one StoreSweptQuery, sent $other")

    def reply(queryId: UUID, swept: Boolean): Unit =
      client.receiveHostResponse(StoreSweptReply(client.clientId, hostId, queryId, storeId, swept))

  for swept <- List(true, false) do
    test(s"the answer is the reply's: swept = $swept"):
      val f = new Fixture
      val answer = f.client.isStoreSwept(f.hostId, f.storeId)
      f.query shouldBe StoreSweptQuery(f.hostId, f.client.clientId, f.query.queryId, f.storeId)
      answer.value shouldBe None
      f.reply(f.query.queryId, swept)
      answer.value shouldBe Some(Success(swept))
      f.timers.tasks.map(_.cancelled) shouldBe List(true)
      f.client.testingOnlyPendingSweptQueries shouldBe 0

  test("NetworkBridge hands host responses to its client"):
    val f = new Fixture
    val answer = f.client.isStoreSwept(f.hostId, f.storeId)
    val bridge = new NetworkBridge
    bridge.oclient = Some(f.client)
    bridge.onHostResponseReceived(
      StoreSweptReply(f.client.clientId, f.hostId, f.query.queryId, f.storeId, swept = true))
    answer.value shouldBe Some(Success(true))

  test("a reply to another query is ignored"):
    val f = new Fixture
    val answer = f.client.isStoreSwept(f.hostId, f.storeId)
    f.reply(UUID.randomUUID(), swept = true)
    answer.value shouldBe None
    f.client.testingOnlyPendingSweptQueries shouldBe 1

  test("no reply within 5 s is a no, and a late one changes nothing"):
    val f = new Fixture
    val answer = f.client.isStoreSwept(f.hostId, f.storeId)
    f.timers.tasks.map(_.delay) shouldBe List(5.seconds)
    f.timers.tasks.foreach(_.fire())
    answer.value shouldBe Some(Success(false))
    f.client.testingOnlyPendingSweptQueries shouldBe 0
    f.reply(f.query.queryId, swept = true)
    answer.value shouldBe Some(Success(false))

  test("a send that throws is a no"):
    val f = new Fixture
    f.messenger.failSends = true
    val answer = f.client.isStoreSwept(f.hostId, f.storeId)
    answer.value shouldBe Some(Success(false))
    f.client.testingOnlyPendingSweptQueries shouldBe 0
    f.timers.tasks.map(_.cancelled) shouldBe List(true)

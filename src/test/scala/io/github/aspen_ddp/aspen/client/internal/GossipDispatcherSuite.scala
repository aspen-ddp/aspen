package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.GossipListener
import io.github.aspen_ddp.aspen.cmdline.NetworkBridge
import io.github.aspen_ddp.aspen.common.network.ClientGossip
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executors}
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

/** Gossip between the AspenClient API and the network: the repeat filter and the running of listeners */
class GossipDispatcherSuite extends AnyFunSuite with Matchers:

  private val T1 = UUID.randomUUID()
  private val T2 = UUID.randomUUID()
  private val T3 = UUID.randomUUID()

  private class Recorder(val messageTypes: Set[UUID], before: Array[Byte] => Unit = _ => ()) extends GossipListener:
    private val queue = new ConcurrentLinkedQueue[(UUID, Seq[Byte])]()

    def received: List[(UUID, Seq[Byte])] = queue.asScala.toList

    def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
      before(data)
      queue.add((messageType, data.toSeq))

  /** Runs nothing until `runAll` */
  private class QueueingContext extends ExecutionContext:
    private val tasks = new ConcurrentLinkedQueue[Runnable]()

    def execute(runnable: Runnable): Unit = tasks.add(runnable)
    def reportFailure(cause: Throwable): Unit = throw cause

    def runAll(): Unit =
      while !tasks.isEmpty do
        tasks.poll().run()

  private class GossipMessenger extends SimpleAspenClientSuite.RecordingMessenger:
    var gossip: List[ClientGossip] = Nil
    override def sendClientGossip(msg: ClientGossip): Unit = gossip = gossip :+ msg

  private def message(messageType: UUID, data: Byte*): ClientGossip =
    ClientGossip(UUID.randomUUID(), messageType, data.toArray)

  private def dispatcher(listeners: GossipListener*): GossipDispatcher =
    val d = new GossipDispatcher(ExecutionContext.parasitic)
    listeners.foreach(d.register)
    d

  private def withClient(fn: (SimpleAspenClientSuite.TestClient, GossipMessenger) => Unit): Unit =
    val messenger = new GossipMessenger
    val client = new SimpleAspenClientSuite.TestClient(messenger, ExecutionContext.parasitic)
    try fn(client, messenger)
    finally client.shutdown()

  test("only listeners for the message's type run"):
    val a = new Recorder(Set(T1))
    val b = new Recorder(Set(T1, T2))
    val c = new Recorder(Set(T3))
    val d = dispatcher(a, b, c)
    d.receive(message(T1, 1, 2))
    d.receive(message(T2, 3))
    a.received shouldBe List(T1 -> Seq[Byte](1, 2))
    b.received shouldBe List(T1 -> Seq[Byte](1, 2), T2 -> Seq[Byte](3))
    c.received shouldBe Nil

  test("a repeated message runs a listener once, and the same data under a new id runs it again"):
    val r = new Recorder(Set(T1))
    val d = dispatcher(r)
    val m = message(T1, 1)
    d.receive(m)
    d.receive(m)
    r.received.size shouldBe 1
    d.receive(m.copy(messageId = UUID.randomUUID()))
    r.received.size shouldBe 2

  test("copies arriving at once on several threads run a listener once"):
    val r = new Recorder(Set(T1))
    val d = dispatcher(r)
    val messages = List.fill(200)(message(T1, 1))
    val start = new CountDownLatch(1)
    val threads = List.fill(8):
      new Thread(() =>
        start.await()
        messages.foreach(d.receive))
    threads.foreach(_.start())
    start.countDown()
    threads.foreach(_.join())
    r.received.size shouldBe messages.size

  test("a throwing listener does not stop the others"):
    val bad = new Recorder(Set(T1), _ => throw new RuntimeException("expected by the test"))
    val good = new Recorder(Set(T1))
    val d = dispatcher(bad, good)
    noException should be thrownBy d.receive(message(T1, 1))
    good.received.size shouldBe 1

  test("a listener that modifies its data does not affect the others"):
    val bad = new Recorder(Set(T1), data => data(0) = 99)
    val good = new Recorder(Set(T1))
    dispatcher(bad, good).receive(message(T1, 1, 2))
    good.received shouldBe List(T1 -> Seq[Byte](1, 2))

  test("listeners run on the given ExecutionContext"):
    val ec = new QueueingContext
    val d = new GossipDispatcher(ec)
    val r = new Recorder(Set(T1))
    d.register(r)
    d.receive(message(T1, 1))
    r.received shouldBe Nil
    ec.runAll()
    r.received.size shouldBe 1

  test("receiving after the executor was shut down throws nothing"):
    val executor = Executors.newSingleThreadExecutor()
    executor.shutdown()
    // Like the client's own context: a rejected task throws from execute
    val ec = new ExecutionContext:
      def execute(runnable: Runnable): Unit = executor.execute(runnable)
      def reportFailure(cause: Throwable): Unit = ()
    val d = new GossipDispatcher(ec)
    d.register(new Recorder(Set(T1)))
    noException should be thrownBy d.receive(message(T1, 1))

  test("sendGossip hands the messenger one message, which the sender's own listeners do not hear"):
    withClient: (client, messenger) =>
      val r = new Recorder(Set(T1))
      client.registerGossipListener(r)
      client.sendGossip(T1, Array[Byte](1, 2))
      messenger.gossip.map(m => (m.messageType, m.data.toSeq)) shouldBe List((T1, Seq[Byte](1, 2)))
      client.receiveClientGossip(messenger.gossip.head)
      r.received shouldBe Nil
      client.receiveClientGossip(message(T1, 3))
      r.received shouldBe List(T1 -> Seq[Byte](3))

  test("changing the array after sendGossip does not change the message"):
    withClient: (client, messenger) =>
      val data = Array[Byte](1, 2)
      client.sendGossip(T1, data)
      data(0) = 99
      messenger.gossip.map(_.data.toSeq) shouldBe List(Seq[Byte](1, 2))

  test("sendGossip accepts 8192 bytes and refuses 8193"):
    withClient: (client, messenger) =>
      client.sendGossip(T1, new Array[Byte](8192))
      an[IllegalArgumentException] should be thrownBy client.sendGossip(T1, new Array[Byte](8193))
      messenger.gossip.size shouldBe 1

  test("NetworkBridge hands gossip to its client"):
    withClient: (client, _) =>
      val r = new Recorder(Set(T1))
      client.registerGossipListener(r)
      val bridge = new NetworkBridge
      bridge.oclient = Some(client)
      bridge.onClientGossipReceived(message(T1, 1))
      r.received.size shouldBe 1

package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.{ClientEndpoint, ClientMessageListener}
import io.github.aspen_ddp.aspen.cmdline.NetworkBridge
import io.github.aspen_ddp.aspen.common.network.{ClientId, ClientMessage}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, RejectedExecutionException}
import scala.concurrent.ExecutionContext
import scala.jdk.CollectionConverters.*

/** Client-to-client messages between the AspenClient API and the network: the limit on waiting messages and the
  * running of listeners
  */
class ClientMessageDispatcherSuite extends AnyFunSuite with Matchers:

  private val T1 = UUID.randomUUID()
  private val T2 = UUID.randomUUID()
  private val T3 = UUID.randomUUID()

  private class Recorder(val messageTypes: Set[UUID], before: Array[Byte] => Unit = _ => ())
    extends ClientMessageListener:
    private val queue = new ConcurrentLinkedQueue[(UUID, Seq[Byte])]()

    def received: List[(UUID, Seq[Byte])] = queue.asScala.toList

    def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit =
      before(data)
      queue.add((messageType, data.toSeq))

  /** Runs nothing until told to, and refuses tasks while `rejecting` */
  private class QueueingContext extends ExecutionContext:
    private val tasks = new ConcurrentLinkedQueue[Runnable]()
    var rejecting = false

    def execute(runnable: Runnable): Unit =
      if rejecting then
        throw new RejectedExecutionException("expected by the test")
      tasks.add(runnable)

    def reportFailure(cause: Throwable): Unit = throw cause

    def runOne(): Unit = tasks.poll().run()

    def runAll(): Unit =
      while !tasks.isEmpty do
        runOne()

  private class PeerMessenger extends SimpleAspenClientSuite.RecordingMessenger:
    var sent: List[(ClientEndpoint, ClientMessage)] = Nil
    override def sendClientMessage(to: ClientEndpoint, msg: ClientMessage): Unit = sent = sent :+ (to, msg)

  private def message(messageType: UUID, data: Byte*): ClientMessage =
    ClientMessage(ClientId(UUID.randomUUID()), messageType, data.toArray)

  private def endpoint(clientId: ClientId = ClientId(UUID.randomUUID())): ClientEndpoint =
    ClientEndpoint(clientId, UUID.randomUUID(), "10.1.2.3", 4000)

  private def dispatcher(listeners: ClientMessageListener*): ClientMessageDispatcher =
    val d = new ClientMessageDispatcher(ExecutionContext.parasitic)
    listeners.foreach(d.register)
    d

  private def withClient(fn: (SimpleAspenClientSuite.TestClient, PeerMessenger) => Unit): Unit =
    val messenger = new PeerMessenger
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

  test("a listener that throws or modifies its data does not affect the others"):
    val bad = new Recorder(Set(T1), data =>
      data(0) = 99
      throw new RuntimeException("expected by the test"))
    val good = new Recorder(Set(T1))
    noException should be thrownBy dispatcher(bad, good).receive(message(T1, 1, 2))
    good.received shouldBe List(T1 -> Seq[Byte](1, 2))

  test("messages beyond 1024 waiting ones are dropped until some finish"):
    val ec = new QueueingContext
    val d = new ClientMessageDispatcher(ec)
    val r = new Recorder(Set(T1))
    d.register(r)
    for _ <- 0 until 1025 do
      d.receive(message(T1, 1))
    r.received shouldBe Nil
    ec.runAll()
    r.received.size shouldBe 1024
    d.receive(message(T1, 2))
    ec.runAll()
    r.received.size shouldBe 1025
    r.received.last shouldBe T1 -> Seq[Byte](2)

  test("a message waits until all its listeners have finished, and counts once"):
    val ec = new QueueingContext
    val d = new ClientMessageDispatcher(ec, maxWaiting = 1)
    val a = new Recorder(Set(T1), _ => throw new RuntimeException("expected by the test"))
    val b = new Recorder(Set(T1))
    d.register(a)
    d.register(b)
    d.receive(message(T1, 1))
    ec.runOne()
    d.receive(message(T1, 2)) // b has not run yet
    ec.runAll()
    b.received shouldBe List(T1 -> Seq[Byte](1))
    d.receive(message(T1, 3))
    ec.runAll()
    b.received shouldBe List(T1 -> Seq[Byte](1), T1 -> Seq[Byte](3))

  test("messages without a listener, or refused by the executor, do not count as waiting"):
    val ec = new QueueingContext
    val d = new ClientMessageDispatcher(ec, maxWaiting = 1)
    val r = new Recorder(Set(T1))
    d.register(r)
    d.receive(message(T2, 1))
    ec.rejecting = true
    noException should be thrownBy d.receive(message(T1, 2))
    ec.rejecting = false
    d.receive(message(T1, 3))
    ec.runAll()
    r.received shouldBe List(T1 -> Seq[Byte](3))

  test("sendClientMessage hands the messenger a message for the endpoint's client"):
    withClient: (client, messenger) =>
      val to = endpoint()
      val data = Array[Byte](1, 2)
      client.sendClientMessage(to, T1, data)
      data(0) = 99
      messenger.sent shouldBe List((to, ClientMessage(to.clientId, T1, Array[Byte](1, 2))))

  test("sendClientMessage accepts 8192 bytes and refuses 8193"):
    withClient: (client, messenger) =>
      client.sendClientMessage(endpoint(), T1, new Array[Byte](8192))
      an[IllegalArgumentException] should be thrownBy client.sendClientMessage(endpoint(), T1, new Array[Byte](8193))
      messenger.sent.size shouldBe 1

  test("a message to the client's own endpoint is dropped"):
    withClient: (client, messenger) =>
      val r = new Recorder(Set(T1))
      client.registerClientMessageListener(r)
      client.sendClientMessage(endpoint(client.clientId), T1, Array[Byte](1))
      messenger.sent shouldBe Nil
      r.received shouldBe Nil

  test("a client on a network that does not listen has no endpoint"):
    withClient: (client, _) =>
      client.clientEndpoint shouldBe None

  test("NetworkBridge hands messages to its client"):
    withClient: (client, _) =>
      val r = new Recorder(Set(T1))
      client.registerClientMessageListener(r)
      val bridge = new NetworkBridge
      bridge.oclient = Some(client)
      bridge.onClientMessageReceived(message(T1, 1))
      r.received shouldBe List(T1 -> Seq[Byte](1))

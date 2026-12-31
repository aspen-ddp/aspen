package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.handler.codec.quic.QuicChannel
import io.github.aspen_ddp.aspen.client.{ClientEndpoint, ClientListenConfig}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.ReadError
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.{InetAddress, InetSocketAddress, UnknownHostException}
import java.util.UUID
import java.util.concurrent.CountDownLatch
import scala.concurrent.duration.*

/** Messages sent directly from one client-mode QuicNet to another that listens */
class QuicNetClientMessageSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach:
  import QuicNetFixture.*

  private val MessageType = UUID.randomUUID()

  private var fx: QuicNetFixture = null
  private var peers: List[QuicTestPeer] = Nil

  override def beforeEach(): Unit = fx = new QuicNetFixture()

  override def afterEach(): Unit =
    peers.foreach(_.close())
    peers = Nil
    fx.close()

  /** No idle timeout closes a connection within a test: whatever closes one, it is not that */
  private def patient: QuicConfig = fx.config.copy(idleTimeout = Some(10.minutes))

  private def listener(port: Int = freeUdpPort(), creds: TlsCredentials = credentials(),
                       cfg: QuicConfig = fx.config): Node =
    fx.client(cfg = cfg, creds = creds, listen = Some(ClientListenConfig("127.0.0.1", port)))

  private def endpointOf(n: Node): ClientEndpoint = n.net.clientMessenger.clientEndpoint.get

  private def message(to: ClientId, size: Int = 3): ClientMessage =
    ClientMessage(to, MessageType, Array.tabulate[Byte](size)(_.toByte))

  private def send(from: Node, to: ClientEndpoint, size: Int = 3): ClientMessage =
    val m = message(to.clientId, size)
    from.net.clientMessenger.sendClientMessage(to, m)
    m

  private def next(n: Node): ClientMessage = await(n.handler.clientMessages, 1).head.message

  private def forgedResponse(to: ClientId): ReadResponse =
    ReadResponse(to, fx.storesA.head, UUID.randomUUID(), HLCTimestamp(1000L), Left(ReadError.ObjectNotFound))

  private def rawClient(): QuicTestPeer =
    val p = QuicTestPeer.client(QuicTls.clientContext(credentials()), patient)
    peers ::= p
    p

  private def dial(peer: QuicTestPeer, port: Int): QuicChannel =
    peer.connect(new InetSocketAddress(InetAddress.getLoopbackAddress, port)).fold(e => fail(e), identity)

  test("messages reach a listening client from listening and other clients, and from a host's client"):
    val to = listener()
    for from <- List(listener(), fx.client(), fx.a); size <- List(1, ClientMessage.MaxDataSize) do
      val m = send(from, endpointOf(to), size)
      next(to) shouldBe m

  test("the endpoint carries the advertised address and port, and only a listening client has one"):
    val certificateId = UUID.randomUUID()
    val port = freeUdpPort()
    val n = fx.client(creds = credentials(certificateId),
      listen = Some(ClientListenConfig("gateway.example.com", port, Some(4567))))
    n.net.clientMessenger.clientEndpoint shouldBe
      Some(ClientEndpoint(n.net.clientId, certificateId, "gateway.example.com", 4567))
    endpointOf(listener(port = freeUdpPort())).address shouldBe "127.0.0.1"
    fx.client().net.clientMessenger.clientEndpoint shouldBe None
    fx.a.net.clientMessenger.clientEndpoint shouldBe None

  test("an unused connection closes, and the next message is delivered over a new one"):
    val to = listener()
    val from = fx.client()
    val first = send(from, endpointOf(to))
    next(to) shouldBe first
    eventually("the idle connection is forgotten")(from.net.peerConnectionsForTests == 0)
    val m = send(from, endpointOf(to), 4)
    next(to) shouldBe m

  test("a restarted client hears messages to its new endpoint, and not those to its old one"):
    val port = freeUdpPort()
    val creds = credentials()
    val from = fx.client()
    val first = listener(port, creds)
    val old = endpointOf(first)
    val m1 = send(from, old)
    next(first) shouldBe m1
    first.net.closeForTests()
    eventually("the connection to the stopped client is forgotten")(from.net.peerConnectionsForTests == 0)
    val second = listener(port, creds)
    send(from, old)
    from.net.awaitPendingMessagesSent(LoadProbe.scale(5.seconds)) shouldBe true
    eventually("the message to the old endpoint has a connection")(second.net.inboundConnectionCount == 1)
    val m2 = send(from, endpointOf(second), 4)
    next(second) shouldBe m2
    second.handler.total shouldBe 0

  test("a message for another client, or with too much data, is dropped"):
    val to = listener(cfg = patient)
    val stream = QuicTestPeer.openStream(dial(rawClient(), endpointOf(to).port))
    val good = message(to.net.clientId)
    // One stream delivers in order, so the two before the good one have been handled when it arrives
    QuicTestPeer.writeFrame(stream, message(ClientId(UUID.randomUUID())))
    QuicTestPeer.writeFrame(stream, message(to.net.clientId, ClientMessage.MaxDataSize + 1))
    QuicTestPeer.writeFrame(stream, good)
    next(to) shouldBe good
    to.handler.total shouldBe 0

  test("nothing is sent to a peer whose certificate is not the endpoint's"):
    val to = listener()
    val from = fx.client(cfg = patient)
    send(from, endpointOf(to).copy(certificateId = UUID.randomUUID()))
    eventually("the refused connection is forgotten")(from.net.peerConnectionsForTests == 0)
    to.handler.total shouldBe 0

  test("a store response sent to the listening port is not delivered and closes the connection"):
    val to = listener(cfg = patient)
    val ch = dial(rawClient(), endpointOf(to).port)
    QuicTestPeer.sendStream(ch, forgedResponse(to.net.clientId))
    ch.closeFuture().await(AwaitMillis) shouldBe true
    to.handler.total shouldBe 0

  test("nothing sent back over a connection to a peer client is delivered, and it closes the connection"):
    val certificateId = UUID.randomUUID()
    val peer = QuicTestPeer.server(QuicTls.serverContext(credentials(certificateId)), patient)
    peers ::= peer
    for reply <- List[ClientId => Message](forgedResponse, message(_)) do
      val from = fx.client(cfg = patient)
      peer.connections.clear()
      send(from, ClientEndpoint(ClientId(UUID.randomUUID()), certificateId, "127.0.0.1", peer.localAddress.getPort))
      peer.awaitReceived()
      QuicTestPeer.sendStream(peer.connections.peek(), reply(from.net.clientId))
      eventually("the connection is forgotten")(from.net.peerConnectionsForTests == 0)
      from.handler.total shouldBe 0

  test("a frame larger than a message can need closes the connection"):
    val to = listener(cfg = patient)
    val ch = dial(rawClient(), endpointOf(to).port)
    QuicTestPeer.sendStream(ch, message(to.net.clientId, 64 * 1024))
    ch.closeFuture().await(AwaitMillis) shouldBe true
    to.handler.total shouldBe 0

  test("a datagram other than a keepalive closes the connection"):
    val to = listener(cfg = patient)
    val ch = dial(rawClient(), endpointOf(to).port)
    // A datagram can be lost, so more are sent until one has closed the connection
    eventually("the connection is closed"):
      ch.writeAndFlush(ch.alloc().buffer(3).writeBytes(Array[Byte](1, 2, 3)))
      ch.closeFuture().await(50)

  test("a host drops client messages"):
    val stream = QuicTestPeer.openStream(dial(rawClient(), fx.portA))
    val request = CheckStorageDevice(fx.hostIdA, ClientId(UUID.randomUUID()),
      io.github.aspen_ddp.aspen.common.metadata.StorageDeviceId(UUID.randomUUID()))
    QuicTestPeer.writeFrame(stream, message(fx.a.net.clientId))
    QuicTestPeer.writeFrame(stream, request)
    await(fx.a.handler.hostMessages, 1).head.message shouldBe request
    fx.a.handler.clientMessages.size shouldBe 0

  test("the first messages of many threads share one connection and all arrive"):
    val to = listener(cfg = patient)
    val from = fx.client(cfg = patient)
    val start = new CountDownLatch(1)
    val threads = (1 to 16).toList.map: size =>
      new Thread(() =>
        start.await()
        send(from, endpointOf(to), size)
        ())
    threads.foreach(_.start())
    start.countDown()
    await(to.handler.clientMessages, 16).map(_.message.data.length).toSet shouldBe (1 to 16).toSet
    to.net.inboundConnectionCount shouldBe 1

  test("a send to an address nobody listens on returns and leaves nothing behind"):
    val from = fx.client(cfg = fx.config.copy(handshakeTimeout = LoadProbe.scale(1.second)))
    val nowhere = ClientEndpoint(ClientId(UUID.randomUUID()), UUID.randomUUID(), "127.0.0.1", freeUdpPort())
    noException should be thrownBy send(from, nowhere)
    from.net.peerConnectionsForTests shouldBe 1
    eventually("the failed connection is forgotten")(from.net.peerConnectionsForTests == 0)

  test("a send to a host name returns before it is resolved, and leaves nothing behind if it is unknown"):
    val answer = new CountDownLatch(1)
    val from = fx.client(cfg = patient, resolve = name =>
      answer.await()
      throw new UnknownHostException(name))
    noException should be thrownBy:
      send(from, ClientEndpoint(ClientId(UUID.randomUUID()), UUID.randomUUID(), "nowhere.invalid", 4000))
    from.net.peerConnectionsForTests shouldBe 1
    answer.countDown()
    eventually("the failed connection is forgotten")(from.net.peerConnectionsForTests == 0)

  test("a peer that crashed is forgotten, and sends to it throw nothing"):
    val to = listener()
    val from = fx.client()
    val endpoint = endpointOf(to)
    val m = send(from, endpoint)
    next(to) shouldBe m
    to.net.crashForTests()
    noException should be thrownBy send(from, endpoint)
    eventually("the dead peer's connection is forgotten")(from.net.peerConnectionsForTests == 0)
    noException should be thrownBy send(from, endpoint)

  test("a message sent just before the client flushes and shuts down is delivered"):
    val to = listener()
    val from = fx.client()
    val m = send(from, endpointOf(to))
    from.net.awaitPendingMessagesSent(LoadProbe.scale(5.seconds)) shouldBe true
    from.net.shutdown(LoadProbe.scale(50.millis))
    next(to) shouldBe m
    noException should be thrownBy send(from, endpointOf(to))
    from.net.peerConnectionsForTests shouldBe 0

  test("a flush waits for a message on a connection another thread is still installing"):
    val resolving = new CountDownLatch(1)
    val from = fx.client(cfg = patient, resolve = _ =>
      resolving.await()
      InetAddress.getLoopbackAddress)
    send(from, ClientEndpoint(ClientId(UUID.randomUUID()), UUID.randomUUID(), "peer.invalid", freeUdpPort()))
    try
      // As between a connection entering peerConnections, where other threads find it, and entering liveConnections
      from.net.liveConnections.clear()
      from.net.awaitPendingMessagesSent(200.millis) shouldBe false
    finally
      resolving.countDown()

  test("listening on a port in use fails clearly and leaves nothing behind"):
    // As in QuicNetFlushSuite: every thread the failed net starts inherits this ThreadGroup
    val tg = new ThreadGroup("second-listener")
    var thrown: Throwable = null
    val body: Runnable = () =>
      try listener(fx.portA)
      catch case e: Throwable => thrown = e
    val t = new Thread(tg, body)
    t.setDaemon(true)
    t.start()
    t.join(LoadProbe.scaleMillis(10000))
    thrown shouldBe a [java.net.BindException]
    eventually("the failed net's threads have exited")(tg.activeCount() == 0)

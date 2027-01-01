package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.util.ResourceLeakDetector
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{HostId, HostState, StorageDeviceId}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.network.implementations.quic.gossip.{GossipConfig, MembershipListener}
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import scala.concurrent.duration.{Duration, MILLISECONDS, SECONDS}
import scala.jdk.CollectionConverters.*

class QuicNetLivenessSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll with BeforeAndAfterEach:
  import QuicNetFixture.*

  // Stretched on a loaded machine, where an event loop can miss a 600ms idle timeout through CPU starvation alone
  private def HeartbeatPeriod = LoadProbe.scale(Duration(200, MILLISECONDS))
  private def IdleTimeout = LoadProbe.scale(Duration(600, MILLISECONDS))
  private def WaitMillis = LoadProbe.scaleMillis(5000L)

  private var previousLevel: ResourceLeakDetector.Level = scala.compiletime.uninitialized
  private var leakWatch: QuicTestPeer.LeakWatch = scala.compiletime.uninitialized
  private var fx: QuicNetFixture = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    previousLevel = ResourceLeakDetector.getLevel
    ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID)
    leakWatch = QuicTestPeer.watchLeaks()

  override def afterAll(): Unit =
    leakWatch.stop()
    ResourceLeakDetector.setLevel(previousLevel)

  override def beforeEach(): Unit =
    fx = new QuicNetFixture(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests), HeartbeatPeriod)

  override def afterEach(): Unit =
    fx.close()

  // ---------------------------------------------------------------------------------------------------------------

  /** Records every membership event and gossip delivered to it */
  private class Recorder extends MembershipListener:
    val restarts = new ConcurrentLinkedQueue[HostId]()
    val gossip = new ConcurrentLinkedQueue[Gossip]()
    override def restarted(hostId: HostId): Unit = restarts.add(hostId)
    override def gossipReceived(g: Gossip): Unit = gossip.add(g)

  private def listen(net: QuicNet): Recorder =
    val r = new Recorder
    net.membership.getOrElse(fail("host-mode net has no membership")).addListener(r)
    r

  private def ptr: DataObjectPointer =
    DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId.BootstrapPoolId, Array[Byte](1))

  private def read(to: StoreId, from: ClientId): Read = Read(to, from, UUID.randomUUID(), ptr, FullObject())

  private def response(to: ClientId, from: StoreId, readUUID: UUID): ReadResponse =
    ReadResponse(to, from, readUUID, HLCTimestamp(1000L), Left(ReadError.ObjectNotFound))

  private def txHeartbeat(to: StoreId, from: StoreId): TxHeartbeat =
    TxHeartbeat(to, from, TransactionId(UUID.randomUUID()), finalizing = false)

  /** Stream-sized, so delivery is reliable */
  private def bigMsg(to: StoreId): TxPrepare = dataMsg(to, 2000)

  private def entryFor(net: QuicNet, hostId: HostId): QuicHostEntry =
    net.metadataManager.peekHostEntry(hostId).getOrElse(fail(s"no host entry for $hostId"))

  /** True once `net` no longer holds `old` as its entry for `hostId`: dropped, or dropped and re-read */
  private def replaced(net: QuicNet, hostId: HostId, old: QuicHostEntry): Boolean =
    !net.metadataManager.peekHostEntry(hostId).exists(_ eq old)

  private def stateOf(hostId: HostId, port: Int): HostState =
    HostState(hostId, s"host_${hostId.uuid}", "127.0.0.1", port, 0, 0, Set())

  private def endpointChanged(hostId: HostId, port: Int, timestamp: HLCTimestamp = HLCTimestamp.now): HostEndpointChanged =
    HostEndpointChanged(hostId, "127.0.0.1", port, 0, 0, timestamp)

  /** A third host C, known to the fixture's directory, once A and B both see it as a member */
  private def startHostC(): (HostId, Node) =
    val hostIdC = HostId(UUID.randomUUID())
    val port = freeUdpPort()
    fx.directory.put(stateOf(hostIdC, port))
    val c = fx.host(hostIdC, port)
    eventually("A and B see C as a member", WaitMillis):
      fx.a.net.membership.exists(_.isOnline(hostIdC)) && fx.b.net.membership.exists(_.isOnline(hostIdC))
    (hostIdC, c)

  /** Sends a host message from A to `hostId` and waits for it, so A has resolved (and cached) `hostId`'s entry */
  private def sendHostMessageTo(hostId: HostId, node: Node): Unit =
    val m = CheckStorageDevice(hostId, fx.a.net.clientId, StorageDeviceId(UUID.randomUUID()))
    fx.a.net.clientMessenger.sendHostMessage(m)
    await(node.handler.hostMessages, 1, WaitMillis).map(_.message) shouldBe List(m)

  /** A client without gossip relays, so its only connection and traffic are the test's own */
  private def quietClient(): Node =
    fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 0)))

  /** `entry`'s own outbound connection from `net`, once it is up. Being online says nothing about it: membership
    * replies can travel over the connection the peer dialed, so a host may be online while its own dial is still
    * handshaking */
  private def activeConnection(net: QuicNet, entry: QuicHostEntry): QuicConnection = connected(net, entry, WaitMillis)

  private def awaitOnline(): Unit =
    eventually("each host sees the other online", WaitMillis):
      entryFor(fx.a.net, fx.hostIdB).isOnline && entryFor(fx.b.net, fx.hostIdA).isOnline

  private def clientGossip(size: Int): ClientGossip =
    ClientGossip(UUID.randomUUID(), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))

  /** A client subscribed to both A and B */
  private def subscribedClient(): Node =
    val c = fx.client()
    eventually("A and B hold the client's subscription", WaitMillis):
      fx.a.net.subscribersForTests.contains(c.net.clientId) && fx.b.net.subscribersForTests.contains(c.net.clientId)
    c

  private def shouldReceive(m: ClientGossip, nodes: Node*): Unit =
    nodes.foreach(n => await(n.handler.clientGossip, 1).head.message shouldBe m)

  // ---------------------------------------------------------------------------------------------------------------

  test("hosts mark each other online without application traffic"):
    awaitOnline()
    fx.a.handler.total shouldBe 0
    fx.b.handler.total shouldBe 0

  test("a crashed host is marked offline"):
    awaitOnline()
    fx.crashB()
    eventually("A sees the crashed B offline", WaitMillis):
      !entryFor(fx.a.net, fx.hostIdB).isOnline

  test("quiet client connection survives beyond the idle timeout"):
    // Its own, longer idle timeout (QUIC uses the smaller of the two ends'), so that keepalives every second
    // rather than every 300 ms carry the connection: bursts of load starved the shorter ones past the timeout
    val idle = LoadProbe.scale(Duration(2, SECONDS))
    fx.close()
    fx = new QuicNetFixture(QuicConfig(idleTimeout = Some(idle), gossip = GossipConfig.ForTests), HeartbeatPeriod)
    val c = fx.client(QuicConfig(idleTimeout = Some(idle), gossip = GossipConfig.ForTests.copy(relayCount = 0)))
    val req = read(fx.storesA.head, c.net.clientId)
    c.net.clientMessenger.sendClientRequest(req)
    await(fx.a.handler.clientRequests, 1)
    val connsBefore = c.net.connectionCount
    connsBefore shouldBe 1
    // The client sends nothing for more than three idle timeouts
    Thread.sleep(idle.toMillis * 3 + 500)
    val resp = response(c.net.clientId, req.toStore, req.readUUID)
    fx.a.net.serverMessenger.sendClientResponse(resp)
    await(c.handler.clientResponses, 1).map(_.message) shouldBe List(resp)
    c.net.connectionCount shouldBe connsBefore

  test("dead peer's connection is cleaned up and re-dialed"):
    awaitOnline()
    val stale = activeConnection(fx.a.net, entryFor(fx.a.net, fx.hostIdB))
    fx.stopB()
    eventually("A's connection to the stopped B closes", LoadProbe.scaleMillis(15000)):
      stale.isClosed
    fx.startB()
    // A message sent while A's re-dial is still failing or handshaking is dropped, so send it until one arrives
    val m = bigMsg(fx.storesB.head)
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(AwaitMillis)
    var got: Delivery[TxMessage] = null
    while got == null do
      if System.nanoTime() - deadline > 0 then
        throw new AssertionError(s"no message reached the restarted B within ${AwaitMillis}ms")
      fx.a.net.clientMessenger.sendTransactionMessage(m)
      got = fx.b.handler.txMessages.poll(LoadProbe.scaleMillis(500), TimeUnit.MILLISECONDS)
    got.message shouldBe m

  test("fast restart re-dials and is reported as restarted"):
    // A long idle timeout, so only the boot-id re-dial can make A drop its black-holed connection in time
    fx.close()
    fx = new QuicNetFixture(QuicConfig(idleTimeout = Some(Duration(30, SECONDS)), gossip = GossipConfig.ForTests),
      HeartbeatPeriod)
    awaitOnline()
    val rec = listen(fx.a.net)
    // Membership replies travel over the connection B dialed, so being online says nothing about A's own connection
    // to B. Use it, so the restart leaves an established (and so black-holed) connection behind.
    val m = txHeartbeat(fx.storesB.head, fx.storesA.head)
    fx.a.net.serverMessenger.sendTransactionMessage(m)
    await(fx.b.handler.txMessages, 1, WaitMillis)
    val stale = entryFor(fx.a.net, fx.hostIdB).connection.get()
    stale should not be null
    // The queued message is flushed before the connection is marked active, so B can receive it first
    eventually("A's connection to B is active", WaitMillis)(stale.isActive)
    fx.crashB()
    fx.startB()
    val restarted = System.nanoTime()
    val deadline = restarted + TimeUnit.MILLISECONDS.toNanos(WaitMillis)
    var delivered = false
    while !(delivered && rec.restarts.contains(fx.hostIdB)) && System.nanoTime() - deadline < 0 do
      if !delivered then
        fx.a.net.serverMessenger.sendTransactionMessage(txHeartbeat(fx.storesB.head, fx.storesA.head))
        delivered = fx.b.handler.txMessages.poll(50, TimeUnit.MILLISECONDS) != null
      else
        Thread.sleep(10)
    info(s"recovered ${(System.nanoTime() - restarted) / 1000000}ms after B was up")
    delivered shouldBe true
    rec.restarts.asScala.toList shouldBe List(fx.hostIdB)
    stale.isClosed shouldBe true

  test("an ordinary re-dial is not treated as a restart"):
    awaitOnline()
    val recA = listen(fx.a.net)
    val recB = listen(fx.b.net)
    val bOut = activeConnection(fx.b.net, entryFor(fx.b.net, fx.hostIdA))
    val aOut = activeConnection(fx.a.net, entryFor(fx.a.net, fx.hostIdB))
    aOut.loop.execute(() => aOut.close())
    eventually("A's outbound connection closes", WaitMillis)(aOut.isClosed)
    val m = txHeartbeat(fx.storesB.head, fx.storesA.head)
    fx.a.net.serverMessenger.sendTransactionMessage(m)
    await(fx.b.handler.txMessages, 1, WaitMillis).map(_.message) shouldBe List(m)
    Thread.sleep(LoadProbe.scaleMillis(500))
    recA.restarts shouldBe empty
    recB.restarts shouldBe empty
    entryFor(fx.b.net, fx.hostIdA).connection.get() should be theSameInstanceAs bOut

  test("StoreMoved gossip reaches peers"):
    awaitOnline()
    val recB = listen(fx.b.net)
    val g = StoreMoved(fx.storesB.head, fx.hostIdB, HLCTimestamp.now, HLCTimestamp.now)
    fx.a.net.serverMessenger.broadcastGossip(g)
    eventually("B receives the StoreMoved gossip", WaitMillis):
      recB.gossip.contains(g)

  test("HostEndpointChanged gossip replaces the host entry on peers, and a repeat of it is ignored"):
    awaitOnline()
    val old = entryFor(fx.b.net, fx.hostIdA)
    val bOut = activeConnection(fx.b.net, old)
    val g = endpointChanged(fx.hostIdA, old.dataPort)
    fx.a.net.serverMessenger.broadcastGossip(g)
    eventually("B replaces its entry for A", WaitMillis)(replaced(fx.b.net, fx.hostIdA, old))
    eventually("B's outbound connection to A closes", WaitMillis)(bOut.isClosed)
    // A retransmit carries the same timestamp, so it leaves the new entry alone
    val current = entryFor(fx.b.net, fx.hostIdA)
    val recB = listen(fx.b.net)
    fx.a.net.serverMessenger.broadcastGossip(g)
    eventually("B receives the repeat", WaitMillis)(recB.gossip.contains(g))
    entryFor(fx.b.net, fx.hostIdA) should be theSameInstanceAs current

  test("a host that moved to a new port rejoins membership before anyone re-reads its host object"):
    awaitOnline()
    val (hostIdC, c1) = startHostC()
    val recA = listen(fx.a.net)
    sendHostMessageTo(hostIdC, c1)
    val oldPort = entryFor(fx.a.net, hostIdC).dataPort
    c1.net.crashForTests()
    val newPort = freeUdpPort()
    fx.directory.put(stateOf(hostIdC, newPort))
    val c2 = fx.host(hostIdC, newPort)
    // Nothing has told A that C moved, so A's entry still names C's old port. Membership can only complete if A's
    // scalecube replies go back over the connection C dialed, not to the address in that entry.
    eventually("A sees the moved C rejoin", WaitMillis)(recA.restarts.contains(hostIdC))
    entryFor(fx.a.net, hostIdC).dataPort shouldBe oldPort
    eventually("C sees A and B as members", WaitMillis):
      c2.net.membership.exists(m => m.isOnline(fx.hostIdA) && m.isOnline(fx.hostIdB))

  test("a moved host's HostEndpointChanged gossip gives peers its new endpoint without a re-read"):
    awaitOnline()
    val (hostIdC, c1) = startHostC()
    val recA = listen(fx.a.net)
    sendHostMessageTo(hostIdC, c1)
    c1.net.crashForTests()
    val newPort = freeUdpPort()
    fx.directory.put(stateOf(hostIdC, newPort))
    val c2 = fx.host(hostIdC, newPort)
    // Host gossips the change once its host-object update commits, by which time it has joined membership
    eventually("A sees the moved C rejoin", WaitMillis)(recA.restarts.contains(hostIdC))
    val stale = entryFor(fx.a.net, hostIdC)
    stale.dataPort should not be newPort
    val lookupsBefore = fx.directory.lookups.asScala.count(_ == hostIdC)
    c2.net.serverMessenger.broadcastGossip(endpointChanged(hostIdC, newPort))
    eventually("A replaces its stale entry for C", WaitMillis)(replaced(fx.a.net, hostIdC, stale))
    entryFor(fx.a.net, hostIdC).dataPort shouldBe newPort
    sendHostMessageTo(hostIdC, c2)
    fx.directory.lookups.asScala.count(_ == hostIdC) shouldBe lookupsBefore

  test("a top-level HostEndpointChanged is ignored"):
    awaitOnline()
    val old = entryFor(fx.b.net, fx.hostIdA)
    // Endpoint changes travel only as gossip; a direct one is not acted on
    noException should be thrownBy fx.b.net.dispatchForTests(endpointChanged(fx.hostIdA, old.dataPort + 1))
    fx.b.net.metadataManager.peekHostEntry(fx.hostIdA).exists(_ eq old) shouldBe true

  test("endpoint gossip for an unknown host starts no lookup"):
    awaitOnline()
    val recB = listen(fx.b.net)
    val unknown = HostId(UUID.randomUUID())
    val g = endpointChanged(unknown, 1234)
    fx.a.net.serverMessenger.broadcastGossip(g)
    // QuicNet's own listener was registered first, so it has handled the gossip once the recorder sees it
    eventually("B receives the gossip", WaitMillis):
      recB.gossip.contains(g)
    fx.b.net.metadataManager.peekHostEntry(unknown) shouldBe None
    fx.b.net.metadataManager.hasParkedMessages shouldBe false
    fx.directory.lookups.asScala.toList should not contain unknown

  test("client mode ignores cluster transport messages"):
    val c = fx.client()
    c.net.membership shouldBe None
    val m = ClusterTransportMessage(fx.hostIdA, UUID.randomUUID(), fx.hostIdB, Array[Byte](1, 2, 3))
    noException should be thrownBy c.net.dispatchForTests(m)
    c.net.lastBootIdOf(fx.hostIdA) shouldBe None

  test("a client subscribes to relays and receives forwarded gossip"):
    awaitOnline()
    val c = fx.client()
    // Only two hosts are known, fewer than relayCount
    eventually("the client relays through A and B", WaitMillis)(c.net.relaysForTests == Set(fx.hostIdA, fx.hostIdB))
    eventually("A and B hold the client's subscription", WaitMillis):
      fx.a.net.subscribersForTests.contains(c.net.clientId) && fx.b.net.subscribersForTests.contains(c.net.clientId)
    val old = entryFor(c.net, fx.hostIdB)
    // Originated by A: reaches A's subscribers directly, B's through membership
    fx.a.net.serverMessenger.broadcastGossip(endpointChanged(fx.hostIdB, old.dataPort))
    eventually("the client replaces its entry for B", WaitMillis)(replaced(c.net, fx.hostIdB, old))
    fx.directory.lookups.asScala.toList should not contain fx.hostIdB

  test("StoreOffline gossip marks the store offline on peers, the originator, and clients; StoreMoved clears it"):
    awaitOnline()
    val c = fx.client()
    eventually("A and B hold the client's subscription", WaitMillis):
      fx.a.net.subscribersForTests.contains(c.net.clientId) && fx.b.net.subscribersForTests.contains(c.net.clientId)
    val store = fx.storesA.head
    val wentOffline = HLCTimestamp.now
    fx.a.net.serverMessenger.broadcastGossip(StoreOffline(store, wentOffline))
    eventually("every node sees the store offline", WaitMillis):
      fx.a.net.isStoreOffline(store) && fx.b.net.isStoreOffline(store) && c.net.isStoreOffline(store)
    fx.a.net.serverMessenger.broadcastGossip(StoreMoved(store, fx.hostIdA, HLCTimestamp.now, HLCTimestamp.now))
    eventually("every node sees the store online", WaitMillis):
      !fx.a.net.isStoreOffline(store) && !fx.b.net.isStoreOffline(store) && !c.net.isStoreOffline(store)
    // A retransmit of the StoreOffline is older than the StoreMoved, so it changes nothing
    fx.a.net.serverMessenger.broadcastGossip(StoreOffline(store, wentOffline))
    Thread.sleep(LoadProbe.scaleMillis(300))
    fx.b.net.isStoreOffline(store) shouldBe false
    c.net.isStoreOffline(store) shouldBe false

  test("StoreArrived reaches the other hosts' handlers and no subscribed client"):
    awaitOnline()
    val c = fx.client()
    eventually("A and B hold the client's subscription", WaitMillis):
      fx.a.net.subscribersForTests.contains(c.net.clientId) && fx.b.net.subscribersForTests.contains(c.net.clientId)
    val g = StoreArrived(fx.storesA.head, fx.hostIdA, HLCTimestamp.now)
    fx.a.net.serverMessenger.broadcastGossip(g)
    await(fx.b.handler.storeArrivals, 1, WaitMillis).map(_.message) shouldBe List(g)
    // Sent after it, from both hosts, and seen by the client
    List(fx.a, fx.b).zip(List(fx.storesA.head, fx.storesB.head)).foreach: (h, store) =>
      h.net.serverMessenger.broadcastGossip(StoreOffline(store, HLCTimestamp.now))
      eventually("the client sees the store offline", WaitMillis)(c.net.isStoreOffline(store))
    c.handler.storeArrivals.size shouldBe 0

  test("a new subscriber learns the stores its relay holds offline"):
    awaitOnline()
    val store = fx.storesB.head
    fx.a.net.serverMessenger.broadcastGossip(StoreOffline(store, HLCTimestamp.now))
    eventually("B sees the store offline", WaitMillis)(fx.b.net.isStoreOffline(store))
    // Subscribed after the gossip spread, so only the snapshot can tell it
    val c = fx.client()
    eventually("the client sees the store offline", WaitMillis)(c.net.isStoreOffline(store))

  test("host liveness is ready at once on a host, and on a client only once a relay has reported"):
    awaitOnline()
    fx.a.net.clientMessenger.hostLivenessReady.isCompleted shouldBe true
    fx.a.net.clientMessenger.isHostOnline(fx.hostIdB) shouldBe true

    // No relays, so no report ever arrives
    val silent = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 0)))
    val c = fx.client()
    eventually("the client has had its first report", WaitMillis)(c.net.clientMessenger.hostLivenessReady.isCompleted)
    c.net.clientMessenger.isHostOnline(fx.hostIdA) shouldBe true
    c.net.clientMessenger.isHostOnline(fx.hostIdB) shouldBe true
    silent.net.clientMessenger.hostLivenessReady.isCompleted shouldBe false

  test("host liveness becomes ready on a snapshot, not on an incremental update"):
    awaitOnline()
    val silent = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 0)))
    val ready = silent.net.clientMessenger.hostLivenessReady
    silent.net.dispatchForTests(HostOnlineStatus(List(fx.hostIdA), Nil))
    eventually("the update is applied", WaitMillis)(silent.net.clientMessenger.isHostOnline(fx.hostIdA))
    ready.isCompleted shouldBe false
    silent.net.dispatchForTests(HostOnlineStatus(List(fx.hostIdB), Nil, snapshot = true))
    eventually("the snapshot is applied", WaitMillis)(ready.isCompleted)
    silent.net.clientMessenger.isHostOnline(fx.hostIdA) shouldBe true
    silent.net.clientMessenger.isHostOnline(fx.hostIdB) shouldBe true

  test("a client learns host liveness from its relays and replaces a relay that goes offline"):
    awaitOnline()
    val c = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 1)))
    eventually("the client sees A and B online", WaitMillis):
      entryFor(c.net, fx.hostIdA).isOnline && entryFor(c.net, fx.hostIdB).isOnline
    // Wait until B is the sole relay, then crash it: A reports it offline and becomes the relay
    eventually("B is the client's relay", WaitMillis)(c.net.relaysForTests == Set(fx.hostIdB))
    fx.crashB()
    eventually("the client sees B offline", WaitMillis)(!entryFor(c.net, fx.hostIdB).isOnline)
    eventually("A replaces B as the relay", WaitMillis)(c.net.relaysForTests == Set(fx.hostIdA))

  // The relay's offline report went out while the client held no subscription there (its lease lapsed under
  // load), so only the snapshot the next subscription starts with can tell it
  test("a new subscription's snapshot reports the hosts its relay sees offline"):
    awaitOnline()
    val c = quietClient()
    c.net.dispatchForTests(HostOnlineStatus(List(fx.hostIdA, fx.hostIdB), Nil))
    entryFor(c.net, fx.hostIdB).isOnline shouldBe true
    fx.crashB()
    eventually("A sees B offline", WaitMillis)(!entryFor(fx.a.net, fx.hostIdB).isOnline)
    c.net.subscribeForTests(fx.hostIdA)
    eventually("the client sees B offline", WaitMillis)(!entryFor(c.net, fx.hostIdB).isOnline)
    entryFor(c.net, fx.hostIdA).isOnline shouldBe true

  test("relays rotate between renewals"):
    val c = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 1)))
    val seen = scala.collection.mutable.Set[Set[HostId]]()
    eventually("the client relays through each host in turn", WaitMillis):
      seen += c.net.relaysForTests
      seen.contains(Set(fx.hostIdA)) && seen.contains(Set(fx.hostIdB))
    seen.foreach(_.size shouldBe 1)

  test("a host forgets a crashed client's subscription"):
    awaitOnline()
    val c = fx.client()
    eventually("A holds the client's subscription", WaitMillis)(fx.a.net.subscribersForTests.contains(c.net.clientId))
    c.net.crashForTests()
    eventually("A forgets the subscription", WaitMillis)(!fx.a.net.subscribersForTests.contains(c.net.clientId))

  test("client gossip reaches every host's client and every subscribed client"):
    awaitOnline()
    val sender = subscribedClient()
    val receiver = subscribedClient()
    val m = clientGossip(ClientGossip.MaxDataSize)
    sender.net.clientMessenger.sendClientGossip(m)
    shouldReceive(m, fx.a, fx.b, receiver)

  test("client gossip submitted to one host reaches the others through membership"):
    awaitOnline()
    val receiver = subscribedClient()
    val m = clientGossip(ClientGossip.MaxDataSize)
    fx.a.net.dispatchForTests(m)
    shouldReceive(m, fx.a, fx.b, receiver)

  test("client gossip sent by a host's client reaches other hosts and clients"):
    awaitOnline()
    val receiver = subscribedClient()
    val m = clientGossip(0)
    fx.a.net.clientMessenger.sendClientGossip(m)
    shouldReceive(m, fx.b, receiver)

  test("client gossip arrives when one of the sender's relays is dead"):
    awaitOnline()
    val sender = subscribedClient()
    val receiver = subscribedClient()
    sender.net.relaysForTests shouldBe Set(fx.hostIdA, fx.hostIdB)
    fx.crashB()
    val m = clientGossip(10)
    sender.net.clientMessenger.sendClientGossip(m)
    shouldReceive(m, receiver)

  test("a host drops oversized client gossip"):
    awaitOnline()
    val receiver = subscribedClient()
    fx.a.net.dispatchForTests(clientGossip(ClientGossip.MaxDataSize + 1))
    val ok = clientGossip(ClientGossip.MaxDataSize)
    fx.a.net.dispatchForTests(ok)
    // Sent first, an oversized message that was spread would normally also arrive first, and fail this
    shouldReceive(ok, fx.a, fx.b, receiver)

  test("a client without relays sends gossip to hosts it knows"):
    val c = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 0)))
    val m = clientGossip(10)
    c.net.clientMessenger.sendClientGossip(m)
    shouldReceive(m, fx.a, fx.b)

  test("a client without relays sends no gossip to a host known to have a wrong address"):
    val c = fx.client(QuicConfig(idleTimeout = Some(IdleTimeout), gossip = GossipConfig.ForTests.copy(relayCount = 0)))
    c.net.gossipTargetsForTests.toSet shouldBe Set(fx.hostIdA, fx.hostIdB)
    c.net.dispatchForTests(WrongHost(fx.hostIdA, HostId(UUID.randomUUID())))
    entryFor(c.net, fx.hostIdA).knownWrong shouldBe true
    c.net.gossipTargetsForTests shouldBe List(fx.hostIdB)

  test("hosts ignore forwarded gossip and liveness reports"):
    awaitOnline()
    val old = entryFor(fx.b.net, fx.hostIdA)
    fx.b.net.dispatchForTests(HostOnlineStatus(Nil, List(fx.hostIdA)))
    entryFor(fx.b.net, fx.hostIdA).isOnline shouldBe true
    fx.b.net.dispatchForTests(StoreMoved(fx.storesA.head, fx.hostIdB, HLCTimestamp.now, HLCTimestamp.now))
    fx.b.net.metadataManager.peekHostEntry(fx.hostIdA).exists(_ eq old) shouldBe true

  test("keepalive datagrams are not dispatched"):
    val c = quietClient()
    val req = read(fx.storesA.head, c.net.clientId)
    c.net.clientMessenger.sendClientRequest(req)
    await(fx.a.handler.clientRequests, 1)
    val totalBefore = fx.a.handler.total
    val unexpectedBefore = fx.a.net.unexpectedDatagrams
    // Quiet for several keepalive intervals (idleTimeout / 2 = 300ms)
    eventually("A receives keepalives from the quiet client", LoadProbe.scaleMillis(3000)):
      fx.a.net.keepalivesReceived >= 3
    fx.a.handler.total shouldBe totalBefore
    fx.a.net.unexpectedDatagrams shouldBe unexpectedBefore
    c.net.connectionCount shouldBe 1

  test("no buffer leaks were reported"):
    leakWatch.leaks() shouldBe Nil

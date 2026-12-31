package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.util.ResourceLeakDetector
import io.github.aspen_ddp.aspen.client.{AspenClient, ClientEndpoint, ClientListenConfig, ClientMessageListener,
  GossipListener, Transaction}
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, Main}
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle, SizeLimits}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.NetworkPlugin
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.server.Host
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.{DatagramSocket, ServerSocket}
import java.util.UUID
import java.util.concurrent.ExecutorService
import scala.concurrent.duration.{Duration, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.Random

/** A bootstrapped single-host system, started the way the `host` command starts one, with a client built the way
  * every client command builds one. Both use QUIC because it is the CLI's default.
  */
class QuicEndToEndSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  // Generous: a read issued right after commit can find the last store not yet holding the object, and the client
  // then waits out its read retry delay (10 s) before trying again. Observed worst case is under 20 s.
  private val Timeout = Duration(120, SECONDS)

  private var previousLevel: ResourceLeakDetector.Level = scala.compiletime.uninitialized
  private var leakWatch: QuicTestPeer.LeakWatch = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    previousLevel = ResourceLeakDetector.getLevel
    ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID)
    leakWatch = QuicTestPeer.watchLeaks()

  override def afterAll(): Unit =
    try
      leakWatch.leaks() shouldBe Nil
    finally
      leakWatch.stop()
      ResourceLeakDetector.setLevel(previousLevel)

  // ---------------------------------------------------------------------------------------------------------------

  /** Three distinct ports, each free for both UDP and TCP at the time of the call, for data, HTTP and store transfer.
    *
    * Drawn from 20000-31999, below Linux's default ephemeral range (32768-60999) rather than by binding port 0: every
    * QuicNet binds its client channels to 0, from that range and possibly concurrently with this suite. The other
    * QUIC suites draw from 10000-19999 (`QuicNetFixture.freeUdpPort`), so the two never overlap.
    */
  private def freePorts(): (Int, Int, Int) =
    val rng = new Random()
    def isFree(port: Int): Boolean =
      try
        val u = new DatagramSocket(port)
        try
          val t = new ServerSocket(port)
          t.close()
          true
        finally u.close()
      catch case _: java.io.IOException => false
    def pick(): Int =
      var port = 20000 + rng.nextInt(12000)
      while !isFree(port) do
        port = 20000 + rng.nextInt(12000)
      port
    var ports = (pick(), pick(), pick())
    while Set(ports._1, ports._2, ports._3).size != 3 do
      ports = (pick(), pick(), pick())
    ports

  /** Bootstraps a system into a temp directory, starts its host, opens a client, runs `fn`, and tears it all down */
  private def withSystem(fn: (AspenClient, Main.RunningHost) => Unit): Unit =
    withListeningSystem(None)((client, host, _) => fn(client, host))

  /** As `withSystem`, with the client listening as `listen` says. `fn` also gets the session, to open more clients */
  private def withListeningSystem(listen: Option[ClientListenConfig])
                                 (fn: (AspenClient, Main.RunningHost, ClientSession) => Unit): Unit =
    val tmp = os.temp.dir(prefix = "aspen-quic-e2e")
    try
      val (dataPort, httpPort, storeTransferPort) = freePorts()
      // All three bootstrap stores share one device, whose CRL must take the largest object tested (8 MiB) on each:
      // 128 MiB streams bound one store's transaction at 64 MiB less 8 KiB and admit 120 MiB in all (crash-recovery-log
      // 6.1). The capacity default may be the 64 MiB floor, whose 32 MiB bound drops the object as Oversized
      Console.withOut(new java.io.ByteArrayOutputStream):
        Main.bootstrap(Replication(3, 2), tmp / "bootstrap-host", "bootstrap-host", "127.0.0.1",
                       dataPort, httpPort, storeTransferPort, tmp / "aspen-client-config.yaml",
                       crlFileSizeMb = Some(128)) shouldBe 0

      val host = Main.startHost(tmp / "bootstrap-host")
      try
        host.network shouldBe a [QuicNet]
        host.network.asInstanceOf[QuicNet].eventLoopsForTests.size shouldBe QuicConfig().eventLoopThreads

        val session = ClientSession.open(tmp / "aspen-client-config.yaml", None)
        val (client, network, _) = ClientSession.createAspenClient(session, clientListen = listen)
        try
          network shouldBe a [QuicNet]
          network.asInstanceOf[QuicNet].eventLoopsForTests.size shouldBe 1 // a client command's single loop
          network.startIoThread(client)
          awaitLoadFloors(host.host)
          fn(client, host, session)
        finally
          stopClient(client, network)
      finally
        host.stop()
    finally
      os.remove.all(tmp)

  /** Waits until the bootstrap pool's stores are loaded and join transactions started from now on. A store refuses
    * every transaction it does not hold that started before its load plus MaxStartLead (Frontend.forgetFloorMillis),
    * and on this single host every store of the pool would refuse it: the client would give up only past the horizon
    */
  private def awaitLoadFloors(host: Host): Unit =
    val bootstrapStores = (0 until 3).map(i => StoreId(PoolId.BootstrapPoolId, i.toByte))
    val deadline = System.nanoTime() + Timeout.toNanos
    def passed: Boolean =
      val loaded = bootstrapStores.flatMap(host.control.router.loaded.get)
      loaded.size == bootstrapStores.size && loaded.forall(_.frontend.loadFloorPassed)
    while !passed do
      if System.nanoTime() > deadline then
        fail("the bootstrap pool's stores never passed their load floors")
      Thread.sleep(10)

  private def stopClient(client: AspenClient, network: NetworkPlugin): Unit =
    network.shutdown(Duration.Zero)
    client.shutdown()
    client.clientContext match
      case es: ExecutorService => es.shutdownNow()
      case _ => ()

  /** Allocates a DataObject holding `size` bytes, inserting its pointer into the Radicle in the same transaction, then
    * reads both back and runs `check` on the object
    */
  private def roundTrip(size: Int)(check: (AspenClient, DataObjectPointer) => Unit = (_, _) => ()): Unit =
    withSystem: (client, _) =>
      given ExecutionContext = client.clientContext

      val data = new Array[Byte](size)
      new Random(size).nextBytes(data)

      val start = System.nanoTime()
      @volatile var committed = 0L
      // The host updates the Radicle too, so a commit can collide with it and abort. Each attempt allocates the whole
      // object again, so the retries are few, and each uses a key of its own in case an earlier one did commit.
      def attempt(n: Int): Future[(Key, DataObjectPointer)] =
        val key = Key(UUID.randomUUID())
        client.transact: tx =>
          given Transaction = tx
          tx.replaySafe("test")
          for
            pool <- client.getStoragePool(Radicle.poolId)
            dp <- pool.allocator.allocateDataObject(DataBuffer(data))
          yield
            tx.update(Radicle.pointer, None, None,
                      List(KeyValueUpdate.DoesNotExist(key)),
                      List(Insert(key, dp.toArray)))
            (key, dp)
        .map: r =>
          committed = System.nanoTime()
          r
        .recoverWith:
          case _: io.github.aspen_ddp.aspen.client.TransactionAborted if n < 5 => attempt(n + 1)
      val f = attempt(1)

      val (key, dp) = Await.result(f, Timeout)
      // Commit returns once the outcome is decided, so a read right after it can reach stores that have yet to apply it:
      // the new object is then not found, and the Radicle lacks the key. Read again until both are seen.
      val deadline = System.nanoTime() + Timeout.toNanos
      def readUntil[T](what: String)(read: => Future[T])(done: T => Boolean): T =
        def tryRead(): Either[Throwable, T] =
          try Right(Await.result(read, Timeout)) catch case e: Exception => Left(e)
        var last = tryRead()
        while !last.exists(done) && System.nanoTime() < deadline do
          Thread.sleep(10)
          last = tryRead()
        last.fold(e => throw e, identity)
      val kvos = readUntil("the Radicle")(client.read(Radicle.pointer))(_.contents.contains(key))
      val dos = readUntil("the data object")(client.read(dp))(_ => true)
      val end = System.nanoTime()
      info(s"commit ${(committed - start) / 1000000} ms, reads ${(end - committed) / 1000000} ms")

      kvos.contents.get(key).map(_.value.bytes.toSeq) shouldBe Some(dp.toArray.toSeq)
      dos.data.size shouldBe size
      java.util.Arrays.equals(dos.data.getByteArray, data) shouldBe true
      check(client, dp)

  test("end-to-end transaction over QUIC"):
    roundTrip(1024 * 1024)()

  test("end-to-end over QUIC with an 8 MiB object, the largest Aspen allows"):
    roundTrip(SizeLimits.MaxObjectBytes)()

  // Each store then returns empty data, which must reach the client as data: as no data, below the restore threshold,
  // these reads would be retried until the object grew
  test("an empty object and a range past an object's end read as empty over QUIC"):
    roundTrip(0): (client, dp) =>
      Await.result(client.readRange(dp, 4096, Some(4096)), Timeout).data.size shouldBe 0
      Await.result(client.readRanges(dp, List((0, 512), (8192, 512))), Timeout).map(_.data.size) shouldBe List(0, 0)

  test("a client and a host's client reach a listening client at the endpoint it stored in Aspen"):
    val listen = ClientListenConfig("127.0.0.1", QuicNetFixture.freeUdpPort())
    withListeningSystem(Some(listen)): (client, running, session) =>
      given ExecutionContext = client.clientContext

      val messageType = UUID.randomUUID()
      val heard = new java.util.concurrent.LinkedBlockingQueue[Seq[Byte]]()
      client.registerClientMessageListener(new ClientMessageListener:
        val messageTypes: Set[UUID] = Set(messageType)
        def onClientMessageReceived(t: UUID, data: Array[Byte]): Unit = heard.add(data.toSeq))

      // The host updates the Radicle too, so a commit can collide with it and abort.
      // As in roundTrip, each attempt has a key of its own
      def publish(n: Int): Future[Key] =
        val key = Key(UUID.randomUUID())
        client.transact: tx =>
          tx.replaySafe("test")
          tx.update(Radicle.pointer, None, None, List(KeyValueUpdate.DoesNotExist(key)),
            List(Insert(key, client.clientEndpoint.get.toArray)))
          Future.successful(key)
        .recoverWith:
          case _: io.github.aspen_ddp.aspen.client.TransactionAborted if n < 5 => publish(n + 1)
      val key = Await.result(publish(1), Timeout)

      def published(c: AspenClient): ClientEndpoint =
        var found: Option[ClientEndpoint] = None
        QuicNetFixture.eventually("the endpoint can be read", Timeout.toMillis):
          found = Await.result(c.read(Radicle.pointer), Timeout).contents.get(key)
            .map(v => ClientEndpoint.fromArray(v.value.bytes))
          found.isDefined
        found.get

      def shouldReach(c: AspenClient, data: Byte): Unit =
        c.sendClientMessage(published(c), messageType, Array(data))
        heard.poll(Timeout.toMillis, java.util.concurrent.TimeUnit.MILLISECONDS) shouldBe Seq(data)

      val (other, network, _) = ClientSession.createAspenClient(session)
      try
        network.startIoThread(other)
        other.clientEndpoint shouldBe None
        shouldReach(other, 1)
      finally
        stopClient(other, network)
      shouldReach(running.client, 2)

  test("gossip travels between a client and a client inside a host"):
    withSystem: (client, running) =>
      /** The first message of `messageType` `c` hears */
      def firstHeard(c: AspenClient, messageType: UUID): Future[Seq[Byte]] =
        val heard = Promise[Seq[Byte]]()
        c.registerGossipListener(new GossipListener:
          val messageTypes: Set[UUID] = Set(messageType)
          def onGossipReceived(t: UUID, data: Array[Byte]): Unit = heard.trySuccess(data.toSeq))
        heard.future

      val toHost = UUID.randomUUID()
      val toClient = UUID.randomUUID()
      val hostHeard = firstHeard(running.client, toHost)
      val clientHeard = firstHeard(client, toClient)
      QuicNetFixture.eventually("the host holds the client's subscription", Timeout.toMillis):
        running.network.asInstanceOf[QuicNet].subscribersForTests.contains(client.clientId)

      client.sendGossip(toHost, Array[Byte](1, 2))
      Await.result(hostHeard, Timeout) shouldBe Seq[Byte](1, 2)
      running.client.sendGossip(toClient, Array[Byte](3))
      Await.result(clientHeard, Timeout) shouldBe Seq[Byte](3)

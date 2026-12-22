package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.buffer.{AbstractByteBufAllocator, ByteBuf, PooledByteBufAllocator}
import io.netty.channel.EventLoop
import io.netty.handler.codec.quic.QuicChannel
import io.netty.util.ResourceLeakDetector
import io.netty.util.concurrent.{Future as NFuture, GenericFutureListener}
import io.github.aspen_ddp.aspen.TestTLS
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.TxPrepare
import io.github.aspen_ddp.aspen.common.paxos.ProposalId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, ObjectUpdate, TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.common.network.tls.CertificateAuthority
import org.scalatest.{BeforeAndAfterAll, BeforeAndAfterEach}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*

class QuicConnectionSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll with BeforeAndAfterEach:
  import QuicConnectionSuite.*
  import QuicTestPeer.{AwaitMillis, Received, Transport}

  private var previousLevel: ResourceLeakDetector.Level = scala.compiletime.uninitialized
  private var leakWatch: QuicTestPeer.LeakWatch = scala.compiletime.uninitialized
  private val peers = ArrayBuffer.empty[QuicTestPeer]
  private val connections = ArrayBuffer.empty[QuicConnection]
  private val cleanups = ArrayBuffer.empty[() => Unit]

  override def beforeAll(): Unit =
    previousLevel = ResourceLeakDetector.getLevel
    ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID)
    leakWatch = QuicTestPeer.watchLeaks()

  override def afterAll(): Unit =
    leakWatch.stop()
    ResourceLeakDetector.setLevel(previousLevel)

  override def afterEach(): Unit =
    cleanups.foreach(f => f())
    cleanups.clear()
    connections.foreach(c => if !c.loop.isShutdown then onLoop(c.loop)(c.close()))
    connections.clear()
    peers.foreach(_.close())
    peers.clear()

  // ---------------------------------------------------------------------------------------------------------------

  private def creds(ca: CertificateAuthority = TestTLS.ca): TlsCredentials =
    val kp = CertificateAuthority.generateKeyPair()
    TlsCredentials(ca.certificate, ca.signCertificate(UUID.randomUUID(), kp.getPublic), kp.getPrivate)

  private final class Fixture(val srv: QuicTestPeer, val cli: QuicTestPeer, val conn: QuicConnection,
                              val closedCalls: ConcurrentLinkedQueue[QuicConnection]):
    def loop: EventLoop = conn.loop

    /** Dials the server and hands the result to `conn` from the connect future, as `QuicNet` does */
    def dial(): NFuture[QuicChannel] =
      val f = cli.bootstrap(srv.localAddress).connect()
      f.addListener((r: NFuture[QuicChannel]) =>
        if r.isSuccess then
          conn.attach(r.getNow)
        else
          conn.handshakeFailed(r.cause()))
      f

    def dialAndWait(): QuicChannel =
      val f = dial()
      f.await(AwaitMillis) shouldBe true
      if !f.isSuccess then
        fail(f.cause())
      f.getNow

    def submit(m: TxPrepare): (Boolean, QuicMessageCodec.Encoded) =
      val enc = QuicMessageCodec.encode(m, PooledByteBufAllocator.DEFAULT)
      (conn.submit(enc), enc)

  private def fixture(config: QuicConfig = QuicConfig(), stall: Boolean = false,
                      clientCreds: TlsCredentials = creds(), budget: SendBudget = null): Fixture =
    val srv = QuicTestPeer.server(QuicTls.serverContext(creds()), config, stallStreams = stall)
    peers += srv
    val cli = QuicTestPeer.client(QuicTls.clientContext(clientCreds), config)
    peers += cli
    val closedCalls = new ConcurrentLinkedQueue[QuicConnection]()
    val conn = new QuicConnection(cli.channel.eventLoop(), config, c => closedCalls.add(c), sendBudget = budget)
    connections += conn
    Fixture(srv, cli, conn, closedCalls)

  /** Blocks the loop until the returned latch is released (released automatically in afterEach) */
  private def blockLoop(loop: EventLoop): CountDownLatch =
    val release = new CountDownLatch(1)
    val started = new CountDownLatch(1)
    loop.execute: () =>
      started.countDown()
      release.await(AwaitMillis * 2, TimeUnit.MILLISECONDS)
    started.await(AwaitMillis, TimeUnit.MILLISECONDS) shouldBe true
    cleanups += (() => release.countDown())
    release

  private def awaitAll(peer: QuicTestPeer, n: Int): List[Received] =
    List.fill(n)(peer.awaitReceived())

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(AwaitMillis)
    while !cond do
      if System.nanoTime() > deadline then
        fail(s"timed out waiting for $what")
      Thread.sleep(5)

  private def seqOf(r: Received): Long = r.message.asInstanceOf[TxPrepare].objectUpdates.head.objectId.uuid.getLeastSignificantBits

  private def streamId(r: Received): Long = r.transport match
    case Transport.Stream(id) => id

  // ---------------------------------------------------------------------------------------------------------------

  test("small messages share one stream, apart from the large-message pool"):
    val fx = fixture()
    fx.dialAndWait()
    val small = (0 until 10).map(i => fx.submit(sized(i, QuicMessageCodec.SmallMessageBytes)))
    val large = (10 until 30).map(i => fx.submit(sized(i, QuicMessageCodec.SmallMessageBytes + 1)))
    small.head._2.size shouldBe 1024
    large.head._2.size shouldBe 1025
    (small ++ large).forall(_._1) shouldBe true
    val got = awaitAll(fx.srv, 30)
    val smallStreams = got.filter(seqOf(_) < 10).map(streamId).toSet
    val largeStreams = got.filter(seqOf(_) >= 10).map(streamId).toSet
    smallStreams.size shouldBe 1
    largeStreams.size shouldBe 4
    (smallStreams & largeStreams) shouldBe empty
    (small ++ large).foreach(_._2.prefix.refCnt() shouldBe 0)
    fx.conn.drops shouldBe 0

  test("large messages are spread across all 4 streams"):
    val fx = fixture()
    fx.dialAndWait()
    (0 until 40).foreach(i => fx.submit(sized(i, 64 * 1024))._1 shouldBe true)
    val got = awaitAll(fx.srv, 40)
    val perStream = got.groupBy(streamId).view.mapValues(_.size).toMap
    perStream.size shouldBe 4
    perStream.values.foreach(n => n should (be >= 8 and be <= 12))
    got.map(seqOf).toSet shouldBe (0L until 40L).toSet
    fx.conn.drops shouldBe 0

  test("messages submitted before attach are delivered after the handshake"):
    val fx = fixture()
    val small = (0 until 3).map(i => fx.submit(sized(i, 200)))
    val large = (3 until 6).map(i => fx.submit(sized(i, 100 * 1024)))
    (small ++ large).map(_._1).forall(identity) shouldBe true
    val barrier = fx.conn.postBarrier()
    fx.dialAndWait()
    barrier.await(AwaitMillis) shouldBe true
    barrier.isSuccess shouldBe true
    awaitAll(fx.srv, 6).map(seqOf).toSet shouldBe (0L until 6L).toSet
    (small ++ large).foreach(_._2.prefix.refCnt() shouldBe 0)
    fx.conn.drops shouldBe 0

  test("handshake failure drops pre-handshake messages and completes barriers"):
    // The client trusts a foreign CA, so it rejects the server and the connect future fails
    val foreign = CertificateAuthority.create(UUID.randomUUID())
    val fx = fixture(clientCreds = creds(foreign))
    val subs = (0 until 3).map(i => fx.submit(sized(i, 200))) ++ (3 until 6).map(i => fx.submit(sized(i, 50_000)))
    subs.map(_._1).forall(identity) shouldBe true
    val barrier = fx.conn.postBarrier()
    val f = fx.dial()
    f.await(AwaitMillis) shouldBe true
    f.isSuccess shouldBe false
    barrier.await(AwaitMillis) shouldBe true
    eventually("onClosed")(fx.closedCalls.size == 1)
    fx.conn.isClosed shouldBe true
    fx.conn.drops shouldBe 6
    subs.foreach(_._2.prefix.refCnt() shouldBe 0)
    fx.srv.received.isEmpty shouldBe true

  test("a burst larger than the flow control windows is queued and delivered"):
    val window = 256L * 1024
    val fx = fixture(QuicConfig(initialMaxData = window * 4, initialMaxStreamDataUnidirectional = window,
      connectionCeilingBytes = 64L * 1024 * 1024))
    fx.dialAndWait()
    (0 until 16).foreach(i => fx.submit(sized(i, 512 * 1024))._1 shouldBe true)
    awaitAll(fx.srv, 16).map(seqOf).toSet shouldBe (0L until 16L).toSet
    fx.conn.drops shouldBe 0

  test("handoff over budget drops on the caller thread"):
    // Accepted while the queued bytes are below the budget: 512K + 512K reaches it exactly, so the third is dropped.
    // One stream, so the per-message charge cap (the stream high-water mark) is the whole budget.
    val fx = fixture(QuicConfig(connectionCeilingBytes = 1024 * 1024, connectionFloorBytes = 0,
      streamsPerConnection = 1))
    fx.dialAndWait()
    blockLoop(fx.loop)
    val subs = (0 until 3).map(i => fx.submit(sized(i, 512 * 1024)))
    subs.map(_._1) shouldBe Seq(true, true, false)
    subs(2)._2.prefix.refCnt() shouldBe 0 // released on this thread, before the loop ran
    fx.conn.drops shouldBe 1
    cleanups.foreach(f => f())
    awaitAll(fx.srv, 2).map(seqOf).toSet shouldBe Set(0L, 1L)

  test("handoff below budget accepts a message that overshoots it"):
    // 512K queued is below the 1 MiB budget, so a 4 MiB message is accepted; the queue then exceeds the budget
    val fx = fixture(QuicConfig(connectionCeilingBytes = 1024 * 1024, connectionFloorBytes = 0,
      streamsPerConnection = 1))
    fx.dialAndWait()
    blockLoop(fx.loop)
    val first = fx.submit(sized(0, 512 * 1024))
    val big = fx.submit(sized(1, 4 * 1024 * 1024))
    val third = fx.submit(sized(2, 1025))
    (first._1, big._1, third._1) shouldBe (true, true, false)
    third._2.prefix.refCnt() shouldBe 0
    fx.conn.drops shouldBe 1
    cleanups.foreach(f => f())
    awaitAll(fx.srv, 2).map(seqOf).toSet shouldBe Set(0L, 1L)
    first._2.prefix.refCnt() shouldBe 0
    big._2.prefix.refCnt() shouldBe 0

  test("each message counts at most one stream's high-water mark against the handoff budget"):
    // 1 MiB over 4 streams: 256K high water. Four 512K messages are charged 256K each and fill the budget, one per
    // stream; the fifth is dropped.
    val fx = fixture(QuicConfig(connectionCeilingBytes = 1024 * 1024, connectionFloorBytes = 0))
    fx.dialAndWait()
    blockLoop(fx.loop)
    val subs = (0 until 5).map(i => fx.submit(sized(i, 512 * 1024)))
    subs.map(_._1) shouldBe Seq(true, true, true, true, false)
    subs(4)._2.prefix.refCnt() shouldBe 0
    cleanups.foreach(f => f())
    val got = awaitAll(fx.srv, 4)
    got.map(seqOf).toSet shouldBe Set(0L, 1L, 2L, 3L)
    got.map(streamId).toSet.size shouldBe 4
    fx.conn.drops shouldBe 1

  test("pre-handshake queue accepts while below budget"):
    val fx = fixture(QuicConfig(preHandshakeBytes = 1024 * 1024, connectionCeilingBytes = 1024 * 1024,
      streamsPerConnection = 1))
    // One at a time, so each reaches the pre-handshake queue before the next is submitted
    val subs = Seq(sized(0, 512 * 1024), sized(1, 4 * 1024 * 1024), sized(2, 512 * 1024)).zipWithIndex.map:
      (m, i) =>
        val r = fx.submit(m)
        eventually(s"drain of $i")(fx.conn.drainedItems == i + 1)
        r
    subs.map(_._1).forall(identity) shouldBe true
    fx.conn.drops shouldBe 1 // the third found 512K + 1 MiB (the capped 4 MiB) held, above the budget
    subs(2)._2.prefix.refCnt() shouldBe 0
    fx.dialAndWait()
    awaitAll(fx.srv, 2).map(seqOf).toSet shouldBe Set(0L, 1L)
    subs.foreach(_._2.prefix.refCnt() shouldBe 0)

  test("message larger than budget is accepted when queue is empty"):
    val fx = fixture(QuicConfig(connectionCeilingBytes = 1024 * 1024, connectionFloorBytes = 0))
    fx.dialAndWait()
    val msg = sized(7, 4 * 1024 * 1024)
    val (ok, enc) = fx.submit(msg)
    ok shouldBe true
    val r = fx.srv.awaitReceived()
    val got = r.message.asInstanceOf[TxPrepare].objectUpdates.head
    got.objectId shouldBe msg.objectUpdates.head.objectId
    got.data.size shouldBe msg.objectUpdates.head.data.size
    java.util.Arrays.equals(got.data.getByteArray, msg.objectUpdates.head.data.getByteArray) shouldBe true
    enc.prefix.refCnt() shouldBe 0
    fx.conn.drops shouldBe 0

  test("an exhausted shared budget limits a connection to its floor"):
    // The rest of the host has used the whole shared budget. Below its 512K floor the connection still queues; at
    // the floor it drops, and once the budget has room again it queues up to its ceiling.
    val budget = new SendBudget(1024 * 1024)
    budget.add(1024 * 1024)
    val fx = fixture(QuicConfig(connectionFloorBytes = 512 * 1024, streamsPerConnection = 1), budget = budget)
    fx.dialAndWait()
    blockLoop(fx.loop)
    val subs = (0 until 3).map(i => fx.submit(sized(i, 256 * 1024)))
    subs.map(_._1) shouldBe Seq(true, true, false)
    budget.add(-1024 * 1024)
    fx.submit(sized(3, 256 * 1024))._1 shouldBe true
    cleanups.foreach(f => f())
    awaitAll(fx.srv, 3).map(seqOf).toSet shouldBe Set(0L, 1L, 3L)
    eventually("the budget to be returned")(budget.usedBytes == 0)

  test("connections share one budget: a stalled one leaves the rest their floors"):
    // The stalled connection fills the shared budget up to its ceiling, then drops. The other still sends a
    // floor's worth, which it gets back as its writes complete.
    val budget = new SendBudget(2 * 1024 * 1024)
    val config = QuicConfig(initialMaxStreamDataUnidirectional = 64 * 1024, connectionCeilingBytes = 4 * 1024 * 1024,
      connectionFloorBytes = 512 * 1024)
    val stalled = fixture(config, stall = true, budget = budget)
    stalled.dialAndWait()
    (0 until 200).foreach(i => stalled.submit(sized(i, 64 * 1024)))
    eventually("the stalled connection to fill the budget")(!budget.hasRoom)
    stalled.conn.drops should be > 0L
    stalled.conn.pendingStreamBytes should be <= (config.connectionCeilingBytes + 64 * 1024)

    val other = fixture(config, budget = budget)
    other.dialAndWait()
    (1000 until 1004).foreach(i => other.submit(sized(i, 64 * 1024))._1 shouldBe true)
    awaitAll(other.srv, 4).map(seqOf).toSet shouldBe (1000L until 1004L).toSet

    stalled.srv.unstallStreams()
    eventually("the budget to be returned")(budget.usedBytes == 0)

  test("the pre-handshake queue takes nothing from the shared budget"):
    val budget = new SendBudget(64 * 1024 * 1024)
    val fx = fixture(QuicConfig(preHandshakeBytes = 256 * 1024), budget = budget)
    val subs = (0 until 8).map(i => fx.submit(sized(i, 64 * 1024)))
    subs.map(_._1).forall(identity) shouldBe true
    eventually("drain")(fx.conn.drainedItems == 8)
    budget.usedBytes shouldBe 0
    fx.conn.drops shouldBe 4 // 4 x 64K reach the 256K bound
    fx.dialAndWait()
    awaitAll(fx.srv, 4).map(seqOf).toSet shouldBe Set(0L, 1L, 2L, 3L)

  test("a burst of small messages all arrives"):
    val fx = fixture()
    fx.dialAndWait()
    blockLoop(fx.loop)
    val n = 100
    (0 until n).foreach(i => fx.submit(sized(i, 200))._1 shouldBe true)
    cleanups.foreach(f => f())
    awaitAll(fx.srv, n).map(seqOf).toSet shouldBe (0L until n.toLong).toSet
    fx.conn.drops shouldBe 0

  test("stalled peer causes drops, not queueing, and recovers"):
    // 4 streams x (256 KiB flow-control window + 512 KiB high water + one message) is far below 200 x 64 KiB
    val config = QuicConfig(initialMaxStreamDataUnidirectional = 256 * 1024, connectionCeilingBytes = 2 * 1024 * 1024,
      connectionFloorBytes = 0)
    val fx = fixture(config, stall = true)
    fx.dialAndWait()
    val msgSize = 64 * 1024
    val subs = (0 until 200).map(i => fx.submit(sized(i, msgSize)))
    val callerDrops = subs.count(!_._1)
    val barrier = fx.conn.postBarrier()
    eventually("drain to finish")(fx.conn.drainedItems == 201 - callerDrops)
    // Dropped on the caller thread once pending bytes reach the ceiling, or on the loop for lack of a writable stream:
    // which one depends on timing
    fx.conn.drops should be > 0L
    val high = config.connectionCeilingBytes / config.streamsPerConnection
    fx.conn.maxPendingStreamBytes should be <= (high + msgSize)
    barrier.isDone shouldBe false // stuck writes on stalled streams are still in flight

    fx.srv.unstallStreams()
    barrier.await(AwaitMillis) shouldBe true
    eventually("pending writes to complete")(fx.conn.pendingStreamBytes == 0)
    subs.foreach(_._2.prefix.refCnt() shouldBe 0)
    val dropsBefore = fx.conn.drops
    (1000 until 1010).foreach(i => fx.submit(sized(i, msgSize))._1 shouldBe true)
    eventually("new sends to arrive")(fx.srv.received.asScala.map(seqOf).count(_ >= 1000) == 10)
    fx.conn.drops shouldBe dropsBefore

  test("a burst from many threads schedules one drain while the loop is busy"):
    val fx = fixture()
    fx.dialAndWait()
    // The loop is held until every submit is in, so each submit after the first finds a drain already scheduled.
    // Unheld, how many drains run depends only on how the threads are scheduled
    val drainsBefore = fx.conn.drainExecutions
    val release = blockLoop(fx.loop)
    val threads = 8
    val perThread = 1000
    val start = new CountDownLatch(1)
    val failures = new ConcurrentLinkedQueue[Throwable]()
    val workers = (0 until threads).map: t =>
      val th = new Thread(runnable:
        try
          start.await()
          (0 until perThread).foreach: i =>
            val enc = QuicMessageCodec.encode(sized(t * perThread + i, 1100), PooledByteBufAllocator.DEFAULT)
            if !fx.conn.submit(enc) then
              failures.add(new AssertionError("submit dropped"))
        catch
          case e: Throwable => failures.add(e)
      )
      th.setDaemon(true)
      th.start()
      th
    start.countDown()
    workers.foreach(_.join(AwaitMillis))
    failures.asScala shouldBe empty
    release.countDown()
    val got = awaitAll(fx.srv, threads * perThread)
    got.map(seqOf).toSet.size shouldBe threads * perThread
    fx.conn.drops shouldBe 0
    fx.conn.drainExecutions shouldBe drainsBefore + 1

  test("concurrent submits from one thread keep their order"):
    val fx = fixture()
    fx.dialAndWait()
    val n = 500
    val failures = new ConcurrentLinkedQueue[Throwable]()
    val th = new Thread(runnable:
      try
        (0 until n).foreach: i =>
          if !fx.conn.submit(QuicMessageCodec.encode(sized(i, 4096), PooledByteBufAllocator.DEFAULT)) then
            failures.add(new AssertionError(s"submit $i dropped"))
      catch
        case e: Throwable => failures.add(e)
    )
    th.start()
    th.join(AwaitMillis)
    failures.asScala shouldBe empty
    val got = awaitAll(fx.srv, n)
    got.map(seqOf).toSet shouldBe (0L until n.toLong).toSet
    got.groupBy(streamId).values.foreach: rs =>
      val seqs = rs.map(seqOf)
      seqs shouldBe seqs.sorted
    fx.conn.drops shouldBe 0

  test("barrier waits only for earlier writes"):
    val config = QuicConfig(initialMaxStreamDataUnidirectional = 256 * 1024)
    val fx = fixture(config, stall = true)
    fx.dialAndWait()
    // Earlier writes fit inside the stalled peer's flow-control windows, so QUIC accepts them
    val early = (0 until 8).map(i => fx.submit(sized(i, 16 * 1024)))
    early.map(_._1).forall(identity) shouldBe true
    val barrier = fx.conn.postBarrier()
    // Later writes overflow the windows and stay in flight while the peer is stalled
    val keepGoing = new AtomicBoolean(true)
    val later = new Thread(runnable:
      var i = 100
      while keepGoing.get() do
        fx.conn.submit(QuicMessageCodec.encode(sized(i, 128 * 1024), PooledByteBufAllocator.DEFAULT))
        i += 1
        Thread.sleep(1)
    )
    later.setDaemon(true)
    later.start()
    cleanups += (() => { keepGoing.set(false); later.join(AwaitMillis) })
    try
      barrier.await(AwaitMillis) shouldBe true
      barrier.isSuccess shouldBe true
      later.isAlive shouldBe true
      early.foreach(_._2.prefix.refCnt() shouldBe 0)
      // At most the streams' flow-control windows can complete while stalled, so pending beyond that is stuck
      val windows = config.streamsPerConnection * config.initialMaxStreamDataUnidirectional
      eventually("later writes to be stuck in flight")(fx.conn.pendingStreamBytes > windows)
    finally
      keepGoing.set(false)
      later.join(AwaitMillis)

    // A barrier posted after stuck writes waits for them
    val second = fx.conn.postBarrier()
    second.await(300) shouldBe false
    fx.srv.unstallStreams()
    second.await(AwaitMillis) shouldBe true

  test("submit after close returns false and releases"):
    val fx = fixture()
    fx.dialAndWait()
    onLoop(fx.loop)(fx.conn.close())
    fx.conn.isClosed shouldBe true
    fx.closedCalls.size shouldBe 1
    val (ok, enc) = fx.submit(sized(1, 200))
    ok shouldBe false
    enc.prefix.refCnt() shouldBe 0
    fx.conn.drops shouldBe 1
    fx.conn.postBarrier().isSuccess shouldBe true
    onLoop(fx.loop)(fx.conn.close())
    fx.closedCalls.size shouldBe 1

  test("a channel that closes after attach closes the connection"):
    val fx = fixture()
    val ch = fx.dialAndWait()
    val (ok, enc) = fx.submit(sized(1, 200))
    ok shouldBe true
    fx.srv.awaitReceived()
    ch.close().await(AwaitMillis) shouldBe true
    eventually("onClosed")(fx.closedCalls.size == 1)
    fx.conn.isClosed shouldBe true
    enc.prefix.refCnt() shouldBe 0

  test("a write that fails while Netty copies the frame to direct memory releases the frame"):
    // Netty QUIC copies a frame with heap components (here the TxPrepare's payload) into one direct buffer, and an
    // allocation failure there (an OutOfMemoryError once direct memory is exhausted) fails the write without
    // releasing the frame
    val fx = fixture()
    fx.conn.streamAllocatorForTests = new FailingLargeDirectAllocator(4096)
    fx.dialAndWait()
    val (ok, enc) = fx.submit(sized(1, 64 * 1024))
    ok shouldBe true
    eventually("the failed write is counted as a drop")(fx.conn.drops == 1)
    enc.prefix.refCnt() shouldBe 0
    // The connection is still usable
    fx.submit(sized(2, 200))._1 shouldBe true
    fx.srv.awaitReceived()

  test("a write queued on a stream is released when closing the connection fails before Netty closes the streams"):
    // QuicheQuicChannel.doClose sends pending packets, allocating direct buffers, before the try/finally that closes
    // its streams (and so fails their queued writes). An OutOfMemoryError there would strand the queued frames.
    val config = QuicConfig(initialMaxStreamDataUnidirectional = 64 * 1024)
    val fx = fixture(config, stall = true)
    val ch = fx.dialAndWait()
    // A direct payload, so Netty queues the frame itself rather than a direct copy of it
    val payload = java.nio.ByteBuffer.allocateDirect(256 * 1024)
    val enc = QuicMessageCodec.encode(dataPrepareOf(1, DataBuffer(payload)), PooledByteBufAllocator.DEFAULT)
    fx.conn.submit(enc) shouldBe true
    // Not drainedItems, which counts the item before its bytes are written to the stream
    eventually("the write to be queued")(fx.conn.pendingStreamBytes > 0L)
    onLoop(fx.loop):
      ch.config().setAllocator(new FailingLargeDirectAllocator(0))
      fx.conn.close()
    eventually("onClosed")(fx.closedCalls.size == 1)
    enc.prefix.refCnt() shouldBe 0

  test("no buffer leaks were reported"):
    leakWatch.leaks() shouldBe Nil

object QuicConnectionSuite:
  private val toStore = StoreId(PoolId.BootstrapPoolId, 0)
  private val revision = ObjectRevision(TransactionId(UUID.randomUUID()))

  /** A one-update TxPrepare: `data` is its one out-of-band section */
  private def dataPrepareOf(seq: Long, data: DataBuffer): TxPrepare =
    val ptr = DataObjectPointer(ObjectId(new UUID(0, seq)), PoolId.BootstrapPoolId, Array[Byte](1))
    val ida = Replication(4, 3)
    val txd = TransactionDescription(TransactionId(new UUID(0, seq)), HLCTimestamp(1000L), ptr, 1.toByte,
      List(DataUpdate(ptr, revision, DataUpdateOperation.Overwrite)), Nil, None, Nil, Nil, ida,
      Map(ptr.poolId -> ida))
    TxPrepare(toStore, StoreId(PoolId.BootstrapPoolId, 1), txd, ProposalId(1, 1.toByte),
      List(ObjectUpdate(ptr.id, data)), fromClient = true)

  /** A one-update TxPrepare carrying `seq` (as its object id) whose encoded size is exactly `total` bytes */
  def sized(seq: Long, total: Int): TxPrepare =
    val empty = QuicMessageCodec.encode(dataPrepareOf(seq, DataBuffer.Empty), PooledByteBufAllocator.DEFAULT)
    val base = empty.size.toInt
    empty.release()
    val payload = new Array[Byte](total - base)
    var i = 0
    while i < payload.length do
      payload(i) = (i * 31 + seq).toByte
      i += 1
    dataPrepareOf(seq, DataBuffer(payload))

  /** Pooled buffers, except that a direct buffer of at least `limit` bytes fails as exhausted direct memory does */
  final class FailingLargeDirectAllocator(limit: Int) extends AbstractByteBufAllocator(true):
    override def isDirectBufferPooled: Boolean = true
    override protected def newHeapBuffer(initialCapacity: Int, maxCapacity: Int): ByteBuf =
      PooledByteBufAllocator.DEFAULT.heapBuffer(initialCapacity, maxCapacity)
    override protected def newDirectBuffer(initialCapacity: Int, maxCapacity: Int): ByteBuf =
      if initialCapacity >= limit then
        throw new OutOfMemoryError(s"Cannot reserve $initialCapacity bytes of direct buffer memory (simulated)")
      PooledByteBufAllocator.DEFAULT.directBuffer(initialCapacity, maxCapacity)

  def runnable(body: => Unit): Runnable = () => body

  /** Runs `f` on `loop` and waits for it */
  def onLoop[T](loop: EventLoop)(f: => T): T =
    if loop.inEventLoop() then
      f
    else
      val fut = loop.submit(() => f)
      if !fut.await(QuicTestPeer.AwaitMillis) then
        throw new AssertionError("loop task timed out")
      if !fut.isSuccess then
        throw fut.cause()
      fut.getNow

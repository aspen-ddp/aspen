package io.github.aspen_ddp.aspen.server.transfer

import io.github.aspen_ddp.aspen.TestTLS
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.network.implementations.quic.TlsCredentials
import io.github.aspen_ddp.aspen.common.network.tls.{AspenTrustManager, CertificateAuthority, TLSContext}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import org.scalatest.BeforeAndAfterEach
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.io.{ByteArrayOutputStream, InputStream}
import java.net.{InetSocketAddress, ServerSocket, SocketException}
import java.util.UUID
import java.util.zip.{CRC32, ZipEntry, ZipOutputStream}
import java.security.KeyStore
import javax.net.ssl.{KeyManagerFactory, SSLContext, SSLException, SSLServerSocket, SSLSocket}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*
import scala.util.{Random, Success, Try}

class StoreTransferManagerSuite extends AnyFunSuite with Matchers with BeforeAndAfterEach with Eventually:

  override implicit val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(10, Seconds))

  private val managers = ArrayBuffer.empty[StoreTransferManager]
  private val servers = ArrayBuffer.empty[RecordingServer]
  private val sockets = ArrayBuffer.empty[SSLSocket]
  private val tempDirs = ArrayBuffer.empty[os.Path]

  override def afterEach(): Unit =
    sockets.foreach(s => Try(s.close()))
    sockets.clear()
    managers.foreach(_.close())
    managers.clear()
    servers.foreach(_.close())
    servers.clear()
    tempDirs.foreach(d => Try(os.remove.all(d)))
    tempDirs.clear()

  private def credsFrom(ca: CertificateAuthority): TlsCredentials =
    val kp = CertificateAuthority.generateKeyPair()
    TlsCredentials(ca.certificate, ca.signCertificate(UUID.randomUUID(), kp.getPublic), kp.getPrivate)

  /** Tests of the I/O timeout itself pass a short one. Every other test gets a long one: a transfer stalled for a
    * second by a loaded machine would otherwise fail a test that expects it to succeed */
  private val ShortIoTimeout: FiniteDuration = 1.second

  private def newManager(ioTimeout: FiniteDuration = 10.seconds): StoreTransferManager =
    val m = new StoreTransferManager(0, credsFrom(TestTLS.ca), ioTimeout = ioTimeout)
    managers += m
    m

  /** Runs each removal inline on the calling thread, as these tests always saw it; one lock per `dir` */
  private def inlineLane(dir: os.Path): TransferLane = new TransferLane:
    def device: os.Path = dir
    def run(job: => Unit): Future[Unit] = Future.fromTry(Try(job))

  private def tempDir(): os.Path =
    val d = os.temp.dir(prefix = "store-transfer-manager-suite")
    tempDirs += d
    d

  private def rawSender(port: Int, creds: TlsCredentials): SSLSocket =
    val ctx = TLSContext.create(creds.caCertificate, creds.certificate, creds.privateKey)
    val s = ctx.getSocketFactory.createSocket("127.0.0.1", port).asInstanceOf[SSLSocket]
    s.setSoTimeout(5000)
    s.startHandshake()
    sockets += s
    s

  private def connect(m: StoreTransferManager): SSLSocket = rawSender(m.boundPort, credsFrom(TestTLS.ca))

  /** Credentials issued by a CA that is not the test system's */
  private def foreignCreds(): TlsCredentials = credsFrom(CertificateAuthority.create(UUID.randomUUID()))

  /** Trusts the test CA, so any failure is the server rejecting this client, but presents `creds`'
   *  certificate, or none at all */
  private def clientContext(creds: Option[TlsCredentials]): SSLContext =
    val keyManagers = creds.map: c =>
      val password = Array.emptyCharArray
      val ks = KeyStore.getInstance("PKCS12")
      ks.load(null, null)
      ks.setKeyEntry("aspen", c.privateKey, password, Array(c.certificate, c.caCertificate))
      val kmf = KeyManagerFactory.getInstance("PKIX")
      kmf.init(ks, password)
      kmf.getKeyManagers
    val ctx = SSLContext.getInstance("TLSv1.3")
    ctx.init(keyManagers.orNull, Array(new AspenTrustManager(TestTLS.ca.certificate)), null)
    ctx

  /** Sends a complete, valid transfer of `archive` for (`sid`, `u`) using `ctx`. True if the server
   *  rejected the connection: the handshake or a write failed, or the server closed without
   *  reading it. Under TLS 1.3 a rejected client certificate surfaces only after the client's
   *  handshake has returned, so every step is attempted. */
  private def rejectedSending(ctx: SSLContext, port: Int, sid: StoreId, u: UUID): Boolean =
    Try {
      val s = ctx.getSocketFactory.createSocket("127.0.0.1", port).asInstanceOf[SSLSocket]
      sockets += s
      s.setSoTimeout(5000)
      s.startHandshake()
      send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
      s.shutdownOutput()
      isClosedByPeer(s)
    }.getOrElse(true)

  /** A client with an untrusted (or no) certificate must not complete a registered transfer, and
   *  must not disturb it: the legitimate sender that follows succeeds. */
  private def assertRejectsClient(creds: Option[TlsCredentials]): Unit =
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))

    rejectedSending(clientContext(creds), m.boundPort, sid, u) should be(true)
    Thread.sleep(500)
    f.isCompleted should be(false)
    os.exists(dest / sid.directoryName) should be(false)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)

  private val bigFile: Array[Byte] =
    val arr = new Array[Byte](3 * 1024 * 1024)
    new Random(42).nextBytes(arr)
    arr

  private def mkTree(dir: os.Path): Unit =
    os.write(dir / "a", bigFile)
    os.write(dir / "incarnation", "source-incarnation")
    os.write(dir / "sub" / "b", "hello", createFolders = true)
    os.makeDir.all(dir / "sub" / "empty")

  private def jarBytes(dir: os.Path): Array[Byte] =
    os.proc("jar", "--create", "--no-manifest", ".").call(cwd = dir).out.bytes

  private lazy val archive: Array[Byte] =
    val src = tempDir()
    mkTree(src)
    jarBytes(src)

  /** An archive of small files whose central directory is about 60 KB per file: entry comments are stored only there */
  private def archiveWithLargeCentralDirectory(names: Seq[String]): Array[Byte] =
    val out = new ByteArrayOutputStream
    val zip = new ZipOutputStream(out)
    names.foreach: name =>
      val entry = new ZipEntry(name)
      entry.setComment("c" * 60000)
      zip.putNextEntry(entry)
      zip.write(name.getBytes)
      zip.closeEntry()
    zip.close()
    out.toByteArray

  /** A source store holding `size` bytes of incompressible data: far more than the socket buffers hold */
  private def bigTree(size: Int = 32 * 1024 * 1024): os.Path =
    val dir = tempDir()
    val arr = new Array[Byte](size)
    new Random(7).nextBytes(arr)
    os.write(dir / "big", arr)
    dir

  /** TLS listener that records each connection's header and then never reads again. Mutual TLS
   *  unless `needClientAuth` is false. */
  private class RecordingServer(creds: TlsCredentials = credsFrom(TestTLS.ca), needClientAuth: Boolean = true):
    private val ss =
      val sctx = TLSContext.create(creds.caCertificate, creds.certificate, creds.privateKey)
      val s = sctx.getServerSocketFactory.createServerSocket().asInstanceOf[SSLServerSocket]
      s.setNeedClientAuth(needClientAuth)
      s.bind(new InetSocketAddress("127.0.0.1", 0))
      s
    private var conns = Vector.empty[(SSLSocket, Option[(StoreId, UUID)])]

    def port: Int = ss.getLocalPort

    private val acceptThread = new Thread(() =>
      try
        while true do
          val sock = ss.accept().asInstanceOf[SSLSocket]
          val t = new Thread(() =>
            val hdr = Try(sock.getInputStream.readNBytes(StoreTransferManager.HeaderSize)).toOption
            val parsed = hdr.filter(_.length == StoreTransferManager.HeaderSize).map: h =>
              val bb = java.nio.ByteBuffer.wrap(h)
              (StoreId(PoolId(new UUID(bb.getLong, bb.getLong)), bb.get), new UUID(bb.getLong, bb.getLong))
            synchronized { conns = conns :+ (sock, parsed) }
          )
          t.setDaemon(true)
          t.start()
      catch case _: Throwable => ()
    )
    acceptThread.setDaemon(true)
    acceptThread.start()

    def connections: Vector[(SSLSocket, Option[(StoreId, UUID)])] = synchronized(conns)

    def headers: Vector[(StoreId, UUID)] = connections.flatMap(_._2)

    def close(): Unit =
      Try(ss.close())
      connections.foreach((s, _) => Try(s.close()))

  private def recordingServer(): RecordingServer =
    val r = new RecordingServer
    servers += r
    r

  private def freePort(): Int =
    val s = new ServerSocket(0)
    try s.getLocalPort finally s.close()

  /** Reads `s` until EOF or error; the number of bytes read before it ended */
  private def drain(s: SSLSocket): Long =
    s.setSoTimeout(10000)
    val in: InputStream = s.getInputStream
    val buf = new Array[Byte](64 * 1024)
    var total = 0L
    var n = 0
    while n != -1 do
      n = try in.read(buf) catch
        case _: SSLException => -1
        case _: SocketException => -1
      if n > 0 then
        total += n
    total

  private def newStoreId(): StoreId = StoreId(PoolId(UUID.randomUUID()), 2)

  /** The trailer a well-behaved sender writes after `archive` */
  private def trailer(sid: StoreId, archive: Array[Byte]): Array[Byte] =
    val crc = new CRC32
    crc.update(archive)
    StoreTransferManager.encodeTrailer(sid, archive.length, crc.getValue)

  /** Sends `archive` followed by `trailerFor`'s trailer for a fresh registration; asserts the transfer
   *  fails and leaves no store directory behind */
  private def assertRejectsTrailer(archive: Array[Byte], trailerFor: StoreId => Array[Byte]): Unit =
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailerFor(sid))
    s.close()
    await(f).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  private def send(s: SSLSocket, parts: Array[Byte]*): Unit =
    val out = s.getOutputStream
    parts.foreach(p => out.write(p))
    out.flush()

  /** True once the peer has closed the connection without sending anything */
  private def isClosedByPeer(s: SSLSocket): Boolean =
    try
      s.getInputStream.read() == -1
    catch
      case _: SSLException => true
      case _: SocketException => true

  private def await(f: Future[Unit], d: FiniteDuration = 10.seconds): Try[Unit] =
    Try(Await.result(f, d))

  private def assertExtracted(storeDir: os.Path): Unit =
    os.read.bytes(storeDir / "a") should equal(bigFile)
    os.read(storeDir / "sub" / "b") should be("hello")
    os.isDir(storeDir / "sub" / "empty") should be(true)
    os.exists(storeDir / "META-INF") should be(false)

  test("beginTransferIn completes when header, archive and trailer arrive"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)
    os.read(dest / sid.directoryName / "incarnation") should be("source-incarnation")

  test("existing destination store directory is replaced"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    os.write(dest / sid.directoryName / "stale", "old", createFolders = true)
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)
    os.exists(dest / sid.directoryName / "stale") should be(false)
    assertExtracted(dest / sid.directoryName)

  test("truncated stream without trailer fails and cleans up"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive)
    s.close()
    await(f).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  test("wrong trailer fails"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(newStoreId(), archive))
    s.close()
    await(f).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  test("trailer with the wrong archive length fails"):
    assertRejectsTrailer(archive, sid =>
      val crc = new CRC32
      crc.update(archive)
      StoreTransferManager.encodeTrailer(sid, archive.length + 1, crc.getValue))

  test("trailer with the wrong CRC fails"):
    assertRejectsTrailer(archive, sid =>
      val crc = new CRC32
      crc.update(archive)
      StoreTransferManager.encodeTrailer(sid, archive.length, crc.getValue ^ 1))

  test("corrupted archive bytes fail the CRC check"):
    val corrupted = archive.clone()
    corrupted(corrupted.length / 2) = (corrupted(corrupted.length / 2) ^ 0xff).toByte
    assertRejectsTrailer(corrupted, trailer(_, archive))

  test("archive cut short before a full trailer fails"):
    // The stream ends with a trailer that would be valid for the full archive
    assertRejectsTrailer(archive.take(archive.length - 1000), trailer(_, archive))

  // The extractor stops reading at the archive's central directory and exits, while the rest is still being sent
  test("an archive whose central directory exceeds the extractor's pipe buffer is received"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val names = (0 until 32).map(i => s"file-$i")
    val bytes = archiveWithLargeCentralDirectory(names)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), bytes, trailer(sid, bytes))
    s.close()

    await(f) should be(Success(()))
    names.foreach(n => os.read(dest / sid.directoryName / n) should be(n))

  test("a transfer whose extractor has already finished still needs a valid trailer"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val bytes = archiveWithLargeCentralDirectory((0 until 32).map(i => s"file-$i"))

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), bytes, trailer(newStoreId(), bytes))
    s.close()

    await(f).failed.get.getMessage should include("without a valid trailer")
    os.exists(dest / sid.directoryName) should be(false)

  test("extractor failure fails the transfer"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    // A cut in the middle of the 3 MiB entry makes `jar --extract` exit 1. The trailer matches the
    // cut archive, so only the extractor can reject it.
    val cut = archive.take(archive.length / 2)
    send(s, StoreTransferManager.encodeHeader(sid, u), cut, trailer(sid, cut))
    s.close()
    await(f).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  test("unknown StoreId is dropped"):
    val m = newManager()
    val dest = tempDir()
    val bad = connect(m)
    send(bad, StoreTransferManager.encodeHeader(newStoreId(), UUID.randomUUID()))
    isClosedByPeer(bad) should be(true)

    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)

  test("stale UUID is rejected and the current one succeeds"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u1 = UUID.randomUUID()
    val u2 = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u2, dest, inlineLane(dest))
    val stale = connect(m)
    send(stale, StoreTransferManager.encodeHeader(sid, u1))
    isClosedByPeer(stale) should be(true)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u2), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)

  test("reused UUID is rejected while first transfer proceeds"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val half = archive.length / 2
    val first = connect(m)
    send(first, StoreTransferManager.encodeHeader(sid, u), archive.take(half))
    // The store directory is created only once the first connection has been matched
    eventually { os.exists(dest / sid.directoryName) should be(true) }

    val second = connect(m)
    send(second, StoreTransferManager.encodeHeader(sid, u))
    isClosedByPeer(second) should be(true)

    send(first, archive.drop(half), trailer(sid, archive))
    first.close()
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)

  test("receiver times out on stalled sender"):
    val m = newManager(ioTimeout = ShortIoTimeout)
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive.take(1024))
    await(f, 5.seconds).isFailure should be(true)
    f.isCompleted should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  test("re-registering a store fails the previous future"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val f1 = m.beginTransferIn(sid, UUID.randomUUID(), dest, inlineLane(dest))
    val u2 = UUID.randomUUID()
    val f2 = m.beginTransferIn(sid, u2, dest, inlineLane(dest))
    await(f1).isFailure should be(true)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u2), archive, trailer(sid, archive))
    s.close()
    await(f2).isSuccess should be(true)
    f1.value.exists(_.isFailure) should be(true)
    assertExtracted(dest / sid.directoryName)

  test("cancelTransferIn ignores another attempt's UUID"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    m.cancelTransferIn(sid, UUID.randomUUID())
    f.isCompleted should be(false)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive, trailer(sid, archive))
    s.close()
    await(f).isSuccess should be(true)

  test("cancelTransferIn fails a waiting registration and rejects its connection"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    m.cancelTransferIn(sid, u)
    await(f).isFailure should be(true)

    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u))
    isClosedByPeer(s) should be(true)

  test("cancelTransferIn aborts a live transfer and removes the partial directory"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = m.beginTransferIn(sid, u, dest, inlineLane(dest))
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive.take(archive.length / 2))
    eventually { os.exists(dest / sid.directoryName) should be(true) }

    m.cancelTransferIn(sid, u)
    await(f).isFailure should be(true)
    isClosedByPeer(s) should be(true)
    eventually { os.exists(dest / sid.directoryName) should be(false) }

  /** A lane whose jobs wait until the test runs them, as a device's management lane behind a hung job. Thread-safe */
  private class HeldLane(val device: os.Path) extends TransferLane:
    private val jobs = ArrayBuffer[(() => Unit, scala.concurrent.Promise[Unit])]()
    def run(job: => Unit): Future[Unit] = synchronized:
      val p = scala.concurrent.Promise[Unit]()
      jobs += ((() => job, p))
      p.future
    def queued: Int = synchronized(jobs.size)
    /** Runs the queued jobs on the calling thread; `cancel` fails them unrun instead, as a cancel before start does */
    def runAll(cancel: Boolean = false): Unit =
      val taken = synchronized:
        val t = jobs.toList
        jobs.clear()
        t
      taken.foreach: (job, p) =>
        if cancel then p.failure(new Exception("cancelled before it started"))
        else p.complete(Try(job()))

  // Device I/O isolation (Task 15): the caller of cancelTransferIn (the host's control thread) never removes anything
  // or takes a directory lock; the removal is one job on the attempt's lane, which a held lane holds
  test("cancelTransferIn queues its removal on the attempt's lane and removes nothing on the caller's thread"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val lane = new HeldLane(dest)
    val f = m.beginTransferIn(sid, u, dest, lane)
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive.take(archive.length / 2))
    eventually { m.isExtracting(sid) should be(true) }
    os.exists(dest / sid.directoryName) should be(true)

    val removal = m.cancelTransferIn(sid, u)
    // The attempt fails at once; its directory stays until the lane runs the removal
    await(f).isFailure should be(true)
    isClosedByPeer(s) should be(true)
    removal.isCompleted should be(false)
    eventually { lane.queued should be(1) }
    os.exists(dest / sid.directoryName) should be(true)
    // A second cancel of the settled attempt queues nothing
    m.cancelTransferIn(sid, u).isCompleted should be(true)
    lane.queued should be(1)
    lane.runAll()
    await(removal).isSuccess should be(true)
    os.exists(dest / sid.directoryName) should be(false)

  test("a removal cancelled before it starts removes nothing"):
    val m = newManager()
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val lane = new HeldLane(dest)
    m.beginTransferIn(sid, u, dest, lane)
    val s = connect(m)
    send(s, StoreTransferManager.encodeHeader(sid, u), archive.take(archive.length / 2))
    eventually { m.isExtracting(sid) should be(true) }
    os.exists(dest / sid.directoryName) should be(true)
    val removal = m.cancelTransferIn(sid, u)
    isClosedByPeer(s) should be(true)
    eventually { lane.queued should be(1) }
    // Cancelled unrun, as a cancel before start leaves it: the directory stays (the device's next load sweeps it)
    lane.runAll(cancel = true)
    await(removal).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(true)

  test("round trip between two managers"):
    val a = newManager()
    val b = newManager()
    val src = tempDir()
    mkTree(src)
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = b.beginTransferIn(sid, u, dest, inlineLane(dest))
    a.beginTransferOut(sid, u, src, "127.0.0.1", b.boundPort, HLCTimestamp.now)
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)
    eventually(timeout(Span(5, Seconds))) { a.isTransferringOut(sid) should be(false) }
    a.transferringOutStores should be(Set.empty)

  // Stage 2 Task 3: the source ships its copy from outbound/<copy>, carrying its phase-param.outbound. The service
  // ships whatever directory it is given; the destination still extracts into <dest>/<storeDir>
  test("a copy in outbound/ ships under the store's directory name with its phase parameter file"):
    val a = newManager()
    val b = newManager()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val copy = tempDir() / io.github.aspen_ddp.aspen.server.host.CopyLayout.OutboundDirectory /
      io.github.aspen_ddp.aspen.server.host.CopyLayout.copyName(sid, UUID.randomUUID())
    os.makeDir.all(copy)
    mkTree(copy)
    val paramFile = io.github.aspen_ddp.aspen.server.host.CopyLayout.paramFile(
      io.github.aspen_ddp.aspen.server.host.Phase.Outbound("")).get
    os.write(copy / paramFile, u.toString)
    val dest = tempDir()
    val f = b.beginTransferIn(sid, u, dest, inlineLane(dest))
    a.beginTransferOut(sid, u, copy, "127.0.0.1", b.boundPort, HLCTimestamp.now)
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)
    os.read(dest / sid.directoryName / paramFile) should be(u.toString)
    os.list(dest).map(_.last) should be(Seq(sid.directoryName))
    eventually(timeout(Span(5, Seconds))) { a.isTransferringOut(sid) should be(false) }

  test("isTransferringOut is true while sending"):
    val a = newManager(ioTimeout = 30.seconds)
    val r = recordingServer()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    a.beginTransferOut(sid, u, bigTree(), "127.0.0.1", r.port, HLCTimestamp.now)
    eventually { r.headers should be(Vector((sid, u))) }
    a.isTransferringOut(sid) should be(true)
    a.transferringOutStores should be(Set(sid))

  test("sender times out on stalled receiver"):
    val a = newManager(ioTimeout = ShortIoTimeout)
    val r = recordingServer()
    val sid = newStoreId()
    a.beginTransferOut(sid, UUID.randomUUID(), bigTree(), "127.0.0.1", r.port, HLCTimestamp.now)
    a.isTransferringOut(sid) should be(true)
    eventually(timeout(Span(15, Seconds))) { a.isTransferringOut(sid) should be(false) }
    r.headers.size should be(1)

  test("newer timestamp supersedes the active attempt"):
    val a = newManager(ioTimeout = 30.seconds)
    val r = recordingServer()
    val sid = newStoreId()
    val src = bigTree()
    val u1 = UUID.randomUUID()
    val u2 = UUID.randomUUID()
    val ts1 = HLCTimestamp.now
    val ts2 = HLCTimestamp.happensAfter(ts1)
    a.beginTransferOut(sid, u1, src, "127.0.0.1", r.port, ts1)
    eventually { r.headers should be(Vector((sid, u1))) }
    a.beginTransferOut(sid, u2, src, "127.0.0.1", r.port, ts2)
    eventually { r.headers should be(Vector((sid, u1), (sid, u2))) }
    // An aborted attempt ends long before the whole 32 MiB archive could have been sent
    drain(r.connections.head._1) should be < (32L * 1024 * 1024)
    a.isTransferringOut(sid) should be(true)

  test("cancelTransferOut aborts an active send"):
    val a = newManager(ioTimeout = 30.seconds)
    val b = newManager()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val dest = tempDir()
    val f = b.beginTransferIn(sid, u, dest, inlineLane(dest))
    a.beginTransferOut(sid, u, bigTree(), "127.0.0.1", b.boundPort, HLCTimestamp.now)
    // The receiver is extracting: cancelled before it connected, the receiver would hear nothing and fail only by
    // timing out
    eventually { os.exists(dest / sid.directoryName) should be(true) }
    a.cancelTransferOut(sid)
    a.isTransferringOut(sid) should be(false)
    val result = await(f)
    result.isFailure should be(true)
    result.failed.get.isInstanceOf[java.util.concurrent.TimeoutException] should be(false)

  test("cancelTransferOut with no active send does nothing"):
    val a = newManager()
    a.cancelTransferOut(newStoreId())
    a.transferringOutStores should be(Set.empty)

  test("same or older timestamp is ignored after completion"):
    val a = newManager()
    val b = newManager()
    val src = tempDir()
    mkTree(src)
    val sid = newStoreId()
    val u1 = UUID.randomUUID()
    val ts1 = HLCTimestamp.now
    val f = b.beginTransferIn(sid, u1, tempDir(), inlineLane(os.root))
    a.beginTransferOut(sid, u1, src, "127.0.0.1", b.boundPort, ts1)
    await(f).isSuccess should be(true)
    eventually { a.isTransferringOut(sid) should be(false) }

    val r = recordingServer()
    a.beginTransferOut(sid, u1, src, "127.0.0.1", r.port, ts1)
    a.beginTransferOut(sid, UUID.randomUUID(), src, "127.0.0.1", r.port, HLCTimestamp(ts1.asLong - (1L << 16)))
    a.isTransferringOut(sid) should be(false)
    Thread.sleep(2000)
    r.connections should be(empty)

  test("same timestamp is ignored while active"):
    val a = newManager(ioTimeout = 30.seconds)
    val r = recordingServer()
    val sid = newStoreId()
    val src = bigTree()
    val u = UUID.randomUUID()
    val ts = HLCTimestamp.now
    a.beginTransferOut(sid, u, src, "127.0.0.1", r.port, ts)
    eventually { r.headers should be(Vector((sid, u))) }
    a.beginTransferOut(sid, u, src, "127.0.0.1", r.port, ts)
    a.beginTransferOut(sid, UUID.randomUUID(), src, "127.0.0.1", r.port, ts)
    Thread.sleep(1000)
    r.connections.size should be(1)
    a.isTransferringOut(sid) should be(true)

  test("failed jar create sends no trailer"):
    val a = newManager()
    val b = newManager()
    val missing = tempDir() / "does-not-exist"
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val f = b.beginTransferIn(sid, u, tempDir(), inlineLane(os.root))
    a.beginTransferOut(sid, u, missing, "127.0.0.1", b.boundPort, HLCTimestamp.now)
    await(f).isFailure should be(true)
    eventually { a.isTransferringOut(sid) should be(false) }

  test("unreachable destination"):
    val a = newManager()
    val src = tempDir()
    mkTree(src)
    val sid = newStoreId()
    noException should be thrownBy
      a.beginTransferOut(sid, UUID.randomUUID(), src, "127.0.0.1", freePort(), HLCTimestamp.now)
    eventually { a.isTransferringOut(sid) should be(false) }

  test("same timestamp is retried after a failed attempt"):
    val a = newManager()
    val b = newManager()
    val src = tempDir()
    mkTree(src)
    val dest = tempDir()
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val ts1 = HLCTimestamp.now
    // Fails before any receiver accepts it, so the receiver never fails and never mints a newer
    // timestamp: the retransmit of this same request is the only thing that can retry it.
    a.beginTransferOut(sid, u, src, "127.0.0.1", freePort(), ts1)
    eventually { a.isTransferringOut(sid) should be(false) }

    val f = b.beginTransferIn(sid, u, dest, inlineLane(dest))
    a.beginTransferOut(sid, u, src, "127.0.0.1", b.boundPort, ts1)
    await(f).isSuccess should be(true)
    assertExtracted(dest / sid.directoryName)

  test("client certificate from a foreign CA is rejected"):
    assertRejectsClient(Some(foreignCreds()))

  test("client presenting no certificate is rejected"):
    assertRejectsClient(None)

  test("transfer out to a server with a foreign-CA certificate fails"):
    val a = newManager()
    // Does not ask for a client certificate, so only the sender's check of the server's can stop it
    val r = new RecordingServer(foreignCreds(), needClientAuth = false)
    servers += r
    val src = tempDir()
    mkTree(src)
    val sid = newStoreId()
    a.beginTransferOut(sid, UUID.randomUUID(), src, "127.0.0.1", r.port, HLCTimestamp.now)
    eventually { a.isTransferringOut(sid) should be(false) }
    Thread.sleep(500)
    r.headers should be(empty)

  test("archiver exiting non-zero sends no trailer"):
    val a = newManager()
    val b = newManager()
    val src = tempDir()
    mkTree(src)
    // `jar --create` exits 1 on a symlink whose target does not exist
    os.symlink(src / "dangling", src / "no-such-target")
    val sid = newStoreId()
    val u = UUID.randomUUID()
    val dest = tempDir()
    val f = b.beginTransferIn(sid, u, dest, inlineLane(dest))
    a.beginTransferOut(sid, u, src, "127.0.0.1", b.boundPort, HLCTimestamp.now)
    await(f).isFailure should be(true)
    os.exists(dest / sid.directoryName) should be(false)
    eventually { a.isTransferringOut(sid) should be(false) }

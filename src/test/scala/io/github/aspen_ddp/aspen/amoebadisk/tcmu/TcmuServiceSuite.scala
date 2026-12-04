package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.amoebadisk.{AmoebaDiskError, DiskAccess, DiskGeometry, DiskSettings, LockState,
  LockableBlockDevice, WriteCache}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.FakeKernel.read10
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.ring.RingLayout.MbVersion
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.ScsiStatus
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.sys.{Linux, SysError}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scribe.Level

import java.lang.foreign.ValueLayout.JAVA_SHORT
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.locks.LockSupport
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

class TcmuServiceSuite extends AnyFunSuite with Matchers with TestCdbs:

  private given ExecutionContext = ExecutionContext.global

  private val Bs = 4096
  private val Mi = 1024L * 1024

  /** A log sink that records every line, from any thread, and then calls `onLine` with it */
  private final class Sink extends ((Level, String) => Unit):
    private val lines = ConcurrentLinkedQueue[(Level, String)]()
    @volatile var onLine: String => Unit = _ => ()
    def apply(level: Level, message: String): Unit =
      lines.add((level, message))
      onLine(message)
    /** Lines at warn or above */
    def warnings: List[String] = lines.asScala.toList.filter(_._1.value >= Level.Warn.value).map(_._2)
    def at(level: Level): List[String] = lines.asScala.toList.filter(_._1 == level).map(_._2)

  private final class Fixture(val kernel: FakeTcmuKernel, val service: TcmuService,
                              val disks: TrieMap[String, FakeBlockDevice], val log: Sink):
    def disk(name: String, auto: Boolean = true,
             geo: DiskGeometry = DiskGeometry(8 * Mi, Bs, 16384),
             diskId: UUID = UUID.randomUUID()): FakeBlockDevice =
      val d = FakeBlockDevice(geo, auto, diskId)
      disks(name) = d
      d

  private def withService(config: TcmuServiceConfig = TcmuServiceConfig())(f: Fixture => Unit): Unit =
    val kernel = FakeTcmuKernel()
    val disks = TrieMap[String, FakeBlockDevice]()
    val open: String => Future[LockableBlockDevice] = name =>
      disks.get(name) match
        case Some(d) => Future.successful(d)
        case None => Future.failed(AmoebaDiskError.DiskNotFound(name))
    val log = Sink()
    val service = TcmuService(kernel, open, config, log)
    try f(Fixture(kernel, service, disks, log))
    finally
      for d <- disks.values do d.auto = true
      for minor <- service.devices.keys do Try(Await.result(service.removed(minor), 5.seconds))
      kernel.cleanup()

  private def await[T](f: Future[T]): T = Await.result(f, 5.seconds)

  private def status(f: Future[Unit]): Int =
    Await.result(f.map(_ => 0).recover { case TcmuService.LifecycleError(errno, _) => -errno }, 5.seconds)

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while !cond do
      if System.nanoTime() > deadline then fail(s"timed out waiting for $what")
      LockSupport.parkNanos(200_000)

  private def completion(k: FakeKernel): FakeCompletion =
    var got = List.empty[FakeCompletion]
    eventually("a completion"):
      got = got ++ k.completions()
      got.nonEmpty
    got.size should be (1)
    got.head

  private def readCapacity(k: FakeKernel): Long =
    val cdb = new Array[Byte](10)
    cdb(0) = 0x25
    k.submit(cdb, readLen = 8)
    val c = completion(k)
    c.status should be (ScsiStatus.Good)
    val b = java.nio.ByteBuffer.wrap(c.data)
    val lastLba = Integer.toUnsignedLong(b.getInt(0))
    val blockLen = b.getInt(4)
    (lastLba + 1) * blockLen

  private def readServed(fx: Fixture, minor: Int, dev: FakeBlockDevice): Unit =
    val k = fx.kernel.kernel(minor)
    k.submit(read10(1, 1), readLen = Bs)
    completion(k).status should be (ScsiStatus.Good)
    dev.names should contain ("read")

  test("added opens, acquires and serves"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      fx.service.devices should be (Map(3 -> "vd1"))
      readServed(fx, 3, dev)
      dev.names.take(2) should be (List("acquire", "read"))
      fx.kernel.events should not contain ("reset_ring 1")

  test("added with reopen resets the ring before serving"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      // A command left on the ring by a previous run: the reset makes the kernel forget it
      k.submit(read10(5, 1), readLen = Bs)
      status(fx.service.added(3, reopen = true)) should be (0)
      fx.kernel.events should be (List("block_dev 1", "reset_ring 1", "block_dev 0", "openRing 3"))
      readServed(fx, 3, dev)
      dev.logged.filter(_._1 == "read") should be (List(("read", List(Bs.toLong, Bs))))

  test("a failing ring reset on reopen is logged and the device still serves"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      os.remove(fx.kernel.core / "user_1" / "dev1" / "action" / "reset_ring")
      status(fx.service.added(3, reopen = true)) should be (0)
      fx.log.warnings.exists(l => l.contains("Could not reset ring") && l.contains("dev1")) should be (true)
      readServed(fx, 3, dev)

  test("unknown disk is -ENOENT and nothing is left open"):
    withService(): fx =>
      fx.kernel.addDevice(3, "dev1", "aspen/nope", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.ENOENT)
      fx.service.devices should be (empty)
      fx.kernel.wasOpened(3) should be (false)

  test("a non-aspen subtype is -ENODEV"):
    withService(): fx =>
      fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "file/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.ENODEV)

  test("kernel size larger than the Aspen size grows the disk before serving"):
    withService(): fx =>
      val dev = fx.disk("vdgrow")
      fx.kernel.addDevice(3, "dev1", "aspen/vdgrow", 16 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      fx.log.warnings.exists(l => l.contains(s"growing Aspen disk vdgrow from ${8 * Mi} to ${16 * Mi} to match " +
        "the targetcli size")) should be (true)
      readServed(fx, 3, dev)
      dev.logged.take(3) should be (List(("acquire", List(0)), ("grow", List(16 * Mi)), ("read", List(Bs.toLong, Bs))))
      readCapacity(fx.kernel.kernel(3)) should be (16 * Mi)

  test("serving starts only after the grow on add commits"):
    withService(): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 16 * Mi)
      val f = fx.service.added(3, reopen = false)
      await(dev.call(0)).succeed()
      val grow = await(dev.call(1))
      grow.name should be ("grow")
      fx.kernel.wasOpened(3) should be (false)
      f.isCompleted should be (false)
      grow.succeed()
      status(f) should be (0)
      fx.kernel.wasOpened(3) should be (true)

  test("a failed grow on add is -EIO and the device is closed"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      dev.failures = Map("grow" -> AmoebaDiskError.DiskFailed("injected"))
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 16 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EIO)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (false)
      fx.service.devices should be (empty)

  test("a grow on add rejected as invalid is -EINVAL"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      dev.failures = Map("grow" -> AmoebaDiskError.InvalidGeometry("injected"))
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 16 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      dev.closes should be (1)

  test("a grow on add that never completes times out and the device is closed"):
    withService(TcmuServiceConfig(acquireTimeout = 200.millis)): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 16 * Mi)
      val f = fx.service.added(3, reopen = false)
      await(dev.call(0)).succeed()
      await(dev.call(1)).name should be ("grow")
      status(f) should be (-Linux.ETIMEDOUT)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (false)
      fx.service.devices should be (empty)

  test("the grow decision on add uses the size after the acquire"):
    withService(): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 16 * Mi)
      val f = fx.service.added(3, reopen = false)
      val acquire = await(dev.call(0))
      // An amoeba-disk grow elsewhere commits while the acquire is in flight
      dev.geo = dev.geo.copy(size = 16 * Mi)
      dev.auto = true
      acquire.succeed()
      status(f) should be (0)
      dev.names should not contain ("grow")
      fx.log.warnings.filter(_.contains("growing")) should be (empty)
      readCapacity(fx.kernel.kernel(3)) should be (16 * Mi)

  test("kernel size smaller than the Aspen size serves the kernel size"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 4 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      readCapacity(fx.kernel.kernel(3)) should be (4 * Mi)
      dev.names should not contain ("grow")

  test("block size mismatch is -EINVAL"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi, blockSize = 512)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      dev.closes should be (1)
      dev.names should be (empty)

  test("a block object size that is not a multiple of the block size is -EINVAL"):
    withService(): fx =>
      val dev = fx.disk("vd1", geo = DiskGeometry(8 * Mi, Bs, 6000))
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      dev.closes should be (1)

  test("a kernel size that is not a multiple of the block size is -EINVAL"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi + 512)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      dev.closes should be (1)

  test("the old @socket cfgstring is -EINVAL"):
    withService(): fx =>
      fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1@/run/aspen.sock", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      fx.service.devices should be (empty)

  test("acquire that never completes times out"):
    withService(TcmuServiceConfig(acquireTimeout = 200.millis)): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (-Linux.ETIMEDOUT)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (false)
      fx.service.devices should be (empty)

  test("a failed openRing closes the device"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      fx.kernel.failOpenRing = Set(3)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EIO)
      dev.closes should be (1)
      fx.service.devices should be (empty)

  test("an invalid ring is -EINVAL and is unmapped"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      k.segment.set(JAVA_SHORT, MbVersion.toLong, 99.toShort)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (true)
      fx.kernel.isMapped(3) should be (false)

  test("removed stops serving and releases"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      readServed(fx, 3, dev)
      status(fx.service.removed(3)) should be (0)
      fx.service.devices should be (empty)
      dev.names.last should be ("release")
      fx.kernel.isMapped(3) should be (false)
      k.segment.scope().isAlive should be (false)

  test("removed replies 0 when release fails"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      dev.failures = Map("release" -> AmoebaDiskError.DiskFailed("injected"))
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      await(fx.service.onEvent(TcmuEvent.Removed("aspen/vd1", 3, 1))) should be (0)
      fx.kernel.isMapped(3) should be (false)

  test("a release that never completes times out: removed closes the disk and replies 0"):
    withService(TcmuServiceConfig(acquireTimeout = 200.millis)): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      val add = fx.service.added(3, reopen = false)
      await(dev.call(0)).succeed()
      status(add) should be (0)
      val remove = fx.service.onEvent(TcmuEvent.Removed("aspen/vd1", 3, 1))
      await(dev.call(1)).name should be ("release")
      await(remove) should be (0)
      dev.closes should be (1)
      fx.kernel.isMapped(3) should be (false)
      fx.service.devices should be (empty)
      fx.log.at(Level.Error).exists(l => l.contains("not released within") && l.contains("crash-only") &&
        l.contains("dev1 (uio3, disk vd1)")) should be (true)

  test("removed during added waits for the add and leaves nothing open"):
    withService(): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      val add = fx.service.added(3, reopen = false)
      val acquire = await(dev.call(0))
      acquire.name should be ("acquire")
      val remove = fx.service.removed(3)
      remove.isCompleted should be (false)
      acquire.succeed()
      status(add) should be (0)
      val release = await(dev.call(1))
      release.name should be ("release")
      release.succeed()
      status(remove) should be (0)
      fx.service.devices should be (empty)
      fx.kernel.isMapped(3) should be (false)

  test("removed during an add that fails leaves nothing open"):
    withService(TcmuServiceConfig(acquireTimeout = 200.millis)): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      val add = fx.service.added(3, reopen = false)
      await(dev.call(0))
      val remove = fx.service.removed(3)
      status(add) should be (-Linux.ETIMEDOUT)
      status(remove) should be (0)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (false)

  test("reconfig size grows then raises the unit attention"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      await(fx.service.onEvent(TcmuEvent.Reconfig("aspen/vd1", 3, 1, ReconfigChange.Size(16 * Mi)))) should be (0)
      dev.logged.last should be (("grow", List(16 * Mi)))
      k.submit(new Array[Byte](6))
      val ua = completion(k)
      ua.status should be (ScsiStatus.CheckCondition)
      (ua.sense(2) & 0x0f) should be (6)
      (ua.sense(12) & 0xff, ua.sense(13) & 0xff) should be ((0x2a, 0x09))
      readCapacity(k) should be (16 * Mi)

  test("reconfig size within the Aspen size resizes without growing"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 4 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      status(fx.service.reconfig(3, ReconfigChange.Size(8 * Mi))) should be (0)
      dev.names should not contain ("grow")
      k.submit(new Array[Byte](6))
      completion(k).status should be (ScsiStatus.CheckCondition)
      readCapacity(k) should be (8 * Mi)

  test("reconfig shrink, write cache and config are -EINVAL"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      status(fx.service.reconfig(3, ReconfigChange.Size(4 * Mi))) should be (-Linux.EINVAL)
      status(fx.service.reconfig(3, ReconfigChange.Size(8 * Mi + 512))) should be (-Linux.EINVAL)
      status(fx.service.reconfig(3, ReconfigChange.WriteCache(true))) should be (-Linux.EINVAL)
      status(fx.service.reconfig(3, ReconfigChange.Config("aspen/other"))) should be (-Linux.EINVAL)
      status(fx.service.reconfig(3, ReconfigChange.Unknown)) should be (-Linux.EINVAL)
      dev.names should not contain ("grow")
      fx.service.devices should be (Map(3 -> "vd1"))

  test("a failed reconfig grow is -EIO"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      dev.failures = Map("grow" -> AmoebaDiskError.DiskFailed("injected"))
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      status(fx.service.reconfig(3, ReconfigChange.Size(16 * Mi))) should be (-Linux.EIO)

  test("a reconfig grow that never completes times out and the device keeps its size"):
    withService(TcmuServiceConfig(acquireTimeout = 200.millis)): fx =>
      val dev = fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      dev.auto = false
      val f = fx.service.reconfig(3, ReconfigChange.Size(16 * Mi))
      await(dev.call(1)).name should be ("grow")
      status(f) should be (-Linux.ETIMEDOUT)
      dev.auto = true
      fx.service.devices should be (Map(3 -> "vd1"))
      readCapacity(k) should be (8 * Mi)

  test("reconfig for an unknown minor is -ENODEV"):
    withService(): fx =>
      status(fx.service.reconfig(9, ReconfigChange.Size(16 * Mi))) should be (-Linux.ENODEV)

  test("reconfig during added waits for the add"):
    withService(): fx =>
      val dev = fx.disk("vd1", auto = false)
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      val add = fx.service.added(3, reopen = false)
      val acquire = await(dev.call(0))
      val reconfig = fx.service.reconfig(3, ReconfigChange.Size(16 * Mi))
      reconfig.isCompleted should be (false)
      acquire.succeed()
      status(add) should be (0)
      val grow = await(dev.call(1))
      grow.name should be ("grow")
      grow.succeed()
      status(reconfig) should be (0)

  test("a second added for the same uio device replies 0 and changes nothing"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      await(fx.service.onEvent(TcmuEvent.Added("aspen/vd1", 3, 1))) should be (0)
      await(fx.service.onEvent(TcmuEvent.Added("aspen/vd1", 3, 1))) should be (0)
      fx.service.devices should be (Map(3 -> "vd1"))
      fx.kernel.events.count(_ == "openRing 3") should be (1)
      dev.names.count(_ == "acquire") should be (1)
      dev.closes should be (0)
      readServed(fx, 3, dev)

  test("a device created during the startup scan is added once: the scan's add, then its event replies 0"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      // The kernel registers uio3 before multicasting ADDED, so the scan finds it and the event is handled after
      fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      await(fx.service.startupScan())
      await(fx.service.onEvent(TcmuEvent.Added("aspen/vd1", 3, 1))) should be (0)
      fx.service.devices should be (Map(3 -> "vd1"))
      fx.kernel.events.count(_ == "openRing 3") should be (1)
      readServed(fx, 3, dev)

  test("an added for a served minor under a different uio name replaces the stale entry"):
    withService(): fx =>
      val old = fx.disk("vd1")
      val oldRing = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      // The kernel unregistered dev1 without a remove (a failed add reply) and reused the minor for dev2
      val dev = fx.disk("vd2")
      fx.kernel.addDevice(3, "dev2", "aspen/vd2", 8 * Mi)
      await(fx.service.onEvent(TcmuEvent.Added("aspen/vd2", 3, 2))) should be (0)
      fx.log.warnings.exists(l => l.contains("stale") && l.contains("dev1")) should be (true)
      fx.service.devices should be (Map(3 -> "vd2"))
      old.closes should be (1)
      old.names should not contain ("release")
      oldRing.segment.scope().isAlive should be (false)
      readServed(fx, 3, dev)

  test("an open that never completes times out and leaves nothing open"):
    val kernel = FakeTcmuKernel()
    val late = scala.concurrent.Promise[LockableBlockDevice]()
    val service = TcmuService(kernel, _ => late.future, TcmuServiceConfig(acquireTimeout = 200.millis))
    try
      kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(service.added(3, reopen = false)) should be (-Linux.ETIMEDOUT)
      service.devices should be (empty)
      kernel.wasOpened(3) should be (false)
      // A disk that opens after the timeout is closed, not leaked
      val dev = FakeBlockDevice()
      late.success(dev)
      eventually("the late disk closed")(dev.closes == 1)
      dev.names should be (empty)
    finally kernel.cleanup()

  test("startup scan adds every aspen device and survives one failure"):
    withService(): fx =>
      val dev = fx.disk("vd0")
      fx.kernel.addDevice(0, "dev0", "aspen/vd0", 8 * Mi)
      fx.kernel.addDevice(1, "dev1", "aspen/missing", 8 * Mi)
      fx.kernel.addDevice(2, "dev2", "file/x", 8 * Mi)
      await(fx.service.startupScan())
      fx.service.devices should be (Map(0 -> "vd0"))
      fx.kernel.events should contain ("reset_ring 1")
      fx.kernel.wasOpened(1) should be (false)
      fx.kernel.wasOpened(2) should be (false)
      readServed(fx, 0, dev)

  test("two hosts' devices for one disk have the same identity"):
    withService(): fx =>
      val id = UUID.randomUUID()
      fx.disk("vd1", diskId = id)
      fx.disk("vd2", diskId = id)
      fx.disk("vd3", diskId = UUID.randomUUID())
      val k1 = fx.kernel.addDevice(3, "hostA-dev", "aspen/vd1", 8 * Mi)
      val k2 = fx.kernel.addDevice(4, "hostB-dev", "aspen/vd2", 8 * Mi)
      val k3 = fx.kernel.addDevice(5, "hostC-dev", "aspen/vd3", 8 * Mi)
      for m <- 3 to 5 do status(fx.service.added(m, reopen = false)) should be (0)
      def vpd(k: FakeKernel, page: Int): List[Byte] =
        k.submit(Array[Byte](0x12, 1, page.toByte, 0, 0xff.toByte, 0), readLen = 255)
        val c = completion(k)
        c.status should be (ScsiStatus.Good)
        c.data.toList
      for page <- List(0x80, 0x83) do
        val a = vpd(k1, page)
        vpd(k2, page) should be (a)
        vpd(k3, page) should not be (a)

  test("a served device's failure reports name the device, its UIO minor and its disk"):
    withService(): fx =>
      fx.disk("vd1")
      val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      // An iovec pointing into the command ring: a malformed entry
      k.submitRaw(k.commandEntry(k.allocId(), read10(0, 1), Seq((k.cmdrOff.toLong, Bs.toLong))))
      completion(k).status should be (ScsiStatus.CheckCondition)
      val reports = fx.log.at(Level.Error).filter(_.contains("malformed-entry"))
      reports.size should be (1)
      reports.head should startWith ("dev1 (uio3, disk vd1): malformed-entry")

  // ---- ALUA ----

  /** A disk for several hosts, which this one does not own */
  private def aluaDisk(fx: Fixture, auto: Boolean = true): FakeBlockDevice =
    val dev = fx.disk("vd1", auto)
    dev.settings = DiskSettings(access = DiskAccess.Alua)
    dev.state = LockState.Unlocked
    dev

  /** Device `dev1` of the disk, uio3, in the local port group 1 and with the remote one 2 */
  private def aluaDevice(fx: Fixture, size: Long = 8 * Mi): FakeKernel =
    val k = fx.kernel.addDevice(3, "dev1", "aspen/vd1", size)
    fx.kernel.addPortGroup(3, "a", id = 1, tpgt = 1, relativeId = 1, enabled = true)
    fx.kernel.addPortGroup(3, "b", id = 2, tpgt = 2, relativeId = 2, enabled = false)
    k

  private def sense(c: FakeCompletion): (Int, Int, Int) =
    c.status should be (ScsiStatus.CheckCondition)
    (c.sense(2) & 0x0f, c.sense(12) & 0xff, c.sense(13) & 0xff)

  private def testUnitReady(k: FakeKernel): FakeCompletion =
    k.submit(TestUnitReady)
    completion(k)

  /** SET TARGET PORT GROUPS: the local group to active */
  private def submitActivate(k: FakeKernel): Unit =
    val (cdb, par) = setTargetPortGroup(1, state = 0)
    k.submit(cdb, par): Unit

  private val Standby = (2, 0x04, 0x0b)
  private val StpgFailed = (4, 0x67, 0x0a)

  test("an alua add serves in standby without acquiring"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      fx.service.devices should be (Map(3 -> "vd1"))
      sense(testUnitReady(k)) should be (Standby)
      k.submit(read10(1, 1), readLen = Bs)
      sense(completion(k)) should be (Standby)
      dev.names should be (empty)

  test("a startup scan serves an alua disk in standby without acquiring"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      await(fx.service.startupScan())
      fx.service.devices should be (Map(3 -> "vd1"))
      fx.kernel.events should contain ("reset_ring 1")
      sense(testUnitReady(k)) should be (Standby)
      dev.names should be (empty)

  test("an alua add with a larger kernel size grows the disk and does not acquire"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx, size = 16 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      dev.logged should be (List(("grow", List(16 * Mi))))
      readCapacity(k) should be (16 * Mi)
      sense(testUnitReady(k)) should be (Standby)

  test("an alua disk with a write-back cache is -EINVAL"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      dev.settings = DiskSettings(WriteCache.WriteBack, DiskAccess.Alua)
      aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (-Linux.EINVAL)
      fx.log.at(Level.Error).exists(_.contains(dev.settings.invalid.get)) should be (true)
      dev.names should be (empty)
      dev.closes should be (1)
      fx.kernel.wasOpened(3) should be (false)
      fx.service.devices should be (empty)

  test("a single disk is acquired on add and answers no ALUA command"):
    withService(): fx =>
      val dev = fx.disk("vd1")
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      dev.logged should be (List(("acquire", List(0))))
      testUnitReady(k).status should be (ScsiStatus.Good)
      k.submit(ReportTargetPortGroups, readLen = RtpgLength)
      sense(completion(k)) should be ((5, 0x20, 0x00))

  test("an STPG acquires an alua disk for the local port group, and a remove releases it"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      submitActivate(k)
      completion(k).status should be (ScsiStatus.Good)
      dev.logged should be (List(("acquire", List(1))))
      dev.state = LockState.Locked
      testUnitReady(k).status should be (ScsiStatus.Good)
      status(fx.service.removed(3)) should be (0)
      dev.names should be (List("acquire", "release"))
      dev.closes should be (0)
      fx.kernel.isMapped(3) should be (false)

  test("a remove of an alua device in standby releases the disk"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      status(fx.service.removed(3)) should be (0)
      dev.names should be (List("release"))

  test("an activation needs the size set by the last reconfig"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      // The disk this host would load is still at its old size
      status(fx.service.reconfig(3, ReconfigChange.Size(16 * Mi))) should be (0)
      sense(testUnitReady(k)) should be ((6, 0x2a, 0x09))
      submitActivate(k)
      sense(completion(k)) should be (StpgFailed)
      dev.names should be (List("grow", "acquire", "release"))
      dev.geo = dev.geo.copy(size = 16 * Mi)
      submitActivate(k)
      completion(k).status should be (ScsiStatus.Good)

  // ---- An STPG and the end of its device ----

  /** Holds every read of the port groups from when it has begun until `release` */
  private final class HeldPortGroups(fx: Fixture):
    private val begun = CountDownLatch(1)
    private val held = CountDownLatch(1)
    fx.kernel.beforePortGroups = () =>
      begun.countDown()
      held.await(10, TimeUnit.SECONDS): Unit
    def awaitRead(): Unit = begun.await(5, TimeUnit.SECONDS) should be (true)
    def release(): Unit = held.countDown()

  /** The answer of an STPG whose device is gone, which tells that it has ended */
  private def awaitDropped(fx: Fixture): Unit =
    eventually("the end of the STPG")(fx.log.warnings.exists(_.contains("completed after stop; dropped")))

  test("an STPG that is reading the port groups when its device is removed does not acquire the disk"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      val groups = HeldPortGroups(fx)
      submitActivate(k)
      groups.awaitRead()
      status(fx.service.removed(3)) should be (0)
      groups.release()
      awaitDropped(fx)
      dev.names should be (List("release"))

  test("a remove gives up a takeover in progress"):
    withService(): fx =>
      val dev = aluaDisk(fx, auto = false)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      submitActivate(k)
      await(dev.call(0)).name should be ("acquire")
      val remove = fx.service.removed(3)
      await(dev.call(1)).name should be ("release")
      // Without this the release would wait for the takeover, however long that takes
      dev.closes should be (1)
      await(dev.call(1)).succeed()
      // The service's own release, which a DiskHandle makes one with the other
      await(dev.call(2)).succeed()
      status(remove) should be (0)
      dev.names should be (List("acquire", "release", "release"))
      fx.kernel.isMapped(3) should be (false)

  test("an STPG that is reading the port groups when its stale device is dropped does not acquire the disk"):
    withService(): fx =>
      val old = aluaDisk(fx)
      val k = aluaDevice(fx)
      status(fx.service.added(3, reopen = false)) should be (0)
      val groups = HeldPortGroups(fx)
      submitActivate(k)
      groups.awaitRead()
      fx.disk("vd2")
      fx.kernel.addDevice(3, "dev2", "aspen/vd2", 8 * Mi)
      status(fx.service.added(3, reopen = false)) should be (0)
      fx.service.devices should be (Map(3 -> "vd2"))
      groups.release()
      awaitDropped(fx)
      old.names should be (empty)
      old.closes should be (1)

  test("an STPG that is reading the port groups when its device's add fails does not acquire the disk"):
    withService(): fx =>
      val dev = aluaDisk(fx)
      val k = aluaDevice(fx)
      val groups = HeldPortGroups(fx)
      // The last step of an add, with the device already serving
      fx.log.onLine = line =>
        if line.contains("tcmu: serving device") then
          submitActivate(k)
          groups.awaitRead()
          throw RuntimeException("injected")
      status(fx.service.added(3, reopen = false)) should be (-Linux.EIO)
      fx.service.devices should be (empty)
      fx.kernel.isMapped(3) should be (false)
      groups.release()
      awaitDropped(fx)
      dev.names should be (empty)
      dev.closes should be (1)

  test("LinuxTcmuKernel maps the uio device shared and the closer unmaps once"):
    val root = os.temp.dir(prefix = "linux-tcmu")
    try
      os.makeDir.all(root / "dev")
      os.write(root / "dev" / "uio7", new Array[Byte](8192))
      val kernel = LinuxTcmuKernel(Configfs(root / "core", root / "uio", root / "dev"))
      val (seg, channel, closer) = kernel.openRing(7, 8192)
      seg.byteSize() should be (8192L)
      seg.set(JAVA_SHORT, 0L, 0x1234.toShort)
      closer()
      closer()
      seg.scope().isAlive should be (false)
      val b = java.nio.ByteBuffer.wrap(os.read.bytes(root / "dev" / "uio7")).order(java.nio.ByteOrder.nativeOrder())
      b.getShort(0) should be (0x1234.toShort)
      channel.kick()
      intercept[InterruptedException](channel.await())
      intercept[SysError](kernel.openRing(8, 8192)).errno should be (Linux.ENOENT)
    finally os.remove.all(root)

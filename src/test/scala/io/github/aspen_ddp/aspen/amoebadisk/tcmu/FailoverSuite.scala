package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.amoebadisk.*
import io.github.aspen_ddp.aspen.amoebadisk.AmoebaDiskTestConfig.NoRenewals
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.FakeKernel.{read10, write10}
import org.scalatest.Assertion

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Two hosts serve one alua disk, each with a kernel, a [[TcmuService]] and a port group of its own, over one
  * in-process Aspen. The tests play the initiator: they send SCSI commands to either host's ring, and move between them
  * with SET TARGET PORT GROUPS. No lease is renewed by itself, and no takeover really waits for the lease before it.
  */
class FailoverSuite extends IntegrationTestSuite, RingCommands:

  private val BlockSize = 16384
  private val DiskSize = 64L * BlockSize
  private val Bs = 4096
  private val Minor = 3
  private val Limit = 10.seconds

  // Port group states
  private val Active = 0x0
  private val Standby = 0x2

  override def testPoolMaxSliceSize: Option[Int] = Some(BlockSize)

  private final class Host(val group: Int):
    val kernel: FakeTcmuKernel = FakeTcmuKernel()
    private val opened = ConcurrentLinkedQueue[DiskHandle]()
    /** The waits for the previous owner's lease that takeovers here asked for */
    val waits: ConcurrentLinkedQueue[FiniteDuration] = ConcurrentLinkedQueue()
    @volatile var service: TcmuService = newService()

    plugIn()

    private def newService(): TcmuService = TcmuService(kernel, open, TcmuServiceConfig(acquireTimeout = Limit))

    private def open(name: String): Future[DiskHandle] =
      DiskHandle.open(client, name, NoRenewals).map: h =>
        h.takeoverWait = d =>
          waits.add(d)
          Future.unit
        opened.add(h)
        h

    /** The device, or a new ring for it, in both hosts' port groups. Only this host's has an enabled port */
    private def plugIn(): Unit =
      kernel.addDevice(Minor, "dev1", "aspen/d", DiskSize)
      for g <- 1 to 2 do
        kernel.addPortGroup(Minor, s"host$g", id = g, tpgt = g, relativeId = g, enabled = g == group)

    /** Kills the server, which releases nothing, and starts another one */
    def restart(): Future[Unit] =
      handle.close()
      for
        _ <- service.removed(Minor)
        _ = plugIn()
        _ = service = newService()
        _ <- service.startupScan()
      yield
        ()

    def ring: FakeKernel = kernel.kernel(Minor)
    /** The handle that the service opened for the device */
    def handle: DiskHandle = opened.asScala.last
    def disk: VirtualDisk = handle.ownedDisk.get
    def handles: List[DiskHandle] = opened.asScala.toList

    def send(cdb: Array[Byte], data: Array[Byte] = Array.empty, readLen: Int = 0): Future[FakeCompletion] =
      run(ring, cdb, data, readLen)

    def activate(): Future[FakeCompletion] =
      val (cdb, par) = setTargetPortGroup(group, Active)
      send(cdb, par)

    def write(lba: Int, data: Array[Byte]): Future[FakeCompletion] = send(write10(lba, data.length / Bs), data)

    def read(lba: Int, blocks: Int): Future[FakeCompletion] = send(read10(lba, blocks), readLen = blocks * Bs)

    /** The state that this host reports for each port group */
    def states(): Future[Map[Int, Int]] =
      send(ReportTargetPortGroups, readLen = RtpgLength).map: c =>
        good(c)
        // A 4 byte header, then per group an 8 byte descriptor and its one port
        c.data.take(c.readLen.get).drop(4).grouped(12).map(d => (d(3).toInt, d(0) & 0x0f)).toMap

  @volatile private var hosts: List[Host] = Nil

  override def subFixtureTeardown(): Unit =
    // Every device was removed (stopping its ring thread) at the end of its test's Future chain
    hosts.foreach: h =>
      h.kernel.cleanup()
      h.handles.foreach(d => Try(d.close()))
    hosts = Nil

  /** Runs `body` with two hosts that serve a new disk in standby, then removes their devices, whatever its outcome */
  private def withHosts(body: (Host, Host) => Future[Assertion]): Future[Assertion] =
    val a = Host(1)
    val b = Host(2)
    hosts = List(a, b)
    val result =
      for
        pool <- client.getStoragePool(Radicle.poolId)
        _ <- DiskCatalog.create(client, "d", new PoolObjectAllocator(client, pool), DiskSize,
          settings = DiskSettings(access = DiskAccess.Alua))
        _ <- a.service.added(Minor, reopen = false)
        _ <- b.service.added(Minor, reopen = false)
        r <- body(a, b)
      yield r
    result.transformWith: r =>
      Future.sequence(hosts.map(_.service.removed(Minor))).transform(_ => r)

  private def fence(h: Host): Future[FenceState] = h.handle.fenceState(Limit)

  private def standby(c: FakeCompletion): Assertion = checkCondition(c, 2, 0x04, 0x0b)

  private def returned(c: FakeCompletion, data: Array[Byte]): Assertion =
    good(c)
    c.data.toSeq should be (data.toSeq)

  atest("failover keeps every acknowledged write"):
    val x = pattern(6 * Bs, 1)
    val more = pattern(Bs, 2)
    withHosts: (a, b) =>
      for
        activated <- a.activate()
        // Over the end of a block object, and then over some of the same bytes
        w1 <- a.write(2, x)
        w2 <- a.write(3, more)
        _ = a.handle.close()
        moved <- b.activate()
        r <- b.read(2, 6)
      yield
        List(activated, w1, w2, moved).foreach(good)
        returned(r, x.patch(Bs, more, Bs))
        // The first owner of a new disk does not wait for anybody
        (a.waits.size, b.waits.size) should be ((0, 1))

  atest("a live old owner is cut off"):
    val x = pattern(Bs, 3)
    val y = pattern(Bs, 4)
    withHosts: (a, b) =>
      for
        activated <- a.activate()
        w <- a.write(1, x)
        cached <- a.read(1, 1)
        moved <- b.activate()
        overwritten <- b.write(1, y)
        _ <- within(Limit, "A's renewal")(a.disk.renewLease())
        refused <- a.read(1, 1)
        fromA <- a.states()
        fromB <- b.states()
        back <- a.activate()
        r <- a.read(1, 1)
      yield
        List(activated, w, moved, overwritten, back).foreach(good)
        returned(cached, x)
        standby(refused)
        fromA should be (Map(1 -> Standby, 2 -> Active))
        fromB should be (Map(1 -> Standby, 2 -> Active))
        returned(r, y)

  atest("probes on the standby path move nothing"):
    val x = pattern(Bs, 5)
    val y = pattern(Bs, 6)
    withHosts: (a, b) =>
      for
        activated <- a.activate()
        w <- a.write(0, x)
        before <- fence(a)
        read <- b.read(0, 1)
        ready <- b.send(TestUnitReady)
        inquiry <- b.send(Array[Byte](0x12, 0, 0, 0, 96, 0), readLen = 96)
        capacity <- readCapacity(b.ring)
        states <- b.states()
        after <- fence(a)
        w2 <- a.write(0, y)
        _ <- within(Limit, "A's renewal")(a.disk.renewLease())
        r <- a.read(0, 1)
      yield
        List(activated, w, inquiry, w2).foreach(good)
        standby(read)
        standby(ready)
        // TPGS: explicit only
        (inquiry.data(5) & 0x30) should be (0x20)
        capacity should be (DiskSize)
        states should be (Map(1 -> Active, 2 -> Standby))
        after should be (before)
        returned(r, y)

  atest("a write in flight at the old owner is never acknowledged after the takeover"):
    val old = pattern(Bs, 7)
    val lost = pattern(Bs, 8)
    val committing = Promise[Unit]()
    val gate = Promise[Unit]()
    withHosts: (a, b) =>
      for
        activated <- a.activate()
        w <- a.write(1, old)
        _ = a.disk.commitGate = () =>
          committing.trySuccess(())
          gate.future
        tail = a.ring.mailboxTail
        held = a.write(1, lost)
        _ <- within(Limit, "the start of A's commit")(committing.future)
        moved <- b.activate()
        unanswered = a.ring.mailboxTail == tail
        _ = gate.success(())
        refused <- held
        r <- b.read(1, 1)
      yield
        List(activated, w, moved).foreach(good)
        unanswered should be (true)
        standby(refused)
        returned(r, old)

  atest("a restarted server is in standby until it is activated again"):
    val x = pattern(Bs, 9)
    withHosts: (a, b) =>
      for
        activated <- a.activate()
        w <- a.write(1, x)
        before <- fence(a)
        _ <- within(Limit, "A's restart")(a.restart())
        ready <- a.send(TestUnitReady)
        refused <- a.read(1, 1)
        fromA <- a.states()
        fromB <- b.states()
        after <- fence(b)
        again <- a.activate()
        r <- a.read(1, 1)
      yield
        List(activated, w, again).foreach(good)
        standby(ready)
        standby(refused)
        fromA should be (Map(1 -> Standby, 2 -> Standby))
        // B cannot tell a restarted owner from one that serves
        fromB should be (Map(1 -> Active, 2 -> Standby))
        after should be (before)
        a.waits.size should be (1)
        returned(r, x)

  atest("a host whose activation timed out does not disturb the one activated instead"):
    val x = pattern(Bs, 10)
    val y = pattern(Bs, 11)
    val reached = Promise[Unit]()
    val gate = Promise[Unit]()
    val timeout = Promise[Unit]()
    withHosts: (a, b) =>
      val alua = a.service.alua(Minor).get
      val after = alua.after
      alua.after = _ => timeout.future
      a.handle.takeoverGate = () =>
        reached.trySuccess(())
        gate.future
      val first = a.activate()
      for
        _ <- within(Limit, "A's read of the fence")(reached.future)
        _ = timeout.success(())
        failed <- first
        moved <- b.activate()
        w <- b.write(1, x)
        taken <- fence(b)
        _ = gate.success(())
        // Joins the release that the timeout began, which ends after the takeover
        _ <- within(Limit, "the end of A's takeover")(a.handle.release())
        ready <- a.send(TestUnitReady)
        fromA <- a.states()
        _ <- within(Limit, "B's renewal")(b.disk.renewLease())
        w2 <- b.write(1, y)
        left <- fence(b)
        _ = alua.after = after
        back <- a.activate()
        r <- a.read(1, 1)
      yield
        checkCondition(failed, 4, 0x67, 0x0a)
        List(moved, w, w2, back).foreach(good)
        standby(ready)
        fromA should be (Map(1 -> Standby, 2 -> Active))
        left should be (taken)
        returned(r, y)

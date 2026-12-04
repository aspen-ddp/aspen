package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.amoebadisk.{AmoebaDiskError, FenceState, LockState}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.{Alua, ScsiResult, ScsiStatus, Sense}
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}

class AluaSuite extends BoundedTests with Matchers:

  private val local = PortGroup("a", 1, false, 15, List(TargetPort(1, 5, true)))
  private val remote = PortGroup("b", 2, false, 15, List(TargetPort(2, 5, false)))

  private final class Fixture(takeoverTimeout: FiniteDuration = 25.seconds,
                              context: ExecutionContext = executionContext):
    val dev = new FakeBlockDevice()
    dev.state = LockState.Unlocked
    val failures = FailureLog("vd1", log = (_, _) => ())
    @volatile var groups: () => PortGroups = () => PortGroups(List(local, remote))
    @volatile var requiredSize = dev.geo.size
    val alua = new Alua(dev, () => groups(), () => requiredSize, failures, takeoverTimeout)(using context)

    def rtpg(allocation: Long = 1024, extended: Boolean = false): Future[(ScsiResult, Array[Byte])] =
      alua.report(cdb(0xA3, if extended then 0x2A else 0x0A, allocation))

    /** The states of the first and the second group, if the first has one port */
    def states(): Future[(Int, Int)] = rtpg().map: (r, d) =>
      r.status should be (ScsiStatus.Good)
      (d(4).toInt, d(16).toInt)

    def stpg(descriptors: (Int, Int)*): Future[ScsiResult] =
      val list = new Array[Byte](4) ++ descriptors.flatMap((id, state) => List(state, 0, id >> 8, id).map(_.toByte))
      stpg(list, list.length)

    def stpg(list: Array[Byte], length: Long): Future[ScsiResult] =
      alua.set(cdb(0xA4, 0x0A, length), list).map: (r, d) =>
        d shouldBe empty
        r

  /** The STPG timeouts of a fixture, in the order the STPGs began to wait, ended by the test. Once the n-th exists, the
    * n-th STPG waits for a takeover
    */
  private final class Timeouts(f: Fixture):
    private val made = ListBuffer[Promise[Unit]]()
    private val waiters = ListBuffer[(Int, Promise[Promise[Unit]])]()
    f.alua.after = _ => synchronized:
      val p = Promise[Unit]()
      made += p
      waiters.filter(_._1 == made.size - 1).foreach(_._2.success(p))
      p.future

    def apply(n: Int): Future[Promise[Unit]] = synchronized:
      if n < made.size then
        Future.successful(made(n))
      else
        val p = Promise[Promise[Unit]]()
        waiters += ((n, p))
        p.future

  private def cdb(op: Int, byte1: Int, length: Long): Array[Byte] =
    java.nio.ByteBuffer.allocate(12).put(0, op.toByte).put(1, byte1.toByte).putInt(6, length.toInt).array()

  private def hex(s: String): List[Byte] =
    s.split("\\s+").filter(_.nonEmpty).map(b => Integer.parseInt(b, 16).toByte).toList

  private def same(r: ScsiResult, expected: ScsiResult): Assertion =
    (r.status, r.sense.toList) should be ((expected.status, expected.sense.toList))

  private def returned(r: ScsiResult, bytes: Int): Assertion =
    (r.status, r.readLen) should be ((ScsiStatus.Good, Some(bytes)))

  private def fence(group: Int, released: Boolean = false) = FenceState(3, UUID.randomUUID(), group, released)

  // ---- Access states ----

  private val states = List(
    (LockState.Locked, None, 0x0),
    (LockState.Failed("x"), None, 0x0),
    (LockState.Acquiring, Some(Sense.Transitioning), 0xF),
    (LockState.Unlocked, Some(Sense.Fenced), 0x2),
    (LockState.Fenced, Some(Sense.Fenced), 0x2))

  states.foreach: (state, refusal, reported) =>
    boundedTest(s"$state refuses data commands with ${refusal.map(_.sense(13) & 0xff)} and reports state $reported"):
      val f = Fixture()
      f.dev.state = state
      f.alua.refusal should be (refusal)
      f.dev.calls shouldBe empty
      f.states().map(_._1 should be (reported))

  test("the new results"):
    same(Sense.Transitioning, Sense.check(2, 0x040A))
    same(Sense.StpgFailed, Sense.check(4, 0x670A))
    same(ScsiResult.Busy, ScsiResult(0x08))

  // ---- REPORT TARGET PORT GROUPS ----

  private val descriptors = "00 85 00 01 00 00 00 01 00 00 00 01  02 85 00 02 00 00 00 01 00 00 00 02"

  boundedTest("RTPG of the active host"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    f.rtpg().map: (r, d) =>
      returned(r, 28)
      d.toList should be (hex("00 00 00 18" + " " + descriptors))

  boundedTest("RTPG with the extended header"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    f.rtpg(extended = true).map: (r, d) =>
      returned(r, 32)
      d.toList should be (hex("00 00 00 1c 10 0f 00 00" + " " + descriptors))

  boundedTest("RTPG marks a preferred group, and lists every port and a group without any"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    f.groups = () => PortGroups(List(
      local.copy(preferred = true, ports = List(TargetPort(1, 5, true), TargetPort(0x102, 5, true))),
      remote.copy(id = 0x203, preferred = true, ports = Nil)))
    f.rtpg().map: (_, d) =>
      d.toList should be (hex(
        "00 00 00 18  80 85 00 01 00 00 00 02 00 00 00 01 00 00 01 02  82 85 02 03 00 00 00 00"))

  boundedTest("RTPG of a standby host takes the remote group's state from the fence"):
    val f = Fixture()
    for
      _ <- Future.unit
      _ = f.dev.fence = fence(2)
      held <- f.states()
      _ = f.dev.fence = fence(2, released = true)
      released <- f.states()
      _ = f.dev.fence = fence(1)
      restarted <- f.states()
    yield
      held should be ((2, 0))
      released should be ((2, 2))
      restarted should be ((2, 2))
      f.dev.logged should be (List.fill(3)(("fenceState", List(3.seconds))))

  boundedTest("RTPG of an owner and of an acquiring host does not read the fence"):
    val f = Fixture()
    f.dev.fence = fence(2)
    for
      _ <- Future.unit
      _ = f.dev.state = LockState.Locked
      locked <- f.states()
      _ = f.dev.state = LockState.Failed("x")
      failed <- f.states()
      _ = f.dev.state = LockState.Acquiring
      acquiring <- f.states()
    yield
      List(locked, failed, acquiring) should be (List((0, 2), (0, 2), (15, 2)))
      f.dev.calls shouldBe empty

  boundedTest("RTPG is BUSY when the fence cannot be read"):
    val f = Fixture()
    for
      _ <- Future.unit
      _ = f.dev.failures = Map("fenceState" -> new RuntimeException("x"))
      (failed, d) <- f.rtpg()
      _ = f.dev.throws = Map("fenceState" -> new RuntimeException("y"))
      (threw, _) <- f.rtpg()
    yield
      same(failed, ScsiResult.Busy)
      d shouldBe empty
      same(threw, ScsiResult.Busy)

  boundedTest("RTPG is truncated to the allocation length, and keeps the full length in its header"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    val full = hex("00 00 00 18" + " " + descriptors)
    Future.sequence(List(0L, 4L, 8L, 10L, 28L, 0xFFFFFFFFL).map(n => f.rtpg(n).map((n, _)))).map: all =>
      all.foreach: (n, answer) =>
        val expected = full.take(math.min(n, 28L).toInt)
        returned(answer._1, expected.length)
        answer._2.toList should be (expected)
      succeed

  boundedTest("without exactly one local group, RTPG and STPG are INVALID COMMAND OPERATION CODE"):
    val f = Fixture()
    for
      _ <- Future.unit
      _ = f.groups = () => PortGroups(List(remote))
      (none, _) <- f.rtpg()
      counts = f.failures.counts
      set <- f.stpg(2 -> 2)
      _ = f.groups = () => PortGroups(List(local, remote.copy(ports = local.ports)))
      (two, _) <- f.rtpg()
    yield
      List(none, set, two).foreach(same(_, Sense.InvalidOpcode))
      counts.values.toList should be (List(1L))
      f.dev.calls shouldBe empty

  boundedTest("a configfs failure is BUSY and reported, and configfs is read on a virtual thread"):
    val f = Fixture()
    @volatile var threads = List.empty[Boolean]
    f.groups = () =>
      threads ::= Thread.currentThread.isVirtual
      throw new java.io.IOException("gone")
    for
      (report, _) <- f.rtpg()
      set <- f.stpg(1 -> 0)
      designators <- f.alua.designators()
    yield
      same(report, ScsiResult.Busy)
      same(set, ScsiResult.Busy)
      designators should be (None)
      threads should be (List(true, true, true))
      f.failures.counts.values.sum should be (3L)
      f.dev.calls shouldBe empty

  // ---- SET TARGET PORT GROUPS ----

  boundedTest("STPG to active is GOOD only once the disk is acquired"):
    val f = Fixture()
    f.dev.auto = false
    val answer = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      _ = answer.isCompleted should be (false)
      _ = f.dev.state = LockState.Locked
      _ = acquire.succeed()
      r <- answer
      again <- f.stpg(1 -> 0)
    yield
      same(r, ScsiResult.Good)
      same(again, ScsiResult.Good)
      f.dev.logged should be (List(("acquire", List(1))))

  boundedTest("STPG to active acquires a failed disk again"):
    val f = Fixture()
    f.dev.state = LockState.Failed("x")
    f.stpg(1 -> 0).map: r =>
      same(r, ScsiResult.Good)
      f.dev.names should be (List("acquire"))

  boundedTest("STPG to standby is GOOD once the disk is released, even if the release reports a failure"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    f.dev.auto = false
    val answer = f.stpg(1 -> 2)
    for
      release <- f.dev.call(0)
      _ = answer.isCompleted should be (false)
      _ = f.alua.refusal should be (Some(Sense.Fenced))
      _ = release.succeed()
      r <- answer
      second = f.stpg(1 -> 2)
      release2 <- f.dev.call(1)
      _ = release2.fail(AmoebaDiskError.Fenced)
      r2 <- second
    yield
      same(r, ScsiResult.Good)
      same(r2, ScsiResult.Good)
      f.dev.names should be (List("release", "release"))
      // A crash-only close would not mark the fence
      f.dev.closes should be (0)

  boundedTest("a release that does not end in time is answered, and goes on"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.state = LockState.Locked
    f.dev.auto = false
    val answer = f.stpg(1 -> 2)
    for
      timeout <- timeouts(0)
      _ = timeout.success(())
      r <- answer
    yield
      same(r, Sense.StpgFailed)
      f.alua.refusal should be (Some(Sense.Fenced))

  boundedTest("a remote group to standby is accepted and ignored"):
    val f = Fixture()
    for
      alone <- f.stpg(2 -> 2)
      _ = f.dev.calls shouldBe empty
      both <- f.stpg(1 -> 0, 2 -> 2)
    yield
      same(alone, ScsiResult.Good)
      same(both, ScsiResult.Good)
      f.dev.logged should be (List(("acquire", List(1))))

  List(
    "a remote group to active" -> List(2 -> 0),
    "an unknown group" -> List(7 -> 2),
    "an unsupported state" -> List(1 -> 1),
    "an unsupported state of a remote group" -> List(2 -> 3),
    "the local group with two states" -> List(1 -> 0, 1 -> 2)).foreach: (what, bad) =>
    boundedTest(s"STPG with $what is INVALID FIELD IN PARAMETER LIST and does nothing"):
      val f = Fixture()
      for
        r1 <- f.stpg(bad*)
        r2 <- f.stpg((1 -> 0) :: bad*)
        r3 <- f.stpg((1 -> 2) :: bad*)
      yield
        // Two states of the local group stay two whatever comes first; the others are bad in any list
        List(r1, r2, r3).foreach(same(_, Sense.InvalidFieldInParamList))
        f.dev.calls shouldBe empty

  boundedTest("the local group twice with the same state is accepted"):
    val f = Fixture()
    f.stpg(1 -> 0, 1 -> 0).map: r =>
      same(r, ScsiResult.Good)
      f.dev.names should be (List("acquire"))

  boundedTest("STPG parameter list lengths"):
    val f = Fixture()
    val list = Array[Byte](0, 0, 0, 0, 0, 0, 0, 1)
    for
      zero <- f.stpg(list, 0)
      header <- f.stpg(list, 4)
      bad <- Future.sequence(List(1L, 3L, 5L, 7L, 12L, 0x80000000L, 0xFFFFFFFCL).map(f.stpg(list, _)))
      _ = f.dev.calls shouldBe empty
      // Data beyond the list is not part of it
      exact <- f.stpg(list ++ Array[Byte](0, 0, 0, 9), 8)
    yield
      List(zero, header, exact).foreach(same(_, ScsiResult.Good))
      bad.foreach(same(_, Sense.ParamListLength))
      f.dev.names should be (List("acquire"))

  boundedTest("a failed takeover is SET TARGET PORT GROUPS COMMAND FAILED"):
    val f = Fixture()
    for
      _ <- Future.unit
      _ = f.dev.failures = Map("acquire" -> AmoebaDiskError.Fenced)
      failed <- f.stpg(1 -> 0)
      _ = f.dev.throws = Map("acquire" -> new RuntimeException("x"))
      threw <- f.stpg(1 -> 0)
      _ = f.dev.failures = Map.empty
      _ = f.dev.throws = Map.empty
      retried <- f.stpg(1 -> 0)
    yield
      same(failed, Sense.StpgFailed)
      same(threw, Sense.StpgFailed)
      same(retried, ScsiResult.Good)
      f.dev.names should be (List("acquire", "acquire"))

  boundedTest("a disk smaller than the kernel's size is released again"):
    val f = Fixture()
    f.requiredSize = f.dev.geo.size + 4096
    f.stpg(1 -> 0).map: r =>
      same(r, Sense.StpgFailed)
      f.dev.names should be (List("acquire", "release"))
      f.dev.closes should be (0)
      f.failures.counts.values.sum should be (1L)

  // ---- Timeouts ----

  boundedTest("a takeover that times out is released"):
    val f = Fixture(takeoverTimeout = 10.millis)
    f.dev.auto = false
    for
      r <- f.stpg(1 -> 0)
      release <- f.dev.call(1)
    yield
      same(r, Sense.StpgFailed)
      f.dev.names should be (List("acquire", "release"))
      // Cancels the takeover
      f.dev.closes should be (1)

  boundedTest("a takeover is cancelled and released before its STPG is told that it failed"):
    // What follows from a completed future happens at once, as another thread could have it
    val f = Fixture(context = ExecutionContext.parasitic)
    val timeout = Promise[Unit]()
    f.alua.after = _ => timeout.future
    f.dev.auto = false
    val answer = f.alua.set(cdb(0xA4, 0x0A, 8), Array[Byte](0, 0, 0, 0, 0, 0, 0, 1))
    val answeredAtRelease = f.dev.call(1).map(_ => answer.isCompleted)(using ExecutionContext.parasitic)
    for
      _ <- f.dev.call(0)
      _ = timeout.success(())
      (r, _) <- answer
      early <- answeredAtRelease
    yield
      same(r, Sense.StpgFailed)
      early should be (false)
      f.dev.names should be (List("acquire", "release"))
      f.dev.closes should be (1)

  boundedTest("an STPG after a timed-out one makes its own acquire call"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.auto = false
    val first = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      t <- timeouts(0)
      _ = t.success(())
      r1 <- first
      release <- f.dev.call(1)
      second = f.stpg(1 -> 0)
      _ <- timeouts(1)
      // The late takeover completes, and the disk looks owned until the release has closed it
      _ = f.dev.state = LockState.Locked
      _ = acquire.succeed()
      refusal = f.alua.refusal
      third = f.stpg(1 -> 0)
      _ <- timeouts(2)
      _ = (second.isCompleted, third.isCompleted, f.dev.names) should be ((false, false, List("acquire", "release")))
      _ = f.dev.state = LockState.Unlocked
      _ = release.succeed()
      acquire2 <- f.dev.call(2)
      _ = f.dev.state = LockState.Locked
      _ = acquire2.succeed()
      r2 <- second
      r3 <- third
    yield
      same(r1, Sense.StpgFailed)
      refusal should be (Some(Sense.Fenced))
      same(r2, ScsiResult.Good)
      same(r3, ScsiResult.Good)
      f.alua.refusal should be (None)
      f.dev.names should be (List("acquire", "release", "acquire"))

  boundedTest("an STPG that arrives after the late takeover and before its release has ended is not told GOOD"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.auto = false
    val first = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      t <- timeouts(0)
      _ = t.success(())
      _ <- first
      release <- f.dev.call(1)
      _ = f.dev.state = LockState.Locked
      _ = acquire.succeed()
      second = f.stpg(1 -> 0)
      _ <- timeouts(1)
      _ = (second.isCompleted, f.dev.names) should be ((false, List("acquire", "release")))
      _ = f.dev.state = LockState.Unlocked
      _ = release.succeed()
      acquire2 <- f.dev.call(2)
      _ = acquire2.succeed()
      r2 <- second
    yield
      same(r2, ScsiResult.Good)
      f.dev.names should be (List("acquire", "release", "acquire"))

  boundedTest("a timeout does not release a takeover that another STPG still waits for"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.auto = false
    val first = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      t1 <- timeouts(0)
      second = f.stpg(1 -> 0)
      t2 <- timeouts(1)
      _ = t1.success(())
      r1 <- first
      _ = f.dev.state = LockState.Locked
      _ = acquire.succeed()
      r2 <- second
      // Too late to matter
      _ = t2.success(())
      r3 <- f.stpg(1 -> 0)
    yield
      same(r1, Sense.StpgFailed)
      same(r2, ScsiResult.Good)
      same(r3, ScsiResult.Good)
      f.dev.names should be (List("acquire"))

  boundedTest("the last STPG to time out releases the takeover they shared"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.auto = false
    val first = f.stpg(1 -> 0)
    for
      t1 <- timeouts(0)
      second = f.stpg(1 -> 0)
      t2 <- timeouts(1)
      _ = t1.success(())
      r1 <- first
      _ = f.dev.names should be (List("acquire"))
      _ = t2.success(())
      r2 <- second
      _ <- f.dev.call(1)
    yield
      List(r1, r2).foreach(same(_, Sense.StpgFailed))
      f.dev.names should be (List("acquire", "release"))

  boundedTest("an STPG that times out while it waits for a release never acquires"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.auto = false
    val first = f.stpg(1 -> 0)
    for
      t1 <- timeouts(0)
      _ = t1.success(())
      _ <- first
      release <- f.dev.call(1)
      second = f.stpg(1 -> 0)
      t2 <- timeouts(1)
      _ = t2.success(())
      r2 <- second
      _ = release.succeed()
      // Only this one's takeover follows the release
      third = f.stpg(1 -> 0)
      acquire <- f.dev.call(2)
      _ = acquire.succeed()
      r3 <- third
    yield
      same(r2, Sense.StpgFailed)
      same(r3, ScsiResult.Good)
      f.dev.names should be (List("acquire", "release", "acquire"))
      // Only the first takeover was there to cancel
      f.dev.closes should be (1)

  boundedTest("an STPG to standby fails the STPG whose takeover it ends"):
    val f = Fixture()
    f.dev.auto = false
    val active = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      standby = f.stpg(1 -> 2)
      release <- f.dev.call(1)
      r1 <- active
      _ = acquire.succeed()
      _ = release.succeed()
      r2 <- standby
    yield
      same(r1, Sense.StpgFailed)
      same(r2, ScsiResult.Good)
      f.dev.names should be (List("acquire", "release"))
      f.dev.closes should be (1)

  // ---- Close ----

  boundedTest("an STPG after close fails and takes nothing"):
    val f = Fixture()
    f.alua.close()
    for
      unlocked <- f.stpg(1 -> 0)
      _ = f.dev.state = LockState.Locked
      locked <- f.stpg(1 -> 0)
    yield
      same(unlocked, Sense.StpgFailed)
      same(locked, Sense.StpgFailed)
      f.dev.calls shouldBe empty

  boundedTest("an STPG that is reading the port groups at close fails and takes nothing"):
    val f = Fixture()
    val reading = Promise[Unit]()
    val closed = new CountDownLatch(1)
    f.groups = () =>
      reading.success(())
      closed.await(10, TimeUnit.SECONDS)
      PortGroups(List(local, remote))
    val answer = f.stpg(1 -> 0)
    for
      _ <- reading.future
      _ = f.alua.close()
      _ = closed.countDown()
      r <- answer
    yield
      same(r, Sense.StpgFailed)
      f.dev.calls shouldBe empty

  boundedTest("close gives up a takeover in progress"):
    val f = Fixture()
    f.dev.auto = false
    val answer = f.stpg(1 -> 0)
    for
      acquire <- f.dev.call(0)
      _ = f.alua.close()
      r <- answer
      closes = f.dev.closes
      // Too late to matter
      _ = acquire.succeed()
      release <- f.dev.call(1)
      _ = release.succeed()
      later <- f.stpg(1 -> 0)
    yield
      same(r, Sense.StpgFailed)
      closes should be (1)
      same(later, Sense.StpgFailed)
      f.dev.names should be (List("acquire", "release"))

  boundedTest("an STPG that waits for a release at close never acquires"):
    val f = Fixture()
    val timeouts = Timeouts(f)
    f.dev.state = LockState.Locked
    f.dev.auto = false
    val standby = f.stpg(1 -> 2)
    for
      release <- f.dev.call(0)
      queued = f.stpg(1 -> 0)
      _ <- timeouts(1)
      _ = f.alua.close()
      r <- queued
      _ = release.succeed()
      // The end of the release would have started the takeover
      released <- standby
    yield
      same(r, Sense.StpgFailed)
      same(released, ScsiResult.Good)
      f.dev.names should be (List("release"))

  boundedTest("close leaves an owned disk to the caller"):
    val f = Fixture()
    f.dev.state = LockState.Locked
    f.alua.close()
    f.dev.calls shouldBe empty
    f.dev.closes should be (0)

  // ---- VPD 0x83 ----

  boundedTest("designators name the local port and its group"):
    val f = Fixture()
    for
      both <- f.alua.designators()
      _ = f.groups = () => PortGroups(List(local.copy(id = 0x102, ports = List(TargetPort(0x304, 6, true)))))
      wide <- f.alua.designators()
      _ = f.groups = () => PortGroups(List(remote))
      none <- f.alua.designators()
    yield
      both.map(_.toList) should be (Some(hex("51 94 00 04 00 00 00 01  51 95 00 04 00 00 00 01")))
      wide.map(_.toList) should be (Some(hex("61 94 00 04 00 00 03 04  61 95 00 04 00 00 01 02")))
      none.map(_.toList) should be (Some(Nil))
      f.dev.calls shouldBe empty
      // Normal while the target is being set up
      f.failures.counts shouldBe empty

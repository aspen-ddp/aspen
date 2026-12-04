package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.amoebadisk.tcmu.FakeKernel.read10
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.ring.Ring
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.ring.RingLayout.*
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.{ScsiCommands, ScsiHandler, ScsiResult, ScsiStatus}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.sys.Libc
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scribe.Level

import java.lang.foreign.Arena
import java.lang.foreign.ValueLayout.{JAVA_BYTE, JAVA_SHORT}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.concurrent.locks.LockSupport
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

class TcmuDeviceSuite extends AnyFunSuite with Matchers:

  private val Bs = 4096
  private val settings = DeviceSettings(8L * 1024 * 1024, Bs, 1024, 16384, "vd1", "wwn", writeBack = true)

  /** A log sink that records every line. */
  private final class Sink extends ((Level, String) => Unit):
    private val lines = ConcurrentLinkedQueue[(Level, String)]()
    def apply(level: Level, message: String): Unit = lines.add((level, message)): Unit
    def at(level: Level): List[String] = lines.asScala.toList.filter(_._1 == level).map(_._2)

  /** Runs callbacks inline and records anything that escapes them. */
  private final class RecordingContext extends ExecutionContext:
    val escaped = ConcurrentLinkedQueue[Throwable]()
    def execute(r: Runnable): Unit =
      try r.run()
      catch case e: Throwable => escaped.add(e): Unit
    def reportFailure(t: Throwable): Unit = escaped.add(t): Unit

  private final class Control(kernel: FakeKernel) extends RingControl:
    /** Counted once the reset has been applied, so a test that sees it may submit without racing the reset */
    val resets = AtomicInteger()
    @volatile var onReset: () => Unit = () => kernel.resetRing()
    def resetRing(): Unit =
      onReset()
      resets.incrementAndGet(): Unit

  private final class Fixture(
      val kernel: FakeKernel,
      val dev: FakeBlockDevice,
      val control: Control,
      val sink: Sink,
      val clock: AtomicLong,
      val failures: FailureLog,
      val context: RecordingContext,
      val device: TcmuDevice)

  private def withDevice(
      auto: Boolean = true,
      handler: Option[ScsiHandler] = None,
      channel: FakeKernel => KernelChannel = _.channel,
      park: Long => Unit = _ => fail("unexpected backoff"))(f: Fixture => Unit): Unit =
    val kernel = FakeKernel()
    val dev = FakeBlockDevice(auto = auto)
    val control = Control(kernel)
    val sink = Sink()
    val clock = AtomicLong(0L)
    val failures = FailureLog("vd1", clock = () => clock.get, log = sink)
    val context = RecordingContext()
    val ring = Ring.open(kernel.segment).fold(e => fail(e), identity)
    val commands = handler.getOrElse(ScsiCommands(dev, settings)(using ExecutionContext.global))
    val device = TcmuDevice("vd1", ring, channel(kernel), control, commands, failures, context, park)
    device.start()
    try
      f(Fixture(kernel, dev, control, sink, clock, failures, context, device))
      context.escaped.asScala.toList should be (empty)
    finally
      device.stop()
      Try(kernel.close())

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while !cond do
      if System.nanoTime() > deadline then fail(s"timed out waiting for $what")
      LockSupport.parkNanos(200_000)

  private def completions(k: FakeKernel, n: Int): List[FakeCompletion] =
    var got = List.empty[FakeCompletion]
    eventually(s"$n completions"):
      got = got ++ k.completions()
      got.size >= n
    got.size should be (n)
    got

  private def senseKey(c: FakeCompletion): Int = c.sense(2) & 0x0f

  /** Waits until the device has finished `n` successful ring resets: its warn is logged after the resync returns,
    * so a command submitted after this cannot be erased by the reset.
    */
  private def resetDone(fx: Fixture, n: Int): Unit =
    eventually(s"ring reset $n")(fx.sink.at(Level.Warn).count(_.contains("ring reset; the kernel retries")) == n)

  private def expected(offset: Long, length: Int): List[Byte] =
    List.tabulate(length)(i => ((offset + i) % 251).toByte)

  /** A CMD entry whose only iovec points into the command ring, outside the data area. */
  private def badIovecEntry(k: FakeKernel): Array[Byte] =
    k.commandEntry(k.allocId(), read10(0, 1), Seq((k.cmdrOff.toLong, Bs.toLong)))

  private def stub(f: (Array[Byte], () => Array[Byte], Long) => Future[(ScsiResult, Array[Byte])]): ScsiHandler =
    new ScsiHandler:
      def handle(cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long)
          : Future[(ScsiResult, Array[Byte])] = f(cdb, dataOut, dataInCapacity)

  test("a read completes with data and a kick"):
    withDevice(): fx =>
      val id = fx.kernel.submit(read10(2, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      c.status should be (ScsiStatus.Good)
      c.readLen should be (Some(Bs))
      c.data.toList should be (expected(2L * Bs, Bs))
      eventually("a kick")(fx.kernel.channel.kicks == 1)
      fx.device.processedCount should be (1L)

  test("out-of-order device completions are all delivered once"):
    withDevice(auto = false): fx =>
      val ids = (0 until 3).map(i => fx.kernel.submit(read10(i, 1), readLen = Bs)).toList
      Await.result(fx.dev.call(2), 5.seconds)
      val calls = fx.dev.calls
      def release(i: Int): Unit =
        val off = calls(i).args.head.asInstanceOf[Long]
        calls(i).succeed(expected(off, Bs).toArray)
      release(2)
      release(0)
      release(1)
      val got = completions(fx.kernel, 3)
      got.map(_.cmdId).toSet should be (ids.toSet)
      got.map(_.cmdId).distinct.size should be (3)
      got.foreach(_.status should be (ScsiStatus.Good))
      for c <- got do
        c.data.toList should be (expected(ids.indexOf(c.cmdId).toLong * Bs, Bs))
      eventually("three kicks")(fx.kernel.channel.kicks == 3)
      fx.kernel.completions() should be (empty)
      fx.failures.counts.get("stale-completion") should be (None)

  test("malformed entry fails with HARDWARE ERROR and the device keeps serving"):
    withDevice(): fx =>
      fx.kernel.submitRaw(badIovecEntry(fx.kernel))
      val good = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(bad, ok) = completions(fx.kernel, 2): @unchecked
      bad.status should be (ScsiStatus.CheckCondition)
      senseKey(bad) should be (4)
      ok.cmdId should be (good)
      ok.status should be (ScsiStatus.Good)
      fx.failures.counts("malformed-entry") should be (1L)

  test("a malformed TMR entry is reported and never completed"):
    withDevice(): fx =>
      val len = align8(TmrCmdIds + 2)
      val buf = java.nio.ByteBuffer.allocate(len).order(java.nio.ByteOrder.nativeOrder())
      buf.putInt(EntLenOp, len | OpTmr)
      buf.putInt(TmrCmdCnt, 100)
      fx.kernel.submitRaw(buf.array())
      val good = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(ok) = completions(fx.kernel, 1): @unchecked
      ok.cmdId should be (good)
      fx.failures.counts("malformed-entry") should be (1L)
      fx.failures.counts.get("stale-completion") should be (None)

  test("a TMR is consumed without a completion"):
    withDevice(): fx =>
      fx.kernel.submitTmr(1, Seq(5))
      val good = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(ok) = completions(fx.kernel, 1): @unchecked
      ok.cmdId should be (good)
      fx.device.processedCount should be (2L)
      fx.failures.counts should be (empty)

  test("repeated failures are rate limited"):
    withDevice(): fx =>
      for _ <- 1 to 5 do fx.kernel.submitRaw(badIovecEntry(fx.kernel))
      completions(fx.kernel, 5).foreach(senseKey(_) should be (4))
      fx.failures.counts("malformed-entry") should be (5L)
      val errors = fx.sink.at(Level.Error).filter(_.contains("malformed-entry"))
      errors.size should be (1)
      errors.head should include ("cmd_head=")
      errors.head should include ("iovecs=[")
      fx.sink.at(Level.Warn).filter(_.contains("malformed-entry")) should be (empty)

      fx.clock.addAndGet(61.seconds.toNanos)
      fx.kernel.submitRaw(badIovecEntry(fx.kernel))
      completions(fx.kernel, 1)
      val warns = fx.sink.at(Level.Warn).filter(_.contains("malformed-entry"))
      warns.size should be (1)
      warns.head should include ("5 more malformed-entry since")
      warns.head should not include ("cmd_head=")
      fx.sink.at(Level.Error).count(_.contains("malformed-entry")) should be (1)
      fx.failures.counts("malformed-entry") should be (6L)

  test("ring corruption resets the ring and serving resumes"):
    withDevice(): fx =>
      fx.kernel.setCmdHead(3)
      fx.kernel.channel.signal()
      resetDone(fx, 1)
      fx.failures.counts.get("ring-corrupt") should be (Some(1L))
      val id = fx.kernel.submit(read10(1, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      c.status should be (ScsiStatus.Good)
      c.data.toList should be (expected(Bs.toLong, Bs))
      fx.control.resets.get should be (1)

  test("a completion for a command from before a ring reset is dropped with a warn"):
    withDevice(auto = false): fx =>
      fx.kernel.submit(read10(0, 1), readLen = Bs)
      val held = Await.result(fx.dev.call(0), 5.seconds)
      fx.kernel.setCmdHead(3)
      fx.kernel.channel.signal()
      resetDone(fx, 1)
      held.succeed(expected(0, Bs).toArray)
      eventually("the warn")(fx.sink.at(Level.Warn).exists(_.contains("completed after a ring reset")))
      fx.failures.counts.get("stale-completion") should be (None)
      fx.kernel.completions() should be (empty)
      val id = fx.kernel.submit(read10(1, 1), readLen = Bs)
      Await.result(fx.dev.call(1), 5.seconds).succeed(expected(Bs.toLong, Bs).toArray)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      c.status should be (ScsiStatus.Good)

  test("a failed resync is reported and retried on the next notification"):
    withDevice(): fx =>
      fx.control.onReset = () =>
        fx.kernel.resetRing()
        fx.kernel.segment.set(JAVA_SHORT, MbVersion.toLong, 1.toShort)
      fx.kernel.setCmdHead(3)
      fx.kernel.channel.signal()
      eventually("the resync failure")(fx.failures.counts.get("resync-failed").contains(1L))
      fx.control.onReset = () => fx.kernel.resetRing()
      fx.kernel.channel.signal()
      resetDone(fx, 1)
      fx.control.resets.get should be (2)
      val id = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      c.status should be (ScsiStatus.Good)
      fx.failures.counts("ring-corrupt") should be (1L)

  test("returned data larger than the iovecs is HARDWARE ERROR"):
    val h = stub((_, _, cap) => Future.successful((ScsiResult.good(cap.toInt + 1), new Array[Byte](cap.toInt + 1))))
    withDevice(handler = Some(h)): fx =>
      fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.status should be (ScsiStatus.CheckCondition)
      senseKey(c) should be (4)
      c.data.toList should be (List.fill(Bs)(0.toByte))
      fx.failures.counts("data-overflow") should be (1L)

  test("a handler that throws or fails gets HARDWARE ERROR and the device keeps serving"):
    val n = AtomicInteger()
    val h = stub: (cdb, _, cap) =>
      n.incrementAndGet() match
        case 1 => throw LinkageError("sync")
        case 2 => Future.failed(InterruptedException("async"))
        case _ => Future.successful((ScsiResult.good(cap.toInt), new Array[Byte](cap.toInt)))
    withDevice(handler = Some(h)): fx =>
      val ids = (0 until 3).map(i => fx.kernel.submit(read10(i, 1), readLen = Bs))
      val got = completions(fx.kernel, 3).map(c => c.cmdId -> c).toMap
      got(ids(0)).status should be (ScsiStatus.CheckCondition)
      senseKey(got(ids(0))) should be (4)
      got(ids(1)).status should be (ScsiStatus.CheckCondition)
      senseKey(got(ids(1))) should be (4)
      got(ids(2)).status should be (ScsiStatus.Good)
      fx.failures.counts("command-error") should be (2L)
      // The first report names the command, the ring state and the stack trace
      val List(report) = fx.sink.at(Level.Error).filter(_.contains("command-error")): @unchecked
      report should include (s"cmd_id=${ids(0)} cdb=28")
      report should include ("cmd_head=")
      report should include ("java.lang.LinkageError: sync")
      report should include ("\tat ")

  test("stop logs the count of a burst that was still being suppressed"):
    withDevice(): fx =>
      for _ <- 1 to 3 do fx.kernel.submitRaw(badIovecEntry(fx.kernel))
      completions(fx.kernel, 3)
      fx.sink.at(Level.Warn).filter(_.contains("malformed-entry")) should be (empty)
      fx.device.stop()
      fx.sink.at(Level.Warn).filter(_.contains("2 more malformed-entry since")).size should be (1)

  test("a ScsiCommands failure that is not a disk error is reported and completed with HARDWARE ERROR"):
    withDevice(): fx =>
      fx.dev.throws = Map("read" -> RuntimeException("bug"))
      val id = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      senseKey(c) should be (4)
      fx.failures.counts("command-error") should be (1L)

  test("completion after stop is dropped"):
    withDevice(auto = false): fx =>
      fx.kernel.submit(read10(0, 1), readLen = Bs)
      val held = Await.result(fx.dev.call(0), 5.seconds)
      fx.device.stop()
      fx.kernel.close()
      held.succeed(expected(0, Bs).toArray)
      eventually("the warn")(fx.sink.at(Level.Warn).exists(_.contains("after stop")))
      fx.kernel.channel.kicks should be (0)

  test("completion failure after stop reports without touching the ring"):
    val held = scala.concurrent.Promise[(ScsiResult, Array[Byte])]()
    val handled = scala.concurrent.Promise[Unit]()
    val h = stub: (_, _, _) =>
      handled.success(())
      held.future
    withDevice(handler = Some(h)): fx =>
      fx.kernel.submit(read10(0, 1), readLen = Bs)
      Await.result(handled.future, 5.seconds)
      fx.device.stop()
      fx.kernel.close()
      held.failure(RuntimeException("late"))
      eventually("the warn")(fx.sink.at(Level.Warn).exists(_.contains("after stop")))
      val errors = fx.sink.at(Level.Error)
      errors.filter(_.contains("command-error")) match
        case List(e) => e should include ("(device stopped)")
        case other => fail(s"expected one command-error, got $other")
      errors.filter(_.contains("dump failed")) should be (empty)

  test("a failing channel backs off, doubling to 1 s, and recovers"):
    val parks = ConcurrentLinkedQueue[Long]()
    val failuresLeft = AtomicInteger(13)
    def flaky(k: FakeKernel): KernelChannel = new KernelChannel:
      def await(): Unit =
        if failuresLeft.getAndDecrement() > 0 then throw IllegalStateException("EIO")
        k.channel.await()
      def kick(): Unit = k.channel.kick()
      def close(): Unit = k.channel.close()
    withDevice(channel = flaky, park = n => parks.add(n): Unit): fx =>
      val id = fx.kernel.submit(read10(0, 1), readLen = Bs)
      val List(c) = completions(fx.kernel, 1): @unchecked
      c.cmdId should be (id)
      val ms = 1.millis.toNanos
      parks.asScala.toList should be ((0 until 10).map(i => ms << i).toList ++ List.fill(3)(1.second.toNanos))
      fx.failures.counts("channel-error") should be (13L)

  test("stop wakes a blocked loop"):
    withDevice(): fx =>
      eventually("the loop to block")(fx.kernel.channel.waiter.exists(_.getState == Thread.State.WAITING))
      val start = System.nanoTime()
      Await.result(Future(fx.device.stop())(using ExecutionContext.global), 1.second)
      (System.nanoTime() - start) should be < 1.second.toNanos

  // ---- UioChannel, over a pipe standing in for the UIO fd ----

  private def withPipe(f: (UioChannel, Int, scala.concurrent.Promise[Unit]) => Unit): Unit =
    val (r, w) = Libc.pipe()
    val polling = scala.concurrent.Promise[Unit]()
    val ch = UioChannel(r, () => polling.trySuccess(()): Unit)
    try f(ch, w, polling)
    finally
      ch.close()
      Libc.close(w)

  private def writeInt(fd: Int): Unit =
    val arena = Arena.ofConfined()
    try
      val buf = arena.allocate(4)
      buf.set(JAVA_BYTE, 0, 1.toByte)
      Libc.write(fd, buf)
    finally arena.close()

  test("UioChannel await returns on a notification"):
    withPipe: (ch, w, _) =>
      writeInt(w)
      ch.await()

  test("UioChannel close wakes a blocked await, and await after close throws"):
    withPipe: (ch, _, polling) =>
      val waiting = Future {
        try
          ch.await()
          None
        catch case e: InterruptedException => Some(e)
      }(using ExecutionContext.global)
      Await.result(polling.future, 1.second)
      ch.close()
      Await.result(waiting, 1.second) shouldBe defined
      intercept[InterruptedException](ch.await())
      ch.kick()

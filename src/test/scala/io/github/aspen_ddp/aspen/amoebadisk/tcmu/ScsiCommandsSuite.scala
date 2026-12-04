package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import java.nio.ByteBuffer

import io.github.aspen_ddp.aspen.amoebadisk.{AmoebaDiskError, DiskGeometry, LockState}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.{Alua, Op, ScsiCommands, ScsiResult, ScsiStatus, Sense}
import org.scalatest.Assertion
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future

class ScsiCommandsSuite extends BoundedTests with Matchers:

  private val Mi = 1024L * 1024
  private val Bs = 4096
  private val settings = DeviceSettings(8 * Mi, Bs, 1024, 16384, "vd1", "wwn", writeBack = true)

  private def fixture(geo: DiskGeometry = DiskGeometry(8 * Mi, Bs, 16384)): (FakeBlockDevice, ScsiCommands) =
    val dev = new FakeBlockDevice(geo)
    (dev, new ScsiCommands(dev, settings))

  private def cdb(bytes: Int*): Array[Byte] = bytes.map(_.toByte).toArray

  private def be(v: Long, n: Int): Seq[Int] = (n - 1 to 0 by -1).map(i => ((v >> (8 * i)) & 0xff).toInt)

  private def read6(lba: Int, len: Int) = cdb(Op.Read6, (lba >> 16) & 0x1f, (lba >> 8) & 0xff, lba & 0xff, len, 0)
  private def read10(lba: Long, len: Int) = cdb((Seq(Op.Read10, 0) ++ be(lba, 4) ++ Seq(0) ++ be(len, 2) :+ 0)*)
  private def read16(lba: Long, len: Long) = cdb((Seq(Op.Read16, 0) ++ be(lba, 8) ++ be(len, 4) ++ Seq(0, 0))*)
  private def write10(lba: Long, len: Int) = cdb((Seq(Op.Write10, 0) ++ be(lba, 4) ++ Seq(0) ++ be(len, 2) :+ 0)*)
  private def write16(lba: Long, len: Long, fua: Boolean) =
    cdb((Seq(Op.Write16, if fua then 0x08 else 0) ++ be(lba, 8) ++ be(len, 4) ++ Seq(0, 0))*)
  private def writeVerify10(lba: Long, len: Int) =
    cdb((Seq(Op.WriteVerify10, 0) ++ be(lba, 4) ++ Seq(0) ++ be(len, 2) :+ 0)*)
  private def writeSame16(lba: Long, len: Long, unmap: Boolean) =
    cdb((Seq(Op.WriteSame16, if unmap then 0x08 else 0) ++ be(lba, 8) ++ be(len, 4) ++ Seq(0, 0))*)
  private def caw(lba: Long, n: Int) = cdb((Seq(Op.CompareAndWrite, 0) ++ be(lba, 8) ++ Seq(0, 0, 0, n, 0, 0))*)
  private def unmapCdb(paramLen: Int) = cdb((Seq(Op.Unmap, 0, 0, 0, 0, 0, 0) ++ be(paramLen, 2) :+ 0)*)
  private val syncCache10 = cdb(Op.SyncCache10, 0, 0, 0, 0, 0, 0, 0, 0, 0)
  private val testUnitReady = cdb(0, 0, 0, 0, 0, 0)
  private val readCapacity10 = cdb(Op.ReadCapacity10, 0, 0, 0, 0, 0, 0, 0, 0, 0)
  private val inquiry = cdb(Op.Inquiry, 0, 0, 0, 36, 0)

  /** UNMAP parameter list of (lba, blocks) descriptors; `bddl` overrides the descriptor data length */
  private def unmapList(descs: List[(Long, Int)], bddl: Option[Int] = None): Array[Byte] =
    val bb = ByteBuffer.allocate(8 + 16 * descs.length)
    bb.putShort(0, (6 + 16 * descs.length).toShort)
    bb.putShort(2, bddl.getOrElse(16 * descs.length).toShort)
    descs.zipWithIndex.foreach: (d, i) =>
      bb.putLong(8 + 16 * i, d._1)
      bb.putInt(16 + 16 * i, d._2)
    bb.array()

  private def run(
      cmds: ScsiCommands,
      c: Array[Byte],
      data: Array[Byte] = Array.empty,
      capacity: Long = 1 << 24): Future[(ScsiResult, Array[Byte])] =
    cmds.handle(c, () => data, capacity)

  private def senseOf(r: ScsiResult): (Int, Int) =
    (r.sense(2) & 0x0f, ((r.sense(12) & 0xff) << 8) | (r.sense(13) & 0xff))

  private def expectSense(r: ScsiResult, expected: ScsiResult): Assertion =
    r.status should be (ScsiStatus.CheckCondition)
    senseOf(r) should be (senseOf(expected))

  private def good(r: ScsiResult): Assertion = r.status should be (ScsiStatus.Good)

  private def pattern(n: Int, seed: Int): Array[Byte] = Array.tabulate(n)(i => ((i * 7 + seed) % 256).toByte)

  test("READ 10 maps to device.read"):
    val (dev, cmds) = fixture()
    run(cmds, read10(2, 3), capacity = 3 * Bs).map: (r, data) =>
      good(r)
      r.readLen should be (Some(12288))
      dev.logged should be (List(("read", List(8192L, 12288))))
      data.toList should be (dev.readData(8192L, 12288).toList)

  test("WRITE 16 with FUA passes fua = true"):
    val (dev, cmds) = fixture()
    val data = pattern(2 * Bs, 1)
    for
      (r1, _) <- run(cmds, write16(4, 2, fua = true), data)
      (r2, _) <- run(cmds, write16(4, 2, fua = false), data)
    yield
      good(r1)
      good(r2)
      dev.logged should be (List(
        ("write", List(4L * Bs, data.toList, true)),
        ("write", List(4L * Bs, data.toList, false))))

  test("zero-length READ 10 completes without a device call"):
    val (dev, cmds) = fixture()
    for
      (r1, d1) <- run(cmds, read10(5, 0), capacity = 0)
      (r2, _) <- run(cmds, write10(5, 0))
    yield
      good(r1)
      d1 should be (empty)
      good(r2)
      dev.calls should be (empty)

  test("READ 6 length 0 reads 256 blocks"):
    val (dev, cmds) = fixture()
    run(cmds, read6(1, 0), capacity = 256 * Bs).map: (r, data) =>
      good(r)
      data.length should be (256 * Bs)
      dev.logged should be (List(("read", List(Bs.toLong, 256 * Bs))))

  test("LBA plus length overflow is out of range"):
    val (dev, cmds) = fixture()
    run(cmds, read16(0xFFFFFFFFFFFFFFF0L, 32), capacity = 32 * Bs).map: (r, _) =>
      expectSense(r, Sense.LbaOutOfRange)
      dev.calls should be (empty)

  test("range checked against the kernel size, not the Aspen size"):
    val (dev, cmds) = fixture(DiskGeometry(16 * Mi, Bs, 16384))
    for
      (r1, _) <- run(cmds, read10(2048, 1), capacity = Bs)
      (r2, _) <- run(cmds, read10(2047, 1), capacity = Bs)
    yield
      expectSense(r1, Sense.LbaOutOfRange)
      good(r2)
      dev.logged should be (List(("read", List(2047L * Bs, Bs))))

  test("payload length mismatch is INVALID FIELD IN CDB"):
    val (dev, cmds) = fixture()
    for
      (r1, _) <- run(cmds, write10(0, 2), pattern(Bs, 0))
      (r2, _) <- run(cmds, read10(0, 2), capacity = Bs)
    yield
      expectSense(r1, Sense.InvalidFieldInCdb)
      expectSense(r2, Sense.InvalidFieldInCdb)
      dev.calls should be (empty)

  test("SYNCHRONIZE CACHE flushes"):
    val (dev, cmds) = fixture()
    run(cmds, syncCache10).map: (r, _) =>
      good(r)
      dev.logged should be (List(("flush", Nil)))

  test("UNMAP sends every descriptor in one call"):
    val (dev, cmds) = fixture()
    val list = unmapList(List((0L, 4), (100L, 0), (8L, 12), (2040L, 8)))
    run(cmds, unmapCdb(list.length), list).map: (r, _) =>
      good(r)
      dev.logged should be (List(("unmap", List(List((0L, 4L * Bs), (8L * Bs, 12L * Bs), (2040L * Bs, 8L * Bs))))))

  test("UNMAP with inconsistent lengths is rejected whole"):
    val (dev, cmds) = fixture()
    // The descriptor data length claims two descriptors but the list holds one
    val short = unmapList(List((0L, 4)), bddl = Some(32))
    val pastEnd = unmapList(List((0L, 4), (2047L, 2)))
    for
      (r1, _) <- run(cmds, unmapCdb(short.length), short)
      (r2, _) <- run(cmds, unmapCdb(pastEnd.length), pastEnd)
    yield
      expectSense(r1, Sense.ParamListLength)
      expectSense(r2, Sense.LbaOutOfRange)
      dev.calls should be (empty)

  /** A 1 GiB disk, whose limit is 4096 blocks (1024 block objects of 4) */
  private def limitFixture(): (FakeBlockDevice, ScsiCommands) =
    val dev = new FakeBlockDevice(DiskGeometry(1024 * Mi, Bs, 16384))
    (dev, new ScsiCommands(dev, settings.copy(size = 1024 * Mi)))

  test("UNMAP enforces the advertised block limits"):
    val (dev, cmds) = limitFixture()
    val refused = List(
      List.tabulate(5)(i => (i * 8L, 4)),
      List((0L, 4097)),
      // The limit is for the sum of the descriptors
      List((0L, 4096), (8192L, 1)),
      List.tabulate(4)(i => (i * 8192L, 1025)),
      List.fill(4)((0L, -1)))
    val atLimit = List(
      List((4L, 4096)),
      List.tabulate(4)(i => (i * 8192L, 1024)))
    def unmapAll(lists: List[List[(Long, Int)]]): Future[List[ScsiResult]] =
      Future.sequence(lists.map(unmapList(_)).map(l => run(cmds, unmapCdb(l.length), l).map(_._1)))
    for
      bad <- unmapAll(refused)
      _ = dev.calls should be (empty)
      ok <- unmapAll(atLimit)
    yield
      bad.foreach(expectSense(_, Sense.InvalidFieldInParamList))
      ok.foreach(good)
      dev.logged should be (atLimit.map(l => ("unmap", List(l.map((lba, n) => (lba * Bs, n.toLong * Bs))))))

  test("WRITE SAME enforces the advertised maximum length"):
    val (dev, cmds) = limitFixture()
    val zeros = new Array[Byte](Bs)
    for
      (unmap, _) <- run(cmds, writeSame16(0, 4100, unmap = true), zeros)
      (write, _) <- run(cmds, writeSame16(0, 4097, unmap = false), zeros)
      (huge, _) <- run(cmds, writeSame16(0, 0xffffffffL, unmap = true), zeros)
      _ = dev.calls should be (empty)
      (atLimit, _) <- run(cmds, writeSame16(4, 4096, unmap = true), zeros)
      unmapped = dev.logged
      (written, _) <- run(cmds, writeSame16(4, 4096, unmap = false), zeros)
    yield
      List(unmap, write, huge).foreach(expectSense(_, Sense.InvalidFieldInCdb))
      good(atLimit)
      unmapped should be (List(("unmap", List(List((4L * Bs, 4096L * Bs))))))
      good(written)
      dev.names.drop(1) should be (List.fill(16)("write"))

  test("WRITE SAME with UNMAP bit unmaps"):
    val (dev, cmds) = fixture()
    run(cmds, writeSame16(8, 16, unmap = true), new Array[Byte](Bs)).map: (r, _) =>
      good(r)
      dev.logged should be (List(("unmap", List(List((8L * Bs, 16L * Bs))))))

  test("WRITE SAME with UNMAP bit writes when unaligned or not zero"):
    val (dev, cmds) = fixture()
    val p = pattern(Bs, 3)
    for
      (r1, _) <- run(cmds, writeSame16(9, 2, unmap = true), new Array[Byte](Bs))
      (r2, _) <- run(cmds, writeSame16(8, 4, unmap = true), p)
    yield
      good(r1)
      good(r2)
      dev.logged should be (List(
        ("write", List(9L * Bs, new Array[Byte](2 * Bs).toList, false)),
        ("write", List(8L * Bs, (p ++ p ++ p ++ p).toList, false))))

  test("WRITE SAME without UNMAP writes the repeated block"):
    val (dev, cmds) = fixture()
    val p = pattern(Bs, 5)
    run(cmds, writeSame16(3, 3, unmap = false), p).map: (r, _) =>
      good(r)
      dev.logged should be (List(("write", List(3L * Bs, (p ++ p ++ p).toList, false))))

  test("WRITE SAME is written in chunks of at most maxSectors"):
    val dev = new FakeBlockDevice()
    val cmds = new ScsiCommands(dev, settings.copy(maxSectors = 2))
    val p = pattern(Bs, 9)
    run(cmds, writeSame16(0, 5, unmap = false), p).map: (r, _) =>
      good(r)
      dev.logged.map(c => (c._2(0), c._2(1).asInstanceOf[Seq[Byte]].length)) should be (List(
        (0L, 2 * Bs), (2L * Bs, 2 * Bs), (4L * Bs, Bs)))

  test("WRITE SAME chunks are at most 1 MiB"):
    val (dev, cmds) = fixture()
    val p = pattern(Bs, 3)
    run(cmds, writeSame16(0, 300, unmap = false), p).map: (r, _) =>
      good(r)
      dev.logged.map(c => (c._2(0), c._2(1).asInstanceOf[Seq[Byte]].length)) should be (List(
        (0L, 256 * Bs), (256L * Bs, 44 * Bs)))

  /** A 64 MiB WRITE SAME that cannot be an unmap, as it starts at LBA 1. It is written in 64 chunks, each held. The
    * first chunks are issued together, so all of them have been once `dev.call(0)` continues
    */
  private def longWriteSame(): (FakeBlockDevice, ScsiCommands, Future[(ScsiResult, Array[Byte])]) =
    val dev = new FakeBlockDevice(DiskGeometry(128 * Mi, Bs, Mi.toInt), auto = false)
    val cmds = new ScsiCommands(dev, settings.copy(size = 128 * Mi, blockObjectSize = Mi.toInt))
    (dev, cmds, run(cmds, writeSame16(1, 64 * Mi / Bs, unmap = true), new Array[Byte](Bs)))

  test("a chunked WRITE SAME has several chunks in flight"):
    val (dev, _, done) = longWriteSame()
    for
      _ <- dev.call(0)
      _ = dev.names should be (List.fill(16)("write"))
      _ = dev.calls(3).succeed()
      next <- dev.call(16)
      _ = dev.names should be (List.fill(17)("write"))
      _ = dev.auto = true
      _ = dev.calls.filterNot(_.promise.isCompleted).foreach(_.succeed())
      (r, _) <- done
    yield
      next.args.head should be (Bs + 16 * Mi)
      good(r)
      dev.calls.map(_.args.head) should be (List.tabulate(64)(i => Bs + i * Mi))

  test("a failed chunk fails the command only once the chunks in flight have ended"):
    val (dev, cmds, done) = longWriteSame()
    for
      _ <- dev.call(0)
      chunks = dev.calls
      _ = chunks.length should be (16)
      _ = dev.auto = true
      _ = dev.readData = (_, n) => new Array[Byte](n)
      _ = chunks(3).fail(AmoebaDiskError.DiskFailed("x"))
      _ = chunks.zipWithIndex.foreach((c, i) => if i != 3 && i != 9 then c.succeed())
      // Overlaps the command's range, so it starts only once that is released
      cawDone = run(cmds, caw(1, 1), new Array[Byte](2 * Bs))
      // Other commands run meanwhile, so anything that could follow from the failure has happened
      _ <- run(cmds, write10(0, 1), new Array[Byte](Bs)).flatMap(_ => run(cmds, read10(0, 1), capacity = Bs))
      _ = (done.isCompleted, dev.names.drop(16)) should be ((false, List("write", "read")))
      _ = chunks(9).succeed()
      (r, _) <- done
      (cawResult, _) <- cawDone
    yield
      expectSense(r, Sense.WriteError)
      good(cawResult)
      // The COMPARE AND WRITE's own calls: no chunk was issued after the failure
      dev.logged.drop(18).map((name, args) => (name, args.head)) should be (
        List(("read", Bs.toLong), ("write", Bs.toLong)))

  test("WRITE SAME rejects a zero count, a bad payload and an out-of-range block"):
    val (dev, cmds) = fixture()
    for
      (r1, _) <- run(cmds, writeSame16(0, 0, unmap = false), pattern(Bs, 0))
      (r2, _) <- run(cmds, writeSame16(0, 1, unmap = false), pattern(2 * Bs, 0))
      (r3, _) <- run(cmds, writeSame16(2047, 2, unmap = true), new Array[Byte](Bs))
    yield
      expectSense(r1, Sense.InvalidFieldInCdb)
      expectSense(r2, Sense.InvalidFieldInCdb)
      expectSense(r3, Sense.LbaOutOfRange)
      dev.calls should be (empty)

  test("WRITE AND VERIFY writes then flushes"):
    val (dev, cmds) = fixture()
    val data = pattern(Bs, 2)
    run(cmds, writeVerify10(7, 1), data).map: (r, _) =>
      good(r)
      dev.logged should be (List(("write", List(7L * Bs, data.toList, false)), ("flush", Nil)))

  test("WRITE AND VERIFY on a write-through disk does not flush"):
    val dev = new FakeBlockDevice()
    val cmds = new ScsiCommands(dev, settings.copy(writeBack = false))
    val data = pattern(Bs, 2)
    run(cmds, writeVerify10(7, 1), data).map: (r, _) =>
      good(r)
      dev.logged should be (List(("write", List(7L * Bs, data.toList, false))))

  test("COMPARE AND WRITE writes on match"):
    val (dev, cmds) = fixture()
    val current = dev.readData(5L * Bs, Bs)
    val next = pattern(Bs, 11)
    run(cmds, caw(5, 1), current ++ next).map: (r, _) =>
      good(r)
      dev.logged should be (List(("read", List(5L * Bs, Bs)), ("write", List(5L * Bs, next.toList, false))))

  test("COMPARE AND WRITE miscompare reports the offset and writes nothing"):
    val (dev, cmds) = fixture()
    val expected = dev.readData(5L * Bs, Bs).clone()
    expected(100) = (expected(100) + 1).toByte
    run(cmds, caw(5, 1), expected ++ pattern(Bs, 11)).map: (r, _) =>
      r.status should be (ScsiStatus.CheckCondition)
      r.sense.toList should be (Sense.Miscompare(100).sense.toList)
      dev.names should be (List("read"))

  test("COMPARE AND WRITE rejects more than one block"):
    val (dev, cmds) = fixture()
    for
      (r1, _) <- run(cmds, caw(5, 2), new Array[Byte](4 * Bs))
      (r2, _) <- run(cmds, caw(5, 0))
    yield
      expectSense(r1, Sense.InvalidFieldInCdb)
      good(r2)
      dev.calls should be (empty)

  test("COMPARE AND WRITE serializes against an overlapping write"):
    val (dev, cmds) = fixture()
    dev.auto = false
    val current = dev.readData(5L * Bs, Bs)
    val cawData = pattern(Bs, 11)
    val other = pattern(Bs, 13)
    val cawDone = run(cmds, caw(5, 1), current ++ cawData)
    dev.call(0).flatMap: readCall =>
      val writeDone = run(cmds, write10(5, 1), other)
      // The WRITE must wait for the CAW, so only the CAW's read has reached the device
      dev.names should be (List("read"))
      dev.auto = true
      readCall.succeed(current)
      for
        (r1, _) <- cawDone
        (r2, _) <- writeDone
      yield
        good(r1)
        good(r2)
        dev.logged should be (List(
          ("read", List(5L * Bs, Bs)),
          ("write", List(5L * Bs, cawData.toList, false)),
          ("write", List(5L * Bs, other.toList, false))))

  test("COMPARE AND WRITE waits for an overlapping in-flight write"):
    val (dev, cmds) = fixture()
    dev.auto = false
    val current = dev.readData(5L * Bs, Bs)
    val writeDone = run(cmds, write10(4, 2), pattern(2 * Bs, 1))
    dev.call(0).flatMap: writeCall =>
      val cawDone = run(cmds, caw(5, 1), current ++ pattern(Bs, 2))
      // A non-overlapping write is not held up
      val apartDone = run(cmds, write10(100, 1), pattern(Bs, 3))
      dev.call(1).flatMap: apartCall =>
        dev.names should be (List("write", "write"))
        apartCall.args.head should be (100L * Bs)
        dev.auto = true
        apartCall.succeed()
        writeCall.succeed()
        for
          (r1, _) <- writeDone
          (r2, _) <- cawDone
          (r3, _) <- apartDone
        yield
          List(r1, r2, r3).foreach(good)
          dev.names should be (List("write", "write", "read", "write"))

  test("device failures map through ErrorMap"):
    val (dev, cmds) = fixture()
    dev.failures = Map("read" -> AmoebaDiskError.Fenced)
    for
      (fenced, _) <- run(cmds, read10(0, 1), capacity = Bs)
      _ = dev.failures = Map("read" -> AmoebaDiskError.DiskFailed("x"), "write" -> AmoebaDiskError.DiskFailed("y"))
      (readFail, _) <- run(cmds, read10(0, 1), capacity = Bs)
      (writeFail, _) <- run(cmds, write10(0, 1), pattern(Bs, 0))
    yield
      expectSense(fenced, Sense.Fenced)
      expectSense(readFail, Sense.ReadError)
      expectSense(writeFail, Sense.WriteError)

  /** The failure of `f`, which must fail */
  private def failure(f: Future[?]): Future[Throwable] =
    f.transform:
      case scala.util.Failure(e) => scala.util.Success(e)
      case scala.util.Success(v) => scala.util.Failure(new AssertionError(s"expected a failure, got $v"))

  test("a synchronous throw from the device fails the command"):
    val (dev, cmds) = fixture()
    dev.throws = Map("read" -> new RuntimeException("boom"), "flush" -> new IllegalStateException("bang"))
    for
      e1 <- failure(run(cmds, read10(0, 1), capacity = Bs))
      e2 <- failure(run(cmds, syncCache10))
    yield
      e1.getMessage should be ("boom")
      e2.getMessage should be ("bang")

  test("a non-NonFatal throw or failure from the device fails the command"):
    val (dev, cmds) = fixture()
    dev.throws = Map("read" -> new LinkageError("sync"))
    dev.failures = Map("flush" -> new InterruptedException("async"))
    for
      e1 <- failure(run(cmds, read10(0, 1), capacity = Bs))
      e2 <- failure(run(cmds, syncCache10))
    yield
      // A Future boxes an Error or InterruptedException in an ExecutionException
      e1.getCause shouldBe a [LinkageError]
      e2.getCause shouldBe an [InterruptedException]

  test("a dataOut that throws fails the command"):
    val (_, cmds) = fixture()
    failure(cmds.handle(write10(0, 1), () => throw new RuntimeException("gather"), 0)).map: e =>
      e.getMessage should be ("gather")

  test("a device read of the wrong length fails the command"):
    val (dev, cmds) = fixture()
    dev.readData = (_, n) => new Array[Byte](n - 1)
    failure(run(cmds, read10(0, 1), capacity = Bs)).map: e =>
      e.getMessage should include ("expected 4096")

  test("repeated disk errors and bad requests are logged once each, then counted"):
    val lines = java.util.concurrent.ConcurrentLinkedQueue[(scribe.Level, String)]()
    val failures = FailureLog("vd1", log = (l, m) => lines.add((l, m)): Unit)
    val dev = new FakeBlockDevice()
    val cmds = new ScsiCommands(dev, settings, failures)
    dev.failures = Map("read" -> AmoebaDiskError.DiskFailed("x"))
    for
      (r1, _) <- run(cmds, read10(0, 1), capacity = Bs)
      (r2, _) <- run(cmds, read10(0, 1), capacity = Bs)
      (r3, _) <- run(cmds, write10(0, 1), pattern(Bs - 1, 0))
      (r4, _) <- run(cmds, write10(0, 1), pattern(Bs - 1, 0))
    yield
      expectSense(r1, Sense.ReadError)
      expectSense(r2, Sense.ReadError)
      expectSense(r3, Sense.InvalidFieldInCdb)
      expectSense(r4, Sense.InvalidFieldInCdb)
      failures.counts should be (Map("disk-error" -> 2L, "bad-request" -> 2L))
      import scala.jdk.CollectionConverters.*
      val logged = lines.asScala.toList
      logged.size should be (2)
      logged.map(_._1) should be (List(scribe.Level.Error, scribe.Level.Warn))
      logged.head._2 should include ("disk failed: x")
      logged.head._2 should include ("cdb=28")
      logged(1)._2 should include ("data-out length 4095")

  test("a COMPARE AND WRITE whose read fails releases its range"):
    val (dev, cmds) = fixture()
    dev.failures = Map("read" -> AmoebaDiskError.DiskFailed("x"))
    for
      (r1, _) <- run(cmds, caw(5, 1), new Array[Byte](2 * Bs))
      (r2, _) <- run(cmds, write10(5, 1), pattern(Bs, 1))
    yield
      expectSense(r1, Sense.ReadError)
      good(r2)
      dev.names should be (List("read", "write"))

  test("a COMPARE AND WRITE whose write throws releases its range"):
    val (dev, cmds) = fixture()
    val current = dev.readData(5L * Bs, Bs)
    dev.throws = Map("write" -> new RuntimeException("boom"))
    for
      e <- failure(run(cmds, caw(5, 1), current ++ pattern(Bs, 2)))
      _ = dev.throws = Map.empty
      (r2, _) <- run(cmds, write10(5, 1), pattern(Bs, 1))
    yield
      e.getMessage should be ("boom")
      good(r2)
      dev.names should be (List("read", "write"))

  test("capacity change unit attention is reported once"):
    val (_, cmds) = fixture()
    cmds.resized(16 * Mi)
    for
      (r1, _) <- run(cmds, testUnitReady)
      (r2, _) <- run(cmds, testUnitReady)
      (r3, cap) <- run(cmds, readCapacity10)
    yield
      cmds.settings.size should be (16 * Mi)
      expectSense(r1, Sense.CapacityChanged)
      good(r2)
      good(r3)
      ByteBuffer.wrap(cap).getInt(0) should be (4095)

  test("INQUIRY does not consume the unit attention"):
    val (_, cmds) = fixture()
    cmds.resized(16 * Mi)
    for
      (r1, d1) <- run(cmds, inquiry)
      (r2, _) <- run(cmds, cdb(Op.RequestSense, 0, 0, 0, 18, 0))
      (r3, _) <- run(cmds, cdb(0xA0, 0, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0))
      (r4, _) <- run(cmds, testUnitReady)
    yield
      good(r1)
      r1.readLen should be (Some(36))
      d1.length should be (36)
      good(r2)
      expectSense(r3, Sense.InvalidOpcode)
      expectSense(r4, Sense.CapacityChanged)

  test("emulated data-in is limited to the data-in capacity"):
    val (_, cmds) = fixture()
    run(cmds, inquiry, capacity = 8).map: (r, d) =>
      good(r)
      r.readLen should be (Some(8))
      d.length should be (8)

  test("FORMAT UNIT has no limit"):
    val (dev, cmds) = limitFixture()
    run(cmds, cdb(Op.FormatUnit, 0, 0, 0, 0, 0)).map: (r, _) =>
      good(r)
      dev.logged should be (List(("unmap", List(List((0L, 1024 * Mi))))))

  test("FORMAT UNIT unmaps the whole device"):
    val (dev, cmds) = fixture(DiskGeometry(16 * Mi, Bs, 16384))
    run(cmds, cdb(Op.FormatUnit, 0, 0, 0, 0, 0)).map: (r, _) =>
      good(r)
      dev.logged should be (List(("unmap", List(List((0L, 8 * Mi))))))

  test("unknown opcode is INVALID OPCODE"):
    val (dev, cmds) = fixture()
    for
      (r1, _) <- run(cmds, cdb(0xC5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))
      (r2, _) <- run(cmds, cdb(Op.MaintenanceIn, 0x0C, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))
      (r3, _) <- run(cmds, Array.emptyByteArray)
    yield
      expectSense(r1, Sense.InvalidOpcode)
      expectSense(r2, Sense.InvalidOpcode)
      expectSense(r3, Sense.InvalidOpcode)
      dev.calls should be (empty)

  test("a short data CDB is INVALID FIELD IN CDB"):
    val (dev, cmds) = fixture()
    run(cmds, cdb(Op.Read10, 0, 0, 0)).map: (r, _) =>
      expectSense(r, Sense.InvalidFieldInCdb)
      dev.calls should be (empty)

  // ---- ALUA ----

  private val rtpg = cdb(Op.MaintenanceIn, 0x0A, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0)
  private val stpg = cdb(Op.MaintenanceOut, 0x0A, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0)
  private val activate = cdb(0, 0, 0, 0, 0, 0, 0, 1)

  private def returned(r: ScsiResult, bytes: Int): Assertion =
    (r.status, r.readLen) should be ((ScsiStatus.Good, Some(bytes)))

  private val portGroups = PortGroups(List(
    PortGroup("a", 1, false, 15, List(TargetPort(1, 5, true))),
    PortGroup("b", 2, false, 15, List(TargetPort(2, 5, false)))))

  private def aluaFixture(state: LockState, groups: () => PortGroups = () => portGroups)
      : (FakeBlockDevice, ScsiCommands) =
    val dev = new FakeBlockDevice()
    dev.state = state
    val failures = FailureLog("vd1", log = (_, _) => ())
    (dev, new ScsiCommands(dev, settings, failures, Some(new Alua(dev, groups, () => settings.size, failures))))

  boundedTest("a standby path refuses data commands and TEST UNIT READY without touching the disk"):
    val (dev, cmds) = aluaFixture(LockState.Unlocked)
    val list = unmapList(List((0L, 4)))
    val refused = List(
      (read10(0, 1), Array.emptyByteArray, Bs),
      (write10(0, 1), pattern(Bs, 0), 0),
      (unmapCdb(list.length), list, 0),
      (syncCache10, Array.emptyByteArray, 0),
      (writeSame16(0, 4, unmap = true), new Array[Byte](Bs), 0),
      (caw(0, 1), new Array[Byte](2 * Bs), 0),
      (cdb(Op.FormatUnit, 0, 0, 0, 0, 0), Array.emptyByteArray, 0),
      (testUnitReady, Array.emptyByteArray, 0))
    Future.sequence(refused.map((c, data, capacity) => run(cmds, c, data, capacity))).map: results =>
      results.foreach((r, _) => expectSense(r, Sense.Fenced))
      dev.calls shouldBe empty

  boundedTest("a standby path answers the commands that identify the disk"):
    val (dev, cmds) = aluaFixture(LockState.Unlocked)
    val answered = List(
      inquiry,
      cdb(Op.RequestSense, 0, 0, 0, 18, 0),
      cdb(Op.ModeSense6, 0, 0x3f, 0, 255, 0),
      cdb(Op.ModeSense10, 0, 0x3f, 0, 0, 0, 0, 0, 255, 0),
      readCapacity10,
      cdb(Op.ServiceActionIn16, 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 32, 0, 0))
    Future.sequence(answered.map(run(cmds, _))).map: results =>
      results.foreach: (r, d) =>
        good(r)
        d should not be empty
      dev.calls shouldBe empty

  boundedTest("an active path serves data commands, and one that is taking the disk reports the transition"):
    val (dev, cmds) = aluaFixture(LockState.Locked)
    for
      (served, _) <- run(cmds, read10(0, 1), capacity = Bs)
      (ready, _) <- run(cmds, testUnitReady)
      _ = dev.state = LockState.Acquiring
      (changing, _) <- run(cmds, read10(0, 1), capacity = Bs)
    yield
      good(served)
      good(ready)
      expectSense(changing, Sense.Transitioning)
      dev.names should be (List("read"))

  boundedTest("RTPG and STPG go to the Alua; other service actions are INVALID COMMAND OPERATION CODE"):
    val (dev, cmds) = aluaFixture(LockState.Unlocked)
    var gathered = 0
    val set = cmds.handle(stpg, () => { gathered += 1; activate }, 0)
    // The data area belongs to the command only until `handle` returns
    gathered should be (1)
    for
      (setResult, _) <- set
      _ = dev.state = LockState.Locked
      (full, data) <- run(cmds, rtpg)
      (cut, few) <- run(cmds, rtpg, capacity = 6)
      (in, _) <- run(cmds, cdb(Op.MaintenanceIn, 0x0C, 0, 0, 0, 0, 0, 0, 0, 255, 0, 0))
      (out, _) <- run(cmds, cdb(Op.MaintenanceOut, 0x06, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0), activate)
      (short, _) <- run(cmds, rtpg.take(6))
    yield
      good(setResult)
      returned(full, 28)
      data.length should be (28)
      returned(cut, 6)
      few.toList should be (data.take(6).toList)
      expectSense(in, Sense.InvalidOpcode)
      expectSense(out, Sense.InvalidOpcode)
      expectSense(short, Sense.InvalidFieldInCdb)
      dev.logged should be (List(("acquire", List(1))))

  boundedTest("without an Alua, RTPG and STPG are INVALID COMMAND OPERATION CODE"):
    val (dev, cmds) = fixture()
    for
      (r1, _) <- run(cmds, rtpg)
      (r2, _) <- run(cmds, stpg, activate)
    yield
      expectSense(r1, Sense.InvalidOpcode)
      expectSense(r2, Sense.InvalidOpcode)
      dev.calls shouldBe empty

  boundedTest("a unit attention is reported before RTPG or STPG does anything, and the retry works"):
    val (dev, cmds) = aluaFixture(LockState.Unlocked)
    cmds.resized(settings.size)
    for
      (set1, _) <- run(cmds, stpg, activate)
      _ = dev.calls shouldBe empty
      (set2, _) <- run(cmds, stpg, activate)
      _ = cmds.resized(settings.size)
      (report1, _) <- run(cmds, rtpg)
      (report2, _) <- run(cmds, rtpg)
    yield
      expectSense(set1, Sense.CapacityChanged)
      good(set2)
      expectSense(report1, Sense.CapacityChanged)
      good(report2)

  boundedTest("INQUIRY of an alua disk has explicit TPGS and the local port's designators"):
    val (_, cmds) = aluaFixture(LockState.Unlocked)
    val (_, single) = fixture()
    val vpd83 = cdb(Op.Inquiry, 1, 0x83, 0, 255, 0)
    for
      (_, standard) <- run(cmds, inquiry)
      (_, plain) <- run(single, inquiry)
      (r, ids) <- run(cmds, vpd83)
      (_, plainIds) <- run(single, vpd83)
      (cut, few) <- run(cmds, vpd83, capacity = 8)
    yield
      standard(5) should be (0x20.toByte)
      plain(5) should be (0.toByte)
      returned(r, plainIds.length + 16)
      (ids(3) & 0xff) should be (ids.length - 4)
      ids.slice(4, plainIds.length).toList should be (plainIds.drop(4).toList)
      ids.takeRight(16).toList should be (
        cdb(0x51, 0x94, 0, 4, 0, 0, 0, 1, 0x51, 0x95, 0, 4, 0, 0, 0, 1).toList)
      returned(cut, 8)
      few.toList should be (ids.take(8).toList)

  boundedTest("VPD 0x83 is BUSY while the port groups cannot be read, and names no port if none is local"):
    @volatile var groups: () => PortGroups = () => throw new java.io.IOException("gone")
    val (_, cmds) = aluaFixture(LockState.Unlocked, () => groups())
    val (_, single) = fixture()
    val vpd83 = cdb(Op.Inquiry, 1, 0x83, 0, 255, 0)
    for
      (failed, none) <- run(cmds, vpd83)
      (other, _) <- run(cmds, inquiry)
      _ = groups = () => PortGroups(Nil)
      (noPort, ids) <- run(cmds, vpd83)
      (_, plainIds) <- run(single, vpd83)
    yield
      (failed.status, failed.readLen) should be ((ScsiStatus.Busy, None))
      none shouldBe empty
      good(other)
      good(noPort)
      ids.toList should be (plainIds.toList)

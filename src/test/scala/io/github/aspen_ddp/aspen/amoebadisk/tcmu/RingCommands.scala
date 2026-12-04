package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi.ScsiStatus
import org.scalatest.Assertion

import java.nio.ByteBuffer
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.util.control.NonFatal

/** CDBs, and the parameter lists of the commands that have one */
trait TestCdbs:

  def write16(lba: Long, blocks: Int, fua: Boolean): Array[Byte] =
    val b = ByteBuffer.allocate(16)
    b.put(0, 0x8a.toByte)
    b.put(1, (if fua then 0x08 else 0).toByte)
    b.putLong(2, lba)
    b.putInt(10, blocks)
    b.array()

  val SyncCache10: Array[Byte] =
    val c = new Array[Byte](10)
    c(0) = 0x35
    c

  val TestUnitReady: Array[Byte] = new Array[Byte](6)

  /** An UNMAP CDB and its parameter list with one block descriptor */
  def unmap(lba: Long, blocks: Int): (Array[Byte], Array[Byte]) =
    val cdb = new Array[Byte](10)
    cdb(0) = 0x42
    cdb(8) = 24
    val par = ByteBuffer.allocate(24)
    par.putShort(0, 22)
    par.putShort(2, 16)
    par.putLong(8, lba)
    par.putInt(16, blocks)
    (cdb, par.array())

  /** WRITE SAME (16) without the UNMAP bit: its data is one block */
  def writeSame16(lba: Long, blocks: Int): Array[Byte] =
    val c = write16(lba, blocks, fua = false)
    c(0) = 0x93.toByte
    c

  /** COMPARE AND WRITE of one block: its data is the block to compare and the block to write */
  def compareAndWrite(lba: Long): Array[Byte] =
    val b = ByteBuffer.allocate(16)
    b.put(0, 0x89.toByte)
    b.putLong(2, lba)
    b.put(13, 1.toByte)
    b.array()

  val FormatUnit: Array[Byte] = Array[Byte](0x04, 0, 0, 0, 0, 0)

  final val RtpgLength = 256

  /** REPORT TARGET PORT GROUPS with an allocation length of `RtpgLength` */
  val ReportTargetPortGroups: Array[Byte] =
    ByteBuffer.allocate(12).put(0, 0xa3.toByte).put(1, 0x0a.toByte).putInt(6, RtpgLength).array()

  /** A SET TARGET PORT GROUPS CDB and its parameter list, which asks for `state` of one group */
  def setTargetPortGroup(group: Int, state: Int): (Array[Byte], Array[Byte]) =
    (ByteBuffer.allocate(12).put(0, 0xa4.toByte).put(1, 0x0a.toByte).putInt(6, 8).array(),
      ByteBuffer.allocate(8).put(4, state.toByte).putShort(6, group.toShort).array())

/** Runs SCSI commands through a [[FakeKernel]]'s ring, one at a time per ring, without blocking */
trait RingCommands extends TestCdbs:
  this: IntegrationTestSuite =>

  import RingCommands.*

  def pattern(len: Int, seed: Int): Array[Byte] =
    Array.tabulate(len)(i => ((i * 7 + seed * 13) % 251 + 1).toByte)

  /** Submits one command and completes with its completion, failing after a deadline. */
  def run(k: FakeKernel, cdb: Array[Byte], data: Array[Byte] = Array.empty,
          readLen: Int = 0): Future[FakeCompletion] =
    val id = k.submit(cdb, data, readLen)
    val p = Promise[FakeCompletion]()
    val deadline = System.nanoTime() + CompletionTimeout.toNanos
    // One-shot polls, each scheduling the next only while unanswered: once p is completed nothing reads this
    // ring's completions on its behalf, so a later command's completion cannot be consumed here
    def poll(): Unit =
      try
        k.completions() match
          case Nil =>
            if System.nanoTime() > deadline then
              p.failure(AssertionError(s"no completion for command $id within $CompletionTimeout"))
            else
              poller.schedule((() => poll()): Runnable, 200, TimeUnit.MICROSECONDS): Unit
          case List(c) if c.cmdId == id => p.success(c)
          case other => p.failure(AssertionError(s"unexpected completions for command $id: $other"))
      catch case NonFatal(e) => p.tryFailure(e): Unit
    poller.execute(() => poll())
    p.future

  def good(c: FakeCompletion): Assertion =
    withClue(f"sense key ${c.sense(2) & 0x0f}%x ASC/ASCQ ${c.sense(12) & 0xff}%02x/${c.sense(13) & 0xff}%02x: "):
      c.status should be (ScsiStatus.Good)

  def checkCondition(c: FakeCompletion, key: Int, asc: Int, ascq: Int): Assertion =
    c.status should be (ScsiStatus.CheckCondition)
    (c.sense(2) & 0x0f, c.sense(12) & 0xff, c.sense(13) & 0xff) should be ((key, asc, ascq))

  def readCapacity(k: FakeKernel): Future[Long] =
    val cdb = new Array[Byte](10)
    cdb(0) = 0x25
    run(k, cdb, readLen = 8).map: c =>
      good(c)
      val b = ByteBuffer.wrap(c.data)
      (Integer.toUnsignedLong(b.getInt(0)) + 1) * b.getInt(4)

object RingCommands:
  private val CompletionTimeout = 10.seconds

  /** Polls fake rings for completions, off the suite's serial execution context */
  private lazy val poller: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor: r =>
      Thread.ofPlatform().name("tcmu-ring-poll").daemon(true).unstarted(r)

package io.github.aspen_ddp.aspen.amoebadisk.tcmu.scsi

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}

import io.github.aspen_ddp.aspen.amoebadisk.{AmoebaDiskError, LockableBlockDevice}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.{DeviceSettings, FailureLog}
import scribe.Level

/** What a TCMU device needs to run one command. Expected errors (a bad request, a disk error) become a CHECK
  * CONDITION; an unexpected one fails the Future, and the TCMU device reports it with the ring state and completes
  * the command with HARDWARE ERROR. `dataOut` must be called, if at all, synchronously within `handle`: the data
  * area belongs to the command only until it is completed, and a TCMU device rejects a gather after a ring reset or
  * `stop`.
  */
trait ScsiHandler:
  def handle(cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long): Future[(ScsiResult, Array[Byte])]

/** Executes SCSI commands against a [[LockableBlockDevice]], following tcmu-runner's `tcmur_cmd_handler.c`.
  * Non-data commands go to [[Emulation]]. Ranges are checked against the kernel's view of the device (`settings`),
  * which may be smaller than the Aspen disk.
  *
  * Differences from tcmu-runner: a payload whose length does not match the transfer length is INVALID FIELD IN CDB
  * (tcmu-runner: HARDWARE ERROR); an UNMAP whose descriptor data length runs past the parameter list is PARAMETER
  * LIST LENGTH ERROR and nothing is unmapped (tcmu-runner reads past the list); the limit on the blocks of an UNMAP is
  * lower, holds for the sum of its descriptors and also applies to WRITE SAME (`DeviceSettings.maxUnmapBlocks`);
  * WRITE AND VERIFY makes the write durable (with a flush, on a write-back disk) instead of reading back; WRITE SAME
  * with the UNMAP bit unmaps only an aligned range whose block is all zero (tcmu-runner also unmaps a non-zero block);
  * COMPARE AND WRITE honors FUA; FORMAT UNIT unmaps the device, which reads back as zeros as tcmu-runner's zero-fill
  * does, without the FORMAT IN PROGRESS state.
  *
  * A [[AmoebaDiskError]] maps to sense through [[ErrorMap]]; any other failure, synchronous or not, fails the returned
  * Future. Repeated per-command problems (disk errors, payload lengths that disagree with the CDB) go to `failures`,
  * which logs the first of each kind and counts the rest.
  *
  * With an `alua`, data commands and TEST UNIT READY are refused unless this host serves the disk, and RTPG and STPG
  * are answered. A pending unit attention comes first for these too, as SPC-4 has it: the initiator retries them.
  */
final class ScsiCommands(device: LockableBlockDevice, initial: DeviceSettings, failures: FailureLog,
                         alua: Option[Alua] = None)(using ExecutionContext) extends ScsiHandler:

  /** Reports to a FailureLog of its own, labeled with the device name */
  def this(device: LockableBlockDevice, initial: DeviceSettings)(using ec: ExecutionContext) =
    this(device, initial, FailureLog(initial.deviceName))

  private type Response = (ScsiResult, Array[Byte])

  // scsi.h
  private val MaxUnmapBlockDescCount = 4            // VPD_MAX_UNMAP_BLOCK_DESC_COUNT
  private val MaxCawLength = 1                      // MAX_CAW_LENGTH
  private val ReportLuns = 0xA0
  private val MaxWriteSameChunk = 1024L * 1024
  private val WriteSameInFlight = 16                // chunks of one WRITE SAME written at once

  @volatile private var current = initial
  private val capacityChanged = new AtomicBoolean(false)

  def settings: DeviceSettings = current

  /** Adopts a new kernel device size and arms a CAPACITY DATA HAS CHANGED unit attention */
  def resized(newSize: Long): Unit =
    current = current.copy(size = newSize)
    capacityChanged.set(true)

  /** A AmoebaDiskError becomes a CHECK CONDITION. Any other error, synchronous or not, fails the returned Future. */
  def handle(cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long): Future[Response] =
    val result =
      try dispatch(cdb, dataOut, dataInCapacity)
      catch case e: Throwable if !e.isInstanceOf[VirtualMachineError] => Future.failed(e)
    result.recover:
      case e: AmoebaDiskError =>
        val op = if cdb.isEmpty then -1 else cdb(0) & 0xff
        (diskError(cdb, f"SCSI opcode 0x$op%02x", e, isWrite(op)), Array.emptyByteArray)

  /** The sense for a AmoebaDiskError, logged at debug when expected (fenced, a bad request: one per command would flood
    * the log) and otherwise reported to `failures`.
    */
  private def diskError(cdb: Array[Byte], what: String, e: AmoebaDiskError, write: Boolean): ScsiResult =
    val line = s"$what failed: $e"
    e match
      case AmoebaDiskError.Fenced | AmoebaDiskError.NotOwner | _: AmoebaDiskError.OutOfRange |
           _: AmoebaDiskError.InvalidRequest =>
        scribe.debug(s"${current.deviceName}: $line")
      case _ => failures.report("disk-error", line, s"cdb=${hex(cdb)}")
    ErrorMap.result(e, write)

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString

  /** An initiator request that is rejected with sense: logged at warn the first time, then counted */
  private def badRequest(cdb: Array[Byte], message: String): Unit =
    failures.report("bad-request", message, s"cdb=${hex(cdb)}", level = Level.Warn)

  private def isWrite(op: Int): Boolean =
    op match
      case Op.Write6 | Op.Write10 | Op.Write12 | Op.Write16 | Op.WriteVerify10 | Op.WriteVerify16 |
           Op.WriteSame10 | Op.WriteSame16 | Op.CompareAndWrite | Op.Unmap | Op.FormatUnit |
           Op.SyncCache10 | Op.SyncCache16 => true
      case _ => false

  private def done(r: ScsiResult): Future[Response] = Future.successful((r, Array.emptyByteArray))

  private def dispatch(cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long): Future[Response] =
    if cdb.isEmpty then
      done(Sense.InvalidOpcode)
    else
      val op = cdb(0) & 0xff
      val uaExempt = op == Op.Inquiry || op == Op.RequestSense || op == ReportLuns
      if !uaExempt && capacityChanged.compareAndSet(true, false) then
        done(Sense.CapacityChanged)
      else
        val refused =
          if op == Op.TestUnitReady || isDataCommand(op) then
            alua.flatMap(_.refusal)
          else
            None
        refused match
          case Some(r) => done(r)
          case None =>
            alua match
              case Some(a) if Alua.handles(cdb) => targetPortGroups(a, op, cdb, dataOut, dataInCapacity)
              case Some(a) if op == Op.Inquiry => aluaInquiry(a, cdb, dataOut, dataInCapacity)
              case _ =>
                val s = current
                Emulation.handle(cdb, s, dataOut) match
                  case Some(r) => Future.successful(fit(r, dataInCapacity))
                  case None => dataCommand(op, cdb, s, dataOut, dataInCapacity)

  /** Cuts the data of an emulated command to what the command's data area holds */
  private def fit(response: Response, dataInCapacity: Long): Response =
    val (r, data) = response
    if data.length > dataInCapacity then
      val n = math.max(0L, dataInCapacity).toInt
      (r.copy(readLen = r.readLen.map(math.min(_, n))), data.take(n))
    else
      response

  // ---- ALUA ----

  private def targetPortGroups(a: Alua, op: Int, cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long)
      : Future[Response] =
    if Cdb.length(cdb(0)).exists(cdb.length < _) then
      done(Sense.InvalidFieldInCdb)
    else if op == Op.MaintenanceIn then
      a.report(cdb).map(fit(_, dataInCapacity))
    else
      a.set(cdb, dataOut())

  /** Only VPD page 0x83 needs the port's designators, which come from configfs. While that cannot be read the page is
    * BUSY: without them an initiator would not attach its ALUA handler until it scans again
    */
  private def aluaInquiry(a: Alua, cdb: Array[Byte], dataOut: () => Array[Byte], dataInCapacity: Long)
      : Future[Response] =
    val identification = cdb.length > 2 && (cdb(1) & 0x01) != 0 && (cdb(2) & 0xff) == 0x83
    val ports = if identification then a.designators() else Future.successful(Some(Array.emptyByteArray))
    ports.map:
      case Some(p) => fit(Emulation.handle(cdb, current, dataOut, Some(p)).get, dataInCapacity)
      case None => (ScsiResult.Busy, Array.emptyByteArray)

  private def isDataCommand(op: Int): Boolean =
    op match
      case Op.Read6 | Op.Read10 | Op.Read12 | Op.Read16 | Op.Write6 | Op.Write10 | Op.Write12 | Op.Write16 |
           Op.WriteVerify10 | Op.WriteVerify16 | Op.SyncCache10 | Op.SyncCache16 | Op.Unmap |
           Op.WriteSame10 | Op.WriteSame16 | Op.CompareAndWrite | Op.FormatUnit => true
      case _ => false

  private def dataCommand(
      op: Int,
      cdb: Array[Byte],
      s: DeviceSettings,
      dataOut: () => Array[Byte],
      dataInCapacity: Long): Future[Response] =
    if !isDataCommand(op) then
      done(Sense.InvalidOpcode)
    else if Cdb.length(cdb(0)).exists(cdb.length < _) then
      done(Sense.InvalidFieldInCdb)
    else
      op match
        case Op.Read6 | Op.Read10 | Op.Read12 | Op.Read16 => read(cdb, s, dataInCapacity)
        case Op.Write6 | Op.Write10 | Op.Write12 | Op.Write16 => write(cdb, s, dataOut, verify = false)
        case Op.WriteVerify10 | Op.WriteVerify16 => write(cdb, s, dataOut, verify = true)
        case Op.SyncCache10 | Op.SyncCache16 => device.flush().map(_ => (ScsiResult.Good, Array.emptyByteArray))
        case Op.Unmap => unmap(cdb, s, dataOut)
        case Op.WriteSame10 | Op.WriteSame16 => writeSame(cdb, s, dataOut)
        case Op.CompareAndWrite => compareAndWrite(cdb, s, dataOut)
        case _ => format(s)

  // ---- Checks ----

  /** check_lbas: the blocks must lie within the kernel's device size. `lba` is unsigned. */
  private def inRange(s: DeviceSettings, lba: Long, blocks: Long): Boolean =
    val n = s.lbaCount
    lba >= 0 && blocks <= n && lba <= n - blocks

  /** check_iovec_length */
  private def lengthMatches(cdb: Array[Byte], s: DeviceSettings, what: String, actual: Long, blocks: Long): Boolean =
    val expected = blocks * s.blockSize
    if actual != expected then
      badRequest(cdb, s"$what length $actual does not match $blocks blocks of ${s.blockSize} bytes")
    actual == expected

  private def be(a: Array[Byte], offset: Int, len: Int): Long =
    var v = 0L
    for i <- 0 until len do
      v = (v << 8) | (a(offset + i) & 0xffL)
    v

  // ---- READ / WRITE ----

  private def read(cdb: Array[Byte], s: DeviceSettings, dataInCapacity: Long): Future[Response] =
    val lba = Cdb.lba(cdb)
    val blocks = Cdb.transferLength(cdb)
    val bytes = blocks * s.blockSize
    if !lengthMatches(cdb, s, "data-in", dataInCapacity, blocks) || bytes > Int.MaxValue then
      done(Sense.InvalidFieldInCdb)
    else if !inRange(s, lba, blocks) then
      done(Sense.LbaOutOfRange)
    else if blocks == 0 then
      Future.successful((ScsiResult.good(0), Array.emptyByteArray))
    else
      device.read(lba * s.blockSize, bytes.toInt).map: data =>
        checkReadLength(data, bytes)
        (ScsiResult.good(data.length), data)

  private def write(cdb: Array[Byte], s: DeviceSettings, dataOut: () => Array[Byte], verify: Boolean)
      : Future[Response] =
    val lba = Cdb.lba(cdb)
    val blocks = Cdb.transferLength(cdb)
    val data = dataOut()
    if !lengthMatches(cdb, s, "data-out", data.length, blocks) then
      done(Sense.InvalidFieldInCdb)
    else if !inRange(s, lba, blocks) then
      done(Sense.LbaOutOfRange)
    else if blocks == 0 then
      done(ScsiResult.Good)
    else
      val offset = lba * s.blockSize
      locked(List((offset, data.length.toLong)), caw = false):
        val written = device.write(offset, data, Cdb.fua(cdb))
        // A write-through disk's write is durable already, and a flush would wait for other commands' writes too
        if verify && s.writeBack then
          written.flatMap(_ => device.flush())
        else
          written
      .map(_ => (ScsiResult.Good, Array.emptyByteArray))

  // ---- UNMAP ----

  /** handle_unmap and handle_unmap_internal, validating every descriptor before the single unmap call */
  private def unmap(cdb: Array[Byte], s: DeviceSettings, dataOut: () => Array[Byte]): Future[Response] =
    val listLen = be(cdb, 7, 2).toInt
    if (cdb(1) & 0x01) != 0 then
      done(Sense.InvalidFieldInCdb) // ANCHOR is not supported
    else if listLen == 0 then
      done(ScsiResult.Good)
    else if listLen < 8 then
      done(Sense.ParamListLength)
    else
      val par = dataOut()
      if par.length < listLen then
        badRequest(cdb, s"UNMAP parameter list is ${par.length} bytes, PARAMETER LIST LENGTH $listLen")
        done(Sense.ParamListLength)
      else
        unmapDescriptors(cdb, s, par, listLen)

  private def unmapDescriptors(cdb: Array[Byte], s: DeviceSettings, par: Array[Byte], listLen: Int)
      : Future[Response] =
    // A trailing incomplete descriptor is ignored, as tcmu-runner does
    val bddl = be(par, 2, 2).toInt & ~0xF
    if bddl > listLen - 8 then
      badRequest(cdb, s"UNMAP descriptor data length $bddl exceeds PARAMETER LIST LENGTH $listLen")
      done(Sense.ParamListLength)
    else if bddl == 0 then
      done(ScsiResult.Good)
    else if bddl / 16 > MaxUnmapBlockDescCount then
      done(Sense.InvalidFieldInParamList)
    else
      val descs = List.tabulate(bddl / 16)(i => (be(par, 8 + 16 * i, 8), be(par, 16 + 16 * i, 4)))
      // SBC-4: the limit is for all descriptors together
      if descs.map(_._2).sum > s.maxUnmapBlocks then
        done(Sense.InvalidFieldInParamList)
      else if descs.exists((lba, n) => !inRange(s, lba, n)) then
        done(Sense.LbaOutOfRange)
      else
        val ranges = descs.filter(_._2 != 0).map((lba, n) => (lba * s.blockSize, n * s.blockSize))
        if ranges.isEmpty then
          done(ScsiResult.Good)
        else
          locked(ranges, caw = false)(device.unmap(ranges)).map(_ => (ScsiResult.Good, Array.emptyByteArray))

  // ---- WRITE SAME ----

  /** handle_writesame: handle_writesame_check, then an unmap of an aligned range or chunked writes */
  private def writeSame(cdb: Array[Byte], s: DeviceSettings, dataOut: () => Array[Byte]): Future[Response] =
    val lba = Cdb.lba(cdb)
    val blocks = Cdb.transferLength(cdb)
    val block = dataOut()
    if block.length != s.blockSize then
      badRequest(cdb, s"WRITE SAME data-out is ${block.length} bytes, not one ${s.blockSize} byte block")
      done(Sense.InvalidFieldInCdb)
    else if blocks == 0 then
      done(Sense.InvalidFieldInCdb) // WSNZ is set
    else if blocks > s.maxUnmapBlocks then
      done(Sense.InvalidFieldInCdb) // the advertised MAXIMUM WRITE SAME LENGTH, with or without the UNMAP bit
    else if !inRange(s, lba, blocks) then
      done(Sense.LbaOutOfRange)
    else
      val bs = s.blockSize.toLong
      val range = (lba * bs, blocks * bs)
      val granularity = s.unmapGranularity
      val unmapIt = (cdb(1) & 0x08) != 0 && lba % granularity == 0 && blocks % granularity == 0 &&
        block.forall(_ == 0)
      locked(List(range), caw = false):
        if unmapIt then
          device.unmap(List(range))
        else
          // At most 1 MiB, so the chunk array cannot overflow an Int
          val maxChunk = math.min(s.maxSectors.toLong, math.max(1L, MaxWriteSameChunk / s.blockSize))
          val chunkBlocks = math.max(1L, math.min(maxChunk, blocks)).toInt
          val chunk = Array.concat(Seq.fill(chunkBlocks)(block)*)
          def write(at: Long): Future[Unit] =
            val n = math.min(chunkBlocks.toLong, blocks - at).toInt
            val data = if n == chunkBlocks then chunk else chunk.take(n * s.blockSize)
            device.write((lba + at) * bs, data, fua = false)
          writeChunks(blocks, chunkBlocks, write)
      .map(_ => (ScsiResult.Good, Array.emptyByteArray))

  /** Calls `write` with the start of each chunk, at most `WriteSameInFlight` at once. The chunks carry the same data,
    * so their order does not matter. After a failure no more are started, and the result fails once those in flight
    * have ended: until then the caller must hold the range lock
    */
  private def writeChunks(blocks: Long, chunkBlocks: Int, write: Long => Future[Unit]): Future[Unit] =
    val next = new AtomicLong(0)
    val failed = Promise[Unit]()
    def run(): Future[Unit] =
      val at = if failed.isCompleted then blocks else next.getAndAdd(chunkBlocks)
      if at >= blocks then
        Future.unit
      else
        // A synchronous throw must not leave the other chunks behind either
        val written =
          try write(at)
          catch case e: Throwable if !e.isInstanceOf[VirtualMachineError] => Future.failed(e)
        written.transformWith:
          case scala.util.Success(_) => run()
          case scala.util.Failure(e) =>
            failed.tryFailure(e)
            Future.unit
    Future.sequence(List.fill(WriteSameInFlight)(run())).flatMap: _ =>
      if failed.isCompleted then failed.future else Future.unit

  // ---- COMPARE AND WRITE ----

  /** handle_caw: NUMBER OF BLOCKS 0 is not an error and touches nothing */
  private def compareAndWrite(cdb: Array[Byte], s: DeviceSettings, dataOut: () => Array[Byte]): Future[Response] =
    val lba = Cdb.lba(cdb)
    val blocks = Cdb.transferLength(cdb)
    if blocks == 0 then
      done(ScsiResult.Good)
    else if blocks > MaxCawLength then
      done(Sense.InvalidFieldInCdb)
    else
      val data = dataOut()
      if !lengthMatches(cdb, s, "COMPARE AND WRITE data-out", data.length, blocks * 2) then
        done(Sense.InvalidFieldInCdb)
      else if !inRange(s, lba, blocks) then
        done(Sense.LbaOutOfRange)
      else
        val offset = lba * s.blockSize
        val half = data.length / 2
        val fua = (cdb(1) & 0x08) != 0
        locked(List((offset, half.toLong)), caw = true):
          device.read(offset, half).transformWith:
            case scala.util.Failure(e: AmoebaDiskError) =>
              // A read error, not the write error `handle` would map it to
              Future.successful(diskError(cdb, "COMPARE AND WRITE read", e, write = false))
            case scala.util.Failure(e) => Future.failed(e)
            case scala.util.Success(currentData) =>
              checkReadLength(currentData, half)
              (0 until half).find(i => currentData(i) != data(i)) match
                case Some(i) => Future.successful(Sense.Miscompare(i))
                case None => device.write(offset, data.drop(half), fua).map(_ => ScsiResult.Good)
        .map(r => (r, Array.emptyByteArray))

  /** A device read of the wrong length is a bug below us: fail the command, which reports it with the ring state */
  private def checkReadLength(data: Array[Byte], expected: Long): Unit =
    if data.length != expected then
      throw IllegalStateException(s"device read returned ${data.length} bytes, expected $expected")

  // ---- FORMAT UNIT ----

  /** One unmap of the whole device, whatever its size. The command has no length that could be limited */
  private def format(s: DeviceSettings): Future[Response] =
    val range = (0L, s.lbaCount * s.blockSize)
    locked(List(range), caw = false)(device.unmap(List(range))).map(_ => (ScsiResult.Good, Array.emptyByteArray))

  // ---- Range lock ----

  /** An in-flight modification of `ranges` (byte offset, length); `done` completes when it finishes */
  private final class InFlight(val ranges: List[(Long, Long)], val caw: Boolean):
    val done: Promise[Unit] = Promise()

  private val inFlight = mutable.Set[InFlight]()

  private def overlaps(a: List[(Long, Long)], b: List[(Long, Long)]): Boolean =
    a.exists((ao, al) => b.exists((bo, bl) => ao < bo + bl && bo < ao + al))

  /** Runs `body` once every overlapping in-flight command it conflicts with has finished. A COMPARE AND WRITE
    * conflicts with every overlapping modification; other modifications conflict only with a COMPARE AND WRITE.
    * Each command waits only for those registered before it, so there is no cycle.
    */
  private def locked[A](ranges: List[(Long, Long)], caw: Boolean)(body: => Future[A]): Future[A] =
    val entry = InFlight(ranges, caw)
    val predecessors = synchronized:
      val p = inFlight.iterator.filter(o => (caw || o.caw) && overlaps(o.ranges, ranges)).map(_.done.future).toList
      inFlight += entry
      p
    val result = Future.sequence(predecessors).flatMap(_ => body)
    result.onComplete: _ =>
      synchronized(inFlight -= entry)
      entry.done.success(())
    result

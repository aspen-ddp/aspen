package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import java.nio.file.NoSuchFileException
import scala.util.Try
import scala.util.control.NonFatal

/** The name the kernel gives a TCMU device's UIO node: `tcm-user/<hba>/<device>/<cfgstring>`.
  *
  * `hba` is the part after `tcm-user/`; its configfs directory is `user_<hba>`, as in libtcmu. The cfgstring is the
  * device's `dev_config`, `<subtype>/<handler config>` (targetcli writes `aspen/<disk>`), as in tcmu-runner.
  */
final case class UioName(hba: String, device: String, cfgstring: String):
  def subtype: String = cfgstring.takeWhile(_ != '/')

object UioName:
  val Prefix = "tcm-user"

  def parse(s: String): Either[String, UioName] =
    // The cfgstring is everything after the third '/' and may contain '/' itself.
    val parts = s.split("/", 4)
    if parts.length != 4 then
      Left(s"invalid uio name '$s': expected tcm-user/<hba>/<device>/<subtype>/<config>")
    else if parts(0) != Prefix then
      Left(s"invalid uio name '$s': does not start with tcm-user/")
    else if parts(1).isEmpty || parts(2).isEmpty || !parts(3).contains('/') || parts(3).startsWith("/") then
      Left(s"invalid uio name '$s': empty hba, device or subtype")
    else
      Right(UioName(parts(1), parts(2), parts(3)))

/** Reads and writes the configfs (target core) and sysfs (UIO class) files of TCMU devices.
  *
  * `hba` arguments are the `UioName.hba` value; the configfs directory is `user_<hba>`.
  */
class Configfs(core: os.Path = os.root / "sys" / "kernel" / "config" / "target" / "core",
                     uioClass: os.Path = os.root / "sys" / "class" / "uio",
                     dev: os.Path = os.root / "dev"):

  private def devDir(hba: String, device: String): os.Path = core / s"user_$hba" / device

  /** Overridden by tests to record or fail writes. */
  protected def writeFile(path: os.Path, value: String): Unit =
    // java.nio: os-lib's writes always create or truncate, and configfs attributes must be opened WRITE only
    // (as libtcmu's open(O_WRONLY) does), so a missing attribute is NoSuchFileException.
    val out = java.nio.file.Files.newOutputStream(path.toNIO, java.nio.file.StandardOpenOption.WRITE)
    try out.write(value.getBytes(java.nio.charset.StandardCharsets.US_ASCII))
    finally out.close()

  private def readText(path: os.Path, expected: String): String =
    try os.read(path)
    catch case e: Exception =>
      throw new java.io.IOException(s"cannot read $path (expected $expected): ${e.getMessage}", e)

  private def readLong(path: os.Path, radix: Int, expected: String): Long =
    val text = readText(path, expected).trim
    val digits = if radix == 16 && (text.startsWith("0x") || text.startsWith("0X")) then text.substring(2) else text
    try java.lang.Long.parseLong(digits, radix)
    catch case _: NumberFormatException =>
      throw new java.io.IOException(s"cannot parse $path (expected $expected): '$text'")

  private def positiveInt(p: os.Path): Int =
    val v = readLong(p, 10, "an integer from 1 to 2147483647")
    if v < 1 || v > Int.MaxValue then
      throw new java.io.IOException(s"bad value in $p (expected an integer from 1 to ${Int.MaxValue}): $v")
    v.toInt

  private val MemberLine = """([^/]+)/([^/]+)/tpgt_(\d+)/lun_(\d+)""".r

  /** The device's ALUA port groups, read as tcmu-runner's `tcmu_get_alua_grp` and `tcmu_get_tgt_port` do. Each
    * `members` line is `<fabric>/<wwn>/tpgt_<n>/lun_<m>`; fabric `iSCSI` is the directory `iscsi`. Blocking.
    */
  def portGroups(hba: String, device: String): PortGroups =
    val alua = devDir(hba, device) / "alua"
    val targetRoot = core / os.up
    def port(members: os.Path, line: String): TargetPort = line match
      case MemberLine(fabric, wwn, tpgt, lun) =>
        val tpg = targetRoot / (if fabric == "iSCSI" then "iscsi" else fabric) / wwn / s"tpgt_$tpgt"
        val stats = tpg / "lun" / s"lun_$lun" / "statistics"
        TargetPort(
          nonNegativeInt(stats / "scsi_port" / "indx"),
          nonNegativeInt(stats / "scsi_transport" / "proto_id"),
          nonNegativeInt(tpg / "enable") != 0)
      case _ =>
        throw new java.io.IOException(
          s"cannot parse $members (expected <fabric>/<wwn>/tpgt_<n>/lun_<m> per line): '$line'")
    val groups =
      if !os.isDir(alua) then
        Nil
      else
        os.list(alua).filter(p => os.isDir(p) && p.last != "default_tg_pt_gp").toList.map: g =>
          val members = g / "members"
          val lines = readText(members, "one <fabric>/<wwn>/tpgt_<n>/lun_<m> per line").linesIterator
            .map(_.trim).filter(_.nonEmpty).toList
          PortGroup(
            g.last,
            nonNegativeInt(g / "tg_pt_gp_id"),
            nonNegativeInt(g / "preferred") != 0,
            nonNegativeInt(g / "implicit_trans_secs"),
            lines.map(port(members, _)))
    PortGroups(groups.sortBy(_.id))

  private def nonNegativeInt(p: os.Path): Int =
    val v = readLong(p, 10, "an integer from 0 to 2147483647")
    if v < 0 || v > Int.MaxValue then
      throw new java.io.IOException(s"bad value in $p (expected an integer from 0 to ${Int.MaxValue}): $v")
    v.toInt

  def hwBlockSize(hba: String, device: String): Int =
    val p = devDir(hba, device) / "attrib" / "hw_block_size"
    positiveInt(p)

  def hwMaxSectors(hba: String, device: String): Int =
    val p = devDir(hba, device) / "attrib" / "hw_max_sectors"
    positiveInt(p)

  /** The `Size:` field of `info`, found as `tcmu_cfgfs_dev_get_info_u64` does: " Size: " then an unsigned integer. */
  def size(hba: String, device: String): Long =
    val p = devDir(hba, device) / "info"
    val text = readText(p, "a ' Size: <bytes>' field")
    val marker = " Size: "
    val idx = text.indexOf(marker)
    if idx < 0 then
      throw new java.io.IOException(s"cannot find \"$marker\" in $p (expected a Size field): '${text.trim}'")
    val digits = text.substring(idx + marker.length).takeWhile(_.isDigit)
    if digits.isEmpty then
      throw new java.io.IOException(s"cannot parse the Size field in $p (expected an unsigned integer): '${text.trim}'")
    try java.lang.Long.parseUnsignedLong(digits)
    catch case _: NumberFormatException =>
      throw new java.io.IOException(s"cannot parse the Size field in $p (expected an unsigned integer): '$digits'")

  def action(hba: String, device: String, name: String, value: Int): Unit =
    writeFile(devDir(hba, device) / "action" / name, value.toString)

  def control(hba: String, device: String): RingControl =
    new RingControl:
      /** `block_dev 1`, `reset_ring 1`, `block_dev 0` as libtcmu does. Without `block_dev` the kernel cannot
        * reset, so the reset is skipped. The device is unblocked even when `reset_ring` fails; that failure is
        * then rethrown.
        */
      def resetRing(): Unit =
        val blockDev = devDir(hba, device) / "action" / "block_dev"
        val blocked =
          try
            action(hba, device, "block_dev", 1)
            true
          catch case _: NoSuchFileException =>
            scribe.warn(s"$blockDev does not exist: not resetting the ring of $hba/$device")
            false
        if blocked then
          var failure: Throwable = null
          try action(hba, device, "reset_ring", 1)
          catch case NonFatal(t) =>
            scribe.error(s"reset_ring failed for $hba/$device", t)
            failure = t
          try action(hba, device, "block_dev", 0)
          catch case NonFatal(t) =>
            if failure == null then
              failure = t
            else
              failure.addSuppressed(t)
          if failure != null then
            throw failure

  private def uioDir(minor: Int): os.Path = uioClass / s"uio$minor"

  def uioName(minor: Int): Either[String, UioName] =
    UioName.parse(readText(uioDir(minor) / "name", "tcm-user/<hba>/<device>/<subtype>/<cfgstring>").trim)

  def mapSize(minor: Int): Long =
    readLong(uioDir(minor) / "maps" / "map0" / "size", 16, "a hexadecimal size")

  def uioDevicePath(minor: Int): os.Path = dev / s"uio$minor"

  /** Every `uioN` whose name parses as a tcm-user device. */
  def scanUio(): List[(Int, UioName)] =
    if !os.isDir(uioClass) then
      Nil
    else
      os.list(uioClass).toList.flatMap: p =>
        val n = p.last
        if n.startsWith("uio") && n.drop(3).nonEmpty && n.drop(3).forall(_.isDigit) && os.isFile(p / "name") then
          val minor = n.drop(3).toInt
          Try(uioName(minor)).fold(
            { e =>
              scribe.warn(s"skipping $n: ${e.getMessage}")
              None
            },
            _.toOption.map(minor -> _))
        else
          None

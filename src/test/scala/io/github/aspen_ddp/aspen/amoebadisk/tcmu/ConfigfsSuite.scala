package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ListBuffer

class ConfigfsSuite extends AnyFunSuite with Matchers:

  // Written from libtcmu's parser expectations (" Size: " then an unsigned integer): the kernel source,
  // target_core_user.c, is not available locally.
  private val infoText =
    "Status: ACTIVATED  Max Data Area: 8MB  Config: aspen/vd1  Size: 8388608  MaxDataAreaMB: 8  " +
      "DataPagesPerBlk: 1\n"

  // Note: the seeded files below model configfs, where every attribute file pre-exists.
  private class Tree:
    val root = os.temp.dir()
    val core = root / "core"
    val uio = root / "uio"
    val dev = root / "dev"
    os.makeDir.all(core)
    os.makeDir.all(uio)
    os.makeDir.all(dev)

    def devDir(hba: String = "30", device: String = "vd1"): os.Path = core / s"user_$hba" / device

    def configfsDev(hba: String = "30", device: String = "vd1"): os.Path =
      val d = devDir(hba, device)
      os.makeDir.all(d / "attrib")
      os.makeDir.all(d / "action")
      os.write(d / "attrib" / "hw_block_size", "512\n")
      os.write(d / "attrib" / "hw_max_sectors", "128\n")
      os.write(d / "info", infoText)
      d

    def uioDev(minor: Int, name: String, mapSize: String = "0x800000\n"): Unit =
      val d = uio / s"uio$minor"
      os.makeDir.all(d / "maps" / "map0")
      os.write(d / "name", name + "\n")
      os.write(d / "maps" / "map0" / "size", mapSize)

    def configfs = new Configfs(core, uio, dev)

    def recording(failOn: Set[String] = Set.empty, missing: Set[String] = Set.empty)
        : (Configfs, ListBuffer[(os.Path, String)]) =
      val log = ListBuffer.empty[(os.Path, String)]
      val c = new Configfs(core, uio, dev):
        override protected def writeFile(path: os.Path, value: String): Unit =
          log += ((path, value))
          if missing.contains(path.last) then
            throw new java.nio.file.NoSuchFileException(path.toString)
          if failOn.contains(path.last + " " + value) then
            throw new java.io.IOException("injected " + path.last)
      (c, log)

  test("reads block size, max sectors, and info Size"):
    val t = Tree()
    t.configfsDev()
    val c = t.configfs
    c.hwBlockSize("30", "vd1") should be (512)
    c.hwMaxSectors("30", "vd1") should be (128)
    c.size("30", "vd1") should be (8388608L)

  test("size accepts Size as the last field of info"):
    val t = Tree()
    val d = t.configfsDev()
    os.write.over(d / "info", "Status: ACTIVATED  Config: x  Size: 4096\n")
    t.configfs.size("30", "vd1") should be (4096L)

  test("missing info Size names the path"):
    val t = Tree()
    val d = t.configfsDev()
    os.write.over(d / "info", "Status: ACTIVATED  Config: aspen/vd1\n")
    val e = intercept[Exception](t.configfs.size("30", "vd1"))
    e.getMessage should include ((d / "info").toString)
    e.getMessage should include ("Size")

  test("unreadable attribute names the path"):
    val t = Tree()
    val d = t.configfsDev()
    os.remove(d / "attrib" / "hw_block_size")
    val e = intercept[Exception](t.configfs.hwBlockSize("30", "vd1"))
    e.getMessage should include ((d / "attrib" / "hw_block_size").toString)

  test("non-numeric attribute names the path"):
    val t = Tree()
    val d = t.configfsDev()
    os.write.over(d / "attrib" / "hw_max_sectors", "zzz\n")
    val e = intercept[Exception](t.configfs.hwMaxSectors("30", "vd1"))
    e.getMessage should include ((d / "attrib" / "hw_max_sectors").toString)

  test("action writes the value to action/<name>"):
    val t = Tree()
    val d = t.configfsDev()
    os.write(d / "action" / "block_dev", "")
    t.configfs.action("30", "vd1", "block_dev", 1)
    os.read(d / "action" / "block_dev").trim should be ("1")

  test("resetRing writes block_dev, reset_ring, block_dev in order"):
    val t = Tree()
    val d = t.devDir() / "action"
    val (c, log) = t.recording()
    c.control("30", "vd1").resetRing()
    log.toList should be (List((d / "block_dev", "1"), (d / "reset_ring", "1"), (d / "block_dev", "0")))

  test("resetRing unblocks even when reset_ring fails, then reports the failure"):
    val t = Tree()
    val d = t.devDir() / "action"
    val (c, log) = t.recording(failOn = Set("reset_ring 1"))
    val e = intercept[java.io.IOException](c.control("30", "vd1").resetRing())
    e.getMessage should include ("reset_ring")
    log.toList should be (List((d / "block_dev", "1"), (d / "reset_ring", "1"), (d / "block_dev", "0")))

  test("resetRing is skipped when block_dev does not exist"):
    val t = Tree()
    val d = t.devDir() / "action"
    val (c, log) = t.recording(missing = Set("block_dev"))
    c.control("30", "vd1").resetRing()
    log.toList should be (List((d / "block_dev", "1")))

  test("resetRing against the real files leaves block_dev at 0"):
    val t = Tree()
    val d = t.configfsDev()
    os.write(d / "action" / "block_dev", "")
    os.write(d / "action" / "reset_ring", "")
    t.configfs.control("30", "vd1").resetRing()
    os.read(d / "action" / "block_dev").trim should be ("0")
    os.read(d / "action" / "reset_ring").trim should be ("1")

  test("uio name with slashes in cfgstring parses"):
    UioName.parse("tcm-user/30/vd1/aspen/my/disk") should be (Right(UioName("30", "vd1", "aspen/my/disk")))
    val n = UioName.parse("tcm-user/30/vd1/aspen/vd1")
    n should be (Right(UioName("30", "vd1", "aspen/vd1")))
    n.map(_.subtype) should be (Right("aspen"))

  test("uio name rejects malformed strings"):
    UioName.parse("tcm-user/30/vd1").isLeft should be (true)
    UioName.parse("tcm-user/30/vd1/aspen").isLeft should be (true)
    UioName.parse("tcm-user/30/vd1//vd1").isLeft should be (true)
    UioName.parse("other/30/vd1/aspen/x").isLeft should be (true)
    UioName.parse("").isLeft should be (true)

  test("uioName reads the sysfs name file"):
    val t = Tree()
    t.uioDev(3, "tcm-user/30/vd1/aspen/vd1")
    t.configfs.uioName(3) should be (Right(UioName("30", "vd1", "aspen/vd1")))

  test("uioName of a missing device is an error naming the path"):
    val t = Tree()
    val e = intercept[Exception](t.configfs.uioName(9))
    e.getMessage should include ((t.uio / "uio9" / "name").toString)

  test("mapSize parses hex"):
    val t = Tree()
    t.uioDev(0, "tcm-user/30/vd1/aspen/vd1", "0x1f00000\n")
    t.configfs.mapSize(0) should be (0x1f00000L)

  test("mapSize rejects non-hex content naming the path"):
    val t = Tree()
    t.uioDev(0, "tcm-user/30/vd1/aspen/vd1", "bogus\n")
    val e = intercept[Exception](t.configfs.mapSize(0))
    e.getMessage should include ((t.uio / "uio0" / "maps" / "map0" / "size").toString)

  test("uioDevicePath is /dev/uioN"):
    val t = Tree()
    t.configfs.uioDevicePath(4) should be (t.dev / "uio4")

  test("scanUio returns only tcm-user devices"):
    val t = Tree()
    t.uioDev(0, "tcm-user/30/vd1/aspen/vd1")
    t.uioDev(1, "someother-driver")
    t.uioDev(2, "tcm-user/31/vd2/aspen/vd2")
    os.makeDir.all(t.uio / "notuio")
    os.makeDir.all(t.uio / "uio7") // no name file
    t.configfs.scanUio().sortBy(_._1) should be (List(
      (0, UioName("30", "vd1", "aspen/vd1")),
      (2, UioName("31", "vd2", "aspen/vd2"))))

  test("scanUio skips a device whose name cannot be read"):
    val t = Tree()
    t.uioDev(0, "tcm-user/30/vd1/aspen/vd1")
    t.uioDev(1, "tcm-user/31/vd2/aspen/vd2")
    os.remove(t.uio / "uio1" / "name")
    os.makeDir(t.uio / "uio1" / "name") // a directory where the name file is expected
    t.configfs.scanUio() should be (List((0, UioName("30", "vd1", "aspen/vd1"))))

  test("the default writeFile to a missing attribute throws NoSuchFileException and creates nothing"):
    val t = Tree()
    val d = t.devDir() / "action"
    os.makeDir.all(d)
    intercept[java.nio.file.NoSuchFileException](t.configfs.action("30", "vd1", "block_dev", 1))
    os.exists(d / "block_dev") should be (false)
    // and resetRing therefore skips instead of failing
    t.configfs.control("30", "vd1").resetRing()
    os.list(d) should be (Nil)

  test("hardware attributes outside 1..Int.MaxValue are rejected naming path and value"):
    val t = Tree()
    val d = t.configfsDev()
    for bad <- List("0", "-4", "4294967296") do
      os.write.over(d / "attrib" / "hw_block_size", bad + "\n")
      val e = intercept[Exception](t.configfs.hwBlockSize("30", "vd1"))
      e.getMessage should include ((d / "attrib" / "hw_block_size").toString)
      e.getMessage should include (bad)

  // Port groups: the target root is core / os.up, i.e. t.root.
  private def addGroup(t: Tree, name: String, id: Int, members: String, preferred: String = "0\n"): os.Path =
    val g = t.devDir() / "alua" / name
    os.makeDir.all(g)
    os.write.over(g / "tg_pt_gp_id", s"$id\n")
    os.write.over(g / "preferred", preferred)
    os.write.over(g / "implicit_trans_secs", "15\n")
    os.write.over(g / "members", members)
    g

  private def addPort(t: Tree, wwn: String, tpgt: Int, indx: Int, proto: Int, enable: String): Unit =
    val tpg = t.root / "iscsi" / wwn / s"tpgt_$tpgt"
    val stats = tpg / "lun" / "lun_0" / "statistics"
    os.makeDir.all(stats / "scsi_port")
    os.makeDir.all(stats / "scsi_transport")
    os.write.over(tpg / "enable", enable)
    os.write.over(stats / "scsi_port" / "indx", s"$indx\n\u0000")
    os.write.over(stats / "scsi_transport" / "proto_id", s"$proto\n")

  test("portGroups reads two groups sorted by id, one enabled"):
    val t = Tree()
    t.configfsDev()
    val wwn = "iqn.2003-01.org.aspen:vd1-a.b"
    addPort(t, wwn, 1, 7, 5, "1\n")
    addPort(t, wwn, 2, 8, 5, "0\n")
    addGroup(t, "gB", 2, s"iSCSI/$wwn/tpgt_2/lun_0\n")
    addGroup(t, "gA", 1, s"iSCSI/$wwn/tpgt_1/lun_0\n\u0000", preferred = "1\n")
    val pgs = t.configfs.portGroups("30", "vd1")
    pgs.all should be (List(
      PortGroup("gA", 1, true, 15, List(TargetPort(7, 5, true))),
      PortGroup("gB", 2, false, 15, List(TargetPort(8, 5, false)))))
    pgs.local should be (Right((pgs.all.head, TargetPort(7, 5, true))))

  test("portGroups ignores default_tg_pt_gp and keeps a group with no members, never local"):
    val t = Tree()
    t.configfsDev()
    addGroup(t, "default_tg_pt_gp", 0, "")
    addGroup(t, "empty", 3, "")
    val pgs = t.configfs.portGroups("30", "vd1")
    pgs.all should be (List(PortGroup("empty", 3, false, 15, Nil)))
    pgs.local should be (Left("no port group has an enabled port"))

  test("portGroups of a device without an alua directory is empty"):
    val t = Tree()
    t.configfsDev()
    t.configfs.portGroups("30", "vd1") should be (PortGroups(Nil))

  test("portGroups names the members file when a line does not parse"):
    val t = Tree()
    t.configfsDev()
    val g = addGroup(t, "g", 1, "garbage\n")
    val e = intercept[java.io.IOException](t.configfs.portGroups("30", "vd1"))
    e.getMessage should include ((g / "members").toString)

  test("portGroups names a missing port file"):
    val t = Tree()
    t.configfsDev()
    addGroup(t, "g", 1, "iSCSI/w/tpgt_1/lun_0\n")
    val e = intercept[java.io.IOException](t.configfs.portGroups("30", "vd1"))
    e.getMessage should include ((t.root / "iscsi" / "w" / "tpgt_1" / "lun" / "lun_0" / "statistics" /
      "scsi_port" / "indx").toString)

  test("local with two groups that have enabled ports names both"):
    val t = Tree()
    t.configfsDev()
    addPort(t, "w", 1, 1, 5, "1\n")
    addPort(t, "w", 2, 2, 5, "1\n")
    addGroup(t, "gA", 1, "iSCSI/w/tpgt_1/lun_0\n")
    addGroup(t, "gB", 2, "iSCSI/w/tpgt_2/lun_0\n")
    val Left(msg) = t.configfs.portGroups("30", "vd1").local: @unchecked
    msg should include ("gA")
    msg should include ("gB")

  test("two enabled ports in one group are fine and the first is local"):
    val t = Tree()
    t.configfsDev()
    addPort(t, "w", 1, 4, 5, "1\n")
    addPort(t, "w", 2, 9, 5, "1\n")
    addGroup(t, "g", 1, "iSCSI/w/tpgt_1/lun_0\niSCSI/w/tpgt_2/lun_0\n")
    val pgs = t.configfs.portGroups("30", "vd1")
    pgs.local.map(_._2) should be (Right(TargetPort(4, 5, true)))

  test("FakeTcmuKernel.addPortGroup is read back by portGroups"):
    val k = FakeTcmuKernel()
    try
      k.addDevice(0, "vd1", "aspen/vd1", 8388608L)
      k.addPortGroup(0, "a", 1, 1, 11, true)
      k.addPortGroup(0, "b", 2, 2, 12, false)
      k.configfs.portGroups("1", "vd1").all.map(g => (g.id, g.ports.map(p => (p.relativeId, p.enabled)))) should be (
        List((1, List((11, true))), (2, List((12, false)))))
    finally k.cleanup()

package org.aspen_ddp.aspen.amoebafs.cmdline

import org.aspen_ddp.aspen.cmdline.CommandLineProgramTests

class MainSuite extends CommandLineProgramTests:

  programTests(Main)

  test("the commands are serve, create and list"):
    Main.Commands.map(_.name) shouldBe List("serve", "create", "list")

  test("serve takes a filesystem name, an export table and a network cache directory"):
    val parsed = parseClientCommand(Main, "serve", "--exports", "/tmp/e", "--network-cache-dir", "/tmp/nc", "myfs")
      .getOrElse(fail("serve did not parse"))
    parsed.fsName shouldBe "myfs"
    parsed.exportsFile shouldBe Some(os.Path("/tmp/e"))
    parsed.client.networkCacheDir shouldBe Some(os.Path("/tmp/nc"))

  test("create takes a filesystem name and a pool name"):
    val parsed = parseClientCommand(Main, "create", "myfs", "mypool").getOrElse(fail("create did not parse"))
    parsed.fsName shouldBe "myfs"
    parsed.poolName shouldBe "mypool"

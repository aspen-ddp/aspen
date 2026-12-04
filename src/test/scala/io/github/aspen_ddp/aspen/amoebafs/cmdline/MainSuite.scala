package io.github.aspen_ddp.aspen.amoebafs.cmdline

import io.github.aspen_ddp.aspen.cmdline.CommandLineProgramTests

class MainSuite extends CommandLineProgramTests:

  programTests(Main)

  test("the commands are serve, create, list, and those for directory settings"):
    Main.Commands.map(_.name) shouldBe List("serve", "create", "list", "set-allocator", "set-implementation",
      "show-allocator", "show-implementation")

  test("serve takes a filesystem name, an export table and a network cache directory"):
    val parsed = parseClientCommand(Main, "serve", "--exports", "/tmp/e", "--network-cache-dir", "/tmp/nc", "myfs")
      .getOrElse(fail("serve did not parse"))
    parsed.fsName shouldBe "myfs"
    parsed.exportsFile shouldBe Some(os.Path("/tmp/e"))
    parsed.client.networkCacheDir shouldBe Some(os.Path("/tmp/nc"))

  test("create takes a filesystem name, an allocator, and optional ones for inodes, directories and data"):
    val plain = parseClientCommand(Main, "create", "myfs", "fast").getOrElse(fail("create did not parse"))
    plain.fsName shouldBe "myfs"
    plain.allocator shouldBe "fast"
    List(plain.inodeAllocator, plain.directoryAllocator, plain.dataAllocator) shouldBe List(None, None, None)

    val all = parseClientCommand(Main, "create", "--inode", "i", "--directory", "d", "--data", "c", "myfs", "fast")
      .getOrElse(fail("create did not parse"))
    all.allocator shouldBe "fast"
    List(all.inodeAllocator, all.directoryAllocator, all.dataAllocator) shouldBe List(Some("i"), Some("d"), Some("c"))

    parseClientCommand(Main, "create", "myfs") shouldBe None

  test("set-allocator takes an allocator for inodes, directories and data"):
    val parsed = parseClientCommand(Main, "set-allocator", "--inode", "i", "--directory", "d", "--data", "none", "myfs",
      "/foo").getOrElse(fail("set-allocator did not parse"))
    parsed.fsName shouldBe "myfs"
    parsed.path shouldBe "/foo"
    parsed.inodeAllocator shouldBe Some("i")
    parsed.directoryAllocator shouldBe Some("d")
    parsed.dataAllocator shouldBe Some("none")
    parsed.fileImplementation shouldBe None
    parsed.directoryImplementation shouldBe None

  test("set-implementation takes an implementation for files and directories"):
    val parsed = parseClientCommand(Main, "set-implementation", "--file", "simple", "--directory", "none", "myfs",
      "/foo").getOrElse(fail("set-implementation did not parse"))
    parsed.fsName shouldBe "myfs"
    parsed.path shouldBe "/foo"
    parsed.fileImplementation shouldBe Some("simple")
    parsed.directoryImplementation shouldBe Some("none")
    parsed.directoryAllocator shouldBe None

  test("each option of the set commands is enough, and one is required"):
    for (command, options) <- List("set-allocator" -> List("--inode", "--directory", "--data"),
                                   "set-implementation" -> List("--file", "--directory")) do
      parseClientCommand(Main, command, "myfs", "/foo") shouldBe None
      for option <- options do
        withClue(s"$command $option: "):
          parseClientCommand(Main, command, option, "x", "myfs", "/foo") should not be empty

  test("the show commands take a filesystem name and a path"):
    for command <- List("show-allocator", "show-implementation") do
      val parsed = parseClientCommand(Main, command, "myfs", "/foo").getOrElse(fail(s"$command did not parse"))
      parsed.fsName shouldBe "myfs"
      parsed.path shouldBe "/foo"

  test("the help of set-allocator explains none"):
    val help = Main.helpRequest(Seq("set-allocator", "--help")).get
    help should include("none")
    help should include("cannot be removed from /")

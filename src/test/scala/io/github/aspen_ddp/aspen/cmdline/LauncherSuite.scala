package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** Runs the launcher script from a stand-in repository, whose classpath cache is fresh so it never starts sbt, with a
  * stand-in java that prints how it was called.
  */
class LauncherSuite extends AnyFunSuite with Matchers:

  private val aspenMain = "io.github.aspen_ddp.aspen.cmdline.Main"
  private val amoebafsMain = "io.github.aspen_ddp.aspen.amoebafs.cmdline.Main"
  private val amoebaDiskMain = "io.github.aspen_ddp.aspen.amoebadisk.cmdline.Main"

  private case class Launch(exitCode: Int, cwd: String, mainClass: String, args: List[String])

  private class Sandbox(val dir: os.Path):
    val repo: os.Path = dir / "repo"
    val bin: os.Path = dir / "bin"
    private val jdk = dir / "jdk"

    os.makeDir.all(bin)
    os.makeDir.all(repo / "classes")
    os.symlink(repo / "amoebafs", os.rel / "aspen")
    os.symlink(repo / "amoeba-disk", os.rel / "aspen")
    os.write(repo / "target" / "aspen-classpath", (repo / "classes").toString, createFolders = true)
    os.makeDir.all(jdk / "bin")

    // A child process writes the two executables. A process another suite forks while this one has them open for
    // writing would inherit the descriptor, and running them would then fail with "Text file busy".
    os.proc("bash", "-c", "cp \"$1\" \"$2\" && cat > \"$3\" && chmod 755 \"$2\" \"$3\"", "setup",
      os.pwd / "aspen", repo / "aspen", jdk / "bin" / "java").call(
      stdin = "#!/bin/bash\nprintf '%s\\n' \"$PWD\" \"$@\"\nexit ${FAKE_RC:-0}\n")

    def launch(command: os.Path, args: Seq[String] = Nil, cwd: os.Path = dir, rc: Int = 0): Launch =
      val r = os.proc(command, args).call(cwd = cwd, check = false, mergeErrIntoOut = true,
        env = Map("JAVA_HOME" -> jdk.toString, "FAKE_RC" -> rc.toString, "ASPEN_COMPILE" -> ""))
      val lines = r.out.lines().toList
      withClue(s"launcher output: $lines\n"):
        val cp = lines.indexOf("-cp")
        cp should be > 0
        Launch(r.exitCode, lines.head, lines(cp + 2), lines.drop(cp + 3))

  private def withSandbox(fn: Sandbox => Unit): Unit =
    // The real path, as the launched process reports its working directory, in case the temp directory is a link
    val dir = os.Path(os.temp.dir(prefix = "aspen-launcher", deleteOnExit = false).toNIO.toRealPath())
    try
      fn(Sandbox(dir))
    finally
      os.remove.all(dir)

  test("each name runs its own program"):
    withSandbox: s =>
      s.launch(s.repo / "aspen").mainClass shouldBe aspenMain
      s.launch(s.repo / "amoebafs").mainClass shouldBe amoebafsMain
      s.launch(s.repo / "amoeba-disk").mainClass shouldBe amoebaDiskMain

  test("a link of another name runs the program it points to"):
    withSandbox: s =>
      os.symlink(s.bin / "vd", s.repo / "amoeba-disk")
      os.symlink(s.bin / "other", s.repo / "aspen")
      os.symlink(s.bin / "amoeba-disk", s.repo / "aspen")
      s.launch(s.bin / "vd").mainClass shouldBe amoebaDiskMain
      s.launch(s.bin / "other").mainClass shouldBe aspenMain
      s.launch(s.bin / "amoeba-disk").mainClass shouldBe amoebaDiskMain

  test("arguments, the working directory and the exit status pass through"):
    withSandbox: s =>
      val r = s.launch(s.repo / "amoeba-disk", Seq("a b", "rel/path"), cwd = s.bin, rc = 7)
      r.exitCode shouldBe 7
      r.cwd shouldBe s.bin.toString
      r.args shouldBe List("a b", "rel/path")

  test("the repository's amoebafs and amoeba-disk are links to aspen"):
    os.readLink(os.pwd / "amoebafs") shouldBe os.rel / "aspen"
    os.readLink(os.pwd / "amoeba-disk") shouldBe os.rel / "aspen"

package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.OutputStream

/** The help and parser tests every program built on CommandLineProgram must pass, for its suite to mix in and register
  * with programTests.
  */
trait CommandLineProgramTests extends AnyFunSuite with Matchers:

  /** Temp trees created by the current test, removed by withTempDir. */
  protected def withTempDir[T](prefix: String)(fn: os.Path => T): T =
    val dir = os.temp.dir(prefix = prefix, deleteOnExit = false)
    try
      fn(dir)
    finally
      os.remove.all(dir)

  /** Creates an empty file and returns its path as a command-line argument */
  protected def emptyFile(p: os.Path): String =
    os.write(p, "")
    p.toString

  /** Parses a command given `--config` naming a client config file, which exists and is empty */
  protected def parseClientCommand[A <: ProgramArgs[A]](program: CommandLineProgram[A], cmd: String,
                                                        args: String*): Option[A] =
    withTempDir("parse-cmd"): dir =>
      val cfg = emptyFile(dir / "aspen-client-config.yaml")
      Console.withErr(OutputStream.nullOutputStream()):
        program.buildParser.parse(Seq(cmd, "--config", cfg) ++ args, program.emptyArgs)

  /** `withoutClientConfig` names the commands that take no client config. */
  protected def programTests[A <: ProgramArgs[A]](program: CommandLineProgram[A],
                                                  withoutClientConfig: Set[String] = Set.empty): Unit =

    test("every command's help names that command in its usage line"):
      program.Commands.foreach: c =>
        val help = program.helpRequest(Seq(c.name, "--help")).getOrElse(
          fail(s"no help for command '${c.name}'"))
        withClue(s"command '${c.name}':\n$help\n"):
          help should include(s"Usage: ${program.programName} ${c.name}")
          help should include(c.description)

    test("a command's help describes only that command"):
      // The point of the feature: "aspen show-pool --help" must not spill the other
      // commands. Compared as whole lines rather than substrings, because a description is
      // rendered on a line of its own and because both names and descriptions overlap as
      // substrings -- "show-device" is a prefix of "show-device-set", and so is its
      // description.
      program.Commands.foreach: c =>
        val help = program.helpRequest(Seq(c.name, "--help")).get
        val lines = help.linesIterator.map(_.trim).toSet

        withClue(s"'${c.name}' help:\n$help\n"):
          lines should contain(c.description)
          // "Commands:" heads the top-level listing; a command's own help must not carry one.
          lines should not contain "Commands:"

          program.Commands.filter(_.name != c.name).foreach: other =>
            withClue(s"leaked '${other.name}': "):
              lines should not contain other.description

    test("top-level help lists every command with its description"):
      val help = program.helpRequest(Seq("--help")).getOrElse(fail("no top-level help"))
      program.Commands.foreach: c =>
        help should include(c.name)
        help should include(c.description)

    test("top-level help points at the per-command help"):
      program.helpRequest(Seq("--help")).get should include(s"${program.programName} <command> --help")

    test("an unrecognized command falls back to the top-level help"):
      val help = program.helpRequest(Seq("bogus", "--help")).getOrElse(fail("no fallback help"))
      help should include(s"Run '${program.programName} <command> --help'")

    test("command names are unique"):
      // The table is keyed by name for both dispatch and help, so a duplicate would shadow.
      val names = program.Commands.map(_.name)
      names.distinct.size shouldBe names.size

    test("the client commands, and only they, take --config and --bootstrap-host"):
      program.Commands.foreach: c =>
        val help = program.helpRequest(Seq(c.name, "--help")).get
        withClue(s"command '${c.name}':\n$help\n"):
          if withoutClientConfig.contains(c.name) then
            help should not include "--bootstrap-host"
            // Not --system: aspen bootstrap takes one, naming the system it saves the config as
            help should not include "--config <file>"
          else
            help should include("--bootstrap-host")
            help should include("--config <file>")
            help should include("--system <name>")

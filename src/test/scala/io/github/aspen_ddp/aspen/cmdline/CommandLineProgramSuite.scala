package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayOutputStream
import scala.collection.mutable

class CommandLineProgramSuite extends AnyFunSuite with Matchers:

  private case class DemoArgs(mode: String = "", client: ClientArgs = ClientArgs()) extends ProgramArgs[DemoArgs]:
    def withMode(mode: String): DemoArgs = copy(mode = mode)
    def withClient(client: ClientArgs): DemoArgs = copy(client = client)

  private class Demo extends CommandLineProgram[DemoArgs]("demo"):
    private val started = mutable.ListBuffer[String]()
    def ran: List[String] = started.toList

    def emptyArgs: DemoArgs = DemoArgs()

    private def command(name: String)(body: => Int): Command[DemoArgs] =
      Command(name, s"The $name command", _ => Nil, _ => { started += name; body })

    val Commands: List[Command[DemoArgs]] = List(
      command("one")(0),
      command("two")(7),
      command("known")(throw ConfigError("bad")),
      command("bug")(throw IllegalStateException("bug")))

  /** Runs `args` and returns the exit code and what was printed to stdout and stderr */
  private def execute(demo: Demo, args: String*): (Int, String, String) =
    val out = ByteArrayOutputStream()
    val err = ByteArrayOutputStream()
    val rc = Console.withOut(out)(Console.withErr(err)(demo.execute(args)))
    (rc, out.toString.trim, err.toString.trim)

  test("execute runs the named command's own handler and returns its exit code"):
    val demo = Demo()
    execute(demo, "two")._1 shouldBe 7
    demo.ran shouldBe List("two")

  test("execute strips global flags and reports a bad one as an error"):
    val saved = GlobalOptions.current
    try
      val demo = Demo()
      execute(demo, "--log-level=warn", "two", "--no-slow-op-reports")._1 shouldBe 7
      demo.ran shouldBe List("two")
      val (rc, out, _) = execute(demo, "one", "--slow-op-threshold=soon")
      rc shouldBe 1
      out should (startWith("Error:") and include("--slow-op-threshold"))
      demo.ran shouldBe List("two")
    finally GlobalOptions.current = saved

  test("the top level help lists the global flags"):
    execute(Demo(), "--help")._2 should (include("--log-level") and include("--slow-op-threshold") and
      include("--no-slow-op-reports"))

  test("execute answers --help without running the command"):
    val demo = Demo()
    val (rc, out, _) = execute(demo, "one", "--help")
    rc shouldBe 0
    out should include("Usage: demo one")
    demo.ran shouldBe empty

  test("execute reports no command and an unknown command as usage errors"):
    val demo = Demo()
    val (noCommand, _, noCommandErr) = execute(demo)
    noCommand shouldBe 1
    noCommandErr should include("Invalid command")
    val (unknown, _, unknownErr) = execute(demo, "bogus")
    unknown shouldBe 1
    unknownErr should include("bogus")
    demo.ran shouldBe empty

  test("execute reports an expected failure as one line"):
    val (rc, out, _) = execute(Demo(), "known")
    rc shouldBe 1
    out shouldBe "Error: bad"

  test("execute lets an unexpected exception through"):
    intercept[IllegalStateException](execute(Demo(), "bug")).getMessage shouldBe "bug"

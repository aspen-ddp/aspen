package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.matching.Regex

/** Keeps `aspen`, `amoebafs` and `amoeba-disk` separable. AmoebaFS and amoeba-disk will move to their own repositories,
  * so they may use only the toolkit in `cmdline`, `client` and `common`, and nothing in Aspen may use them. Comments
  * are skipped.
  */
class ProgramBoundarySuite extends AnyFunSuite with Matchers:
  private val root = os.pwd / "src" / "main" / "scala" / "io" / "github" / "aspen_ddp" / "aspen"
  private val aspenProgram = Set(root / "cmdline" / "Main.scala", root / "cmdline" / "AspenArgs.scala")

  /** Any use of these packages, by full name or in a braced import, which may span lines */
  private def packages(names: String*): Regex =
    val any = names.mkString("|")
    raw"\baspen\.(\{[^}]*\b)?($any)\b".r

  // A wildcard import of the toolkit's package brings in aspen's own Main
  private val aspenProgramUse = raw"\baspen\.cmdline\.(\*|\{[^}]*(\*|\b(Main|AspenArgs)\b)|Main\b|AspenArgs\b)".r
  // The toolkit shares a package with the aspen program, so it could use these without an import
  private val aspenProgramName = raw"\b(Main|AspenArgs|HostNetworkBridge)\b".r

  private def sources(dir: os.Path): Seq[os.Path] = os.walk(dir).filter(_.ext == "scala")

  /** The number and text of each line on which a forbidden use ends, ignoring comment lines */
  private def usesIn(text: String, forbidden: Regex*): Seq[(Int, String)] =
    val lines = text.linesIterator.map: line =>
      val t = line.trim
      if t.startsWith("//") || t.startsWith("*") || t.startsWith("/*") then "" else line
    .toVector
    val code = lines.mkString("\n")
    forbidden.flatMap(_.findAllMatchIn(code)).map(m => code.take(m.end).count(_ == '\n')).distinct.sorted
      .map(n => (n + 1, lines(n).trim))

  private def uses(files: Seq[os.Path], forbidden: Regex*): Seq[String] =
    files should not be empty
    for
      file <- files
      (n, line) <- usesIn(os.read(file), forbidden*)
    yield s"${file.relativeTo(root)}:$n: $line"

  test("the scan finds every form of use and ignores comments"):
    val server = packages("server")
    usesIn("import io.github.aspen_ddp.aspen.server.Host", server).map(_._1) shouldBe Seq(1)
    usesIn("import io.github.aspen_ddp.aspen.{\n  client,\n  server\n}", server).map(_._1) shouldBe Seq(3)
    usesIn("// io.github.aspen_ddp.aspen.server\n/** aspen.server */\n * aspen.server", server) shouldBe empty
    usesIn("import io.github.aspen_ddp.aspen.{client}\nval server = 1", server) shouldBe empty

    usesIn("import io.github.aspen_ddp.aspen.cmdline.*", aspenProgramUse).map(_._1) shouldBe Seq(1)
    usesIn("import io.github.aspen_ddp.aspen.cmdline.{\n  Command,\n  Main as M\n}", aspenProgramUse).map(_._1) shouldBe Seq(3)
    usesIn("import io.github.aspen_ddp.aspen.cmdline.{Command, CommandLineProgram}\nobject Main", aspenProgramUse) shouldBe empty

    usesIn("val p = Main.DefaultDataPort", aspenProgramName).map(_._1) shouldBe Seq(1)

  test("the command line toolkit uses no server, AmoebaFS or amoeba-disk code, nor the aspen program"):
    uses(sources(root / "cmdline").filterNot(aspenProgram), packages("server", "amoebafs", "amoebadisk"),
      aspenProgramName) shouldBe empty

  test("AmoebaFS uses no server or amoeba-disk code, nor the aspen program"):
    uses(sources(root / "amoebafs"), packages("server", "amoebadisk"), aspenProgramUse) shouldBe empty

  test("amoeba-disk uses no server or AmoebaFS code, nor the aspen program"):
    uses(sources(root / "amoebadisk"), packages("server", "amoebafs"), aspenProgramUse) shouldBe empty

  test("nothing else in Aspen uses AmoebaFS or amoeba-disk code"):
    val others = sources(root).filterNot(f => f.startsWith(root / "amoebafs") || f.startsWith(root / "amoebadisk"))
    uses(others, packages("amoebafs", "amoebadisk")) shouldBe empty

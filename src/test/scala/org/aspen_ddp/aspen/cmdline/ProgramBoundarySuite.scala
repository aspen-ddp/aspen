package org.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.matching.Regex

/** Keeps `aspen`, `amoebafs` and `vdisk` separable. AmoebaFS and vdisk will move to their own repositories, so they may
  * use only the toolkit in `cmdline`, `client` and `common`, and nothing in Aspen may use them. Comments are skipped.
  */
class ProgramBoundarySuite extends AnyFunSuite with Matchers:
  private val root = os.pwd / "src" / "main" / "scala" / "org" / "aspen_ddp" / "aspen"
  private val aspenProgram = Set(root / "cmdline" / "Main.scala", root / "cmdline" / "AspenArgs.scala")
  // A wildcard import of the toolkit's package brings in aspen's own Main
  private val aspenProgramUse = raw"\baspen\.cmdline\.(\*|\{.*\b(Main|AspenArgs)\b|Main\b|AspenArgs\b)".r

  private def sources(dir: os.Path): Seq[os.Path] = os.walk(dir).filter(_.ext == "scala")

  private def uses(files: Seq[os.Path], forbidden: Regex*): Seq[String] =
    files should not be empty
    for
      file <- files
      (line, n) <- os.read.lines(file).zipWithIndex
      trimmed = line.trim
      if !trimmed.startsWith("//") && !trimmed.startsWith("*") && !trimmed.startsWith("/*")
      if forbidden.exists(_.findFirstIn(line).isDefined)
    yield s"${file.relativeTo(root)}:${n + 1}: $trimmed"

  test("the command line toolkit uses no server, AmoebaFS or vdisk code"):
    uses(sources(root / "cmdline").filterNot(aspenProgram), raw"\baspen\.(server|amoebafs|vdisk)\b".r) shouldBe empty

  test("AmoebaFS uses no server or vdisk code, nor the aspen program"):
    uses(sources(root / "amoebafs"), raw"\baspen\.(server|vdisk)\b".r, aspenProgramUse) shouldBe empty

  test("vdisk uses no server or AmoebaFS code, nor the aspen program"):
    uses(sources(root / "vdisk"), raw"\baspen\.(server|amoebafs)\b".r, aspenProgramUse) shouldBe empty

  test("nothing else in Aspen uses AmoebaFS or vdisk code"):
    val others = sources(root).filterNot(f => f.startsWith(root / "amoebafs") || f.startsWith(root / "vdisk"))
    uses(others, raw"\baspen\.(amoebafs|vdisk)\b".r) shouldBe empty

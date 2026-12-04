package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CommandSupportSuite extends AnyFunSuite with Matchers:

  test("formatBytes renders sub-KiB values as integer bytes"):
    CommandSupport.formatBytes(0L) shouldBe "0 B"
    CommandSupport.formatBytes(512L) shouldBe "512 B"
    CommandSupport.formatBytes(1023L) shouldBe "1023 B"

  test("formatBytes renders KiB with one decimal"):
    CommandSupport.formatBytes(1024L) shouldBe "1.0 KiB"
    CommandSupport.formatBytes(1536L) shouldBe "1.5 KiB"

  test("formatBytes selects the largest fitting binary unit"):
    // 1.5 * 1024^4
    CommandSupport.formatBytes(1649267441664L) shouldBe "1.5 TiB"
    // 10 * 1024^4
    CommandSupport.formatBytes(10995116277760L) shouldBe "10.0 TiB"

  test("parseByteSize accepts plain counts and binary suffixes"):
    CommandSupport.parseByteSize("100G") shouldBe Right(107374182400L)
    CommandSupport.parseByteSize("4096") shouldBe Right(4096L)
    CommandSupport.parseByteSize("2k") shouldBe Right(2048L)
    CommandSupport.parseByteSize("1T") shouldBe Right(1099511627776L)

  test("parseByteSize rejects fractions, negatives, junk and overflow"):
    CommandSupport.parseByteSize("1.5G").isLeft shouldBe true
    CommandSupport.parseByteSize("-1").isLeft shouldBe true
    CommandSupport.parseByteSize("").isLeft shouldBe true
    CommandSupport.parseByteSize("G").isLeft shouldBe true
    CommandSupport.parseByteSize("9999999999T").isLeft shouldBe true

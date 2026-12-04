package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer

class DirectoryKeySuite extends AnyFunSuite with Matchers:
  import DirectoryKey.*

  private val names = (0 until 500).map(i => s"file-$i").toList :+ "" :+ "ünïcödé" :+ "z" * 255

  private def keyOf(group: Long, name: String): Key =
    val nb = name.getBytes("UTF-8")
    Key(ByteBuffer.allocate(8 + nb.length).putLong(group).put(nb).array())

  test("A key holds the name's group cookie and the name"):
    names.foreach: n =>
      entryName(entryKey(n)) should be (n)
      groupOf(entryKey(n)) should be (groupCookie(n))

  test("Group cookies are positive, leave the index bits clear and stay below 2^62"):
    names.foreach: n =>
      val g = groupCookie(n)
      g should be > 0L
      (g & (MaxGroupSize - 1)) should be (0L)
      (g | (MaxGroupSize - 1)) should be < (1L << 62)

  test("Keys sort by group cookie, then by name bytes"):
    val sorted = names.map(entryKey).sortWith((a, b) => ordering.compare(a, b) < 0)
    sorted.map(groupOf) should be (sorted.map(groupOf).sorted)
    ordering.compare(keyOf(1L << 8, "b"), keyOf(1L << 8, "a")) should be > 0
    ordering.compare(keyOf(1L << 8, "zz"), keyOf(2L << 8, "a")) should be < 0

  test("A group's key sorts below every entry of its group and above every earlier entry"):
    val g = 5L << IndexBits
    groupKey(g | 3) should be (groupKey(g))
    ordering.compare(groupKey(g), keyOf(g, "a")) should be < 0
    ordering.compare(groupKey(g), keyOf(g - MaxGroupSize, "ÿ" * 10)) should be > 0

  test("Cookies number a group's entries in key order and keep only those above the start"):
    val g = 7L << IndexBits
    val walk = List(keyOf(g, "a"), keyOf(g, "b"), keyOf(g, "c"), keyOf(g + MaxGroupSize, "a"))
    val fresh = CookieAssigner(0)
    walk.map(fresh(_)) should be (List(Some(g), Some(g | 1), Some(g | 2), Some(g + MaxGroupSize)))
    val resumed = CookieAssigner(g | 1)
    walk.map(resumed(_)) should be (List(None, None, Some(g | 2), Some(g + MaxGroupSize)))

  test("Entries past a group's limit get no cookie"):
    val g = 9L << IndexBits
    val assign = CookieAssigner(0)
    val cookies = (0 until MaxGroupSize + 2).map(i => assign(keyOf(g, f"n$i%04d")))
    cookies.flatten should be ((0 until MaxGroupSize).map(g | _.toLong))
    assign(keyOf(g + MaxGroupSize, "a")) should be (Some(g + MaxGroupSize))

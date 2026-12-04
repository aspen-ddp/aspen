package io.github.aspen_ddp.aspen.amoebadisk

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CleanCacheSuite extends AnyFunSuite with Matchers:

  private def arr(len: Int, v: Int): Array[Byte] = Array.fill(len)(v.toByte)

  private def shape(b: CleanBlock): List[(Int, List[Byte])] = b.pieces.toList.map((o, d) => (o, d.toList))

  test("merge keeps pieces sorted and replaces what it overlaps"):
    val b = CleanBlock.empty.merge(20, arr(10, 1)).merge(0, arr(10, 2)).merge(5, arr(20, 3))
    shape(b) should be (List((0, arr(5, 2).toList), (5, arr(20, 3).toList), (25, arr(5, 1).toList)))
    b.bytes should be (30L)

  test("merge inside a piece splits it"):
    val b = CleanBlock.empty.merge(0, arr(100, 1)).merge(10, arr(10, 2))
    b.pieces.map(_._1) should be (Vector(0, 10, 20))
    b.bytes should be (100L)

  test("mergeAll equals merging the pieces one by one, and a per-byte model"):
    val rnd = scala.util.Random(99)
    /** Sorted, non-overlapping pieces within 64 bytes, some of them adjacent */
    def randomPieces(v: Int): Vector[(Int, Array[Byte])] =
      val cuts = Vector.fill(8)(rnd.nextInt(65)).distinct.sorted
      cuts.zip(cuts.drop(1)).filter(_ => rnd.nextBoolean()).map((a, e) => (a, arr(e - a, v)))
    def paint(target: Array[Byte], pieces: Vector[(Int, Array[Byte])]): Array[Byte] =
      pieces.foreach((o, d) => System.arraycopy(d, 0, target, o, d.length))
      target
    for _ <- 0 until 2000 do
      val base = CleanBlock.empty.mergeAll(randomPieces(1)).mergeAll(randomPieces(2))
      val added = randomPieces(3)
      val expected = added.foldLeft(base)((b, p) => b.merge(p._1, p._2))
      val merged = base.mergeAll(added)
      shape(merged) should be (shape(expected))
      merged.bytes should be (expected.bytes)
      paint(new Array[Byte](64), merged.pieces) should be (paint(paint(new Array[Byte](64), base.pieces), added))
      merged.pieces.zip(merged.pieces.drop(1)).forall((p, q) => p._1 + p._2.length <= q._1) should be (true)

  test("mergeAll of nothing leaves the cache without an entry"):
    val c = CleanCache(1024)
    c.mergeAll(3, Vector.empty)
    c.mergeAll(3, Vector((0, Array.emptyByteArray)))
    c.get(3) should be (None)

  test("merged blocks accumulate in the cache"):
    val c = CleanCache(1024)
    c.merge(3, 0, arr(10, 1))
    c.merge(3, 10, arr(10, 2))
    c.get(3).map(_.bytes) should be (Some(20L))
    c.invalidate(3)
    c.get(3) should be (None)

  test("the cache holds no more than its byte bound"):
    val c = CleanCache(16384)
    c.merge(0, 0, arr(16384, 1))
    c.merge(1, 0, arr(16384, 2))
    (c.get(0).map(_.bytes).getOrElse(0L) + c.get(1).map(_.bytes).getOrElse(0L)) should be (16384L)

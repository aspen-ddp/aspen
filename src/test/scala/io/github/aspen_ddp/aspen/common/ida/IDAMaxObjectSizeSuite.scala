package io.github.aspen_ddp.aspen.common.ida

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class IDAMaxObjectSizeSuite extends AnyFunSuite with Matchers:

  private val idas: List[IDA] = List(
    Replication(3, 2),
    ReedSolomon(5, 3, 4),
    RandomAccessReedSolomon(5, 3, 4, 8),
    ReedSolomon(14, 10, 12))

  for ida <- idas do
    test(s"$ida maxObjectSize is the exact inverse of calculateEncodedSegmentLength"):
      val sizes = (ida.minSliceSize.toLong to ida.minSliceSize.toLong + 200).toList ++
        List(1000L, 4096L, 65535L, 1L << 20, 1L << 28, Int.MaxValue.toLong, Int.MaxValue.toLong * 4)

      sizes.foreach { s =>
        val n = ida.maxObjectSize(s)
        n should be >= 0
        ida.calculateEncodedSegmentLength(n).toLong should be <= s
        if n < Int.MaxValue then
          // A larger object either overflows the slice limit or exceeds the supported maximum
          val next = ida.calculateEncodedSegmentLength(n + 1).toLong
          val atCap = ida match
            case a: RandomAccessReedSolomon => n.toLong + 1 > Int.MaxValue - a.rowBytes
            case _ => false
          withClue(s"slice size $s, n=$n: ") { (next > s || atCap) should be (true) }
      }

  for ida <- idas do
    test(s"$ida encoding a maxObjectSize object produces slices within the slice limit"):
      List(ida.minSliceSize.toLong + 50, 1000L, 4096L, 1L << 20).foreach { s =>
        val n = ida.maxObjectSize(s)
        val content = Array.tabulate[Byte](n)(i => (i * 31 + 7).toByte)

        val slices = ida.encode(content)
        slices.foreach(slice => withClue(s"slice limit $s, n=$n: ") { slice.length.toLong should be <= s })

        val restored = ida.restoreArray(slices.zipWithIndex.take(ida.restoreThreshold).map((a, i) => (i.toByte, a)).toList)
        restored.toSeq should be (content.toSeq)

        // One byte more must not fit, unless the Int.MaxValue cap applies
        val over = ida.encode(new Array[Byte](n + 1))
        withClue(s"slice limit $s, n+1=${n + 1}: ") { over.map(_.length.toLong).max should be > s }
      }

  test("ReedSolomon(14,10,12) with a 1MiB slice limit rejects exactly 10MiB because of padding"):
    val ida = ReedSolomon(14, 10, 12)
    val limit = 1L << 20
    ida.maxObjectSize(limit) should be (10 * (1 << 20) - 1)
    ida.encode(new Array[Byte](10 * (1 << 20) - 1)).foreach(_.length.toLong should be (limit))
    ida.encode(new Array[Byte](10 * (1 << 20))).foreach(_.length.toLong should be (limit + 1))

  test("ReedSolomon(14,10,12).maxObjectSize(1000) == 9999"):
    ReedSolomon(14, 10, 12).maxObjectSize(1000) should be (9999)

  test("RandomAccessReedSolomon(5,3,4,8).maxObjectSize(16) == 2*24 - 8"):
    RandomAccessReedSolomon(5, 3, 4, 8).maxObjectSize(16) should be (2 * 24 - 8)

  test("RandomAccessReedSolomon maxObjectSize is capped at Int.MaxValue - rowBytes"):
    val ida = RandomAccessReedSolomon(5, 3, 4, 8)
    ida.maxObjectSize(Long.MaxValue) should be (Int.MaxValue - ida.rowBytes)

  test("Replication and ReedSolomon maxObjectSize are capped at Int.MaxValue"):
    Replication(3, 2).maxObjectSize(Long.MaxValue) should be (Int.MaxValue)
    ReedSolomon(5, 3, 4).maxObjectSize(Long.MaxValue) should be (Int.MaxValue)

  for ida <- idas do
    test(s"$ida minSliceSizeFor is the smallest slice limit admitting the desired object size"):
      val desired = List(0, 1, 2, 7, 8, 9, 10, 11, 23, 24, 25, 1000, 4095, 4096, 4097, 65536,
        10 * (1 << 20), 10 * (1 << 20) - 1, 10 * (1 << 20) + 1)

      desired.foreach { n =>
        val s = ida.minSliceSizeFor(n)
        withClue(s"desired=$n, minSliceSizeFor=$s: ") {
          s should be >= ida.minSliceSize.toLong
          ida.maxObjectSize(s) should be >= n
          // One byte less must not admit the object (or fall below the minimum slice size)
          if s - 1 >= ida.minSliceSize then
            ida.maxObjectSize(s - 1) should be < n
        }
      }

  test("minSliceSizeFor sizes a pool so objects of exactly 10MiB fit"):
    val tenMiB = 10 * (1 << 20)
    ReedSolomon(14, 10, 12).minSliceSizeFor(tenMiB) should be ((1L << 20) + 1)
    Replication(3, 2).minSliceSizeFor(tenMiB) should be (tenMiB.toLong)
    val rars = RandomAccessReedSolomon(14, 10, 12, 4096)
    rars.maxObjectSize(rars.minSliceSizeFor(tenMiB)) should be >= tenMiB

  test("minSliceSizeFor rejects invalid sizes"):
    an [IllegalArgumentException] should be thrownBy ReedSolomon(5, 3, 4).minSliceSizeFor(-1)
    an [IllegalArgumentException] should be thrownBy RandomAccessReedSolomon(5, 3, 4, 8).minSliceSizeFor(Int.MaxValue)

  test("minSliceSize values"):
    Replication(3, 2).minSliceSize should be (1)
    ReedSolomon(5, 3, 4).minSliceSize should be (1)
    RandomAccessReedSolomon(5, 3, 4, 8).minSliceSize should be (8)

  test("slice sizes below minSliceSize are rejected"):
    an [IllegalArgumentException] should be thrownBy Replication(3, 2).maxObjectSize(0)
    an [IllegalArgumentException] should be thrownBy ReedSolomon(5, 3, 4).maxObjectSize(0)
    an [IllegalArgumentException] should be thrownBy RandomAccessReedSolomon(5, 3, 4, 8).maxObjectSize(0)
    an [IllegalArgumentException] should be thrownBy RandomAccessReedSolomon(5, 3, 4, 8).maxObjectSize(7)

  for ida <- idas :+ Replication(5, 3) do
    test(s"$ida maxKVSliceSize is the largest limit whose union bound fits the slice limit"):
      // A union of parts each store checked within L - 1 bytes (its count varint is at least 1) totals at most
      // width / writeThreshold * (L - 1), and its own count varint adds at most 5 (transaction-requirements R16)
      def fits(m: Long, l: Long): Boolean = BigInt(ida.width) * (l - 1) + 5 * BigInt(ida.writeThreshold) <=
        BigInt(m) * ida.writeThreshold
      val sizes = (0L to 300L).toList ++ List(4096L, 16384L, 1L << 20, Int.MaxValue.toLong, Long.MaxValue / 64)
      sizes.foreach { m =>
        val l = ida.maxKVSliceSize(m)
        withClue(s"maxSliceSize $m, L=$l: ") {
          l should be >= 0L
          l should be <= m
          if l > 0 then fits(m, l) should be (true)
          l should be (math.max(0L, (BigInt(ida.writeThreshold) * (m - 4) / ida.width).toLong))
        }
      }

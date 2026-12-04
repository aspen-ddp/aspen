package io.github.aspen_ddp.aspen.common.ida

import java.nio.ByteBuffer

import io.github.aspen_ddp.aspen.common.DataBuffer
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.language.implicitConversions
import scala.util.Random

class AppendDeltaSuite extends AnyFunSuite with Matchers:

  import ReedSolomonSuite.segmentsFor

  private val Configs: List[IDA & AppendableIDA] = List(
    RandomAccessReedSolomon(1, 1, 1, 8),
    RandomAccessReedSolomon(3, 2, 2, 8),
    RandomAccessReedSolomon(3, 2, 3, 8),
    RandomAccessReedSolomon(4, 4, 4, 16),
    RandomAccessReedSolomon(5, 3, 4, 64),
    RandomAccessReedSolomon(5, 3, 4, 8),
    RandomAccessReedSolomon(8, 5, 6, 64),
    Replication(3, 2))

  private def rowBytesOf(ida: IDA): Int = ida match
    case a: RandomAccessReedSolomon => a.rowBytes
    case _ => 24

  private def bytes(n: Int, seed: Int): Array[Byte] =
    val a = new Array[Byte](n)
    new Random(seed).nextBytes(a)
    a

  /** Encodes initial, then applies each append's deltas to every slice */
  private def appendAll(ida: IDA & AppendableIDA, initial: Array[Byte], appends: Seq[Array[Byte]]): Array[Array[Byte]] =
    var slices = ida.encode(initial)
    var len = initial.length
    appends.foreach { a =>
      val deltas = ida.appendDeltas(len, a)
      slices = Array.tabulate(ida.width)(i => deltas(i).applyTo(DataBuffer(slices(i))).getByteArray)
      len += a.length
    }
    slices

  private def sameSlices(a: Array[Array[Byte]], b: Array[Array[Byte]]): Unit =
    a.length should be (b.length)
    a.indices.foreach(i => a(i).toSeq should be (b(i).toSeq))

  test("delta-applied slices equal a fresh encode") {
    for
      ida <- Configs
      initial <- List(0, 1, 15, 16, 17, 100, 1000)
      m <- List(1, 7, 8, 9, rowBytesOf(ida), 1024)
    do
      val init = bytes(initial, initial)
      val app = bytes(m, m + 1)
      sameSlices(appendAll(ida, init, List(app)), ida.encode(init ++ app))
  }

  test("trailer boundary appends") {
    val ida = RandomAccessReedSolomon(5, 3, 4, 8)
    for
      initial <- List(15, 16, 17, 24)
      m <- List(1, 8, 9)
    do
      val init = bytes(initial, initial)
      val app = bytes(m, m + 1)
      sameSlices(appendAll(ida, init, List(app)), ida.encode(init ++ app))
  }

  test("long sequences of 1-byte appends") {
    val idas = List[IDA & AppendableIDA](
      RandomAccessReedSolomon(5, 3, 4, 8), RandomAccessReedSolomon(3, 2, 2, 8), Replication(3, 2))
    for ida <- idas do
      val data = bytes(300, 7)
      val slices = appendAll(ida, new Array[Byte](0), data.toSeq.map(b => Array(b)))
      ida.restoreArray(segmentsFor(slices, 0 until ida.restoreThreshold)).toSeq should be (data.toSeq)
      sameSlices(slices, ida.encode(data))
  }

  test("random append sequences") {
    val rnd = new Random(0xA99E)
    for _ <- 0 until 50 do
      val ida = Configs(rnd.nextInt(Configs.length))
      val appends = List.fill(1 + rnd.nextInt(40))(bytes(1 + rnd.nextInt(3000), rnd.nextInt()))
      val slices = appendAll(ida, new Array[Byte](0), appends)
      val idxs = rnd.shuffle((0 until ida.width).toList).take(ida.restoreThreshold)
      ida.restoreArray(segmentsFor(slices, idxs)).toSeq should be (appends.flatten.toSeq)
  }

  test("delta only touches rows from the old final row onward") {
    val ida = RandomAccessReedSolomon(5, 3, 4, 64)
    ida.appendDeltas(10000, bytes(1024, 3)).foreach { d =>
      d.regions.length should be (1)
      d.regions.head.offset should be ((10000 / 192) * 64)
      d.regions.head.bytes.length should be (d.newSliceLength - d.regions.head.offset)
    }
  }

  test("matches rejects wrong slice length and wrong trailer") {
    val ida = RandomAccessReedSolomon(5, 3, 4, 8)
    val slices = ida.encode(bytes(50, 1))
    val deltas = ida.appendDeltas(50, bytes(10, 2))
    for i <- 0 until ida.width do
      val s = slices(i)
      deltas(i).matches(DataBuffer(s)) should be (true)
      deltas(i).matches(DataBuffer(s.take(s.length - ida.cellSize))) should be (false)
      val flipped = s.clone()
      flipped(flipped.length - 1) = (flipped(flipped.length - 1) ^ 1).toByte
      deltas(i).matches(DataBuffer(flipped)) should be (i != ida.restoreThreshold - 1)
  }

  test("applyTo throws when the delta does not match") {
    val ida = RandomAccessReedSolomon(5, 3, 4, 8)
    val slices = ida.encode(bytes(50, 1))
    val deltas = ida.appendDeltas(50, bytes(10, 2))
    an [IllegalArgumentException] should be thrownBy deltas(0).applyTo(DataBuffer(slices(0).take(8)))
  }

  test("encode/decode round trips") {
    val withTail = AppendDelta(16, 32, 8, Array.tabulate[Byte](24)(_.toByte), Some(Array[Byte](9, 8, 7, 6, 5, 4, 3, 2)))
    val without = AppendDelta(0, 8, 0, Array.tabulate[Byte](8)(i => (i + 5).toByte), None)
    AppendDelta.decode(withTail.encode) should be (withTail)
    AppendDelta.decode(without.encode) should be (without)
    AppendDelta.decode(withTail.encode).hashCode should be (withTail.hashCode)
    withTail should not be without
  }

  test("decode rejects truncated input") {
    val d = AppendDelta(16, 32, 8, Array.tabulate[Byte](24)(_.toByte), Some(Array[Byte](9, 8, 7, 6, 5, 4, 3, 2)))
    val enc = d.encode.getByteArray
    for n <- 0 until enc.length do
      an [IllegalArgumentException] should be thrownBy AppendDelta.decode(DataBuffer(enc.take(n)))
  }

  test("decode rejects inconsistent header fields") {
    val tail = Some(Array[Byte](1, 2, 3, 4))
    val bad = List(
      (16, 8, 0, Array[Byte](1), None),            // shrinking slice
      (-1, 8, 0, Array[Byte](1), None),            // negative expected length
      (0, -8, 0, Array[Byte](), None),             // negative new length
      (0, 8, -1, Array[Byte](1), None),            // negative offset
      (0, 8, 7, Array[Byte](1, 2), None),          // xor range past new length
      (2, 8, 0, Array[Byte](1), tail),             // tail longer than expected slice
      (0, 8, 0, Array[Byte](), None))              // empty region
    bad.foreach { (e, n, o, x, t) =>
      val enc = ByteBuffer.allocate(22 + x.length + t.map(_.length).getOrElse(0))
      enc.put(1.toByte).putInt(e).putInt(n).putInt(o).putInt(x.length)
      enc.put(if t.isDefined then 1.toByte else 0.toByte).putInt(t.map(_.length).getOrElse(0))
      enc.put(x)
      t.foreach(a => enc.put(a))
      an [IllegalArgumentException] should be thrownBy AppendDelta.decode(DataBuffer(enc.array()))
    }
  }

  private def v1Payload(e: Int, n: Int, o: Int, x: Array[Byte], t: Option[Array[Byte]]): DataBuffer =
    val enc = ByteBuffer.allocate(22 + x.length + t.map(_.length).getOrElse(0))
    enc.put(1.toByte).putInt(e).putInt(n).putInt(o).putInt(x.length)
    enc.put(if t.isDefined then 1.toByte else 0.toByte).putInt(t.map(_.length).getOrElse(0))
    enc.put(x)
    t.foreach(a => enc.put(a))
    DataBuffer(enc.array())

  test("decoding a version 1 payload yields one region") {
    val x = Array.tabulate[Byte](24)(_.toByte)
    val tail = Array[Byte](9, 8, 7, 6, 5, 4, 3, 2)
    val d = AppendDelta.decode(v1Payload(16, 32, 8, x, Some(tail)))
    d.regions should be (List(XorRegion(8, x)))
    d should be (AppendDelta(16, 32, 8, x, Some(tail)))
  }

  test("multiple distant regions XOR only their own bytes") {
    val d = AppendDelta(64, 64, List(XorRegion(2, Array[Byte](1, 1)), XorRegion(50, Array[Byte](3))), None)
    val src = bytes(64, 11)
    val out = d.applyTo(DataBuffer(src)).getByteArray
    out.indices.foreach { i =>
      val x = if i == 2 || i == 3 then 1 else if i == 50 then 3 else 0
      out(i) should be ((src(i) ^ x).toByte)
    }
  }

  test("version 2 round trip with multiple regions and a region beyond the expected length") {
    val d = AppendDelta(16, 48,
      List(XorRegion(4, Array[Byte](1, 2, 3)), XorRegion(40, Array.tabulate[Byte](8)(i => (i + 1).toByte))),
      Some(Array[Byte](5, 6)))
    val dec = AppendDelta.decode(d.encode)
    dec should be (d)
    dec.hashCode should be (d.hashCode)
    val enc = d.encode.getByteArray
    for n <- 0 until enc.length do
      an [IllegalArgumentException] should be thrownBy AppendDelta.decode(DataBuffer(enc.take(n)))
    val none = AppendDelta(0, 0, Nil, None)
    AppendDelta.decode(none.encode) should be (none)
  }

  test("invalid region lists are rejected") {
    def r(o: Int, n: Int) = XorRegion(o, Array.fill[Byte](n)(1))
    an [IllegalArgumentException] should be thrownBy AppendDelta(8, 32, List(r(4, 8), r(8, 2)), None)
    an [IllegalArgumentException] should be thrownBy AppendDelta(8, 32, List(r(10, 2), r(2, 2)), None)
    an [IllegalArgumentException] should be thrownBy AppendDelta(8, 32, List(r(2, 0)), None)
    an [IllegalArgumentException] should be thrownBy AppendDelta(8, 32, List(r(30, 4)), None)
    an [IllegalArgumentException] should be thrownBy AppendDelta(8, 32, List(r(-1, 4)), None)
    AppendDelta(8, 32, List(r(2, 2), r(4, 2)), None).regions.length should be (2)
  }

  // ---- EncodedAppendDelta ----

  /** A version 2 encoding written field by field, so it can hold what the AppendDelta constructor refuses */
  private def v2Payload(e: Int, n: Int, regions: List[(Int, Array[Byte])], t: Option[Array[Byte]]): DataBuffer =
    val data = regions.map(_._2.length).sum
    val enc = ByteBuffer.allocate(18 + regions.length * 8 + data + t.map(_.length).getOrElse(0))
    enc.put(2.toByte).putInt(e).putInt(n).putInt(regions.length)
    enc.put(if t.isDefined then 1.toByte else 0.toByte).putInt(t.map(_.length).getOrElse(0))
    regions.foreach((o, b) => enc.putInt(o).putInt(b.length))
    regions.foreach((_, b) => enc.put(b))
    t.foreach(a => enc.put(a))
    DataBuffer(enc.array())

  /** Random regions of 1 to 40 bytes at unaligned offsets, some past the expected length, with or without a tail */
  private def randomDelta(rnd: Random): AppendDelta =
    val expected = rnd.nextInt(200)
    val grown = expected + (if rnd.nextBoolean() then rnd.nextInt(100) else 0)
    var at = rnd.nextInt(5)
    val regions = List.newBuilder[XorRegion]
    while at < grown do
      val len = math.min(1 + rnd.nextInt(40), grown - at)
      regions += XorRegion(at, bytes(len, rnd.nextInt()))
      at += len + rnd.nextInt(30)
    val tail = Option.when(expected >= 8 && rnd.nextBoolean())(bytes(8, rnd.nextInt()))
    AppendDelta(expected, grown, regions.result(), tail)

  test("the encoded view applies exactly what the decoded delta applies") {
    val rnd = new Random(7)
    for _ <- 0 until 500 do
      val d = randomDelta(rnd)
      val slice = bytes(d.expectedSliceLength, rnd.nextInt())
      d.expectedTail.foreach(t => System.arraycopy(t, 0, slice, slice.length - t.length, t.length))
      val view = EncodedAppendDelta.parse(d.encode)
      view.matches(DataBuffer(slice)) shouldBe true
      view.applyTo(DataBuffer(slice)).getByteArray.toSeq shouldBe d.applyTo(DataBuffer(slice)).getByteArray.toSeq
      view.regionSpans shouldBe d.regions.map(r => (r.offset, r.bytes.length))
      view.toAppendDelta shouldBe d
  }

  test("the encoded view refuses the slices the decoded delta refuses") {
    val rnd = new Random(8)
    for _ <- 0 until 200 do
      val d = randomDelta(rnd)
      val view = EncodedAppendDelta.parse(d.encode)
      val slices = List(bytes(d.expectedSliceLength, 1), bytes(d.expectedSliceLength + 1, 2)) ++
        Option.when(d.expectedSliceLength > 0)(bytes(d.expectedSliceLength - 1, 3))
      slices.foreach: s =>
        view.matches(DataBuffer(s)) shouldBe d.matches(DataBuffer(s))
        if !d.matches(DataBuffer(s)) then
          an [IllegalArgumentException] should be thrownBy view.applyTo(DataBuffer(s))
  }

  test("the encoded view reads an encoding that starts partway into its buffer") {
    val d = AppendDelta(16, 48,
      List(XorRegion(3, bytes(21, 1)), XorRegion(40, bytes(8, 2))), Some(bytes(4, 3)))
    val enc = d.encode.getByteArray
    val padded = DataBuffer(Array.fill[Byte](5)(99) ++ enc ++ Array.fill[Byte](3)(98)).slice(5, enc.length)
    val slice = bytes(16, 4)
    System.arraycopy(d.expectedTail.get, 0, slice, 12, 4)
    val sliceBuf = DataBuffer(Array.fill[Byte](7)(97) ++ slice).slice(7)
    EncodedAppendDelta.parse(padded).applyTo(sliceBuf).getByteArray.toSeq shouldBe
      d.applyTo(DataBuffer(slice)).getByteArray.toSeq
  }

  test("the encoded view rejects region tables the AppendDelta constructor rejects") {
    def r(o: Int, n: Int) = (o, Array.fill[Byte](n)(1))
    val bad = List(
      v2Payload(8, 32, List(r(4, 8), r(8, 2)), None),  // overlapping
      v2Payload(8, 32, List(r(10, 2), r(2, 2)), None), // unsorted
      v2Payload(8, 32, List(r(2, 0)), None),           // empty
      v2Payload(8, 32, List(r(30, 4)), None),          // past the new length
      v2Payload(8, 32, List(r(-1, 4)), None),          // negative offset
      v2Payload(16, 8, List(r(0, 1)), None),           // shrinking slice
      v2Payload(2, 8, List(r(0, 1)), Some(Array[Byte](1, 2, 3, 4)))) // tail longer than the expected slice
    bad.foreach: p =>
      an [IllegalArgumentException] should be thrownBy EncodedAppendDelta.parse(p)
      an [IllegalArgumentException] should be thrownBy AppendDelta.decode(p)
    EncodedAppendDelta.parse(v2Payload(8, 32, List(r(2, 2), r(4, 2)), None)).regionCount shouldBe 2
  }

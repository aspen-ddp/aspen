package io.github.aspen_ddp.aspen.server.store

import java.util.UUID
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, ByteRanges, FullObject, IntegerKeyOrdering, Key, KeyRange, KeySet, MetadataOnly, ObjectRevision, ObjectType, ReadType, Value}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

object PartialReadSuite {
  def k(n: Int): Key = Key(Array[Byte](n.toByte))

  val rev = ObjectRevision(TransactionId(new UUID(0, 1)))

  val min = k(0)
  val max = k(100)
  val left = Value(Array[Byte](7, 7))
  val right = Value(Array[Byte](8, 8))

  val contents: Map[Key, ValueState] = (1 to 5).map { n =>
    k(n) -> new ValueState(Value(Array[Byte](n.toByte, 0)), rev, HLCTimestamp(n.toLong), None)
  }.toMap

  val data = KVObjectState.encode(Some(min), Some(max), Some(left), Some(right), contents)

  /** Filters data a test expects to be returned */
  def filtered(objectType: ObjectType.Value, data: DataBuffer, readType: ReadType): DataBuffer =
    PartialRead.filter(objectType, data, readType).get

  def keysOf(kvos: KVObjectState): Set[Int] = kvos.content.keySet.map(_.bytes(0).toInt)

  def assertBoundsKept(kvos: KVObjectState): Unit =
    assert(kvos.min.get.bytes.sameElements(min.bytes))
    assert(kvos.max.get.bytes.sameElements(max.bytes))
    assert(kvos.left.get.bytes.sameElements(left.bytes))
    assert(kvos.right.get.bytes.sameElements(right.bytes))
}

class PartialReadSuite extends AnyFunSuite with Matchers {
  import PartialReadSuite._

  private val bytes100 = DataBuffer(Array.tabulate[Byte](100)(_.toByte))

  private def bytesOf(rt: ReadType): List[Int] =
    filtered(ObjectType.Data, bytes100, rt).getByteArray.map(_.toInt).toList

  test("a single range clips to the slice") {
    bytesOf(ByteRanges(List((10, 5)), 0)) shouldBe (10 until 15).toList
    bytesOf(ByteRanges(List((90, 20)), 0)) shouldBe (90 until 100).toList
    bytesOf(ByteRanges(List((200, 5)), 0)) shouldBe Nil
  }

  test("a to-end range returns the suffix") {
    bytesOf(ByteRanges(List((95, Int.MaxValue)), 0)) shouldBe (95 until 100).toList
    bytesOf(ByteRanges(List((0, Int.MaxValue)), 0)) shouldBe (0 until 100).toList
    bytesOf(ByteRanges(List((150, Int.MaxValue)), 0)) shouldBe Nil
  }

  test("a tail returns the last n bytes, or the whole slice when shorter") {
    bytesOf(ByteRanges(Nil, 8)) shouldBe (92 until 100).toList
    bytesOf(ByteRanges(Nil, 100)) shouldBe (0 until 100).toList
    bytesOf(ByteRanges(Nil, 500)) shouldBe (0 until 100).toList
    bytesOf(ByteRanges(Nil, 0)) shouldBe Nil
  }

  test("ByteRanges returns clipped ranges in request order followed by the tail") {
    bytesOf(ByteRanges(List((10, 5), (90, 20)), 8)) shouldBe ((10 until 15) ++ (90 until 100) ++ (92 until 100)).toList
    bytesOf(ByteRanges(List((200, 5)), 0)) shouldBe Nil
    bytesOf(ByteRanges(List((10, 5), (12, 5)), 0)) shouldBe ((10 until 15) ++ (12 until 17)).toList
    bytesOf(ByteRanges(List((95, Int.MaxValue)), 0)) shouldBe (95 until 100).toList
    bytesOf(ByteRanges(List((0, 0)), 500)) shouldBe (0 until 100).toList
    bytesOf(ByteRanges(Nil, 0)) shouldBe Nil
  }

  test("a single non-empty part is returned as a view of the original bytes") {
    val r = filtered(ObjectType.Data, bytes100, ByteRanges(List((10, 5), (200, 5)), 0))
    r.getByteArray.toList shouldBe (10 until 15).map(_.toByte).toList
    filtered(ObjectType.Data, bytes100, ByteRanges(Nil, 0)).isEmpty shouldBe true
  }

  test("a combined size past Int.MaxValue fails rather than overflowing") {
    val big = DataBuffer(new Array[Byte](1 << 20))
    val ranges = List.fill(2049)((0, 1 << 20))
    val e = intercept[IllegalStateException]:
      PartialRead.filter(ObjectType.Data, big, ByteRanges(ranges, 0))
    e.getMessage should include ("exceeds")
  }

  test("ByteRanges leaves KeyValue objects unchanged") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, ByteRanges(List((0, 1)), 1)))
    keysOf(r) shouldBe (1 to 5).toSet
  }

  test("byte-range read types leave KeyValue objects unchanged") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, ByteRanges(List((0, 1)), 0)))
    keysOf(r) shouldBe (1 to 5).toSet
  }

  test("KeySet keeps only requested keys") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, KeySet(List(k(2), k(4), k(9)))))
    keysOf(r) shouldBe Set(2, 4)
    r.content(k(2)).value.bytes shouldBe Array[Byte](2, 0)
    assertBoundsKept(r)
  }

  test("empty KeySet keeps no keys") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, KeySet(Nil)))
    keysOf(r) shouldBe Set()
    assertBoundsKept(r)
  }

  test("KeyRange is inclusive at both ends") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, KeyRange(k(2), k(4), IntegerKeyOrdering)))
    keysOf(r) shouldBe Set(2, 3, 4)
    assertBoundsKept(r)
  }

  // Integer order differs from byte order here: [1,0] is 256, so it falls inside [2, 256] while [1,1] (257)
  // and [1] (1) fall outside. A filter that ignored the ordering and compared bytes would get this wrong.
  test("KeyRange honors a non-lexical ordering at both bounds") {
    def bk(bytes: Int*): Key = Key(bytes.map(_.toByte).toArray)
    val keys = List(bk(1), bk(2), bk(3), bk(1, 0), bk(1, 1))
    val mixed = KVObjectState.encode(None, None, None, None,
      keys.map(key => key -> new ValueState(Value(Array[Byte](0)), rev, HLCTimestamp(1), None)).toMap)

    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, mixed, KeyRange(bk(2), bk(1, 0), IntegerKeyOrdering)))
    r.content.keySet shouldBe Set(bk(2), bk(3), bk(1, 0))
  }

  test("KeyRange over ByteArrayKeyOrdering handles keys of different lengths") {
    def bk(bytes: Int*): Key = Key(bytes.map(_.toByte).toArray)
    val keys = List(bk(1), bk(2), bk(2, 0), bk(2, 5), bk(3), bk(3, 0))
    val mixed = KVObjectState.encode(None, None, None, None,
      keys.map(key => key -> new ValueState(Value(Array[Byte](0)), rev, HLCTimestamp(1), None)).toMap)

    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, mixed, KeyRange(bk(2, 0), bk(3), ByteArrayKeyOrdering)))
    r.content.keySet shouldBe Set(bk(2, 0), bk(2, 5), bk(3))
  }

  test("KeyRange with min > max is empty") {
    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, data, KeyRange(k(4), k(2), IntegerKeyOrdering)))
    keysOf(r) shouldBe Set()
  }

  test("non-partial read types and Data objects are unchanged") {
    filtered(ObjectType.KeyValue, data, FullObject()).getByteArray shouldBe data.getByteArray
    filtered(ObjectType.Data, data, KeySet(Nil)).getByteArray shouldBe data.getByteArray
  }

  test("MetadataOnly returns no data for either object type") {
    PartialRead.filter(ObjectType.KeyValue, data, MetadataOnly()) shouldBe None
    PartialRead.filter(ObjectType.Data, data, MetadataOnly()) shouldBe None
  }
}

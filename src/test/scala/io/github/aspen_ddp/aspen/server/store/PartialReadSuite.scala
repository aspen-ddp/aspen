package io.github.aspen_ddp.aspen.server.store

import java.nio.ByteBuffer
import java.util.UUID
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.util.Varint
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, ByteRanges, FullObject, IntegerKeyOrdering, Key, KeyRange, KeySet, Metadata, MetadataOnly, ObjectId, ObjectRefcount, ObjectRevision, ObjectType, ReadType, Value}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scala.util.{Random, Try}

object PartialReadSuite {
  def k(n: Int): Key = Key(Array[Byte](n.toByte))

  val rev = ObjectRevision(TransactionId(new UUID(0, 1)))

  val min = k(0)
  val max = k(100)
  val left = Value(Array[Byte](7, 7))
  val right = Value(Array[Byte](8, 8))

  val contents: Map[Key, ValueState] = (1 to 5).map { n =>
    k(n) -> new ValueState(Value(Array[Byte](n.toByte, 0)), rev, HLCTimestamp(n.toLong))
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

  /** The filter before the one-pass walk: decode the whole node, filter its Map, encode the result. The reference
    * the one-pass filter must match as a decoded value
    */
  def reference(data: DataBuffer, readType: ReadType): DataBuffer =
    val kvos = KVObjectState.decode(data)
    val content = readType match
      case rt: KeySet =>
        val wanted = rt.keys.toSet
        kvos.content.filter((key, _) => wanted.contains(key))
      case rt: KeyRange =>
        kvos.content.filter { (key, _) =>
          rt.ordering.compare(key, rt.minimum) >= 0 && rt.ordering.compare(key, rt.maximum) <= 0
        }
      case other => throw new IllegalArgumentException(s"no reference for $other")
    KVObjectState.encode(kvos.min, kvos.max, kvos.left, kvos.right, content)

  private def sameBytes(a: Option[Array[Byte]], b: Option[Array[Byte]]): Boolean = (a, b) match
    case (Some(x), Some(y)) => java.util.Arrays.equals(x, y)
    case (None, None) => true
    case _ => false

  /** Asserts the two encoded nodes decode to the same min, max, left, right and contents (values, revisions and
    * timestamps)
    */
  def assertSameDecoded(actual: DataBuffer, expected: DataBuffer, clue: => String): Unit =
    val a = KVObjectState.decode(actual)
    val e = KVObjectState.decode(expected)
    assert(sameBytes(a.min.map(_.bytes), e.min.map(_.bytes)), s"min differs: $clue")
    assert(sameBytes(a.max.map(_.bytes), e.max.map(_.bytes)), s"max differs: $clue")
    assert(sameBytes(a.left.map(_.bytes), e.left.map(_.bytes)), s"left differs: $clue")
    assert(sameBytes(a.right.map(_.bytes), e.right.map(_.bytes)), s"right differs: $clue")
    assert(a.content.keySet == e.content.keySet, s"keys differ: $clue")
    e.content.foreach { (key, ev) =>
      val av = a.content(key)
      assert(java.util.Arrays.equals(av.value.bytes, ev.value.bytes), s"value of $key differs: $clue")
      assert(av.revision == ev.revision, s"revision of $key differs: $clue")
      assert(av.timestamp == ev.timestamp, s"timestamp of $key differs: $clue")
    }

  /** One encoded content entry, as KVObjectState.encode writes it */
  def entryBytes(key: Array[Byte], value: Array[Byte], revision: UUID, timestamp: Long): Array[Byte] =
    val bb = ByteBuffer.allocate(24 + 10 + key.length + value.length)
    bb.putLong(revision.getMostSignificantBits)
    bb.putLong(revision.getLeastSignificantBits)
    bb.putLong(timestamp)
    Varint.putUnsignedInt(bb, key.length)
    bb.put(key)
    Varint.putUnsignedInt(bb, value.length)
    bb.put(value)
    bb.flip()
    val arr = new Array[Byte](bb.remaining())
    bb.get(arr)
    arr

  /** The failure, if any, of running f: its exception class */
  def outcome(f: => DataBuffer): Either[Class[?], DataBuffer] =
    Try(f).toEither.left.map(_.getClass)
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
      keys.map(key => key -> new ValueState(Value(Array[Byte](0)), rev, HLCTimestamp(1))).toMap)

    val r = KVObjectState.decode(filtered(ObjectType.KeyValue, mixed, KeyRange(bk(2), bk(1, 0), IntegerKeyOrdering)))
    r.content.keySet shouldBe Set(bk(2), bk(3), bk(1, 0))
  }

  test("KeyRange over ByteArrayKeyOrdering handles keys of different lengths") {
    def bk(bytes: Int*): Key = Key(bytes.map(_.toByte).toArray)
    val keys = List(bk(1), bk(2), bk(2, 0), bk(2, 5), bk(3), bk(3, 0))
    val mixed = KVObjectState.encode(None, None, None, None,
      keys.map(key => key -> new ValueState(Value(Array[Byte](0)), rev, HLCTimestamp(1))).toMap)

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

  private def randomBytes(rnd: Random, maxLen: Int): Array[Byte] =
    val arr = new Array[Byte](rnd.nextInt(maxLen + 1))
    rnd.nextBytes(arr)
    arr

  private def randomNode(rnd: Random): (DataBuffer, Vector[Key]) =
    def opt[A](a: => A): Option[A] = if rnd.nextBoolean() then Some(a) else None
    val n = rnd.nextInt(201)
    // Keys of 0-4 bytes collide often enough to exercise length ties; longer ones exercise the compare
    val keys = Vector.fill(n)(Key(randomBytes(rnd, if rnd.nextInt(4) == 0 then 40 else 4))).distinct
    val content = keys.map { key =>
      key -> new ValueState(Value(randomBytes(rnd, if rnd.nextInt(8) == 0 then 300 else 20)),
        ObjectRevision(TransactionId(new UUID(rnd.nextLong(), rnd.nextLong()))), HLCTimestamp(rnd.nextLong()))
    }.toMap
    val node = KVObjectState.encode(opt(Key(randomBytes(rnd, 8))), opt(Key(randomBytes(rnd, 8))),
      opt(Value(randomBytes(rnd, 30))), opt(Value(randomBytes(rnd, 30))), content)
    (node, keys)

  private def pick(rnd: Random, keys: Vector[Key]): Key =
    if keys.nonEmpty && rnd.nextInt(3) != 0 then keys(rnd.nextInt(keys.size)) else Key(randomBytes(rnd, 4))

  test("KeySet matches the decode-filter-encode reference on random nodes") {
    val rnd = new Random(1)
    for i <- 0 until 400 do
      val (node, keys) = randomNode(rnd)
      val wanted = List.fill(rnd.nextInt(6))(pick(rnd, keys))
      val withDuplicates = if wanted.nonEmpty && rnd.nextBoolean() then wanted.head :: wanted else wanted
      val rt = KeySet(withDuplicates)
      assertSameDecoded(filtered(ObjectType.KeyValue, node, rt), reference(node, rt), s"case $i, $rt")
  }

  test("KeySet with many wanted keys matches the reference") {
    val rnd = new Random(2)
    for i <- 0 until 50 do
      val (node, keys) = randomNode(rnd)
      val rt = KeySet(List.fill(rnd.nextInt(100))(pick(rnd, keys)))
      assertSameDecoded(filtered(ObjectType.KeyValue, node, rt), reference(node, rt), s"case $i")
  }

  test("KeyRange matches the decode-filter-encode reference on random nodes") {
    val rnd = new Random(3)
    val orderings = Vector(ByteArrayKeyOrdering, IntegerKeyOrdering)
    for i <- 0 until 400 do
      val (node, keys) = randomNode(rnd)
      val a = pick(rnd, keys)
      val b = rnd.nextInt(4) match
        case 0 => a // boundary-equal
        case _ => pick(rnd, keys)
      val rt = KeyRange(a, b, orderings(rnd.nextInt(orderings.size))) // either order: inverted ranges included
      assertSameDecoded(filtered(ObjectType.KeyValue, node, rt), reference(node, rt), s"case $i, $rt")
  }

  test("empty data filters as the reference does") {
    for rt <- List(KeySet(List(k(1))), KeySet(Nil), KeyRange(k(1), k(2), IntegerKeyOrdering)) do
      val r = filtered(ObjectType.KeyValue, DataBuffer(), rt)
      r.getByteArray.toList shouldBe reference(DataBuffer(), rt).getByteArray.toList
  }

  test("a KeySet with no matches yields the header and a zero count") {
    val r = filtered(ObjectType.KeyValue, data, KeySet(List(k(50), k(51))))
    val header = KVObjectState.encode(Some(min), Some(max), Some(left), Some(right), Map()).getByteArray
    r.getByteArray.toList shouldBe header.toList
  }

  // Stored order differs from the order of a decoded Map: the result keeps the stored entries' bytes in stored order,
  // so stores holding identical bytes return identical filtered bytes
  test("the result is the stored header and the matching entries' stored bytes, in stored order") {
    val entries = (1 to 40).map { n =>
      entryBytes(Array[Byte](n.toByte), Array.fill[Byte](n % 7)(n.toByte), new UUID(n, -n), n * 1000L)
    }
    val header = KVObjectState.encode(Some(min), None, Some(left), None, Map()).getByteArray.dropRight(1) // no count
    def node(es: Seq[Array[Byte]]): Array[Byte] = header ++ Varint.unsignedIntToArray(es.size) ++ es.flatten
    val stored = DataBuffer(node(entries))

    val wanted = List(31, 3, 17, 4, 40, 1, 22)
    val expected = node(wanted.sorted.map(n => entries(n - 1)))
    filtered(ObjectType.KeyValue, stored, KeySet(wanted.map(k))).getByteArray.toList shouldBe expected.toList

    val range = node((5 to 30).map(n => entries(n - 1)))
    filtered(ObjectType.KeyValue, stored, KeyRange(k(5), k(30), IntegerKeyOrdering)).getByteArray.toList shouldBe
      range.toList
  }

  test("a truncated node fails as the reference does, at every cut") {
    val (node, keys) = randomNode(new Random(4))
    val bytes = node.getByteArray
    for rt <- List(KeySet(keys.take(2).toList), KeySet(Nil), KeyRange(k(0), k(9), ByteArrayKeyOrdering)) do
      for cut <- 1 until bytes.length do
        val truncated = DataBuffer(bytes.take(cut))
        val expected = outcome(reference(truncated, rt))
        assert(expected.isLeft, s"reference accepted a cut at $cut")
        outcome(PartialRead.filter(ObjectType.KeyValue, truncated, rt).get) shouldBe expected
  }

  test("a negative length, an overlong length and a malformed varint fail as the reference does") {
    val minusOne = Array(0xFF, 0xFF, 0xFF, 0xFF, 0x0F).map(_.toByte) // -1 as an unsigned varint
    val tooLong = Array(0x80, 0x80, 0x80, 0x80, 0x80, 0x01).map(_.toByte) // more than 35 bits
    val entry = (keyLen: Array[Byte]) =>
      Array.fill[Byte](24)(1) ++ keyLen ++ Array[Byte](1, 2, 3, 0)
    val cases = List(
      Array[Byte](1) ++ minusOne, // min key length
      Array[Byte](4) ++ Varint.unsignedIntToArray(1000) ++ Array[Byte](1, 2), // left longer than the buffer
      Array[Byte](0, 1) ++ entry(minusOne),
      Array[Byte](0, 1) ++ entry(tooLong),
      Array[Byte](0, 2) ++ entry(Array[Byte](1)) ++ Array.fill[Byte](10)(0)) // second entry cut short
    for (bytes, i) <- cases.zipWithIndex; rt <- List(KeySet(List(k(1))), KeyRange(k(0), k(9), IntegerKeyOrdering)) do
      val expected = outcome(reference(DataBuffer(bytes), rt))
      assert(expected.isLeft, s"reference accepted case $i")
      outcome(PartialRead.filter(ObjectType.KeyValue, DataBuffer(bytes), rt).get) shouldBe expected
  }

  test("a negative entry count reads as no entries, as the reference does") {
    val bytes = Array[Byte](2, 1, 9) ++ Array(0xFF, 0xFF, 0xFF, 0xFF, 0x0F).map(_.toByte)
    for rt <- List(KeySet(List(k(1))), KeyRange(k(0), k(9), IntegerKeyOrdering)) do
      assertSameDecoded(filtered(ObjectType.KeyValue, DataBuffer(bytes), rt), reference(DataBuffer(bytes), rt), s"$rt")
  }

  /** A store's state for a KeyValue object holding `node` (kvState decoded from it, as a load does) */
  private def storeState(node: DataBuffer): ObjectState =
    new ObjectState(ObjectId(new UUID(0, 9)), Metadata(rev, ObjectRefcount(1, 1), HLCTimestamp(1)), ObjectType.KeyValue,
      node)

  private def storeFiltered(node: DataBuffer, rt: ReadType): DataBuffer = PartialRead.filter(storeState(node), rt).get

  test("a store's KeySet read from kvState matches the reference on random nodes") {
    val rnd = new Random(4)
    for i <- 0 until 400 do
      val (node, keys) = randomNode(rnd)
      val wanted = List.fill(rnd.nextInt(if rnd.nextInt(8) == 0 then 100 else 6))(pick(rnd, keys))
      val withDuplicates = if wanted.nonEmpty && rnd.nextBoolean() then wanted.head :: wanted else wanted
      val rt = KeySet(withDuplicates)
      assertSameDecoded(storeFiltered(node, rt), reference(node, rt), s"case $i, $rt")
  }

  test("a store's KeySet read from kvState lists present keys in request order, without repeats") {
    val r = storeFiltered(data, KeySet(List(k(3), k(50), k(1), k(3))))
    val header = KVObjectState.encode(Some(min), Some(max), Some(left), Some(right), Map()).getByteArray
    val expected = header.dropRight(1) ++ Array[Byte](2) ++
      entryBytes(k(3).bytes, contents(k(3)).value.bytes, rev.lastUpdateTxUUID, 3) ++
      entryBytes(k(1).bytes, contents(k(1)).value.bytes, rev.lastUpdateTxUUID, 1)
    r.getByteArray.toList shouldBe expected.toList
  }

  test("a store's KeySet read follows kvState after an applied change") {
    val os = storeState(data)
    val kvs = os.kvState.get
    kvs.putEntry(k(2), new ValueState(Value(Array[Byte](42)), rev, HLCTimestamp(9)), None)
    kvs.removeKey(k(4))
    os.data = kvs.encode()
    val rt = KeySet(List(k(2), k(4)))
    assertSameDecoded(PartialRead.filter(os, rt).get, reference(os.data, rt), "after change")
    keysOf(KVObjectState.decode(PartialRead.filter(os, rt).get)) shouldBe Set(2)
  }

  test("a store's other reads, and reads of an empty object, use the byte filter") {
    val rnd = new Random(5)
    for i <- 0 until 100 do
      val (node, keys) = randomNode(rnd)
      val rt = KeyRange(pick(rnd, keys), pick(rnd, keys), ByteArrayKeyOrdering)
      storeFiltered(node, rt).getByteArray.toList shouldBe filtered(ObjectType.KeyValue, node, rt).getByteArray.toList
    for rt <- List(KeySet(List(k(1))), KeySet(Nil)) do
      storeFiltered(DataBuffer(), rt).getByteArray.toList shouldBe reference(DataBuffer(), rt).getByteArray.toList
    PartialRead.filter(storeState(data), MetadataOnly()) shouldBe None
    storeFiltered(data, FullObject()).getByteArray.toList shouldBe data.getByteArray.toList
  }
}

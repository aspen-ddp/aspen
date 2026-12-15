package io.github.aspen_ddp.aspen.server.store

import java.util.UUID

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.language.implicitConversions

class KVObjectStateSuite extends AnyFunSuite with Matchers {
  test("Empty Object") {
    val kv = new KVObjectState(None, None, None, None, Map(), Map())
    val db = kv.encode()
    val kv2 = KVObjectState(db)
    assert(kv2.min == kv.min)
    assert(kv2.max == kv.max)
    assert(kv2.right == kv.right)
    assert(kv2.left == kv.left)
    assert(kv2.content == kv.content)
  }

  test("Fully populated Object") {
    val kmin = Key(Array[Byte](1,2))
    val kmax = Key(Array[Byte](3,4,5))
    val vleft = Value(Array[Byte](1,2))
    val vright = Value(Array[Byte]())

    val k1 = Key(Array[Byte]())
    val v1 = new ValueState(Value(Array[Byte]()), ObjectRevision(TransactionId(new UUID(1,2))),
      HLCTimestamp(2))

    val k2 = Key(Array[Byte](1))
    val v2 = new ValueState(Value(Array[Byte](2)), ObjectRevision(TransactionId(new UUID(1,2))),
      HLCTimestamp(2))

    val content = Map(k1->v1, k2->v2)

    val kv = new KVObjectState(Some(kmin), Some(kmax), Some(vleft), Some(vright), content, Map())
    val db = kv.encode()
    val kv2 = KVObjectState(db)

    assert(java.util.Arrays.equals(kv2.min.get.bytes, kv.min.get.bytes))
    assert(java.util.Arrays.equals(kv2.max.get.bytes, kv.max.get.bytes))
    assert(java.util.Arrays.equals(kv2.left.get.bytes, kv.left.get.bytes))
    assert(java.util.Arrays.equals(kv2.right.get.bytes, kv.right.get.bytes))

    assert(kv2.content.size == 2)
    val dv1 = kv2.content(k1)
    val dv2 = kv2.content(k2)

    assert(dv1.timestamp == v1.timestamp)
    assert(dv1.revision == v1.revision)
    assert(java.util.Arrays.equals(dv1.value.bytes, v1.value.bytes))

    assert(dv2.timestamp == v2.timestamp)
    assert(dv2.revision == v2.revision)
    assert(java.util.Arrays.equals(dv2.value.bytes, v2.value.bytes))
  }

  test("Partially populated Object") {
    val kmin = Key(Array[Byte](1,2))
    val vright = Value(Array[Byte]())

    val k1 = Key(Array[Byte]())
    val v1 = new ValueState(Value(Array[Byte]()), ObjectRevision(TransactionId(new UUID(1,2))),
      HLCTimestamp(2))

    val content = Map(k1->v1)

    val kv = new KVObjectState(Some(kmin), None, None, Some(vright), content, Map())
    val db = kv.encode()
    val kv2 = KVObjectState(db)

    assert(java.util.Arrays.equals(kv2.min.get.bytes, kv.min.get.bytes))
    assert(kv2.max.isEmpty)
    assert(kv2.left.isEmpty)
    assert(java.util.Arrays.equals(kv2.right.get.bytes, kv.right.get.bytes))

    assert(kv2.content.size == 1)
    val dv1 = kv2.content(k1)

    assert(dv1.timestamp == v1.timestamp)
    assert(dv1.revision == v1.revision)
    assert(java.util.Arrays.equals(dv1.value.bytes, v1.value.bytes))
  }

  test("applyOps and growth use the carried revision") {
    val key = Key(Array[Byte](1))
    val ts = HLCTimestamp(100)
    val txRev = ObjectRevision(TransactionId(new UUID(0, 1)))
    val existingRev = ObjectRevision(TransactionId(new UUID(0, 2)))
    val carried = ObjectRevision(TransactionId(new UUID(0, 3)))
    val ops = List(Insert(key, Array[Byte](7, 7), Some(carried)))

    val (_, _, _, _, applied) = KVObjectState.applyOps(None, None, None, None, Map(), ops, Some((txRev, ts)))
    applied(key).revision shouldBe carried
    applied(key).timestamp shouldBe ts

    // An entry at the same timestamp whose revision sorts between the transaction's and the carried one: the carried
    // revision, which insertWins compares on the tie, wins it, where the transaction's would lose
    val existing = Map(key -> new ValueState(Value(Array[Byte](0)), existingRev, ts))
    val (_, _, _, _, tied) = KVObjectState.applyOps(None, None, None, None, existing, ops, Some((txRev, ts)))
    tied(key).revision shouldBe carried
    val kv = new KVObjectState(None, None, None, None, existing, Map())
    kv.growth(ops, txRev, ts) shouldBe SliceGrowth(1, 0)
  }

  test("encodedSize always equals a fresh walk of the state, through every kind of change") {
    def vs(n: Int, len: Int) =
      new ValueState(Value(Array.fill[Byte](len)(n.toByte)), ObjectRevision(TransactionId(new UUID(0, n))),
        HLCTimestamp(n))
    def fresh(kv: KVObjectState): Int =
      KVObjectState.encodedSize(kv.min, kv.max, kv.left, kv.right, kv.content)
    def check(kv: KVObjectState): Unit =
      kv.encodedSize shouldBe fresh(kv)
      kv.encodedSize shouldBe kv.encode().size
      kv.encodedSize shouldBe fresh(kv)

    // Empty
    val kv = new KVObjectState(None, None, None, None, Map(), Map())
    check(kv)
    kv.encodedSize shouldBe KVObjectState.EmptyEncodedSize

    // Small: one entry and each bound
    kv.content += Key(Array[Byte](1)) -> vs(1, 3)
    check(kv)
    kv.min = Some(Key(Array[Byte](0)))
    check(kv)
    kv.max = Some(Key(Array.fill[Byte](200)(9)))
    check(kv)
    kv.left = Some(Value(Array.fill[Byte](130)(2)))
    check(kv)
    kv.right = Some(Value(Array[Byte]()))
    check(kv)

    // Large: past the one-byte count varint (128 entries) and with values past one-byte length varints
    (0 until 300).foreach(i => kv.putEntry(Key(BigInt(i + 1000).toByteArray), vs(i, i * 7), None))
    check(kv)
    kv.content.size shouldBe 301

    // After deletes, back below the one-byte count varint, and of bounds
    kv.removeKeys(kv.content.keys.take(250).toList)
    check(kv)
    kv.removeKey(kv.content.keys.head)
    check(kv)
    kv.min = None
    kv.left = None
    check(kv)

    // Replacing an entry with a larger value
    val k = kv.content.keys.head
    kv.content += k -> vs(5, 5000)
    check(kv)

    // A decoded state and a fully populated constructed one
    check(KVObjectState(kv.encode()))
    check(new KVObjectState(Some(Key(Array[Byte](1))), Some(Key(Array[Byte](2))), Some(Value(Array[Byte](3))),
      Some(Value(Array[Byte](4))), Map(Key(Array[Byte](5)) -> vs(6, 6)), Map()))
  }
}

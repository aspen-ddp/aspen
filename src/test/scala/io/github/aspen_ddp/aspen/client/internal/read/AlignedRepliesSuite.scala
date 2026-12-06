package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon}
import io.github.aspen_ddp.aspen.common.network.{ClientId, ReadResponse}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectId, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.Random

/** Replies that differ only in their value segments are aligned with the first decoded one and restored by position
  * (KeyValueObjectStoreState.alignedTo, KeyValueObjectReader.alignedContents). The restore equivalence suite checks
  * outcomes against the oracle; these check when a reply aligns
  */
class AlignedRepliesSuite extends AnyFunSuite with Matchers:

  private val pool = PoolId(new UUID(0, 1))
  private val rev = ObjectRevision(TransactionId(new UUID(0, 5)))
  private val ts = HLCTimestamp(10)

  private def rev(n: Int) = ObjectRevision(TransactionId(new UUID(1, n)))

  private def node(rnd: Random, n: Int): Map[Key, ValueState] =
    (0 until n).map { i =>
      val v = new Array[Byte](rnd.nextInt(60))
      rnd.nextBytes(v)
      Key(s"key-$i".getBytes) -> new ValueState(Value(v), rev(i), HLCTimestamp(100L + i))
    }.toMap

  private val left = Value("left-pointer".getBytes)
  private val right = Value("right-pointer".getBytes)

  private def slices(ida: IDA, content: Map[Key, ValueState]): Array[DataBuffer] =
    KVObjectState.encodeIDA(ida, Some(Key("a".getBytes)), Some(Key("z".getBytes)), Some(left), Some(right), content)

  private def state(i: Int, data: DataBuffer, base: Option[KeyValueObjectStoreState] = None) =
    new KeyValueObjectStoreState(StoreId(pool, i.toByte), rev, ObjectRefcount(1, 1), ts, ts, Some(data), Set(),
      alignmentBase = base)

  for ida <- List(ReedSolomon(5, 3, 4), RandomAccessReedSolomon(5, 3, 4)) do
    test(s"$ida: replies of one node align with the first and keep their own left, right and value segments") {
      val content = node(new Random(1), 40)
      val s = slices(ida, content)
      val base = state(0, s(0))
      val others = (1 until 5).map(i => state(i, s(i), Some(base)))
      others.foreach(o => o.alignedTo.map(_ eq base) shouldBe Some(true))
      base.isAlignmentBase shouldBe true
      others.foreach(_.isAlignmentBase shouldBe false)
      // What an aligned reply exposes is what decoding it gives
      others.zip(1 until 5).foreach { (o, i) =>
        val decoded = KeyValueObjectStoreState.StoreKeyValueObjectContent(s(i))
        o.left.map(_.bytes.toList) shouldBe decoded.left.map(_.bytes.toList)
        o.right.map(_.bytes.toList) shouldBe decoded.right.map(_.bytes.toList)
        o.minimum shouldBe decoded.minimum
        o.maximum shouldBe decoded.maximum
        val l = base.layout
        (0 until l.count).foreach { e =>
          val key = Key(java.util.Arrays.copyOfRange(base.bytes, l.keyStart(e), l.keyStart(e) + l.keyLength(e)))
          o.segment(l, e).toList shouldBe decoded.contents(key).value.bytes.toList
        }
        o.appliedTransactions shouldBe state(i, s(i)).appliedTransactions
        o.lastUpdateTimestamp shouldBe state(i, s(i)).lastUpdateTimestamp
      }
    }

    test(s"$ida: a reply differing outside its values does not align") {
      val content = node(new Random(2), 20)
      val base = state(0, slices(ida, content)(0))
      val k = Key("key-3".getBytes)
      val variants = List(
        content.updated(k, new ValueState(content(k).value, rev(99), content(k).timestamp)), // key revision
        content.updated(k, new ValueState(content(k).value, content(k).revision, HLCTimestamp(1))), // timestamp
        content - k, // an entry fewer
        content.updated(Key("key-x".getBytes), content(k)) // an entry more
      )
      variants.foreach { v =>
        state(1, slices(ida, v)(1), Some(base)).alignedTo shouldBe None
      }
      // A value of another length moves every later entry
      val longer = content.updated(k, new ValueState(Value(new Array[Byte](500)), content(k).revision, content(k).timestamp))
      state(1, slices(ida, longer)(1), Some(base)).alignedTo shouldBe None
    }

    test(s"$ida: a read of aligned replies restores every value") {
      val content = node(new Random(3), 200)
      val s = slices(ida, content)
      val pointer = KeyValueObjectPointer(ObjectId(new UUID(2, 2)), pool, Array[Byte]())
      // Every subset of threshold stores, in every order of arrival the subset's rotation gives
      for stores <- (0 until 5).combinations(ida.consistentRestoreThreshold); rot <- stores.indices do
        val order = stores.drop(rot) ++ stores.take(rot)
        val reader = new KeyValueObjectReader(false, pointer, ida, new UUID(3, 3))
        var result: Option[?] = None
        order.foreach { i =>
          val cs = ReadResponse.CurrentState(rev, ObjectRefcount(1, 1), ts, s(i).size, Some(s(i)), Set(), Set(), false)
          result = reader.receiveReadResponse(ReadResponse(ClientId(new UUID(0, 4)), StoreId(pool, i.toByte),
            new UUID(3, 3), ts, Right(cs)))
        }
        val kvos = result.get.asInstanceOf[Right[?, KeyValueObjectState]].value
        kvos.left.map(_.bytes.toList) shouldBe Some(left.bytes.toList)
        kvos.right.map(_.bytes.toList) shouldBe Some(right.bytes.toList)
        kvos.contents.keySet shouldBe content.keySet
        content.foreach { (key, vs) =>
          val got = kvos.contents(key)
          withClue(s"$order $key") {
            got.value.bytes.toList shouldBe vs.value.bytes.toList
            got.revision shouldBe vs.revision
            got.timestamp shouldBe vs.timestamp
          }
        }
    }

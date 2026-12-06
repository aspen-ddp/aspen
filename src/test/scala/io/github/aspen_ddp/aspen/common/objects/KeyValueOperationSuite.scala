package io.github.aspen_ddp.aspen.common.objects

import java.nio.ByteBuffer
import java.util.UUID

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.util.Varint
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class KeyValueOperationSuite extends AnyFunSuite with Matchers:

  private def key(i: Int): Key = Key(Array[Byte](i.toByte))
  private val rev = new ObjectRevision(new UUID(11L, 22L))

  private def decodeSlice0(ida: IDA, ops: List[KeyValueOperation]): List[KeyValueOperation] =
    val slice = KeyValueOperation.encode(ops, ida)(0).getByteArray
    KeyValueOperation.decode(ByteBuffer.wrap(slice), ObjectRevision.Null, HLCTimestamp(0))

  for ida <- List[IDA](Replication(3, 2), ReedSolomon(5, 3, 4)) do
    test(s"an Insert with a carried revision round-trips: $ida"):
      val v = Array[Byte](1, 2, 3, 4, 5, 6)
      val ops = List(Insert(key(1), v, Some(rev)), Insert(key(2), v), Delete(key(3)))
      val decoded = decodeSlice0(ida, ops)
      decoded.size should be(3)
      val first = decoded.head.asInstanceOf[Insert]
      first.key should be(key(1))
      first.revision should be(Some(rev))
      val second = decoded(1).asInstanceOf[Insert]
      second.key should be(key(2))
      second.revision should be(None)
      decoded(2).asInstanceOf[Delete].key should be(key(3))
      if ida.isInstanceOf[Replication] then
        first.value should be(v)
        second.value should be(v)

  test("a plain Insert encodes as before"):
    val v = Array[Byte](1, 2, 3)
    val op = Insert(key(1), v)
    val len = Varint.getUnsignedIntEncodingLength(1) + 1 + v.length
    op.encodedLength should be(1 + Varint.getUnsignedIntEncodingLength(len) + len)
    val bytes = KeyValueOperation.encode(List(op), Replication(3, 2))(0).getByteArray
    bytes.length should be(op.encodedLength)
    bytes(0) should be(KeyValueOperation.InsertCode)

    val carried = Insert(key(1), v, Some(rev))
    carried.encodedLength should be(op.encodedLength + 16)
    KeyValueOperation.encode(List(carried), Replication(3, 2))(0).getByteArray(0) should be(
      (KeyValueOperation.InsertCode | KeyValueOperation.HasRevisionMask).toByte)

  private def handBuilt(mask: Byte, withRevision: Boolean): Array[Byte] =
    val bb = ByteBuffer.allocate(64)
    bb.put(mask)
    if withRevision then bb.put(rev.toArray)
    Varint.putUnsignedInt(bb, 1)
    bb.put(1.toByte)
    bb.flip()
    val arr = new Array[Byte](bb.remaining())
    bb.get(arr)
    arr

  test("a revision on any other op, or a timestamp bit, fails to decode"):
    val onDelete = handBuilt((KeyValueOperation.DeleteCode | KeyValueOperation.HasRevisionMask).toByte, true)
    a [KeyValueEncodingError] should be thrownBy
      KeyValueOperation.decode(ByteBuffer.wrap(onDelete), ObjectRevision.Null, HLCTimestamp(0))
    val withTimestamp = handBuilt((KeyValueOperation.InsertCode | KeyValueOperation.HasTimestampMask).toByte, false)
    a [KeyValueEncodingError] should be thrownBy
      KeyValueOperation.decode(ByteBuffer.wrap(withTimestamp), ObjectRevision.Null, HLCTimestamp(0))

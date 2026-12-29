package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ReadLocks}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.Varint

sealed abstract class StoreState(
                                  val storeId: StoreId,
                                  val revision: ObjectRevision,
                                  val refcount: ObjectRefcount,
                                  val timestamp: HLCTimestamp,
                                  val readTimestamp: HLCTimestamp) {

  var rereadRequired: Boolean = false

  /** Keys and object-level write locks this store reported with its response */
  var readLocks: ReadLocks = ReadLocks.None

  def lastUpdateTimestamp: HLCTimestamp

  /** Transactions this reply shows applied. Stores apply only committed transactions, so each of them committed */
  def appliedTransactions: Set[UUID]

  def debugLogStatus(log: String => Unit): Unit
}

class DataObjectStoreState(
                            storeId: StoreId,
                            revision: ObjectRevision,
                            refcount: ObjectRefcount,
                            timestamp: HLCTimestamp,
                            readTimestamp: HLCTimestamp,
                            val sizeOnStore: Int,
                            val objectData: Option[DataBuffer]) extends StoreState(storeId, revision, refcount, timestamp, readTimestamp) {

  def lastUpdateTimestamp: HLCTimestamp = timestamp

  def appliedTransactions: Set[UUID] = Set(revision.lastUpdateTxUUID)

  def debugLogStatus(log: String => Unit): Unit = log(s"  DOSS ${storeId.poolIndex} Rev $revision Ref $refcount $timestamp")

}

class KeyValueObjectStoreState(
                                storeId: StoreId,
                                revision: ObjectRevision,
                                refcount: ObjectRefcount,
                                timestamp: HLCTimestamp,
                                readTimestamp: HLCTimestamp,
                                val rawData: Option[DataBuffer],
                                val lockedWriteTransactions: Set[TransactionId],
                                shared: Option[KeyValueObjectStoreState] = None,
                                alignmentBase: Option[KeyValueObjectStoreState] = None,
                                /** The object's whole size on the store, whatever part of it was read */
                                val sizeOnStore: Option[Int] = None) extends StoreState(storeId, revision, refcount, timestamp, readTimestamp) {

  import KeyValueObjectStoreState.Layout

  /** This reply's bytes, copied once. Read by the positional restore (KeyValueObjectReader.alignedContents) */
  private[read] lazy val bytes: Array[Byte] = rawData.fold(Array.emptyByteArray)(_.getByteArray)

  /** Where the fields of this reply lie in `bytes`. Only a state whose reply decoded (kvoss) asks for it */
  private[read] lazy val layout: Layout = Layout(bytes)

  /** `alignmentBase` when this reply has the same bytes as it everywhere outside the values (left, right and every
    * entry's value): the same header, entry count and entries, in the same order, with the same keys, revisions,
    * timestamps and value lengths. Only the value bytes, this store's IDA segments, may differ. Such a reply decodes
    * exactly as the base does but for its values, so it is not decoded on arrival: its keys, revisions and timestamps
    * are the base's, and its values are read by position. Stores holding the same entries encode them in the same
    * order (the iteration order of an immutable HashMap is a function of its key set, but for keys of equal hash), so
    * under ReedSolomon every up-to-date reply aligns with the first one
    */
  val alignedTo: Option[KeyValueObjectStoreState] = alignmentBase.filter: base =>
    rawData.exists(_.size == base.bytes.length) && Layout.sameOutsideValues(base.bytes, bytes, base.layout)

  /** This state can be an alignment base: its reply carries data and was decoded on its own */
  private[read] def isAlignmentBase: Boolean =
    shared.isEmpty && alignedTo.isEmpty && rawData.exists(_.size > 0)

  /** Decoded from `rawData`, or taken from `shared`, a state whose rawData is byte for byte the same (the decoding
    * depends on nothing else, so Replication's identical replies decode once). Decoded on arrival (a reply that fails
    * to decode is a corrupt reply) unless the reply is aligned, whose decoding is the base's but for its values: it is
    * decoded only if the general merge needs it
    */
  lazy val kvoss: KeyValueObjectStoreState.StoreKeyValueObjectContent = shared match {
    case Some(other) => other.kvoss
    case None => rawData match {
      case None => new KeyValueObjectStoreState.StoreKeyValueObjectContent(None, None, None, None, Map())
      case Some(db) => KeyValueObjectStoreState.StoreKeyValueObjectContent(db)
    }
  }
  if alignedTo.isEmpty then kvoss

  /** A decoding with this reply's keys, revisions, timestamps, minimum and maximum: its own, or its base's */
  private def skeleton: KeyValueObjectStoreState.StoreKeyValueObjectContent = alignedTo.fold(kvoss)(_.kvoss)

  def minimum: Option[Key] = skeleton.minimum
  def maximum: Option[Key] = skeleton.maximum

  def left: Option[Value] = alignedTo match
    case None => kvoss.left
    case Some(base) => base.layout.left.map(range)

  def right: Option[Value] = alignedTo match
    case None => kvoss.right
    case Some(base) => base.layout.right.map(range)

  private def range(r: (Int, Int)): Value = Value(java.util.Arrays.copyOfRange(bytes, r._1, r._1 + r._2))

  /** This reply's segment of the value of entry `i` of `layout` (its own, or its base's when aligned) */
  private[read] def segment(l: Layout, i: Int): Array[Byte] =
    java.util.Arrays.copyOfRange(bytes, l.valueStart(i), l.valueStart(i) + l.valueLength(i))

  def lastUpdateTimestamp: HLCTimestamp = {
    val i = skeleton.contents.iterator.map(_._2.timestamp)

    val maxContentTs = i.foldLeft(timestamp)( (maxts, ts) =>  if (ts > maxts) ts else maxts)

    if (maxContentTs > timestamp) maxContentTs else timestamp
  }

  /** A blind insert leaves the object's revision unchanged and shows only in its key's revision */
  lazy val appliedTransactions: Set[UUID] =
    skeleton.contents.valuesIterator.map(_.revision.lastUpdateTxUUID).toSet + revision.lastUpdateTxUUID

  def debugLogStatus(log: String => Unit): Unit = {
    log(s"  KVOSS ${storeId.poolIndex} Rev $revision Ref $refcount TS $timestamp")
    skeleton.contents.foreach { t =>
      val (key, vs) = t
      log(s"    $key revision ${vs.revision} ${vs.timestamp}")
    }
    //kvoss.debugLogStatus(log)
  }
}

object KeyValueObjectStoreState {

  /** Positions in an encoded reply (format: server.store.KVObjectState.encode) of its left and right values (start,
    * length) and of each entry's start, key and value, in stored order. Built from a reply that decodes
    */
  final class Layout(val left: Option[(Int, Int)],
                     val right: Option[(Int, Int)],
                     val count: Int,
                     val entryStart: Array[Int],
                     val keyStart: Array[Int],
                     val keyLength: Array[Int],
                     val valueStart: Array[Int],
                     val valueLength: Array[Int])

  object Layout {
    def apply(b: Array[Byte]): Layout =
      val bb = java.nio.ByteBuffer.wrap(b)
      def field(): (Int, Int) =
        val len = Varint.getUnsignedInt(bb)
        val start = bb.position()
        bb.position(start + len)
        (start, len)
      val mask = bb.get()
      if (mask & 1 << 0) != 0 then field()
      if (mask & 1 << 1) != 0 then field()
      val left = if (mask & 1 << 2) != 0 then Some(field()) else None
      val right = if (mask & 1 << 3) != 0 then Some(field()) else None
      val count = Varint.getUnsignedInt(bb)
      val entryStart = new Array[Int](count)
      val keyStart = new Array[Int](count)
      val keyLength = new Array[Int](count)
      val valueStart = new Array[Int](count)
      val valueLength = new Array[Int](count)
      var i = 0
      while i < count do
        entryStart(i) = bb.position()
        bb.position(bb.position() + 16 + 8)
        val (ks, kl) = field()
        keyStart(i) = ks
        keyLength(i) = kl
        val (vs, vl) = field()
        valueStart(i) = vs
        valueLength(i) = vl
        i += 1
      new Layout(left, right, count, entryStart, keyStart, keyLength, valueStart, valueLength)

    /** `a` and `b` have the same length and the same bytes everywhere but in the values `l` (the layout of `a`)
      * places: left, right and each entry's value
      */
    def sameOutsideValues(a: Array[Byte], b: Array[Byte], l: Layout): Boolean =
      if a.length != b.length then
        false
      else
        var pos = 0
        var same = true
        def upTo(end: Int, next: Int): Unit =
          same = same && java.util.Arrays.equals(a, pos, end, b, pos, end)
          pos = next
        l.left.foreach((s, n) => upTo(s, s + n))
        l.right.foreach((s, n) => upTo(s, s + n))
        var i = 0
        while same && i < l.count do
          upTo(l.valueStart(i), l.valueStart(i) + l.valueLength(i))
          i += 1
        upTo(a.length, a.length)
        same
  }
  class StoreKeyValueObjectContent(val minimum: Option[Key],
                                   val maximum: Option[Key],
                                   val left: Option[Value],
                                   val right: Option[Value],
                                   val contents: Map[Key, KeyValueObjectState.ValueState])

  object StoreKeyValueObjectContent {
    def apply(db: DataBuffer): StoreKeyValueObjectContent = {
      // Note - content of this method is copied from server.KVObjectState.decode()
      //        copy used instead of re-using the code to avoid temporaries since the server code
      //        adds extra variables to value state to track transaction info

      val bb = db.asReadOnlyBuffer()

      if (bb.limit() == 0) {
        return new StoreKeyValueObjectContent(None, None, None, None, Map())
      }

      if (bb.limit() < 2)
        throw ObjectEncodingError()

      def getBytes: Array[Byte] = {
        if (bb.limit() == 0)
          throw ObjectEncodingError()
        val len = Varint.getUnsignedInt(bb)
        val arr = new Array[Byte](len)
        if (bb.limit() < arr.length)
          throw ObjectEncodingError()
        bb.get(arr)
        arr
      }

      def getKey: Key = Key(getBytes)
      def getValue: Value = Value(getBytes)

      val builder = scala.collection.immutable.HashMap.newBuilder[Key, ValueState]

      def getContent(): Unit = {
        if (bb.limit() < 16 + 8)
          throw ObjectEncodingError()
        val msb = bb.getLong
        val lsb = bb.getLong
        val revision = ObjectRevision(TransactionId(new UUID(msb, lsb)))
        val timestamp = HLCTimestamp(bb.getLong)
        val key = getKey
        val value = getValue
        builder.addOne(key, ValueState(value, revision, timestamp))
      }
      val mask = bb.get()

      val min   = if ((mask & 1 << 0) != 0) Some(getKey) else None
      val max   = if ((mask & 1 << 1) != 0) Some(getKey) else None
      val left  = if ((mask & 1 << 2) != 0) Some(getValue) else None
      val right = if ((mask & 1 << 3) != 0) Some(getValue) else None

      val ncontents = Varint.getUnsignedInt(bb)

      var i = 0
      while i < ncontents do
        getContent()
        i += 1

      new StoreKeyValueObjectContent(min, max, left, right, builder.result())
    }
  }
}
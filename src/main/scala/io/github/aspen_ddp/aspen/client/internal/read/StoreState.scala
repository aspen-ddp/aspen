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
                                shared: Option[KeyValueObjectStoreState] = None) extends StoreState(storeId, revision, refcount, timestamp, readTimestamp) {

  /** Decoded from `rawData`, or taken from `shared`, a state whose rawData is byte for byte the same (the decoding
    * depends on nothing else, so Replication's identical replies decode once)
    */
  val kvoss: KeyValueObjectStoreState.StoreKeyValueObjectContent = shared match {
    case Some(other) => other.kvoss
    case None => rawData match {
      case None => new KeyValueObjectStoreState.StoreKeyValueObjectContent(None, None, None, None, Map())
      case Some(db) => KeyValueObjectStoreState.StoreKeyValueObjectContent(db)
    }
  }

  def lastUpdateTimestamp: HLCTimestamp = {
    val i = kvoss.contents.iterator.map(_._2.timestamp)

    val maxContentTs = i.foldLeft(timestamp)( (maxts, ts) =>  if (ts > maxts) ts else maxts)

    if (maxContentTs > timestamp) maxContentTs else timestamp
  }

  /** A blind insert leaves the object's revision unchanged and shows only in its key's revision */
  lazy val appliedTransactions: Set[UUID] =
    kvoss.contents.valuesIterator.map(_.revision.lastUpdateTxUUID).toSet + revision.lastUpdateTxUUID

  def debugLogStatus(log: String => Unit): Unit = {
    log(s"  KVOSS ${storeId.poolIndex} Rev $revision Ref $refcount TS $timestamp")
    kvoss.contents.foreach { t =>
      val (key, vs) = t
      log(s"    $key revision ${vs.revision} ${vs.timestamp}")
    }
    //kvoss.debugLogStatus(log)
  }
}

object KeyValueObjectStoreState {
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
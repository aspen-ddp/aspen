package io.github.aspen_ddp.aspen.client

import java.util.UUID

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyOrdering, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.Varint

/** Write locks stores reported when the object was read: locked keys and whether an object-level write lock is held */
final case class ReadLocks(keys: Set[Key], objectLevel: Boolean)

object ReadLocks:
  val None: ReadLocks = ReadLocks(Set(), false)

sealed abstract class ObjectState(
                                   val pointer: ObjectPointer,
                                   val revision: ObjectRevision,
                                   val refcount: ObjectRefcount,
                                   val timestamp: HLCTimestamp,
                                   val readTimestamp: HLCTimestamp) {

  def id: ObjectId = pointer.id

  /** Union of the locks reported by every successful store response, set by the reader */
  private[aspen] var readLocks: ReadLocks = ReadLocks.None

  def canEqual(other: Any): Boolean

  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer]

  def lastUpdateTimestamp: HLCTimestamp
}

class MetadataObjectState(
                           pointer: ObjectPointer,
                           revision:ObjectRevision,
                           refcount:ObjectRefcount,
                           timestamp: HLCTimestamp,
                           readTimestamp: HLCTimestamp) extends ObjectState(pointer, revision, refcount, timestamp, readTimestamp) {

  def lastUpdateTimestamp: HLCTimestamp = timestamp

  def canEqual(other: Any): Boolean = other.isInstanceOf[MetadataObjectState]

  override def equals(other: Any): Boolean =
    other match
      case that: MetadataObjectState => (that `canEqual` this) && pointer == that.pointer && revision == that.revision && refcount == that.refcount
      case _ => false

  override def hashCode: Int =
    val hashCodes = List(pointer.hashCode, revision.hashCode, refcount.hashCode)
    hashCodes.reduce( (a,b) => a ^ b )

  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer] = None
}

object MetadataObjectState {
  def apply(
             pointer: ObjectPointer,
             revision:ObjectRevision,
             refcount:ObjectRefcount,
             timestamp: HLCTimestamp,
             readTimestamp: HLCTimestamp): MetadataObjectState = new MetadataObjectState(pointer, revision, refcount, timestamp, readTimestamp)
}

class DataObjectState(
                       override val pointer: DataObjectPointer,
                       revision: ObjectRevision,
                       refcount: ObjectRefcount,
                       timestamp: HLCTimestamp,
                       readTimestamp: HLCTimestamp,
                       val ida: IDA,
                       val sizeOnStore: Int,
                       val data: DataBuffer) extends ObjectState(pointer, revision, refcount, timestamp, readTimestamp) {

  def lastUpdateTimestamp: HLCTimestamp = timestamp

  def size: Int = data.size

  def canEqual(other: Any): Boolean = other.isInstanceOf[DataObjectState]

  override def equals(other: Any): Boolean =
    other match
      case that: DataObjectState => (that `canEqual` this) && pointer == that.pointer && revision == that.revision && refcount == that.refcount && data == that.data
      case _ => false

  override def hashCode: Int =
    val hashCodes = List(pointer.hashCode, revision.hashCode, refcount.hashCode, data.hashCode)
    hashCodes.reduce( (a,b) => a ^ b )

  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer] =
    if storeId.poolId == pointer.poolId && storeId.poolIndex < ida.width then
      Some(ida.encode(data)(storeId.poolIndex))
    else
      None
}

/** The result of a byte-range read of a data object. `data` holds the logical bytes beginning at `offset`.
  * `objectLength` is the object's logical length, known only when the read reached the end of the object.
  */
class DataObjectRangeState(
                            override val pointer: DataObjectPointer,
                            revision: ObjectRevision,
                            refcount: ObjectRefcount,
                            timestamp: HLCTimestamp,
                            readTimestamp: HLCTimestamp,
                            val ida: IDA,
                            val offset: Int,
                            val data: DataBuffer,
                            val objectLength: Option[Int]) extends ObjectState(pointer, revision, refcount, timestamp, readTimestamp) {

  def lastUpdateTimestamp: HLCTimestamp = timestamp

  def size: Int = data.size

  /** Defined only when the object's length is known */
  def appendPosition: Option[AppendPosition] = objectLength.map(AppendPosition(pointer, revision, _))

  def canEqual(other: Any): Boolean = other.isInstanceOf[DataObjectRangeState]

  override def equals(other: Any): Boolean =
    other match
      case that: DataObjectRangeState =>
        (that `canEqual` this) && pointer == that.pointer && revision == that.revision && refcount == that.refcount &&
          offset == that.offset && data == that.data && objectLength == that.objectLength
      case _ => false

  override def hashCode: Int =
    List(pointer.hashCode, revision.hashCode, refcount.hashCode, offset.hashCode, data.hashCode, objectLength.hashCode)
      .reduce( (a,b) => a ^ b )

  /** A partial state can never be used to rebuild a store */
  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer] = None
}

/** The result of a multi-range read of a data object. `ranges` holds one restored (row-aligned, untrimmed) state per
  * requested range, in request order. `objectLength` is the object's logical length, taken from the tail piece, so it
  * is None on RandomAccessReedSolomon when the read had `tail = 0` (the empty tail piece does not report it; the
  * per-piece `DataObjectRangeState.objectLength` still may).
  */
class DataObjectRangesState(
                             override val pointer: DataObjectPointer,
                             revision: ObjectRevision,
                             refcount: ObjectRefcount,
                             timestamp: HLCTimestamp,
                             readTimestamp: HLCTimestamp,
                             val ida: IDA,
                             val ranges: List[DataObjectRangeState],
                             val objectLength: Option[Int]) extends ObjectState(pointer, revision, refcount, timestamp, readTimestamp) {

  def lastUpdateTimestamp: HLCTimestamp = timestamp

  /** Defined only when the object's length is known */
  def appendPosition: Option[AppendPosition] = objectLength.map(AppendPosition(pointer, revision, _))

  def canEqual(other: Any): Boolean = other.isInstanceOf[DataObjectRangesState]

  override def equals(other: Any): Boolean =
    other match
      case that: DataObjectRangesState =>
        (that `canEqual` this) && pointer == that.pointer && revision == that.revision && refcount == that.refcount &&
          ranges == that.ranges && objectLength == that.objectLength
      case _ => false

  override def hashCode: Int =
    List(pointer.hashCode, revision.hashCode, refcount.hashCode, ranges.hashCode, objectLength.hashCode)
      .reduce( (a,b) => a ^ b )

  /** A partial state can never be used to rebuild a store */
  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer] = None
}

object DataObjectState {
  def apply(
             pointer: DataObjectPointer,
             revision:ObjectRevision,
             refcount:ObjectRefcount,
             timestamp: HLCTimestamp,
             readTimestamp: HLCTimestamp,
             ida: IDA,
             sizeOnStore: Int,
             data: DataBuffer): DataObjectState = new DataObjectState(pointer, revision, refcount, timestamp, readTimestamp, ida, sizeOnStore, data)
}

class KeyValueObjectState(
                           override val pointer: KeyValueObjectPointer,
                           revision:ObjectRevision,
                           refcount:ObjectRefcount,
                           timestamp: HLCTimestamp,
                           readTimestamp: HLCTimestamp,
                           val ida: IDA,
                           val minimum: Option[Key],
                           val maximum: Option[Key],
                           val left: Option[Value],
                           val right: Option[Value],
                           val contents: Map[Key, KeyValueObjectState.ValueState],
                           /** True when produced by a partial read (KeySet or KeyRange). `contents` then
                             * holds only the entries that were requested, not the object's full contents */
                           val partial: Boolean = false,
                           /** The object's whole encoded size as the stores reported it with their replies, a partial
                             * read's included. None for a state not restored from replies. Not part of equality */
                           val reportedSize: Option[KeyValueObjectState.ReportedSize] = None
                         ) extends ObjectState(pointer, revision, refcount, timestamp, readTimestamp) {

  /** The size of `contents` as a store encodes it: for a partial state, only of what was read (`reportedSize` has the
    * whole object's) */
  def sizeOnStore: Int =
    def encodedValueSize(v: Value): Int =
      val sz = ida.calculateEncodedSegmentLength(v.bytes.length)
      Varint.getUnsignedIntEncodingLength(sz) + sz
    var size = 1 // mask byte
    minimum.foreach(key => size += Varint.getUnsignedIntEncodingLength(key.bytes.length) + key.bytes.length)
    maximum.foreach(key => size += Varint.getUnsignedIntEncodingLength(key.bytes.length) + key.bytes.length)
    left.foreach(value => size += encodedValueSize(value))
    right.foreach(value => size += encodedValueSize(value))
    size += Varint.getUnsignedIntEncodingLength(contents.size)
    contents.foreach { t =>
      val (key, vs) = t
      size += 16 + 8
      size += Varint.getUnsignedIntEncodingLength(key.bytes.length) + key.bytes.length
      size += encodedValueSize(vs.value)
    }
    size

  def guessSizeOnStoreAfterUpdate(inserts: List[(Key,Array[Byte])], deletes: List[Key]): Int =
    def encodedKeySize(k: Key): Int = Varint.getUnsignedIntEncodingLength(k.bytes.length) + k.bytes.length

    def encodedValueSize(v: Value): Int =
      val sz = ida.calculateEncodedSegmentLength(v.bytes.length)
      Varint.getUnsignedIntEncodingLength(sz) + sz

    val adds = inserts.foldLeft(0){ (sz, t) =>
      16 + 8 + encodedKeySize(t._1) + encodedValueSize(Value(t._2)) + sz
    }

    val dels = deletes.foldLeft(0) { (sz, k) =>
      val x = contents.get(k) match
        case None => 0
        case Some(vs) => 16 + 8 + encodedKeySize(k) + encodedValueSize(vs.value)
      sz + x
    }

    val guess = sizeOnStore + adds - dels

    if guess < 0 then 0 else guess

  /** Rough approximation. Only considers restored sizes */
  def size: Int = contents.foldLeft(0)((sz, t) => sz + t._1.bytes.length + t._2.value.bytes.length) +
    minimum.map(_.bytes.length).getOrElse(0) +
    maximum.map(_.bytes.length).getOrElse(0) +
    left.map(_.bytes.length).getOrElse(0) +
    right.map(_.bytes.length).getOrElse(0)

  def keyInRange(key: Key, ordering: KeyOrdering): Boolean =
    val minOk = minimum match
      case None => true
      case Some(min) => ordering.compare(key, min) >= 0
    val maxOk = maximum match
      case None => true
      case Some(max) => ordering.compare(key, max) < 0
    minOk && maxOk

  def canEqual(other: Any): Boolean = other.isInstanceOf[KeyValueObjectState]

  /** Timestamps are excluded, matching the other ObjectState types */
  override def equals(other: Any): Boolean =
    other match
      case that: KeyValueObjectState =>
        (that `canEqual` this) && pointer == that.pointer && revision == that.revision && refcount == that.refcount &&
          minimum == that.minimum && maximum == that.maximum &&
          KeyValueObjectState.cmp(left.map(_.bytes), that.left.map(_.bytes)) &&
          KeyValueObjectState.cmp(right.map(_.bytes), that.right.map(_.bytes)) &&
          contents == that.contents && partial == that.partial
      case _ => false

  override def hashCode: Int =
    def ha(o: Option[Value]): Int = o match
      case None => 0
      case Some(v) => java.util.Arrays.hashCode(v.bytes)
    val hashCodes = List(pointer.hashCode, revision.hashCode, refcount.hashCode,
      minimum.hashCode, maximum.hashCode, ha(left), ha(right), contents.hashCode)
    hashCodes.reduce( (a,b) => a ^ b )

  def allUpdates: Set[ObjectRevision] = contents.iterator.map(_._2.revision).toSet + revision


  def lastUpdateTimestamp: HLCTimestamp =
    val i = contents.iterator.map(_._2.timestamp)

    val maxContentTs = i.foldLeft(timestamp)( (maxts, ts) =>  if ts > maxts then ts else maxts)

    if maxContentTs > timestamp then maxContentTs else timestamp

  override def toString: String =
    /*
    def p(o:Option[Array[Byte]]): String = o match
      case None => ""
      case Some(arr) => com.ibm.aspen.util.printableArray(arr)
    */
    val min = minimum.map(m => io.github.aspen_ddp.aspen.common.util.printableArray(m.bytes)).getOrElse("")
    val max = maximum.map(m => io.github.aspen_ddp.aspen.common.util.printableArray(m.bytes)).getOrElse("")
    val l = left.map(l => io.github.aspen_ddp.aspen.common.util.printableArray(l.bytes)).getOrElse("")
    val r = right.map(r => io.github.aspen_ddp.aspen.common.util.printableArray(r.bytes)).getOrElse("")

    s"KVObjectState(object: ${pointer.id}, revision: $revision, refcount: $refcount, min: $min, max: $max, left: $l, right: $r, partial: $partial, contents: $contents"

  /** None for partial states: rebuilding a store from them would drop the entries that were not read */
  def getRebuildDataForStore(storeId: StoreId): Option[DataBuffer] =
    if partial || storeId.poolId != pointer.poolId || storeId.poolIndex >= ida.width then
      None
    else
      import io.github.aspen_ddp.aspen.server.store.KVObjectState
      import io.github.aspen_ddp.aspen.server.store.ValueState
      val idaIndex = storeId.poolIndex
      var storeContent: Map[Key, ValueState] = Map()
      contents.foreach { t =>
        val (key, vs) = t
        val idaEncodedValue = Value(ida.encode(vs.value.bytes)(idaIndex))
        storeContent += (key -> new ValueState(idaEncodedValue, vs.revision, vs.timestamp))
      }
      // left & right are IDA-encoded on the write path (SetLeft/SetRight are SingleEncodedValues)
      // so the rebuild data must be encoded to match
      val kvos = new KVObjectState(
        minimum, maximum,
        left.map(v => Value(ida.encode(v.bytes)(idaIndex))),
        right.map(v => Value(ida.encode(v.bytes)(idaIndex))),
        storeContent, Map())
      Some(kvos.encode())
}

object KeyValueObjectState {

  /** The smallest and largest whole size of the object among the stores whose replies held its restored revision. They
    * differ while key updates, which leave that revision alone, are applied on some stores and not yet on others
    */
  final case class ReportedSize(smallest: Int, largest: Int)

  final case class ValueState(value: Value, revision: ObjectRevision, timestamp: HLCTimestamp) {
    override def hashCode = (java.util.Arrays.hashCode(value.bytes), revision, timestamp).##

    override def equals(other: Any) = other match
      case that: ValueState =>
        java.util.Arrays.equals(value.bytes, that.value.bytes) && revision == that.revision && timestamp == that.timestamp
      case _ => false
  }

  def compare(
               pointer: KeyValueObjectPointer,
               revision:ObjectRevision,
               refcount:ObjectRefcount,
               timestamp: HLCTimestamp,
               readTimestamp: HLCTimestamp,
               ida: IDA,
               minimum: Option[Key],
               maximum: Option[Key],
               left: Option[Value],
               right: Option[Value],
               contents: Map[Key, KeyValueObjectState.ValueState]): KeyValueObjectState =
    KeyValueObjectState(pointer, revision, refcount, timestamp, readTimestamp, ida, minimum, maximum, left, right, contents)

  def cmp(a: Option[Array[Byte]], b: Option[Array[Byte]]): Boolean = (a,b) match
    case (None, None) => true
    case (Some(_), None) => false
    case (None, Some(_)) => false
    case (Some(x), Some(y)) => java.util.Arrays.equals(x, y)

  def cmpk(a: Option[Key], b: Option[Key]): Boolean = (a,b) match
    case (None, None) => true
    case (Some(_), None) => false
    case (None, Some(_)) => false
    case (Some(x), Some(y)) => java.util.Arrays.equals(x.bytes, y.bytes)
}

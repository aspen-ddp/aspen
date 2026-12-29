package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectState}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

object KeyValueObjectReader {


  private case class Segment(revision: ObjectRevision, timestamp: HLCTimestamp, storeID: StoreId, data: Value)

  private case class Restorable(revision: ObjectRevision, timestamp: HLCTimestamp, slices: List[(Byte, Value)])
}

class KeyValueObjectReader(metadataOnly: Boolean, pointer: KeyValueObjectPointer, ida: IDA, readUUID: UUID,
                           partial: Boolean = false)
  extends BaseObjectReader[KeyValueObjectPointer, KeyValueObjectStoreState](metadataOnly, pointer, ida, readUUID) {

  import KeyValueObjectReader._

  override protected def createObjectState(storeId:StoreId, readTime: HLCTimestamp, cs: ReadResponse.CurrentState): KeyValueObjectStoreState = {
    // Identical bodies decode identically whatever object revision their stores report, so a repeat of an earlier
    // reply's bytes reuses its decoding. A reply that fails to decode never reaches here as a sharer: the first one
    // to carry such bytes throws, so no earlier state holds them
    //
    // Other IDAs' replies differ in their value segments, so they are never shared. A reply that matches the first
    // decoded one outside its values is aligned with it instead (KeyValueObjectStoreState.alignedTo) and restored by
    // position (alignedContents)
    if ida.isInstanceOf[Replication] then
      val shared = cs.objectData.flatMap { db =>
        responses.valuesIterator.collectFirst {
          case Right(ss) if ss.rawData.exists(o => o.size == db.size && o.compareTo(db) == 0) => ss
        }
      }
      new KeyValueObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.objectData,
        cs.lockedWriteTransactions, shared, sizeOnStore = Some(cs.sizeOnStore))
    else
      val base = responses.valuesIterator.collectFirst { case Right(ss) if ss.isAlignmentBase => ss }
      new KeyValueObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.objectData,
        cs.lockedWriteTransactions, alignmentBase = base, sizeOnStore = Some(cs.sizeOnStore))
  }

  /** The restored contents when every reply that carries data is one alignment base or aligned with it
    * (KeyValueObjectStoreState.alignedTo) and there are at least `threshold` of them. Then every entry of the base
    * sits at the same position in all of those replies with the same key, revision and timestamp, and so reaches the
    * threshold whatever the replies without data and the object revisions say: the general merge would restore each
    * key from exactly these segments. The values are restored by position, without decoding the aligned replies
    */
  private def alignedContents(states: List[KeyValueObjectStoreState]): Option[Map[Key, KeyValueObjectState.ValueState]] =
    val withData = states.filter(_.rawData.nonEmpty)
    withData.find(_.isAlignmentBase) match
      case Some(base) if withData.size >= threshold && withData.forall(s => (s eq base) || s.alignedTo.exists(_ eq base)) =>
        val l = base.layout
        val bb = java.nio.ByteBuffer.wrap(base.bytes)
        val builder = scala.collection.immutable.HashMap.newBuilder[Key, KeyValueObjectState.ValueState]
        var i = 0
        while i < l.count do
          val e = l.entryStart(i)
          val revision = ObjectRevision(TransactionId(new UUID(bb.getLong(e), bb.getLong(e + 8))))
          val timestamp = HLCTimestamp(bb.getLong(e + 16))
          val key = Key(java.util.Arrays.copyOfRange(base.bytes, l.keyStart(i), l.keyStart(i) + l.keyLength(i)))
          val value = Value(ida.restoreArray(withData.map(s => s.storeId.poolIndex -> s.segment(l, i))))
          builder.addOne(key, KeyValueObjectState.ValueState(value, revision, timestamp))
          i += 1
        Some(builder.result())
      case _ => None

  /** The decoded contents when every reply that carries data is one shared decoding of a Replication object and
    * there are at least `threshold` of them. Then every key sits in all of those replies with one segment each (same
    * revision, timestamp and value) and so reaches the threshold, whatever the replies without data and the object
    * revisions say, and the general merge would return exactly these value states
    */
  private def sharedContents(states: List[KeyValueObjectStoreState]): Option[Map[Key, KeyValueObjectState.ValueState]] =
    if !ida.isInstanceOf[Replication] then
      None
    else
      var first: KeyValueObjectStoreState = null
      var n = 0
      var same = true
      val it = states.iterator
      while same && it.hasNext do
        val ss = it.next()
        if ss.rawData.nonEmpty then
          if first == null then first = ss
          else if ss.kvoss ne first.kvoss then same = false
          n += 1
      if same && first != null && n >= threshold then Some(first.kvoss.contents) else None

  override protected def restoreObject(revision:ObjectRevision, refcount: ObjectRefcount, timestamp:HLCTimestamp,
                                       readTime: HLCTimestamp, matchingStoreStates: List[KeyValueObjectStoreState],
                                       allStoreStates: List[KeyValueObjectStoreState]): ObjectState = {
    val storeStates = allStoreStates

    val min = if (matchingStoreStates.count(_.minimum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.minimum.nonEmpty).flatMap(_.minimum)
    else
      None

    val max = if (matchingStoreStates.count(_.maximum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.maximum.nonEmpty).flatMap(_.maximum)
    else
      None

    val left = if (matchingStoreStates.head.left.nonEmpty) {
      val lleft = matchingStoreStates.flatMap { ss => ss.left.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lleft.size < threshold)
        throw BaseObjectReader.NotRestorable(s"KVObject left object attribute is below threshold")
      else
        Some(Value(ida.restoreArray(lleft)))
    } else {
      None
    }

    val right = if (matchingStoreStates.head.right.nonEmpty) {
      val lright = matchingStoreStates.flatMap { ss => ss.right.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lright.size < threshold)
        throw BaseObjectReader.NotRestorable(s"KVObject right object attribute is below threshold")
      else {
        Some(Value(ida.restoreArray(lright)))
      }
    } else {
      None
    }

    val sizes = matchingStoreStates.flatMap(_.sizeOnStore)
    val reportedSize = Option.when(sizes.nonEmpty)(KeyValueObjectState.ReportedSize(sizes.min, sizes.max))

    sharedContents(storeStates).orElse(alignedContents(storeStates)) match
      case Some(contents) =>
        new KeyValueObjectState(pointer, revision, refcount, timestamp, readTime, ida, min, max, left, right, contents, partial,
          reportedSize)
      case None =>
        restoreMerged(revision, refcount, timestamp, readTime, storeStates, min, max, left, right, reportedSize)
  }

  private def restoreMerged(revision: ObjectRevision, refcount: ObjectRefcount, timestamp: HLCTimestamp,
                            readTime: HLCTimestamp, storeStates: List[KeyValueObjectStoreState],
                            min: Option[Key], max: Option[Key], left: Option[Value],
                            right: Option[Value],
                            reportedSize: Option[KeyValueObjectState.ReportedSize]): ObjectState = {
    // One pass: each key collects one slot per store reply (null where that store lacks the key)
    val nStores = storeStates.size
    val perKey = new java.util.HashMap[Key, Array[Segment]](
      math.max(16, (storeStates.headOption.map(_.kvoss.contents.size).getOrElse(0) * 4) / 3 + 1))

    var storeIdx = 0
    storeStates.foreach { ss =>
      val idx = storeIdx
      ss.kvoss.contents.iterator.foreach { (key, vs) =>
        var slots = perKey.get(key)
        if slots == null then
          slots = new Array[Segment](nStores)
          perKey.put(key, slots)
        slots(idx) = Segment(vs.revision, vs.timestamp, ss.storeId, vs.value)
      }
      storeIdx += 1
    }

    val builder = Map.newBuilder[Key, KeyValueObjectState.ValueState]
    val it = perKey.entrySet().iterator()
    while it.hasNext do
      val e = it.next()
      resolve(e.getKey, storeStates, e.getValue) match
        case None =>
        case Some(r) =>
          val v = Value(ida.restoreArray(r.slices.map(t => t._1 -> t._2.bytes)))
          builder += (e.getKey -> KeyValueObjectState.ValueState(v, r.revision, r.timestamp))

    val contents = builder.result()

    new KeyValueObjectState(pointer, revision, refcount, timestamp, readTime, ida, min, max, left, right, contents, partial,
          reportedSize)
  }


  private def anyStoreHasLocked(rev: ObjectRevision, storeStates: List[KeyValueObjectStoreState]): Boolean = {
    storeStates.exists(_.lockedWriteTransactions.contains(TransactionId(rev.lastUpdateTxUUID)))
  }

  private def resolve(key: Key,
                      storeStates: List[KeyValueObjectStoreState],
                      slots: Array[Segment]): Option[Restorable] = {

    // Blind writes of a key need not commit in timestamp order, so the revision is chosen by count alone: at most one
    // reaches the threshold, which is a majority (see BaseObjectReader.getStoreStates)
    var i = 0
    while i < slots.length do
      val s = slots(i)
      if s != null then
        var count = 0
        var j = 0
        while j < slots.length do
          val o = slots(j)
          if o != null && o.revision == s.revision then count += 1
          j += 1
        if count >= threshold then
          val matches = slots.iterator.filter(o => o != null && o.revision == s.revision).toList
          // The newest timestamp among them: a TKVL move keeps a key's revision at the mover's timestamp, so a store
          // that missed the move holds the same revision at an older one (transaction-requirements 2.6). Repair
          // compares entry timestamps, so the read must report the move's, as the object timestamp is chosen
          return Some(Restorable(s.revision, matches.iterator.map(_.timestamp).max,
            matches.map(m => m.storeID.poolIndex -> m.data)))
      i += 1

    // No revision reaches the threshold. The key is absent only when a threshold of the replies lack it, the same
    // proof a revision needs, and no store holds the lock of a transaction that wrote one of its revisions (an
    // allocation or write in progress). Disagreeing revisions prove nothing: replies are taken at different times (a
    // re-read of one store comes later than the others' replies), so a key rewritten twice between them can show three
    // revisions with no lock held, by a store behind on it and two that straddle a commit. Every committed delete is
    // applied by its write-threshold voters, at least a read threshold of stores, so a deleted key does reach it
    var holding = 0
    i = 0
    while i < slots.length do
      if slots(i) != null then holding += 1
      i += 1

    if storeStates.size - holding < threshold || slots.exists(s => s != null && anyStoreHasLocked(s.revision, storeStates)) then
      throw BaseObjectReader.NotRestorable(s"KVObject $key is below threshold")
    else
      None // Item deleted
  }
}

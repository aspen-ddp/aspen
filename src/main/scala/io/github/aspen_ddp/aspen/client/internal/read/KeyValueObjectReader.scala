package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectState}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.IDA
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
    new KeyValueObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.objectData, cs.lockedWriteTransactions)
  }

  override protected def restoreObject(revision:ObjectRevision, refcount: ObjectRefcount, timestamp:HLCTimestamp,
                                       readTime: HLCTimestamp, matchingStoreStates: List[KeyValueObjectStoreState],
                                       allStoreStates: List[KeyValueObjectStoreState], debug: Boolean): ObjectState = {
    //println(s"ATTEMPTING TO Restore object with refcount ${refcount}")
    if (debug)
      println(s"DEBUG KV Restore Object")

    val storeStates = allStoreStates

    val min = if (matchingStoreStates.count(_.kvoss.minimum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.kvoss.minimum.nonEmpty).flatMap(_.kvoss.minimum)
    else
      None

    val max = if (matchingStoreStates.count(_.kvoss.maximum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.kvoss.maximum.nonEmpty).flatMap(_.kvoss.maximum)
    else
      None

    val left = if (matchingStoreStates.head.kvoss.left.nonEmpty) {
      val lleft = matchingStoreStates.flatMap { ss => ss.kvoss.left.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lleft.size < threshold)
        throw BaseObjectReader.NotRestorable(s"KVObject left object attribute is below threshold")
      else
        Some(Value(ida.restoreArray(lleft)))
    } else {
      None
    }

    if (debug)
      println(s"DEBUG KV Restore Object pre max")

    val right = if (matchingStoreStates.head.kvoss.right.nonEmpty) {
      val lright = matchingStoreStates.flatMap { ss => ss.kvoss.right.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lright.size < threshold)
        throw BaseObjectReader.NotRestorable(s"KVObject right object attribute is below threshold")
      else {
        Some(Value(ida.restoreArray(lright)))
      }
    } else {
      None
    }

    if (debug)
      println(s"DEBUG KV Restore Object pre kv")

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
      resolve(e.getKey, storeStates, e.getValue, debug) match
        case None =>
        case Some(r) =>
          if (debug)
            println(s"Creating value state for key ${e.getKey}.")
          val v = Value(ida.restoreArray(r.slices.map(t => t._1 -> t._2.bytes)))
          builder += (e.getKey -> KeyValueObjectState.ValueState(v, r.revision, r.timestamp))

    val contents = builder.result()

    if (debug)
      println(s"Restored Contents: $contents")

    new KeyValueObjectState(pointer, revision, refcount, timestamp, readTime, ida, min, max, left, right, contents, partial)
  }


  private def anyStoreHasLocked(rev: ObjectRevision, storeStates: List[KeyValueObjectStoreState]): Boolean = {
    storeStates.exists(_.lockedWriteTransactions.contains(TransactionId(rev.lastUpdateTxUUID)))
  }

  private def resolve(key: Key,
                      storeStates: List[KeyValueObjectStoreState],
                      slots: Array[Segment],
                      debug: Boolean): Option[Restorable] = {

    // Blind writes of a key need not commit in timestamp order, so the revision is chosen by count alone: at most one
    // reaches the threshold, which is a majority (see BaseObjectReader.getStoreStates)
    var largest = 0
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
          return Some(Restorable(s.revision, s.timestamp, matches.map(m => m.storeID.poolIndex -> m.data)))
        if count > largest then largest = count
      i += 1

    // If we cannot restore even though we have a threshold number of responses, we need to determine whether
    // the item has been deleted or we need to wait for more responses. It is deleted only if no revision could
    // still reach the threshold from the stores yet to answer, and no store holds the lock of a transaction that
    // wrote one of its revisions (an allocation or write in progress)
    val potential = width - storeStates.size

    if debug then
      println(s"Restoring key $key. largest match: $largest thresh: $threshold")

    if largest + potential >= threshold || slots.exists(s => s != null && anyStoreHasLocked(s.revision, storeStates)) then
      throw BaseObjectReader.NotRestorable(s"KVObject $key is below threshold")
    else
      None // Item deleted
  }
}

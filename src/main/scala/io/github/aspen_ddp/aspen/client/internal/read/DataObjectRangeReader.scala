package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{DataObjectRangeState, DataObjectRangesState, ObjectState}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{AppendableIDA, IDA, IDARestoreError}
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{ByteRanges, DataObjectPointer, ObjectRefcount, ObjectRevision, ReadType}
import io.github.aspen_ddp.aspen.common.store.StoreId

/** Restores the part of a data object returned by a ByteRanges read. The restored
  * window is row-aligned and may extend beyond what the caller asked for, so callers trim it.
  */
class DataObjectRangeReader(pointer: DataObjectPointer, ida: IDA, readUUID: UUID, readType: ReadType)
  extends BaseObjectReader[DataObjectPointer, DataObjectStoreState](false, pointer, ida, readUUID):

  private val appendable: AppendableIDA = ida match
    case a: AppendableIDA => a
    case _ => throw new IllegalArgumentException(s"IDA $ida does not support range reads")

  override protected def createObjectState(storeId: StoreId, readTime: HLCTimestamp, cs: ReadResponse.CurrentState): DataObjectStoreState =
    new DataObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.sizeOnStore, cs.objectData)

  override protected def restoreObject(revision: ObjectRevision, refcount: ObjectRefcount, timestamp: HLCTimestamp,
                                       readTime: HLCTimestamp, matchingStoreStates: List[DataObjectStoreState],
                                       allStoreStates: List[DataObjectStoreState], debug: Boolean): ObjectState =

    val sliceSize = matchingStoreStates.head.sizeOnStore

    readType match
      case bytes: ByteRanges => restoreRanges(revision, refcount, timestamp, readTime, matchingStoreStates, sliceSize, bytes)
      case rt => throw new IllegalArgumentException(s"Read type $rt is not a byte range read")

  private def restoreRanges(revision: ObjectRevision, refcount: ObjectRefcount, timestamp: HLCTimestamp,
                            readTime: HLCTimestamp, matchingStoreStates: List[DataObjectStoreState],
                            sliceSize: Int, bytes: ByteRanges): ObjectState =
    // The tail piece is always present, even when empty, so Replication still reports the object length
    val pieces = bytes.pieces(sliceSize).toVector

    // Split each store's concatenated buffer into per-piece segments
    val splits = pieces.scanLeft(0)((pos, p) => pos + (p._2 - p._1))
    val perStore = matchingStoreStates.flatMap: ss =>
      ss.objectData.map: db =>
        val arr = db.getByteArray
        if splits.last != arr.length then
          throw BaseObjectReader.NotRestorable(s"Range restore failed: unexpected response length ${arr.length}")
        ss.storeId.poolIndex -> pieces.indices.map(i => arr.slice(splits(i), splits(i + 1))).toVector

    if perStore.size < threshold then
      throw BaseObjectReader.NotRestorable("Below Threshold")

    try
      val restored = pieces.zipWithIndex.map: (p, i) =>
        val segments = perStore.map((idx, parts) => idx -> parts(i))
        appendable.restoreRange(p._1, sliceSize, segments)
      val states = restored.map: range =>
        new DataObjectRangeState(pointer, revision, refcount, timestamp, readTime, ida,
          range.logicalOffset, DataBuffer(range.data), range.objectLength)
      new DataObjectRangesState(pointer, revision, refcount, timestamp, readTime, ida,
        states.init.toList, restored.last.objectLength)
    catch
      case e: IDARestoreError => throw BaseObjectReader.NotRestorable(s"Range restore failed: ${e.getMessage}")

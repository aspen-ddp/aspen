package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{DataObjectState, ObjectState}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.store.StoreId

class DataObjectReader(metadataOnly: Boolean, pointer: DataObjectPointer, ida: IDA, readUUID: UUID)
  extends BaseObjectReader[DataObjectPointer, DataObjectStoreState](metadataOnly, pointer, ida, readUUID) {

  override protected def createObjectState(storeId:StoreId, readTime: HLCTimestamp, cs: ReadResponse.CurrentState): DataObjectStoreState = {
    new DataObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.sizeOnStore, cs.objectData)
  }

  override protected def restoreObject(revision:ObjectRevision, refcount: ObjectRefcount, timestamp:HLCTimestamp,
                                       readTime: HLCTimestamp, matchingStoreStates: List[DataObjectStoreState],
                                       allStoreStates: List[DataObjectStoreState], debug: Boolean): ObjectState = {

    val sizeOnStore = matchingStoreStates.head.sizeOnStore

    val segments = matchingStoreStates.foldLeft(List[(Byte,DataBuffer)]()) { (l, ss) => ss.objectData match {
      case None => l
      case Some(db) => (ss.storeId.poolIndex -> db) :: l
    }}

    if (segments.size >= threshold) {
      val data = ida.restore(segments)
      DataObjectState(pointer, revision, refcount, timestamp, readTime, ida, sizeOnStore, data)
    }
    else
      throw BaseObjectReader.NotRestorable(s"Below Threshold")
  }
}

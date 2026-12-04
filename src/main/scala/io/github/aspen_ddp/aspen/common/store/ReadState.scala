package io.github.aspen_ddp.aspen.common.store

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Metadata, ObjectId, ObjectType}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

case class ReadState(objectId: ObjectId,
                     metadata: Metadata,
                     objectType: ObjectType.Value,
                     data: DataBuffer,
                     lockedWriteTransactions: Set[TransactionId])

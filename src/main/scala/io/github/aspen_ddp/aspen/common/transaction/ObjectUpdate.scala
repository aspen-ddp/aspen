package io.github.aspen_ddp.aspen.common.transaction

import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.ObjectId

case class ObjectUpdate(objectId: ObjectId, data: DataBuffer)

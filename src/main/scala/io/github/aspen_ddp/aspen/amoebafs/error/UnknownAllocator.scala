package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.client.ObjectAllocatorId

/** No storage pool or allocation group has this id */
case class UnknownAllocator(id: ObjectAllocatorId) extends FSError(s"Unknown allocator: $id")

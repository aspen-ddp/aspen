package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.client.ObjectAllocatorId

/** The allocation group has no fixed IDA, and all segments of a file must have the same: it decides whether they
  * support ranged I/O
  */
case class UnsuitableDataAllocator(id: ObjectAllocatorId)
  extends FSError(s"Allocator without a fixed IDA cannot hold file data: $id")

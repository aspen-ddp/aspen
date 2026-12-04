package io.github.aspen_ddp.aspen.amoebafs.error

/** The change would remove an allocator from the root directory. It can only be replaced by another */
case class RootNeedsAllocator()
  extends FSError("The root directory needs all its allocators, as it has no parent to take one from")

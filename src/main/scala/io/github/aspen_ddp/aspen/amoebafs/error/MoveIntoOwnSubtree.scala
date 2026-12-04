package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.amoebafs.DirectoryPointer

/** A move of directory `pointer` would make it its own ancestor (POSIX EINVAL) */
case class MoveIntoOwnSubtree(pointer: DirectoryPointer) extends FSError {
  override def toString: String = s"Directory ${pointer.uuid} cannot be moved into its own subtree"
}

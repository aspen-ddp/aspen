package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.amoebafs.DirectoryPointer

/** The parents of directory `pointer` lead back to it */
case class CircularAncestors(pointer: DirectoryPointer)
  extends FSError(s"Directory ${pointer.uuid} is its own ancestor")

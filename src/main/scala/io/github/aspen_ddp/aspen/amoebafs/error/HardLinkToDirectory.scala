package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.amoebafs.DirectoryPointer

/** A hard link to directory `pointer` was requested. Directories have exactly one parent, so they cannot be linked
  * (NFS4ERR_ISDIR; POSIX link(2) gives EPERM)
  */
case class HardLinkToDirectory(pointer: DirectoryPointer) extends FSError {
  override def toString: String = s"Directory ${pointer.uuid} cannot be hard linked"
}

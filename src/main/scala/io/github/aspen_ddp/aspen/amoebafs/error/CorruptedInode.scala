package io.github.aspen_ddp.aspen.amoebafs.error

/** The inode object was read but its content cannot be decoded as an inode. `cause` is the decode failure. */
case class CorruptedInode(inodeNumber: Long, decodeFailure: Throwable)
  extends FSError(s"Inode $inodeNumber cannot be decoded", decodeFailure)

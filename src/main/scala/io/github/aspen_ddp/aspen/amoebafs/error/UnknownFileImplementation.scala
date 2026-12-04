package io.github.aspen_ddp.aspen.amoebafs.error

import java.util.UUID

/** The inode is intact, but this process has no implementation of its file type registered under its `typeUUID` */
case class UnknownFileImplementation(inodeNumber: Long, typeUUID: UUID)
  extends FSError(s"Inode $inodeNumber has an unknown implementation: $typeUUID")

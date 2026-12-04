package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.amoebafs.DirectoryPointer

case class DirectoryNotEmpty(pointer: DirectoryPointer) extends FSError

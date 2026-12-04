package io.github.aspen_ddp.aspen.amoebafs.error

/** Thrown when a mode's file-type bits (S_IFMT) do not name a supported file type */
case class InvalidFileMode(mode: Int) extends FSError(s"Invalid file type in mode ${mode.toOctalString}")

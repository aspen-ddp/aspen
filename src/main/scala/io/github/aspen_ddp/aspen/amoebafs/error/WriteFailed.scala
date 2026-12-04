package io.github.aspen_ddp.aspen.amoebafs.error

/** A buffered write through a file handle failed. Every later write and flush on that handle fails with
  * this error, since writes acknowledged before the failure may have been lost.
  */
case class WriteFailed(cause: Throwable) extends FSError

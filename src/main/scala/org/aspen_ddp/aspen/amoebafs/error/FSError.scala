package org.aspen_ddp.aspen.amoebafs.error

import org.aspen_ddp.aspen.AspenError

abstract class FSError(message: String = null, cause: Throwable = null) extends AspenError(message, cause)

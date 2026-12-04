package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.AspenError

abstract class FSError(message: String = null, cause: Throwable = null) extends AspenError(message, cause)

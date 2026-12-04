package io.github.aspen_ddp.aspen.amoebafs.error

import io.github.aspen_ddp.aspen.amoebafs.Directory

/** An entry name longer than `Directory.MaxNameLength` UTF-8 bytes (ENAMETOOLONG) */
case class NameTooLong(name: String) extends FSError {
  override def toString: String =
    s"name of ${name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length} bytes exceeds ${Directory.MaxNameLength}"
}

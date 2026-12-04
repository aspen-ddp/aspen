package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

case class DirectoryEntry(name: String, pointer: InodePointer) {
  def key: Key = DirectoryKey.entryKey(name)

  def value: Array[Byte] = pointer.toArray
}

object DirectoryEntry {
  def apply(key: Key, v: Value): DirectoryEntry = {
    new DirectoryEntry(DirectoryKey.entryName(key), InodePointer(v.bytes))
  }
}

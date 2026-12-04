package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.client.GossipListener
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.util.{byte2uuids, uuids2byte}

import java.util.UUID

/** Tells the other servers of a filesystem that a directory's settings have changed. Without it, they follow once their
  * DirectorySettingsCache entries expire
  */
object SettingsGossip:
  val MessageType: UUID = UUID.fromString("5d0c3a52-7c0b-4f0e-9a39-3f6a1d7be2c4")

  private val EncodedSize: Int = 32

  /** 32 bytes: the filesystem's UUID, then the UUID of the directory's inode object */
  def encode(fileSystem: UUID, directory: ObjectId): Array[Byte] = uuids2byte(List(fileSystem, directory.uuid))

  /** None unless `data` is exactly 32 bytes */
  def decode(data: Array[Byte]): Option[(UUID, ObjectId)] =
    if data.length != EncodedSize then
      None
    else
      val uuids = byte2uuids(data)
      Some((uuids(0), ObjectId(uuids(1))))

  /** Refers to the cache only, as a listener cannot be unregistered and so would keep a FileSystem for the client's
    * life. Ignores malformed messages and those of other filesystems
    */
  class Listener(fileSystem: UUID, cache: DirectorySettingsCache) extends GossipListener:
    val messageTypes: Set[UUID] = Set(MessageType)

    def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
      decode(data).foreach: (changedIn, directory) =>
        if changedIn == fileSystem then
          cache.invalidate(directory)

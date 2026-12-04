package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.YamlFormat.{Format, FormatError}

import java.util.UUID

final case class HostId(uuid: UUID) extends AnyVal

object HostId:

  val BootstrapHostId: HostId = fixed_ids.BootstrapHostId

  object YHostId extends Format[HostId]:
    override def format(o: Object): HostId = o match
      case v: java.lang.String =>
        try
          HostId(UUID.fromString(v))
        catch
          case t: Throwable => throw new FormatError(s"Invalid UUID: $t")
      case _ => throw new FormatError(s"String Required")


object HostState:
  private [aspen] val StateKey = Key(Array[Byte](0))
  private [aspen] val TaskExecutorRootKey = Key(Array[Byte](1))
  private [aspen] val RepairLimitsKey = Key(Array[Byte](2))

  def apply(buff: Array[Byte]): HostState = Codec.decode(codec.HostState.parseFrom(buff))
  
  def apply(kvos: KeyValueObjectState): HostState = HostState(kvos.contents(StateKey).value.bytes)


case class HostState(hostId: HostId,
                     name: String,
                     address: String,
                     dataPort: Int,
                     httpPort: Int,
                     storeTransferPort: Int,
                     storageDevices: Set[StorageDeviceId]):
  
  def encode(): Array[Byte] = Codec.encode(this).toByteArray
  
  def addStorageDevice(deviceId: StorageDeviceId): HostState =
    this.copy(storageDevices = storageDevices + deviceId)

  def removeStorageDevice(deviceId: StorageDeviceId): HostState =
    this.copy(storageDevices = storageDevices - deviceId)
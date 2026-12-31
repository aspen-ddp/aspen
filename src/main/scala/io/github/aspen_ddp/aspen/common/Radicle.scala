package io.github.aspen_ddp.aspen.common

import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectId, ObjectType}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.metadata.fixed_ids

object Radicle:
  val objectId: ObjectId = fixed_ids.RadicleObjectId

  val objectType: ObjectType.Value = ObjectType.KeyValue

  val poolId: PoolId = PoolId.BootstrapPoolId

  val pointer: KeyValueObjectPointer = KeyValueObjectPointer(objectId, poolId)

  private[aspen] val SystemIdKey = Key(Array[Byte](0))
  private[aspen] val BootstrapConfigKey = Key(Array[Byte](1))

  /** Holds the root of the object registry's tree (`client.registries.UUIDObjectRegistry`). Use the registry to look
    * objects up and to register them. The key is for a transaction that must change the tree itself, such as one that
    * removes an entry together with other updates
    */
  val ObjectRegistryKey: Key = Key(Array[Byte](2))

  /** Holds the root of the tree of names (`client.registries.NamespacedUUIDRegistry`). As for `ObjectRegistryKey`, use
    * the registry unless a transaction must change the tree itself
    */
  val NamespacedRegistryKey: Key = Key(Array[Byte](3))

  private[aspen] val StoragePoolsTreeKey = Key(Array[Byte](4))
  private[aspen] val AllocationGroupsTreeKey = Key(Array[Byte](5))
  private[aspen] val HostsTreeKey = Key(Array[Byte](6))
  private[aspen] val StorageDevicesTreeKey = Key(Array[Byte](7))
  private[aspen] val StorageDeviceSetsTreeKey = Key(Array[Byte](8))
  private[aspen] val ServicesTreeKey = Key(Array[Byte](9))
  private[aspen] val CACertificateKey = Key(Array[Byte](10))
  private[aspen] val CAPrivateKeyKey = Key(Array[Byte](11))
  /** UUID of the allocation group that holds new pools' metadata trees */
  private[aspen] val DefaultStoragePoolMetadataAllocatorKey = Key(Array[Byte](12))
  private[aspen] val StoragePoolGroupsTreeKey = Key(Array[Byte](13))



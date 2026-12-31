package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.BackendConfig

import java.util.UUID

object StoragePoolState:
  private [aspen] val ConfigKey = Key(Array[Byte](0))
  private [aspen] val ErrorTreeKey = Key(Array[Byte](1))
  private [aspen] val AllocationTreeKey = Key(Array[Byte](2))
  private [aspen] val AllocationStrategyKey = Key(Array[Byte](3))
  private [aspen] val AllocationStrategyConfigKey = Key(Array[Byte](4))
  private [aspen] val RepairPolicyKey = Key(Array[Byte](5))
  private [aspen] val UnackedCommitsTreeKey = Key(Array[Byte](6))

  val BootstrapPoolId: PoolId = fixed_ids.BootstrapPoolId

  case class StoreEntry(hostId: HostId, storageDeviceId: StorageDeviceId)

  /** State of a pool-to-set migration. `Complete` persists rather than reverting to `None`,
   *  so a pool records its last migration. */
  enum MigrationStatus:
    case InProgress, Complete

  /** @param taskId the system task that makes the migration, for messages to it. A retargeted migration keeps its task */
  case class Migration(targetSet: StorageDeviceSetId, status: MigrationStatus, taskId: UUID)

  /** The pool no longer records the migration that a store transfer was to be part of: it was retargeted or completed.
    * Permanent for that transfer
    */
  private[aspen] final class MigrationChanged(poolId: PoolId)
    extends Exception(s"The migration of pool ${poolId.uuid} was retargeted or completed")

  def getStoreUsageKey(poolIndex: Byte): Key = Key(s"sz${poolIndex}")

  /** Written (empty) by the transaction that repoints the pool at a store's new device at the end of a transfer, so
    * its timestamp says when the store came online there: in the bootstrap pool the next transfer waits for such a
    * store to catch up on the updates it missed in transit (TransferSafety, CATCHING UP) */
  def getStoreRepointKey(poolIndex: Byte): Key = Key(s"rp${poolIndex}")

  /** The smaller of a pool's own slice limit and its backend's, or whichever one is set, or `None` when neither is */
  private[metadata] def declaredMaxSliceSize(maxSliceSize: Option[Int], backendConfig: BackendConfig): Option[Int] =
    (maxSliceSize.toList ++ backendConfig.maxSliceSize.toList).minOption

  def apply(cfg: Array[Byte]): StoragePoolState = Codec.decode(codec.StoragePoolState.parseFrom(cfg))

  def apply(kvos: KeyValueObjectState): StoragePoolState = StoragePoolState(kvos.contents(ConfigKey).value.bytes)


/** @param isMetadataPool true if this is a metadata pool, one that holds storage pools' metadata trees. Fixed when
  *                       the pool is created.
  * @param maxSliceSize the pool's declared slice limit, in bytes, or `None` for no limit. Fixed when the pool is
  *                     created. Stores enforce `effectiveMaxSliceSize`, which also accounts for the backend's own
  *                     limit. Most code should use `maxObjectSize` instead, which converts the effective limit into
  *                     the largest object the pool accepts.
  * @param poolGroup the pool group the pool belongs to, for life
  */
final case class StoragePoolState(
                                   poolId: PoolId,
                                   name: String,
                                   ida: IDA,
                                   maxSliceSize: Option[Int],
                                   stores: Array[StoragePoolState.StoreEntry],
                                   backendConfig: BackendConfig,
                                   storageDeviceSet: StorageDeviceSetId,
                                   poolGroup: StoragePoolGroupId,
                                   currentUsage: Long = 0,
                                   maximumStoreSize: Long = 0,
                                   allocationGroups: List[UUID] = Nil,
                                   migration: Option[StoragePoolState.Migration] = None,
                                   isMetadataPool: Boolean = false
                                 ):

  def encode(): Array[Byte] = Codec.encode(this).toByteArray

  /** The smaller of the pool's declared `maxSliceSize` and the backend's (`backendConfig.maxSliceSize`), or
    * whichever one is set, or `None` when neither is. This is what allocation group membership compares; it does
    * not include the global object cap.
    */
  def declaredMaxSliceSize: Option[Int] = StoragePoolState.declaredMaxSliceSize(maxSliceSize, backendConfig)

  /** The slice limit every store of this pool actually enforces: `declaredMaxSliceSize`, clamped so no object
    * exceeds the global cap (`SizeLimits.MaxObjectBytes`). Always `Some`. Both inputs are fixed at pool creation,
    * so this never changes. Stores compute the same value from their config file
    * (`StoreConfig.effectiveMaxSliceSize`). Most code should use `maxObjectSize` instead.
    */
  def effectiveMaxSliceSize: Option[Int] = Some(SizeLimits.clampSliceSize(ida, declaredMaxSliceSize))

  /** Largest object, in bytes, this pool accepts: `effectiveMaxSliceSize` converted through `ida.maxObjectSize`, so
    * an object of exactly this size encodes to slices no larger than any store of the pool accepts, and one byte
    * more would not. Never more than `SizeLimits.MaxObjectBytes`.
    */
  def maxObjectSize: Option[Int] =
    effectiveMaxSliceSize.map(s => math.min(ida.maxObjectSize(s), SizeLimits.MaxObjectBytes))

  /** Every field, with `stores` as a Seq so it compares by content */
  private def contentFields = (poolId, name, ida, maxSliceSize, stores.toSeq, backendConfig, storageDeviceSet,
    currentUsage, maximumStoreSize, allocationGroups, migration, isMetadataPool, poolGroup)

  override def equals(other: Any): Boolean = other match
    case that: StoragePoolState => contentFields == that.contentFields
    case _ => false

  override def hashCode: Int = contentFields.##

  
    


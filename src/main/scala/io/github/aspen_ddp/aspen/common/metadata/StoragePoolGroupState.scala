package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.DataObjectState
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.BackendConfig

import java.util.UUID

final case class StoragePoolGroupId(uuid: UUID) extends AnyVal

object StoragePoolGroupId:
  /** The pool group of the bootstrap pool, which is the only pool it ever holds */
  val BootstrapPoolGroupName = "aspen-bootstrap"
  val BootstrapPoolGroupId: StoragePoolGroupId = fixed_ids.BootstrapPoolGroupId

  /** The pool group of the initial metadata pool. More metadata pools can be created in it */
  val MetadataPoolGroupName = "aspen-metadata"
  val MetadataPoolGroupId: StoragePoolGroupId = fixed_ids.MetadataPoolGroupId

object StoragePoolGroupState:
  def apply(cfg: Array[Byte]): StoragePoolGroupState = Codec.decode(codec.StoragePoolGroupState.parseFrom(cfg))
  def apply(dos: DataObjectState): StoragePoolGroupState = apply(dos.data.getByteArray)

/** The settings and assignments shared by a group of storage pools, entered once by the operator. Only the people and
  * tools that manage pools use it: the running system reads each pool's own copy.
  *
  * Fixed when the pool group is created: the settings its pools are created with, `ida` to `allocationBitmaps`.
  *
  * @param purpose what the pools are for, in the operator's words. Never blank
  * @param isMetadataPool true if the pools are metadata pools (see StoragePoolState)
  * @param metadataGroup the metadata group whose pools hold the metadata trees of this group's pools. `None` exactly
  *                      when those trees live in the bootstrap pool: for metadata pools and for the bootstrap pool
  * @param allocationBitmaps the number of objects each FSIF pool's allocation bitmap is split over. No other backend
  *                          uses it
  * @param storageDeviceSet the set new pools are placed in, and existing ones belong on
  * @param allocationGroups the allocation groups every pool belongs in, each listed once
  * @param pools the pools of the group, in order of creation
  * @param nextSequence the number in the next new pool's name. Never reused
  * @param updateTaskRunning true while a task is bringing the pools into line with the group
  */
final case class StoragePoolGroupState(
    groupId: StoragePoolGroupId,
    name: String,
    purpose: String,
    ida: IDA,
    maxSliceSize: Option[Int],
    backendConfig: BackendConfig,
    maximumStoreSize: Long,
    isMetadataPool: Boolean,
    metadataGroup: Option[AllocationGroupId],
    allocationBitmaps: Int,
    storageDeviceSet: StorageDeviceSetId,
    allocationGroups: List[AllocationGroupId],
    pools: List[PoolId],
    nextSequence: Int,
    updateTaskRunning: Boolean
):
  def toBytes: Array[Byte] = Codec.encode(this).toByteArray

  /** `StoragePoolState.declaredMaxSliceSize` of every pool in the group: what allocation group membership compares */
  def declaredMaxSliceSize: Option[Int] = (maxSliceSize.toList ++ backendConfig.maxSliceSize.toList).minOption

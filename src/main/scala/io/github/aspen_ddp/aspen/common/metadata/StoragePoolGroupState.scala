package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState, Transaction}
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.BackendConfig

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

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

  /** The pool group is no longer at the revision a change to one of its pools was worked out from. Permanent for that
    * change: only one worked out afresh may be made
    */
  private[aspen] final class RevisionChanged(pointer: DataObjectPointer)
    extends Exception(s"Pool group object ${pointer.id} changed since it was read")

  /** The state of a pool group that a change to one of its pools was worked out from: the change must not commit once
    * the pool group has another
    */
  private[aspen] final case class Required(pointer: DataObjectPointer, revision: ObjectRevision):

    /** Fails with `RevisionChanged` if the pool group has changed. Each attempt of a retried transaction calls this
      * first: the lock alone would make an outdated change abort and be retried for ever
      */
    def check(client: AspenClient)(using ExecutionContext): Future[Unit] =
      client.read(pointer, "required pool group").map: dos =>
        if dos.revision != revision then
          throw new RevisionChanged(pointer)

    /** Makes the transaction commit only if the pool group is unchanged. A lock is no pin, so an attempt that stages
      * no change must not take it
      */
    def lock()(using tx: Transaction): Unit = tx.sharedLockRevision(pointer, revision)

  private[aspen] object Required:
    def check(client: AspenClient, required: Option[Required])(using ExecutionContext): Future[Unit] =
      required.fold(Future.unit)(_.check(client))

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
  * @param updateTask the system task that is bringing the pools into line with the group, if one is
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
    updateTask: Option[UUID]
):
  def toBytes: Array[Byte] = Codec.encode(this).toByteArray

  /** `StoragePoolState.declaredMaxSliceSize` of every pool in the group: what allocation group membership compares */
  def declaredMaxSliceSize: Option[Int] = StoragePoolState.declaredMaxSliceSize(maxSliceSize, backendConfig)

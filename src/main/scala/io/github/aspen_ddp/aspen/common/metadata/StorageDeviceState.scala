package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.Codec
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.YamlFormat.{Format, FormatError}

import java.util.UUID

final case class StorageDeviceId(uuid: UUID) extends AnyVal

object StorageDeviceId:
  val BootstrapStorageDeviceId: StorageDeviceId = fixed_ids.BootstrapStorageDeviceId

  object YStorageDeviceId extends Format[StorageDeviceId]:
    override def format(o: Object): StorageDeviceId = o match
      case v: java.lang.String =>
        try
          StorageDeviceId(UUID.fromString(v))
        catch
          case t: Throwable => throw new FormatError(s"Invalid UUID: $t")
      case _ => throw new FormatError(s"String Required")


object StorageDeviceState:

  private [aspen] val StateKey = Key(Array[Byte](0))

  def apply(buff: Array[Byte]): StorageDeviceState = Codec.decode(codec.StorageDeviceState.parseFrom(buff))
  
  def apply(kvos: KeyValueObjectState): StorageDeviceState = 
    StorageDeviceState(kvos.contents(StateKey).value.bytes)
  
  enum StoreStatus:
    case Initializing, Active, TransferringIn, TransferringOut, Rebuilding, Offline

  /** Operational is the normal state. ShuttingDown and Shutdown bracket a planned physical move
   *  of the device. Failed is the one-way tombstone written by failStorageDevice. */
  enum DeviceStatus:
    case Operational, ShuttingDown, Shutdown, Failed

  /** Hung means the hosting host's probe write to the device has been in flight longer than the hang threshold.
   *  Published by the hosting host; see common/metadata/CLAUDE.md. */
  enum HealthStatus:
    case Healthy, Hung

  /** `transferId` identifies one logical transfer and is shared by the source's TransferringOut
   *  and the destination's TransferringIn entries. It is carried in the on-disk transfer markers
   *  so a copy left behind by an earlier, aborted transfer is never mistaken for this one's. */
  /** `acceptLoss` is set by an operator, only on a Rebuilding entry (AspenClient.acceptRebuildLoss): the rebuild may
   *  finish past objects the pool cannot supply, recording each in the ErrorTree (rebuild-process 5.5). Every write of
   *  an entry by setStoreEntry clears it, so an acceptance covers one rebuild. */
  /** On a Rebuilding entry `transferId` is the rebuild episode instead: a fresh UUID written by every transition
   *  into Rebuilding (setRebuilding). The rebuild records it in its checkpoint and its finished copy (phase-param.rebuilt in rebuilt/), so
   *  staging or a finished copy left by an earlier Rebuilding episode of the store is never resumed or promoted
   *  (rebuild-process.md 2.1, 5.1). */
  case class StoreEntry(status: StoreStatus,
                        transferDevice: Option[StorageDeviceId],
                        transferId: Option[UUID] = None,
                        acceptLoss: Boolean = false):
    /** The rebuild episode of a Rebuilding entry; None for any other status */
    def rebuildEpisode: Option[UUID] = if status == StoreStatus.Rebuilding then transferId else None


case class StorageDeviceState(storageDeviceId: StorageDeviceId,
                              hostId: HostId,
                              currentUsage: Long,
                              totalSize: Long,
                              stores: Map[StoreId, StorageDeviceState.StoreEntry],
                              storageDeviceSet: StorageDeviceSetId,
                              status: StorageDeviceState.DeviceStatus = StorageDeviceState.DeviceStatus.Operational,
                              health: StorageDeviceState.HealthStatus = StorageDeviceState.HealthStatus.Healthy,
                              healthSince: HLCTimestamp = HLCTimestamp.Zero,
                              healthEvidence: String = ""):
  
  def encode(): Array[Byte] = Codec.encode(this).toByteArray

  /** True once an operator has declared this device dead. A tombstoned device still exists and
   *  is still readable -- it holds the list of stores awaiting reconstruction -- but it is no
   *  longer a member of any set or host, and is never a legal destination for a store.
   *
   *  The status is authoritative. The tombstone also zeroes both ids, but a zeroed id on an
   *  otherwise Operational device does not make it failed. */
  def isFailed: Boolean = status == StorageDeviceState.DeviceStatus.Failed

  def isOperational: Boolean = status == StorageDeviceState.DeviceStatus.Operational

  /** True while the device is being, or has been, shelved for a planned physical move. */
  def isShutDownOrShuttingDown: Boolean =
    status == StorageDeviceState.DeviceStatus.ShuttingDown ||
    status == StorageDeviceState.DeviceStatus.Shutdown

  /** The status to write for a store that is coming into service on this device: Active, or
   *  Offline while the device is ShuttingDown or Shutdown.
   *
   *  Every transaction that would make an entry Active -- a store creation, a rebuild or transfer
   *  in finishing, a transfer out rolled back -- reads this state under a KeyRevision and writes
   *  what this returns. That is what keeps a shut-down device from ever holding an Active entry:
   *  a write ordered after the shutdown request sees ShuttingDown and writes Offline, and one
   *  ordered before it is flipped to Offline by the request itself. Only a restart or adoption
   *  turns those Offline entries Active again.
   */
  def serviceStatus: StorageDeviceState.StoreStatus =
    if isShutDownOrShuttingDown then StorageDeviceState.StoreStatus.Offline
    else StorageDeviceState.StoreStatus.Active

  /** Every Active store becomes Offline; all other entries are untouched. */
  def withActiveStoresOffline: StorageDeviceState =
    remapStores(StorageDeviceState.StoreStatus.Active, StorageDeviceState.StoreStatus.Offline)

  /** Every Offline store becomes Active; all other entries are untouched. */
  def withOfflineStoresActive: StorageDeviceState =
    remapStores(StorageDeviceState.StoreStatus.Offline, StorageDeviceState.StoreStatus.Active)

  private def remapStores(from: StorageDeviceState.StoreStatus,
                          to: StorageDeviceState.StoreStatus): StorageDeviceState =
    this.copy(stores = stores.map: (storeId, entry) =>
      if entry.status == from then storeId -> entry.copy(status = to) else storeId -> entry)

  /** Stores this device is committed to receive whose bytes are not, or not all, on it yet, and
   *  so are missing from the self-reported `currentUsage`: transfers in and rebuilds in progress
   *  here, plus the transfers in `pendingTransfers` (its set's rebalance plan) that name this
   *  device and have not started. A started one appears here as TransferringIn and a completed
   *  one as an ordinary entry, so neither is counted twice.
   *
   *  Callers reserve each store's full size. Bytes already copied are then counted twice until
   *  the store arrives, which errs toward the device looking fuller than it is. */
  def incomingStores(pendingTransfers: List[(StoreId, StorageDeviceId, StorageDeviceId)]): Set[StoreId] =
    val inProgress = stores.collect:
      case (sid, entry) if entry.status == StorageDeviceState.StoreStatus.TransferringIn ||
                           entry.status == StorageDeviceState.StoreStatus.Rebuilding => sid
    val planned = pendingTransfers.collect:
      case (sid, _, to) if to == storageDeviceId && !stores.contains(sid) => sid
    inProgress.toSet ++ planned

  def setHost(hostId: HostId): StorageDeviceState =
    this.copy(hostId=hostId)

  def setStoreEntry(storeId: StoreId,
                    status: StorageDeviceState.StoreStatus,
                    transferDevice: Option[StorageDeviceId]): StorageDeviceState =
    this.copy(stores=stores + (storeId -> StorageDeviceState.StoreEntry(status, transferDevice)))

  /** Makes `storeId` Rebuilding on this device under a new rebuild episode (StoreEntry.rebuildEpisode). Every
   *  transition into Rebuilding writes the entry through here, with a fresh `episode` */
  def setRebuilding(storeId: StoreId, episode: UUID): StorageDeviceState =
    this.copy(stores=stores + (storeId -> StorageDeviceState.StoreEntry(
      StorageDeviceState.StoreStatus.Rebuilding, None, Some(episode))))

  def removeStore(storeId: StoreId): StorageDeviceState =
    this.copy(stores=stores - storeId)

  /** The state this device should hold once a transfer of `storeId` onto `failedDestination` has
   *  been abandoned because that destination was declared dead: the entry goes back to Active and
   *  forgets the destination.
   *
   *  That is the whole of the repair. The source never gave up its copy and the pool never
   *  stopped naming it -- a transfer leaves the pool alone until it completes -- so putting the
   *  entry back is what makes the store look ordinary again to everything that keys off Active:
   *  MigratePoolToSetDurableTask's inFlight, SetRebalanceDurableTask's Phase.InFlight, and
   *  rebalancing's ownedStores. Nothing else about the transfer needs undoing at this level.
   *
   *  On a device that is shutting down or shut down the entry goes back to Offline instead; see
   *  serviceStatus. The source's copy is already closed, in outbound/, as the shutdown leaves its
   *  other Offline stores closed.
   *
   *  None when this device is not, or is no longer, the source of that particular transfer. Both
   *  callers read this state inside a transaction that carries a KeyRevision on StateKey, so a
   *  None is the loser of a race re-reading after the winner already restored the entry --
   *  writing nothing is then the correct outcome rather than a clobber, and an empty transaction
   *  commits immediately.
   */
  def restoreAbandonedTransferSource(storeId: StoreId,
                                     failedDestination: StorageDeviceId): Option[StorageDeviceState] =
    stores.get(storeId)
      .filter: entry =>
        entry.status == StorageDeviceState.StoreStatus.TransferringOut &&
        entry.transferDevice.contains(failedDestination)
      .map: _ =>
        setStoreEntry(storeId, serviceStatus, None)
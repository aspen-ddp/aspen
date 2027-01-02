package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.client.internal.pool.SimpleStoragePool
import io.github.aspen_ddp.aspen.client.internal.transaction.{MissedUpdateMarker, TransactionBuilder}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.config.BootstrapConfig
import io.github.aspen_ddp.aspen.common.eventlog.EventLogState.ObserverConfig
import io.github.aspen_ddp.aspen.common.eventlog.{Event, EventFactory, EventLogEntry, EventLogReader, SystemEventLog}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, HostId, IDAPolicy, HostState, StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState, StorageDeviceState, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.network.tls.{CertificateAuthority, Pem}
import io.github.aspen_ddp.aspen.common.network.{CheckStorageDevice, ClientGossip, ClientMessage, ClientResponse, HostMessage, HostResponse}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.transaction.{SharedKeyGuard, TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.server.store.backend.BackendConfig
import scribe.Logging

import java.nio.charset.StandardCharsets
import java.security.PublicKey
import java.security.cert.X509Certificate
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

object AspenClient:
  class InvalidDestination extends Exception("Source and destination devices must be different")
  class StoreNotActive(storeId: StoreId) extends Exception(s"Store $storeId is not in the Active state")
  class StoreNotRebuilding(storeId: StoreId) extends Exception(s"Store $storeId is not being rebuilt")
  class InvalidDeviceSetLevel(childLevel: Int, parentLevel: Int)
    extends Exception(s"Device set level $childLevel must be less than parent level $parentLevel")
  /** A store was about to be written onto a device an operator has declared dead. Terminal:
   *  retrying cannot help, since a tombstone is one-way. */
  class DeviceFailed(deviceId: StorageDeviceId)
    extends Exception(s"Storage device ${deviceId.uuid} has been declared failed")
  /** A store was about to be placed on a device that is shutting down or shut down. Selection
   *  skips such devices; this reports the race where one was chosen anyway. */
  class DeviceNotOperational(deviceId: StorageDeviceId)
    extends Exception(s"Storage device ${deviceId.uuid} is not operational")
  /** fail-storage-device was invoked against a device that already carries a tombstone.
   *  Terminal: the tombstone is one-way, and a recovered device is re-introduced under a new id. */
  class DeviceAlreadyFailed(deviceId: StorageDeviceId)
    extends Exception(s"Storage device ${deviceId.uuid} has already been declared failed")
  /** shutdown-device was refused: with the device's stores offline, pool `poolId` would have
   *  fewer stores on Operational devices than its IDA's write threshold, so nothing could write
   *  it -- and, for the bootstrap pool, nothing could read or write the metadata a shutdown and
   *  any later restart depend on. Terminal: the operator must first move stores off the device
   *  or bring other devices back into service. */
  class ShutdownWouldBreakPool(val poolId: PoolId)
    extends Exception(s"Shutting down the device would leave pool ${poolId.uuid} with fewer stores " +
                      s"on operational devices than its write threshold")
  /** A new pool group was given an allocation group that is not a metadata group to hold its pools' metadata trees.
   *  Raised before any transaction. */
  class NotAMetadataGroup(val groupId: AllocationGroupId)
    extends Exception(s"Allocation group ${groupId.uuid} is not a metadata group")
  /** A pool was to be created in the pool group of the bootstrap pool, of which there is only ever one. Terminal */
  class BootstrapPoolGroupIsFull
    extends Exception("The bootstrap pool group holds only the bootstrap pool: create the pool in another pool group")
  /** The entry of a registered DurableService cannot be decoded, so its state object is not known. Terminal: only a
   *  repair of the entry helps */
  class CorruptServiceEntry(val serviceUUID: UUID, cause: Throwable)
    extends Exception(s"The services tree's entry of DurableService $serviceUUID cannot be decoded", cause)

/** The primary interface for applications using Aspen object storage: object allocation,
 *  transaction building, and object retrieval.
 *
 *  @see [[ReadDriverClient]], which declares the members a ReadDriver needs. They are not
 *       repeated here.
 */
trait AspenClient extends ObjectReader, ReadDriverClient, Logging:
  
  import AspenClient.*

  val typeRegistry: TypeRegistry

  protected var storagePoolCache: Map[PoolId, Future[StoragePool]] = Map.empty

  /** Tests only: handed every transaction this client commits, as built and before the pin check. Read at commit */
  @volatile private[aspen] var testingOnlyOnBuilt: Option[TransactionBuilder.Built => Unit] = None

  def client: AspenClient = this

  private[aspen] lazy val missedUpdateMarker: MissedUpdateMarker = new MissedUpdateMarker(this)

  def shutdown(): Unit = ()

  /** True from the start of `shutdown`. For work that is started by the end of other work, which no timer or retry
    * loop of the client would stop
    */
  private[aspen] def isShutDown: Boolean = false

  /** A reader whose reads give up after `timeout`, failing with ReadTimeout and sending no further requests.
    *
    * Reads are untimed by default: they retry until they restore the object or fail fatally, so a partition or
    * downed hosts only delay them. A timed reader is for a caller that must not wait forever, and has every read
    * method of the client. A ReadTimeout is not an InvalidObject: the object may well exist. The timeout is one
    * deadline for the whole call: the lookup of the object's pool (when not cached) and the object read. A pool load
    * a timed read gives up on keeps running for other callers. `Duration.Inf` returns this client; any other
    * duration must be finite and positive (IllegalArgumentException otherwise).
    */
  def withReadTimeout(timeout: scala.concurrent.duration.Duration): ObjectReader

  /** A reader whose every read is settled: the state it returns reflects every transaction that committed before the
    * read began, even one no store of the object has applied yet, where an ordinary read can return the state such a
    * transaction replaces when this client cannot tell it committed (it learned the commit only through another
    * object). A settled read waits for the transactions holding write locks in each store's first reply to resolve,
    * so it is slower on a busy object.
    *
    * Use it where nothing else would reveal a stale result:
    *  - a read whose result no later transaction checks. An update that requires the revision it read needs none of
    *    this: a stale read makes it abort
    *  - a reader that needs a transaction it saw applied on one object to show on every object it reads next
    *
    * Untimed: a settled read waits as long as a first-reply lock holder stays undecided, which lasts while a store of
    * that transaction is silent. Use `settledReaderBy` to bound it
    */
  def settledReader: ObjectReader

  /** A `settledReader` whose every read gives up at `deadline`, failing with ReadTimeout; a read begun past the
    * deadline fails at once. One deadline thus bounds a whole sequence of reads
    */
  def settledReaderBy(deadline: scala.concurrent.duration.Deadline): ObjectReader

  /** Reads every requested object's committed state at one moment: if any returned object reflects a transaction,
    * every returned object that transaction wrote reflects it too, even where a later transaction has overwritten it.
    *
    * Reads every object, then validates them all with settled reads (metadata only for DataObjects), and repeats
    * until a pass finds nothing changed. That costs two passes when no object changes while it runs, and like
    * `settledReader` it waits for transactions holding locks on the objects to resolve, which lasts while a store of
    * such a transaction is silent. Objects that never stop changing never settle.
    *
    * Untimed unless `deadline` is given. Fails with `ReadTimeout` if a read is still running at the deadline,
    * `SnapshotNotStable` if objects are still changing then, `IllegalArgumentException` if an object is named twice,
    * and with any read's own error (an `InvalidObject` for an object deleted while it runs, say)
    */
  def readSnapshot(reads: Seq[SnapshotRead[?]],
                   deadline: Option[scala.concurrent.duration.Deadline] = None): Future[SnapshotResult]

  def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState]

  def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState]

  def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState]

  def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                   comment: String): Future[KeyValueObjectState]

  def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState]

  def newTransaction(): Transaction

  /** A transaction that commits under `id`, which the caller chose beforehand: a write hold's exempt set names it
    * before the transaction exists (repair-process 8.4) */
  private[aspen] def newTransactionWithId(id: TransactionId): Transaction

  /** A transaction for the repair service's proofs only.
    *
    * Missed-update tracking is off: a proof's no-op commit would otherwise record misses on the very objects being
    * repaired. Entry deletions do not use this: an entry about pool P lives one level closer to the bootstrap pool, so
    * the chain of entries ends and the deletion runs tracked, with `MissedUpdateFinalizationAction.limitTracking`
    * turning tracking off only for the bootstrap pool's own trees.
    */
  private[aspen] def newRepairTransaction(): Transaction =
    val tx = newTransaction()
    tx.disableMissedUpdateTracking()
    tx

  /** As `newRepairTransaction()`, committing under `id` */
  private[aspen] def newRepairTransaction(id: TransactionId): Transaction =
    val tx = newTransactionWithId(id)
    tx.disableMissedUpdateTracking()
    tx

  def getAllocator(allocatorId: ObjectAllocatorId): Future[ObjectAllocator]

  /** One StoragePool per pool: concurrent callers share the load in flight, so every caller (the commit hooks
    * included) holds the same instance and allocation strategy. A failed load is forgotten so the next call retries
    */
  def getStoragePool(poolId: PoolId): Future[StoragePool] =
    given ExecutionContext = this.clientContext
    synchronized:
      storagePoolCache.get(poolId) match
        case Some(pool) => pool
        case None =>
          val load = getStoragePoolPointer(poolId).flatMap: pointer =>
            read(pointer).map(kvos => SimpleStoragePool(this, kvos): StoragePool)
          storagePoolCache += poolId -> load
          load.failed.foreach: _ =>
            synchronized:
              if storagePoolCache.get(poolId).contains(load) then
                storagePoolCache -= poolId
          load

  /** Forgets the cached StoragePool, and any load in flight, so the next getStoragePool rereads the pool object */
  private[aspen] def dropCachedStoragePool(poolId: PoolId): Unit = synchronized:
    storagePoolCache -= poolId

  def getStoragePoolState(poolId: PoolId): Future[StoragePoolState] =
    given ExecutionContext = this.clientContext
    getStoragePoolPointer(poolId).flatMap: pointer =>
      read(pointer).map: kvos =>
        StoragePoolState(kvos)

  def getHostState(hostId: HostId): Future[HostState] =
    given ExecutionContext = this.clientContext
    getHostPointer(hostId).flatMap: pointer =>
      read(pointer).map: kvos =>
        HostState(kvos)

  /** The pool's state and the timestamp of the transaction that last wrote it */
  def getStoragePoolStateAndTimestamp(poolId: PoolId): Future[(StoragePoolState, HLCTimestamp)] =
    given ExecutionContext = this.clientContext
    getStoragePoolPointer(poolId).flatMap: pointer =>
      read(pointer).map: kvos =>
        (StoragePoolState(kvos), kvos.contents(StoragePoolState.ConfigKey).timestamp)

  /** The host's state and the timestamp of the transaction that last wrote it */
  def getHostStateAndTimestamp(hostId: HostId): Future[(HostState, HLCTimestamp)] =
    given ExecutionContext = this.clientContext
    getHostPointer(hostId).flatMap: pointer =>
      read(pointer).map: kvos =>
        (HostState(kvos), kvos.contents(HostState.StateKey).timestamp)
  
  def getStorageDeviceState(storageDeviceId: StorageDeviceId): Future[StorageDeviceState] =
    getStorageDeviceState(storageDeviceId, this)

  /** The device's state read through `reader`: `settledReader` for a host acting on a nudge, which must see the commit
   *  that sent it even when no store has applied it yet */
  def getStorageDeviceState(storageDeviceId: StorageDeviceId, reader: ObjectReader): Future[StorageDeviceState] =
    given ExecutionContext = this.clientContext
    getStorageDevicePointer(storageDeviceId).flatMap: pointer =>
      reader.read(pointer).map: kvos =>
        StorageDeviceState(kvos)

  def getAllocationGroupState(allocationGroupId: AllocationGroupId): Future[AllocationGroupState] =
    given ExecutionContext = this.clientContext
    getAllocationGroupPointer(allocationGroupId).flatMap: pointer =>
      read(pointer).map: dos =>
        AllocationGroupState(dos)

  def getStorageDeviceSetState(storageDeviceSetId: StorageDeviceSetId): Future[StorageDeviceSetState] =
    given ExecutionContext = this.clientContext
    getStorageDeviceSetPointer(storageDeviceSetId).flatMap: pointer =>
      read(pointer).map: dos =>
        StorageDeviceSetState(dos)

  def getStoragePoolGroupState(groupId: StoragePoolGroupId): Future[StoragePoolGroupState] =
    given ExecutionContext = this.clientContext
    getStoragePoolGroupPointer(groupId).flatMap: pointer =>
      read(pointer).map: dos =>
        StoragePoolGroupState(dos)

  def getStoragePoolId(poolName: String): Future[PoolId]
  def getHostId(hostName: String): Future[HostId]
  def getAllocationGroupId(groupName: String): Future[AllocationGroupId]
  def getStorageDeviceSetId(setName: String): Future[StorageDeviceSetId]
  def getStoragePoolGroupId(groupName: String): Future[StoragePoolGroupId]

  def listStoragePools(): Future[List[(String, PoolId)]]
  def listHosts(): Future[List[(String, HostId)]]
  def listAllocationGroups(): Future[List[(String, AllocationGroupId)]]
  def listStorageDeviceSets(): Future[List[(String, StorageDeviceSetId)]]
  def listStoragePoolGroups(): Future[List[(String, StoragePoolGroupId)]]

  // ---- Generic registries ----
  //
  // Two registries live in the radicle: the object registry maps a UUID to an ObjectPointer,
  // the namespaced registry maps "<namespace>.<name>" to a UUID. A subsystem that owns
  // persistent named state composes the two -- it registers its name in its own namespace,
  // and registers the resulting id against its root object.
  //
  // The prepare* forms stage into a caller-supplied transaction so a registration can be made
  // atomic with the allocation of the thing being registered. A name that is already taken
  // surfaces as KeyAlreadyExists from the prepare* forms and as Registry.DuplicateRegistration
  // from the non-transactional register* forms. A name is removed only by a prepare* form,
  // as part of whatever ends the thing it names.
  //
  // The typed getStoragePoolId / listHosts / ... family above is the supported way to reach the
  // namespaces Aspen itself owns; these are the escape hatch for everyone else.

  def getRegisteredObject(objectId: UUID): Future[ObjectPointer]
  def getRegisteredKeyValueObject(objectId: UUID): Future[KeyValueObjectPointer]
  def getRegisteredDataObject(objectId: UUID): Future[DataObjectPointer]
  def registerObject(objectId: UUID, pointer: ObjectPointer): Future[Unit]
  def prepareRegisterObject(objectId: UUID, pointer: ObjectPointer)(using tx: Transaction): Future[Unit]

  def getRegisteredId(namespace: String, name: String): Future[UUID]
  def registerId(namespace: String, name: String, objectId: UUID): Future[Unit]
  def prepareRegisterId(namespace: String, name: String, objectId: UUID)(using tx: Transaction): Future[Unit]
  def listRegisteredIds(namespace: String): Future[List[(String, UUID)]]

  /** Stages the removal of `name`, which must be registered to `objectId`; once the transaction commits the name can
    * be registered again. Fails with NoSuchElementException if the name is not registered, and with
    * Registry.OtherRegistration(key, existing) if it names another id; neither stages anything. The registration is
    * read with a settled read, and the transaction commits only if it is unchanged since; a commit that fails for that,
    * or a KeyNotAtRevision from this call, is retried in a new transaction
    */
  def prepareUnregisterId(namespace: String, name: String, objectId: UUID)(using tx: Transaction): Future[Unit]

  private[aspen] def getStoragePoolPointer(poolId: PoolId): Future[KeyValueObjectPointer]
  private[aspen] def getHostPointer(hostId: HostId): Future[KeyValueObjectPointer]
  private[aspen] def getStorageDevicePointer(storageDeviceId: StorageDeviceId): Future[KeyValueObjectPointer]
  private[aspen] def getAllocationGroupPointer(allocationGroupId: AllocationGroupId): Future[DataObjectPointer]
  private[aspen] def getStorageDeviceSetPointer(storageDeviceSetId: StorageDeviceSetId): Future[DataObjectPointer]
  private[aspen] def getStoragePoolGroupPointer(groupId: StoragePoolGroupId): Future[DataObjectPointer]

  /** Creates a new allocation group.
    *
    * @param maxSliceSize the group's slice limit, fixed for the group's lifetime, or `None` for no limit. Allowed
    *                     only with `ExactMatch` and must be at least `ida.minSliceSize`; anything else throws
    *                     `IllegalArgumentException`. It is a floor: only pools and groups with no limit or one at
    *                     least as large may join, and an unlimited group accepts only unlimited members. The object
    *                     size limit users see is the group's derived `maxObjectSize`.
    * @param idaPolicy   `ExactMatch` (the default) requires every member's IDA to equal `ida`; `AllowAll` accepts
    *                    any member. Fixed for the group's lifetime.
    * @param ida         the IDA members must equal. Required for `ExactMatch` and must be `None` for `AllowAll`;
    *                    anything else throws `IllegalArgumentException`.
    * @param isMetadataGroup true for a metadata group, which accepts only metadata pools and other metadata
    *                        groups. Fixed for the group's lifetime.
    */
  def createAllocationGroup(groupName: String,
                            level: Int,
                            maxSliceSize: Option[Int] = None,
                            idaPolicy: IDAPolicy = IDAPolicy.ExactMatch,
                            ida: Option[IDA] = None,
                            isMetadataGroup: Boolean = false): Future[AllocationGroupId]

  /** Creates a new pool group: the settings that every pool in it will have, and what those pools are assigned to. It
    * creates no pools.
    *
    * Everything is checked before anything is written. Besides the errors below, it fails with `KeyAlreadyExists` if
    * the name is taken, and with `NoSuchElementException` if the device set or an allocation group doesn't exist.
    *
    * @param name the pool group's name, which its pools' names start with. Fails with `IllegalArgumentException` if blank
    * @param purpose what the pools are for. Fails with `IllegalArgumentException` if blank. Can be changed later
    *                (`setStoragePoolGroupPurpose`)
    * @param maxSliceSize the largest slice, in bytes, any store of a pool holds for one object, or `None` for no limit.
    *                     A pool's `maxObjectSize` is derived from it
    * @param backendConfig the stores' backend. Its own optional `maxSliceSize` combines with the pool group's as
    *                      `min(pool group, backend)`; that effective limit is what stores enforce and what a pool's
    *                      `maxObjectSize` is derived from. Fails with `IllegalArgumentException` if either limit is
    *                      smaller than `ida.minSliceSize`, since such a limit admits no objects at all
    * @param maximumStoreSize the most bytes a store may hold, or 0 for no limit
    * @param storageDeviceSet the set the pools' stores are placed in
    * @param isMetadataPool true if the pools are metadata pools: ones that hold the metadata trees of other pools and
    *                       may join only metadata groups. They can't use FSIF
    * @param metadataGroup the metadata group whose pools hold the metadata trees of this group's pools, or `None` for
    *                      the default one. Fails with `NotAMetadataGroup` if it is not a metadata group, and with
    *                      `IllegalArgumentException` if given for metadata pools, whose trees live in the bootstrap pool
    * @param allocationBitmaps the number of objects the allocation bitmap of an FSIF pool is split over, 1 to 256, or
    *                          `None` for the default of 25. A pool gets no more than its segmentCount. Transactions
    *                          that allocate from or delete in different ones do not wait for each other. Fails with
    *                          `IllegalArgumentException` if it is out of range or given for another backend
    * @param allocationGroups the allocation groups to assign the pool group to. A repeated one counts once. Fails with
    *                         the errors of `AllocationGroupState.checkPoolGroup` if one would not accept its pools
    */
  def createStoragePoolGroup(name: String,
                             purpose: String,
                             ida: IDA,
                             maxSliceSize: Option[Int],
                             backendConfig: BackendConfig,
                             storageDeviceSet: StorageDeviceSetId,
                             maximumStoreSize: Long,
                             isMetadataPool: Boolean = false,
                             metadataGroup: Option[AllocationGroupId] = None,
                             allocationBitmaps: Option[Int] = None,
                             allocationGroups: List[AllocationGroupId] = Nil): Future[StoragePoolGroupId]

  /** Changes what a pool group says its pools are for. Fails with `IllegalArgumentException` if `purpose` is blank, and
    * with `NoSuchElementException` if there is no such pool group.
    */
  def setStoragePoolGroupPurpose(groupId: StoragePoolGroupId, purpose: String): Future[Unit]

  /** Assigns a pool group to an allocation group: every pool in it, present and future, becomes a member.
    *
    * One transaction records the assignment. Pools created from then on are members at once, and a system durable task
    * (UpdatePoolGroupDurableTask) adds the existing ones: the pool group's `updateTask` is set until it has. Does
    * nothing if the pool group is already assigned to it.
    *
    * Fails with the errors of `AllocationGroupState.checkPoolGroup` if the allocation group would not accept the pools,
    * and with `NoSuchElementException` if either group doesn't exist. A failed call changes nothing.
    */
  def assignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId): Future[Unit]

  /** Undoes `assignPoolGroup`, in the same way: the existing pools are removed from the allocation group by the task.
    * Nothing more is allocated from them through it, once clients have noticed. The objects they hold are unaffected.
    * Does nothing if the pool group is not assigned to it. Fails with `NoSuchElementException` if either group doesn't
    * exist
    */
  def unassignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId): Future[Unit]

  /** Moves a pool group to another storage device set.
    *
    * One transaction records the new set. Pools created from then on are placed there, and a system durable task
    * (UpdatePoolGroupDurableTask) migrates the existing ones, one at a time: the pool group's `updateTask` is set
    * until all have moved. The set can be changed again before that, which redirects the pool being migrated. Does
    * nothing if the set is the pool group's current one, even while its pools are still moving there.
    *
    * Fails with `NoSuchElementException` if the pool group or the set doesn't exist. A set without devices is accepted,
    * but no pool can move to it until it has some.
    */
  def movePoolGroupToSet(groupId: StoragePoolGroupId, targetSetId: StorageDeviceSetId): Future[Unit]

  /** Creates the next pool of a pool group, in one transaction: it has the group's settings, is placed on the group's
    * device set, belongs to the allocation groups the pool group is assigned to, and is named `<group>-<number>`.
    * A number is used once, and only by a creation that succeeds.
    *
    * Fails with `BootstrapPoolGroupIsFull` for the bootstrap pool group, with `NoSuchElementException` if there is no
    * such pool group, and with `AllocationError` if its device set has no devices or its metadata group no pools. A
    * failed creation changes nothing.
    */
  def createStoragePool(groupId: StoragePoolGroupId): Future[PoolId]

  def createStorageDeviceSet(name: String, level: Int, parent: Option[StorageDeviceSetId]): Future[StorageDeviceSetId]

  /** Register a new host, in a single atomic transaction: a new HostState object is allocated
   *  and registered in the hosts tree, and `name` is registered in the host namespace.
   *
   *  Fails with KeyAlreadyExists if `name` is already registered, and does not retry: a name
   *  collision is an operator error rather than a transient one.
   *
   *  The host is created with no storage devices. Devices are added afterwards by
   *  createStorageDevice, which is also what makes the host useful for anything. Nothing here
   *  touches the new machine's filesystem -- see server.HostManager.createHost for that.
   *
   *  `hostId` is supplied by the caller so that anything bound to the id beforehand, such as
   *  the host's TLS certificate, can be prepared before this registration commits. */
  def createHost(name: String,
                 address: String,
                 dataPort: Int,
                 httpPort: Int,
                 storeTransferPort: Int,
                 hostId: HostId = HostId(UUID.randomUUID())): Future[HostId]

  /** Register a new storage device on `hostId` and place it in the level-0 device set
   *  `deviceSetId`, in a single atomic transaction: a new StorageDeviceState object is
   *  allocated and registered in the storage devices tree, the owning HostState gains the
   *  device id, and the set's memberDevices gains the device id.
   *
   *  Fails with NoSuchElementException if the host or the set is unknown, or with
   *  StorageDeviceSetState.NotLevelZero if the set is not level 0.
   *
   *  No store is created. Stores appear on the device when a pool is assigned to it. */
  def createStorageDevice(hostId: HostId, deviceSetId: StorageDeviceSetId): Future[StorageDeviceId]

  /** Nest a source allocation group inside a destination allocation group, both
   *  identified by name. The destination group's level must be strictly greater than
   *  the source group's level (enforced by AllocationGroupState.addGroup, which throws
   *  AllocationGroupState.InvalidLevel otherwise). Fails with NoSuchElementException if
   *  either name is not registered. Uses the system durable task path for any usage
   *  cascade (no local TaskExecutor). */
  def addGroupToGroup(sourceGroupName: String, destGroupName: String): Future[Unit] =
    given ExecutionContext = this.clientContext
    for
      childId  <- getAllocationGroupId(sourceGroupName)
      parentId <- getAllocationGroupId(destGroupName)
      _        <- AllocationGroupState.addGroup(this, childId, parentId, None)
    yield ()

  /** Move a storage device (by id) from its current level-0 device set into
   *  `targetSetId` (which must also be level 0), in a single atomic transaction.
   *  Fails with NoSuchElementException if the device or target set is unknown, or
   *  StorageDeviceSetState.NotLevelZero if the target set is not level 0. */
  def moveDeviceToSet(deviceId: StorageDeviceId, targetSetId: StorageDeviceSetId): Future[Unit] =
    StorageDeviceSetState.moveDevice(this, deviceId, targetSetId)

  /** Begin migrating every store of `poolId` onto devices of `targetSetId`. For UpdatePoolGroupDurableTask, which moves
   *  the pools of a pool group one at a time: use `movePoolGroupToSet`.
   *
   *  One transaction flips the pool's `storageDeviceSet`, records
   *  `Migration(targetSetId, InProgress)`, swaps the pool between the two sets'
   *  `assignedPools`, strips the pool's stores from both sets' `pendingTransfers`, and (on a
   *  first call) enrolls a MigratePoolToSetDurableTask with the system task executor. There is
   *  therefore no window in which a pool is InProgress with no task driving it.
   *
   *  Returns as soon as that transaction commits; progress is observable via the pool's
   *  `migration` field. A call naming the pool's current set is a silent no-op. A call against
   *  a pool that is already migrating retargets it, reusing the running task.
   *
   *  Fails with NoSuchElementException if the pool or the target set does not exist. With `requiredGroup`, the state
   *  of the pool's pool group this migration was worked out from, it fails with
   *  `StoragePoolGroupState.RevisionChanged` once that has changed.
   */
  private[aspen] def migratePoolToSet(poolId: PoolId, targetSetId: StorageDeviceSetId,
                                      requiredGroup: Option[StoragePoolGroupState.Required] = None): Future[Unit]

  /** Declare `deviceId` dead and begin reconstructing every store that lived on it.
   *
   *  One transaction enrolls a FailedStorageDeviceDurableTask, which then tombstones the device
   *  -- removing it from its set and its owning host, setting its status to Failed and zeroing both ids -- and moves its stores
   *  one at a time onto live devices of each store's pool's set, marked Rebuilding. Returns as
   *  soon as the enrollment commits; progress is observable via `show-device`.
   *
   *  The tombstone is one-way. A recovered device is re-introduced as a new device with a new id.
   *
   *  For a drive that has physically failed and whose data is unrecoverable. Unlike shutdownStorageDevice there is,
   *  by design, no pool-health check: the device's data is already gone, so refusing could save nothing and would only
   *  delay rebuilding it elsewhere. Its absence is not a flaw (systemic-loss-protection.md S10); do not add one.
   *
   *  Fails with NoSuchElementException if the device does not exist, or DeviceAlreadyFailed if it
   *  is already tombstoned. Two simultaneous calls both enroll, which is harmless: the task's
   *  steps are idempotent and racing drains lose on their KeyRevision requirements and retry. A retry after an
   *  enrollment that committed but was reported TransactionOutcomeUnknown finds its own task and succeeds.
   */
  def failStorageDevice(deviceId: StorageDeviceId): Future[Unit]

  def transact[T](prepare: Transaction => Future[T])(using ec: ExecutionContext): Future[T] =
    val tx = newTransaction()

    val fprep = try prepare(tx) catch
      case err: Throwable => Future.failed(err)

    // Only a preparation failure aborts. Once commit() is called the outcome belongs to the
    // stores and abort() would throw AbortAfterCommit.
    fprep.failed.foreach(err => tx.abort(err))

    for
      prepResult <- fprep
      _ <- tx.commit()
    yield prepResult

  def transactUntilSuccessful[T](prepare: Transaction => Future[T])(using ec: ExecutionContext): Future[T] =
    retryStrategy.retryUntilSuccessful:
      transact(prepare)
    
  def transactUntilSuccessfulWithRecovery[T](onCommitFailure: Throwable => Future[Unit])(prepare: Transaction => Future[T])(using ec: ExecutionContext): Future[T] =
    retryStrategy.retryUntilSuccessful(onCommitFailure):
      transact(prepare)
      
  /** Lets the rebuild of `storeId` finish past objects no peer can supply (rebuild-process 5.5). Sets
   *  `acceptLoss` on the store's Rebuilding entry on the device its pool names, and nudges that device's
   *  host. The rebuild's next pass that ends with objects still unreadable records each in the pool's ErrorTree against
   *  the store, so repair
   *  restores it if it ever becomes readable, and finishes. Fails with StoreNotRebuilding unless the entry is
   *  Rebuilding. The flip that promotes the store clears the flag. Only a collision is retried. */
  def acceptRebuildLoss(storeId: StoreId): Future[Unit] =
    given ExecutionContext = this.clientContext

    val fStaged: Future[CheckStorageDevice] = transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
      given Transaction = tx

      for
        poolState <- getStoragePoolState(storeId.poolId)
        deviceId = poolState.stores(storeId.poolIndex).storageDeviceId
        ptr <- getStorageDevicePointer(deviceId)
        kvos <- read(ptr)
        state = StorageDeviceState(kvos)
      yield
        state.stores.get(storeId) match
          case Some(entry) if entry.status == StorageDeviceState.StoreStatus.Rebuilding && !state.isFailed =>
            val newState = state.copy(stores = state.stores + (storeId -> entry.copy(acceptLoss = true)))
            tx.update(ptr, None, None,
              List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
              List(Insert(StorageDeviceState.StateKey, newState.encode())))
            CheckStorageDevice(state.hostId, clientId, deviceId)
          case _ => throw new StoreNotRebuilding(storeId)

    fStaged.map(sendBestEffortHostMessage)

  /** Re-places a store being rebuilt onto `destinationId` (rebuild-process 4.2): its rebuild there starts afresh, and
   *  the one on its current device is abandoned. The remedy for a destination that is out of space, co-locates the
   *  pool's stores, or sits on suspect media. One transaction removes the store's Rebuilding entry from its current
   *  device, writes a Rebuilding entry on the destination, and repoints the pool (and, for a bootstrap-pool store, the
   *  radicle's bootstrap config), as FailedStorageDeviceDurableTask.moveStore does. Both hosts are nudged: the old
   *  one's reconcile cancels its rebuild and deletes its staging copy, the new one's starts the rebuild.
   *
   *  Fails with StoreNotRebuilding unless the store's entry on the device its pool names is Rebuilding, and with
   *  InvalidDestination, DeviceFailed or DeviceNotOperational for a destination that cannot take it (the current
   *  device, a failed or non-operational one, or one that already lists the store). Only a collision is retried. */
  def replaceRebuild(storeId: StoreId, destinationId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = this.clientContext

    // After an attempt that committed but was reported TransactionOutcomeUnknown, the retry finds the pool naming the
    // destination and the destination Rebuilding, and succeeds with that attempt's nudges rather than failing with
    // InvalidDestination (paxos-transactions 10.11)
    val retry = StopRetrying.collisionRetry()
    @volatile var staged: List[CheckStorageDevice] = Nil
    // The new Rebuilding episode, one for every attempt, so a retry recognizes its own commit by it
    val episode = UUID.randomUUID()

    val fStaged: Future[List[CheckStorageDevice]] =
      transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
        given Transaction = tx

        def replace(poolPtr: KeyValueObjectPointer, poolKvos: KeyValueObjectState, poolState: StoragePoolState,
                    sourceId: StorageDeviceId, dstPtr: KeyValueObjectPointer, dstKvos: KeyValueObjectState,
                    dstState: StorageDeviceState): Future[List[CheckStorageDevice]] = for
          srcPtr <- getStorageDevicePointer(sourceId)
          srcKvos <- read(srcPtr)
          srcState = StorageDeviceState(srcKvos)
          _ =
            if !srcState.stores.get(storeId).exists(_.status == StorageDeviceState.StoreStatus.Rebuilding) then
              throw new StoreNotRebuilding(storeId)
            if sourceId == destinationId || dstState.stores.contains(storeId) then
              throw InvalidDestination()
            if dstState.isFailed then
              throw DeviceFailed(destinationId)
            if !dstState.isOperational then
              throw DeviceNotOperational(destinationId)
          // Repointed before prepRadicleUpdate reads the pool's store map, as moveStore does
          _ = poolState.stores(storeId.poolIndex) = StoragePoolState.StoreEntry(dstState.hostId, destinationId)
          _ <- BootstrapConfig.prepRadicleUpdate(this, storeId, poolState, dstState.hostId)
        yield
          tx.update(srcPtr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey, srcKvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey, srcState.removeStore(storeId).encode())))
          val newDst = dstState.setRebuilding(storeId, episode)
          tx.update(dstPtr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey, dstKvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey, newDst.encode())))
          tx.update(poolPtr, None, None,
            List(KeyRevision(StoragePoolState.ConfigKey, poolKvos.contents(StoragePoolState.ConfigKey).revision)),
            List(Insert(StoragePoolState.ConfigKey, poolState.encode())))
          val nudges = List(CheckStorageDevice(dstState.hostId, clientId, destinationId),
                            CheckStorageDevice(srcState.hostId, clientId, sourceId))
          staged = nudges
          nudges

        for
          poolPtr <- getStoragePoolPointer(storeId.poolId)
          poolKvos <- read(poolPtr)
          poolState = StoragePoolState(poolKvos)
          sourceId = poolState.stores(storeId.poolIndex).storageDeviceId
          dstPtr <- getStorageDevicePointer(destinationId)
          dstKvos <- read(dstPtr)
          dstState = StorageDeviceState(dstKvos)
          done = retry.mayHaveCommitted && sourceId == destinationId &&
            dstState.stores.get(storeId).exists(_.rebuildEpisode.contains(episode))
          // Nothing staged when done: the empty transaction succeeds
          nudges <- if done then Future.successful(staged) else replace(poolPtr, poolKvos, poolState, sourceId,
                                                                          dstPtr, dstKvos, dstState)
        yield nudges

    fStaged.map(_.foreach(sendBestEffortHostMessage))

  def transferStore(storeId: StoreId, destinationId: StorageDeviceId): Future[Unit] =
    startTransfer(storeId, destinationId, None)

  /** `transferStore` for MigratePoolToSetDurableTask, whose instances can overlap. With `requiredMigration`, the
   *  migration in progress that this transfer is part of, the transfer starts only if that is still the migration the
   *  pool records, and fails with `StoragePoolState.MigrationChanged` once it is not. Every attempt checks this, and
   *  the transaction guards the pool's `ConfigKey` at the revision checked, so no retarget or completion of the
   *  migration can come between the check and the start.
   */
  private[aspen] def startTransfer(storeId: StoreId, destinationId: StorageDeviceId,
                                   requiredMigration: Option[StoragePoolState.Migration]): Future[Unit] =
    given ExecutionContext = this.clientContext

    // Only a collision is retried. The rebalance and migration tasks await this future inside a
    // pass and treat a failure as "back off and retry on the next poll".
    //
    // One transfer id for every attempt. After an attempt that committed but was reported
    // TransactionOutcomeUnknown, the retry finds the source TransferringOut under this id, or the
    // pool already naming the destination once the transfer has finished, and succeeds with the
    // same nudge rather than failing with StoreNotActive or InvalidDestination (paxos-transactions 10.11)
    val transferId = UUID.randomUUID()
    val retry = StopRetrying.collisionRetry()
    val fStaged: Future[CheckStorageDevice] = transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
      given Transaction = tx

      for
        // The pool state must be read fresh: a StoragePool object holds no store-to-device mapping,
        // and a snapshot would show where the stores were when it was taken. The source device must be read fresh -- a store that has already
        // moved once (a migration retarget, or two successive rebalances) would otherwise be
        // transferred out of the device it used to live on. When the stale source happens to
        // equal the true destination this surfaces as a StopRetrying InvalidDestination and
        // wedges the caller; when it does not, it marks the wrong device TransferringOut.
        poolPtr <- getStoragePoolPointer(storeId.poolId)
        poolKvos <- read(poolPtr)
        poolState = StoragePoolState(poolKvos)
        sourceId = poolState.stores(storeId.poolIndex).storageDeviceId
        srcPtr <- getStorageDevicePointer(sourceId)
        srcKvos <- read(srcPtr)
        srcState = StorageDeviceState(srcKvos)
        dstPtr <- getStorageDevicePointer(destinationId)
        dstKvos <- read(dstPtr)
        dstState = StorageDeviceState(dstKvos)
      yield
        val alreadyStarted = retry.mayHaveCommitted && (sourceId == destinationId ||
          srcState.stores.get(storeId).exists(_.transferId.contains(transferId)))

        if alreadyStarted then
          // Nothing staged: the empty transaction succeeds, and the destination is nudged again
          CheckStorageDevice(dstState.hostId, clientId, destinationId)
        else
          if requiredMigration.exists(m => !poolState.migration.contains(m)) then
            throw StoragePoolState.MigrationChanged(storeId.poolId)

          if sourceId == destinationId then
            throw InvalidDestination()

          // A store on a tombstoned device is silently lost: nothing reconciles it, because
          // reconcileDeviceState ignores failed devices outright.
          if dstState.isFailed then
            throw DeviceFailed(destinationId)

          if !dstState.isOperational then
            throw DeviceNotOperational(destinationId)

          srcState.stores.get(storeId) match
            case None => throw StoreNotActive(storeId)
            case Some(entry) =>
              if entry.status != StorageDeviceState.StoreStatus.Active then
                throw StoreNotActive(storeId)

              // Update Source Device
              val newSrcEntry = StorageDeviceState.StoreEntry(
                StorageDeviceState.StoreStatus.TransferringOut,
                Some(destinationId),
                Some(transferId)
              )
              val newSrcStores = srcState.stores + (storeId -> newSrcEntry)
              val newSrcState = srcState.copy(stores = newSrcStores)

              val srcReqs = List(KeyRevision(StorageDeviceState.StateKey, srcKvos.contents(StorageDeviceState.StateKey).revision))
              val srcOps = List(Insert(StorageDeviceState.StateKey, newSrcState.encode()))

              tx.update(srcPtr, None, None, srcReqs, srcOps)

              // Update Destination Device
              val newDstEntry = StorageDeviceState.StoreEntry(
                StorageDeviceState.StoreStatus.TransferringIn,
                Some(sourceId),
                Some(transferId)
              )
              val newDstStores = dstState.stores + (storeId -> newDstEntry)
              val newDstState = dstState.copy(stores = newDstStores)

              val dstReqs = List(KeyRevision(StorageDeviceState.StateKey, dstKvos.contents(StorageDeviceState.StateKey).revision))
              val dstOps = List(Insert(StorageDeviceState.StateKey, newDstState.encode()))

              tx.update(dstPtr, None, None, dstReqs, dstOps)

              // Shared, so starts of the pool's other stores don't collide with this one
              if requiredMigration.nonEmpty then
                tx.guardKeys(poolPtr, None, List(SharedKeyGuard.Item.Present(StoragePoolState.ConfigKey,
                  poolKvos.contents(StoragePoolState.ConfigKey).revision)))

              // Built here, sent by the map below once the transaction has committed.
              // Registering this on tx.result instead would send it from a task the returned
              // future does not wait on: tx.commit() hands back the same promise as tx.result,
              // so a caller that exits the moment this future completes could lose the message.
              // Each retry attempt builds its own, and only the successful attempt's value
              // reaches the map below, so a retried transaction cannot double-send.
              CheckStorageDevice(
                dstState.hostId,
                clientId,
                destinationId
              )

    fStaged.map(sendBestEffortHostMessage)

  /** Rolls back an outstanding transfer of `storeId`: the source entry goes back to Active with no
   *  transfer device and the destination's TransferringIn entry is removed, in one transaction.
   *
   *  Completes with true when it rolled a transfer back and false when it found nothing to do.
   *
   *  Succeeds and changes nothing when no transfer is outstanding -- the store is Active, or the
   *  transfer already completed and the pool names the destination. When it does change something,
   *  best-effort CheckStorageDevice nudges go to the source and destination hosts once the
   *  transaction has committed, so a host that has begun moving bytes sees the withdrawn entries
   *  promptly rather than on its next device poll. Nothing is sent when nothing changed.
   */
  def abortStoreTransfer(storeId: StoreId): Future[Boolean] =
    given ExecutionContext = this.clientContext

    // As in transferStore: only a collision is retried. An attempt that committed but was reported
    // TransactionOutcomeUnknown leaves nothing outstanding, so the retry stages nothing; it then
    // reports that attempt's rollback and sends its nudges (paxos-transactions 10.11)
    val retry = StopRetrying.collisionRetry()
    @volatile var staged: List[CheckStorageDevice] = Nil
    val fStaged: Future[List[CheckStorageDevice]] = transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
      given Transaction = tx

      for
        // Fresh pool state, not the cached one, for the same reason as in transferStore. After a
        // completed transfer it names the destination, whose entry is Active: nothing to abort.
        poolState <- getStoragePoolState(storeId.poolId)
        sourceId = poolState.stores(storeId.poolIndex).storageDeviceId
        srcPtr <- getStorageDevicePointer(sourceId)
        srcKvos <- read(srcPtr)
        srcState = StorageDeviceState(srcKvos)
        outstanding = srcState.stores.get(storeId).collect:
          case StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringOut, Some(dstId), _, _) => dstId
        dstRead <- outstanding match
          case None => Future.successful(None)
          case Some(dstId) =>
            for
              dstPtr <- getStorageDevicePointer(dstId)
              dstKvos <- read(dstPtr)
            yield Some((dstPtr, dstKvos))
      yield
        // Built here and sent after commit, as in transferStore, so a retried attempt cannot
        // double-send. Empty when nothing was changed.
        dstRead.toList.flatMap: (dstPtr, dstKvos) =>
          // Offline rather than Active on a source being shut down: see serviceStatus. Its copy
          // is closed, in outbound/ where its transfer moved it.
          val newSrcState = srcState.setStoreEntry(storeId, srcState.serviceStatus, None)
          tx.update(srcPtr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey, srcKvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey, newSrcState.encode())))

          // Only the entry this transfer created. The failed-device drain can leave the destination
          // Rebuilding, or reassigned to another source, while the source still reads
          // TransferringOut; that entry belongs to the drain and is left alone.
          val dstState = StorageDeviceState(dstKvos)
          val ours = dstState.stores.get(storeId).exists: entry =>
            entry.status == StorageDeviceState.StoreStatus.TransferringIn &&
            entry.transferDevice.contains(sourceId)
          if ours then
            tx.update(dstPtr, None, None,
              List(KeyRevision(StorageDeviceState.StateKey, dstKvos.contents(StorageDeviceState.StateKey).revision)),
              List(Insert(StorageDeviceState.StateKey, dstState.removeStore(storeId).encode())))

          // The destination is nudged only when this call changed its entry, and never when it is
          // tombstoned: its hostId is then the zeroed FailedHostId, which no host answers to.
          CheckStorageDevice(srcState.hostId, clientId, sourceId) ::
            (if ours && !dstState.isFailed then
               List(CheckStorageDevice(dstState.hostId, clientId, outstanding.get))
             else
               Nil)
        match
          case Nil if retry.mayHaveCommitted => staged
          case nudges =>
            staged = nudges
            nudges

    fStaged.map: nudges =>
      nudges.foreach(sendBestEffortHostMessage)
      nudges.nonEmpty

  /** Requests a planned shutdown of the device: every Active store becomes Offline and the device
   *  ShuttingDown. The owning host does the rest and moves the device to Shutdown once its stores
   *  are closed. Idempotent: on a device already ShuttingDown or Shutdown nothing is written, but
   *  the nudge is still sent so that a host that missed it can catch up. Fails with `DeviceFailed`
   *  for a tombstoned device, and with `ShutdownWouldBreakPool` when taking an Operational
   *  device's stores offline would leave one of its pools unwritable (see checkPoolsStayWritable).
   */
  def shutdownStorageDevice(deviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = this.clientContext
    changeDeviceStatus(deviceId): (state, tx) =>
      state.status match
        case StorageDeviceState.DeviceStatus.Operational =>
          checkPoolsStayWritable(state)(using tx).map: _ =>
            Some(state.withActiveStoresOffline.copy(status = StorageDeviceState.DeviceStatus.ShuttingDown))
        case _ => Future.successful(None)

  /** Fails the shutdown of `device` with `ShutdownWouldBreakPool` if any pool holding a store on
   *  it would be left with fewer writable stores than its write threshold. A store is writable
   *  only if it sits on another Operational device whose state lists it as Active: Rebuilding,
   *  Offline, TransferringIn and other non-Active stores cannot take writes. A ShuttingDown,
   *  Shutdown or Failed device counts as unavailable: its stores are offline or about to be. So does
   *  a device a pool names but that is not registered, so that only the target device's own lookup
   *  can fail with NoSuchElementException. A pool named by an entry but no longer registered is
   *  skipped, as there is nothing left to keep writable.
   *
   *  Run inside the shutdown's transaction, so a collision retry re-reads everything. Each other
   *  device counted as Operational has its revision locked by the transaction: two devices of
   *  one pool shut down at once would otherwise each count the other as available, and both
   *  commit. With the locks, whichever commits second sees the first one's revision change,
   *  retries, and is refused.
   */
  private def checkPoolsStayWritable(device: StorageDeviceState)(using tx: Transaction): Future[Unit] =
    given ExecutionContext = this.clientContext
    val deviceId = device.storageDeviceId
    val poolIds = device.stores.keysIterator.map(_.poolId).toList.distinct
    for
      pools <- Future.sequence(poolIds.map: poolId =>
                 getStoragePoolState(poolId).map(Some(_)).recover:
                   case _: NoSuchElementException => None)
      others = pools.flatten.flatMap(_.stores.map(_.storageDeviceId)).distinct.filter(_ != deviceId)
      otherStates <- Future.sequence(others.map: id =>
                       getStorageDevicePointer(id).map(Some(_)).recover:
                         case _: NoSuchElementException => None
                       .flatMap:
                         case Some(ptr) => read(ptr).map(kvos => Some((id, ptr, kvos)))
                         case None => Future.successful(None))
    yield
      val operational = otherStates.flatten.flatMap: (id, ptr, kvos) =>
        val state = StorageDeviceState(kvos)
        if state.isOperational then Some(id -> (ptr, kvos, state)) else None
      .toMap
      def writable(storeId: StoreId, e: StoragePoolState.StoreEntry): Boolean =
        e.storageDeviceId != deviceId && operational.get(e.storageDeviceId).exists: (_, _, state) =>
          state.stores.get(storeId).exists(_.status == StorageDeviceState.StoreStatus.Active)
      pools.flatten.find: pool =>
        pool.stores.iterator.zipWithIndex.count((e, i) => writable(StoreId(pool.poolId, i.toByte), e)) <
          pool.ida.writeThreshold
      .foreach: pool =>
        throw StopRetrying(ShutdownWouldBreakPool(pool.poolId))
      operational.valuesIterator.foreach: (ptr, kvos, _) =>
        tx.exclusiveLockRevision(ptr, kvos.revision)

  /** Reverses `shutdownStorageDevice`: Offline stores become Active and the device Operational.
   *  Idempotent in the same way: on an Operational device nothing is written but the nudge is
   *  still sent. Fails with `DeviceFailed` for a tombstoned device.
   */
  def restartStorageDevice(deviceId: StorageDeviceId): Future[Unit] =
    changeDeviceStatus(deviceId): (state, _) =>
      state.status match
        case StorageDeviceState.DeviceStatus.Operational => Future.successful(None)
        case _ =>
          Future.successful(Some(state.withOfflineStoresActive.copy(status = StorageDeviceState.DeviceStatus.Operational)))

  private def changeDeviceStatus(deviceId: StorageDeviceId)
                                (change: (StorageDeviceState, Transaction) => Future[Option[StorageDeviceState]]): Future[Unit] =
    given ExecutionContext = this.clientContext

    // As in abortStoreTransfer: only a collision is retried, and the nudge is built inside the
    // transaction but sent after commit so a retried attempt cannot double-send.
    val fNudge: Future[CheckStorageDevice] = transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
      given Transaction = tx

      for
        devPtr <- getStorageDevicePointer(deviceId)
        kvos <- read(devPtr)
        state = StorageDeviceState(kvos)
        _ = if state.isFailed then throw StopRetrying(AspenClient.DeviceFailed(deviceId))
        changed <- change(state, tx)
      yield
        changed.foreach: newState =>
          tx.update(devPtr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey, newState.encode())))

        CheckStorageDevice(state.hostId, clientId, deviceId)

    fNudge.map(sendBestEffortHostMessage)

  def getBootstrapConfig(): Future[String] =
    given ExecutionContext = this.clientContext

    client.read(radicle).map: radicleKvos =>
      new String(radicleKvos.contents(Radicle.BootstrapConfigKey).value.bytes, StandardCharsets.UTF_8)

  /** The allocation group whose metadata pools hold new pools' metadata trees, as recorded in the Radicle.
    * Fails with `IllegalStateException` if the Radicle has no such entry.
    */
  def getDefaultMetadataGroupId(): Future[AllocationGroupId] =
    given ExecutionContext = this.clientContext

    client.read(radicle).map: radicleKvos =>
      radicleKvos.contents.get(Radicle.DefaultStoragePoolMetadataAllocatorKey) match
        case Some(vs) => AllocationGroupId(byte2uuid(vs.value.bytes))
        case None => throw new IllegalStateException("The Radicle has no default storage pool metadata group")

  /** Signs a certificate binding `id` to `publicKey` using the cluster CA stored in the radicle.
   *
   *  There is no access control: any client able to read the radicle can read the CA private
   *  key and therefore sign certificates for arbitrary UUIDs.
   */
  def createTLSCertificate(id: UUID, publicKey: PublicKey): Future[X509Certificate] =
    given ExecutionContext = this.clientContext

    def readPem(kvos: KeyValueObjectState, key: Key): Future[String] =
      val ptr = DataObjectPointer(kvos.contents(key).value.bytes)
      client.read(ptr).map: dos =>
        new String(dos.data.getByteArray, StandardCharsets.UTF_8)

    client.read(radicle).flatMap: kvos =>
      val fCert = readPem(kvos, Radicle.CACertificateKey)
      val fKey = readPem(kvos, Radicle.CAPrivateKeyKey)
      for
        certPem <- fCert
        keyPem <- fKey
      yield
        CertificateAuthority(Pem.decodeCertificate(certPem), Pem.decodePrivateKey(keyPem))
          .signCertificate(id, publicKey)

  def retryStrategy: RetryStrategy

  /** Completes once host online/offline state has been loaded into memory and the registry of hosts has
   *  been read, after which `isHostOnline` and `offlineHosts` are accurate. Hosts take part in the gossip
   *  protocol and complete at once; a client has to ask a relay host for the state first, so it completes
   *  when that report has been applied, and never if no relay answers. Callers that depend on the answer
   *  wait for this with a timeout.
   */
  def hostLivenessReady: Future[Unit] = Future.unit

  /** True unless `hostId` is known to be offline. Accurate once `hostLivenessReady` has completed. */
  def isHostOnline(hostId: HostId): Boolean = true

  /** Registered hosts currently believed to be offline; used by rebalancing to avoid moving stores onto,
   *  or counting availability from, offline hosts. Empty until `hostLivenessReady` has completed. */
  def offlineHosts(): Set[HostId] = Set()

  /** Runs `listener` for every gossip message of its types that reaches this client from now on, for the life of the
   *  client. See [[GossipListener]] for what it may rely on.
   */
  def registerGossipListener(listener: GossipListener): Unit

  /** Sends a small message to the listeners of every other client in the system, those inside hosts included.
   *
   *  Best-effort: it returns at once, the message can be lost, and the sender is never told (see [[GossipListener]]).
   *  - This client's own listeners do not normally hear it, so apply the change it announces locally as well.
   *  - To announce a change made by a transaction, send only after the transaction commits. Receivers could otherwise
   *    re-read the old state.
   *  - Every message goes to every host and every client, whether or not it listens for the type. Use gossip for rare
   *    events and keep messages small.
   *  - A short-lived process must call `NetworkPlugin.awaitPendingMessagesSent` before it exits, or the message may
   *    never leave it.
   *
   *  @param messageType a fixed random UUID per message type, chosen by the application
   *  @throws IllegalArgumentException if `data` is larger than 8 KiB
   */
  def sendGossip(messageType: UUID, data: Array[Byte]): Unit

  /** Where other clients can send this one messages; None unless it was created with a `ClientListenConfig`. It changes
   *  with every process, so publish it again at each start. See [[ClientEndpoint]].
   */
  def clientEndpoint: Option[ClientEndpoint]

  /** Runs `listener` for every message of its types that another client sends this one from now on, for the life of the
   *  client. See [[ClientMessageListener]] for what it may rely on.
   */
  def registerClientMessageListener(listener: ClientMessageListener): Unit

  /** Sends a small message directly to the client that listens at `to`. This client need not listen itself.
   *
   *  Best-effort: it returns at once, the message can be lost, and the sender is never told (see
   *  [[ClientMessageListener]]).
   *  - A message to this client's own endpoint is dropped, so it can be sent to a whole list of peers. Apply the change
   *    it announces locally as well.
   *  - To announce a change made by a transaction, send only after the transaction commits. The receiver could otherwise
   *    re-read the old state.
   *  - Combine bursts: one message can announce many changes.
   *  - A short-lived process must call `NetworkPlugin.awaitPendingMessagesSent` before it exits, or the message may
   *    never leave it.
   *
   *  @param messageType a fixed random UUID per message type, chosen by the application
   *  @throws IllegalArgumentException if `data` is larger than 8 KiB
   */
  def sendClientMessage(to: ClientEndpoint, messageType: UUID, data: Array[Byte]): Unit

  private[aspen] val radicle: KeyValueObjectPointer

  private[aspen] def receiveClientResponse(msg: ClientResponse): Unit

  private[aspen] def receiveHostResponse(msg: HostResponse): Unit

  /** Asks `hostId` whether it has completed a repair sweep of `storeId`. Never fails: a query that cannot be sent, or
   *  is not answered within `BaseAspenClient.StoreSweptTimeout`, gives false. On a client that has been shut
   *  down it may never complete, as its timers no longer run */
  private[aspen] def isStoreSwept(hostId: HostId, storeId: StoreId): Future[Boolean]

  /** Delivers a gossip message to this client's listeners, as if it had arrived from the network. The network's
    * `MessageHandler` calls it (`cmdline.NetworkBridge`); applications call it only to inject a message in a test.
    * To send one, use `sendGossip`
    */
  def receiveClientGossip(msg: ClientGossip): Unit

  /** Delivers a message from another client to this one's listeners, as if it had arrived from the network. As for
    * `receiveClientGossip`, applications call it only in tests. To send one, use `sendClientMessage`
    */
  def receiveClientMessage(msg: ClientMessage): Unit

  /** The allocations `stores` hold unfinalized, once `needed` of them have answered (`CurrentAllocationsRequest`,
   *  rebuild-process 5.3). Resends until then; fails with `CurrentAllocationsQuery.Abandoned` once `stopWhen` holds */
  private[aspen] def currentAllocations(stores: List[StoreId], needed: Int, stopWhen: () => Boolean)
    : Future[Map[StoreId, List[io.github.aspen_ddp.aspen.common.network.PendingAllocation]]]

  /** The votes `stores` hold that may still count (`HeldVote`, Frontend.heldVotes), once `needed` of them have
   *  answered, from every reply. Resends until then; fails with `CurrentAllocationsQuery.Abandoned` once `stopWhen`
   *  holds */
  private[aspen] def heldVotes(stores: List[StoreId], needed: Int, stopWhen: () => Boolean)
    : Future[List[io.github.aspen_ddp.aspen.common.network.HeldVote]]

  /** Opens a write hold on `pointer`'s object at all of its stores (repair-process 8.4): they withhold their votes of
   *  new writers of it, except the transactions in `exempt`, for at most `limit`. `opened` waits for every store
   *  until `openWait`, then for a write threshold; the drain counts a write threshold of stores other than
   *  `drainExcluding` (WriteHold). The caller must `release()` it */
  private[aspen] def openWriteHold(pointer: ObjectPointer, exempt: Set[TransactionId],
                                   limit: scala.concurrent.duration.FiniteDuration,
                                   openWait: scala.concurrent.duration.FiniteDuration,
                                   drainExcluding: Option[StoreId]): WriteHold

  /** Completes after `delay`, on the timer of `backgroundTaskManager` */
  def after(delay: scala.concurrent.duration.FiniteDuration): Future[Unit]
  private[aspen] def sendHostMessage(msg: HostMessage): Unit

  /** Sends a message that is purely a latency optimization: the receiving host reaches the
   *  same state on its own through its periodic polling, just later. A failure to send one
   *  must therefore never fail the operation that produced it.
   */
  private[aspen] def sendBestEffortHostMessage(msg: HostMessage): Unit =
    try sendHostMessage(msg)
    catch
      case t: Throwable => logger.debug(s"Failed to send best-effort host message $msg: $t")

  /** Sends a message to a DurableService, on the host that claimed it. Best-effort: the message can be lost, and the
   *  sender is not told, so the service must also poll for what its messages announce. A message to a service that is not
   *  registered, or that no host has claimed yet, is dropped.
   *
   *  The client remembers a service's host for 5 s, so that frequent messages do not each read the services tree. After
   *  a service moves, messages may therefore go to its old host for up to 5 s and be lost. When a service's host dies,
   *  messages are lost until its lease expires (up to 15 s), another host scans the services and claims it (some host
   *  scans about every 15 s), and the remembered host expires.
   *
   *  The Future completes once the message is handed to the network. It fails if the service's host cannot be looked up
   */
  def sendServiceMessage(serviceUUID: UUID, encodedContent: Array[Byte]): Future[Unit]

  /** Stages the registration of a DurableService into the caller's transaction, and yields the pointer to its state
   *  object: a KeyValueObject allocated in the bootstrap pool, holding `initialState`. Once the transaction commits, a
   *  host with a DurableServiceFactory registered for `typeUUID` claims the service and runs it. The type is not checked
   *  here: until a host has its factory, the service only waits. Keep the state small, as the bootstrap pool also holds
   *  Aspen's own metadata.
   *
   *  Commit and retry are the caller's. The registration pins the transaction: it requires the revision of the services
   *  tree node it writes, so registrations collide with each other and suit rare use only. A transaction can register
   *  or unregister at most one service, as all of them may share that node: a second one fails with
   *  MultipleDurableServices, staging nothing, and the retry helpers do not retry that.
   *
   *  **Any failure aborts the transaction**, as the allocation of the state object may be staged by then.
   *
   *  Fails with KeyAlreadyExists if `serviceUUID` is registered. A registration made
   *  concurrently fails the commit with TransactionAborted instead, and the retry then fails with KeyAlreadyExists, which
   *  a caller must not retry forever (`StopRetrying.unlessCollision`). After a TransactionOutcomeUnknown,
   *  the retry may find the caller's own registration: look for it with `getDurableServiceState`, and only then
   *  (`StopRetrying.collisionRetry`), or a registration of someone else's is taken for the caller's. The usage example is
   *  `docs/UsageGuide.md` "Durable Services".
   *
   *  Prefer a new id to one that was unregistered: until the old service's host stops it (normally at its next lease
   *  renewal, every 5 s), another host may already run the new one.
   */
  def prepareRegisterDurableService(typeUUID: UUID,
                                    serviceUUID: UUID,
                                    initialState: Map[Key, Array[Byte]])
                                   (using tx: Transaction): Future[KeyValueObjectPointer]

  /** Stages the removal of a DurableService into the caller's transaction: its registration and its state object. Objects
   *  the state refers to are the caller's to delete. Commit and retry are the caller's.
   *
   *  Yields true if the service was registered and its removal is staged, which pins the transaction. Yields false if the
   *  id is not registered, which a settled read confirms. Then nothing is staged, so **nothing pins the transaction**.
   *  This is no failure, so that a retry after a TransactionOutcomeUnknown succeeds.
   *
   *  A host running the service is not told. It stops the service at its next scan, and until then the service runs on,
   *  without its state object. A scan is at most 30 s away in a system of one host, but each host's scans are about
   *  15 s times the number of hosts apart, and up to half as much again (see DurableService).
   *
   *  The removal requires the registration as read: if the owning host renews its lease (every few seconds), or another
   *  host claims the service, before the commit, the commit fails with TransactionAborted and a retry reads the
   *  registration again. If the state object is already gone, either another removal has committed meanwhile, which yields
   *  false, or something else deleted it, and then the registration alone is removed.
   *
   *  **Any failure aborts the transaction**, as part of the removal may be staged by then. Fails with CorruptServiceEntry
   *  if the registration cannot be decoded: it is kept, as only it can tell which state object to delete. Fails with
   *  MultipleDurableServices, staging nothing, if the transaction already registers or unregisters a service. The retry
   *  helpers do not retry the latter. `StopRetrying.unlessCollision` stops on both.
   */
  def prepareUnregisterDurableService(serviceUUID: UUID)(using tx: Transaction): Future[Boolean]

  /** The state object of a registered DurableService, or None if `serviceUUID` is not registered. None is confirmed with
   *  a settled read (`settledReader`), so it reflects every registration committed before the call. Some comes from an
   *  ordinary read, and may name a service that was just unregistered. Never delete the object: unregistering does. Fails
   *  with CorruptServiceEntry if the registration cannot be decoded. */
  def getDurableServiceState(serviceUUID: UUID): Future[Option[KeyValueObjectPointer]]

  /** Create and enroll a system-level DurableTask, executed by the SystemTaskExecutorService
   *  on some host. Retries until the task object is created and enrolled. The returned Future
   *  completes at enrollment; there is no task-completion notification.
   *
   *  `taskTypeUUID` must resolve to a DurableTaskFactory in the type registry. */
  def createSystemDurableTask(taskTypeUUID: UUID,
                              initialState: Map[Key, Array[Byte]]): Future[Unit]

  /** Stage the allocation and enrollment of a system-level DurableTask into the supplied
   *  transaction. The returned future resolves once both operations are staged in `tx`;
   *  commit and retry are the caller's responsibility. A best-effort wake-up message to the
   *  SystemTaskExecutorService is sent after the transaction commits.
   *
   *  `taskTypeUUID` must resolve to a DurableTaskFactory in the type registry.
   *
   *  The enrollment is a checked insert of a new key, which is not a pin (see `Pins`). A transaction with no other
   *  pin passes `pinned = true`: the insert then also requires the system-task tree node's revision, which serializes
   *  every enrollment on that node. Transactions that carry a pin of their own (FSIF index releases, pool migration,
   *  allocation group usage updates) leave it false, so they do not contend on the node.
   *
   *  The task id is fresh by default. A caller whose own guards would not stop a retry from enrolling again passes
   *  `taskId`, chosen outside its retry closure: once the registry holds it (an attempt that committed but was
   *  reported TransactionOutcomeUnknown), nothing is staged, so the retry does not enroll a second task
   *  (paxos-transactions 10.11). That costs a registry read, so it is opt-in.
   *  A caller also passes `taskId` to record it for messages to the task (`sendSystemTaskMessage`). Choosing it inside
   *  the retry closure is safe only if the transaction's own guards stop a retry from enrolling a second task. */
  def prepareSystemDurableTask(taskTypeUUID: UUID,
                               initialState: Map[Key, Array[Byte]],
                               pinned: Boolean = false,
                               taskId: Option[UUID] = None)
                              (using tx: Transaction): Future[Unit]

  /** Sends a small message to the system task `taskId`, on whichever host it runs. The task gets it if its class mixes in
   *  [[io.github.aspen_ddp.aspen.compute.DurableTaskMessageReceiver]]. To know the id, choose it when creating the task
   *  (`prepareSystemDurableTask`).
   *
   *  Best-effort: it returns at once, the message can be lost, and the sender is never told. Messages are not kept for a
   *  task that is not running.
   *  - To announce a change made by a transaction, send only after the transaction commits. The task could otherwise
   *    re-read the old state.
   *  - It goes to the SystemTaskExecutorService, which passes it on to the task's host.
   *  - A process that exits soon after may never send it: finding the service's host takes a read.
   *
   *  @throws IllegalArgumentException if `content` is larger than 8 KiB
   */
  def sendSystemTaskMessage(taskId: UUID, content: Array[Byte]): Unit

  /** Completes, never with a failure, once the wake-up messages for all system tasks enrolled so far have been handed to
   *  the network or given up. A process about to exit awaits it, with a limit, before
   *  `NetworkPlugin.awaitPendingMessagesSent`: a message lost with the process leaves its task to wait for the
   *  SystemTaskExecutorService's next poll */
  def systemTasksAnnounced: Future[Unit]

  /** `prepareSystemDurableTask` for several tasks of one type, each with a fresh id and no pin. A transaction can enroll
   *  system tasks only once, so one that needs several enrolls them together. An empty list stages nothing */
  private[aspen] def prepareSystemDurableTasks(taskTypeUUID: UUID, initialStates: List[Map[Key, Array[Byte]]])
                                              (using tx: Transaction): Future[Unit]

  /** Inserts `e` into the system event log's incoming entries, under a fresh random key. Completes when staged in
   *  `tx`; committing is the caller's. A best-effort nudge to the event log service is sent once `tx` commits.
   *
   *  The insert requires its key not to exist, which is no pin: a transaction without a pin of its own must be
   *  marked `tx.replaySafe("event log entries may be duplicated")` (a replay may log the entry twice). To log several
   *  entries in one transaction, use `prepareSystemEventLogEntries` rather than calling this twice.
   */
  def prepareSystemEventLogEntry(e: EventLogEntry)(using tx: Transaction): Future[Unit] =
    SystemEventLog.prepareEntries(this, List(e))

  /** As `prepareSystemEventLogEntry`, for several entries in one batch update */
  def prepareSystemEventLogEntries(es: Seq[EventLogEntry])(using tx: Transaction): Future[Unit] =
    SystemEventLog.prepareEntries(this, es)

  /** Logs `e` to the system event log in a transaction of its own. There is no automatic retry: a failure is
   *  returned to the caller. The entry may be logged more than once (a replayed transaction can insert it again
   *  after the event log service moved it), so readers must tolerate duplicates.
   */
  def logSystemEvent(e: EventLogEntry): Future[Unit] =
    SystemEventLog.logSystemEvent(this, e)

  /** Directs the system event log to allocator `id`, failing when no such allocator exists. New full log objects
   *  and new loggedEvents tree nodes come from `id`; the tails are replaced by new ones from `id` at the event log
   *  service's next compaction. Objects already written stay where they are. An allocator whose object size cap is
   *  smaller than the current one's turns tail records larger than the new cap into `DroppedEvent`s at that
   *  compaction (common/eventlog/DESIGN.md section 8).
   */
  def setSystemLogAllocator(id: ObjectAllocatorId): Future[Unit] =
    SystemEventLog.setAllocator(this, id)

  /** The system event log's entries timestamped in `[from, to]` (`from` defaults to the earliest timestamp; `to`
   *  None: no upper bound), sorted by timestamp, at most `limit` of them, type ids mapped back to type UUIDs. Entries
   *  logged but not yet moved by the event log service are included. No entry logged before the read began is
   *  omitted, but an entry may appear more than once (logged twice, or read before and again after the service
   *  moved it on: from incomingEvents to a tail, or from a tail to a full object). A read racing changes that move records between full objects restarts,
   *  failing with IllegalStateException after `EventLogReader.MaxRestarts` restarts. The whole read, restarts
   *  included, fails with SystemEventLogReadTimeout once `timeout` has passed: its reads wait for undecided
   *  transactions holding locks on the log, which can take as long as a store of such a transaction is unreachable.
   *  It never returns a partial result.
   */
  def readSystemEvents(from: HLCTimestamp = EventLogReader.Earliest,
                       to: Option[HLCTimestamp] = None,
                       limit: Option[Int] = None,
                       timeout: scala.concurrent.duration.FiniteDuration = EventLogReader.DefaultReadTimeout)
      : Future[Vector[EventLogEntry]] =
    new EventLogReader(this).read(from, to, limit, timeout)

  /** Adds an observer to the system event log service: `factoryType`'s EventObserverFactory builds it from `config`.
   *  Fails with IllegalArgumentException when no EventObserverFactory is registered for `factoryType`. Adding an
   *  existing pair is a no-op. Observers are best-effort (see EventObserver).
   */
  def addSystemEventObserver(factoryType: UUID, config: Array[Byte]): Future[Unit] =
    SystemEventLog.addObserver(this, factoryType, config)

  /** Removes an observer; a pair that is not present is a no-op */
  def removeSystemEventObserver(factoryType: UUID, config: Array[Byte]): Future[Unit] =
    SystemEventLog.removeObserver(this, factoryType, config)

  def listSystemEventObservers(): Future[List[ObserverConfig]] =
    SystemEventLog.listObservers(this)

  /** `e` as an Event, by its type's registered EventFactory; None when no EventFactory is registered for it */
  def decodeSystemEvent(e: EventLogEntry): Option[Event] =
    typeRegistry.getType[RegisteredTypeFactory](e.typeUUID).collect:
      case f: EventFactory => f.createEvent(e)

  /** The host that claimed the service, always read from the services tree. None if it is unknown or unclaimed */
  private[aspen] def getServiceHost(serviceUUID: UUID): Future[Option[HostId]]

  private[aspen] def setSystemAttribute(key: String, value: String): Unit

  private[aspen] def getCachedAllocator(allocatorId: ObjectAllocatorId): Option[ObjectAllocator] = None
  private[aspen] def cacheAllocator(allocator: ObjectAllocator): Unit = ()


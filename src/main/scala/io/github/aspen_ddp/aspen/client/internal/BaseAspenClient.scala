package io.github.aspen_ddp.aspen.client.internal

import com.github.benmanes.caffeine.cache.Ticker
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.client.internal.allocation.{FsifIndexAllocationStrategy, FsifIndexPartition, PoolObjectAllocator}
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, FsifConfig}
import io.github.aspen_ddp.aspen.client.internal.network.Messenger as ClientMessenger
import io.github.aspen_ddp.aspen.client.internal.read.{ReadDriver, ReadManager, SnapshotReader}
import io.github.aspen_ddp.aspen.client.internal.transaction.{ClientTransactionDriver, DesignatedLeader, TransactionImpl, TransactionManager}
import io.github.aspen_ddp.aspen.client.registries.{NamespacedUUIDRegistry, UUIDObjectRegistry}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, PutRequirement, Root, SinglePoolNodeAllocator, TieredKeyValueList, TreeKind}
// Explicit: common.objects also defines a ReadError (an Enumeration object). Only the client
// one is a type, so the wildcards below would resolve correctly anyway, but name it outright.
import io.github.aspen_ddp.aspen.client.ReadError
import io.github.aspen_ddp.aspen.client.*
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.ida.{AppendableIDA, IDA}
import io.github.aspen_ddp.aspen.common.metadata.*
import io.github.aspen_ddp.aspen.common.metadata.management.{FailedStorageDeviceDurableTask, MigratePoolToSetDurableTask,
                                                             UpdatePoolGroupDurableTask}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy, uuid2byte}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, ServiceEntry}
import io.github.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{MessageForSystemTask, NewSystemTaskAdded, SystemTaskExecutorService, SystemTaskMessage, SystemTaskServiceState}

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.{Deadline, Duration, DurationInt, FiniteDuration, MILLISECONDS, NANOSECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal

private object Namespaces:
  val Pool = "pool"
  val Host = "host"
  val Group = "group"
  val DeviceSet = "device-set"
  val PoolGroup = "pool-group"

object BaseAspenClient:
  /** How long `isStoreSwept` waits for the host's answer before it gives false */
  val StoreSweptTimeout: FiniteDuration = 5.seconds

  /** How long `sendServiceMessage` uses the host it found for a service */
  private val ServiceHostCacheDuration: FiniteDuration = 5.seconds

  /** The transaction attachment (an AtomicBoolean) that says whether the transaction's one service is taken */
  private object DurableServiceKey

/** Shared implementation for all AspenClient implementations.
  *
  * Everything that SimpleAspenClient and TestNetwork.TClient have in common lives here.
  * The differences between a full production client and a minimal test client are confined
  * to a small set of "dials":
  *   - constructor parameters that can be built without `this` (driver factories)
  *   - the abstract members below (`resolveIda`, `runCreate`)
  *
  * @param ticker the clock by which the cached hosts of services expire
  */
abstract class BaseAspenClient(
    val executionContext: ExecutionContext,
    private[aspen] val radicle: KeyValueObjectPointer,
    override val clientId: ClientId,
    private[client] val messenger: ClientMessenger,
    override val txStatusCache: TransactionStatusCache,
    readDriverFactory: ReadDriver.Factory,
    txDriverFactory: ClientTransactionDriver.Factory,
    userTypeFactories: List[RegisteredTypeFactory],
    override val slowOps: SlowOpPolicy = SlowOpPolicy.Default,
    ticker: Ticker = Ticker.systemTicker()) extends AspenClient:

  given ec: ExecutionContext = executionContext

  var attributes: Map[String, String] = Map()

  val typeRegistry: TypeRegistry = TypeRegistry(
    io.github.aspen_ddp.aspen.common.TypeFactories.factories,
    io.github.aspen_ddp.aspen.client.TypeFactories.factories,
    io.github.aspen_ddp.aspen.server.TypeFactories.factories,
    userTypeFactories
  )

  val retryStrategy: RetryStrategy = new ExponentialBackoffRetryStrategy(this)

  lazy val backgroundTaskManager: BackgroundTaskManager = new BackgroundTaskManager(executionContext)

  private val rmgr = new ReadManager(this, readDriverFactory)

  /** Reads begun and not yet completed. Tests wait for it to fall to zero before they stop the hosts a read may be
   *  waiting on */
  private[aspen] def testingOnlyOutstandingReads: Int = rmgr.outstandingReadCount

  /** The pool of each read begun and not yet completed, None for a driver that does not say. A test that stops a host
   *  waits only for the reads of the pools that host serves: the others complete without it */
  private[aspen] def testingOnlyOutstandingReadPools: List[Option[PoolId]] =
    rmgr.inFlight.toList.map:
      case d: io.github.aspen_ddp.aspen.client.internal.read.BaseReadDriver => Some(d.objectPointer.poolId)
      case _ => None

  private val objectRegistry = new UUIDObjectRegistry(this, radicle, Radicle.ObjectRegistryKey)
  private val namespacedRegistry = new NamespacedUUIDRegistry(this, radicle, Radicle.NamespacedRegistryKey)

  private val storagePoolsTree = new MetadataTree(this, radicle, Radicle.StoragePoolsTreeKey)
  private val allocationGroupsTree = new MetadataTree(this, radicle, Radicle.AllocationGroupsTreeKey)
  private val hostsTree = new MetadataTree(this, radicle, Radicle.HostsTreeKey)
  private val storageDevicesTree = new MetadataTree(this, radicle, Radicle.StorageDevicesTreeKey)
  private val storageDeviceSetsTree = new MetadataTree(this, radicle, Radicle.StorageDeviceSetsTreeKey)
  private val storagePoolGroupsTree = new MetadataTree(this, radicle, Radicle.StoragePoolGroupsTreeKey)

  // protected so subclass allocator-cache overrides can delegate to it
  protected val allocatorManager = new ObjectAllocatorManager(this)

  // private[client] so tests can run a raw TransactionBuilder, bypassing TransactionImpl's client-side checks
  private[client] val txManager = new TransactionManager(this, txDriverFactory)

  def clientContext: ExecutionContext = executionContext

  private val slowOpSweeper = new SlowOpSweeper(slowOps, () => rmgr.inFlight, () => txManager.inFlight, slowCompletions)

  // Not started when disabled, so the client's scheduler is not created for it
  private val slowOpTask: BackgroundTaskManager.ScheduledTask =
    if slowOps.enabled then slowOpSweeper.start(backgroundTaskManager) else BackgroundTaskManager.NoTask

  // ---- Extension points (recovery dials) ----

  /** Resolves the IDA used to read the given object. Production resolves it from the pool;
    * the test client returns a fixed IDA to break the bootstrap-pool read cycle. */
  protected def resolveIda(pointer: ObjectPointer): Future[IDA]

  /** Runs a create-style transaction. Production retries with recovery; the test client runs
    * a single attempt so failures surface instead of being retried away. */
  protected def runCreate[T](onCommitFailure: Throwable => Future[Unit])(prepare: Transaction => Future[T]): Future[T]

  // ---- Reads ----
  //
  // Each read method's body takes the timeout ReadManager.read applies. The ObjectReader overrides pass Duration.Inf
  // (untimed); a ClientObjectReader (withReadTimeout, settledReader, settledReaderBy) passes its own. Each also takes
  // `settled` (ReadManager.read), which only the settled ClientObjectReaders set

  override lazy val settledReader: ObjectReader =
    new ClientObjectReader(this, ClientObjectReader.Limit.Untimed, settled = true)

  override def settledReaderBy(deadline: Deadline): ObjectReader =
    new ClientObjectReader(this, ClientObjectReader.Limit.By(deadline), settled = true)

  override def readSnapshot(reads: Seq[SnapshotRead[?]], deadline: Option[Deadline]): Future[SnapshotResult] =
    given ExecutionContext = clientContext
    val plain = deadline.fold[ObjectReader](this)(d =>
      new ClientObjectReader(this, ClientObjectReader.Limit.By(d), settled = false))
    val settled = deadline.fold(settledReader)(settledReaderBy)
    SnapshotReader.run(reads, plain, settled, deadline)

  override def withReadTimeout(timeout: Duration): ObjectReader = timeout match
    case Duration.Inf => this
    case fd: FiniteDuration if fd > Duration.Zero =>
      new ClientObjectReader(this, ClientObjectReader.Limit.Each(fd), settled = false)
    case _ => throw new IllegalArgumentException(s"A read timeout must be positive or Duration.Inf, not $timeout")

  override def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] =
    read(pointer, comment, Duration.Inf, settled = false)

  private[client] def read(pointer: DataObjectPointer, comment: String, timeout: Duration,
                           settled: Boolean): Future[DataObjectState] =
    resolveIdaWithin(pointer, timeout).flatMap { (ida, remaining) =>
      rmgr.read(pointer, ida, comment, timeout = remaining, settled = settled).map(_.asInstanceOf[DataObjectState])
    }

  override def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] =
    read(pointer, comment, Duration.Inf, settled = false)

  private[client] def read(pointer: KeyValueObjectPointer, comment: String,
                           timeout: Duration, settled: Boolean): Future[KeyValueObjectState] =
    resolveIdaWithin(pointer, timeout).flatMap { (ida, remaining) =>
      rmgr.read(pointer, ida, comment, timeout = remaining, settled = settled).map(_.asInstanceOf[KeyValueObjectState])
    }

  override def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
    readKeys(pointer, keys, comment, Duration.Inf, settled = false)

  private[client] def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String,
                               timeout: Duration, settled: Boolean): Future[KeyValueObjectState] =
    resolveIdaWithin(pointer, timeout).flatMap { (ida, remaining) =>
      rmgr.read(pointer, ida, comment, readType = KeySet(keys), timeout = remaining, settled = settled).map(_.asInstanceOf[KeyValueObjectState])
    }

  override def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                            comment: String): Future[KeyValueObjectState] =
    readKeyRange(pointer, startKey, endKey, ordering, comment, Duration.Inf, settled = false)

  private[client] def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                                   comment: String, timeout: Duration,
                                   settled: Boolean): Future[KeyValueObjectState] =
    resolveIdaWithin(pointer, timeout).flatMap { (ida, remaining) =>
      rmgr.read(pointer, ida, comment, readType = KeyRange(startKey, endKey, ordering), timeout = remaining,
        settled = settled)
        .map(_.asInstanceOf[KeyValueObjectState])
    }

  override def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
    readMetadata(pointer, comment, Duration.Inf, settled = false)

  private[client] def readMetadata(pointer: ObjectPointer, comment: String,
                                   timeout: Duration, settled: Boolean): Future[MetadataObjectState] =
    resolveIdaWithin(pointer, timeout).flatMap { (ida, remaining) =>
      rmgr.read(pointer, ida, comment, readType = MetadataOnly(), timeout = remaining, settled = settled).map(_.asInstanceOf[MetadataObjectState])
    }

  /** Resolves the IDA within `timeout`, as resolveIdaWithin, and requires range read support */
  private def resolveAppendableIda(pointer: DataObjectPointer,
                                   timeout: Duration): Future[(IDA & AppendableIDA, Duration)] =
    resolveIdaWithin(pointer, timeout).flatMap:
      case (ida: (IDA & AppendableIDA), remaining) => Future.successful((ida, remaining))
      case (ida, _) => Future.failed(new RangeReadNotSupported(pointer, ida))

  /** The pointer's IDA, and what is left of `timeout` for the object read: a timed read has one deadline for both.
    * Only the caller's wait is bounded. The pool load behind resolveIda is shared by every caller of
    * getStoragePool, untimed ones included, so it is never failed by a timeout: it carries on and fills the cache
    * once the stores answer. A resolved (cached) IDA and an untimed read take no timer
    */
  private def resolveIdaWithin(pointer: ObjectPointer, timeout: Duration): Future[(IDA, Duration)] =
    val resolving = resolveIda(pointer)
    timeout match
      case fd: FiniteDuration if !resolving.isCompleted =>
        val started = System.nanoTime()
        val p = Promise[(IDA, Duration)]()
        val timer = backgroundTaskManager.schedule(fd)(p.tryFailure(new ReadTimeout(pointer)))
        resolving.onComplete: result =>
          timer.cancel()
          val remaining = fd - FiniteDuration(System.nanoTime() - started, NANOSECONDS)
          if remaining <= Duration.Zero then
            p.tryFailure(new ReadTimeout(pointer))
          else
            p.tryComplete(result.map(ida => (ida, remaining)))
        p.future
      case _ => resolving.map(ida => (ida, timeout))

  /** Reads several ranges plus a tail with one ByteRanges request, so every piece comes from the same revision.
    * `ranges` are (offset, length) pairs in logical coordinates and `tail` gives the number of slice tail bytes
    * for the resolved IDA
    */
  private def readByteRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)], tail: (IDA & AppendableIDA) => Int,
                             comment: String, timeout: Duration,
                             settled: Boolean): Future[DataObjectRangesState] =
    // Resolved first so that an empty list still fails for an IDA without range reads
    resolveAppendableIda(pointer, timeout).flatMap { (ida, remaining) =>
      if ranges.exists((offset, length) => offset < 0 || length < 0) then
        Future.failed(new IllegalArgumentException(s"Invalid ranges: $ranges"))
      else
        val sliceRanges = ranges.map: (offset, length) =>
          val (start, end) = ida.sliceRangeFor(offset, length)
          (start, end - start)
        rmgr.read(pointer, ida, comment, readType = ByteRanges(sliceRanges, tail(ida)), timeout = remaining,
          settled = settled)
          .map(_.asInstanceOf[DataObjectRangesState])
    }

  override def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int],
                         comment: String): Future[DataObjectRangeState] =
    readRange(pointer, offset, length, comment, Duration.Inf, settled = false)

  private[client] def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int], comment: String,
                                timeout: Duration, settled: Boolean): Future[DataObjectRangeState] =
    if offset < 0 || length.exists(_ < 0) then
      Future.failed(new IllegalArgumentException(s"Invalid range: offset $offset length $length"))
    else
      resolveAppendableIda(pointer, timeout).flatMap { (ida, remaining) =>
        // An open ended range is requested directly in slice coordinates so that no end can overflow
        val readType = length match
          case Some(n) =>
            val (start, end) = ida.sliceRangeFor(offset, n)
            ByteRanges(List((start, end - start)), 0)
          case None => ByteRanges(List((ida.sliceOffsetFor(offset), Int.MaxValue)), 0)
        rmgr.read(pointer, ida, comment, readType = readType, timeout = remaining, settled = settled).map: os =>
          trimRange(os.asInstanceOf[DataObjectRangesState].ranges.head, offset, length)
      }

  /** Restored windows are row-aligned and may run past the request, so they are trimmed to the request */
  private def trimRange(state: DataObjectRangeState, offset: Int, length: Option[Int]): DataObjectRangeState =
    val bytes = state.data.getByteArray
    val from = math.min(offset - state.offset, bytes.length)
    val requestedEnd = length.fold(Long.MaxValue)(offset.toLong + _)
    val limit = math.min(requestedEnd, state.objectLength.fold(Long.MaxValue)(_.toLong))
    val end = math.min(limit - state.offset, bytes.length.toLong).toInt
    val trimmed = if end <= from then Array.emptyByteArray else bytes.slice(from, end)
    new DataObjectRangeState(state.pointer, state.revision, state.refcount, state.timestamp, state.readTimestamp,
      state.ida, offset, DataBuffer(trimmed), state.objectLength)

  /** The pieces of a multi-range read, each trimmed to its requested (offset, length) */
  private def trimmedPieces(state: DataObjectRangesState, ranges: List[(Int, Int)]): List[DataObjectRangeState] =
    ranges.zip(state.ranges).map((range, piece) => trimRange(piece, range._1, Some(range._2)))

  override def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)],
                          comment: String): Future[List[DataObjectRangeState]] =
    readRanges(pointer, ranges, comment, Duration.Inf, settled = false)

  private[client] def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)], comment: String,
                                 timeout: Duration, settled: Boolean): Future[List[DataObjectRangeState]] =
    readByteRanges(pointer, ranges, _ => 0, comment, timeout, settled).map(trimmedPieces(_, ranges))

  override def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite],
                                    comment: String): Future[RangedWriteState] =
    readRangedWriteState(pointer, writes, comment, Duration.Inf, settled = false)

  private[client] def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite], comment: String,
                                           timeout: Duration, settled: Boolean): Future[RangedWriteState] =
    // The length probe and one range per write are a single request, so they share a revision
    val ranges = writes.map(w => (w.offset, w.data.length))
    readByteRanges(pointer, ranges, _.lengthProbeBytes, comment, timeout, settled).flatMap: state =>
      state.appendPosition match
        case Some(position) =>
          Future.successful(RangedWriteFetch.combine(pointer, writes, position, trimmedPieces(state, ranges)))
        case None => Future.failed(new CorruptedObject(pointer))

  override def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
    readAppendPosition(pointer, comment, Duration.Inf, settled = false)

  private[client] def readAppendPosition(pointer: DataObjectPointer, comment: String,
                                         timeout: Duration, settled: Boolean): Future[AppendPosition] =
    readByteRanges(pointer, Nil, _.lengthProbeBytes, comment, timeout, settled).flatMap: state =>
      state.appendPosition match
        case Some(position) => Future.successful(position)
        case None => Future.failed(new CorruptedObject(pointer))

  // ---- Transactions ----

  override def newTransaction(): Transaction =
    TransactionImpl(this, txManager, DesignatedLeader.choose(messenger, _, _), None)

  override private[aspen] def newTransactionWithId(id: TransactionId): Transaction =
    TransactionImpl(this, txManager, DesignatedLeader.choose(messenger, _, _), None, Some(id))

  override def getAllocator(allocatorId: ObjectAllocatorId): Future[ObjectAllocator] =
    allocatorManager.getAllocator(allocatorId)

  // ---- Id lookups ----

  override def getStoragePoolId(poolName: String): Future[PoolId] =
    namespacedRegistry.getRegisteredObject(Namespaces.Pool, poolName).map(PoolId(_))

  override def getHostId(hostName: String): Future[HostId] =
    namespacedRegistry.getRegisteredObject(Namespaces.Host, hostName).map(HostId(_))

  override def getAllocationGroupId(groupName: String): Future[AllocationGroupId] =
    namespacedRegistry.getRegisteredObject(Namespaces.Group, groupName).map(AllocationGroupId(_))

  override def getStorageDeviceSetId(setName: String): Future[StorageDeviceSetId] =
    namespacedRegistry.getRegisteredObject(Namespaces.DeviceSet, setName).map(StorageDeviceSetId(_))

  override def getStoragePoolGroupId(groupName: String): Future[StoragePoolGroupId] =
    namespacedRegistry.getRegisteredObject(Namespaces.PoolGroup, groupName).map(StoragePoolGroupId(_))

  override def listStoragePools(): Future[List[(String, PoolId)]] =
    namespacedRegistry.getAllEntries(Namespaces.Pool).map(_.map((n, u) => n -> PoolId(u)))

  // ---- Host liveness ----

  // Registered host ids, so that "offline" can be answered for hosts the network layer has not
  // heard of at all. Loaded before hostLivenessReady completes and refreshed in the background.
  @volatile private var knownHostIds: Set[HostId] = Set.empty
  @volatile private var knownHostsStamp: Long = System.nanoTime()
  private val refreshingKnownHosts = new java.util.concurrent.atomic.AtomicBoolean(false)
  private val KnownHostsRefreshNanos = 60L * 1000 * 1000 * 1000

  private def refreshKnownHosts(): Future[Unit] =
    listHosts().map: hosts =>
      knownHostIds = hosts.map(_._2).toSet
      knownHostsStamp = System.nanoTime()

  override lazy val hostLivenessReady: Future[Unit] =
    messenger.hostLivenessReady.flatMap(_ => refreshKnownHosts())

  override def isHostOnline(hostId: HostId): Boolean = messenger.isHostOnline(hostId)

  override def offlineHosts(): Set[HostId] =
    if !hostLivenessReady.isCompleted then
      Set.empty
    else
      if System.nanoTime() - knownHostsStamp > KnownHostsRefreshNanos &&
         refreshingKnownHosts.compareAndSet(false, true) then
        refreshKnownHosts().onComplete(_ => refreshingKnownHosts.set(false))
      knownHostIds.filterNot(messenger.isHostOnline)

  override def listHosts(): Future[List[(String, HostId)]] =
    namespacedRegistry.getAllEntries(Namespaces.Host).map(_.map((n, u) => n -> HostId(u)))

  override def listAllocationGroups(): Future[List[(String, AllocationGroupId)]] =
    namespacedRegistry.getAllEntries(Namespaces.Group).map(_.map((n, u) => n -> AllocationGroupId(u)))

  override def listStorageDeviceSets(): Future[List[(String, StorageDeviceSetId)]] =
    namespacedRegistry.getAllEntries(Namespaces.DeviceSet).map(_.map((n, u) => n -> StorageDeviceSetId(u)))

  override def listStoragePoolGroups(): Future[List[(String, StoragePoolGroupId)]] =
    namespacedRegistry.getAllEntries(Namespaces.PoolGroup).map(_.map((n, u) => n -> StoragePoolGroupId(u)))

  // ---- Generic registries ----
  //
  // Straight delegation. The typed lookups above deliberately keep going to the registries
  // directly rather than routing through these: they are the curated API over the namespaces
  // Aspen owns, and a subclass override of getRegisteredId should not be able to retarget
  // every pool/host/group/device-set lookup in the system.

  override def getRegisteredObject(objectId: UUID): Future[ObjectPointer] =
    objectRegistry.getRegisteredObject(objectId)

  override def getRegisteredKeyValueObject(objectId: UUID): Future[KeyValueObjectPointer] =
    objectRegistry.getRegisteredKeyValueObject(objectId)

  override def getRegisteredDataObject(objectId: UUID): Future[DataObjectPointer] =
    objectRegistry.getRegisteredDataObject(objectId)

  override def registerObject(objectId: UUID, pointer: ObjectPointer): Future[Unit] =
    objectRegistry.registerObject(objectId, pointer)

  override def prepareRegisterObject(objectId: UUID, pointer: ObjectPointer)(using tx: Transaction): Future[Unit] =
    objectRegistry.prepareRegisterObject(objectId, pointer)

  override def getRegisteredId(namespace: String, name: String): Future[UUID] =
    namespacedRegistry.getRegisteredObject(namespace, name)

  override def registerId(namespace: String, name: String, objectId: UUID): Future[Unit] =
    namespacedRegistry.registerObject(namespace, name, objectId)

  override def prepareRegisterId(namespace: String, name: String, objectId: UUID)(using tx: Transaction): Future[Unit] =
    namespacedRegistry.prepareRegisterObject(namespace, name, objectId)

  override def prepareUnregisterId(namespace: String, name: String, objectId: UUID)
                                  (using tx: Transaction): Future[Unit] =
    namespacedRegistry.prepareUnregisterObject(namespace, name, objectId)

  override def listRegisteredIds(namespace: String): Future[List[(String, UUID)]] =
    namespacedRegistry.getAllEntries(namespace)

  // ---- Pointer lookups ----

  override def getStoragePoolPointer(poolId: PoolId): Future[KeyValueObjectPointer] =
    storagePoolsTree.get(poolId.uuid).map(_.asInstanceOf[KeyValueObjectPointer])

  override def getHostPointer(hostId: HostId): Future[KeyValueObjectPointer] =
    hostsTree.get(hostId.uuid).map(_.asInstanceOf[KeyValueObjectPointer])

  override def getStorageDevicePointer(storageDeviceId: StorageDeviceId): Future[KeyValueObjectPointer] =
    storageDevicesTree.get(storageDeviceId.uuid).map(_.asInstanceOf[KeyValueObjectPointer])

  override def getAllocationGroupPointer(allocationGroupId: AllocationGroupId): Future[DataObjectPointer] =
    allocationGroupsTree.get(allocationGroupId.uuid).map(_.asInstanceOf[DataObjectPointer])

  override def getStorageDeviceSetPointer(storageDeviceSetId: StorageDeviceSetId): Future[DataObjectPointer] =
    storageDeviceSetsTree.get(storageDeviceSetId.uuid).map(_.asInstanceOf[DataObjectPointer])

  override def getStoragePoolGroupPointer(groupId: StoragePoolGroupId): Future[DataObjectPointer] =
    storagePoolGroupsTree.get(groupId.uuid).map(_.asInstanceOf[DataObjectPointer])

  // ---- Creates (all routed through the runCreate seam) ----

  override def createAllocationGroup(groupName: String, level: Int,
                                     maxSliceSize: Option[Int],
                                     idaPolicy: IDAPolicy,
                                     ida: Option[IDA],
                                     isMetadataGroup: Boolean): Future[AllocationGroupId] =
    idaPolicy match
      case IDAPolicy.ExactMatch =>
        if ida.isEmpty then
          throw new IllegalArgumentException("An ExactMatch allocation group requires an ida")
      case IDAPolicy.AllowAll =>
        if ida.nonEmpty then
          throw new IllegalArgumentException("An AllowAll allocation group may not specify an ida")
        // Members may use any IDA, so a slice limit would not determine an object size limit
        if maxSliceSize.nonEmpty then
          throw new IllegalArgumentException("An AllowAll allocation group may not specify a maxSliceSize")

    // A limit below the IDA's minimum admits no objects at all
    for
      limit <- maxSliceSize
      i <- ida
    do
      if limit < i.minSliceSize then
        throw new IllegalArgumentException(s"maxSliceSize ($limit) must be at least ${i.minSliceSize} for $i")

    val ags = AllocationGroupState(
      AllocationGroupId(UUID.randomUUID()),
      level,
      groupName,
      Nil,
      Nil,
      maxSliceSize,
      idaPolicy,
      ida,
      isMetadataGroup
    )

    runIdempotentCreate(allocationGroupsTree, ags.groupId.uuid, Future.successful(ags.groupId)): tx =>
      given Transaction = tx
      for
        bsPool <- getStoragePool(PoolId.BootstrapPoolId)
        ptr <- bsPool.allocator.allocateDataObject(DataBuffer(ags.toBytes))
        _ <- allocationGroupsTree.preparePut(ags.groupId.uuid, ptr)
        _ <- namespacedRegistry.prepareRegisterObject(Namespaces.Group, ags.name, ags.groupId.uuid)
      yield
        ags.groupId

  override def createStorageDeviceSet(name: String, level: Int, parent: Option[StorageDeviceSetId]): Future[StorageDeviceSetId] =
    val sds = StorageDeviceSetState(
      StorageDeviceSetId(UUID.randomUUID()),
      name,
      level,
      parent,
      Nil,
      Nil,
      Nil
    )

    // When a parent is supplied, add the new set to the parent's memberSets as part of
    // the same transaction so the parent/child link is established atomically.
    def addToParent(parentId: StorageDeviceSetId)(using tx: Transaction): Future[Unit] =
      for
        parentPtr <- getStorageDeviceSetPointer(parentId)
        parentDos <- read(parentPtr)
      yield
        val parentState = StorageDeviceSetState(parentDos)
        if sds.level >= parentState.level then
          throw AspenClient.InvalidDeviceSetLevel(sds.level, parentState.level)
        val updated = parentState.copy(memberSets = sds.setId :: parentState.memberSets)
        tx.overwrite(parentPtr, parentDos.revision, DataBuffer(updated.toBytes))

    runIdempotentCreate(storageDeviceSetsTree, sds.setId.uuid, Future.successful(sds.setId)): tx =>
      given Transaction = tx
      for
        bsPool <- getStoragePool(PoolId.BootstrapPoolId)
        ptr <- bsPool.allocator.allocateDataObject(DataBuffer(sds.toBytes))
        _ <- storageDeviceSetsTree.preparePut(sds.setId.uuid, ptr)
        _ <- namespacedRegistry.prepareRegisterObject(Namespaces.DeviceSet, sds.name, sds.setId.uuid)
        _ <- parent match
               case None => Future.unit
               case Some(parentId) => addToParent(parentId)
      yield
        sds.setId

  override def createStoragePoolGroup(name: String,
                                      purpose: String,
                                      ida: IDA,
                                      maxSliceSize: Option[Int],
                                      backendConfig: BackendConfig,
                                      storageDeviceSet: StorageDeviceSetId,
                                      maximumStoreSize: Long,
                                      isMetadataPool: Boolean,
                                      metadataGroup: Option[AllocationGroupId],
                                      allocationBitmaps: Option[Int],
                                      allocationGroups: List[AllocationGroupId]): Future[StoragePoolGroupId] =
    if name.isBlank then
      Future.failed(IllegalArgumentException("A pool group's name must not be blank"))
    else if purpose.isBlank then
      Future.failed(blankPurpose(name))
    else
      checkPoolSettings(ida, maxSliceSize, backendConfig, isMetadataPool, metadataGroup, allocationBitmaps).flatMap:
        resolvedMetadataGroup =>
          createPoolGroupObject(StoragePoolGroupState(
            StoragePoolGroupId(UUID.randomUUID()),
            name,
            purpose,
            ida,
            maxSliceSize,
            backendConfig,
            maximumStoreSize,
            isMetadataPool,
            resolvedMetadataGroup,
            allocationBitmaps.getOrElse(FsifIndexPartition.DefaultBitmaps),
            storageDeviceSet,
            allocationGroups.distinct,
            pools = Nil,
            nextSequence = 1,
            updateTask = None))

  /** Checks the settings of a new pool group on behalf of all its pools, and gives the metadata group their metadata
    * trees go in: `metadataGroup` or the default one, or `None` for metadata pools, whose trees live in the
    * bootstrap pool. Writes nothing. Fails with `NotAMetadataGroup`, or with `IllegalArgumentException` for any other
    * setting that is not allowed, before it reads anything.
    */
  private def checkPoolSettings(ida: IDA,
                                maxSliceSize: Option[Int],
                                backendConfig: BackendConfig,
                                isMetadataPool: Boolean,
                                metadataGroup: Option[AllocationGroupId],
                                allocationBitmaps: Option[Int]): Future[Option[AllocationGroupId]] =
    def tooSmall(what: String, limit: Option[Int]): Option[String] =
      limit.filter(_ < ida.minSliceSize).map: l =>
        s"$what ($l) must be at least ${ida.minSliceSize} for $ida"

    val isFsif = backendConfig.isInstanceOf[FsifConfig]

    val refusal =
      tooSmall("maxSliceSize", maxSliceSize)
        .orElse(tooSmall("backend maxSliceSize", backendConfig.maxSliceSize))
        .orElse(Option.when(isMetadataPool && isFsif)("FSIF is not supported for metadata pools"))
        .orElse(Option.when(isMetadataPool && metadataGroup.nonEmpty)(
          "metadataGroup does not apply to metadata pools: their metadata trees live in the bootstrap pool"))
        .orElse(allocationBitmaps.flatMap: count =>
          if !isFsif then
            Some(s"allocationBitmaps applies only to FSIF pools, not to ${backendConfig.backendName}")
          else
            Option.when(count < 1 || count > FsifIndexPartition.MaxBitmaps)(
              s"allocationBitmaps must be in [1, ${FsifIndexPartition.MaxBitmaps}]: $count"))

    refusal match
      case Some(reason) => Future.failed(IllegalArgumentException(reason))
      case None if isMetadataPool => Future.successful(None)
      case None =>
        for
          groupId <- metadataGroup.fold(getDefaultMetadataGroupId())(Future.successful)
          group <- getAllocationGroupState(groupId)
        yield
          if !group.isMetadataGroup then
            throw AspenClient.NotAMetadataGroup(groupId)
          Some(groupId)

  private def blankPurpose(name: String): IllegalArgumentException =
    IllegalArgumentException(s"Pool group $name: the purpose must not be blank")

  /** Creates `group` and adds it to its device set and allocation groups, in one transaction */
  private def createPoolGroupObject(group: StoragePoolGroupState): Future[StoragePoolGroupId] =
    val groupId = group.groupId
    runIdempotentCreate(storagePoolGroupsTree, groupId.uuid, Future.successful(groupId)): tx =>
      given Transaction = tx
      for
        // Read and checked first, so an attempt that is refused has staged nothing
        setPtr <- getStorageDeviceSetPointer(group.storageDeviceSet)
        setDos <- read(setPtr)
        allocationGroups <- Future.sequence(group.allocationGroups.map: id =>
          getAllocationGroupPointer(id).flatMap(ptr => read(ptr).map(dos => (ptr, dos, AllocationGroupState(dos)))))
        _ = allocationGroups.foreach((_, _, target) => AllocationGroupState.checkPoolGroup(group, target))

        bsPool <- getStoragePool(PoolId.BootstrapPoolId)
        ptr <- bsPool.allocator.allocateDataObject(DataBuffer(group.toBytes))
        _ <- storagePoolGroupsTree.preparePut(groupId.uuid, ptr)
        _ <- namespacedRegistry.prepareRegisterObject(Namespaces.PoolGroup, group.name, groupId.uuid)
      yield
        val set = StorageDeviceSetState(setDos)
        tx.overwrite(setPtr, setDos.revision, DataBuffer(set.copy(poolGroups = groupId :: set.poolGroups).toBytes))
        allocationGroups.foreach: (ptr, dos, target) =>
          tx.overwrite(ptr, dos.revision, DataBuffer(target.copy(poolGroups = groupId :: target.poolGroups).toBytes))
        groupId

  override def setStoragePoolGroupPurpose(groupId: StoragePoolGroupId, purpose: String): Future[Unit] =
    if purpose.isBlank then
      Future.failed(blankPurpose(groupId.uuid.toString))
    else
      transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
        for
          ptr <- getStoragePoolGroupPointer(groupId)
          dos <- read(ptr)
        yield
          val group = StoragePoolGroupState(dos)
          // Also how a retry finds that an attempt reported Unknown had committed: the empty transaction succeeds
          if group.purpose != purpose then
            tx.overwrite(ptr, dos.revision, DataBuffer(group.copy(purpose = purpose).toBytes))

  override def assignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId): Future[Unit] =
    changePoolGroup(groupId): group =>
      getAllocationGroupPointer(allocationGroupId).flatMap: ptr =>
        if group.allocationGroups.contains(allocationGroupId) then
          Future.successful(None)
        else
          read(ptr).map: dos =>
            val target = AllocationGroupState(dos)
            AllocationGroupState.checkPoolGroup(group, target)
            summon[Transaction].overwrite(ptr, dos.revision,
              DataBuffer(target.copy(poolGroups = groupId :: target.poolGroups).toBytes))
            Some(group.copy(allocationGroups = group.allocationGroups :+ allocationGroupId))

  override def unassignPoolGroup(groupId: StoragePoolGroupId, allocationGroupId: AllocationGroupId): Future[Unit] =
    changePoolGroup(groupId): group =>
      getAllocationGroupPointer(allocationGroupId).flatMap: ptr =>
        if !group.allocationGroups.contains(allocationGroupId) then
          Future.successful(None)
        else
          read(ptr).map: dos =>
            val target = AllocationGroupState(dos)
            summon[Transaction].overwrite(ptr, dos.revision,
              DataBuffer(target.copy(poolGroups = target.poolGroups.filter(_ != groupId)).toBytes))
            Some(group.copy(allocationGroups = group.allocationGroups.filter(_ != allocationGroupId)))

  override def movePoolGroupToSet(groupId: StoragePoolGroupId, targetSetId: StorageDeviceSetId): Future[Unit] =
    changePoolGroup(groupId): group =>
      if group.storageDeviceSet == targetSetId then
        Future.successful(None)
      else
        for
          targetPtr <- getStorageDeviceSetPointer(targetSetId)
          targetDos <- read(targetPtr)
          previousPtr <- getStorageDeviceSetPointer(group.storageDeviceSet)
          previousDos <- read(previousPtr)
        yield
          val tx = summon[Transaction]
          val target = StorageDeviceSetState(targetDos)
          val previous = StorageDeviceSetState(previousDos)
          tx.overwrite(targetPtr, targetDos.revision,
            DataBuffer(target.copy(poolGroups = groupId :: target.poolGroups).toBytes))
          tx.overwrite(previousPtr, previousDos.revision,
            DataBuffer(previous.copy(poolGroups = previous.poolGroups.filter(_ != groupId)).toBytes))
          Some(group.copy(storageDeviceSet = targetSetId))

  /** Changes what a pool group is assigned to, in one transaction that also enrolls the task that brings its pools into
    * line, unless one is running or there are no pools.
    *
    * @param change given the pool group, stages the change of the other objects involved and results in the changed pool
    *               group. If the pool group already is as wanted, it stages nothing and results in `None`
    */
  private def changePoolGroup(groupId: StoragePoolGroupId)
                             (change: Transaction ?=> StoragePoolGroupState => Future[Option[StoragePoolGroupState]])
  : Future[Unit] =
    transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
      given Transaction = tx

      /** False if there was nothing to do */
      def stage(ptr: DataObjectPointer, reader: ObjectReader): Future[Boolean] =
        for
          dos <- reader.read(ptr)
          group = StoragePoolGroupState(dos)
          changed <- change(group)
          _ <- changed match
            case None => Future.unit
            case Some(updated) =>
              // A running task sees this change: its finish requires the revision this overwrites
              val enroll = Option.when(group.updateTask.isEmpty && group.pools.nonEmpty)(UUID.randomUUID())
              tx.overwrite(ptr, dos.revision,
                DataBuffer(updated.copy(updateTask = group.updateTask.orElse(enroll)).toBytes))
              enroll match
                case Some(taskId) => UpdatePoolGroupDurableTask.prepareSystemTask(this, groupId, taskId)
                case None => Future.unit
        yield changed.isDefined

      for
        ptr <- getStoragePoolGroupPointer(groupId)
        staged <- stage(ptr, this)
        // Nothing is staged, so no transaction checks what was read, and an ordinary read can miss a committed change.
        // Also how a retry finds that an attempt reported Unknown had committed: the empty transaction succeeds
        _ <- if staged then Future.unit else stage(ptr, settledReader)
      yield ()

  override def createHost(name: String,
                          address: String,
                          dataPort: Int,
                          httpPort: Int,
                          storeTransferPort: Int,
                          hostId: HostId): Future[HostId] =
    // The id is fixed outside runCreate, as createStorageDevice does for its device id, so a
    // retried attempt reuses it rather than leaking a fresh UUID per attempt.
    val state = HostState(hostId, name, address, dataPort, httpPort, storeTransferPort, Set())

    // No TaskExecutorRootKey is written. Host inserts it on first start under a
    // DoesNotExist requirement, so seeding it here would only duplicate that.
    runIdempotentCreate(hostsTree, hostId.uuid, Future.successful(hostId)): tx =>
      given Transaction = tx
      for
        bsPool <- getStoragePool(PoolId.BootstrapPoolId)
        ptr    <- bsPool.allocator.allocateKeyValueObject(
                    Map(HostState.StateKey -> Value(state.encode())))
        _      <- hostsTree.preparePut(hostId.uuid, ptr)
        _      <- namespacedRegistry.prepareRegisterObject(Namespaces.Host, name, hostId.uuid)
      yield
        hostId

  override def createStorageDevice(hostId: HostId,
                                   deviceSetId: StorageDeviceSetId): Future[StorageDeviceId] =
    // The device id is generated once, outside runCreate, so a retried attempt reuses the
    // same id rather than leaking a fresh UUID per attempt. (The allocated object itself is
    // not reused -- each attempt mints a new ObjectId.) createStorageDeviceSet does the same
    // with setId.
    val deviceId = StorageDeviceId(UUID.randomUUID())
    val state = StorageDeviceState(deviceId, hostId, 0L, 0L, Map(), deviceSetId)

    runIdempotentCreate(storageDevicesTree, deviceId.uuid, Future.successful(deviceId)): tx =>
      given Transaction = tx
      for
        bsPool   <- getStoragePool(PoolId.BootstrapPoolId)
        devPtr   <- bsPool.allocator.allocateKeyValueObject(
                      Map(StorageDeviceState.StateKey -> Value(state.encode())))
        _        <- storageDevicesTree.preparePut(deviceId.uuid, devPtr)

        hostPtr  <- getHostPointer(hostId)
        hostKvos <- read(hostPtr)
        setPtr   <- getStorageDeviceSetPointer(deviceSetId)
        setDos   <- read(setPtr)
      yield
        // Updates are already staged by the time this runs: allocateKeyValueObject issued
        // the new object's update and setRefcount, and preparePut staged its tree insert.
        // Throwing below therefore rejects a partially staged transaction, which is safe
        // because the throw fails this future before the yield completes and transact
        // aborts the transaction on failure, discarding everything staged.
        val setState = StorageDeviceSetState(setDos)

        if setState.level != 0 then
          throw new StorageDeviceSetState.NotLevelZero(deviceSetId)

        val hostState = HostState(hostKvos)
        tx.update(hostPtr, None, None,
          List(KeyRevision(HostState.StateKey,
                           hostKvos.contents(HostState.StateKey).revision)),
          List(Insert(HostState.StateKey,
                      hostState.addStorageDevice(deviceId).encode())))

        // Dedup-guarded so a retried attempt cannot list the device twice. The host side is
        // naturally safe because HostState.storageDevices is a Set.
        tx.overwrite(setPtr, setDos.revision,
          DataBuffer(setState.copy(
            memberDevices = deviceId :: setState.memberDevices.filter(_ != deviceId)).toBytes))

        deviceId

  /** Runs a create whose id is chosen outside the retry. After an attempt that committed but was reported
    * TransactionOutcomeUnknown, a tree already mapping `id` holds that attempt's own object (paxos-transactions 10.11):
    * nothing is staged, so the empty transaction succeeds, and `created` is the result. Otherwise the retry would fail
    * with KeyAlreadyExists, which reads as a name or id someone else took. A first attempt that finds the id taken
    * still fails that way */
  private def runIdempotentCreate[T](tree: MetadataTree, id: UUID, created: => Future[T])(
      prepare: Transaction => Future[T]): Future[T] =
    given ExecutionContext = clientContext
    val retry = StopRetrying.collisionRetry()
    runCreate(retry.onFailure): tx =>
      if retry.mayHaveCommitted then
        tree.tree.get(Key(id)).flatMap:
          case Some(_) => created
          case None => prepare(tx)
      else
        prepare(tx)

  override def createStoragePool(groupId: StoragePoolGroupId): Future[PoolId] =
    if groupId == StoragePoolGroupId.BootstrapPoolGroupId then
      Future.failed(AspenClient.BootstrapPoolGroupIsFull())
    else
      val poolId = PoolId(UUID.randomUUID())

      def onFailure(err: Throwable): Future[Unit] = err match
        case _: PoolGroupChanged => Future.unit
        case _ => StopRetrying.unlessCollision(err)

      runCreate(onFailure): tx =>
        given Transaction = tx
        for
          groupPtr <- getStoragePoolGroupPointer(groupId)
          groupDos <- read(groupPtr)
          group = StoragePoolGroupState(groupDos)
          nudges <-
            // An earlier attempt committed but was reported Unknown (paxos-transactions 10.11). Staging nothing, the
            // empty transaction succeeds
            if group.pools.contains(poolId) then
              // The pool exists, so nothing here may fail the call: a caller who tried again would create a second one.
              // Without the nudges the hosts find its stores at their next check
              createdPoolNudges(poolId).recover: err =>
                logger.warn(s"Pool ${poolId.uuid} was created, but its stores' hosts could not be told of it: $err")
                Nil
            else
              // A group read that is out of date can fail the attempt before its commit would, for one because another
              // creation has taken the name
              stageNextPool(poolId, groupPtr, groupDos.revision, group).recoverWith: err =>
                settledReader.read(groupPtr).flatMap: now =>
                  Future.failed(if now.revision == groupDos.revision then err else PoolGroupChanged(err))
        yield nudges
      .map: nudges =>
        nudges.foreach(sendBestEffortHostMessage)
        poolId

  /** An attempt to create a pool failed, with `cause`, after reading a state of its pool group that has since changed */
  private final class PoolGroupChanged(cause: Throwable) extends Exception("The pool group changed", cause)

  /** Selects the devices of a new pool's `width` stores from the set. Fails with `AllocationError` if it has none, and
    * with `DeviceFailed` or `DeviceNotOperational` if there is no choice but such a device
    */
  private def selectPoolStores(storageDeviceSet: StorageDeviceSetId,
                               width: Int): Future[Array[StoragePoolState.StoreEntry]] =
    for
      set <- getStorageDeviceSetState(storageDeviceSet)
      firstIds <- set.selectDevicesForPool(width, this)
      firstDevices <- Future.sequence(firstIds.map(sid => getStorageDeviceState(sid)))
      // A device that is shutting down or shut down is never a legal member. Re-select once with
      // those devices soft-excluded; if selection still has to name one, there is no alternative.
      skipped = firstIds.zip(firstDevices).collect { case (sid, dev) if !dev.isOperational => sid }.toSet
      deviceIds <-
        if skipped.isEmpty then Future.successful(firstIds)
        else set.selectDevicesForPool(width, this, exclude = skipped)
      devices <-
        if skipped.isEmpty then Future.successful(firstDevices)
        else Future.sequence(deviceIds.map(sid => getStorageDeviceState(sid)))
      // A tombstoned device's zeroed storageDeviceId would otherwise flow into
      // StoragePoolState.StoreEntry on the next line and blow up collectDevices' tree lookup
      // before any downstream guard can run. Report the real id, not the zeroed one.
      _ = deviceIds.zip(devices).find((_, dev) => dev.isFailed).foreach((sid, _) => throw AspenClient.DeviceFailed(sid))
      _ = deviceIds.zip(devices).find((_, dev) => !dev.isOperational)
        .foreach((sid, _) => throw AspenClient.DeviceNotOperational(sid))
    yield
      devices.map(dev => StoragePoolState.StoreEntry(dev.hostId, dev.storageDeviceId)).toArray

  /** Stages the creation of the next pool of `group`, whose state was read at `revision`: the transaction commits only
    * if the pool group is unchanged. The result is as for `stagePool`
    */
  private def stageNextPool(poolId: PoolId, groupPtr: DataObjectPointer, revision: ObjectRevision,
                            group: StoragePoolGroupState)(using tx: Transaction): Future[List[CheckStorageDevice]] =
    for
      stores <- selectPoolStores(group.storageDeviceSet, group.ida.width)
      pool = StoragePoolState(
        poolId,
        s"${group.name}-${group.nextSequence}",
        group.ida,
        group.maxSliceSize,
        stores,
        group.backendConfig,
        group.storageDeviceSet,
        maximumStoreSize = group.maximumStoreSize,
        allocationGroups = group.allocationGroups.map(_.uuid),
        isMetadataPool = group.isMetadataPool,
        poolGroup = group.groupId)
      nudges <- stagePool(pool, group.metadataGroup, group.allocationBitmaps)
      _ <- AllocationGroupState.stageNewMember(this, pool)
    yield
      val updated = group.copy(pools = group.pools :+ poolId, nextSequence = group.nextSequence + 1)
      tx.overwrite(groupPtr, revision, DataBuffer(updated.toBytes))
      nudges

  /** The nudges of a pool its pool group already lists: one for each device holding one of its stores. The settled
    * reads find the pool even where no store has applied its creation yet, though one has applied the pool group's part
    * of it
    */
  private def createdPoolNudges(poolId: PoolId): Future[List[CheckStorageDevice]] =
    val pools = TieredKeyValueList(this,
      KVObjectRootManager(this, Radicle.StoragePoolsTreeKey, radicle, readWith = Some(settledReader)))
    for
      vs <- pools.get(Key(poolId.uuid))
      kvos <- settledReader.read(KeyValueObjectPointer(vs.get.value.bytes))
      nudges <- Future.sequence(StoragePoolState(kvos).stores.map(_.storageDeviceId).distinct.toList.map: deviceId =>
        getStorageDeviceState(deviceId).map(st => CheckStorageDevice(st.hostId, clientId, deviceId)))
    yield nudges

  /** Stages the creation of the pool `config` describes: its object and metadata trees, its registration, its stores'
    * device entries and its device set's `assignedPools`. The result is the nudges to send once the transaction commits.
    *
    * @param metadataGroup the metadata group whose pools hold the new pool's metadata trees, or `None` to keep them in
    *                      the bootstrap pool
    * @param allocationBitmaps see `createStoragePoolGroup`. Used for FSIF pools only
    */
  private def stagePool(config: StoragePoolState,
                        metadataGroup: Option[AllocationGroupId],
                        allocationBitmaps: Int)(using tx: Transaction): Future[List[CheckStorageDevice]] =
    // Metadata pools' trees live in the bootstrap pool, every other pool's in a metadata group
    require(config.isMetadataPool == metadataGroup.isEmpty,
      s"Pool ${config.name}: isMetadataPool=${config.isMetadataPool} but metadataGroup=$metadataGroup")

    // The allocator for the trees' root nodes and the NodeAllocator their later nodes come from
    def treeAllocators(): Future[(ObjectAllocator, NodeAllocator)] = metadataGroup match
      case None =>
        getStoragePool(radicle.poolId).map: radiclePool =>
          (radiclePool.allocator, SinglePoolNodeAllocator.forPool(this, radiclePool))
      case Some(groupId) =>
        val allocatorId = GroupObjectAllocatorId(groupId)
        getAllocator(allocatorId).map: groupAllocator =>
          val maxNodeSize = NodeAllocator.fittingNodeSize(SinglePoolNodeAllocator.DefaultMaxNodeSize,
            NodeAllocator.nodeSizeLimit(groupAllocator, TreeKind.KeyValueObjects))
          (groupAllocator, new NodeAllocator(this, List((allocatorId, maxNodeSize))))

    def createPoolObj(alloc: ObjectAllocator): Future[KeyValueObjectPointer] =
      for
        (treeAlloc, nodeAllocator) <- treeAllocators()
        errTreeRoot <- treeAlloc.allocateKeyValueObject(Map())
        allocTreeRoot <- treeAlloc.allocateKeyValueObject(Map())
        unackedRoot <- treeAlloc.allocateKeyValueObject(Map())

        poolConfig = config.encode()
        errorTree = Root(0, ByteArrayKeyOrdering, Some(errTreeRoot), nodeAllocator).encode()
        allocTree = Root(0, ByteArrayKeyOrdering, Some(allocTreeRoot), nodeAllocator).encode()
        unackedTree = Root(0, ByteArrayKeyOrdering, Some(unackedRoot), nodeAllocator).encode()

        // An FSIF pool selects FsifIndexAllocationStrategy and gets its zeroed index bitmaps from the same
        // metadata allocator as the trees
        strategyEntries <- config.backendConfig match
          case FsifConfig(_, segmentCount) =>
            FsifIndexAllocationStrategy.prepareBitmaps(segmentCount, allocationBitmaps, treeAlloc)
          case _ => Future.successful(Map[Key, Value]())

        poolPtr <- alloc.allocateKeyValueObject(Map(
          StoragePoolState.ConfigKey -> Value(poolConfig),
          StoragePoolState.ErrorTreeKey -> Value(errorTree),
          StoragePoolState.AllocationTreeKey -> Value(allocTree),
          StoragePoolState.UnackedCommitsTreeKey -> Value(unackedTree)
        ) ++ strategyEntries)
      yield
        poolPtr

    case class DeviceUpdate(storageDeviceId: StorageDeviceId,
                            pointer: KeyValueObjectPointer,
                            kvos: KeyValueObjectState,
                            stores: List[StoreId],
                            state: StorageDeviceState)

    def collectDevices(stores: Array[StoragePoolState.StoreEntry]): List[Future[DeviceUpdate]] =
      val devMap = stores.zipWithIndex.foldLeft(Map[StorageDeviceId, List[StoreId]]()): (m, tpl) =>
        val (entry, poolIndex) = tpl
        val storeId = StoreId(config.poolId, poolIndex.toByte)
        val l = m.get(entry.storageDeviceId) match
          case None => storeId :: Nil
          case Some(lst) => storeId :: lst
        m + (entry.storageDeviceId -> l)

      devMap.map { (storageDeviceId, stores) =>
        for
          devPtr <- client.getStorageDevicePointer(storageDeviceId)
          devKvos <- client.read(devPtr)
        yield
          DeviceUpdate(storageDeviceId, devPtr, devKvos, stores, StorageDeviceState(devKvos))
      }.toList

    def stageDeviceUpdate(du: DeviceUpdate): CheckStorageDevice =
      // collectDevices re-reads device state on every retry attempt, so this catches a device
      // tombstoned after selectPoolStores' pre-flight check. The partially staged
      // transaction (allocated objects, staged puts) is discarded by transact's abort on
      // failure, as at createStorageDevice (lines 298-302). No test covers this guard because
      // deterministically staging the tombstone-during-retry race is not worth contorting the
      // suite for.
      if du.state.isFailed then
        throw AspenClient.DeviceFailed(du.storageDeviceId)

      if !du.state.isOperational then
        throw AspenClient.DeviceNotOperational(du.storageDeviceId)

      val updates = du.stores.map { storeId =>
        storeId -> StorageDeviceState.StoreEntry(
          StorageDeviceState.StoreStatus.Initializing,
          None
        )
      }.toMap

      val newState = du.state.copy(stores = du.state.stores ++ updates)

      val reqs = List(KeyRevision(StorageDeviceState.StateKey, du.kvos.contents(StorageDeviceState.StateKey).revision))
      val ops = List(Insert(StorageDeviceState.StateKey, newState.encode()))

      tx.update(du.pointer, None, None, reqs, ops)

      // Built here, sent by the caller once the transaction has committed. Registering
      // this on tx.result instead would send it from a task the returned future does not
      // wait on: tx.commit() hands back the same promise as tx.result, so a caller that
      // exits the moment this future completes could lose the message.
      CheckStorageDevice(
        du.state.hostId,
        clientId,
        du.storageDeviceId
      )

    for
      bsPool <- getStoragePool(PoolId.BootstrapPoolId)
      poolPtr <- createPoolObj(bsPool.allocator)
      _ <- storagePoolsTree.preparePut(config.poolId.uuid, poolPtr)
      _ <- namespacedRegistry.prepareRegisterObject(Namespaces.Pool, config.name, config.poolId.uuid)
      devUpdates <- Future.sequence(collectDevices(config.stores))
      setPtr <- getStorageDeviceSetPointer(config.storageDeviceSet)
      setDos <- read(setPtr)
    yield
      val nudges = devUpdates.map(stageDeviceUpdate)

      // Record the pool in the device set's assignedPools (reverse of the pool's
      // storageDeviceSet reference). Idempotent so transaction retries are safe.
      val setState = StorageDeviceSetState(setDos)
      if !setState.assignedPools.contains(config.poolId) then
        val updatedSet = setState.copy(assignedPools = config.poolId :: setState.assignedPools)
        tx.overwrite(setPtr, setDos.revision, DataBuffer(updatedSet.toBytes))

      // Each retry attempt builds its own list and only the successful attempt's value
      // is sent, so a retried transaction cannot double-send.
      nudges

  // ---- Misc plumbing ----

  /** Terminal: its timers stop, a timer not yet due never fires (BackgroundTaskManager.shutdown), and its retry loops
   *  start no further attempt (RetryStrategy.shutdown), and its allocation tree batchers no further batch
   *  (isShutDown), so no work of a shut-down client reaches its executor */
  override def shutdown(): Unit =
    shutDown = true
    slowOpTask.cancel()
    retryStrategy.shutdown()
    backgroundTaskManager.shutdown(Duration(50, MILLISECONDS))

  private val allocationQueries = new java.util.concurrent.ConcurrentHashMap[UUID, CurrentAllocationsQuery]()

  @volatile private var shutDown = false

  override private[aspen] def isShutDown: Boolean = shutDown

  override private[aspen] def currentAllocations(stores: List[StoreId], needed: Int, stopWhen: () => Boolean)
    : Future[Map[StoreId, List[PendingAllocation]]] =
    given ExecutionContext = clientContext
    pendingTransactions(stores, needed, stopWhen).map(_.view.mapValues(_.allocations).toMap)

  override private[aspen] def heldVotes(stores: List[StoreId], needed: Int, stopWhen: () => Boolean)
    : Future[List[HeldVote]] =
    given ExecutionContext = clientContext
    pendingTransactions(stores, needed, stopWhen).map(_.valuesIterator.flatMap(_.heldVotes).toList)

  private def pendingTransactions(stores: List[StoreId], needed: Int, stopWhen: () => Boolean)
    : Future[Map[StoreId, CurrentAllocationsReply]] =
    val q = new CurrentAllocationsQuery(clientId, messenger.sendClientRequest, backgroundTaskManager, stores, needed,
      stopWhen, id => allocationQueries.remove(id))
    allocationQueries.put(q.queryUUID, q)
    // A query that completed before it was registered must not stay registered
    if q.result.isCompleted then allocationQueries.remove(q.queryUUID)
    q.result

  private val sweptQueries = new ConcurrentHashMap[UUID, Promise[Boolean]]()

  /** Tests only */
  private[aspen] def testingOnlyPendingSweptQueries: Int = sweptQueries.size

  override private[aspen] def isStoreSwept(hostId: HostId, storeId: StoreId): Future[Boolean] =
    val queryId = UUID.randomUUID()
    val answer = Promise[Boolean]()
    sweptQueries.put(queryId, answer)
    val timer = backgroundTaskManager.schedule(BaseAspenClient.StoreSweptTimeout)(answer.trySuccess(false))
    answer.future.onComplete { _ =>
      sweptQueries.remove(queryId)
      timer.cancel()
    }(using ExecutionContext.parasitic)
    try messenger.sendHostMessage(StoreSweptQuery(hostId, clientId, queryId, storeId))
    catch
      case NonFatal(e) =>
        logger.debug(s"Failed to ask host $hostId whether store $storeId is swept: $e")
        answer.trySuccess(false)
    answer.future

  override private[aspen] def receiveHostResponse(msg: HostResponse): Unit = msg match
    case m: StoreSweptReply => Option(sweptQueries.get(m.queryId)).foreach(_.trySuccess(m.swept))

  private val writeHolds = new java.util.concurrent.ConcurrentHashMap[UUID, WriteHoldSession]()

  override private[aspen] def openWriteHold(pointer: ObjectPointer, exempt: Set[TransactionId],
                                            limit: FiniteDuration, openWait: FiniteDuration,
                                            drainExcluding: Option[StoreId]): WriteHold =
    val session = new WriteHoldSession(clientId, messenger.sendClientRequest, backgroundTaskManager, pointer.id,
      exempt, limit, openWait, drainExcluding, id => writeHolds.remove(id))
    writeHolds.put(session.holdId, session)
    // The pool's IDA says which stores there are and how many answers are needed
    given ExecutionContext = clientContext
    resolveIda(pointer).onComplete:
      case scala.util.Success(ida) =>
        session.start(List.tabulate(ida.width)(i => StoreId(pointer.poolId, i.toByte)), ida.writeThreshold)
      case scala.util.Failure(err) => session.fail(err)
    session

  override def after(delay: FiniteDuration): Future[Unit] =
    val p = scala.concurrent.Promise[Unit]()
    backgroundTaskManager.schedule(delay)(p.trySuccess(()))
    p.future

  def receiveClientResponse(msg: ClientResponse): Unit = msg match
    case m: ReadResponse => rmgr.receive(m)
    case m: CurrentAllocationsReply => Option(allocationQueries.get(m.queryUUID)).foreach(_.receive(m))
    case m: WriteHoldOpened => Option(writeHolds.get(m.holdId)).foreach(_.receive(m))
    case m: WritesDrained => Option(writeHolds.get(m.holdId)).foreach(_.receive(m))
    case m: TransactionCompletionResponse => rmgr.receive(m)
    case m: TransactionResolved => txManager.receive(m)
    case m: TransactionFinalized => txManager.receive(m)
    case m: TransactionVote => txManager.receive(m)

  private val gossipDispatcher = new GossipDispatcher(executionContext)

  override def registerGossipListener(listener: GossipListener): Unit = gossipDispatcher.register(listener)

  override def sendGossip(messageType: UUID, data: Array[Byte]): Unit =
    if data.length > ClientGossip.MaxDataSize then
      throw new IllegalArgumentException(
        s"Gossip data is limited to ${ClientGossip.MaxDataSize} bytes, not ${data.length}")
    // Copied: the network may hold the message after this returns, and the caller may reuse its array
    val msg = ClientGossip(UUID.randomUUID(), messageType, data.clone())
    // Before the send: a relay's echo can arrive at once
    gossipDispatcher.recordSent(msg.messageId)
    messenger.sendClientGossip(msg)

  def receiveClientGossip(msg: ClientGossip): Unit = gossipDispatcher.receive(msg)

  private val clientMessageDispatcher = new ClientMessageDispatcher(executionContext)

  override def clientEndpoint: Option[ClientEndpoint] = messenger.clientEndpoint

  override def registerClientMessageListener(listener: ClientMessageListener): Unit =
    clientMessageDispatcher.register(listener)

  override def sendClientMessage(to: ClientEndpoint, messageType: UUID, data: Array[Byte]): Unit =
    if data.length > ClientMessage.MaxDataSize then
      throw new IllegalArgumentException(
        s"Client message data is limited to ${ClientMessage.MaxDataSize} bytes, not ${data.length}")
    if to.clientId != clientId then
      messenger.sendClientMessage(to, ClientMessage(to.clientId, messageType, data.clone()))

  override def receiveClientMessage(msg: ClientMessage): Unit = clientMessageDispatcher.receive(msg)

  private[aspen] def sendHostMessage(msg: HostMessage): Unit =
    messenger.sendHostMessage(msg)

  private lazy val servicesTkvl =
    TieredKeyValueList(this, KVObjectRootManager(this, Radicle.ServicesTreeKey, radicle))

  override def getServiceHost(serviceUUID: UUID): Future[Option[HostId]] =
    servicesTkvl.get(Key(serviceUUID)).map:
      case None => None
      case Some(vs) =>
        val entry = ServiceEntry.decode(vs.value.bytes)
        if entry.isClaimed then Some(HostId(entry.hostId)) else None

  /** The lookups of services' hosts, for sendServiceMessage. Messages sent during a lookup share it. One that fails or
    * finds no host is removed as it completes. Not an AsyncCache: that removes them later, on another thread */
  private val serviceHosts: Cache[UUID, Future[Option[HostId]]] =
    Scaffeine().expireAfterWrite(BaseAspenClient.ServiceHostCacheDuration).ticker(ticker)
      .build[UUID, Future[Option[HostId]]]()

  override def sendServiceMessage(serviceUUID: UUID, encodedContent: Array[Byte]): Future[Unit] =
    given ExecutionContext = clientContext
    // The lookup starts in a task of its own, as the cache holds a lock while it runs this function
    val lookup = serviceHosts.get(serviceUUID, id => Future.unit.flatMap(_ => getServiceHost(id)))
    lookup.transform: result =>
      if result.toOption.flatten.isEmpty then
        serviceHosts.asMap().remove(serviceUUID, lookup)
      result
    .map:
      case Some(hostId) =>
        sendHostMessage(ServiceMessage(hostId, clientId, serviceUUID, encodedContent))
      case None => ()

  /** The services tree read with settled reads, to confirm that a service is not registered (as Registry.get does) */
  private lazy val settledServicesTkvl =
    TieredKeyValueList(this, KVObjectRootManager(this, Radicle.ServicesTreeKey, radicle, readWith = Some(settledReader)))

  /** The service's entry, or CorruptServiceEntry if it cannot be decoded, and its revision */
  private def decodeServiceEntry(serviceUUID: UUID, vs: KeyValueObjectState.ValueState): (ServiceEntry, ObjectRevision) =
    try
      (ServiceEntry.decode(vs.value.bytes), vs.revision)
    catch
      case NonFatal(e) => throw AspenClient.CorruptServiceEntry(serviceUUID, e)

  /** As `findDurableService`, with a settled read alone */
  private def findDurableServiceSettled(serviceUUID: UUID): Future[Option[(ServiceEntry, ObjectRevision)]] =
    given ExecutionContext = clientContext
    settledServicesTkvl.get(Key(serviceUUID)).map(_.map(decodeServiceEntry(serviceUUID, _)))

  /** The service's entry and its revision. Only None is confirmed with a settled read */
  private def findDurableService(serviceUUID: UUID): Future[Option[(ServiceEntry, ObjectRevision)]] =
    given ExecutionContext = clientContext
    servicesTkvl.get(Key(serviceUUID)).flatMap:
      case None => findDurableServiceSettled(serviceUUID)
      case Some(vs) => Future.successful(Some(decodeServiceEntry(serviceUUID, vs)))

  override def getDurableServiceState(serviceUUID: UUID): Future[Option[KeyValueObjectPointer]] =
    given ExecutionContext = clientContext
    findDurableService(serviceUUID).map(_.map((entry, _) => entry.statePointer))

  /** Runs `stage`, which registers or unregisters a service in `tx` and yields its result and whether it staged
    * anything. Refuses it with MultipleDurableServices if another call has staged a service in `tx`, or may yet. Any
    * failure aborts `tx`: part of the change may be staged, such as the allocation of a state object that nothing would
    * point to
    */
  private def stageDurableService[T](serviceUUID: UUID)(stage: => Future[(T, Boolean)])
                                    (using tx: Transaction): Future[T] =
    given ExecutionContext = clientContext
    val taken = tx.attachment(BaseAspenClient.DurableServiceKey)(new AtomicBoolean(false))
    val staging =
      if taken.compareAndSet(false, true) then
        Future.delegate(stage).transform: outcome =>
          // After a failure `tx` is aborted, and its commit is to fail with that failure, not with a refusal
          if !outcome.toOption.exists((_, staged) => staged) then
            taken.set(false)
          outcome.map((result, _) => result)
      else
        Future.failed(MultipleDurableServices(serviceUUID))
    staging.recoverWith: err =>
      try tx.abort(err)
      catch
        case _: AbortAfterCommit => () // Committed too early by the caller. `err` says more
      Future.failed(err)

  override def prepareRegisterDurableService(typeUUID: UUID,
                                             serviceUUID: UUID,
                                             initialState: Map[Key, Array[Byte]])
                                            (using tx: Transaction): Future[KeyValueObjectPointer] =
    given ExecutionContext = clientContext
    stageDurableService(serviceUUID):
      for
        pool <- getStoragePool(Radicle.poolId)
        statePtr <- new PoolObjectAllocator(this, pool).allocateKeyValueObject(initialState.map((k, v) => k -> Value(v)))
        entry = ServiceEntry(typeUUID, ServiceEntry.UnclaimedHostId, HLCTimestamp.Zero, statePtr)
        // The services tree node's revision pins the transaction: a replay after the service is unregistered would
        // otherwise register it again, pointing at its freed state object
        _ <- servicesTkvl.prepareSetPinned(Key(serviceUUID), Value(entry.encode()), PutRequirement.MustNotExist)
      yield (statePtr, true)

  override def prepareUnregisterDurableService(serviceUUID: UUID)(using tx: Transaction): Future[Boolean] =
    given ExecutionContext = clientContext
    val key = Key(serviceUUID)

    def removeRegistered(): Future[Boolean] =
      findDurableService(serviceUUID).flatMap:
        case None => Future.successful(false)
        case Some((entry, revision)) => remove(entry, revision)

    def remove(entry: ServiceEntry, revision: ObjectRevision): Future[Boolean] =
      read(entry.statePointer).map(Some(_)).recover:
        case e: InvalidObject if e.provesDeletion => None
      .flatMap:
        case Some(state) => removeEntry(revision, Some((entry.statePointer, state.refcount)))
        case None =>
          // Normally another unregistration has committed since the entry was read
          findDurableServiceSettled(serviceUUID).flatMap:
            case None => Future.successful(false)
            case Some((current, currentRevision)) =>
              // The same state object is gone for good, also if the lease was renewed meanwhile
              if current.statePointer.id == entry.statePointer.id then
                removeEntry(currentRevision, None)
              else
                remove(current, currentRevision) // Registered again

    /** Pinned by the entry's revision. `state` is the state object to delete with the entry, as read */
    def removeEntry(revision: ObjectRevision, state: Option[(KeyValueObjectPointer, ObjectRefcount)]): Future[Boolean] =
      // Through the tree, which starts over if the node it would join with is removed meanwhile
      servicesTkvl.deleteIfPresent(key, None, List(KeyRevision(key, revision))).flatMap: deleted =>
        if deleted then
          state.foreach((pointer, refcount) => tx.setRefcount(pointer, refcount, refcount.decrement()))
          Future.successful(true)
        else
          // Nothing is staged. The entry is gone, or was found by a settled read and the delete's ordinary read
          // missed it
          removeRegistered()

    stageDurableService(serviceUUID)(removeRegistered().map(removed => (removed, removed)))

  override def createSystemDurableTask(taskTypeUUID: UUID,
                                       initialState: Map[Key, Array[Byte]]): Future[Unit] =
    given ExecutionContext = clientContext
    // One id for every attempt: a retry after an attempt that committed but was reported Unknown finds it enrolled
    val taskId = UUID.randomUUID()
    transactUntilSuccessful: tx =>
      given Transaction = tx
      // Nothing else in this transaction pins it
      prepareSystemDurableTask(taskTypeUUID, initialState, pinned = true, Some(taskId))

  /** Signals that the pool's set pointer already equals the target. Thrown from inside the
   *  transaction so nothing is staged: Aspen has no empty transactions. Recovered to unit. */
  private class SameSetNoOp extends Throwable("pool is already assigned to the target set")

  override private[aspen] def migratePoolToSet(poolId: PoolId,
                                               targetSetId: StorageDeviceSetId,
                                               requiredGroup: Option[StoragePoolGroupState.Required]): Future[Unit] =
    given ExecutionContext = clientContext

    // SameSetNoOp stops the loop like any other non-collision error and is recovered below.
    val migrated = transactUntilSuccessfulWithRecovery(StopRetrying.unlessCollision): tx =>
      given Transaction = tx

      for
        _ <- StoragePoolGroupState.Required.check(this, requiredGroup)
        poolPtr <- getStoragePoolPointer(poolId)
        poolKvos <- read(poolPtr, "migrate pool to set")
        vs = poolKvos.contents(StoragePoolState.ConfigKey)
        poolState = StoragePoolState(vs.value.bytes)
        // `previousSet` is the pool's original set on a first call and the now-abandoned
        // target on a retarget. One write path covers both.
        previousSetId = poolState.storageDeviceSet
        _ <-
          if previousSetId == targetSetId then
            throw new SameSetNoOp
          else
            for
              targetPtr <- getStorageDeviceSetPointer(targetSetId)
              targetDos <- read(targetPtr, "migrate pool to set")
              previousPtr <- getStorageDeviceSetPointer(previousSetId)
              previousDos <- read(previousPtr, "migrate pool to set")
              _ <-
                val poolStoreIds =
                  poolState.stores.indices.map(i => StoreId(poolId, i.toByte)).toSet

                // Pool config: flip the pointer and record the migration. The pointer flips at
                // the start so a store lost mid-migration is rebuilt into the target set
                // directly (selectDeviceForRebuild uses the pool's set) rather than into the
                // old set and then migrated again.
                // A retarget reuses the running task, which holds only the pool id and re-reads its target every
                // pass. So a task is enrolled only on a first call.
                val runningTask = poolState.migration
                  .filter(_.status == StoragePoolState.MigrationStatus.InProgress).map(_.taskId)
                val taskId = runningTask.getOrElse(UUID.randomUUID())
                val updatedPool = poolState.copy(
                  storageDeviceSet = targetSetId,
                  migration = Some(StoragePoolState.Migration(
                    targetSetId, StoragePoolState.MigrationStatus.InProgress, taskId)))
                val poolReqs = List(KeyRevision(StoragePoolState.ConfigKey, vs.revision))
                val poolOps = List(Insert(StoragePoolState.ConfigKey, updatedPool.encode()))
                tx.update(poolPtr, None, None, poolReqs, poolOps)
                requiredGroup.foreach(_.lock())

                // Target set: gains the pool (dedup-guarded); defensively strip any pending
                // transfers for it.
                val target = StorageDeviceSetState(targetDos)
                val newTarget = target.copy(
                  assignedPools = poolId :: target.assignedPools.filter(_ != poolId),
                  pendingTransfers = target.pendingTransfers.filterNot:
                    (sid, _, _) => poolStoreIds.contains(sid))
                tx.overwrite(targetPtr, targetDos.revision, DataBuffer(newTarget.toBytes))

                // Previous set: loses the pool (self-healing if absent) and its pending
                // transfers, which can never become safe once the pool leaves planning state.
                val previous = StorageDeviceSetState(previousDos)
                val newPrevious = previous.copy(
                  assignedPools = previous.assignedPools.filter(_ != poolId),
                  pendingTransfers = previous.pendingTransfers.filterNot:
                    (sid, _, _) => poolStoreIds.contains(sid))
                tx.overwrite(previousPtr, previousDos.revision, DataBuffer(newPrevious.toBytes))

                if runningTask.isDefined then
                  Future.unit
                else
                  MigratePoolToSetDurableTask.prepareSystemTask(this, poolId, taskId)
            yield ()
      yield ()

    migrated.recover:
      case _: SameSetNoOp => ()

  // Deliberately no pool-health guard (shutdownStorageDevice has one): this is for a physically failed drive whose data
  // is already unrecoverable, so refusing would only delay the rebuild of what was lost (AspenClient.failStorageDevice)
  override def failStorageDevice(deviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = clientContext

    // One task id for every attempt. A retry after an attempt that committed but was reported Unknown finds its own
    // task enrolled, or the device already tombstoned by it, and succeeds rather than enrolling a second task or
    // failing with DeviceAlreadyFailed (paxos-transactions 10.11)
    val taskId = UUID.randomUUID()
    val retry = StopRetrying.collisionRetry()
    transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
      given Transaction = tx

      for
        devPtr <- getStorageDevicePointer(deviceId)
        devKvos <- read(devPtr, "fail storage device")
        state = StorageDeviceState(devKvos)
        enrolled <- if retry.mayHaveCommitted then systemTaskEnrolled(taskId) else Future.successful(false)
        _ <-
          if enrolled then
            Future.unit
          else if state.isFailed then
            throw AspenClient.DeviceAlreadyFailed(deviceId)
          else
            // Only the device id is recorded. The task re-reads everything else -- including the
            // device's set -- inside its own transactions, so nothing here can go stale between
            // enrollment and the first pass.
            // The device state is only read, so the enrollment must pin the transaction
            FailedStorageDeviceDurableTask.prepareSystemTask(this, deviceId, pinned = true, Some(taskId))
      yield ()

  /** Whether the system-task registry holds `taskId` */
  private def systemTaskEnrolled(taskId: UUID): Future[Boolean] =
    given ExecutionContext = clientContext
    systemTaskServiceStatePointer().flatMap(statePtr => SystemTaskServiceState.contains(this, statePtr, taskId))

  private def systemTaskServiceStatePointer(): Future[KeyValueObjectPointer] =
    given ExecutionContext = clientContext
    servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID)).map:
      case Some(vs) => ServiceEntry.decode(vs.value.bytes).statePointer
      case None => throw StopRetrying(
        new IllegalStateException("SystemTaskExecutorService is not registered"))

  override def prepareSystemDurableTask(taskTypeUUID: UUID,
                                        initialState: Map[Key, Array[Byte]],
                                        pinned: Boolean,
                                        fixedTaskId: Option[UUID])
                                       (using tx: Transaction): Future[Unit] =
    given ExecutionContext = clientContext

    if typeRegistry.getType[DurableTaskFactory](taskTypeUUID).isEmpty then
      noSuchTaskType(taskTypeUUID)
    else
      val taskId = fixedTaskId.getOrElse(UUID.randomUUID())

      def enroll(statePtr: KeyValueObjectPointer): Future[Unit] =
        for
          taskStatePtr <- allocateSystemTask(taskTypeUUID, initialState)
          _ <- SystemTaskServiceState.enrollInTx(this, statePtr, taskId, taskStatePtr, pinned)
        yield ()

      // Sent whether this attempt enrolled the task or found it enrolled by one reported Unknown, whose own
      // tx.result failed: the wake-up is best effort and idempotent
      announceSystemTask(taskId)

      for
        statePtr <- systemTaskServiceStatePointer()
        enrolled <-
          if fixedTaskId.isDefined then SystemTaskServiceState.contains(this, statePtr, taskId)
          else Future.successful(false)
        _ <- if enrolled then Future.unit else enroll(statePtr)
      yield ()

  override private[aspen] def prepareSystemDurableTasks(taskTypeUUID: UUID, initialStates: List[Map[Key, Array[Byte]]])
                                                       (using tx: Transaction): Future[Unit] =
    given ExecutionContext = clientContext
    if initialStates.isEmpty then
      Future.unit
    else if typeRegistry.getType[DurableTaskFactory](taskTypeUUID).isEmpty then
      noSuchTaskType(taskTypeUUID)
    else
      for
        statePtr <- systemTaskServiceStatePointer()
        tasks <- Future.sequence(initialStates.map: state =>
          allocateSystemTask(taskTypeUUID, state).map(UUID.randomUUID() -> _))
        _ <- SystemTaskServiceState.enrollAllInTx(this, statePtr, tasks)
      yield
        tasks.foreach((taskId, _) => announceSystemTask(taskId))

  private def noSuchTaskType(taskTypeUUID: UUID): Future[Nothing] =
    Future.failed(StopRetrying(
      new IllegalArgumentException(s"prepareSystemDurableTask: no DurableTaskFactory registered for $taskTypeUUID")))

  /** Allocates the state object of a new system task */
  private def allocateSystemTask(taskTypeUUID: UUID, initialState: Map[Key, Array[Byte]])
                                (using tx: Transaction): Future[KeyValueObjectPointer] =
    val taskContent: Map[Key, Value] =
      (initialState + (SimpleTaskExecutor.TaskTypeKey -> uuid2byte(taskTypeUUID))).map((k, v) => k -> Value(v))
    getStoragePool(Radicle.poolId).flatMap: pool =>
      new PoolObjectAllocator(this, pool).allocateKeyValueObject(taskContent)

  /** Wakes the system task service for `taskId` once the transaction commits */
  private def announceSystemTask(taskId: UUID)(using tx: Transaction): Unit =
    given ExecutionContext = clientContext
    // Tracked from now on, not from the commit: whoever awaits the commit may ask for systemTasksAnnounced at once
    val announced = tx.result
      .flatMap: _ =>
        sendServiceMessage(SystemTaskExecutorService.ServiceUUID, SystemTaskMessage.encode(NewSystemTaskAdded(taskId)))
      .recover(_ => ()) // Best effort. An aborted transaction has nothing to announce
    announcements.add(announced)
    announced.onComplete(_ => announcements.remove(announced))

  override def sendSystemTaskMessage(taskId: UUID, content: Array[Byte]): Unit =
    if content.length > MessageForSystemTask.MaxContentSize then
      throw new IllegalArgumentException(
        s"A system task message is limited to ${MessageForSystemTask.MaxContentSize} bytes, not ${content.length}")
    given ExecutionContext = clientContext
    // Encoding copies the content, so the caller may reuse its array
    val encoded = SystemTaskMessage.encode(MessageForSystemTask(taskId, content))
    Future.unit.flatMap(_ => sendServiceMessage(SystemTaskExecutorService.ServiceUUID, encoded)).failed.foreach: err =>
      logger.debug(s"Failed to send a message to system task $taskId: $err")

  /** The system task wake-ups whose transaction or sending is still under way */
  private val announcements = ConcurrentHashMap.newKeySet[Future[Unit]]()

  override def systemTasksAnnounced: Future[Unit] =
    given ExecutionContext = clientContext
    Future.sequence(announcements.asScala.toList).map(_ => ())

  def getSystemAttribute(key: String): Option[String] = attributes.get(key)
  def setSystemAttribute(key: String, value: String): Unit = attributes += key -> value

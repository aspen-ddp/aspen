package org.aspen_ddp.aspen.amoebafs.impl.simple

import com.github.benmanes.caffeine.cache.Ticker

import java.util.UUID
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, Root, SinglePoolNodeAllocator}
import org.aspen_ddp.aspen.client.{AspenClient, ExponentialBackoffRetryStrategy, KeyValueObjectState, ObjectAllocator,
  ObjectAllocatorId, Transaction}
import org.aspen_ddp.aspen.common.ida.IDA
import org.aspen_ddp.aspen.common.objects.{IntegerKeyOrdering, Key, KeyValueObjectPointer, KeyValueOperation, Value}
import org.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import org.aspen_ddp.aspen.compute.TaskExecutor
import org.aspen_ddp.aspen.compute.impl.SimpleTaskExecutor
import org.aspen_ddp.aspen.amoebafs.{Directory, DirectoryInode, DirectoryKey, DirectoryPointer,
  DirectorySettingsCache, EffectiveSettings, FileImplementation, FileMode, FileSystem, FileType, Setting,
  SettingsGossip}

import scala.concurrent.duration.{Duration, MINUTES}
import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions

object SimpleFileSystem {

  private val FileSystemUUIDKey    = Key(1)
  private[simple] val TaskExecutorRootKey  = Key(2)
  private val InodeTableRootKey    = Key(3)

  /** Segment size of new files whose data allocator allows it (see segmentSizeFor) */
  val PreferredSegmentSize: Int = 4 * 1024 * 1024

  /** Each look reads every task object of the filesystem, as many as it has had deletions running at once. Space that a
    * dead server was freeing can wait
    */
  private val TakeOverPeriod: Duration = Duration(10, MINUTES)

  /** Create a new filesystem and register it under `fsName`.
   *
   *  Returns the new filesystem's UUID and the pointer to its root object. The name is
   *  registered in the namespaced registry under [[FileSystem.RegistryNamespace]] and the id
   *  is registered in the object registry against the root object, so that
   *  `load(client, fsName)` finds it again on a later run -- and on a later process.
   *
   *  Fails with KeyAlreadyExists if `fsName` is already taken. Note that this is the bare
   *  exception, not a StopRetrying wrapper: the registration is staged into the transaction
   *  rather than issued through a retry strategy.
   */
  def create(client: AspenClient,
             allocator: ObjectAllocator,
             fsName: String): Future[(UUID, KeyValueObjectPointer)] = {

    given ExecutionContext = client.clientContext

    val fileSystemUUID: UUID = UUID.randomUUID()

    // 0755 root:root, as on a local filesystem. The NFS server's default export does not squash root, so client
    // root administers the top level
    val rootDirMode = FileMode.S_IFDIR | FileMode.S_IRWXU | FileMode.S_IRGRP | FileMode.S_IXGRP |
                      FileMode.S_IROTH | FileMode.S_IXOTH

    // A single attempt rather than a retry loop. Each attempt allocates four fresh objects, so
    // retrying would strand the previous attempt's rather than reuse them, and the failure this
    // is most likely to see -- a name already taken -- is not one a retry could fix.
    //
    // The four allocations and both registrations commit together, so there is no window in
    // which a name resolves to nothing or a filesystem exists that nothing can name.
    client.transact { t =>
      given tx: Transaction = t

      for
        // Claim the name first. Registry.prepareRegister aborts and throws when it finds the
        // key already present, so a taken name costs nothing beyond the containing node's read.
        _ <- client.prepareRegisterId(FileSystem.RegistryNamespace, fsName, fileSystemUUID)
        taskRoot <- allocator.allocateKeyValueObject(Map())
        taskPool <- client.getStoragePool(taskRoot.poolId)
        nodeAllocator = SinglePoolNodeAllocator.forPool(client, taskPool, FileSystem.NamespaceNodeSize)
        rootRoot = new Root(0, DirectoryKey.ordering, None, nodeAllocator)
        rootDirInode = DirectoryInode.init(SimpleImplementations.Directory.typeUUID, rootDirMode, 0, 0, None, Some(1),
          rootRoot)
        rootDirectory <- allocator.allocateDataObject(rootDirInode.toArray)
        rootDirectoryPointer = new DirectoryPointer(1, rootDirectory)
        inodeTableContentRoot <- allocator.allocateKeyValueObject(Map(Key(1) -> Value(rootDirectoryPointer.toArray)))
        inodeTableRoot = new Root(0, IntegerKeyOrdering, Some(inodeTableContentRoot), nodeAllocator)
        content = Map( FileSystemUUIDKey -> Value(uuid2byte(fileSystemUUID)),
          TaskExecutorRootKey -> Value(taskRoot.toArray),
          InodeTableRootKey -> Value(inodeTableRoot.encode()))
        fsRootPointer <- allocator.allocateKeyValueObject(content)
        _ <- client.prepareRegisterObject(fileSystemUUID, fsRootPointer)
      yield
        (fileSystemUUID, fsRootPointer)
    }
  }

  /** Create a filesystem named `fsName` and load it. */
  def bootstrap(client: AspenClient,
                allocator: ObjectAllocator,
                fsName: String): Future[FileSystem] = {

    given ExecutionContext = client.clientContext

    for
      (_, fsRootPointer) <- create(client, allocator, fsName)
      fs <- load(client, fsRootPointer)
    yield
      fs
  }

  /** Load the filesystem registered under `fsName`.
   *
   *  Fails with NoSuchElementException if no filesystem of that name is registered.
   */
  def load(client: AspenClient,
           fsName: String): Future[SimpleFileSystem] = {

    given ExecutionContext = client.clientContext

    for
      fileSystemUUID <- client.getRegisteredId(FileSystem.RegistryNamespace, fsName)
      fsRoot <- client.getRegisteredKeyValueObject(fileSystemUUID)
      fs <- load(client, fsRoot)
    yield
      fs
  }

  /** @param takeOverPeriod how often to look for content deletions that another server left behind when it died. One is
    *                       taken over once two looks have found it
    */
  def load(client: AspenClient,
           fsRoot: KeyValueObjectPointer,
           takeOverPeriod: Duration = TakeOverPeriod): Future[SimpleFileSystem] = {
    given ExecutionContext = client.clientContext

    for
      kvos <- client.read(fsRoot)
      rootPool <- client.getStoragePool(kvos.pointer.poolId)
      defaultAllocator = new PoolObjectAllocator(client, rootPool)
      executorRoot = KeyValueObjectPointer(kvos.contents(TaskExecutorRootKey).value.bytes)
      executor <- SimpleTaskExecutor(client, defaultAllocator, executorRoot)
    yield
      executor.takeOverTasksEvery(takeOverPeriod)
      new SimpleFileSystem(client, kvos, rootPool.ida, defaultAllocator, executor)
  }
}

/** @param writeBufferSize writes queued on a file's handle beyond this many bytes make its writer wait for them
  *                        (SimpleFileHandle)
  * @param settingsTicker the clock by which cached directory settings expire
  */
class SimpleFileSystem(aclient: AspenClient,
                       fsRoot: KeyValueObjectState,
                       val ida: IDA,
                       defaultAllocator: ObjectAllocator,
                       executor: TaskExecutor,
                       private[simple] val writeBufferSize: Int = 1024 * 1024,
                       contentCacheBytes: Long = ContentCache.defaultMaxBytes,
                       settingsTicker: Ticker = Ticker.systemTicker()) extends FileSystem {

  import SimpleFileSystem._

  override val uuid: UUID =  byte2uuid(fsRoot.contents(FileSystemUUIDKey).value.bytes)

  override def shutdown(): Unit = ()

  private[simple] val contentCache: ContentCache = new ContentCache(contentCacheBytes)

  override private[amoebafs] val settingsCache: DirectorySettingsCache =
    new DirectorySettingsCache(settingsTicker)(using aclient.clientContext)

  aclient.registerGossipListener(new SettingsGossip.Listener(uuid, settingsCache))

  /** 4 MiB, or the allocator's maxObjectSize when that is smaller, so a full segment always fits in one object of the
    * pool it is allocated from
    */
  override private[amoebafs] def segmentSizeFor(id: ObjectAllocatorId): Future[Int] =
    given ExecutionContext = executionContext
    allocator(id).map(alloc => NodeAllocator.fittingNodeSize(PreferredSegmentSize, alloc.maxObjectSize))

  override private[amoebafs] def newInodeImplementation(directory: Directory,
                                                        fileType: FileType.Value): Future[FileImplementation[?, ?, ?]] =
    given ExecutionContext = executionContext

    // The default needs no registration
    def chosenBy(setting: EffectiveSettings => Setting[UUID]): Future[FileImplementation[?, ?, ?]] =
      effectiveSettings(directory.pointer).map(setting).flatMap:
        case Setting(_, None) => Future.successful(SimpleImplementations.of(fileType))
        case Setting(typeUUID, Some(_)) => Future.fromTry(implementation(typeUUID, fileType))

    fileType match
      case FileType.File => chosenBy(_.fileImplementation)
      case FileType.Directory => chosenBy(_.directoryImplementation)
      case _ => Future.successful(SimpleImplementations.of(fileType))

  override private[amoebafs] val retryStrategy: org.aspen_ddp.aspen.client.RetryStrategy = new ExponentialBackoffRetryStrategy(client)

  override private[amoebafs] def taskExecutor = executor

  override private[amoebafs] def defaultAllocatorId: ObjectAllocatorId = defaultAllocator.allocatorId

  override private[amoebafs] def client = aclient

  override private[amoebafs] val executionContext: scala.concurrent.ExecutionContext = client.clientContext

  /** One table for the filesystem's life, so its allocation cursor and its trees' TierCaches persist across calls */
  override private[amoebafs] lazy val inodeTable: org.aspen_ddp.aspen.amoebafs.InodeTable = new SimpleInodeTable(this,
    new KVObjectRootManager(client, InodeTableRootKey, fsRoot.pointer),
    new KVObjectRootManager(client, InodeTableRootKey, fsRoot.pointer, readWith = Some(client.settledReader)))
}

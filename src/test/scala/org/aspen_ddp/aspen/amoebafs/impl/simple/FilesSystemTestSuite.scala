package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import org.aspen_ddp.aspen.client.RegisteredTypeFactory
import org.aspen_ddp.aspen.amoebafs.impl.StaticTypeRegistry
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.ida.IDA
import org.aspen_ddp.aspen.common.metadata.StorageDeviceSetId
import org.aspen_ddp.aspen.common.network.{TxAcceptResponse, TxFinalized, TxMessage, TxResolved}
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.common.pool.PoolId
import org.aspen_ddp.aspen.common.store.StoreId
import org.aspen_ddp.aspen.server.store.backend.{MapBackend, RocksDBConfig}
import org.aspen_ddp.aspen.amoebafs.{BaseFile, ContentChange, Directory, FileInode, FilePointer, FileSystem, Inode, InodePointer}

import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Deadline, DurationInt}
import scala.language.implicitConversions

object FilesSystemTestSuite:
  /** Every content write waits for `gate`; a failed gate fails the write. */
  class GatedFile(pointer: FilePointer, revision: ObjectRevision, inode: FileInode, fs: FileSystem,
                  dataIDA: IDA, val gate: Promise[Unit]) extends SimpleFile(pointer, revision, inode, fs, dataIDA):
    override def write(offset: Long, buffers: List[DataBuffer], change: ContentChange): Future[(Long, List[DataBuffer])] =
      gate.future.flatMap(_ => super.write(offset, buffers, change))(using fs.executionContext)

class FilesSystemTestSuite  extends IntegrationTestSuite {
  import FilesSystemTestSuite.GatedFile

  var fs: FileSystem = scala.compiletime.uninitialized

  /** Servers see their own changes because their client knows what it committed */
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  override def userTypeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  // Each test gets a fresh TestNetwork from IntegrationTestSuite.withFixture, so a fixed name
  // cannot collide across tests. The parameter is here for tests that want more than one.
  def bootstrap(fsName: String = "test-fs"): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      allocator = new PoolObjectAllocator(client, rootPool)
      fs <- SimpleFileSystem.bootstrap(client, allocator, fsName)
    yield
      fs

  /** A new filesystem whose inode reads fail with `fault(iptr)` when it is defined. Becomes `fs`. */
  def faultyInodeReads(fault: InodePointer => Option[Throwable]): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot)
      kvos <- client.read(fsRoot)
    yield
      val faulty = new SimpleFileSystem(client, kvos, base.taskExecutor):
        override def readInode(iptr: InodePointer, settled: Boolean): Future[(Inode, InodePointer, ObjectRevision)] =
          fault(iptr) match
            case Some(err) => Future.failed(err)
            case None => super.readInode(iptr, settled)
      fs = faulty
      faulty

  /** An object for the file that bypasses the filesystem's cache, as another server's would be */
  def foreignFile(f: FileSystem, fptr: FilePointer): Future[SimpleFile] =
    f.readInode(fptr).map: (inode, _, revision) =>
      new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida)

  /** Writes `data` at `offset` through a foreign object (foreignFile), leaving the cached object's inode stale */
  def foreignWrite(f: FileSystem, fptr: FilePointer, offset: Long, data: String): Future[Unit] =
    for
      remote <- foreignFile(f, fptr)
      h = new SimpleFileHandle(remote, 0)
      _ <- h.write(offset, List(DataBuffer(data.getBytes("UTF-8"))))
      _ <- h.flush()
    yield
      ()

  /** A new pool on the bootstrap device set, with its stores served. The host of a TestNetwork does not load a new
    * pool's stores by itself, so they are loaded into it here, as in-memory ones
    */
  def servedPool(name: String, ida: IDA = net.ida, maxSliceSize: Option[Int] = None): Future[PoolId] =
    for
      poolId <- client.createNewStoragePool(name, ida, maxSliceSize, RocksDBConfig(),
        StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      loads = (0 until ida.width).toList.map: i =>
        net.smgr.loadStore(net.storageDeviceId, new MapBackend(StoreId(poolId, i.toByte)), maxSliceSize.map(_.toLong),
          Some(ida))
      _ = handleEvents()
      _ <- Future.sequence(loads)
      _ <- waitForTransactionsToComplete()
    yield
      poolId

  /** Adds `inode` to `dir` as it is, whatever the filesystem would have created */
  def insertInode(dir: Directory, name: String, inode: Inode): Future[InodePointer] =
    client.transact: tx =>
      dir.prepareCreateInode(name, inode)(using tx)

  /** The segments of the file, by offset */
  def segments(f: FileSystem, ptr: FilePointer): Future[List[DataObjectPointer]] =
    val found = List.newBuilder[DataObjectPointer]
    val tree = new TieredKeyValueList(client, new SimpleFileRootManager(client, ptr.pointer))
    f.readInode(ptr).flatMap: (inode, _, _) =>
      if inode.asInstanceOf[FileInode].contents.orootObject.isEmpty then
        Future.successful(Nil)
      else
        tree.foreach((_, _, vs) => Future.successful(found += DataObjectPointer(vs.value.bytes)).map(_ => ()))
          .map(_ => found.result())

  /** Runs `change`, another server's, to its acknowledgement, with the stores of `to` yet to hear its outcome: they
    * hold its locks and, but for its leader, have not applied it. Yields a release that delivers the outcome
    */
  def acknowledgedOnly(change: => Future[Unit], to: StoreId => Boolean = _ => true): Future[() => Unit] =
    holding(change):
      case m @ (_: TxResolved | _: TxFinalized) => to(m.to)
      case _ => false

  /** Runs `change`, another server's, to its acknowledgement, with no store able to decide it, not even its leader. All
    * hold its locks until the release that this yields
    */
  def undecided(change: => Future[Unit]): Future[() => Unit] =
    holding(change):
      case _: TxAcceptResponse | _: TxResolved | _: TxFinalized => true
      case _ => false

  /** All servers of a test share the client. It forgets that it committed `change`, as this server's would not know */
  private def holding(change: => Future[Unit])(holds: TxMessage => Boolean): Future[() => Unit] =
    var held = List[TxMessage]()
    net.dropTxMessage = m =>
      val hold = holds(m)
      if hold then
        held = held :+ m
      hold
    change.map: _ =>
      client.txStatusCache.forgetForTest()
      () =>
        net.dropTxMessage = _ => false
        held.foreach(net.deliverTransactionMessage)

  /** Refreshes `file` until `seen`: its inode's stores can be a moment behind the acknowledgement of a change */
  def refreshUntil(file: BaseFile)(seen: => Boolean): Future[Unit] =
    def attempt(deadline: Deadline): Future[Unit] =
      file.refresh().flatMap: _ =>
        if seen then
          Future.unit
        else if deadline.isOverdue() then
          Future.failed(new AssertionError(s"Inode ${file.pointer.number} does not show the change"))
        else
          client.after(1.milli).flatMap(_ => attempt(deadline))
    attempt(30.seconds.fromNow)

  def bootGatedHandle(writeBufferSize: Int, gate: Promise[Unit]): Future[SimpleFileHandle] = for
    fs <- bootstrap()
    rootDir <- fs.loadRoot()
    newFilePointer <- rootDir.createFile("testfile", mode=0, uid=1, gid=2)
    (newInode, _, revision) <- fs.readInode(newFilePointer)
  yield
    new SimpleFileHandle(new GatedFile(newFilePointer, revision, newInode.asInstanceOf[FileInode], fs, net.ida, gate),
      writeBufferSize)

  override def subFixtureTeardown(): Unit = {
    if (fs != null)
      fs.shutdown()
    fs = null
  }
}

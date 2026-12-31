package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.server.host.{CopyFixtures, Phase}
import io.github.aspen_ddp.aspen.client.{AppendPosition, AspenClient, RangedWrite, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceSetId, StorageDeviceState}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.server.{Host, StoreConfig}
import io.github.aspen_ddp.aspen.server.host.{ControlFixture, LockstepThreading}
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildingStore, StoreRebuildFactory}
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}
import io.github.aspen_ddp.aspen.server.store.backend.{Completion, CompletionHandler, FsifConfig}
import io.github.aspen_ddp.aspen.server.store.backend.fsif.{FsifBackend, FsifRecovery}
import io.github.aspen_ddp.aspen.server.store.cache.ObjectCache
import io.github.aspen_ddp.aspen.server.transaction.TransactionDriver
import io.github.aspen_ddp.aspen.server.transfer.StoreTransferService

import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.{Executors, ScheduledExecutorService, TimeUnit}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration, SECONDS}
import scala.util.Random

/** Builds the real Hosts that serve FSIF stores inside the TestNetwork.
  *
  * Each host's object cache is disabled, so every read is served by the FSIF backends. Every backend it loads reports
  * its completions through a handler that also schedules `network.handleEvents()` on the test's execution context:
  * FSIF completes I/O on its own threads, and nothing else would drain the events they queue.
  *
  * That drain runs only while `testRunning()` holds. A completion can land after its test's last step (the reads of
  * the stores a read's quorum no longer waited for), and the suite's serial execution context then runs its drain
  * during the next test, after the fixture removed this host's directories: the drain's copy registry disk check
  * would find every record's directory gone and fail that next test.
  */
private object FsifTestHost:
  def apply(network: TestNetwork,
            client: AspenClient,
            hostId: HostId,
            systemId: UUID,
            hostRoot: os.Path,
            ec: ExecutionContext,
            testRunning: () => Boolean): Host =
    val seams = Host.Seams(verifyCopyRegistry = true, wrapIoHandler = Some: queue =>
      new CompletionHandler:
        override def complete(op: Completion): Unit =
          queue.complete(op)
          ec.execute(() => if testRunning() then network.handleEvents()))
    new Host(client, hostId, systemId, hostRoot, ec, new LockstepThreading(ec), (_, _) => ObjectCache.NoCache, network,
      BackgroundTaskManager.NoBackgroundTaskManager, TestNetwork.TestCRL, network.FinalizerFactory,
      TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS), Duration(60, SECONDS),
      StoreTransferService.Disabled, StoreRebuildFactory.Filesystem, 2, seams = seams)

  def fsifBackends(host: Host): List[FsifBackend] =
    host.control.router.loaded.values.toList.map(_.backend).collect { case b: FsifBackend => b }

object FsifIntegrationSuite:
  private val timer: ScheduledExecutorService = Executors.newSingleThreadScheduledExecutor: r =>
    val t = new Thread(r, "fsif-integration-poll")
    t.setDaemon(true)
    t

  /** Completes after `ms`. Only paces the polling of asynchronous conditions; nothing is ordered by it. */
  def delay(ms: Long): Future[Unit] =
    val p = Promise[Unit]()
    timer.schedule((() => p.success(())): Runnable, ms, TimeUnit.MILLISECONDS)
    p.future

/** A RandomAccessReedSolomon pool on FSIF stores, driven through the real client: appends, range reads, ranged
  * writes, a crash-only host restart and a rebuild of one store.
  *
  * The bootstrap pool stays on the TestNetwork's in-memory host. The FSIF pool's five stores live on one device of a
  * real Host (built by FsifTestHost) with its own HostId, device set and directory tree; TestNetwork routes the pool's
  * messages to it. Pointers come from the pool's FsifIndexAllocationStrategy, installed at creation.
  */
class FsifIntegrationSuite extends IntegrationTestSuite with ControlFixture:
  import FsifIntegrationSuite.delay

  /** The IDA of the RARS integration suites. The bootstrap pool uses it too: the test client resolves every
    * pointer's IDA to the bootstrap pool's.
    */
  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)

  private given ExecutionContext = executionContext

  private val fsifHostId = HostId(UUID.fromString("f5f5f5f5-0000-0000-0000-000000000001"))
  private val segmentCount = 256

  private def ida: IDA = net.ida
  private def fsifConfig: FsifConfig = FsifConfig.forObjectSize(ida, 64 * 1024, segmentCount)

  private var host: Host = scala.compiletime.uninitialized
  private var hostRoot: os.Path = scala.compiletime.uninitialized
  private var deviceDir: os.Path = scala.compiletime.uninitialized
  private var deviceId: StorageDeviceId = scala.compiletime.uninitialized
  private var poolId: PoolId = scala.compiletime.uninitialized

  override def subFixtureTeardown(): Unit =
    if host != null then
      // Parasitic: this blocks the test's serial execution context, which could otherwise never combine them
      val closes = Future.sequence(FsifTestHost.fsifBackends(host).map(_.close()))(using implicitly, ExecutionContext.parasitic)
      try Await.ready(closes, Duration(10, SECONDS))
      catch case _: Throwable => ()
      host = null
    super.subFixtureTeardown()

  private def storeIds: List[StoreId] = (0 until ida.width).toList.map(i => StoreId(poolId, i.toByte))

  private def storeDir(storeId: StoreId): os.Path = CopyFixtures.copyPath(deviceDir, storeId).get

  // ---- Polling ----------------------------------------------------------------------------------------------

  /** Polls `cond` until it holds, draining every host's events before each test of it. Fails after `timeout`. */
  private def awaitCondition(what: String, timeout: FiniteDuration = 30.seconds)(cond: => Future[Boolean]): Future[Unit] =
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      net.handleEvents()
      cond.flatMap: ok =>
        if ok then
          Future.unit
        else if System.nanoTime() > deadline then
          Future.failed(new AssertionError(s"Timed out after $timeout waiting for $what"))
        else
          delay(2).flatMap(_ => loop())
    loop()

  private def deviceEntries: Future[Map[StoreId, StorageDeviceState.StoreEntry]] =
    client.getStorageDeviceState(deviceId).map(_.stores.filter((s, _) => s.poolId == poolId))

  /** Whether `storeId`, served by the current host, joins transactions started from now on: a store refuses every
    * transaction it does not hold that started before its load plus MaxStartLead (Frontend.forgetFloorMillis). A
    * store the host created joins at once; one it loaded again, after a restart or a rebuild, only then
    */
  private def joinsNewTransactions(storeId: StoreId): Boolean =
    host.control.router.loaded.get(storeId).exists(_.frontend.loadFloorPassed)

  /** Every store of the pool is Active on the device and served by the current host */
  private def awaitStoresServed(): Future[Unit] =
    awaitCondition("every FSIF store to be Active and served"):
      deviceEntries.map: entries =>
        entries.size == ida.width &&
          entries.values.forall(_.status == StorageDeviceState.StoreStatus.Active) &&
          storeIds.forall(host.containsStore) && storeIds.forall(joinsNewTransactions)

  /** Waits until `storeId` is Active and served again, and returns whether its entry was seen Rebuilding on the
    * way: the reconcile flips a lost store's entry to Rebuilding before its rebuild starts.
    */
  private def awaitRebuilt(storeId: StoreId): Future[Boolean] =
    var sawRebuilding = false
    awaitCondition(s"store $storeId to be rebuilt and served"):
      deviceEntries.map: entries =>
        val status = entries.get(storeId).map(_.status)
        if status.contains(StorageDeviceState.StoreStatus.Rebuilding) then
          sawRebuilding = true
        status.contains(StorageDeviceState.StoreStatus.Active) && host.containsStore(storeId) &&
          joinsNewTransactions(storeId)
    .map(_ => sawRebuilding)

  // ---- Setup ------------------------------------------------------------------------------------------------

  /** The host's completions drain `net` while it is still this test's network: the fixture replaces it at the next
    * test and clears it at teardown. Read on the test's execution context, where the drains run
    */
  private def newFsifHost(): Host =
    val testNet = net
    FsifTestHost(testNet, client, fsifHostId, systemId, hostRoot, executionContext, () => net eq testNet)

  /** The FSIF host, its device and the pool, with every store created and served */
  private def setUp(): Future[Unit] =
    for
      _ <- client.createHost("fsif-host", "127.0.0.1", 5850, 5851, 5852, fsifHostId)
      setId <- client.createStorageDeviceSet("fsif-set", 0, None)
      devId <- client.createStorageDevice(fsifHostId, setId)
      _ = deviceId = devId
      _ = hostRoot = newHostDir()
      _ = deviceDir = writeDevice(hostRoot, "dev0", deviceId, owner = Some(fsifHostId))
      _ = host = newFsifHost()
      // The set's only device takes every store of the pool
      pid <- newPool("fsif-pool", ida, backendConfig = fsifConfig, storageDeviceSet = setId)
      _ = poolId = pid
      _ = net.poolHosts += poolId -> host
      _ = checkAllNow(host)
      _ <- awaitStoresServed()
    yield ()

  /** Crash-only restart: the host is dropped, never shut down, and a new one starts from the same directories.
    *
    * The old backends are quiesced and their file handles closed first, then the device journals. That is the in-process stand-in for the
    * process being gone, so it cannot write behind the new host's recovery; FSIF's close writes nothing (no
    * checkpoint, no marker), and the Host close path, which writes CRL save files and markers, is never run.
    * `whileDown` runs on the directories with no host running.
    */
  private def crashAndRestart(whileDown: () => Unit = () => ()): Future[Unit] =
    for
      _ <- waitForTransactionsToComplete()
      _ <- Future.sequence(FsifTestHost.fsifBackends(host).map(_.close()))
    yield
      // The process's FSIF device journals go with it: their files closed, the journal lock released
      host.control.deviceIos.all.values.foreach(_.fsifJournal.get.foreach(_.close()))
      whileDown()
      host = newFsifHost()
      net.poolHosts += poolId -> host

  // ---- Data -------------------------------------------------------------------------------------------------

  private def chunkOf(rnd: Random, length: Int): Array[Byte] =
    val a = new Array[Byte](length)
    rnd.nextBytes(a)
    a

  private def bytesShouldMatch(actual: Array[Byte], expected: Array[Byte]): Unit =
    withClue("length: "):
      actual.length should be(expected.length)
    val mismatch = actual.indices.find(i => actual(i) != expected(i))
    withClue(s"bytes differ at index ${mismatch.getOrElse(-1)}: "):
      mismatch should be(None)

  /** The radicle key linking an object allocated by these tests */
  private def linkKey(dp: DataObjectPointer): Key = Key(dp.id.toBytes)

  /** Allocates a DataObject holding `content` in the FSIF pool and links it from the radicle, in the bootstrap pool,
    * in the same transaction. `radicleRevision` adds a revision requirement on the radicle.
    *
    * Completes once the allocation's finalization actions are done too: the one recording the object in the pool's
    * allocation tree locks the new object, so an update committed while it runs (the single-attempt appends here)
    * can collide with it and abort.
    */
  private def allocate(content: Array[Byte], radicleRevision: Option[ObjectRevision] = None): Future[DataObjectPointer] =
    given tx: Transaction = client.newTransaction()
    for
      pool <- client.getStoragePool(poolId)
      dp <- pool.allocator.allocateDataObject(DataBuffer(content))
      _ = tx.update(radicle, radicleRevision, None, List(KeyValueUpdate.DoesNotExist(linkKey(dp))),
                    List(Insert(linkKey(dp), dp.toArray)))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield dp

  /** The pointer the radicle links under `dp`'s key, if any */
  private def radicleLink(dp: DataObjectPointer): Future[Option[Array[Byte]]] =
    client.read(radicle).map(_.contents.get(linkKey(dp)).map(_.value.bytes))

  private def appendAll(start: AppendPosition, chunks: List[Array[Byte]]): Future[AppendPosition] =
    chunks.foldLeft(Future.successful(start)): (fpos, chunk) =>
      fpos.flatMap: pos =>
        val tx = client.newTransaction()
        val next = tx.append(pos, DataBuffer(chunk))
        tx.commit().map(_ => next)

  /** The content after `writes`, zero filling any gap a write past the end leaves */
  private def applyWrites(content: Array[Byte], writes: List[RangedWrite]): Array[Byte] =
    val end = (content.length :: writes.map(w => w.offset + w.data.length)).max
    val result = java.util.Arrays.copyOf(content, end)
    writes.foreach(w => System.arraycopy(w.data, 0, result, w.offset, w.data.length))
    result

  private def sequentially[A](items: List[A])(f: A => Future[Unit]): Future[Unit] =
    items.foldLeft(Future.unit)((acc, item) => acc.flatMap(_ => f(item)))

  /** Completes with `f`, draining every host's events while it is pending: Host.snapshot and Host.reconcile only queue their work */
  private def pumpUntilComplete[T](f: Future[T], deadline: Long): Future[T] =
    if f.isCompleted then
      f
    else if System.nanoTime() > deadline then
      Future.failed(new AssertionError("Timed out pumping events for a repair"))
    else
      net.handleEvents()
      delay(1).flatMap(_ => pumpUntilComplete(f, deadline))

  /** Brings every store of the pool to the current state of `dp` through Host.snapshot and Host.reconcile, the path
    * StoreRepairer uses.
    *
    * The TestNetwork delivers messages synchronously, so a transaction can resolve before its prepare reaches the
    * last stores, and those stores miss the update. Reads with stores silenced need every remaining store current,
    * so tests repair first, as the in-memory integration suites do. Repairing a current store rewrites the same
    * state: Reconcile installs a DataObject's contents only over an older copy. No other writer runs meanwhile.
    */
  private def repairEveryStore(dp: DataObjectPointer, timeout: FiniteDuration = 30.seconds): Future[Unit] =
    val deadline = System.nanoTime() + timeout.toNanos
    for
      _ <- waitForTransactionsToComplete()
      _ <- sequentially(storeIds): sid =>
             val snapshot = Promise[RepairSnapshot]()
             host.snapshot(sid, dp, snapshot)
             for
               snap <- pumpUntilComplete(snapshot.future, deadline)
               state <- client.read(dp)
               done = Promise[ReconcileResult]()
               _ = host.reconcile(sid, snap, state, done)
               _ <- pumpUntilComplete(done.future, deadline)
             yield ()
    yield ()

  /** Reads `dp` once for every set of stores that can be silenced while the rest still restore it, never silencing
    * the stores in `mustServe`, and requires `expected` from each. With k = 3 of 5, each read uses exactly the three
    * stores left, so every store's slice is checked. With `repairFirst`, stale stores are repaired before; without
    * it, every store must already be current (the caller repaired them before a crash, or rebuilt one).
    */
  private def readsWithStoresDown(dp: DataObjectPointer, expected: Array[Byte], mustServe: Set[Int] = Set(),
                                  repairFirst: Boolean = true): Future[Unit] =
    val silenceable = (0 until ida.width).filterNot(mustServe.contains).toList
    val subsets = silenceable.combinations(ida.width - ida.consistentRestoreThreshold).toList
    val ready = if repairFirst then repairEveryStore(dp) else waitForTransactionsToComplete()
    ready.flatMap: _ =>
      sequentially(subsets): silenced =>
        net.withReadSilenced(silenced.map(storeIds(_)).toSet)(client.read(dp)).map: s =>
          withClue(s"silenced ${silenced.sorted}: "):
            bytesShouldMatch(s.data.getByteArray, expected)

  /** A full read, a tail-reaching and a bounded range read, and the append position all match `expected` */
  private def verify(dp: DataObjectPointer, expected: Array[Byte]): Future[Unit] =
    val len = expected.length
    val mid = len / 3
    for
      _ <- waitForTransactionsToComplete()
      state <- client.read(dp)
      tail <- client.readRange(dp, mid, None)
      window <- client.readRange(dp, mid, Some(len / 4))
      pos <- client.readAppendPosition(dp)
    yield
      bytesShouldMatch(state.data.getByteArray, expected)
      withClue("tail range: "):
        bytesShouldMatch(tail.data.getByteArray, expected.slice(mid, len))
        tail.objectLength should be(Some(len))
      withClue("bounded range: "):
        bytesShouldMatch(window.data.getByteArray, expected.slice(mid, mid + len / 4))
      pos.length should be(len)

  // ---- On-disk checks ---------------------------------------------------------------------------------------

  private val rocksDbFiles = Set("CURRENT", "IDENTITY", "LOCK", "LOG")

  /** Every store directory is an initialized FSIF store and holds nothing RocksDB writes */
  private def storesShouldBeFsifOnDisk(): Unit =
    storeIds.foreach: sid =>
      val dir = storeDir(sid)
      withClue(s"$dir: "):
        StoreConfig.loadStoreConfig(dir / StoreConfig.configFilename).backend should be(
          StoreConfig.Fsif(fsifConfig.segmentPayloadSize, fsifConfig.segmentCount))
        val names = os.list(dir).map(_.last).toSet
        names should contain allOf(FsifRecovery.DataFile, FsifRecovery.IndexFiles(0), FsifRecovery.IndexFiles(1))
        val rocks = names.filter: n =>
          rocksDbFiles.contains(n) || n.endsWith(".sst") || n.endsWith(".log") && n != "crl_save.log" ||
            n.startsWith("MANIFEST-") || n.startsWith("OPTIONS-")
        rocks should be(Set())

  private def externalIndex(dp: DataObjectPointer): Int =
    dp.storePointer.length should be(4)
    ByteBuffer.wrap(dp.storePointer).getInt

  // ---- Tests ------------------------------------------------------------------------------------------------

  atest("a RARS pool on FSIF stores serves 50 appends, range reads and the append position"):
    val rnd = new Random(1)
    val chunks = List.fill(50)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    val expected = chunks.reduce(_ ++ _)
    for
      _ <- setUp()
      _ = storesShouldBeFsifOnDisk()
      dp <- allocate(Array[Byte]())
      other <- allocate(Array[Byte](1, 2, 3))
      start <- client.readAppendPosition(dp)
      last <- appendAll(start, chunks)
      _ <- verify(dp, expected)
      ranges <- client.readRanges(dp, List((0, 10), (expected.length - 64, 64)))
      finalPos <- client.readAppendPosition(dp)
      _ <- readsWithStoresDown(dp, expected)
      otherState <- client.read(other)
      dpLink <- radicleLink(dp)
      otherLink <- radicleLink(other)
    yield
      dpLink.map(_.toList) should be(Some(dp.toArray.toList))
      otherLink.map(_.toList) should be(Some(other.toArray.toList))
      externalIndex(dp) should not be externalIndex(other)
      List(externalIndex(dp), externalIndex(other)).foreach(_ should (be >= 0 and be < segmentCount))
      start.length should be(0)
      last.length should be(expected.length)
      finalPos should be(last)
      bytesShouldMatch(ranges.head.data.getByteArray, expected.slice(0, 10))
      bytesShouldMatch(ranges(1).data.getByteArray, expected.takeRight(64))
      bytesShouldMatch(otherState.data.getByteArray, Array[Byte](1, 2, 3))
      succeed

  atest("a failed requirement on the radicle aborts an allocation in the FSIF pool linked from it"):
    var allocated: Option[DataObjectPointer] = None
    for
      _ <- setUp()
      before <- client.read(radicle)
      aborted <- allocate(Array[Byte](1, 2, 3), Some(new ObjectRevision(UUID.randomUUID())))
                   .map: dp =>
                     allocated = Some(dp)
                     false
                   .recover { case _ => true }
      _ <- waitForTransactionsToComplete()
      after <- client.read(radicle)
      // The rejected transaction leaves the next allocation free to link from the radicle
      dp <- allocate(Array[Byte](4, 5))
      _ <- waitForTransactionsToComplete()
      state <- client.read(dp)
      link <- radicleLink(dp)
    yield
      aborted should be(true)
      allocated should be(None)
      after.contents.keySet should be(before.contents.keySet)
      bytesShouldMatch(state.data.getByteArray, Array[Byte](4, 5))
      link.map(_.toList) should be(Some(dp.toArray.toList))

  atest("rangedWrites updates a middle range of an object on FSIF stores"):
    val rnd = new Random(2)
    val content = chunkOf(rnd, 4000)
    val writes = List(RangedWrite(1500, chunkOf(rnd, 700)))
    val expected = applyWrites(content, writes)
    for
      _ <- setUp()
      dp <- allocate(content)
      _ <- waitForTransactionsToComplete()
      state <- client.readRangedWriteState(dp, writes)
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes)
      _ <- tx.commit()
      _ <- verify(dp, expected)
      middle <- client.readRange(dp, 1400, Some(900))
      _ <- readsWithStoresDown(dp, expected)
    yield
      bytesShouldMatch(middle.data.getByteArray, expected.slice(1400, 2300))
      succeed

  atest("data on FSIF stores survives a crash-only restart of their host"):
    val rnd = new Random(3)
    val chunks = List.fill(20)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    val appended = chunks.reduce(_ ++ _)
    val writes = List(RangedWrite(100, chunkOf(rnd, 250)))
    val expected = applyWrites(appended, writes)
    val more = List.fill(5)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    for
      _ <- setUp()
      dp <- allocate(Array[Byte]())
      start <- client.readAppendPosition(dp)
      _ <- appendAll(start, chunks)
      _ <- waitForTransactionsToComplete()
      state <- client.readRangedWriteState(dp, writes)
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes)
      _ <- tx.commit()
      // Every store holds the acknowledged state before the crash, so each must recover it unaided
      _ <- repairEveryStore(dp)
      _ <- crashAndRestart()
      _ <- awaitStoresServed()
      _ <- verify(dp, expected)
      _ <- readsWithStoresDown(dp, expected, repairFirst = false)
      // The recovered stores accept new commits
      pos <- client.readAppendPosition(dp)
      _ <- appendAll(pos, more)
      _ <- readsWithStoresDown(dp, expected ++ more.reduce(_ ++ _))
    yield
      storesShouldBeFsifOnDisk()
      succeed

  /** Commits `writes` to `dp` in one transaction */
  private def rangedWrite(dp: DataObjectPointer, writes: List[RangedWrite]): Future[Unit] =
    for
      state <- client.readRangedWriteState(dp, writes)
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes)
      _ <- tx.commit()
    yield ()

  atest("an FSIF store whose recovery finds it lost is rebuilt through the rebuild path"):
    // The object is built by an allocation, appends and ranged writes (one spanning a row of the IDA's 192 stream
    // bytes, one extending the object across a row boundary), so the rebuild's encode of the restored content must
    // give the very slice layout the deltas built on the other stores: the reads that force the rebuilt slice into
    // every decode, unrepaired, show it does
    val rnd = new Random(4)
    val first = chunkOf(rnd, 3000)
    val chunks = List.fill(10)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    val appended = first ++ chunks.reduce(_ ++ _)
    val writes = List(RangedWrite(150, chunkOf(rnd, 100)), RangedWrite(appended.length - 20, chunkOf(rnd, 300)))
    val expected = applyWrites(appended, writes)
    val writesAfter = List(RangedWrite(1000, chunkOf(rnd, 400)))
    val small = chunkOf(rnd, 100)
    val more = List.fill(3)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    val lost = 0
    for
      _ <- setUp()
      dp <- allocate(first)
      other <- allocate(small)
      start <- client.readAppendPosition(dp)
      _ <- appendAll(start, chunks)
      _ <- rangedWrite(dp, writes)
      // The rebuild walks the allocation tree, which a finalization action fills after each allocation commits
      pool <- client.getStoragePool(poolId)
      _ <- awaitCondition("both objects to be in the allocation tree"):
             for
               a <- pool.allocationTree.get(Key(dp.id.toBytes))
               b <- pool.allocationTree.get(Key(other.id.toBytes))
             yield a.isDefined && b.isDefined
      _ <- repairEveryStore(dp)
      _ <- repairEveryStore(other)
      lostDir = storeDir(storeIds(lost))
      // With no index file left, recovery cannot reconstruct the acknowledged state: StoreLost
      _ <- crashAndRestart: () =>
             FsifRecovery.IndexFiles.map(lostDir / _).filter(os.exists(_)).foreach(os.remove)
      // The new host's startup load (recovery, off the event thread) finds the store lost and marks it, so the
      // reconcile flips its entry to Rebuilding: awaitRebuilt sees that state
      sawRebuilding <- awaitRebuilt(storeIds(lost))
      _ <- awaitStoresServed()
      _ <- verify(dp, expected)
      // Silencing only other stores forces the rebuilt store's slice into every read. No repair: what the store
      // serves is what the rebuild wrote
      _ <- readsWithStoresDown(dp, expected, mustServe = Set(lost), repairFirst = false)
      _ <- readsWithStoresDown(other, small, mustServe = Set(lost), repairFirst = false)
      pos <- client.readAppendPosition(dp)
      _ <- appendAll(pos, more)
      // Repaired first: until its inherited votes clear (about the horizon after the pass), the rebuilt store votes
      // abort and misses these commits. Deltas applied to an encoded slice equal a fresh encode (AppendDeltaSuite,
      // RandomAccessReedSolomonSuite), and the rebuilt slice is one
      _ <- readsWithStoresDown(dp, expected ++ more.reduce(_ ++ _), mustServe = Set(lost))
      _ <- rangedWrite(dp, writesAfter)
      _ <- readsWithStoresDown(dp, applyWrites(expected ++ more.reduce(_ ++ _), writesAfter), mustServe = Set(lost))
    yield
      sawRebuilding should be(true)
      storesShouldBeFsifOnDisk()
      CopyFixtures.phaseOf(deviceDir, storeIds(lost)).contains(Phase.Lost) should be(false)
      os.exists(deviceDir / RebuildingStore.RebuildDirectory / storeIds(lost).directoryName) should be(false)
      succeed

  atest("FSIF pool allocations come from its bitmaps and stay distinct from live ones across a delete"):
    val firstContent = Array[Byte](1, 2, 3)
    val secondContent = Array[Byte](4, 5, 6)
    val thirdContent = Array[Byte](7, 8, 9, 10)
    for
      _ <- setUp()
      first <- allocate(firstContent)
      second <- allocate(secondContent)
      _ <- waitForTransactionsToComplete()
      meta <- client.readMetadata(first)
      deleteTx = client.newTransaction()
      _ = deleteTx.setRefcount(first, meta.refcount, meta.refcount.decrement())
      _ <- deleteTx.commit()
      _ <- waitForTransactionsToComplete()
      third <- allocate(thirdContent)
      _ <- waitForTransactionsToComplete()
      _ <- readsWithStoresDown(third, thirdContent)
      _ <- readsWithStoresDown(second, secondContent)
    yield
      val indices = List(first, second, third).map(externalIndex)
      withClue(s"indices $indices: "):
        indices.take(2).distinct.size should be(2)
        // The deleted object's bit was cleared in its transaction, so the new object cannot share the live one's
        indices(2) should not be indices(1)
        indices.foreach(_ should (be >= 0 and be < segmentCount))
      succeed

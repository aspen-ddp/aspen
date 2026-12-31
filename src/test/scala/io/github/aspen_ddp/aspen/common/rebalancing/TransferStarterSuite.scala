package io.github.aspen_ddp.aspen.common.rebalancing

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState,
                                            StorageDeviceState}
import io.github.aspen_ddp.aspen.client.TestTransactions
import io.github.aspen_ddp.aspen.common.metadata.StoragePoolState
import io.github.aspen_ddp.aspen.common.metadata.management.FailedStorageDeviceTestHarness
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.store.StoreId

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, DurationInt, MILLISECONDS}

/** TransferStarter tests shared by every pool shape. Both concrete suites have three stores on the
 *  bootstrap device and a floor of 2 (`min(writeThreshold + 2, width - 1)`), so exactly one
 *  transfer is admissible at a time. */
abstract class TransferStarterSuiteBase extends IntegrationTestSuite with FailedStorageDeviceTestHarness:

  protected val poolId: PoolId = PoolId.BootstrapPoolId
  protected val sourceId: StorageDeviceId = StorageDeviceId.BootstrapStorageDeviceId
  protected val store0: StoreId = StoreId(poolId, 0)
  protected val store1: StoreId = StoreId(poolId, 1)

  protected def setup(): Future[Unit] =
    given ExecutionContext = executionContext
    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("start returns Started and leaves the source TransferringOut"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store0)
      dst <- statusOf(net.secondDeviceId, store0)
    yield
      result should be(StartResult.Started)
      src should be(Some(StorageDeviceState.StoreStatus.TransferringOut))
      dst should be(Some(StorageDeviceState.StoreStatus.TransferringIn))

  atest("offlineHosts is the registered hosts the network reports offline"):
    given ExecutionContext = executionContext
    val host = HostId.BootstrapHostId
    for
      _ <- client.hostLivenessReady
      before = client.offlineHosts()
      _ = net.offlineHostIds = Set(host)
      after = client.offlineHosts()
      // Unaffected by a host the registry has never heard of
      _ = net.offlineHostIds = Set(host, HostId(UUID.randomUUID()))
      withUnknown = client.offlineHosts()
    yield
      before should be(Set.empty)
      after should be(Set(host))
      withUnknown should be(Set(host))

  atest("start is Rejected, and starts nothing, when the destination's host is offline"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- client.hostLivenessReady
      _ = net.offlineHostIds = Set(HostId.BootstrapHostId)
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store0)
    yield
      net.offlineHostIds = Set.empty
      result should be(StartResult.Rejected)
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("a started transfer stays started"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      // A later, unrelated look must still find it: verification did not roll it back.
      planning <- State.getStateForPoolMigration(client, poolId, net.secondDeviceId)
      src <- statusOf(sourceId, store0)
    yield
      result should be(StartResult.Started)
      src should be(Some(StorageDeviceState.StoreStatus.TransferringOut))
      TransferSafety.isBelowFloor(planning, Set.empty, poolId) should be(false)

  atest("start returns Rejected when the rule fails on fresh state and starts nothing"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      first <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      second <- TransferStarter.start(client, store1, net.thirdDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store1)
      dst <- statusOf(net.thirdDeviceId, store1)
    yield
      first should be(StartResult.Started)
      second should be(StartResult.Rejected)
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      dst should be(None)

  atest("start rolls back when the pool is below the floor after its start commits"):
    given ExecutionContext = executionContext
    // The race: another initiator starts a transfer in the same pool after this start's
    // admission check passed but before its transferStore commits.
    def racingStart(): Future[Unit] = client.transferStore(store1, net.thirdDeviceId)
    for
      _ <- setup()
      result <- TransferStarter.start(client, store0, net.secondDeviceId, racingStart)
      _ <- waitForTransactionsToComplete()
      src0 <- statusOf(sourceId, store0)
      dst0 <- statusOf(net.secondDeviceId, store0)
      src1 <- statusOf(sourceId, store1)
    yield
      result should be(StartResult.RolledBack)
      src0 should be(Some(StorageDeviceState.StoreStatus.Active))
      dst0 should be(None)
      // The racing transfer is not ours to roll back.
      src1 should be(Some(StorageDeviceState.StoreStatus.TransferringOut))

  atest("start fails when transferStore fails"):
    given ExecutionContext = executionContext
    // The racing initiator moves the very store being started, so transferStore sees it is no
    // longer Active and stops retrying with StoreNotActive.
    def racingStart(): Future[Unit] = client.transferStore(store0, net.thirdDeviceId)
    for
      _ <- setup()
      result <- TransferStarter.start(client, store0, net.secondDeviceId, racingStart)
                  .map(Right(_)).recover { case e => Left(e) }
    yield
      result.isLeft should be(true)

  /** Starts a transfer that is part of a migration to a new set, running `change` (given that set) between its
   *  admission and the start. */
  private def startAsMigrationChanges(change: StorageDeviceSetId => Future[Unit]): Future[Either[Throwable, StartResult]] =
    given ExecutionContext = executionContext
    for
      _ <- setup()
      targetId <- client.createStorageDeviceSet("target", level = 0, parent = None)
      _ <- waitForTransactionsToComplete()
      _ <- client.migratePoolToSet(poolId, targetId)
      migration <- client.getStoragePoolState(poolId).map(_.migration.get)
      result <- TransferStarter.start(client, store0, net.secondDeviceId, Some(migration), () => change(targetId))
                  .map(Right(_)).recover { case e => Left(e) }
      _ <- waitForTransactionsToComplete()
    yield result

  atest("a migration's start succeeds while the migration is the pool's"):
    given ExecutionContext = executionContext
    for
      result <- startAsMigrationChanges(_ => Future.unit)
      src <- statusOf(sourceId, store0)
    yield
      result should be(Right(StartResult.Started))
      src should be(Some(StorageDeviceState.StoreStatus.TransferringOut))

  atest("a migration's start is refused, and starts nothing, once the pool was retargeted"):
    given ExecutionContext = executionContext
    for
      result <- startAsMigrationChanges(_ =>
                  client.migratePoolToSet(poolId, StorageDeviceSetId.BootstrapStorageDeviceSetId))
      src <- statusOf(sourceId, store0)
      dst <- statusOf(net.secondDeviceId, store0)
    yield
      result.left.toOption.get shouldBe a[StoragePoolState.MigrationChanged]
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      dst should be(None)

  atest("a migration's start is refused, and starts nothing, once the migration is complete"):
    given ExecutionContext = executionContext
    def complete(targetId: StorageDeviceSetId): Future[Unit] =
      client.transactUntilSuccessful: tx =>
        for
          ptr <- client.getStoragePoolPointer(poolId)
          kvos <- client.read(ptr)
        yield
          val pool = StoragePoolState(kvos)
          val updated = pool.copy(migration =
            pool.migration.map(_.copy(status = StoragePoolState.MigrationStatus.Complete)))
          tx.update(ptr, None, None,
            List(KeyValueUpdate.KeyRevision(StoragePoolState.ConfigKey,
              kvos.contents(StoragePoolState.ConfigKey).revision)),
            List(Insert(StoragePoolState.ConfigKey, updated.encode())))
    for
      result <- startAsMigrationChanges(complete)
      src <- statusOf(sourceId, store0)
      dst <- statusOf(net.secondDeviceId, store0)
    yield
      result.left.toOption.get shouldBe a[StoragePoolState.MigrationChanged]
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      dst should be(None)

  /** A store of the bootstrap pool at an index no host serves, so neither a host's reconcile nor
   *  its usage tracker acts on the metadata written for it. */
  private val phantom = StoreId(poolId, 9.toByte)

  atest("start returns NoRoom, and starts nothing, when the destination is already receiving too much"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      // More than the second device's 1,000,000 bytes are already on their way to it.
      _ <- setStoreSize(phantom, 2_000_000L)
      _ <- setDeviceState(net.secondDeviceId)(_.setStoreEntry(phantom,
             StorageDeviceState.StoreStatus.TransferringIn, Some(sourceId)))
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store0)
      dst <- statusOf(net.secondDeviceId, store0)
    yield
      result should be(StartResult.NoRoom)
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      dst should be(None)

  atest("start does not count a planned transfer against its own destination"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      // 600,000 bytes fit the second device's 1,000,000 once, not twice. A host's usage tracker
      // may lower the recorded size mid-test, which still fits.
      _ <- setStoreSize(store0, 600_000L)
      setPtr <- client.getStorageDeviceSetPointer(StorageDeviceSetId.BootstrapStorageDeviceSetId)
      setDos <- client.read(setPtr)
      _ <- client.transactUntilSuccessful: tx =>
             tx.overwrite(setPtr, setDos.revision, DataBuffer(StorageDeviceSetState(setDos).copy(
               pendingTransfers = List((store0, sourceId, net.secondDeviceId))).toBytes))
             Future.unit
      _ <- waitForTransactionsToComplete()
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
    yield
      result should be(StartResult.Started)

  /** Writes the repoint key a completed transfer of `storeId` leaves in its pool's state, as of now */
  protected def markRepointed(storeId: StoreId): Future[Unit] =
    given ExecutionContext = executionContext
    val key = StoragePoolState.getStoreRepointKey(storeId.poolIndex)
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolPointer(storeId.poolId)
        kvos <- client.read(ptr)
      yield
        tx.replaySafe("test")
        val req = kvos.contents.get(key) match
          case Some(vs) => KeyValueUpdate.KeyRevision(key, vs.revision)
          case None => KeyValueUpdate.DoesNotExist(key)
        tx.update(ptr, None, None, List(req), List(Insert(key, Array[Byte]())))

  /** Puts an entry for `storeId` in its pool's ErrorTree, as a missed update would */
  protected def addErrorEntry(storeId: StoreId): Future[Unit] =
    given ExecutionContext = executionContext
    for
      pool <- client.getStoragePool(storeId.poolId)
      tx = TestTransactions.withoutMissedUpdateTracking(TestTransactions.replaySafe(client.newTransaction()))
      _ <- pool.errorTree.set(Key(Array[Byte](storeId.poolIndex, 7)), Value(Array[Byte](1)))(using tx)
      _ <- tx.commit()
    yield ()

  atest("the bootstrap pool is refused as CatchingUp while another store is not swept"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ = net.sweptStores = _ != store1
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      src <- statusOf(sourceId, store0)
    yield
      result should be(StartResult.CatchingUp(Set(store1)))
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("the bootstrap pool, all stores swept: refused as CatchingUp while another store came online on a new device within the settle period"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- markRepointed(store1)
      _ <- waitForTransactionsToComplete()
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store0)
    yield
      result should be(StartResult.CatchingUp(Set(store1)))
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("the bootstrap pool, all stores swept: refused as CatchingUp while another store has a repair entry"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- addErrorEntry(store1)
      _ <- waitForTransactionsToComplete()
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, store0)
    yield
      result should be(StartResult.CatchingUp(Set(store1)))
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("a store catching up may itself be moved: the others hold everything it missed"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- addErrorEntry(store0)
      _ <- markRepointed(store0)
      _ <- waitForTransactionsToComplete()
      _ = net.sweptStores = _ != store0
      result <- TransferStarter.start(client, store0, net.secondDeviceId)
    yield
      result should be(StartResult.Started)

class TransferStarterSuite extends TransferStarterSuiteBase:

  private val WidePool = "a pool of width 9 and writeThreshold 5 starts with one store unswept, and is refused with two"

  private val OfflineHost =
    "a store on an offline host counts as not swept without being asked about, and a wide pool still starts"

  // Floor min(5 + 2, 9 - 1) = 7
  override def testIdaFor(name: String): IDA =
    if name == WidePool || name == OfflineHost then
      Replication(9, 5)
    else
      testIda

  /** A store of a pool other than the bootstrap pool, all of whose stores are Active on the bootstrap device */
  private def ordinary(i: Int): StoreId = StoreId(PoolId.InitialMetadataPoolId, i.toByte)

  private def asked(stores: StoreId*): Set[(HostId, StoreId)] = stores.map(HostId.BootstrapHostId -> _).toSet

  atest("an ordinary pool starts whatever repair entries its other stores have, once those are swept"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- addErrorEntry(ordinary(1))
      _ <- addErrorEntry(ordinary(2))
      _ <- markRepointed(ordinary(1))
      _ <- waitForTransactionsToComplete()
      result <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
    yield
      result should be(StartResult.Started)
      net.takeSweptAsks().toSet should be(asked(ordinary(1), ordinary(2)))

  atest("an ordinary pool is refused as CatchingUp while another store is not swept; the store to move is not asked about"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ = net.sweptStores = sid => sid != ordinary(1) && sid != ordinary(0)
      result <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      src <- statusOf(sourceId, ordinary(0))
    yield
      result should be(StartResult.CatchingUp(Set(ordinary(1))))
      src should be(Some(StorageDeviceState.StoreStatus.Active))
      net.takeSweptAsks().toSet should be(asked(ordinary(1), ordinary(2)))

  atest(WidePool):
    given ExecutionContext = executionContext
    val two = Set(ordinary(3), ordinary(4))
    for
      _ <- setup()
      _ = net.sweptStores = !two.contains(_)
      refused <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
      _ = net.sweptStores = _ != ordinary(3)
      started <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
    yield
      refused should be(StartResult.CatchingUp(two))
      started should be(StartResult.Started)

  atest(OfflineHost):
    given ExecutionContext = executionContext
    val down = ordinary(3)
    for
      _ <- setup()
      host <- client.createHost("down", "localhost", 1, 2, 3)
      _ <- waitForTransactionsToComplete()
      _ <- setDeviceState(net.thirdDeviceId)(_.copy(hostId = host))
      _ <- net.simulateTransferComplete(down, sourceId, net.thirdDeviceId)
      _ <- waitForTransactionsToComplete()
      _ <- client.hostLivenessReady
      _ = net.offlineHostIds = Set(host)
      _ = client.offlineHosts() should be(Set(host))
      behind <- TransferStarter.catchingUp(client, ordinary(0))
      result <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
    yield
      behind should be(Some(Set(down)))
      result should be(StartResult.Started)
      net.takeSweptAsks().toSet should be(asked((1 to 8).filter(_ != 3).map(ordinary)*))

  atest("a start the floor rules out asks nobody"):
    given ExecutionContext = executionContext
    for
      _ <- setup()
      _ <- client.transferStore(ordinary(1), net.thirdDeviceId)
      _ <- waitForTransactionsToComplete()
      result <- TransferStarter.start(client, ordinary(0), net.secondDeviceId)
    yield
      result should be(StartResult.Rejected)
      net.takeSweptAsks() should be(Nil)

  atest("each store is asked about at the host the pool names for it"):
    given ExecutionContext = executionContext
    val other = HostId(UUID.randomUUID())
    for
      _ <- setup()
      ptr <- client.getStoragePoolPointer(ordinary(0).poolId)
      _ <- client.transactUntilSuccessful: tx =>
             client.read(ptr).map: kvos =>
               val pool = StoragePoolState(kvos)
               pool.stores(1) = pool.stores(1).copy(hostId = other)
               tx.update(ptr, None, None,
                 List(KeyValueUpdate.KeyRevision(StoragePoolState.ConfigKey,
                   kvos.contents(StoragePoolState.ConfigKey).revision)),
                 List(Insert(StoragePoolState.ConfigKey, pool.encode())))
      _ <- waitForTransactionsToComplete()
      _ <- TransferStarter.catchingUp(client, ordinary(0))
    yield net.takeSweptAsks().toSet should be(Set(other -> ordinary(1), HostId.BootstrapHostId -> ordinary(2)))

  atest("which stores are catching up is unknown when the pool cannot be read"):
    TransferStarter.catchingUp(client, StoreId(PoolId(UUID.randomUUID()), 0)).map(_ should be(None))

  /** Starts moving store 0 of `pool`, whose stores 1 and 2 are both swept, and runs `change` between the asks and the
   *  answers */
  private def startAsStoresChange(pool: PoolId)(change: => Future[Unit]): Future[StartResult] =
    given ExecutionContext = executionContext
    val answers = Promise[Unit]()
    var asks = Set[(HostId, StoreId)]()
    for
      _ <- setup()
      _ = net.sweptAnswersAfter = answers.future
      starting = TransferStarter.start(client, StoreId(pool, 0), net.secondDeviceId)
      _ <- awaitUntil("both other stores to be asked about"):
             asks ++= net.takeSweptAsks()
             Future.successful(asks == asked(StoreId(pool, 1), StoreId(pool, 2)))
      _ <- change
      _ <- waitForTransactionsToComplete()
      _ = answers.success(())
      result <- starting
    yield result

  atest("all stores are asked at once, and a transfer started before they answer is seen"):
    startAsStoresChange(ordinary(0).poolId)(client.transferStore(ordinary(1), net.thirdDeviceId))
      // Not RolledBack: it was never started
      .map(_ should be(StartResult.Rejected))

  for (name, pool) <- List("an ordinary" -> PoolId.InitialMetadataPoolId, "the bootstrap" -> PoolId.BootstrapPoolId) do
    val moved = StoreId(pool, 1)

    atest(s"$name pool: a store that moved after it was asked about counts as catching up, whatever its old host answers"):
      given ExecutionContext = executionContext
      for
        result <- startAsStoresChange(pool):
                    for
                      _ <- client.transferStore(moved, net.thirdDeviceId)
                      _ <- waitForTransactionsToComplete()
                      landed <- net.completeInFlightTransfers(StorageDeviceSetId.BootstrapStorageDeviceSetId)
                    yield landed should be(1)
        landedStatus <- statusOf(net.thirdDeviceId, moved)
        src <- statusOf(sourceId, StoreId(pool, 0))
      yield
        landedStatus should be(Some(StorageDeviceState.StoreStatus.Active))
        result should be(StartResult.CatchingUp(Set(moved)))
        src should be(Some(StorageDeviceState.StoreStatus.Active))

    atest(s"$name pool: so does one that left and came back to its device after it was asked about"):
      given ExecutionContext = executionContext
      startAsStoresChange(pool)(markRepointed(moved)).map(_ should be(StartResult.CatchingUp(Set(moved))))

  atest("startWhenSwept starts once the other stores are swept, and says once that it waits"):
    given ExecutionContext = executionContext
    var waits = 0
    val asks = new java.util.concurrent.atomic.AtomicInteger
    for
      _ <- setup()
      // Two asks an attempt: the third attempt finds both swept
      _ = net.sweptStores = _ => asks.incrementAndGet() > 4
      result <- TransferStarter.startWhenSwept(client, ordinary(0), net.secondDeviceId, 1.milli, 1.minute,
                  () => waits += 1)
    yield
      result should be(StartResult.Started)
      waits should be(1)
      asks.get should be(6)

  atest("startWhenSwept gives up at its limit with the stores it waited for"):
    given ExecutionContext = executionContext
    var waits = 0
    for
      _ <- setup()
      _ = net.sweptStores = _ != ordinary(1)
      result <- TransferStarter.startWhenSwept(client, ordinary(0), net.secondDeviceId, 1.milli, 20.millis,
                  () => waits += 1)
      src <- statusOf(sourceId, ordinary(0))
    yield
      result should be(StartResult.CatchingUp(Set(ordinary(1))))
      waits should be(1)
      net.takeSweptAsks().size should be >= 4
      src should be(Some(StorageDeviceState.StoreStatus.Active))

  atest("startWhenSwept stops waiting at any other result"):
    given ExecutionContext = executionContext
    var waits = 0
    for
      _ <- setup()
      _ = net.sweptStores = _ => false
      result <- within(30.seconds, "startWhenSwept"):
                  TransferStarter.startWhenSwept(client, ordinary(0), net.secondDeviceId, 1.milli, 1.hour, () =>
                    waits += 1
                    client.transferStore(ordinary(1), net.thirdDeviceId))
    yield
      result should be(StartResult.Rejected)
      waits should be(1)

  private class FakeClock(var t: Long):
    def now(): Long = t

  private val base = Duration(100, MILLISECONDS)
  private val max = Duration(1000, MILLISECONDS)

  test("TransferBackoff: an unknown store is ready"):
    val b = new TransferBackoff(() => 0L, base, max)
    b.ready(StoreId(poolId, 0)) should be(true)

  test("TransferBackoff: not ready after failed, ready after base"):
    val clock = FakeClock(1000L)
    val b = new TransferBackoff(() => clock.now(), base, max)
    b.failed(store0)
    b.ready(store0) should be(false)
    clock.t = 1099L
    b.ready(store0) should be(false)
    clock.t = 1100L
    b.ready(store0) should be(true)
    // Other stores are unaffected.
    b.ready(store1) should be(true)

  test("TransferBackoff: the delay doubles per failure up to max"):
    val clock = FakeClock(0L)
    val b = new TransferBackoff(() => clock.now(), base, max)
    val expected = List(100L, 200L, 400L, 800L, 1000L, 1000L)
    expected.foreach: delay =>
      val failedAt = clock.t
      b.failed(store0)
      clock.t = failedAt + delay - 1
      b.ready(store0) should be(false)
      clock.t = failedAt + delay
      b.ready(store0) should be(true)
    succeed

  test("TransferBackoff: jitter shortens the delay within its bound and never lengthens it"):
    val clock = FakeClock(0L)
    val low = new TransferBackoff(() => clock.now(), base, max, new scala.util.Random(1) { override def nextDouble() = 1.0 }, 0.5)
    low.failed(store0)
    clock.t = 49L
    low.ready(store0) should be(false)
    clock.t = 50L
    low.ready(store0) should be(true)

    val none = new TransferBackoff(() => clock.now(), base, max, new scala.util.Random(1) { override def nextDouble() = 0.0 }, 0.5)
    clock.t = 0L
    none.failed(store0)
    clock.t = 99L
    none.ready(store0) should be(false)
    clock.t = 100L
    none.ready(store0) should be(true)

  test("TransferBackoff: succeeded resets"):
    val clock = FakeClock(0L)
    val b = new TransferBackoff(() => clock.now(), base, max)
    b.failed(store0)
    b.failed(store0)
    b.failed(store0)
    b.succeeded(store0)
    b.ready(store0) should be(true)
    // The next failure starts again from base.
    clock.t = 10L
    b.failed(store0)
    clock.t = 109L
    b.ready(store0) should be(false)
    clock.t = 110L
    b.ready(store0) should be(true)

/** `writeThreshold == width`: the floor clamps to `width - 1`, so one transfer must start and stay
 *  started (verification uses the same clamped floor), while a racing second one is rolled back. */
class FullWriteThresholdTransferStarterSuite extends TransferStarterSuiteBase:
  override def testIda: IDA = Replication(3, 3)

  test("the pool's writeThreshold equals its width"):
    testIda.writeThreshold should be(testIda.width)

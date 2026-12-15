package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.{AspenClient, RegisteredTypeFactory}
import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{StorageDeviceId, StorageDeviceState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Insert, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.util.long2byte
import io.github.aspen_ddp.aspen.server.host.{HostThreading, LockstepThreading}
import org.scalatest.{FutureOutcome, Tag, compatible}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}

class IntegrationTestSuite  extends AsyncFunSuite with Matchers { //with BeforeAndAfter {
  var net: TestNetwork = scala.compiletime.uninitialized
  var client: AspenClient = scala.compiletime.uninitialized
  var radicle: KeyValueObjectPointer = scala.compiletime.uninitialized
  var testName: String = "NO_TEST"

  /** Override to supply additional type factories to the TestNetwork's TypeRegistry. */
  def userTypeFactories: List[RegisteredTypeFactory] = Nil

  /** Override to bootstrap the test network with a different IDA. The store count follows the
    * width, so no other change is needed to run a suite against a wider pool. */
  def testIda: IDA = Replication(3, 2)

  /** The IDA of the test named `name`. Override to change it for some tests only */
  def testIdaFor(name: String): IDA = testIda

  /** Override to give the bootstrap pool a maxSliceSize. */
  def testPoolMaxSliceSize: Option[Int] = None

  /** Override to give the bootstrap pool's backend a maxSliceSize (RocksDBConfig.maxSliceSize). */
  def testBackendMaxSliceSize: Option[Int] = None

  /** Override to give every store an explicit effective slice size limit, to model misconfigured stores. None (the
    * default) derives it as Host does: see testStoreMaxSliceSizeFor
    */
  def testStoreMaxSliceSize: Option[Long] = None

  /** Every store's effective slice size limit (what Host derives from the store config file) in the test named
    * `name`: testStoreMaxSliceSize when set, else the smaller of the pool and backend limits clamped to the global
    * object cap under that test's IDA (testIdaFor), as Host computes it
    */
  def testStoreMaxSliceSizeFor(name: String): Option[Long] =
    testStoreMaxSliceSize.orElse(Some(SizeLimits.clampSliceSize(testIdaFor(name),
      (testPoolMaxSliceSize.toList ++ testBackendMaxSliceSize.toList).minOption).toLong))

  /** Override to run the TestNetwork's bootstrap host on another threading than lockstep (ThreadedHostSuite). */
  def testThreading: ExecutionContext => HostThreading = new LockstepThreading(_)

  /** Override to give the TestNetwork's bootstrap host CRL recovery, recovery drivers or a shorter heartbeat */
  def testHostOptions: TestNetwork.HostOptions = TestNetwork.HostOptions()

  /** The host options of the test named `name`. Override to change them for some tests only */
  def testHostOptionsFor(name: String): TestNetwork.HostOptions = testHostOptions

  def subFixtureSetup(): Unit = {}
  def subFixtureTeardown(): Unit = ()

  inline def atest(testName: String, testTags: Tag*)(testFun: => Future[compatible.Assertion]): Unit = {
    test(testName, testTags*):
      testFun.flatMap: result =>
        net.waitForTransactionsToComplete().map: _ =>
          result
  }

  override def withFixture(test: NoArgAsyncTest): FutureOutcome = {
    net = new TestNetwork(executionContext, userTypeFactories, testIdaFor(test.name), testPoolMaxSliceSize,
      testStoreMaxSliceSizeFor(test.name), testBackendMaxSliceSize, testThreading, testHostOptionsFor(test.name))
    client = net.client
    testName = test.name
    radicle = net.radicle
    client.setSystemAttribute("unittest.name", test.name)

    subFixtureSetup()

    complete {
      super.withFixture(test)
    } lastly {

      subFixtureTeardown()
      net.stopDrivingHeartbeat()
      client.shutdown()

      net = null
      client = null
      radicle = null
      testName = "NO_TEST"
    }
  }

  def waitForTransactionsToComplete(): Future[Unit] = net.waitForTransactionsToComplete()

  def handleEvents(): Unit = net.handleEvents()

  /** Fails the test instead of hanging it when `f` does not complete within `limit` (real time) */
  def within[T](limit: FiniteDuration, what: String)(f: Future[T]): Future[T] =
    Future.firstCompletedOf(List(f, client.after(limit).map(_ => fail(s"$what did not complete within $limit"))))

  /** Rewrite one device's state object in a single revision-guarded transaction. Metadata only:
    * no Host reacts to it. */
  def setDeviceState(id: StorageDeviceId)(f: StorageDeviceState => StorageDeviceState): Future[Unit] =
    given scala.concurrent.ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStorageDevicePointer(id)
        kvos <- client.read(ptr)
      yield
        val updated = f(StorageDeviceState(kvos))
        tx.update(ptr, None, None,
          List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
          List(Insert(StorageDeviceState.StateKey, updated.encode())))

  /** Record `size` as the store's size in its pool's per-store usage accounting, as the host's
    * usage tracker would. A store index no host reports on keeps the tracker from overwriting it. */
  def setStoreSize(storeId: StoreId, size: Long): Future[Unit] =
    given scala.concurrent.ExecutionContext = executionContext
    val key = StoragePoolState.getStoreUsageKey(storeId.poolIndex)
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolPointer(storeId.poolId)
        kvos <- client.read(ptr)
      yield
        tx.replaySafe("test")
        val req = kvos.contents.get(key) match
          case Some(vs) => KeyRevision(key, vs.revision)
          case None => DoesNotExist(key)
        tx.update(ptr, None, None, List(req), List(Insert(key, long2byte(size))))

  /** Writes what shutdownStorageDevice writes -- Active stores Offline, the device ShuttingDown --
    * without its pool write-threshold check. For tests whose device holds a pool's only stores,
    * such as the bootstrap device, which the real request refuses to shut down. No nudge. */
  def forceShuttingDown(id: StorageDeviceId): Future[Unit] =
    setDeviceState(id)(_.withActiveStoresOffline.copy(status = StorageDeviceState.DeviceStatus.ShuttingDown))

}

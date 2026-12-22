package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.server.rebuild.StoreRebuild
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.server.host.DeviceIo
import io.github.aspen_ddp.aspen.server.store.backend.BackendOpener
import io.github.aspen_ddp.aspen.server.host.{CopyFixtures, CopyLayout, Phase}
import io.github.aspen_ddp.aspen.server.store.backend.{DefaultBackendOpener, StoreCreation}

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceState, fixed_ids}
import io.github.aspen_ddp.aspen.common.network.{CheckStorageDevice, StartStoreTransfer, StoreMoved}
import io.github.aspen_ddp.aspen.common.objects.Insert
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager
import io.github.aspen_ddp.aspen.server.crl.CrashRecoveryLog
import io.github.aspen_ddp.aspen.server.host.{ControlFixture, DeviceMetadata, LocalStorageDeviceState, LockstepThreading, Silence, SilenceReason, StagedSendService, StagedTransferService, StoreLoader, StoreTransfers}
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildingStore, StoreRebuildFactory}
import io.github.aspen_ddp.aspen.server.store.backend.Backend
import io.github.aspen_ddp.aspen.server.store.backend.rocksdb.RocksDBBackend
import io.github.aspen_ddp.aspen.server.transaction.TransactionDriver
import io.github.aspen_ddp.aspen.server.transfer.{StoreTransfer, StoreTransferService}

import java.util.UUID
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.concurrent.duration.{Duration, SECONDS}


/** Delegates execution to `underlying`, and records every reportFailure call instead of
 *  passing it on.
 *
 *  A NonFatal throw out of a Future callback goes to the ExecutionContext's reportFailure and
 *  nowhere else, so this is the only way for a test to see which exception escaped -- which is
 *  exactly the question when a finally can replace one exception with another. (A fatal
 *  Throwable is rethrown instead, so it never lands here.)
 *
 *  Recording rather than forwarding means the underlying context never prints the throwable.
 *  That is deliberate: a test whose passing state involves an expected throw should not print a
 *  stack trace on every green run. The assertions on `failures` carry the diagnostic instead.
 */
private class RecordingExecutionContext(underlying: ExecutionContext) extends ExecutionContext:
  private val recorded = mutable.ListBuffer[Throwable]()

  def execute(runnable: Runnable): Unit = underlying.execute(runnable)

  def reportFailure(cause: Throwable): Unit = synchronized:
    recorded += cause

  def failures: List[Throwable] = synchronized(recorded.toList)


/** Records the period of every schedulePeriodic call and schedules nothing, like
 *  NoBackgroundTaskManager. */
private class PeriodRecordingTasks extends BackgroundTaskManager(ExecutionContext.parasitic):
  private val recorded = mutable.ListBuffer[Duration]()

  def periods: List[Duration] = synchronized(recorded.toList)

  override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
    BackgroundTaskManager.ShutdownTask

  override def scheduleRandomlyWithinWindow(window: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
    BackgroundTaskManager.ShutdownTask

  override def schedulePeriodic(period: Duration, callNow: Boolean)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
    synchronized:
      recorded += period
    BackgroundTaskManager.ShutdownTask

  override def retryWithExponentialBackoff(tryNow: Boolean, initialDelay: Duration, maxDelay: Duration)
                                          (fn: => Boolean): BackgroundTaskManager.ScheduledTask =
    BackgroundTaskManager.ShutdownTask


class HostDeviceDiscoverySuite extends IntegrationTestSuite with ControlFixture:

  /** `foreignSystemId` is the rejection case: a device config carrying it must be ignored by
   *  the scan. */
  private val foreignSystemId = UUID.fromString("44444444-4444-4444-4444-444444444444")

  /** Overwrites the config file with bytes SnakeYAML cannot parse. */
  private def writeUnparseableDeviceConfig(deviceDir: os.Path): Unit =
    os.write.over(deviceDir / StorageDeviceConfig.configFilename, "this is not: valid: device config yaml")

  /** Creates an empty device directory with no config file. */
  private def newDeviceDirWithoutConfig(hostRoot: os.Path, name: String): os.Path =
    val dir = StorageDeviceManager.deviceDirectory(hostRoot, name)
    os.makeDir.all(dir)
    dir

  /** A second store in the same pool. Used where one test has to pin both halves of the
   *  abandoned-transfer-out guard at once, since each half needs its own device-tree entry. */
  private val storeIdB = StoreId(storeId.poolId, 1.toByte)

  /** A tombstoned StorageDeviceState for a device that is still mounted here. Both ids are
   *  zeroed, which is what an operator's fail-storage-device leaves behind. */
  private def tombstonedState(stores: Map[StoreId, StorageDeviceState.StoreEntry] = Map()):
      StorageDeviceState =
    StorageDeviceState(fixed_ids.FailedStorageDeviceId, fixed_ids.FailedHostId,
                       0L, 1024L, stores, deviceSetId,
                       status = StorageDeviceState.DeviceStatus.Failed)

  atest("constructor loads a device that already exists on disk"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)

    Future.successful:
      loadedDevices(host).keySet should be(Set(deviceA))
      loadedDevices(host)(deviceA).devicePath should be(deviceDir)

      // Also pins the recording seam itself: tryLoadStore is offered only live/ copies, and dev0 holds none (its only
      // children are the device config file and the owning-host marker)
      recorded(host).storeLoadAttempts.toList should be(Nil)

  atest("a device created after construction is discovered on the next CheckAllDevices"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot)

    loadedDevices(host).keySet should be(empty)

    writeDevice(hostRoot, "dev0", deviceA)
    checkAllNow(host)

    Future.successful(loadedDevices(host).keySet should be(Set(deviceA)))

  atest("a missing storage-devices directory does not throw"):
    val host = newHost(newHostDir(withStorageDevicesDir = false))

    noException should be thrownBy checkAllNow(host)

    Future.successful(loadedDevices(host).keySet should be(empty))

  atest("an already-loaded device is not reloaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    // With its CRL, so the copy is not taken for one whose CRL was lost
    os.makeDir.all(io.github.aspen_ddp.aspen.server.crl.CrashRecoveryLog.deviceCrlDir(deviceDir))
    val live = writeStoreConfig(deviceDir, StoreId(PoolId.BootstrapPoolId, 0))

    val host = newHost(hostRoot)
    val firstState = loadedDevices(host)(deviceA)
    val attemptsAfterConstruction = recorded(host).storeLoadAttempts.toList

    // tryLoadDevice offers each live/ copy to tryLoadStore, once
    attemptsAfterConstruction should be(List((deviceA, live)))

    checkAllNow(host)
    checkAllNow(host)

    // Same instance: the device's copy registry survives a rescan.
    loadedDevices(host)(deviceA) should be theSameInstanceAs firstState
    Future.successful(recorded(host).storeLoadAttempts.toList should be(attemptsAfterConstruction))

  atest("a device whose stores fail to load is retried on a later scan"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    // With its CRL, so the copy is not taken for one whose CRL was lost
    os.makeDir.all(io.github.aspen_ddp.aspen.server.crl.CrashRecoveryLog.deviceCrlDir(deviceDir))
    writeStoreConfig(deviceDir, StoreId(PoolId.BootstrapPoolId, 0))

    val host = newHost(hostRoot, failFirstStoreLoad = true)

    // The load threw part-way through, so the device must not be recorded as loaded. Were it
    // recorded, the idempotency guard would skip it forever and its stores would never load.
    loadedDevices(host).keySet should be(empty)

    // A later scan, once the CRL the failed load opened has shut down, retries it from scratch and succeeds.
    yieldUntilLoudly("the CRL to close")(host.control.devices.closingCrls.isEmpty).map: _ =>
      host.control.devices.closingCrls should be(empty)
      checkAllNow(host)
      loadedDevices(host).keySet should be(Set(deviceA))

  atest("a second directory claiming a loaded device id is ignored"):
    val hostRoot = newHostDir()
    val originalDir = writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    val originalState = loadedDevices(host)(deviceA)
    originalState.devicePath should be(originalDir)

    // A duplicate mount or a copied config file: same device id, different directory.
    writeDevice(hostRoot, "dev0-copy", deviceA)
    checkAllNow(host)

    loadedDevices(host).keySet should be(Set(deviceA))
    Future.successful(loadedDevices(host)(deviceA) should be theSameInstanceAs originalState)

  atest("a device directory with no config is skipped, then loaded once the config appears"):
    val hostRoot = newHostDir()
    val deviceDir = newDeviceDirWithoutConfig(hostRoot, "dev0")

    val host = newHost(hostRoot)
    loadedDevices(host).keySet should be(empty)

    // createStorageDevice requires the directory to already exist and never creates one, so a
    // mounted-but-not-yet-registered directory is a normal steady state, not a brief window.
    // Every scan has to tolerate it and pick the device up whenever the config does appear.
    writeDeviceConfig(deviceDir, deviceA)
    checkAllNow(host)

    Future.successful(loadedDevices(host).keySet should be(Set(deviceA)))

  atest("CheckStorageDevice for an unknown but on-disk device triggers discovery"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot)

    loadedDevices(host).keySet should be(empty)

    writeDevice(hostRoot, "dev0", deviceA)
    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))

    Future.successful(loadedDevices(host).keySet should be(Set(deviceA)))

  atest("an unusable entry under storage-devices does not stop its siblings from loading"):
    val hostRoot = newHostDir()
    // .DS_Store and friends: a plain file where the scan expects a device directory.
    os.write.over(StorageDeviceManager.deviceDirectory(hostRoot, ".DS_Store"), "not a device")
    newDeviceDirWithoutConfig(hostRoot, "unconfigured")
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)

    Future.successful(loadedDevices(host).keySet should be(Set(deviceA)))

  atest("a device belonging to another Aspen system is ignored"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA, foreignSystemId)
    writeDevice(hostRoot, "dev1", deviceB)

    val host = newHost(hostRoot)

    loadedDevices(host).keySet should be(Set(deviceB))

    checkAllNow(host)

    Future.successful(loadedDevices(host).keySet should be(Set(deviceB)))

  atest("an unparseable device config is skipped and retried on the next scan"):
    val hostRoot = newHostDir()
    val deviceDir = newDeviceDirWithoutConfig(hostRoot, "dev0")
    // Two ':' separators in one flow scalar, so SnakeYAML throws rather than returning a
    // config missing its required keys. This is the only test covering tryLoadDevice's
    // catch-all; keep the string genuinely unparseable or it silently becomes a duplicate of
    // the missing-config test above.
    writeUnparseableDeviceConfig(deviceDir)

    val host = newHost(hostRoot)
    loadedDevices(host).keySet should be(empty)

    // A config that stays broken must not poison later scans or half-register the device.
    checkAllNow(host)
    loadedDevices(host).keySet should be(empty)

    writeDeviceConfig(deviceDir, deviceA)
    checkAllNow(host)

    Future.successful(loadedDevices(host).keySet should be(Set(deviceA)))

  atest("stores on a newly discovered device are offered to tryLoadStore"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot)

    recorded(host).storeLoadAttempts should be(empty)

    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val storeDir = CopyFixtures.placeCopy(deviceDir, storeId, configured = false)

    checkAllNow(host)

    loadedDevices(host).keySet should be(Set(deviceA))
    // tryLoadDevice offers every child of the device directory to tryLoadStore: here the
    // device config file and the store directory. The real tryLoadStore would load neither --
    // it requires a store config file inside the candidate, and the config file is not a
    // directory while the store directory is empty -- but the recording override takes both.
    Future.successful(recorded(host).storeLoadAttempts.toList should contain((deviceA, storeDir)))

  atest("a device check that fails does not wedge later checks of the same device"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    loadedDevices(host).keySet should be(Set(deviceA))

    // deviceA is on disk but absent from the StorageDevicesTree the TestNetwork bootstrapped,
    // so getStorageDeviceState fails with NoSuchElementException. In production that exact
    // state -- a device on disk with no entry in the storage-devices tree -- means a config
    // written out-of-band naming an id that was never registered, or a tree entry removed
    // after the fact; neither is something a command produces. What is routinely reachable
    // is not that state at all but a failed metadata read, which arrives here identically.
    // (A copied or moved config is not one of these: its device is registered, so the lookup
    // succeeds.) The failure must still release the activeDeviceChecks entry.
    checkAllNow(host)

    yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty).map: _ =>
      // yieldUntil gives up silently, so this is the assertion that turns an exhausted wait
      // into a failure rather than a pass.
      host.control.reconciler.activeDeviceChecks should be(empty)

      // And the release lets a later check of the same device start rather than being skipped
      // forever by the in-progress guard.
      checkAllNow(host)
      host.control.reconciler.activeDeviceChecks should be(Set(deviceA))

  atest("an armed lookup holds the device check open until the test completes it"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    val p = recorded(host).armLookup(deviceA)

    checkAllNow(host)

    recorded(host).lookupAttempts.toList should be(List(deviceA))

    // Drain everything the check queued. A real client read of deviceA fails immediately --
    // deviceA is absent from the storage-devices tree -- so an unarmed check would have
    // released the guard by the time this wait exhausts. Still holding it is what proves the
    // armed promise, and not the client's read, is what the check is waiting on.
    yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty).flatMap: _ =>
      host.control.reconciler.activeDeviceChecks should be(Set(deviceA))

      p.failure(new RuntimeException("test-controlled lookup failure"))

      yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty).map: _ =>
        // yieldUntil gives up silently, so this is the assertion that turns an exhausted wait
        // into a failure rather than a pass.
        host.control.reconciler.activeDeviceChecks should be(empty)

  atest("a check started before its device loads does not mark the loaded device's stores offline"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot)

    loadedDevices(host).keySet should be(empty)

    // Two arms: the lookup held in flight across the load, and the one the deferred request
    // issues once it completes.
    val p1 = recorded(host).armLookup(deviceA)
    // The lookup the re-dispatch issues. Armed so it does not fall through to the real client.
    recorded(host).armLookup(deviceA)

    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))

    loadedDevices(host).keySet should be(empty)
    host.control.reconciler.activeDeviceChecks should be(Set(deviceA))

    // The config appears and a later event loads the device while the lookup is outstanding.
    writeStoreConfig(writeDevice(hostRoot, "dev0", deviceA), storeId)
    checkAllNow(host)
    loadedDevices(host).keySet should be(Set(deviceA))

    // That event's own check request collided with the outstanding lookup. It is the request
    // the guard used to discard outright, costing a full checkStorageDevicePeriod.
    host.control.reconciler.deferredDeviceChecks should be(Set(deviceA))

    // An Active store makes reconcileDeviceState a no-op in every one of its branches, so this
    // pins branch selection alone rather than dragging in store creation or transfers.
    p1.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))))

    yieldUntil(recorded(host).lookupAttempts.size == 2).map: _ =>
      // yieldUntil gives up silently, so assert its condition first. This also proves the
      // first callback ran, without which the negative assertion below would pass vacuously.
      recorded(host).lookupAttempts.toList should be(List(deviceA, deviceA))
      host.control.reconciler.deferredDeviceChecks should be(empty)

      // The device was loaded before the lookup returned, so its stores must not be marked
      // offline by a decision taken back when it was not: it is reconciled instead, and its
      // stores are not recorded as an unloaded device's. Its copy, not loaded by the recording
      // seams, keeps the store silent on its own
      host.control.copyRegistry.unloadedEntries should not contain key(deviceA)
      host.control.copyRegistry.silence(storeId) should be(Silence.Silent(Set(SilenceReason.CopyHere)))

  atest("a check for a device that never loads marks its stores offline"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot)

    val p = recorded(host).armLookup(deviceA)

    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))

    // Nothing was written under storage-devices/, so the check runs against a device this
    // host has never loaded -- the case the offline marking exists for.
    loadedDevices(host).keySet should be(empty)

    p.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))))

    yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      host.control.reconciler.activeDeviceChecks should be(empty)

      // Suppresses TxUnknownStore and ReadResponse(StoreNotFound) for stores on a device that
      // is down. Deleting this marking is silent in production and, until this test, silent in
      // the suite too.
      host.control.router.silentStores should contain(storeId)

  atest("a check request arriving during an in-flight check is deferred, not dropped"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    val p1 = recorded(host).armLookup(deviceA)
    // The lookup the re-dispatch issues. Armed so it does not fall through to the real client.
    recorded(host).armLookup(deviceA)

    checkAllNow(host)
    host.control.reconciler.activeDeviceChecks should be(Set(deviceA))
    recorded(host).lookupAttempts.toList should be(List(deviceA))

    // Collides with the outstanding lookup. This is the create-storage-device nudge landing
    // during a periodic sweep, and dropping it costs a full checkStorageDevicePeriod.
    checkAllNow(host)
    host.control.reconciler.deferredDeviceChecks should be(Set(deviceA))
    recorded(host).lookupAttempts.toList should be(List(deviceA))

    // A third request collapses into the same deferral. The deferredDeviceChecks
    // assertion after the drain is what pins Set semantics: a queue or a counter would still
    // be holding a second request for deviceA there, having only shed one on the re-dispatch.
    // lookupAttempts cannot pin it -- the re-dispatch consumes the second armed lookup, which
    // this test never completes, so no implementation gets as far as a second re-dispatch.
    checkAllNow(host)
    host.control.reconciler.deferredDeviceChecks should be(Set(deviceA))

    p1.success(deviceState(deviceA))

    yieldUntil(recorded(host).lookupAttempts.size == 2).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      recorded(host).lookupAttempts.toList should be(List(deviceA, deviceA))
      host.control.reconciler.deferredDeviceChecks should be(empty)

  atest("a deferred check still runs when the in-flight lookup fails"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    val p1 = recorded(host).armLookup(deviceA)
    // The lookup the re-dispatch issues. Armed so it does not fall through to the real client.
    recorded(host).armLookup(deviceA)

    checkAllNow(host)
    checkAllNow(host)
    host.control.reconciler.deferredDeviceChecks should be(Set(deviceA))

    // A failed lookup never reaches the completion-time re-read, so the deferral is the only
    // thing that rescues the request that collided with it.
    p1.failure(new RuntimeException("test-controlled lookup failure"))

    yieldUntil(recorded(host).lookupAttempts.size == 2).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      recorded(host).lookupAttempts.toList should be(List(deviceA, deviceA))
      host.control.reconciler.deferredDeviceChecks should be(empty)

  atest("a lookup that throws synchronously does not wedge the device"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)

    val host = newHost(hostRoot)
    loadedDevices(host).keySet should be(Set(deviceA))

    // A failed Promise cannot stage this: it still yields a Future, so the callback and its
    // finally still run. Only a throw before the Future exists skips them, and the guard entry
    // is added before the lookup call.
    recorded(host).armLookupThrow(deviceA, new RuntimeException("test-controlled synchronous lookup failure"))

    // Treated as a failed lookup, not propagated. handleCheckMessage is called
    // directly rather than through the event loop, so start()'s catch-all is not in the
    // way and a propagating throw would surface right here.
    noException should be thrownBy nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))

    recorded(host).lookupAttempts.toList should be(List(deviceA))

    // Synchronous release is required here, not merely observed, so there is no yieldUntil.
    // Routing the throw back through the Future machinery instead -- catch it, wrap it in
    // Future.failed, let the existing onComplete arm release the guard -- also un-wedges the
    // device, and this assertion deliberately rejects it. That shape would report the throw with
    // the Failure(err) arm's warning, which explains itself with a missing storage-devices
    // registration that a call never reaching the tree does not have, and it would make the
    // release contingent on an ExecutionContext that actually drains -- the same class of leak
    // this test exists to close. A failure here means the release is no longer happening on the
    // calling thread -- either moved off it, or not happening at all.
    host.control.reconciler.activeDeviceChecks should be(empty)

    // A sanity anchor rather than a discriminator: no deferral can exist yet. checkStorageDevice
    // and startDeviceCheck both run on the control context, so nothing can slip a deferral in
    // between the guard entry and the lookup call that throws.
    host.control.reconciler.deferredDeviceChecks should be(empty)

    // The assertion that distinguishes released from wedged. A leaked entry makes every later
    // check of this device a no-op: checkStorageDevice records a deferral instead of starting a
    // lookup, and the only thing that would clear that deferral is the finally that never ran.
    val p = recorded(host).armLookup(deviceA)
    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))

    recorded(host).lookupAttempts.toList should be(List(deviceA, deviceA))
    host.control.reconciler.activeDeviceChecks should be(Set(deviceA))

    // An empty store map makes reconcileDeviceState a no-op in every branch, so the check
    // finishes cleanly rather than leaving the suite's teardown to tidy up after it.
    p.success(deviceState(deviceA))

    yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      host.control.reconciler.activeDeviceChecks should be(empty)
      host.control.reconciler.deferredDeviceChecks should be(empty)

  atest("a throw out of the check callback is not replaced by the re-dispatch's own throw"):
    val hostRoot = newHostDir()
    val recordingEc = new RecordingExecutionContext(executionContext)
    // The storage-devices directory is empty, so the constructor's scan never reaches
    // tryLoadStore and the simulated load failure is still owed when reconcile calls it.
    val host = newHost(hostRoot, failFirstStoreLoad = true, ec = recordingEc)

    // A device outside storage-devices, so no rescan can load it, holding a store that still
    // is in arrived/. Against the Active entry armed below,
    // reconcileDeviceState's completed-transfers-in pass moves it live and calls
    // tryLoadStore with no try/catch around it, and the owed failure throws out of the reconcile.
    // Its copy, registered at the injection and offline, is what makes the pass iterate at all.
    val devDir = hostRoot / "injected-device"
    CopyFixtures.placeCopy(devDir, storeId, Phase.Arrived(""), configured = false)
    val local = new LocalStorageDeviceState(
      deviceA, devDir, devDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(devDir))
    injectLoadedDevice(host, local)

    val p1 = recorded(host).armLookup(deviceA)

    // The lookup the re-dispatch issues, armed to throw. Under the old code this throw escapes
    // the finally and replaces the reconcile's, which is the defect under test.
    val redispatchError = new RuntimeException("test-controlled re-dispatch lookup failure")
    recorded(host).armLookupThrow(deviceA, redispatchError)

    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))
    host.control.reconciler.activeDeviceChecks should be(Set(deviceA))

    // Collides with the outstanding lookup, so the finally has a deferral to re-dispatch.
    nudgeNow(host, 
      CheckStorageDevice(HostId.BootstrapHostId, client.clientId, deviceA))
    host.control.reconciler.deferredDeviceChecks should be(Set(deviceA))

    // Matching hostId keeps reconcileDeviceState off its host-migration branch; an Active entry
    // with no destination named is what the completed-transfers-in pass looks for.
    p1.success(deviceState(deviceA, Map(storeId -> StorageDeviceState.StoreEntry(
      StorageDeviceState.StoreStatus.Active, None))))

    // The store decisions run in the apply of the check's disk-inputs job (ReconcileInputs), a control event: the
    // reconcile's throw escapes that event (the event loop's catch-all logs it in production), and the check's guard
    // is released by the apply's finally, whose re-dispatch absorbs its own lookup's throw
    def reconcileThrow(rounds: Int): Future[Throwable] =
      scala.util.Try(runCopyJobs(host)) match
        case scala.util.Failure(t) => Future.successful(t)
        case _ if rounds == 0 => Future.failed(new AssertionError("the reconcile never threw"))
        case _ => Future(()).flatMap(_ => reconcileThrow(rounds - 1))

    reconcileThrow(100).map: thrown =>
      // It also proves the re-dispatch happened, without which the assertions below would pass vacuously.
      recorded(host).lookupAttempts.toList should be(List(deviceA, deviceA))

      // The discriminating assertion: had the re-dispatch's throw replaced the reconcile's, the escaping exception
      // would be redispatchError. Matched on the message fragment rather than RuntimeException, which is too common a
      // class to pin anything to. Nothing else failed on the recorder: the re-dispatch absorbed its throw
      thrown.getMessage should include("Simulated store load failure")
      recordingEc.failures should be(empty)

      // The finally still released, even though the try body threw.
      host.control.reconciler.activeDeviceChecks should be(empty)
      host.control.reconciler.deferredDeviceChecks should be(empty)

  atest("a device owned by another host is looked up, not loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA, owner = Some(HostId(UUID.randomUUID())))
    CopyFixtures.placeCopy(deviceDir, storeId, configured = false)
    val host = newHost(hostRoot)

    scanNow(host)
    checkAllNow(host)

    Future.successful:
      loadedDevices(host).keySet should be(empty)
      recorded(host).storeLoadAttempts should be(empty)
      // One lookup, still in flight: whether it may be adopted depends on the tree (DeviceAdoptionSuite)
      recorded(host).lookupAttempts.toList should be(List(deviceA))
      host.control.discovery.pendingMarkerResolutions should be(Set(deviceDir))

  atest("a loaded device the tree records as owned by another host is relinquished and not loaded again"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)
    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    // An Initializing store would normally drive createNewStore. Nothing runs here.
    armed.success(StorageDeviceState(deviceA, HostId(UUID.randomUUID()), 0L, 1024L,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Initializing, None)),
      deviceSetId))

    yieldUntilLoudly("the CRL to close")(!loadedDevices(host).contains(deviceA) &&
                                         host.control.devices.closingCrls.isEmpty).map: _ =>
      loadedDevices(host).keySet should be(empty)
      host.control.discovery.disownedDeviceDirs should be(Set(deviceDir))
      // Its owning-host file still names this host, but the scan leaves it alone
      scanNow(host)
      loadedDevices(host).keySet should be(empty)
      CopyFixtures.copyPath(deviceDir, storeId) should be(None)
      os.exists(deviceDir / DeviceMarkers.ShutdownStateFile) should be(false)
      DeviceMarkers.readOwningHost(deviceDir) should be(Some(HostId.BootstrapHostId))
      recorded(host).storeLoadAttempts.size should be(before)
      // Forgotten once its directory goes, so a disk inserted there later is read afresh
      os.move(deviceDir, hostRoot / "parked-dev0")
      scanNow(host)
      host.control.discovery.disownedDeviceDirs should be(empty)

  atest("the device scan skips directories that are already loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)
    val firstState = loadedDevices(host)(deviceA)
    val attempts = recorded(host).storeLoadAttempts.toList

    // Were the scan to read it again, this would be a warned-about parse failure.
    writeUnparseableDeviceConfig(deviceDir)
    scanNow(host)
    scanNow(host)

    Future.successful:
      loadedDevices(host)(deviceA) should be theSameInstanceAs firstState
      recorded(host).storeLoadAttempts.toList should be(attempts)
      recorded(host).deviceDirWarnings should be(empty)
      host.control.discovery.loadedDeviceDirs should be(Map(deviceDir -> deviceA))

  atest("a device whose directory disappears is checked again when it reappears"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)
    val firstState = loadedDevices(host)(deviceA)
    val attempts = recorded(host).storeLoadAttempts.toList
    host.control.discovery.loadedDeviceDirs should be(Map(deviceDir -> deviceA))

    val parked = hostRoot / "parked-dev0"
    os.move(deviceDir, parked)
    scanNow(host)
    host.control.discovery.loadedDeviceDirs should be(empty)

    os.move(parked, deviceDir)
    scanNow(host)

    Future.successful:
      host.control.discovery.loadedDeviceDirs should be(Map(deviceDir -> deviceA))
      // The existing duplicate guard: the device is already in storageDevices, so its stores
      // are not offered again.
      loadedDevices(host)(deviceA) should be theSameInstanceAs firstState
      recorded(host).storeLoadAttempts.toList should be(attempts)

  atest("a device without an owning-host file is not loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA, owner = None)
    val host = newHost(hostRoot)

    loadedDevices(host).keySet should be(empty)
    scanNow(host)
    loadedDevices(host).keySet should be(empty)
    recorded(host).storeLoadAttempts should be(empty)
    host.control.discovery.reportedDeviceDirs should be(Set(deviceDir))
    // Construction scanned once, the explicit scan a second time. One warning.
    recorded(host).deviceDirWarnings.toList.map(_._1) should be(List(deviceDir))

    // Recovery: once the device is marked as ours it loads, and its warning state is cleared.
    DeviceMarkers.writeOwningHost(deviceDir, HostId.BootstrapHostId)
    scanNow(host)

    Future.successful:
      loadedDevices(host).keySet should be(Set(deviceA))
      host.control.discovery.reportedDeviceDirs should be(empty)

  atest("a device with a malformed owning-host file is not loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA, owner = None)
    os.write.over(deviceDir / DeviceMarkers.OwningHostFile, "not a uuid")
    val host = newHost(hostRoot)

    scanNow(host)

    Future.successful:
      loadedDevices(host).keySet should be(empty)
      recorded(host).storeLoadAttempts should be(empty)
      recorded(host).deviceDirWarnings.toList.map(_._1) should be(List(deviceDir))

  atest("a device whose failed marker cannot be stat'd is not loaded (SL-W25)"):
    // A link into a directory this process cannot search: its stat fails (EACCES), as an EIO would, while the device
    // directory and config stat fine. Refused by the failed-marker test; a persistent failure like this one would
    // also stop the CRL open's stat of each child (DeviceMarkersSuite pins the marker test alone)
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val locked = os.temp.dir()
    os.write(locked / DeviceMarkers.FailedFile, "")
    os.symlink(deviceDir / DeviceMarkers.FailedFile, locked / DeviceMarkers.FailedFile)
    os.perms.set(locked, "rw-------")
    val (loadedWhileUnknown, attemptsWhileUnknown, warned) =
      try
        val host = newHost(hostRoot)
        scanNow(host)
        (loadedDevices(host).keySet, recorded(host).storeLoadAttempts.toList,
         recorded(host).deviceDirWarnings.toList.map(_._1))
      finally
        os.perms.set(locked, "rwx------")
        os.remove.all(locked)

    Future.successful:
      loadedWhileUnknown should be(empty)
      attemptsWhileUnknown should be(empty)
      warned should be(List(deviceDir))

  atest("a device carrying shutdown.state is not loaded by the scan"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    DeviceMarkers.writeShutdownState(deviceDir, HostId.BootstrapHostId)
    CopyFixtures.placeCopy(deviceDir, storeId, configured = false)
    val host = newHost(hostRoot)

    scanNow(host)

    Future.successful:
      loadedDevices(host).keySet should be(empty)
      recorded(host).storeLoadAttempts should be(empty)
      host.control.discovery.loadedDeviceDirs should be(empty)

  atest("a restarted device that fails to load announces its stores online once a later scan loads it"):
    val hostRoot = newHostDir()
    val host = newHost(hostRoot, failFirstStoreLoad = true)
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    DeviceMarkers.writeShutdownState(deviceDir, HostId.BootstrapHostId)
    CopyFixtures.placeCopy(deviceDir, storeId, configured = false)

    val armed = recorded(host).armLookup(deviceA)
    scanNow(host)
    // Restarted while unloaded: Operational and owned here
    armed.success(deviceState(deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))))

    for
      _ <- yieldUntil(queuedMarkerEvents(host) == 1)
      // bringIntoService removes shutdown.state, then the load throws and leaves the device to the scan
      _ = handleMarkerEvents(host)
      _ = loadedDevices(host).keySet should be(empty)
      _ = os.exists(deviceDir / DeviceMarkers.ShutdownStateFile) should be(false)
      _ = recorded(host).gossipedOnline should be(empty)
      _ <- yieldUntilLoudly("the CRL to close")(host.control.devices.closingCrls.isEmpty)
      _ = scanNow(host)
    yield
      loadedDevices(host).keySet should be(Set(deviceA))
      recorded(host).gossipedOnline.toList should be(List(storeId))

  atest("the scan runs on the configured period"):
    def periodsOf(scanPeriod: Option[Duration]): List[Duration] =
      val tasks = new PeriodRecordingTasks
      val hostRoot = newHostDir()
      scanPeriod match
        case None =>
          new Host(client, HostId.BootstrapHostId, systemId, hostRoot, executionContext, new LockstepThreading(executionContext),
            net.objectCacheFactory, net, tasks, TestNetwork.TestCRL,
            net.FinalizerFactory, TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS),
            Duration(60, SECONDS), seams = compared())
        case Some(p) =>
          new Host(client, HostId.BootstrapHostId, systemId, hostRoot, executionContext, new LockstepThreading(executionContext),
            net.objectCacheFactory, net, tasks, TestNetwork.TestCRL,
            net.FinalizerFactory, TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS),
            Duration(60, SECONDS), deviceScanPeriod = p, seams = compared())
      tasks.periods

    // 7 s is used by nothing else Host schedules, so its presence pins the new parameter.
    val custom = periodsOf(Some(Duration(7, SECONDS)))
    val default = periodsOf(None)

    Future.successful:
      custom should contain(Duration(7, SECONDS))
      default should contain(Duration(10, SECONDS))
      default should not contain Duration(7, SECONDS)

  atest("a tombstoned device is not claimed and nothing is reconciled"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)

    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    // An Initializing store would normally drive createNewStore; on a tombstone nothing runs.
    armed.success(tombstonedState(
      Map(storeId -> StorageDeviceState.StoreEntry(
        StorageDeviceState.StoreStatus.Initializing, None))))

    yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA)).map: _ =>
      recorded(host).storeLoadAttempts.size should be(before)
      // The guard entry is released, so later checks of this device still run. That release
      // is the actual regression: the old code held it for the life of the process.
      host.control.reconciler.activeDeviceChecks should not contain deviceA

  /** Places a copy of `sid` in outbound/ holding nothing else, which is what a transfer out leaves of the source's
   *  copy the moment it begins. */
  private def writeTransferringOutStore(deviceDir: os.Path, sid: StoreId = storeId): os.Path =
    CopyFixtures.placeCopy(deviceDir, sid, Phase.Outbound(""), configured = false)

  /** Whether the copy of `sid` on the device at `deviceDir` is Outbound (in outbound/) */
  private def outbound(deviceDir: os.Path, sid: StoreId): Boolean =
    CopyFixtures.phaseOf(deviceDir, sid).exists(_.isInstanceOf[Phase.Outbound])

  /** Stages a store that this host skipped at load time because its copy is in outbound/.
   *
   *  The copy is placed in outbound/ after construction and the copy registered by
   *  hand, as the device's load would have registered it. Writing them before construction would
   *  only add a recorded attempt, not the state under test.
   */
  private def stageOfflineTransferringOutStore(host: Host,
                                               deviceDir: os.Path,
                                               sids: StoreId*): List[os.Path] =
    val dirs = sids.map(sid => writeTransferringOutStore(deviceDir, sid)).toList
    placedCopies(host, loadedDevices(host)(deviceA), sids*)
    dirs

  atest("an abandoned transfer out's outbound copy is moved back to Live and the store loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)

    val List(storeDir) = stageOfflineTransferringOutStore(host, deviceDir, storeId)
    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)

    // Active with no transferDevice: the destination was declared failed mid-flight and the
    // source's entry has been put back. Nothing will ever move the copy out of outbound/ on its own -- the
    // destination only deletes its own unpacked copy's, and a normal completion deletes the
    // whole source directory -- so without this pass the pool names a device whose local copy
    // stays offline through every restart, with the metadata reading entirely healthy.
    armed.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))))

    yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA)).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      host.control.reconciler.activeDeviceChecks should not contain deviceA

      // Both representations of "not served" have to go. The outbound/ location is the one that survives a
      // restart, so leaving it would make the repair last only until the process bounced.
      outbound(deviceDir, storeId) should be(false)

      // And the load goes back through tryLoadStore rather than a parallel path, which is what
      // takes the copy from offline to served in production. The recording override loads
      // nothing, so this attempt is the assertion available here.
      // Loaded from the live/ path it was moved back to (T7)
      storeDir / os.up should be(deviceDir / CopyLayout.OutboundDirectory)
      recorded(host).storeLoadAttempts.toList.drop(before) should be(
        List((deviceA, CopyLayout.path(deviceDir, storeId, CopyFixtures.copyIdOf(storeDir), Phase.Live))))

  atest("a store whose transfer out is still outstanding stays in outbound/"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)

    val List(outDir, stagedDir) =
      stageOfflineTransferringOutStore(host, deviceDir, storeId, storeIdB)
    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)

    // The two states that mean a transfer is still outstanding and outbound/ is doing its job.
    // Only Active *and* no transferDevice says the transfer is over and was abandoned.
    armed.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(
            StorageDeviceState.StoreStatus.TransferringOut, Some(deviceB)),
          storeIdB -> StorageDeviceState.StoreEntry(
            StorageDeviceState.StoreStatus.Active, Some(deviceB)))))

    yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA)).map: _ =>
      // yieldUntil gives up silently, so assert the condition it waited on.
      host.control.reconciler.activeDeviceChecks should not contain deviceA

      outbound(deviceDir, storeId) should be(true)
      outbound(deviceDir, storeIdB) should be(true)
      recorded(host).storeLoadAttempts.size should be(before)

  /** Zeroes both of `deviceId`'s ids in the storage-devices tree, exactly as
   *  FailedStorageDeviceDurableTask's step 1 does, without running the task. */
  private def tombstoneDevice(deviceId: StorageDeviceId): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStorageDevicePointer(deviceId)
        kvos <- client.read(ptr)
      yield
        val tombstoned = StorageDeviceState(kvos).copy(
          hostId = fixed_ids.FailedHostId,
          storageDeviceId = fixed_ids.FailedStorageDeviceId,
          status = StorageDeviceState.DeviceStatus.Failed)
        tx.update(ptr, None, None,
          List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision)),
          List(Insert(StorageDeviceState.StateKey, tombstoned.encode())))

  /** Waits for `condition` by alternating yields with transaction drains.
   *
   *  yieldUntil alone is enough for work that is already queued on the test's ExecutionContext,
   *  but the post-transfer path runs a real transaction, and those only make progress while
   *  waitForTransactionsToComplete is pumping the host.s event queue.
   *
   *  Gives up silently after `rounds`, for the same reason yieldUntil does: the caller's own
   *  assertion reports what went wrong far better than a timeout would. Callers MUST assert.
   */
  /** Pumps until `condition`: for `rounds` rounds when given, otherwise until it holds or 20 s pass (a count of
   *  rounds alone gives up early on a loaded machine, where each round's real-time hops take longer). Each round
   *  drains `drain`, so an event that arrives after a drain (a tree lookup's result, posted once its read returns)
   *  is run by the next one rather than left at the FIFO's head, where the copy jobs' runner stops. Callers assert
   *  what they waited on */
  private def pumpUntil(condition: => Boolean, rounds: Int = -1, drain: List[Host] = Nil): Future[Unit] =
    given ExecutionContext = executionContext
    val deadline = System.nanoTime() + 20_000_000_000L
    def loop(left: Int): Future[Unit] =
      if condition || left == 0 || (left < 0 && System.nanoTime() > deadline) then
        Future.unit
      else
        drain.foreach(_.testingOnlyHandleEvents())
        for
          _ <- yieldUntil(condition, 20)
          _ <- waitForTransactionsToComplete()
          _ <- loop(left - 1)
        yield ()
    loop(rounds)

  atest("a transfer finishing after its source was drained is discarded, not loaded"):
    given ExecutionContext = executionContext

    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)

    val sourceId = StorageDeviceId.BootstrapStorageDeviceId
    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      _ = checkAllNow(host)
      _ <- pumpUntil(transfers.startedTransfersIn.contains(movingStore))
      _ = transfers.startedTransfersIn should contain(movingStore)

      // What the source's drain leaves behind: the store is gone from the source's map and the
      // pool names a device other than the destination. Done by hand, as the pool is left
      // naming the source and only its entry is dropped, which is all this method can see.
      _ <- client.transactUntilSuccessful: tx =>
        for
          ptr <- client.getStorageDevicePointer(sourceId)
          kvos <- client.read(ptr)
        yield
          tx.update(ptr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey,
              kvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey,
              StorageDeviceState(kvos).removeStore(movingStore).encode())))
      _ <- waitForTransactionsToComplete()

      _ = transfers.finishTransferIn(movingStore)
      _ <- pumpUntil(recorded(host).transferOutcomes.contains(movingStore))
      _ <- pumpUntil(!CopyFixtures.copyPath(deviceDir, movingStore).isDefined)

      dest <- client.getStorageDeviceState(net.secondDeviceId)
      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      recorded(host).transferOutcomes.get(movingStore) should be(Some(DeviceMetadata.TransferOutcome.Aborted))
      poolState.stores(movingStore.poolIndex).storageDeviceId should not be(net.secondDeviceId)
      dest.stores.contains(movingStore) should be(false)
      CopyFixtures.copyPath(deviceDir, movingStore).isDefined should be(false)

  atest("a transfer arriving on a tombstoned destination is discarded, not loaded"):
    given ExecutionContext = executionContext

    // This host owns the transfer's destination, which the operator is about to declare dead.
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)

    val sourceId = StorageDeviceId.BootstrapStorageDeviceId
    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    // Where Host promotes the staged copy once the bytes "arrive": an unpacked store directory
    // moved out of outbound/, so tryLoadStore would happily load it. It appears only
    // on completion, which keeps it out of the construction scan.

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()

      // Source goes TransferringOut, destination TransferringIn, pool still names the source.
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      // The destination host's own poll is what starts the receiving half. Driving it through
      // the device check rather than calling startStoreTransferIn directly is the point of the
      // test: the round-3 fix was tested through a seam that skipped this path entirely.
      _ = checkAllNow(host)
      _ <- pumpUntil(transfers.startedTransfersIn.contains(movingStore))
      _ = transfers.startedTransfersIn should contain(movingStore)

      // The operator declares the destination dead while the bytes are still moving.
      _ <- tombstoneDevice(net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      // Everything captured from here on belongs to the completion path.
      _ = net.takeCapturedHostMessages()
      _ = transfers.finishTransferIn(movingStore)

      // Not awaited: the pre-fix hazard in this area is a Future that never completes, and
      // awaiting one would hang the suite rather than fail it.
      _ <- pumpUntil(recorded(host).transferOutcomes.contains(movingStore))
      _ <- pumpUntil(!CopyFixtures.copyPath(deviceDir, movingStore).isDefined)

      nudges = net.takeCapturedHostMessages().collect:
        case m: CheckStorageDevice => m

      source <- client.getStorageDeviceState(sourceId)
      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      // pumpUntil gives up silently, so assert what it waited on.
      recorded(host).transferOutcomes.get(movingStore) should be(
        Some(DeviceMetadata.TransferOutcome.SourceRestored))

      // The metadata half, from round 3: the pool keeps naming the source and the source's
      // entry goes back to Active.
      poolState.stores(movingStore.poolIndex).storageDeviceId should be(sourceId)
      source.stores(movingStore).status should be(StorageDeviceState.StoreStatus.Active)

      // The disk half. Loading the arrived copy would put a live store on a device the metadata
      // has just decided must not own it, with nothing to reclaim it: the deleted-stores pass
      // only considers offline copies, and reconcileDeviceState ignores a failed device outright.
      // Same host as the source and it would replace the source's entry in `stores`, silently
      // discarding every update applied to it.
      recorded(host).loadStoreByIdRequests.toList should be(Nil)

      // And the directory goes too, or the next restart's scan loads exactly what this refused.
      CopyFixtures.copyPath(deviceDir, movingStore).isDefined should be(false)
      // Gone from staging as well, so the absence above is the promoted copy being discarded
      // rather than a copy that was never moved into place.
      os.exists(deviceDir / StoreTransfer.StagingDirectory / movingStore.directoryName) should be(false)

      // This runs on the destination host, so the source is a different Host and reads
      // nothing of the restore above. Its copy stays offline in outbound/
      // while the pool names it, so without the nudge the slice answers nothing until that
      // host's next poll -- up to Main.CheckStorageDevicesPeriod later.
      nudges should contain(
        CheckStorageDevice(HostId.BootstrapHostId, client.clientId, sourceId))

  atest("a transfer arriving on a healthy destination is loaded"):
    given ExecutionContext = executionContext

    // The other half of the same decision. Without this, a fix that simply never loaded an
    // arrived store would pass the test above.
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)

    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      _ = checkAllNow(host)
      _ <- pumpUntil(transfers.startedTransfersIn.contains(movingStore))
      _ = transfers.startedTransfersIn should contain(movingStore)

      _ = transfers.finishTransferIn(movingStore)
      // The outcome is recorded before the move to Live (a lane job) applies and asks for the load
      _ <- pumpUntil(recorded(host).transferOutcomes.contains(movingStore) &&
                     recorded(host).loadStoreByIdRequests.nonEmpty, drain = List(host))

      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      recorded(host).transferOutcomes.get(movingStore) should be(
        Some(DeviceMetadata.TransferOutcome.PoolRepointed))

      poolState.stores(movingStore.poolIndex).storageDeviceId should be(net.secondDeviceId)
      recorded(host).loadStoreByIdRequests.toList should be(List((net.secondDeviceId, movingStore)))
      CopyFixtures.copyPath(deviceDir, movingStore).isDefined should be(true)

  atest("a committed transfer broadcasts StoreMoved with the new host and the pool config's timestamp"):
    given ExecutionContext = executionContext

    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)

    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      _ = checkAllNow(host)
      _ <- pumpUntil(transfers.startedTransfersIn.contains(movingStore))
      _ = net.takeCapturedGossip()
      _ = transfers.finishTransferIn(movingStore)
      _ <- pumpUntil(recorded(host).transferOutcomes.contains(movingStore))
      _ <- pumpUntil(net.capturedGossip.exists:
        case m: StoreMoved => m.storeId == movingStore
        case _ => false)
      (poolState, poolTimestamp) <- client.getStoragePoolStateAndTimestamp(movingStore.poolId)
    yield
      recorded(host).transferOutcomes.get(movingStore) should be(Some(DeviceMetadata.TransferOutcome.PoolRepointed))
      poolState.stores(movingStore.poolIndex).hostId should be(host.hostId)
      val gossip = net.takeCapturedGossip()
      gossip should have size 1
      gossip.collect { case m: StoreMoved => (m.storeId, m.hostId, m.timestamp) } should be(
        List((movingStore, host.hostId, poolTimestamp)))

  /** A host owning the transfer destination, with the receiving half of a transfer of
   *  `movingStore` already begun through the device check, exactly as the two tests above
   *  drive it. */
  private case class TransferInStarted(hostRoot: os.Path,
                                       deviceDir: os.Path,
                                       host: Host,
                                       transfers: StagedTransferService,
                                       movingStore: StoreId)

  private def startTransferIn(): Future[TransferInStarted] =
    given ExecutionContext = executionContext

    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)
    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      _ = checkAllNow(host)
      _ <- pumpUntil(startTransferSent(transfers, movingStore, 1))
    yield
      // pumpUntil gives up silently, so assert what it waited on.
      startTransferSent(transfers, movingStore, 1) should be(true)
      TransferInStarted(hostRoot, deviceDir, host, transfers, movingStore)

  /** True once the `attempt`th beginTransferIn for `sid` has been made and the StartStoreTransfer
   *  for it captured. The service records the call before Host sends the message, so waiting on
   *  the call alone would let a test drain the captured messages before the send. Peeks rather
   *  than drains. */
  private def startTransferSent(transfers: StagedTransferService, sid: StoreId, attempt: Int): Boolean =
    val attempts = transfers.transfersIn.filter(_._1 == sid)
    attempts.size >= attempt && net.synchronized(net.capturedHostMessages).exists:
      case m: StartStoreTransfer => m.storeId == sid && m.transferUUID == attempts(attempt - 1)._2
      case _ => false

  /** Drains the captured host messages and returns the StartStoreTransfers for `sid`. */
  private def takeStartTransfers(sid: StoreId): List[StartStoreTransfer] =
    net.takeCapturedHostMessages().collect:
      case m: StartStoreTransfer if m.storeId == sid => m

  atest("transfer in stages under the transferring-in directory, in its attempt's own directory"):
    given ExecutionContext = executionContext

    startTransferIn().map: t =>
      t.transfers.transfersIn.map(_._3) should be(
        t.transfers.transfersIn.map(a => t.deviceDir / "transferring-in" / a._2.toString))

  atest("successful transfer in promotes the staged store into arrived and moves it live"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = t.transfers.finishTransferIn(t.movingStore)
      // The pool update's outcome is recorded before its move to Live, a lane job its apply submits, has run
      _ <- pumpUntil(recorded(t.host).transferOutcomes.contains(t.movingStore) &&
                     CopyFixtures.phaseOf(t.deviceDir, t.movingStore).contains(Phase.Live), drain = List(t.host))
    yield
      val dirName = t.movingStore.directoryName

      recorded(t.host).transferOutcomes.get(t.movingStore) should be(
        Some(DeviceMetadata.TransferOutcome.PoolRepointed))
      CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(defined)
      // Left in place, a copy left in arrived/ would keep the promoted store offline on every restart.
      CopyFixtures.phaseOf(t.deviceDir, t.movingStore) should be(Some(Phase.Live))
      os.exists(t.deviceDir / "transferring-in" / dirName) should be(false)

  atest("a transferred copy with an unusable CRL save file is not promoted and the transfer restarts"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = t.transfers.finishTransferIn(t.movingStore, crlValid = false)
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.contains(t.movingStore))
    yield
      val dirName = t.movingStore.directoryName
      // The source still holds the state, so the attempt is retried rather than installed.
      t.host.control.transfers.transferInRetries.keySet should contain(t.movingStore)
      recorded(t.host).transferOutcomes.get(t.movingStore) should be(None)
      CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(None)
      os.exists(t.deviceDir / "transferring-in" / dirName) should be(false)

  atest("StartStoreTransfer carries the UUID registered with the service"):
    given ExecutionContext = executionContext

    startTransferIn().map: t =>
      val sent = takeStartTransfers(t.movingStore)
      val List((_, registered, _)) = t.transfers.transfersIn.toList: @unchecked

      sent should not be empty
      sent.map(_.transferUUID).toSet should be(Set(registered))

  atest("failed transfer in restarts with a fresh UUID"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      first = takeStartTransfers(t.movingStore).last
      _ = t.transfers.failTransferIn(t.movingStore)
      // The restart waits out a delay that never elapses under NoBackgroundTaskManager, so fire it
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.contains(t.movingStore))
      _ = retryTransferIns(t.host)
      _ <- pumpUntil(startTransferSent(t.transfers, t.movingStore, 2))
    yield
      val attempts = t.transfers.transfersIn
      attempts.size should be(2)
      val retryUUID = attempts(1)._2
      retryUUID should not be attempts(0)._2
      first.transferUUID should be(attempts(0)._2)

      val newest = takeStartTransfers(t.movingStore).last
      newest.transferUUID should be(retryUUID)
      newest.timestamp > first.timestamp should be(true)

      // The retry's message replaced the failed attempt's in the retransmit set, so the old
      // UUID is never sent again.
      t.host.control.transfers.retransmitPendingStarts(force = true)
      takeStartTransfers(t.movingStore).map(_.transferUUID) should be(List(retryUUID))

  atest("retransmit stops once the transfer in completes"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = takeStartTransfers(t.movingStore)

      // Pins the forced retransmit itself, so the empty result below is not vacuous.
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
      beforeCompletion = takeStartTransfers(t.movingStore)

      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(recorded(t.host).transferOutcomes.contains(t.movingStore))
      _ = takeStartTransfers(t.movingStore)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
    yield
      beforeCompletion.size should be(1)
      recorded(t.host).transferOutcomes.contains(t.movingStore) should be(true)
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("failed transfer in waits before restarting"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = takeStartTransfers(t.movingStore)
      _ = t.transfers.failTransferIn(t.movingStore)
      _ <- pumpUntil(startTransferSent(t.transfers, t.movingStore, 2), rounds = 3)

      // A device check during the wait must not start a parallel attempt either
      _ = checkAllNow(t.host)
      _ <- pumpUntil(startTransferSent(t.transfers, t.movingStore, 2), rounds = 3)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
    yield
      t.transfers.transfersIn.size should be(1)
      t.host.control.transfers.receiving.keySet should contain(t.movingStore)
      t.host.control.transfers.transferInRetries.keySet should contain(t.movingStore)
      // The failed attempt's request is no longer retransmitted while the retry waits
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("transfer in stays registered until the metadata outcome is handled"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      gate = recorded(t.host).holdTransferOutcomes()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
      promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
      heldTransferringIn = t.host.control.transfers.receiving.keySet

      // With the outcome still pending, a device check must neither start a second attempt nor
      // (once promoted) report the arrived copy as a conflicting store directory
      _ = checkAllNow(t.host)
      _ <- pumpUntil(t.transfers.transfersIn.size > 1, rounds = 3)
      attemptsWhileHeld = t.transfers.transfersIn.size

      _ = gate.success(())
      _ <- pumpUntil(recorded(t.host).transferOutcomes.contains(t.movingStore) &&
                     !t.host.control.transfers.receiving.keySet.contains(t.movingStore))
    yield
      promoted / os.up should be(t.deviceDir / CopyLayout.ArrivedDirectory)
      CopyFixtures.phaseOf(t.deviceDir, t.movingStore) should be(Some(Phase.Live))
      heldTransferringIn should contain(t.movingStore)
      attemptsWhileHeld should be(1)
      recorded(t.host).transferOutcomes.get(t.movingStore) should be(Some(DeviceMetadata.TransferOutcome.PoolRepointed))
      recorded(t.host).loadStoreByIdRequests.toList should be(List((net.secondDeviceId, t.movingStore)))
      t.host.control.transfers.receiving.keySet should not contain t.movingStore

  /** Removes `sid`'s entry from `deviceId` in the storage-devices tree, as an abandon running
   *  elsewhere would, without this host's own abandon path. */
  private def removeDeviceEntry(deviceId: StorageDeviceId, sid: StoreId): Future[Unit] =
    given ExecutionContext = executionContext
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStorageDevicePointer(deviceId)
        kvos <- client.read(ptr)
      yield
        tx.update(ptr, None, None,
          List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision)),
          List(Insert(StorageDeviceState.StateKey, StorageDeviceState(kvos).removeStore(sid).encode())))

  atest("an abandoned transfer in is cancelled and no longer retransmitted"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      List((_, registered, _)) = t.transfers.transfersIn.toList: @unchecked

      // The source dies mid-transfer; the destination's next device check abandons the entry.
      _ <- tombstoneDevice(StorageDeviceId.BootstrapStorageDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))
      // The cancellation fails the attempt's future, which must not schedule a restart.
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.nonEmpty, rounds = 3)

      _ = takeStartTransfers(t.movingStore)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
      dest <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      dest.stores.contains(t.movingStore) should be(false)
      t.host.control.transfers.receiving.keySet should not contain t.movingStore
      t.transfers.cancelledTransfersIn should be(Vector((t.movingStore, registered)))
      t.host.control.transfers.transferInRetries.keySet should be(Set())
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("a transfer in to another device of the same host replaces an aborted attempt at once"):
    given ExecutionContext = executionContext

    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val deviceDirB = writeDevice(hostRoot, "dev1", net.thirdDeviceId)
    val transfers = new StagedTransferService
    val host = newHost(hostRoot, transferService = transfers)
    val store = StoreId(PoolId.BootstrapPoolId, 1)

    for
      _ <- net.createSecondDevice()
      _ <- net.createThirdDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(store, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(host)
      _ <- pumpUntil(startTransferSent(transfers, store, 1))

      // Aborted and retried to the host's other device. Only the new destination is checked, as
      // when its nudge arrives ahead of the first device's poll.
      _ <- client.abortStoreTransfer(store)
      _ <- client.transferStore(store, net.thirdDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = nudgeNow(host, 
            CheckStorageDevice(HostId.BootstrapHostId, client.clientId, net.thirdDeviceId))
      _ <- pumpUntil(startTransferSent(transfers, store, 2))
    yield
      startTransferSent(transfers, store, 2) should be(true)
      transfers.cancelledTransfersIn.map(_._1) should be(Vector(store))
      transfers.transfersIn.last._3 should be(deviceDirB / "transferring-in" / transfers.transfersIn.last._2.toString)

  atest("an abandon during the retry delay cancels the retry and the staged copy"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = t.transfers.failTransferIn(t.movingStore)
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.contains(t.movingStore))
      // The failed attempt's staging, as if its removal had failed: the abandon removes it with the attempt
      staged = StoreTransfers.stagingOf(t.deviceDir, t.transfers.transfersIn.last._2) / t.movingStore.directoryName
      _ = os.makeDir.all(staged)

      _ <- tombstoneDevice(StorageDeviceId.BootstrapStorageDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))

      _ = retryTransferIns(t.host)
      _ <- pumpUntil(t.transfers.transfersIn.size > 1, rounds = 3)
      _ = takeStartTransfers(t.movingStore)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
    yield
      t.host.control.transfers.receiving.keySet should not contain t.movingStore
      t.host.control.transfers.transferInRetries.keySet should be(Set())
      t.transfers.transfersIn.size should be(1)
      os.exists(staged) should be(false)
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("a transfer-in retry gives up once the destination no longer records the transfer"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = t.transfers.failTransferIn(t.movingStore)
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.contains(t.movingStore))

      // Removed behind this host's back, so only the retry's own re-read can notice.
      _ <- removeDeviceEntry(net.secondDeviceId, t.movingStore)
      _ <- waitForTransactionsToComplete()
      _ = takeStartTransfers(t.movingStore)
      _ = retryTransferIns(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))
    yield
      t.host.control.transfers.receiving.keySet should not contain t.movingStore
      t.host.control.transfers.transferInRetries.keySet should be(Set())
      t.transfers.transfersIn.size should be(1)
      takeStartTransfers(t.movingStore) should be(Nil)

  // An abort (AspenClient.abortStoreTransfer) sends no host message: it flips the source back to
  // Active and removes the destination's TransferringIn entry, and each host learns of it only
  // from its own device check.

  atest("an aborted transfer in is cancelled on the next device check"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      List((_, registered, _)) = t.transfers.transfersIn.toList: @unchecked

      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))
      // The cancellation fails the attempt's future, which must not schedule a restart.
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.nonEmpty, rounds = 3)

      _ = takeStartTransfers(t.movingStore)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
    yield
      t.host.control.transfers.receiving.keySet should not contain t.movingStore
      t.transfers.cancelledTransfersIn should be(Vector((t.movingStore, registered)))
      t.host.control.transfers.transferInRetries.keySet should be(Set())
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("an abort during the retry delay cancels the retry and the staged copy"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = t.transfers.failTransferIn(t.movingStore)
      _ <- pumpUntil(t.host.control.transfers.transferInRetries.keySet.contains(t.movingStore))
      // The failed attempt's staging, as if its removal had failed: the abort removes it with the attempt
      staged = StoreTransfers.stagingOf(t.deviceDir, t.transfers.transfersIn.last._2) / t.movingStore.directoryName
      _ = os.makeDir.all(staged)

      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))

      _ = retryTransferIns(t.host)
      _ <- pumpUntil(t.transfers.transfersIn.size > 1, rounds = 3)
      _ = takeStartTransfers(t.movingStore)
      _ = t.host.control.transfers.retransmitPendingStarts(force = true)
    yield
      t.host.control.transfers.receiving.keySet should not contain t.movingStore
      t.host.control.transfers.transferInRetries.keySet should be(Set())
      t.transfers.transfersIn.size should be(1)
      os.exists(staged) should be(false)
      takeStartTransfers(t.movingStore) should be(Nil)

  atest("a transfer whose bytes land after its abort is discarded, not recorded"):
    given ExecutionContext = executionContext

    val sourceId = StorageDeviceId.BootstrapStorageDeviceId

    for
      t <- startTransferIn()

      // The abort commits while the bytes are still moving, and the last of them arrive before
      // this host's next device check could cancel the attempt.
      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(recorded(t.host).transferOutcomes.contains(t.movingStore) &&
                     !t.host.control.transfers.receiving.keySet.contains(t.movingStore))
      _ <- pumpUntil(!CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)

      source <- client.getStorageDeviceState(sourceId)
      dest <- client.getStorageDeviceState(net.secondDeviceId)
      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      recorded(t.host).transferOutcomes.get(t.movingStore) should be(Some(DeviceMetadata.TransferOutcome.Aborted))

      // Recording it anyway would undo the abort: the pool repointed here, the source's entry
      // dropped, while the initiator believes the transfer never happened.
      poolState.stores(t.movingStore.poolIndex).storageDeviceId should be(sourceId)
      source.stores(t.movingStore) should be(
        StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))
      dest.stores.contains(t.movingStore) should be(false)

      recorded(t.host).loadStoreByIdRequests.toList should be(Nil)
      CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined should be(false)
      t.host.control.transfers.receiving.keySet should not contain t.movingStore

  atest("a store can be transferred again after its transfer was aborted"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.transfers.receiving.keySet.contains(t.movingStore))

      _ <- client.transferStore(t.movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(t.host)
      _ <- pumpUntil(startTransferSent(t.transfers, t.movingStore, 2))
      _ = t.transfers.finishTransferIn(t.movingStore)
      // The outcome is recorded before the move to Live (a lane job) applies and asks for the load
      _ <- pumpUntil(recorded(t.host).transferOutcomes.contains(t.movingStore) &&
                     recorded(t.host).loadStoreByIdRequests.nonEmpty, drain = List(t.host))

      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
      dest <- client.getStorageDeviceState(net.secondDeviceId)
    yield
      val attempts = t.transfers.transfersIn
      attempts.size should be(2)
      attempts(1)._2 should not be attempts(0)._2

      recorded(t.host).transferOutcomes.get(t.movingStore) should be(Some(DeviceMetadata.TransferOutcome.PoolRepointed))
      poolState.stores(t.movingStore.poolIndex).storageDeviceId should be(net.secondDeviceId)
      dest.stores.get(t.movingStore).map(_.status) should be(Some(StorageDeviceState.StoreStatus.Active))
      recorded(t.host).loadStoreByIdRequests.toList should be(List((net.secondDeviceId, t.movingStore)))

  atest("the source of an aborted transfer moves its copy back to Live and loads the store"):
    given ExecutionContext = executionContext

    // This host owns the transfer's source rather than its destination. The recording
    // tryLoadStore opens nothing, so it can sit on the bootstrap device alongside TestNetwork's
    // own stores.
    val hostRoot = newHostDir()
    val sourceId = StorageDeviceId.BootstrapStorageDeviceId
    val deviceDir = writeDevice(hostRoot, "dev0", sourceId)
    val host = newHost(hostRoot)
    // Offers are counted across checks: an offer opens the copy, as a real load does, so a later check (CopyDecision
    // Load) does not offer it again
    recorded(host).offersClaimOpening.set(true)
    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    // What startStoreTransferOut leaves behind once the destination asks for the store: the
    // directory marked and the store offline.
    val storeDir = CopyFixtures.placeCopy(deviceDir, movingStore, Phase.Outbound(""), configured = false)
    val local = loadedDevices(host)(sourceId)
    placedCopies(host, local, movingStore)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()

      // While the transfer is outstanding outbound/ is doing its job.
      _ = checkAllNow(host)
      _ <- pumpUntil(!host.control.reconciler.activeDeviceChecks.contains(sourceId))
      markedBeforeAbort = outbound(deviceDir, movingStore)
      before = recorded(host).storeLoadAttempts.size

      _ <- client.abortStoreTransfer(movingStore)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(host)
      _ <- pumpUntil(!outbound(deviceDir, movingStore) &&
                     !host.control.reconciler.activeDeviceChecks.contains(sourceId))
    yield
      markedBeforeAbort should be(true)
      outbound(deviceDir, movingStore) should be(false)
      storeDir / os.up should be(deviceDir / CopyLayout.OutboundDirectory)
      // Of the moving store: the bootstrap stores the recording host holds no copies of are declared missing, rebuilt
      // and loaded meanwhile (CopyDecision.Load), at whatever check reads the tree's entries for them
      recorded(host).storeLoadAttempts.toList.drop(before).filter((_, p) =>
        CopyLayout.parseName(p.last).exists(_._1 == movingStore)) should be(
        List((sourceId, CopyLayout.path(deviceDir, movingStore, CopyFixtures.copyIdOf(storeDir), Phase.Live))))

  /** A host owning the source of a transfer of `movingStore` whose send has begun through a real
   *  StartStoreTransfer: the store directory is marked and the StagedSendService is sending. */
  private case class TransferOutStarted(host: Host,
                                        sends: StagedSendService,
                                        deviceDir: os.Path,
                                        storeDir: os.Path,
                                        movingStore: StoreId,
                                        sourceId: StorageDeviceId)

  private def startTransferOut(): Future[TransferOutStarted] =
    given ExecutionContext = executionContext

    val hostRoot = newHostDir()
    val sourceId = StorageDeviceId.BootstrapStorageDeviceId
    val deviceDir = writeDevice(hostRoot, "dev0", sourceId)
    val sends = new StagedSendService
    val host = newHost(hostRoot, transferService = sends)
    // Offers are counted across checks: an offer opens the copy, as a real load does, so a later check (CopyDecision
    // Load) does not offer it again
    recorded(host).offersClaimOpening.set(true)
    val movingStore = StoreId(PoolId.BootstrapPoolId, 1)

    // The recording seams never load the store, so closeStore has nothing to close; its copy,
    // placed after the device's load, is registered by hand, offline as ShutdownStore leaves it. It has its config,
    // as every real copy does: without one, a check that reads its entry Active (the close's end checks the device)
    // would declare it missing and race its rebuild against its reinstatement.
    val storeDir = CopyFixtures.placeCopy(deviceDir, movingStore)
    val local = loadedDevices(host)(sourceId)
    placedCopies(host, local, movingStore)

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(movingStore, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = host.control.transfersOut.startOut(StartStoreTransfer(host.hostId, client.clientId,
            sourceId, movingStore, HLCTimestamp.now, UUID.randomUUID()))
      _ <- pumpUntil(sends.isTransferringOut(movingStore))
    yield
      sends.isTransferringOut(movingStore) should be(true)
      outbound(deviceDir, movingStore) should be(true)
      TransferOutStarted(host, sends, deviceDir, storeDir, movingStore, sourceId)

  atest("an abort during an active send reinstates the source once the send ends"):
    given ExecutionContext = executionContext

    for
      t <- startTransferOut()
      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()

      // The abort's nudge: the send is still running, so the copy stays in outbound/ for now.
      _ = checkAllNow(t.host)
      _ <- pumpUntil(!t.host.control.reconciler.activeDeviceChecks.contains(t.sourceId))
      markedWhileSending = outbound(t.deviceDir, t.movingStore)
      before = recorded(t.host).storeLoadAttempts.size

      // The destination cancels its receive and the send fails. Nothing else is sent to this
      // host, and the next periodic check is an hour away in production.
      _ = t.sends.endTransferOut(t.movingStore)
      _ = runDeviceRechecks(t.host)
      _ <- pumpUntil(!outbound(t.deviceDir, t.movingStore) &&
                     !t.host.control.reconciler.activeDeviceChecks.contains(t.sourceId))
    yield
      markedWhileSending should be(true)
      outbound(t.deviceDir, t.movingStore) should be(false)
      // Of the moving store: the bootstrap stores the recording host holds no copies of are declared missing and
      // rebuilt meanwhile, at whatever check reads the tree's entries for them (a close's end checks the device too)
      recorded(t.host).storeLoadAttempts.toList.drop(before).filter((_, p) =>
        CopyLayout.parseName(p.last).exists(_._1 == t.movingStore)) should be(List((t.sourceId, t.storeDir)))
      t.host.control.reconciler.scheduledDeviceRechecks should be(Set())

  atest("a send begun after the abort's check still reinstates the source"):
    given ExecutionContext = executionContext

    // startStoreTransferOut read TransferringOut before the abort committed and the abort's
    // nudge was handled before the copy was in outbound/, so no device check ever sees it there
    // alongside the Active entry. Only the re-check the send's start arranges does.
    for
      t <- startTransferOut()
      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()
      before = recorded(t.host).storeLoadAttempts.size
      scheduled = t.host.control.reconciler.scheduledDeviceRechecks

      _ = t.sends.endTransferOut(t.movingStore)
      _ = runDeviceRechecks(t.host)
      _ <- pumpUntil(!outbound(t.deviceDir, t.movingStore) &&
                     !t.host.control.reconciler.activeDeviceChecks.contains(t.sourceId))
    yield
      scheduled should be(Set(t.sourceId))
      outbound(t.deviceDir, t.movingStore) should be(false)
      // Of the moving store: the bootstrap stores the recording host holds no copies of are declared missing and
      // rebuilt meanwhile, at whatever check reads the tree's entries for them (a close's end checks the device too)
      recorded(t.host).storeLoadAttempts.toList.drop(before).filter((_, p) =>
        CopyLayout.parseName(p.last).exists(_._1 == t.movingStore)) should be(List((t.sourceId, t.storeDir)))

  atest("a send that is still running when its re-check fires is re-checked again"):
    given ExecutionContext = executionContext

    for
      t <- startTransferOut()
      _ <- client.abortStoreTransfer(t.movingStore)
      _ <- waitForTransactionsToComplete()

      _ = runDeviceRechecks(t.host)
      _ <- pumpUntil(!t.host.control.reconciler.activeDeviceChecks.contains(t.sourceId) &&
                     t.host.control.reconciler.scheduledDeviceRechecks.nonEmpty)
      markedWhileSending = outbound(t.deviceDir, t.movingStore)
      rescheduled = t.host.control.reconciler.scheduledDeviceRechecks

      _ = t.sends.endTransferOut(t.movingStore)
      _ = runDeviceRechecks(t.host)
      _ <- pumpUntil(!outbound(t.deviceDir, t.movingStore))
    yield
      markedWhileSending should be(true)
      rescheduled should be(Set(t.sourceId))
      outbound(t.deviceDir, t.movingStore) should be(false)

  atest("a normal transfer out is not re-checked once its first re-check finds it outstanding"):
    given ExecutionContext = executionContext

    for
      t <- startTransferOut()
      _ = runDeviceRechecks(t.host)
      _ <- pumpUntil(!t.host.control.reconciler.activeDeviceChecks.contains(t.sourceId), drain = List(t.host))
    yield
      t.host.control.reconciler.activeDeviceChecks should not contain t.sourceId
      t.host.control.reconciler.scheduledDeviceRechecks should be(Set())
      outbound(t.deviceDir, t.movingStore) should be(true)

  atest("a stale transfer staging directory is removed when its device loads"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val staged = deviceDir / StoreTransfer.StagingDirectory / storeId.directoryName
    os.makeDir.all(staged)
    os.write.over(staged / "partial", Array[Byte](1, 2, 3))

    val host = newHost(hostRoot)

    Future.successful:
      loadedDevices(host).keySet should be(Set(deviceA))
      os.exists(deviceDir / StoreTransfer.StagingDirectory) should be(false)

  atest("a destination crash after promotion resumes the pool update instead of loading the copy"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      // Holding the metadata step leaves the first host exactly where a crash after promotion
      // would: the copy is at its final path and the pool still names the source. Crash-only, so
      // the "restart" is simply a fresh Host over the same root; the held one never proceeds.
      _ = recorded(t.host).holdTransferOutcomes()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
      promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
      markedAtCrash = CopyFixtures.phaseOf(t.deviceDir, t.movingStore).exists(_.isInstanceOf[Phase.Arrived])
      poolAtCrash <- client.getStoragePoolState(PoolId.BootstrapPoolId)

      transfers2 = new StagedTransferService
      host2 = newHost(t.hostRoot, transferService = transfers2)
      _ = checkAllNow(host2)
      _ <- pumpUntil(recorded(host2).transferOutcomes.contains(t.movingStore) &&
                     !host2.control.transfers.receiving.keySet.contains(t.movingStore))

      poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
    yield
      markedAtCrash should be(true)
      poolAtCrash.stores(t.movingStore.poolIndex).storageDeviceId should not be net.secondDeviceId

      // The device check resumed the metadata step rather than refusing the existing directory
      // or shipping the store again.
      transfers2.transfersIn should be(Vector())
      recorded(host2).transferOutcomes.get(t.movingStore) should be(Some(DeviceMetadata.TransferOutcome.PoolRepointed))
      poolState.stores(t.movingStore.poolIndex).storageDeviceId should be(net.secondDeviceId)

      // Loaded only once the pool names this device, and it leaves arrived/ with it.
      recorded(host2).loadStoreByIdRequests.toList should be(List((net.secondDeviceId, t.movingStore)))
      CopyFixtures.phaseOf(t.deviceDir, t.movingStore).exists(_.isInstanceOf[Phase.Arrived]) should be(false)
      // It came from another host, whose clock may lead this one's: its load floor takes the cross-host margin
      promoted / os.up should be(t.deviceDir / CopyLayout.ArrivedDirectory)
      os.exists(CopyFixtures.copyPath(t.deviceDir, t.movingStore).get / StoreLoader.ArrivedAtFile) should be(true)

  atest("a promoted copy left by a different transfer is discarded and the store shipped again"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = recorded(t.host).holdTransferOutcomes()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
      promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
      // As if the arrived copy came from an earlier transfer that was aborted: the current
      // TransferringIn entry carries a different transfer id.
      _ = CopyFixtures.markCopy(t.deviceDir, t.movingStore, Phase.Arrived(java.util.UUID.randomUUID().toString))

      transfers2 = new StagedTransferService
      host2 = newHost(t.hostRoot, transferService = transfers2)
      _ = checkAllNow(host2)
      _ <- pumpUntil(transfers2.transfersIn.nonEmpty)
    yield
      transfers2.transfersIn.size should be(1)
      CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(None)
      recorded(host2).transferOutcomes.get(t.movingStore) should be(None)

  // SL-W24, under P6: an arrived copy's phase-param.arrived names the transfer it belongs to. One that cannot be read
  // leaves its device unloaded (nothing discarded, resumed or shipped) until a scan can read it
  atest("a promoted copy whose phase-param cannot be read leaves its device unloaded until it reads (SL-W24)"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = recorded(t.host).holdTransferOutcomes()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
      promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
      param = promoted / CopyLayout.paramFile(Phase.Arrived("")).get
      // The parameter's stat succeeds and its read fails (EACCES): it says nothing of which transfer the copy belongs to
      _ = os.perms.set(param, "---------")

      transfers2 = new StagedTransferService
      host2 = newHost(t.hostRoot, transferService = transfers2)
      _ = checkAllNow(host2)
      _ <- pumpUntil(false, rounds = 5)
      loadedWhileUnreadable = loadedDevices(host2).contains(net.secondDeviceId)
      keptWhileUnreadable = os.isDir(promoted)
      shippedWhileUnreadable = transfers2.transfersIn.nonEmpty
      outcomeWhileUnreadable = recorded(host2).transferOutcomes.get(t.movingStore)
      _ = os.perms.set(param, "rw-------")
      _ = discoverNow(host2)
      _ = checkAllNow(host2)
      _ <- pumpUntil(recorded(host2).transferOutcomes.contains(t.movingStore))
    yield
      loadedWhileUnreadable should be(false)
      keptWhileUnreadable should be(true)
      shippedWhileUnreadable should be(false)
      outcomeWhileUnreadable should be(None)
      transfers2.transfersIn should be(Vector())
      recorded(host2).transferOutcomes.get(t.movingStore) should be(Some(DeviceMetadata.TransferOutcome.PoolRepointed))

  // SL-W12: a promoted copy found lost before its pool update commits (moved to lost/ by a CRL loss
  // declaration, or its save file damaged since promotion) is not repointed while the source still holds the state
  for (lost, damage) <- List[(String, (os.Path, StoreId) => Unit)](
        "in lost/" -> ((d, s) => CopyFixtures.markCopy(d, s, Phase.Lost): Unit),
        "with a damaged crl_save.log" -> ((d, s) =>
          os.write.over(Backend.crlSaveFile(CopyFixtures.copyPath(d, s).get), Array[Byte](1, 2, 3))))
  do
    atest(s"a promoted copy $lost is discarded on resume and the store shipped again (SL-W12)"):
      given ExecutionContext = executionContext

      for
        t <- startTransferIn()
        _ = recorded(t.host).holdTransferOutcomes()
        _ = t.transfers.finishTransferIn(t.movingStore)
        _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
        promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
        _ = damage(t.deviceDir, t.movingStore)

        transfers2 = new StagedTransferService
        host2 = newHost(t.hostRoot, transferService = transfers2)
        _ = checkAllNow(host2)
        _ <- pumpUntil(transfers2.transfersIn.nonEmpty)
        poolState <- client.getStoragePoolState(PoolId.BootstrapPoolId)
      yield
        transfers2.transfersIn.size should be(1)
        CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(None)
        recorded(host2).transferOutcomes.get(t.movingStore) should be(None)
        poolState.stores(t.movingStore.poolIndex).storageDeviceId should not be net.secondDeviceId

  // An arrived copy found lost (moved to lost/ from arrived/) is retired like any lost copy,
  // not deleted.
  for (what, mark) <- List[(String, (os.Path, StoreId, os.Path) => Unit)](
        "in lost/" -> ((dev, s, _) => CopyFixtures.markCopy(dev, s, Phase.Lost): Unit))
  do
    atest(s"a promoted copy $what is retired on resume and the store shipped again"):
      given ExecutionContext = executionContext

      for
        t <- startTransferIn()
        _ = recorded(t.host).holdTransferOutcomes()
        _ = t.transfers.finishTransferIn(t.movingStore)
        _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
        promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
        _ = mark(t.deviceDir, t.movingStore, promoted)

        transfers2 = new StagedTransferService
        host2 = newHost(t.hostRoot, transferService = transfers2)
        _ = checkAllNow(host2)
        _ <- pumpUntil(transfers2.transfersIn.nonEmpty)
      yield
        transfers2.transfersIn.size should be(1)
        CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(None)
        os.list(t.deviceDir / RebuildingStore.PendingDeleteDirectory).toList should be(
          CopyFixtures.retiredCopies(t.deviceDir, t.movingStore))
        CopyFixtures.retiredCopies(t.deviceDir, t.movingStore) should have size 1

  // A promoted copy moved to outbound/ (a store transferred back onto its old source before that device's Deleted
  // Stores pass ran): its entry is still TransferringIn, so nothing else clears
  // it. It was refused forever as "store path already exists"; now it is retired and the store shipped again
  atest("an outbound copy at a transfer in's path is retired on resume and the store shipped again"):
    given ExecutionContext = executionContext

    for
      t <- startTransferIn()
      _ = recorded(t.host).holdTransferOutcomes()
      _ = t.transfers.finishTransferIn(t.movingStore)
      _ <- pumpUntil(CopyFixtures.copyPath(t.deviceDir, t.movingStore).isDefined)
      promoted = CopyFixtures.copyPath(t.deviceDir, t.movingStore).get
      _ = CopyFixtures.markCopy(t.deviceDir, t.movingStore, Phase.Outbound(""))

      transfers2 = new StagedTransferService
      host2 = newHost(t.hostRoot, transferService = transfers2)
      _ = checkAllNow(host2)
      _ <- pumpUntil(transfers2.transfersIn.nonEmpty)
    yield
      transfers2.transfersIn.size should be(1)
      CopyFixtures.copyPath(t.deviceDir, t.movingStore) should be(None)
      os.list(t.deviceDir / RebuildingStore.PendingDeleteDirectory).toList should be(
        CopyFixtures.retiredCopies(t.deviceDir, t.movingStore))
      CopyFixtures.retiredCopies(t.deviceDir, t.movingStore) should have size 1

  // rebuild-process FS17: a copy an earlier tenancy left at the store's path (a finished rebuild awaiting its flip, a
  // lost copy), the store having since been re-placed away and transferred back
  // A copy in outbound/ (a store transferred back onto its old source before that device's Deleted Stores
  // pass ran) is never the owner's either: retired, where it was once refused forever
  for (marker, phase) <- List(("rebuilt", Phase.Rebuilt("")), ("parked", Phase.Parked), ("lost", Phase.Lost),
                              ("outbound", Phase.Outbound(""))) do
    atest(s"a transfer in over an earlier tenancy's $marker copy retires the copy and starts"):
      given ExecutionContext = executionContext

      val hostRoot = newHostDir()
      val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
      val movingStore = StoreId(PoolId.BootstrapPoolId, 1)
      val earlier = writeStoreDir(deviceDir, movingStore)
      CopyFixtures.markCopy(deviceDir, movingStore, phase)
      val transfers = new StagedTransferService
      val host = newHost(hostRoot, transferService = transfers)

      for
        _ <- net.createSecondDevice()
        _ <- waitForTransactionsToComplete()
        _ <- client.transferStore(movingStore, net.secondDeviceId)
        _ <- waitForTransactionsToComplete()

        _ = checkAllNow(host)
        _ <- pumpUntil(startTransferSent(transfers, movingStore, 1))
      yield
        startTransferSent(transfers, movingStore, 1) should be(true)
        CopyFixtures.copyPath(deviceDir, movingStore) should be(None)
        // Retired, not deleted: kept with its CRL state until the store is Active on its owner device
        val retired = os.list(deviceDir / RebuildingStore.PendingDeleteDirectory).toList
        retired should be(CopyFixtures.retiredCopies(deviceDir, movingStore))
        retired should have size 1
        os.exists(retired.head / RebuildingStore.LostCrlStateFile) should be(true)
        host.control.transfers.receiving.keySet should be(Set(movingStore))

  // rebuild-process FS17, for a transfer between two devices of one host: the source is served here until the
  // StartStoreTransfer the destination sends once its path is clear, so the retire waits only for a copy served from
  // the destination's own path
  for (marker, phase) <- List(("rebuilt", Phase.Rebuilt("")), ("lost", Phase.Lost)) do
    atest(s"a transfer in over an earlier tenancy's $marker copy, its source served on another device here, starts"):
      given ExecutionContext = executionContext

      val hostRoot = newHostDir()
      val deviceDir = writeDevice(hostRoot, "dev0", net.secondDeviceId)
      val movingStore = StoreId(PoolId.BootstrapPoolId, 1)
      val earlier = writeStoreDir(deviceDir, movingStore)
      CopyFixtures.markCopy(deviceDir, movingStore, phase)
      val transfers = new StagedTransferService
      val host = newHost(hostRoot, transferService = transfers)
      installServedElsewhere(host, movingStore)

      for
        _ <- net.createSecondDevice()
        _ <- waitForTransactionsToComplete()
        _ <- pumpUntil(loadedDevices(host).contains(net.secondDeviceId))
        local = loadedDevices(host)(net.secondDeviceId)

        // A scan of the destination device offers the marked copy: it is kept offline there without silencing the
        // store served from the other device
        _ = host.control.loader.tryLoadStore(local, earlier)
        markedOffline = offlineCopies(host, local).contains(movingStore)
        routerOfflineAfterScan = host.control.router.isOffline(movingStore)
        // Whatever the offer queued on the lane runs, in FIFO order, before the copy's later jobs' results
        _ = runLoadReads(host)

        _ <- client.transferStore(movingStore, net.secondDeviceId)
        _ <- waitForTransactionsToComplete()
        _ = checkAllNow(host)
        _ <- pumpUntil(startTransferSent(transfers, movingStore, 1))
      yield
        markedOffline should be(true)
        routerOfflineAfterScan should be(false)
        startTransferSent(transfers, movingStore, 1) should be(true)
        CopyFixtures.copyPath(deviceDir, movingStore) should be(None)
        os.list(deviceDir / RebuildingStore.PendingDeleteDirectory).toList should be(
          CopyFixtures.retiredCopies(deviceDir, movingStore))
        CopyFixtures.retiredCopies(deviceDir, movingStore) should have size 1
        host.control.router.get(movingStore).isDefined should be(true)
        host.control.router.isOffline(movingStore) should be(false)
        host.control.currentView.repairable should contain(movingStore)

  atest("a store in arrived/ is not loaded at startup"):
    // A real Host rather than one with the recording tryLoadStore seam, which records every
    // candidate and reads no phase.
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    os.makeDir.all(CrashRecoveryLog.deviceCrlDir(deviceDir))
    val storeDir = CopyFixtures.freshCopyPath(deviceDir, storeId)
    DefaultBackendOpener.createStore(StoreConfig(storeId, StoreConfig.RocksDB(None), None, io.github.aspen_ddp.aspen.common.ida.Replication(3, 2)), storeDir,
      storeDir / os.up / os.up / StoreCreation.CreatingDirectory)
    val arrivedDir = CopyFixtures.markCopy(deviceDir, storeId, Phase.Arrived(""))
    val filesBefore = os.list(arrivedDir).toSet

    val host = new Host(client, HostId.BootstrapHostId, systemId, hostRoot, executionContext,
      new LockstepThreading(executionContext), net.objectCacheFactory, net, BackgroundTaskManager.NoBackgroundTaskManager,
      TestNetwork.TestCRL, net.FinalizerFactory, TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS),
      Duration(60, SECONDS), StoreTransferService.Disabled, StoreRebuildFactory.Filesystem, 2, seams = compared())
    runDiscovery(host)

    Future.successful:
      host.control.router.silentStores should contain(storeId)
      host.getStoreIds should not contain storeId
      // Nothing was opened in the copy's directory.
      os.list(arrivedDir).toSet should be(filesBefore)

  atest("a rebuilt store in rebuilt/ is not loaded at startup"):
    // rebuild-process 10: a crash between the rebuild's move into place and its flip. The tree still says Rebuilding,
    // so the copy must not serve; the rebuild's completion loads it once the flip commits.
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    os.makeDir.all(CrashRecoveryLog.deviceCrlDir(deviceDir))
    val storeDir = CopyFixtures.freshCopyPath(deviceDir, storeId)
    DefaultBackendOpener.createStore(StoreConfig(storeId, StoreConfig.RocksDB(None), None, io.github.aspen_ddp.aspen.common.ida.Replication(3, 2)), storeDir,
      storeDir / os.up / os.up / StoreCreation.CreatingDirectory)
    val rebuiltDir = CopyFixtures.markCopy(deviceDir, storeId, Phase.Rebuilt(""))
    val filesBefore = os.list(rebuiltDir).toSet

    val host = new Host(client, HostId.BootstrapHostId, systemId, hostRoot, executionContext,
      new LockstepThreading(executionContext), net.objectCacheFactory, net, BackgroundTaskManager.NoBackgroundTaskManager,
      TestNetwork.TestCRL, net.FinalizerFactory, TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS),
      Duration(60, SECONDS), StoreTransferService.Disabled, StoreRebuildFactory.Filesystem, 2, seams = compared())
    runDiscovery(host)

    Future.successful:
      host.control.router.silentStores should contain(storeId)
      host.getStoreIds should not contain storeId
      os.list(rebuiltDir).toSet should be(filesBefore)

  atest("an Active store whose copy is still in rebuilt/ is moved live and loaded; a Rebuilding one is not"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new StoreRebuildFactory:
      def createRebuild(client: AspenClient, sid: StoreId, deviceId: StorageDeviceId,
                        devicePath: os.Path, backends: BackendOpener, io: DeviceIo,
                        episode: Option[java.util.UUID], existingCopy: Option[(Phase, os.Path)]) =
        new StoreRebuild:
          val storeId: StoreId = sid
          def complete: Future[java.util.UUID] = scala.concurrent.Promise[java.util.UUID]().future
          def cancel(): Unit = ()
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    // As tryLoadStore leaves them: offline, registered by hand since they are placed after the device's load.
    // storeId: the flip committed and the host crashed before moving its copy Live. storeIdB: the flip has not
    // committed; its rebuild (held here) is what flips and loads it.
    val List(activeDir, rebuildingDir) = List(storeId, storeIdB).map: sid =>
      CopyFixtures.placeCopy(deviceDir, sid, Phase.Rebuilt(""), configured = false)
    val local = loadedDevices(host)(deviceA)
    placedCopies(host, local, storeId, storeIdB)
    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None),
          storeIdB -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Rebuilding, None))))

    yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA)).map: _ =>
      host.control.reconciler.activeDeviceChecks should not contain deviceA
      CopyFixtures.phaseOf(deviceDir, storeId) should be(Some(Phase.Live))
      CopyFixtures.phaseOf(deviceDir, storeIdB) should be(Some(Phase.Rebuilt("")))
      recorded(host).storeLoadAttempts.toList.drop(before) should be(
        List((deviceA, CopyLayout.path(deviceDir, storeId, CopyFixtures.copyIdOf(activeDir), Phase.Live))))
      // The Rebuilding one's rebuild started over its finished copy, not over a retired one
      host.control.copyRegistry.rebuilding(io.github.aspen_ddp.aspen.server.host.HostCopies.RebuildReads) should contain(storeIdB)
      CopyFixtures.phaseOf(deviceDir, storeIdB).contains(Phase.Lost) should be(false)

  atest("an Active store whose copy is still in arrived/ is moved live and loaded; a TransferringIn one is not"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)

    // Written after construction and registered by hand, as stageOfflineTransferringOutStore does.
    val List(activeDir, pendingDir) = List(storeId, storeIdB).map: sid =>
      CopyFixtures.placeCopy(deviceDir, sid, Phase.Arrived(""), configured = false)
    val local = loadedDevices(host)(deviceA)
    placedCopies(host, local, storeId, storeIdB)
    val before = recorded(host).storeLoadAttempts.size

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)

    // Active: the pool update committed and the destination crashed before moving the copy out of arrived/.
    // TransferringIn with no source named keeps the other out of startStoreTransferIn, so it
    // isolates the guard: the pool update for it has not committed.
    armed.success(deviceState(
      deviceA,
      Map(storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None),
          storeIdB -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.TransferringIn, None))))

    yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA)).map: _ =>
      host.control.reconciler.activeDeviceChecks should not contain deviceA

      CopyFixtures.phaseOf(deviceDir, storeId) should be(Some(Phase.Live))
      CopyFixtures.phaseOf(deviceDir, storeIdB) should be(Some(Phase.Arrived("")))
      os.exists(CopyLayout.path(deviceDir, storeId, CopyFixtures.copyIdOf(activeDir), Phase.Live) / StoreLoader.ArrivedAtFile) should be(true)
      os.exists(pendingDir / StoreLoader.ArrivedAtFile) should be(false)
      recorded(host).storeLoadAttempts.toList.drop(before) should be(
        List((deviceA, CopyLayout.path(deviceDir, storeId, CopyFixtures.copyIdOf(activeDir), Phase.Live))))

  /** A real Host, which opens RocksDB backends and reads the copies' phases, over `hostRoot`. */
  private def newRealHost(hostRoot: os.Path): Host =
    val host = new Host(client, HostId.BootstrapHostId, systemId, hostRoot, executionContext,
      new LockstepThreading(executionContext), net.objectCacheFactory, net, BackgroundTaskManager.NoBackgroundTaskManager,
      TestNetwork.TestCRL, net.FinalizerFactory, TransactionDriver.noErrorRecoveryFactory, Duration(5, SECONDS),
      Duration(60, SECONDS), StoreTransferService.Disabled, StoreRebuildFactory.Filesystem, 2, seams = compared())
    runDiscovery(host)
    host

  private def writeStoreDir(deviceDir: os.Path, storeId: StoreId = storeId): os.Path =
    val storeDir = CopyFixtures.freshCopyPath(deviceDir, storeId)
    DefaultBackendOpener.createStore(StoreConfig(storeId, StoreConfig.RocksDB(None), None, io.github.aspen_ddp.aspen.common.ida.Replication(3, 2)), storeDir,
      storeDir / os.up / os.up / StoreCreation.CreatingDirectory)
    storeDir

  atest("a store whose CRL save file is truncated is not served and its load fails"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newRealHost(hostRoot)
    val storeDir = writeStoreDir(deviceDir)
    os.write.over(Backend.crlSaveFile(storeDir), "")
    host.testingOnlyRescan(deviceA)

    val backend = new RocksDBBackend(storeDir, storeId, TestDeviceIo.of(storeDir))
    val loaded = host.loadStore(deviceA, backend, None)
    host.testingOnlyHandleEvents()

    for
      err <- loaded.failed
      // Moved to lost/ once its unserved backend has closed
      _ <- yieldUntil:
        host.testingOnlyHandleEvents()
        CopyFixtures.phaseOf(deviceDir, storeId).contains(Phase.Lost)
    yield
      err shouldBe a[CrashRecoveryLog.InvalidSaveFile]
      host.getStoreIds should not contain storeId
      host.control.router.silentStores should contain(storeId)
      CopyFixtures.phaseOf(deviceDir, storeId).contains(Phase.Lost) should be(true)
      // Kept, moved with its copy: it is not this host's to delete, only to stop trusting.
      os.exists(Backend.crlSaveFile(CopyFixtures.copyPath(deviceDir, storeId).get)) should be(true)

  atest("a host restarting over a store with a truncated CRL save file does not serve it"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val storeDir = writeStoreDir(deviceDir)
    os.write.over(Backend.crlSaveFile(storeDir), Array[Byte](1, 2, 3))

    val host = newRealHost(hostRoot)
    host.testingOnlyHandleEvents()

    Future.successful:
      host.getStoreIds should not contain storeId
      host.control.router.silentStores should contain(storeId)
      CopyFixtures.phaseOf(deviceDir, storeId).contains(Phase.Lost) should be(true)

  atest("a store in lost/ is not loaded at startup"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    writeStoreDir(deviceDir)
    val storeDir = CopyFixtures.markCopy(deviceDir, storeId, Phase.Lost)
    val filesBefore = os.list(storeDir).toSet

    val host = newRealHost(hostRoot)
    host.testingOnlyHandleEvents()

    Future.successful:
      host.getStoreIds should not contain storeId
      host.control.router.silentStores should contain(storeId)
      // Nothing was opened in its directory.
      os.list(storeDir).toSet should be(filesBefore)

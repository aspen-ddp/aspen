package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.server.host.DeviceIo
import io.github.aspen_ddp.aspen.server.host.{CopyFixtures, CopyLayout, Phase}
import io.github.aspen_ddp.aspen.server.store.StoreIncarnationFile
import io.github.aspen_ddp.aspen.server.store.backend.BackendOpener
import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.server.host.{ControlFixture, StoreRebuilds, DeviceMetadata, LocalStorageDeviceState, StagedSendService, StagedTransferService}
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StorageDeviceState, fixed_ids}
import io.github.aspen_ddp.aspen.common.network.{StoreMoved, StoreOffline}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.server.host.DeviceMetadata.RebuildOutcome
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildDisk, RebuildState, RebuildingStore, StoreRebuild, StoreRebuildFactory}
import io.github.aspen_ddp.aspen.server.store.backend.MapBackend

import java.util.UUID
import scala.collection.mutable
import scala.concurrent.{Future, Promise}

/** A StoreRebuild that does nothing until the test resolves it. */
private class RecordedRebuild(val storeId: StoreId,
                              val storageDeviceId: StorageDeviceId,
                              val episode: Option[UUID] = None,
                              val devicePath: Option[os.Path] = None) extends StoreRebuild:
  val promise: Promise[UUID] = Promise()
  def complete: Future[UUID] = promise.future
  @volatile var cancelled: Boolean = false
  def cancel(): Unit = cancelled = true

  /** Completes it as RebuildingStore.finish does: its copy placed in rebuilt/ first, a store config and its
   *  episode's phase-param.rebuilt, then the completion with the copy's id */
  def placeAndComplete(): Unit =
    val placed = CopyFixtures.placeCopy(devicePath.get, storeId,
      Phase.Rebuilt(RebuildingStore.rebuildCompleteContent(episode)))
    promise.success(CopyFixtures.copyIdOf(placed))

  /** Completes it with the id of the copy of its store on its device, as a test placed it (a fresh id if none) */
  def completeFromDisk(): Unit =
    promise.success(CopyFixtures.copyIdOn(devicePath.get, storeId))

private class RecordingRebuildFactory extends StoreRebuildFactory:
  val created: mutable.ListBuffer[RecordedRebuild] = mutable.ListBuffer()

  def createRebuild(client: AspenClient,
                    storeId: StoreId,
                    storageDeviceId: StorageDeviceId,
                    devicePath: os.Path,
                    backends: BackendOpener, io: DeviceIo,
                    episode: Option[UUID],
                    existingCopy: Option[(Phase, os.Path)]): StoreRebuild =
    val r = new RecordedRebuild(storeId, storageDeviceId, episode, Some(devicePath))
    synchronized:
      created += r
    r

class StoreRebuildTriggerSuite extends IntegrationTestSuite with ControlFixture:

  private def rebuilding(storeId: StoreId): (StoreId, StorageDeviceState.StoreEntry) =
    storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Rebuilding, None)

  private def storeN(n: Int): StoreId =
    StoreId(PoolId(UUID.fromString("11111111-1111-1111-1111-111111111111")), n.toByte)

  atest("a Rebuilding entry starts a rebuild"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))

    yieldUntil(factory.created.nonEmpty).map: _ =>
      factory.created.map(_.storeId).toList should be(List(storeN(0)))
      factory.created.head.storageDeviceId should be(deviceA)

  atest("a store rebuilding on a device that never held it is silent, queued ones too (Rebuild F7)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuilding(storeN(0)), rebuilding(storeN(1)))))

    for
      _ <- yieldUntil(factory.created.nonEmpty)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
    yield
      factory.created.map(_.storeId).toList should be(List(storeN(0)))
      // Dropped rather than answered UnknownStore: the running rebuild and the one waiting for a slot
      host.control.router.silentStores should contain allOf (storeN(0), storeN(1))

  atest("a failed rebuild pass keeps its store silent until the retry (Rebuild F7)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))

    for
      _ <- yieldUntil(factory.created.nonEmpty)
      _ = factory.created.head.promise.failure(new Exception("disk on fire"))
      _ <- yieldUntil(host.control.rebuilds.rebuildRetriesScheduled.contains(storeN(0)))
    yield
      host.control.router.silentStores should contain(storeN(0))

  atest("a rebuild already running is not started twice"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      // A second check of the same device sees the same Rebuilding entry.
      second = recorded(host).armLookup(deviceA)
      _ = checkAllNow(host)
      _ = second.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
    yield
      factory.created.size should be(1)

  atest("maxConcurrentRebuilds bounds how many start at once"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 2)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA,
      Map(rebuilding(storeN(0)), rebuilding(storeN(1)), rebuilding(storeN(2)))))

    for
      _ <- yieldUntil(factory.created.size == 2)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
    yield
      // Three entries, a bound of two: the third waits. A rebuild reads a whole store's worth
      // of data through the client, so an eight-store device must not start eight at once.
      factory.created.size should be(2)

  atest("a completed rebuild releases its slot and the next one starts"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    val twoRebuilding = deviceState(deviceA, Map(rebuilding(storeN(0)), rebuilding(storeN(1))))
    first.success(twoRebuilding)

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      // The first rebuild will complete and trigger a device check. Arm a second lookup
      // that returns a state where store 0 is now Active and store 1 is still Rebuilding.
      second = recorded(host).armLookup(deviceA)
      _ = factory.created.head.placeAndComplete()
      _ <- waitForTransactionsToComplete()
      active = (storeN(0), StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))
      oneRebuilding = deviceState(deviceA, Map(active, rebuilding(storeN(1))))
      _ = second.success(oneRebuilding)
      // deviceA is not in the tree, so the flip fails permanently: the re-check that frees the slot for store 1 is
      // the backoff retry
      _ <- yieldUntil(scheduler(host).pending.contains(Host.RebuildRetryInitialDelay))
      _ = runRebuildRetries(host)
      _ <- yieldUntil(factory.created.size == 2)
    yield
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(1)))

  atest("a failed rebuild does not immediately restart itself"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      // Armed but not consumed if the failure path behaves: the entry still reads Rebuilding and
      // the slot has just been freed, so a re-check of this device here would start the same
      // rebuild again -- and a rebuild that fails in under a millisecond would then spin forever
      // with no backoff and no give-up.
      second = recorded(host).armLookup(deviceA)
      _ = second.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
      _ = factory.created.head.promise.failure(new Exception("disk on fire"))
      _ <- yieldUntil(factory.created.size == 2, 20)
      restartedImmediately = factory.created.size
      // Nor does any other check of the device inside the backoff (RB-W24)
      periodic = recorded(host).armLookup(deviceA)
      _ = checkAllNow(host)
      _ = periodic.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      restartedInBackoff = factory.created.size
      // The backoff's re-check resumes it. The staging checkpoint survives the failure, so that
      // check resumes rather than restarting from the beginning.
      _ = recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
      _ = runRebuildRetries(host)
      _ <- yieldUntil(factory.created.size == 2)
    yield
      restartedImmediately should be(1)
      restartedInBackoff should be(1)
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(0)))

  atest("a store whose rebuild keeps failing does not retake the slot from the stores queued behind it (RB-W24)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)
    val both = deviceState(deviceA, Map(rebuilding(storeN(0)), rebuilding(storeN(1))))

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(both)

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      _ = factory.created.head.promise.failure(new Exception("pass incomplete"))
      _ <- yieldUntil(host.control.rebuilds.rebuildRetriesScheduled.contains(storeN(0)))
      // A check of the device inside store 0's backoff: store 0 sorts first, but the free slot goes to store 1
      second = recorded(host).armLookup(deviceA)
      _ = host.control.reconciler.checkStorageDevice(deviceA)
      _ = second.success(both)
      _ <- yieldUntil(factory.created.size == 2)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
    yield
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(1)))

  atest("an accept-rebuild-loss after a failed pass starts the rebuild inside its backoff (RB-W24)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)
    val accepted = storeN(0) -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Rebuilding, None,
      acceptLoss = true)

    def check(entry: (StoreId, StorageDeviceState.StoreEntry)): Future[Unit] =
      val lookup = recorded(host).armLookup(deviceA)
      host.control.reconciler.checkStorageDevice(deviceA)
      lookup.success(deviceState(deviceA, Map(entry)))
      yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      _ = factory.created.head.promise.failure(new Exception("objects unreadable"))
      _ <- yieldUntil(host.control.rebuilds.rebuildRetriesScheduled.contains(storeN(0)))
      _ <- check(rebuilding(storeN(0)))
      heldBack = factory.created.size
      // The operator's acceptance nudges the host: that check starts it
      _ <- check(accepted)
      _ <- yieldUntil(factory.created.size == 2)
      // A failure with the loss accepted holds back the accepted entry in turn
      _ = factory.created(1).promise.failure(new Exception("pool below r"))
      _ <- yieldUntil(!host.control.copyRegistry.rebuilding(io.github.aspen_ddp.aspen.server.host.HostCopies.RebuildReads).contains(storeN(0)))
      _ <- check(accepted)
    yield
      heldBack should be(1)
      factory.created.size should be(2)

  // A rebuild still running for a device unloaded under it (crlFailed cancels nothing) keeps the store's host-wide
  // single flight and its slot: a second rebuild of the store on another device of the host does not start, and the
  // running one's handle is not overwritten
  atest("a rebuild running for an unloaded device blocks a second rebuild of its store and keeps its slot"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    writeDevice(hostRoot, "dev1", deviceB)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 2)
    val firstA = recorded(host).armLookup(deviceA)
    host.control.reconciler.checkStorageDevice(deviceA)
    firstA.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
    for
      _ <- awaitLoudly("the rebuild on device A to start")(factory.created.size == 1)
      _ = host.control.shutdown.crlFailed(loadedDevices(host)(deviceA), new Exception("injected CRL failure"))
      _ <- awaitLoudly("device A to be unloaded")(!loadedDevices(host).contains(deviceA))
      // Re-placed onto device B of the same host, its reconcile asks for the rebuild there
      _ = host.control.rebuilds.startRebuild(loadedDevices(host)(deviceB), storeN(0), None, acceptLoss = false)
      startedAgain = factory.created.size
      slots = host.control.rebuilds.rebuildSlotsTaken
      // Each rebuild's end releases its slot
      _ = factory.created.foreach(_.promise.failure(new Exception("CRL gone")))
      _ <- awaitLoudly("the rebuilds to release their slots")(host.control.rebuilds.rebuildSlotsTaken == 0)
    yield
      startedAgain should be(1)
      slots should be(1)

  atest("a failed rebuild releases its slot for another device"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    writeDevice(hostRoot, "dev1", deviceB)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    // deviceB's store is queued behind the single slot deviceA's rebuild holds.
    val firstA = recorded(host).armLookup(deviceA)
    val firstB = recorded(host).armLookup(deviceB)
    checkAllNow(host)
    firstA.success(deviceState(deviceA, Map(rebuilding(storeN(0)))))
    firstB.success(deviceState(deviceB, Map(rebuilding(storeN(1)))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceB))
      // Pre-completed: the failure path issues this lookup itself, so there is no moment
      // between the check starting and the test completing it.
      _ = recorded(host).armLookup(deviceB).success(deviceState(deviceB, Map(rebuilding(storeN(1)))))
      _ = factory.created.head.promise.failure(new Exception("disk on fire"))
      // The rebuild slots are host-wide, so the freed slot is what deviceB was waiting on. Without
      // this re-check it would wait for the hourly sweep with data under-replicated.
      _ <- yieldUntil(factory.created.size == 2)
    yield
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(1)))
      factory.created.map(_.storageDeviceId).toList should be(List(deviceA, deviceB))

  atest("a successfully flipped rebuild is loaded, marked Active, and gossips StoreMoved"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    // A store of a pool that exists, so the StoreMoved gossip can read the pool's config
    val rebuilt = StoreId(PoolId.BootstrapPoolId, 0)

    // Register the device in the tree so the flip transaction can succeed
    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      // Add a Rebuilding entry for the store
      ptr <- client.getStorageDevicePointer(realDeviceId)
      kvos <- client.read(ptr)
      state = StorageDeviceState(kvos)
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val newState = state.setStoreEntry(rebuilt,
            StorageDeviceState.StoreStatus.Rebuilding, None)
          val reqs = List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision))
          val ops = List(Insert(StorageDeviceState.StateKey, newState.encode()))
          tx.update(ptr, None, None, reqs, ops)
      _ <- waitForTransactionsToComplete()
      // Inject the device as loaded and trigger reconciliation
      _ = injectLoadedDevice(host, new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      readState = deviceState(realDeviceId, Map(rebuilding(rebuilt)))
      _ = armed.success(readState)
      _ <- yieldUntil(factory.created.nonEmpty)
      // As finish leaves the copy: in rebuilt/, with its episode
      _ = CopyFixtures.placeCopy(deviceDir, rebuilt, Phase.Rebuilt(""), configured = false)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- yieldUntil(recorded(host).loadStoreByIdRequests.contains((realDeviceId, rebuilt)))
      // Verify the entry was flipped to Active
      finalKvos <- client.read(ptr)
      finalState = StorageDeviceState(finalKvos)
      _ <- yieldUntil(net.capturedGossip.exists:
        case m: StoreMoved => m.storeId == rebuilt
        case _ => false)
      (poolState, poolTimestamp) <- client.getStoragePoolStateAndTimestamp(rebuilt.poolId)
    yield
      recorded(host).loadStoreByIdRequests should contain((realDeviceId, rebuilt))
      // Removed once the flip committed, so the load serves it
      CopyFixtures.phaseOf(deviceDir, rebuilt).exists(_.isInstanceOf[Phase.Rebuilt]) should be(false)
      finalState.stores.get(rebuilt).map(_.status) should be(
        Some(StorageDeviceState.StoreStatus.Active))
      // The pool's current host for the store, as of the pool config's timestamp, and online
      // after the rebuild took it offline
      val gossip = net.takeCapturedGossip()
      val offline = gossip.collect { case m: StoreOffline if m.storeId == rebuilt => m }
      val moved = gossip.collect { case m: StoreMoved if m.storeId == rebuilt => m }
      offline should have size 1
      moved.map(m => (m.hostId, m.timestamp)) should be(
        List((poolState.stores(rebuilt.poolIndex).hostId, poolTimestamp)))
      moved.head.onlineTimestamp should be > offline.head.timestamp

  // RB-W12: a store rebuilt on a device that never held it has a copy there only once the rebuild places it, and that
  // copy must stay offline on the device, or a failed move to Live would leave it unserved, with its entry Active,
  // until a restart
  atest("a flipped rebuild whose move to live fails stays offline, and a later check loads it"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val rebuilt = StoreId(PoolId.BootstrapPoolId, 0)
    def storeDir = CopyFixtures.livePathOf(deviceDir, rebuilt)
    var failRename = true
    host.control.moves.rename = (from, to) =>
      if failRename then throw new java.io.IOException("injected rename failure")
      else io.github.aspen_ddp.aspen.server.DurableFiles.atomicRename(from, to)

    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      ptr <- client.getStorageDevicePointer(realDeviceId)
      kvos <- client.read(ptr)
      state = StorageDeviceState(kvos)
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val newState = state.setStoreEntry(rebuilt, StorageDeviceState.StoreStatus.Rebuilding, None)
          val reqs = List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision))
          tx.update(ptr, None, None, reqs, List(Insert(StorageDeviceState.StateKey, newState.encode())))
      _ <- waitForTransactionsToComplete()
      local = new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir))
      _ = injectLoadedDevice(host, local)
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      _ = armed.success(deviceState(realDeviceId, Map(rebuilding(rebuilt))))
      _ <- yieldUntil(factory.created.nonEmpty)
      _ = CopyFixtures.placeCopy(deviceDir, rebuilt, Phase.Rebuilt(""), configured = false)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- yieldUntil(recorded(host).rebuildOutcomes.contains((realDeviceId, rebuilt)))
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(realDeviceId))
      _ = recorded(host).rebuildOutcomes((realDeviceId, rebuilt)) should be(RebuildOutcome.Adopt)
      _ = recorded(host).loadStoreByIdRequests should not contain ((realDeviceId, rebuilt))
      _ = offlineCopies(host, local) should contain(rebuilt)
      _ = host.control.router.silentStores should contain(rebuilt)
      _ = CopyFixtures.phaseOf(deviceDir, rebuilt) should be(Some(Phase.Rebuilt("")))
      // The move can succeed now: the next check of the device moves the copy Live and loads it
      _ = failRename = false
      before = recorded(host).storeLoadAttempts.size
      _ = checkAllNow(host)
      _ <- yieldUntil(recorded(host).storeLoadAttempts.size > before)
    yield
      CopyFixtures.phaseOf(deviceDir, rebuilt) should be(Some(Phase.Live))
      recorded(host).storeLoadAttempts.toList.drop(before) should contain((realDeviceId, storeDir))

  // RB-W14: the move to Live renames but a directory sync fails, so the copy is no longer Rebuilt for the Completed
  // Rebuilds pass to select it by. The copy is left Live and unsynced (CopyMoves), and the next check forces it and
  // loads it
  atest("a flipped rebuild whose move to live landed but whose directory sync failed is loaded by a later check"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val rebuilt = StoreId(PoolId.BootstrapPoolId, 0)
    var syncs = List.empty[os.Path]
    var failSync = true
    host.control.moves.syncDirectory = dir =>
      syncs = dir :: syncs
      if failSync then throw new java.io.IOException("injected directory sync failure")

    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      ptr <- client.getStorageDevicePointer(realDeviceId)
      kvos <- client.read(ptr)
      state = StorageDeviceState(kvos)
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val newState = state.setStoreEntry(rebuilt, StorageDeviceState.StoreStatus.Rebuilding, None)
          val reqs = List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision))
          tx.update(ptr, None, None, reqs, List(Insert(StorageDeviceState.StateKey, newState.encode())))
      _ <- waitForTransactionsToComplete()
      local = new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir))
      _ = injectLoadedDevice(host, local)
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      _ = armed.success(deviceState(realDeviceId, Map(rebuilding(rebuilt))))
      _ <- yieldUntil(factory.created.nonEmpty)
      // Configured: a Live copy is loaded only with its config present (CopyDecision.Load)
      _ = CopyFixtures.placeCopy(deviceDir, rebuilt, Phase.Rebuilt(""), configured = true)
      storeDir = CopyFixtures.livePathOf(deviceDir, rebuilt)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- yieldUntil(recorded(host).rebuildOutcomes.contains((realDeviceId, rebuilt)))
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(realDeviceId))
      _ = recorded(host).rebuildOutcomes((realDeviceId, rebuilt)) should be(RebuildOutcome.Adopt)
      // Moved, but not durably: kept offline, its sync pending
      _ = CopyFixtures.phaseOf(deviceDir, rebuilt) should be(Some(Phase.Live))
      _ = recorded(host).loadStoreByIdRequests should not contain ((realDeviceId, rebuilt))
      _ = offlineCopies(host, local) should contain(rebuilt)
      _ = host.control.copyRegistry.isUnsynced(local, rebuilt) should be(true)
      // The sync can succeed now: the next check syncs the directory and loads the store
      _ = failSync = false
      _ = syncs = Nil
      before = recorded(host).storeLoadAttempts.size
      _ = checkAllNow(host)
      _ <- yieldUntil(recorded(host).storeLoadAttempts.size > before)
    yield
      syncs should contain(storeDir)
      host.control.copyRegistry.isUnsynced(local, rebuilt) should be(false)
      recorded(host).storeLoadAttempts.toList.drop(before) should contain((realDeviceId, storeDir))

  atest("an Active store whose copy is in lost/ is flipped to Rebuilding, discarded and rebuilt"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val lost = storeN(0)

    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      ptr <- client.getStorageDevicePointer(realDeviceId)
      kvos <- client.read(ptr)
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val newState = StorageDeviceState(kvos).setStoreEntry(lost,
            StorageDeviceState.StoreStatus.Active, None)
          tx.update(ptr, None, None,
            List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
            List(Insert(StorageDeviceState.StateKey, newState.encode())))
      _ <- waitForTransactionsToComplete()
      // As crlSaveFileLost leaves it: marked, and offline (its copy registered Lost at the device's load)
      _ = CopyFixtures.placeCopy(deviceDir, lost, Phase.Lost, configured = false)
      local = new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir))
      _ = injectLoadedDevice(host, local)
      _ = checkAllNow(host)
      _ <- completeRebuildsStarted(factory)
      finalState <- client.getStorageDeviceState(realDeviceId)
    yield
      finalState.stores.get(lost).map(_.status) should be(Some(StorageDeviceState.StoreStatus.Rebuilding))
      factory.created.map(_.storeId).toList should be(List(lost))
      CopyFixtures.copyPath(deviceDir, lost) should be(None)

  atest("a directory no rebuild produced at a Rebuilding store's path is retired before the rebuild starts"):
    // rebuild-process 4.1 (T12): a leftover of an earlier tenancy of the store on this device, in live/. It must not
    // be taken for a finished rebuild; it is kept in pending-delete like any lost copy, and the store rebuilt.
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val stale = storeN(0)
    // Placed before the device's load, which records it
    val storeDir = CopyFixtures.placeCopy(deviceDir, stale, configured = false)
    os.write.over(storeDir / "data", "stale")
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuilding(stale))))

    def pending: List[os.Path] =
      val dir = deviceDir / RebuildingStore.PendingDeleteDirectory
      if os.exists(dir) then os.list(dir).toList else Nil

    yieldUntil(factory.created.nonEmpty).map: _ =>
      factory.created.map(_.storeId).toList should be(List(stale))
      CopyFixtures.copyPath(deviceDir, stale) should be(None)
      pending should have size 1
      os.exists(pending.head / "data") should be(true)
      os.exists(pending.head / RebuildingStore.LostCrlStateFile) should be(true)

  /** A checkpoint of `storeId` in its staging directory on `deviceDir`, as a pass that walked past one object leaves */
  private def writeCheckpoint(deviceDir: os.Path, storeId: StoreId): os.Path =
    val staging = deviceDir / RebuildingStore.RebuildDirectory / storeId.directoryName
    os.makeDir.all(staging)
    os.write.over(staging / "data", "walked")
    RebuildDisk.save(staging, RebuildState(storeId, None, Some(Key(Array[Byte](1))), Nil, Nil))
    staging

  atest("a copy no rebuild produced discards the staging checkpoint before it is retired (RB-W21)"):
    // The copy may have served since the first pass began (a restart's device load), so the walk must not resume:
    // the objects walked before the checkpoint would keep its acknowledged updates stale with no mark
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val back = storeN(0)
    // Placed before the device's load, which records it
    val storeDir = CopyFixtures.placeCopy(deviceDir, back, configured = false)
    os.write.over(storeDir / "data", "served")
    val staging = writeCheckpoint(deviceDir, back)
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuilding(back))))

    yieldUntil(factory.created.nonEmpty).map: _ =>
      factory.created.map(_.storeId).toList should be(List(back))
      CopyFixtures.copyPath(deviceDir, back) should be(None)
      os.exists(staging) should be(false)

  atest("a served copy at a Rebuilding store's path discards the staging checkpoint before it is fail-stopped (RB-W21)"):
    // As a restart's device load leaves a Missing Stores directory that came back after the checkpoint: served until
    // the device's first reconcile. Fail-stopped, it is moved to lost/, and the rebuild that follows is a first pass
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val back = storeN(0)
    val storeDir = CopyFixtures.placeCopy(deviceDir, back, configured = false)
    StoreIncarnationFile.writeFresh(storeDir)
    host.testingOnlyRescan(deviceA)
    val backend = new MapBackend(back):
      override def path: os.Path = storeDir
    val load = host.loadStore(deviceA, backend, None)
    val staging = writeCheckpoint(deviceDir, back)

    def served: Boolean = host.control.router.loaded.contains(back)
    var stagingWhenUnserved: Option[Boolean] = None
    def answerChecks(): Boolean =
      host.testingOnlyHandleEvents()
      if stagingWhenUnserved.isEmpty && !served then
        stagingWhenUnserved = Some(os.exists(staging))
      if !host.control.reconciler.activeDeviceChecks.contains(deviceA) then
        recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(rebuilding(back))))
        host.control.reconciler.checkStorageDevice(deviceA)
        host.testingOnlyHandleEvents()
      factory.created.nonEmpty

    for
      _ <- yieldUntil({ host.testingOnlyHandleEvents(); load.isCompleted && served })
      _ <- yieldUntil(answerChecks())
    yield
      factory.created.map(_.storeId).toList should be(List(back))
      served should be(false)
      stagingWhenUnserved should be(Some(false))
      os.exists(staging) should be(false)
      CopyFixtures.copyPath(deviceDir, back) should be(None)

  atest("a served store its device's entry does not list is taken out of service and retired (RB-W5)"):
    // A copy put back at a store path by hand, loaded at startup without reading the tree. The reconcile takes it out
    // of service and keeps it in pending-delete; a served store its entry lists (Active) is left alone
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val host = newHost(hostRoot)
    val unlisted = storeN(0)
    val listed = storeN(1)
    def backendAt(s: StoreId): MapBackend =
      val dir = CopyFixtures.placeCopy(deviceDir, s, configured = false)
      StoreIncarnationFile.writeFresh(dir)
      new MapBackend(s):
        override def path: os.Path = dir
    val backends = List(unlisted, listed).map(backendAt)
    host.testingOnlyRescan(deviceA)
    val loads = backends.map(b => host.loadStore(deviceA, b, None))

    def served(s: StoreId): Boolean = host.control.router.loaded.contains(s)
    def pending: List[os.Path] =
      val dir = deviceDir / RebuildingStore.PendingDeleteDirectory
      if os.exists(dir) then os.list(dir).toList else Nil
    val active = StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None)
    def answerChecks(): Boolean =
      host.testingOnlyHandleEvents()
      if !host.control.reconciler.activeDeviceChecks.contains(deviceA) then
        recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(listed -> active)))
        host.control.reconciler.checkStorageDevice(deviceA)
        host.testingOnlyHandleEvents()
      CopyFixtures.copyPath(deviceDir, unlisted).isEmpty

    for
      _ <- yieldUntil({ host.testingOnlyHandleEvents(); loads.forall(_.isCompleted) && served(unlisted) && served(listed) })
      _ <- yieldUntil(answerChecks())
    yield
      served(unlisted) should be(false)
      host.control.copyRegistry.openCopies(loadedDevices(host)(deviceA)) should not contain unlisted
      pending should have size 1
      pending should be(CopyFixtures.retiredCopies(deviceDir, unlisted))
      os.exists(pending.head / RebuildingStore.LostCrlStateFile) should be(true)
      served(listed) should be(true)
      CopyFixtures.phaseOf(deviceDir, listed).contains(Phase.Lost) should be(false)

  private def rebuildingIn(storeId: StoreId, episode: UUID): (StoreId, StorageDeviceState.StoreEntry) =
    storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Rebuilding, None, Some(episode))

  atest("a rebuild of an earlier Rebuilding episode is cancelled, and the current episode's rebuild started (RB-W3)"):
    // The store was re-placed away and back between two checks of the device: still Rebuilding here, under a new
    // episode. The running rebuild's copy may predate updates the store took while it lived elsewhere
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val earlier = UUID.randomUUID()
    val current = UUID.randomUUID()

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), earlier))))

    for
      _ <- yieldUntil(factory.created.nonEmpty)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      // The same episode, checked again: left running
      same = recorded(host).armLookup(deviceA)
      _ = host.control.reconciler.checkStorageDevice(deviceA)
      _ = same.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), earlier))))
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      keptRunning = !factory.created.head.cancelled
      replaced = recorded(host).armLookup(deviceA)
      _ = host.control.reconciler.checkStorageDevice(deviceA)
      _ = replaced.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), current))))
      _ <- yieldUntil(factory.created.head.cancelled)
      _ = recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(rebuildingIn(storeN(0), current))))
      _ = factory.created.head.promise.failure(RebuildingStore.RebuildCancelled(storeN(0)))
      _ <- yieldUntil(factory.created.size == 2)
    yield
      keptRunning should be(true)
      factory.created.map(r => r.storeId -> r.episode).toList should be(
        List(storeN(0) -> Some(earlier), storeN(0) -> Some(current)))
      factory.created(1).cancelled should be(false)

  atest("an abandoned rebuild that ends in another failure does not stop a later rebuild being cancelled (RB-W8)"):
    // Re-placed away while its pass was already failing (out of space, say): the cancel is ignored and the rebuild
    // ends in that failure, not RebuildCancelled. Placed back here, then away again: the new rebuild is cancelled
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val e1 = UUID.randomUUID()
    val e2 = UUID.randomUUID()
    val e3 = UUID.randomUUID()

    def check(episode: UUID): Future[Unit] =
      val lookup = recorded(host).armLookup(deviceA)
      host.control.reconciler.checkStorageDevice(deviceA)
      lookup.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), episode))))
      yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), e1))))

    for
      _ <- yieldUntil(factory.created.nonEmpty)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      _ <- check(e2)
      _ <- yieldUntil(factory.created.head.cancelled)
      _ = factory.created.head.promise.failure(new Exception("out of space"))
      _ <- yieldUntil(!host.control.copyRegistry.rebuilding(io.github.aspen_ddp.aspen.server.host.HostCopies.RebuildReads).contains(storeN(0)))
      _ <- check(e2)
      _ <- yieldUntil(factory.created.size == 2)
      _ <- check(e3)
      _ <- yieldUntil(factory.created(1).cancelled)
    yield
      factory.created.map(_.episode).toList should be(List(Some(e1), Some(e2)))
      factory.created(1).cancelled should be(true)

  atest("a copy finished for an earlier Rebuilding episode is retired before the rebuild starts (RB-W3)"):
    // Finished, and awaiting its flip, when the store was re-placed away; back here now under a new episode. It must
    // not be taken for done: it is kept in pending-delete like any lost copy, and the store rebuilt. A copy of the
    // current episode stays where it is, for the rebuild to flip
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val current = UUID.randomUUID()
    // Placed before the host's load, which registers them: a copy in rebuilt/ is known by its record
    CopyFixtures.placeCopy(deviceDir, storeN(0), Phase.Rebuilt(UUID.randomUUID().toString), configured = false)
    CopyFixtures.placeCopy(deviceDir, storeN(1), Phase.Rebuilt(current.toString), configured = false)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 2)

    val armed = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    armed.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), current), rebuildingIn(storeN(1), current))))

    def pending: List[os.Path] =
      val dir = deviceDir / RebuildingStore.PendingDeleteDirectory
      if os.exists(dir) then os.list(dir).toList else Nil

    yieldUntil(factory.created.size == 2).map: _ =>
      factory.created.map(_.storeId).toSet should be(Set(storeN(0), storeN(1)))
      CopyFixtures.copyPath(deviceDir, storeN(0)) should be(None)
      pending should have size 1
      os.exists(pending.head / RebuildingStore.LostCrlStateFile) should be(true)
      CopyFixtures.phaseOf(deviceDir, storeN(1)) should be(Some(Phase.Rebuilt(current.toString)))

  atest("a finished copy whose phase-param cannot be read is kept, its device unloaded, and its rebuild waits (RB-W22)"):
    // Taken for a foreign copy it would be retired, and the store rebuilt from scratch. An unreadable phase-param
    // leaves the device unloaded until a scan can read it (P6)
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val current = UUID.randomUUID()
    val copy = CopyFixtures.placeCopy(deviceDir, storeN(0), Phase.Rebuilt(current.toString), configured = false)
    val param = copy / CopyLayout.paramFile(Phase.Rebuilt("")).get
    // Its stat succeeds and its open fails (EACCES)
    os.perms.set(param, "---------")
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    def check(): Unit =
      val armed = recorded(host).armLookup(deviceA)
      checkAllNow(host)
      armed.success(deviceState(deviceA, Map(rebuildingIn(storeN(0), current))))

    val loadedWhileUnreadable = loadedDevices(host).contains(deviceA)
    val createdWhileUnreadable = factory.created.size
    os.perms.set(param, "rw-------")
    discoverNow(host)
    check()
    for
      _ <- yieldUntil(factory.created.nonEmpty)
    yield
      loadedWhileUnreadable should be(false)
      createdWhileUnreadable should be(0)
      loadedDevices(host).contains(deviceA) should be(true)
      factory.created.map(_.storeId).toList should be(List(storeN(0)))
      CopyFixtures.phaseOf(deviceDir, storeN(0)) should be(Some(Phase.Rebuilt(current.toString)))
      CopyFixtures.retiredCopies(deviceDir, storeN(0)) should be(Nil)

  atest("a rebuild that finishes after its entry moved to a new Rebuilding episode is not promoted (RB-W3)"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val rebuilt = StoreId(PoolId.BootstrapPoolId, 0)
    val earlier = UUID.randomUUID()
    val current = UUID.randomUUID()

    def setEntry(deviceId: StorageDeviceId, episode: UUID): Future[Unit] =
      for
        ptr <- client.getStorageDevicePointer(deviceId)
        kvos <- client.read(ptr)
        _ <- client.transactUntilSuccessful: tx =>
          Future.successful:
            tx.update(ptr, None, None,
              List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
              List(Insert(StorageDeviceState.StateKey, StorageDeviceState(kvos).setRebuilding(rebuilt, episode).encode())))
        _ <- waitForTransactionsToComplete()
      yield ()

    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      _ <- setEntry(realDeviceId, earlier)
      _ = injectLoadedDevice(host, new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      _ = armed.success(deviceState(realDeviceId, Map(rebuildingIn(rebuilt, earlier))))
      _ <- yieldUntil(factory.created.nonEmpty)
      // Re-placed away and back before any check of this device saw it
      _ <- setEntry(realDeviceId, current)
      _ = CopyFixtures.placeCopy(deviceDir, rebuilt, Phase.Rebuilt(earlier.toString), configured = false)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- yieldUntil(recorded(host).rebuildOutcomes.contains((realDeviceId, rebuilt)))
      finalState <- client.getStorageDeviceState(realDeviceId)
    yield
      recorded(host).rebuildOutcomes((realDeviceId, rebuilt)) should be(RebuildOutcome.Superseded)
      recorded(host).loadStoreByIdRequests should not contain((realDeviceId, rebuilt))
      finalState.stores(rebuilt).rebuildEpisode should be(Some(current))
      // Left for the current episode's rebuild to retire, and silent meanwhile: still the earlier episode's Rebuilt
      // copy, or already taken by that retire (moved to lost/, or on into pending-delete/), never loaded
      val left = CopyFixtures.phaseOf(deviceDir, rebuilt)
      (left == Some(Phase.Rebuilt(earlier.toString)) || left == Some(Phase.Lost) ||
        CopyFixtures.retiredCopies(deviceDir, rebuilt).size == 1) should be(true)
      hasRebuildWork(host, rebuilt) should be(true)

  atest("a superseded copy whose entry then leaves the device is retired by the Deleted Stores pass (RB-W9)"):
    val hostRoot = newHostDir()
    // Injected below, alone at its path: a device loaded from the same directory would register the same copies
    val deviceDir = hostRoot / os.up / "injected-device"
    os.makeDir.all(deviceDir)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)
    val rebuilt = StoreId(PoolId.BootstrapPoolId, 0)
    val earlier = UUID.randomUUID()
    val current = UUID.randomUUID()

    def setEntry(deviceId: StorageDeviceId, episode: UUID): Future[Unit] =
      for
        ptr <- client.getStorageDevicePointer(deviceId)
        kvos <- client.read(ptr)
        _ <- client.transactUntilSuccessful: tx =>
          Future.successful:
            tx.update(ptr, None, None,
              List(KeyRevision(StorageDeviceState.StateKey, kvos.contents(StorageDeviceState.StateKey).revision)),
              List(Insert(StorageDeviceState.StateKey, StorageDeviceState(kvos).setRebuilding(rebuilt, episode).encode())))
        _ <- waitForTransactionsToComplete()
      yield ()

    def pending: List[os.Path] =
      val dir = deviceDir / RebuildingStore.PendingDeleteDirectory
      if os.exists(dir) then os.list(dir).toList else Nil

    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      _ <- setEntry(realDeviceId, earlier)
      _ = injectLoadedDevice(host, new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      _ = armed.success(deviceState(realDeviceId, Map(rebuildingIn(rebuilt, earlier))))
      _ <- yieldUntil(factory.created.nonEmpty)
      _ <- setEntry(realDeviceId, current)
      _ = CopyFixtures.placeCopy(deviceDir, rebuilt, Phase.Rebuilt(earlier.toString), configured = false)
      // The check the Superseded outcome asks for finds the entry re-placed to another device, before the current
      // episode's rebuild could start here
      _ = recorded(host).armLookup(realDeviceId).success(deviceState(realDeviceId, Map()))
      // So does the check the retire's end asks for. The tree itself still names the current episode here: unarmed,
      // that check would start its rebuild
      retireCheck = recorded(host).armLookup(realDeviceId)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- awaitLoudly("the flip's outcome")(recorded(host).rebuildOutcomes.contains((realDeviceId, rebuilt)))
      // Retired into pending-delete, its record gone with it
      _ <- awaitLoudly("the retire of the superseded copy")(CopyFixtures.copyPath(deviceDir, rebuilt).isEmpty &&
             !host.control.copyRegistry.device(realDeviceId).exists(_.copies.contains(rebuilt)))
      _ <- awaitLoudly("the check the retire's end asks for")(recorded(host).armedLookupsLeft(realDeviceId) == 0)
      _ = retireCheck.success(deviceState(realDeviceId, Map()))
      _ <- awaitLoudly("that check's end")(!host.control.reconciler.activeDeviceChecks.contains(realDeviceId))
    yield
      recorded(host).rebuildOutcomes((realDeviceId, rebuilt)) should be(RebuildOutcome.Superseded)
      factory.created should have size 1
      pending should have size 1
      os.exists(pending.head / RebuildingStore.LostCrlStateFile) should be(true)
      host.control.router.silentStores should not contain rebuilt

  atest("a copy whose flip failed permanently, whose entry then leaves the device, is retired (RB-W9)"):
    val hostRoot = newHostDir()
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    // Not registered in the tree, so the flip's getStorageDevicePointer fails permanently
    val synthetic = StorageDeviceId(UUID.fromString("cccccccc-0000-0000-0000-000000000004"))
    val deviceDir = hostRoot / "storage-devices" / "synth-d"
    os.makeDir.all(deviceDir)
    injectLoadedDevice(host, new LocalStorageDeviceState(
      synthetic, deviceDir, deviceDir / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
    def pending: List[os.Path] =
      val dir = deviceDir / RebuildingStore.PendingDeleteDirectory
      if os.exists(dir) then os.list(dir).toList else Nil

    val first = recorded(host).armLookup(synthetic)
    checkAllNow(host)
    first.success(deviceState(synthetic, Map(rebuilding(storeN(0)))))

    for
      _ <- awaitLoudly("the rebuild to start")(factory.created.size == 1)
      _ = CopyFixtures.placeCopy(deviceDir, storeN(0), Phase.Rebuilt(""), configured = false)
      _ = factory.created.head.completeFromDisk()
      _ <- awaitLoudly("the flip's failure and its backoff")(
             scheduler(host).pending.contains(Host.RebuildRetryInitialDelay))
      // Re-placed during the backoff: its retry's check finds no entry here
      _ = recorded(host).armLookup(synthetic).success(deviceState(synthetic, Map()))
      _ = runRebuildRetries(host)
      // Retired into pending-delete, its record gone with it
      _ <- awaitLoudly("the retire of the unpromoted copy")(CopyFixtures.copyPath(deviceDir, storeN(0)).isEmpty &&
             !host.control.copyRegistry.device(synthetic).exists(_.copies.contains(storeN(0))))
    yield
      factory.created should have size 1
      pending should have size 1
      os.exists(pending.head / RebuildingStore.LostCrlStateFile) should be(true)
      host.control.router.silentStores should not contain storeN(0)

  atest("an unpromoted rebuilt copy does not silence the store served from another device here (X-W31)"):
    // The store came to be served from another device of this host (a same-host transfer or re-placement) while this
    // device's rebuild ran. The copy left unpromoted is recorded offline on its own device only: marking the router
    // by store id would stop the served store's repair scans and keep its own device's shutdown from closing it
    val hostRoot = newHostDir()
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    // Not registered in the tree, so the flip's getStorageDevicePointer fails permanently
    val synthetic = StorageDeviceId(UUID.fromString("cccccccc-0000-0000-0000-000000000005"))
    val deviceDir = hostRoot / "storage-devices" / "synth-e"
    os.makeDir.all(deviceDir)
    val local = new LocalStorageDeviceState(synthetic, deviceDir, deviceDir / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir))
    injectLoadedDevice(host, local)

    val first = recorded(host).armLookup(synthetic)
    checkAllNow(host)
    first.success(deviceState(synthetic, Map(rebuilding(storeN(0)))))

    for
      _ <- awaitLoudly("the rebuild to start")(factory.created.size == 1)
      _ = installServedElsewhere(host, storeN(0))
      _ = CopyFixtures.placeCopy(deviceDir, storeN(0), Phase.Rebuilt(""), configured = false)
      _ = factory.created.head.completeFromDisk()
      // The finished copy registered, its flip failed for good and its backoff scheduled
      _ <- awaitLoudly("the flip's failure and its backoff")(
             host.control.copyRegistry.heldOffline(local, storeN(0)) &&
             scheduler(host).pending.contains(Host.RebuildRetryInitialDelay))
    yield
      // Offline on its own device, held for its rebuild's retry (its Rebuild work, Queued)
      host.control.copyRegistry.heldOffline(local, storeN(0)) should be(true)
      host.control.router.get(storeN(0)).isDefined should be(true)
      host.control.router.isOffline(storeN(0)) should be(false)
      // The queued rebuild on this device does not stop the served store's repair scans (R20)
      host.control.currentView.repairable should contain(storeN(0))
      // Nothing the registry's updates threw was swallowed
      host.control.copyRegistry.takeRegistryErrors() should be(Vector())

  atest("a rebuilding store stays silent when another device here retires its old copy (RB-W23)"):
    // replaceRebuild moved the store's rebuild between two devices of this host. The destination never held the store,
    // so only its rebuild work names it there; the source's Deleted Stores pass retiring its old copy must not
    // unsilence it
    val hostRoot = newHostDir()
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    def synthetic(n: Int): LocalStorageDeviceState =
      val id = StorageDeviceId(UUID.fromString(s"cccccccc-0000-0000-0000-00000000010$n"))
      val dir = hostRoot / "storage-devices" / s"synth-w23-$n"
      os.makeDir.all(dir)
      new LocalStorageDeviceState(id, dir, dir / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(dir))
    val source = synthetic(0)
    val destination = synthetic(1)
    writeStoreConfig(source.devicePath, storeN(0))
    injectLoadedDevice(host, source)
    injectLoadedDevice(host, destination)

    val firstSource = recorded(host).armLookup(source.storageDeviceId)
    val firstDestination = recorded(host).armLookup(destination.storageDeviceId)
    checkAllNow(host)
    // The destination reconciles first, so the source's forget is the last word
    firstDestination.success(deviceState(destination.storageDeviceId, Map(rebuilding(storeN(0)))))
    firstSource.success(deviceState(source.storageDeviceId, Map()))

    for
      _ <- yieldUntil(factory.created.nonEmpty)
      _ <- yieldUntil(host.control.copyRegistry.device(source.storageDeviceId).exists(!_.copies.contains(storeN(0))))
      _ <- yieldUntil(host.control.reconciler.activeDeviceChecks.isEmpty)
    yield
      hasRebuildWork(host, storeN(0)) should be(true)
      host.control.router.silentStores should contain(storeN(0))

  /** Pumps transactions until `factory` has created a rebuild. Silent on exhaustion: callers
   *  assert on it. */
  private def completeRebuildsStarted(factory: RecordingRebuildFactory, rounds: Int = 50): Future[Unit] =
    if factory.created.nonEmpty || rounds == 0 then
      Future.unit
    else
      for
        _ <- waitForTransactionsToComplete()
        _ <- yieldUntil(factory.created.nonEmpty, 20)
        _ <- completeRebuildsStarted(factory, rounds - 1)
      yield ()

  atest("a rebuild on a tombstoned device is discarded, not loaded"):
    val hostRoot = newHostDir()
    val deviceDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory)

    // Create and then tombstone the device
    for
      deviceSetId <- client.createStorageDeviceSet("test-set", 0, None)
      realDeviceId <- client.createStorageDevice(HostId.BootstrapHostId, deviceSetId)
      ptr <- client.getStorageDevicePointer(realDeviceId)
      kvos <- client.read(ptr)
      state = StorageDeviceState(kvos)
      // Add Rebuilding entry
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val newState = state.setStoreEntry(storeN(0),
            StorageDeviceState.StoreStatus.Rebuilding, None)
          val reqs = List(KeyRevision(StorageDeviceState.StateKey,
            kvos.contents(StorageDeviceState.StateKey).revision))
          val ops = List(Insert(StorageDeviceState.StateKey, newState.encode()))
          tx.update(ptr, None, None, reqs, ops)
      _ <- waitForTransactionsToComplete()
      // Tombstone the device by zeroing both IDs
      kvos2 <- client.read(ptr)
      state2 = StorageDeviceState(kvos2)
      _ <- client.transactUntilSuccessful: tx =>
        Future.successful:
          val tombstoned = state2.copy(
            storageDeviceId = fixed_ids.FailedStorageDeviceId,
            hostId = fixed_ids.FailedHostId,
            status = StorageDeviceState.DeviceStatus.Failed)
          val reqs = List(KeyRevision(StorageDeviceState.StateKey,
            kvos2.contents(StorageDeviceState.StateKey).revision))
          val ops = List(Insert(StorageDeviceState.StateKey, tombstoned.encode()))
          tx.update(ptr, None, None, reqs, ops)
      _ <- waitForTransactionsToComplete()
      // Create the store directory that the rebuild would have placed
      storePath = CopyFixtures.placeCopy(deviceDir, storeN(0), Phase.Rebuilt(""), configured = false)
      _ = os.write(storePath / "marker.txt", "rebuilt store")
      // Inject device and trigger rebuild
      _ = injectLoadedDevice(host, new LocalStorageDeviceState(
        realDeviceId, deviceDir, deviceDir / StorageDeviceConfig.configFilename, new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
      armed = recorded(host).armLookup(realDeviceId)
      _ = checkAllNow(host)
      readState = deviceState(realDeviceId, Map(rebuilding(storeN(0))))
      _ = armed.success(readState)
      _ <- yieldUntil(factory.created.nonEmpty)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      _ <- yieldUntil(CopyFixtures.copyPath(deviceDir, storeN(0)).isEmpty, 200)
    yield
      // Store should NOT be loaded (no loadStoreById call for the real device)
      recorded(host).loadStoreByIdRequests.exists(_._1 == realDeviceId) should be(false)
      // Store directory should be discarded
      CopyFixtures.copyPath(deviceDir, storeN(0)) should be(None)
      // Nothing puts the store here any more, so its offline mark is gone
      host.control.router.silentStores should not contain storeN(0)
      hasRebuildWork(host, storeN(0)) should be(false)

  atest("a permanently failed flip is logged and releases its slot"):
    val hostRoot = newHostDir()
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    // Use synthetic IDs not registered in the tree - inject manually to avoid auto-scan
    val syntheticA = StorageDeviceId(UUID.fromString("cccccccc-0000-0000-0000-000000000001"))
    val syntheticB = StorageDeviceId(UUID.fromString("dddddddd-0000-0000-0000-000000000002"))
    val deviceDir = hostRoot / "storage-devices" / "synth-a"
    val deviceDir2 = hostRoot / "storage-devices" / "synth-b"
    os.makeDir.all(deviceDir)
    os.makeDir.all(deviceDir2)

    // syntheticA is NOT registered in the tree, so getStorageDevicePointer will throw NoSuchElementException
    // This exercises the Failure(t) branch in markRebuiltStoreActive's onComplete

    // Inject both devices manually (no writeDevice, so auto-scan won't find them)
    injectLoadedDevice(host, new LocalStorageDeviceState(
      syntheticA, deviceDir, deviceDir / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
    injectLoadedDevice(host, new LocalStorageDeviceState(
      syntheticB, deviceDir2, deviceDir2 / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir2)))

    val first = recorded(host).armLookup(syntheticA)
    checkAllNow(host)
    first.success(deviceState(syntheticA, Map(rebuilding(storeN(0)))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      // Arm a second lookup for syntheticB before completing the first rebuild
      second = recorded(host).armLookup(syntheticB)
      _ = factory.created.head.completeFromDisk()
      _ <- waitForTransactionsToComplete()
      // The flip transaction will fail with NoSuchElementException (syntheticA not in tree)
      // which should be logged, and the slot should be released so syntheticB's rebuild can start
      _ = second.success(deviceState(syntheticB, Map(rebuilding(storeN(1)))))
      _ <- yieldUntil(factory.created.size == 2, 200)
    yield
      // Store 0 should NOT be loaded (the flip failed)
      recorded(host).loadStoreByIdRequests.exists(_._1 == syntheticA) should be(false)
      // Store 1 should eventually be created (slot was released)
      factory.created.map(_.storeId).toSet should contain(storeN(1))

  test("the rebuild retry backoff doubles from its initial delay up to its cap"):
    import scala.concurrent.duration.*
    StoreRebuilds.rebuildRetryDelay(0) should be(Host.RebuildRetryInitialDelay)
    StoreRebuilds.rebuildRetryDelay(1) should be(Host.RebuildRetryInitialDelay * 2)
    StoreRebuilds.rebuildRetryDelay(2) should be(Host.RebuildRetryInitialDelay * 4)
    StoreRebuilds.rebuildRetryDelay(50) should be(Host.RebuildRetryMaxDelay)
    StoreRebuilds.rebuildRetryDelay(Int.MaxValue) should be(Host.RebuildRetryMaxDelay)

  atest("a failed rebuild pass is retried after a backoff that grows with each failure (Rebuild F5)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)
    val rebuildingState = deviceState(deviceA, Map(rebuilding(storeN(0))))

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(rebuildingState)

    def retriesPending = scheduler(host).pending.filter(d =>
      d >= Host.RebuildRetryInitialDelay && d <= Host.RebuildRetryMaxDelay)

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ = factory.created.head.promise.failure(new Exception("disk on fire"))
      _ <- yieldUntil(retriesPending.nonEmpty)
      firstDelay = retriesPending
      _ = recorded(host).armLookup(deviceA).success(rebuildingState)
      _ = runRebuildRetries(host)
      _ <- yieldUntil(factory.created.size == 2)
      _ = factory.created(1).promise.failure(new Exception("disk still on fire"))
      _ <- yieldUntil(retriesPending.nonEmpty)
      secondDelay = retriesPending
    yield
      firstDelay should be(List(Host.RebuildRetryInitialDelay))
      secondDelay should be(List(Host.RebuildRetryInitialDelay * 2))
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(0)))

  atest("a permanently failed flip does not restart its rebuild at once, but after a backoff (Rebuild F11)"):
    val hostRoot = newHostDir()
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)

    // Not registered in the tree, so the flip's getStorageDevicePointer fails permanently
    val synthetic = StorageDeviceId(UUID.fromString("cccccccc-0000-0000-0000-000000000003"))
    val deviceDir = hostRoot / "storage-devices" / "synth-c"
    os.makeDir.all(deviceDir)
    injectLoadedDevice(host, new LocalStorageDeviceState(
      synthetic, deviceDir, deviceDir / "dummy.file", new TestNetwork.TestCRL(), host.control.deviceIos.forPath(deviceDir)))
    val rebuildingState = deviceState(synthetic, Map(rebuilding(storeN(0))))

    val first = recorded(host).armLookup(synthetic)
    checkAllNow(host)
    first.success(rebuildingState)

    for
      _ <- yieldUntil(factory.created.size == 1)
      // Pre-completed: a re-check of this device right after the failed flip would consume it and restart the store
      _ = recorded(host).armLookup(synthetic).success(rebuildingState)
      _ = factory.created.head.placeAndComplete()
      _ <- awaitLoudly("the flip's failure and its backoff")(scheduler(host).pending.contains(Host.RebuildRetryInitialDelay))
      _ <- yieldUntil(factory.created.size == 2, 20)
      restartedImmediately = factory.created.size
      _ = runRebuildRetries(host)
      _ <- yieldUntil(factory.created.size == 2)
    yield
      restartedImmediately should be(1)
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(0)))
      recorded(host).loadStoreByIdRequests.exists(_._1 == synthetic) should be(false)

  atest("a rebuild whose entry leaves its device is cancelled and its staging copy deleted (Rebuild F12)"):
    val hostRoot = newHostDir()
    val devDir = writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 2)
    def staging(n: Int): os.Path = devDir / RebuildingStore.RebuildDirectory / storeN(n).directoryName

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuilding(storeN(0)), rebuilding(storeN(1)))))

    for
      _ <- yieldUntil(factory.created.size == 2)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      _ = List(0, 1, 2).foreach(n => os.makeDir.all(staging(n)))
      // Store 0 re-placed elsewhere; store 2's staging copy was left by an earlier rebuild here
      reconciled = recorded(host).armLookup(deviceA)
      _ = host.control.reconciler.checkStorageDevice(deviceA)
      _ = reconciled.success(deviceState(deviceA, Map(rebuilding(storeN(1)))))
      _ <- yieldUntil(factory.created.head.cancelled)
      runningCopyKept = os.exists(staging(0))
      _ = recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(rebuilding(storeN(1)))))
      _ = factory.created.head.promise.failure(RebuildingStore.RebuildCancelled(storeN(0)))
      _ <- yieldUntil(!os.exists(staging(0)))
    yield
      factory.created.head.cancelled should be(true)
      factory.created(1).cancelled should be(false)
      // Kept while its rebuild was still running, deleted by the check its cancel asked for
      runningCopyKept should be(true)
      os.exists(staging(0)) should be(false)
      os.exists(staging(1)) should be(true)
      os.exists(staging(2)) should be(false)
      // Not restarted: nothing lists it here
      factory.created.map(_.storeId).toList should be(List(storeN(0), storeN(1)))

  atest("a rebuild whose entry leaves its device, running or queued, is no longer silenced (Rebuild F7)"):
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", deviceA)
    val factory = new RecordingRebuildFactory
    val host = newHost(hostRoot, storeRebuildFactory = factory, maxConcurrentRebuilds = 1)
    val other = storeN(2)

    val first = recorded(host).armLookup(deviceA)
    checkAllNow(host)
    first.success(deviceState(deviceA, Map(rebuilding(storeN(0)), rebuilding(storeN(1)), rebuilding(other))))

    for
      _ <- yieldUntil(factory.created.size == 1)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      silencedAtStart = host.control.router.silentStores
      // Stores 0 (running) and 1 (queued) re-placed elsewhere; store 2 still queued here
      reconciled = recorded(host).armLookup(deviceA)
      _ = host.control.reconciler.checkStorageDevice(deviceA)
      _ = reconciled.success(deviceState(deviceA, Map(rebuilding(other))))
      _ <- yieldUntil(factory.created.head.cancelled)
      _ <- yieldUntil(!host.control.reconciler.activeDeviceChecks.contains(deviceA))
      queuedCleared = !host.control.router.silentStores.contains(storeN(1))
      runningKept = host.control.router.silentStores.contains(storeN(0))
      _ = recorded(host).armLookup(deviceA).success(deviceState(deviceA, Map(rebuilding(other))))
      _ = factory.created.head.promise.failure(RebuildingStore.RebuildCancelled(storeN(0)))
      _ <- yieldUntil(!host.control.router.silentStores.contains(storeN(0)))
    yield
      silencedAtStart should contain allOf (storeN(0), storeN(1), other)
      queuedCleared should be(true)
      // Still silent while its cancelled rebuild winds down
      runningKept should be(true)
      host.control.router.silentStores should not contain storeN(0)
      host.control.router.silentStores should contain(other)

package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, LogCapture, PinAudit, TestNetwork}
import io.github.aspen_ddp.aspen.client.{ObjectState as ClientObjectState, ReadLocks, ReadTimeout, Transaction}
import io.github.aspen_ddp.aspen.client.internal.transaction.{MissedUpdateMarker, UnackedCommitEntry}
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.{MissedUnackedCommit, MissedUpdate}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Delete, Insert, Key, KeyValueObjectPointer, ObjectId,
                                           ObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionHorizon, TransactionId}
import io.github.aspen_ddp.aspen.common.network.{AdmitWrites, OpenWriteHold, ReadResponse, TxPrepare, TxResolved}
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}
import io.github.aspen_ddp.aspen.server.store.backend.RepairSlotOccupied
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS, SECONDS}
import scala.concurrent.{Future, Promise}

class StoreRepairerSuite extends IntegrationTestSuite with ReadOutage with org.scalatest.ParallelTestExecution:

  private val storeId = StoreId(PoolId.BootstrapPoolId, 0.toByte)

  /** The host's wall clock while set, else the real one */
  @volatile private var stoppedHostClock: Option[Long] = None

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    testHostOptions.copy(wallClockMillis = () => stoppedHostClock.getOrElse(System.currentTimeMillis()))

  /** Duplicated rather than shared with MissedUpdateFinalizationAction on purpose: a bug in the
    * key layout must not cancel itself out between the writer and the reader.
    */
  private def buildErrorKey(poolIndex: Byte, objectId: ObjectId): Key =
    val bb = ByteBuffer.allocate(17)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.put(poolIndex)
    bb.putLong(objectId.uuid.getMostSignificantBits)
    bb.putLong(objectId.uuid.getLeastSignificantBits)
    Key(bb.array())

  /** Duplicated rather than shared with MissedUpdateFinalizationAction for the same reason as
    * buildErrorKey: [missedTimestamp:8][objectType:1][storePointer...], big-endian. Type codes: 0 Data, 1 KeyValue,
    * 2 unknown. The objects these tests allocate are KeyValue objects
    */
  private def buildErrorValue(missedTimestamp: HLCTimestamp, storePointer: Array[Byte],
                              objectType: Byte = 1): Value =
    val bb = ByteBuffer.allocate(8 + 1 + storePointer.length)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.putLong(missedTimestamp.asLong)
    bb.put(objectType)
    bb.put(storePointer)
    Value(bb.array())

  /** Records what the service asked the host to do, and lets the test make the store depart.
    * `duringRepair` runs before a repair completes, standing in for live traffic that lands
    * while the repair is underway.
    */
  private class RecordingTarget(hosted: List[StoreId],
                                duringRepair: ObjectId => Future[Unit] = _ => Future.unit)
      extends RepairTarget:
    val departed = new AtomicBoolean(false)
    @volatile var repairs: List[ObjectId] = Nil
    @volatile var deletions: List[(ObjectId, Seq[Byte])] = Nil
    /** The device each hosted store is on here: by default the one the bootstrap pool's entries name */
    @volatile var device: Option[StorageDeviceId] = Some(StorageDeviceId.BootstrapStorageDeviceId)

    override def localDevice(sid: StoreId): Option[StorageDeviceId] = if hosted.contains(sid) then device else None

    def repairableStoreIds: List[StoreId] = if departed.get then Nil else hosted

    def isRepairable(storeId: StoreId): Boolean = repairableStoreIds.contains(storeId)

    def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false

    def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
      p.success(RepairSnapshot.missing(pointer.id))

    def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                  p: Promise[ReconcileResult]): Unit =
      synchronized { repairs = repairs :+ os.pointer.id }
      p.completeWith(duringRepair(os.pointer.id).map(_ => ReconcileResult(Set(), false, false)))

    def repairDelete(sid: StoreId, objectId: ObjectId,
                     storePointer: Array[Byte], completion: Promise[Unit]): Unit =
      synchronized { deletions = deletions :+ (objectId, storePointer.toSeq) }
      completion.success(())

  private def errorTree: Future[TieredKeyValueList] =
    client.getStoragePool(PoolId.BootstrapPoolId).map(_.errorTree)

  /** Seeds an errorTree entry directly. Provoking a real missed update is not deterministic in
    * TestNetwork, and the entry's shape is all StoreRepairer cares about.
    */
  private def seedErrorEntry(objectId: ObjectId, storePointer: Array[Byte],
                             missedTimestamp: HLCTimestamp = HLCTimestamp.Zero, objectType: Byte = 1): Future[Unit] =
    errorTree.flatMap: tree =>
      val tx: Transaction = TestTransactions.replaySafe(client.newRepairTransaction())
      given Transaction = tx
      tx.replaySafe("test")
      tree.set(buildErrorKey(0.toByte, objectId), buildErrorValue(missedTimestamp, storePointer, objectType))
        .flatMap: _ =>
          tx.commit().map(_ => ())

  /** Removes the object's allocationTree entry, standing in for an AllocationFinalizationAction that has yet to run
    * (repair-process 9.2): the object is live, and only its record is missing
    */
  private def forgetAllocation(objectId: ObjectId): Future[Unit] =
    val key = Key(objectId.toBytes)
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      held <- pool.allocationTree.get(key)
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- pool.allocationTree.delete(key, None, List(KeyValueUpdate.KeyRevision(key, held.get.revision)))(using tx)
      _ <- tx.commit()
      gone <- pool.allocationTree.get(key)
    yield
      gone shouldBe None

  private def errorEntryExists(objectId: ObjectId): Future[Boolean] =
    errorTree.flatMap(_.get(buildErrorKey(0.toByte, objectId))).map(_.isDefined)

  /** Allocates a real object. AllocationFinalizationAction writes the allocationTree entry, so
    * nothing here has to fake one -- waiting for the transaction to settle is enough.
    */
  private def allocateObject(): Future[ObjectId] = allocateObjectPointer().map(_.id)

  private def allocateObjectPointer(): Future[KeyValueObjectPointer] =
    val f = client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      for
        pool <- client.getStoragePool(PoolId.BootstrapPoolId)
        allocator = new PoolObjectAllocator(client, pool)
        ptr <- allocator.allocateKeyValueObject(Map(Key(Array[Byte](9)) -> Value(Array[Byte](9))))
      yield ptr
    for
      ptr <- f
      _ <- net.waitForTransactionsToComplete()
    yield ptr

  /** Commits a fresh update to the object and returns its new timestamp. No required revision,
    * as with TKVL inserts: the object's timestamp must advance anyway.
    */
  private def updateObject(ptr: KeyValueObjectPointer): Future[HLCTimestamp] =
    for
      _ <- client.transactUntilSuccessful: tx =>
             tx.replaySafe("test")
             val key = Key(Array[Byte](9))
             client.read(ptr).map: kvos =>
               tx.update(ptr, None, None, List(io.github.aspen_ddp.aspen.client.TestTransactions.keyCheck(kvos, key)), List(Insert(key, Array[Byte](10))))
      _ <- net.waitForTransactionsToComplete()
      os <- client.read(ptr)
    yield os.timestamp

  private def entryDeletionTracking(entryPool: PoolId): Future[(Boolean, Boolean)] =
    val oid = ObjectId(UUID.randomUUID())
    @volatile var tracked = false
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)),
                                 testingOnlyBeforeEntryDelete = (_, tx) => tracked = tx.missedUpdateTrackingEnabled)
    for
      _ <- seedErrorEntry(oid, Array[Byte](1))
      tree <- errorTree
      value <- tree.get(buildErrorKey(0.toByte, oid))
      _ <- repairer.deleteEntryIfUnchanged(entryPool, tree, value.get.revision, buildErrorKey(0.toByte, oid))
      exists <- errorEntryExists(oid)
    yield (tracked, exists)

  test("an entry deletion about another pool keeps missed-update tracking"):
    entryDeletionTracking(PoolId(UUID.randomUUID())).map: (tracked, exists) =>
      tracked should be (true)
      exists should be (false)

  test("an entry deletion in the bootstrap pool's own trees runs untracked"):
    entryDeletionTracking(PoolId.BootstrapPoolId).map: (tracked, exists) =>
      tracked should be (false)
      exists should be (false)

  test("an entry whose object is in the allocation tree is repaired and the entry removed"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    for
      ptr <- allocateObjectPointer()
      os <- client.read(ptr)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1, 2, 3), os.timestamp)
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      target.repairs should contain (ptr.id)
      result.repaired shouldBe 1
      result.deferred shouldBe 0
      stillThere shouldBe false

  test("an entry whose object read never completes is deferred, and the scan goes on to later entries"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target, objectReadTimeout = FiniteDuration(200, MILLISECONDS))
    for
      stuck <- allocateObjectPointer()
      healthy <- allocateObjectPointer()
      stuckState <- client.read(stuck)
      healthyState <- client.read(healthy)
      _ <- seedErrorEntry(stuck.id, Array[Byte](1), stuckState.timestamp)
      _ <- seedErrorEntry(healthy.id, Array[Byte](2), healthyState.timestamp)
      first <- net.withObjectReadsSilenced(Set(stuck.id)):
                 within(FiniteDuration(10, SECONDS), "the scan")(repairer.scan(storeId, RepairPolicy.Default))
      stuckKept <- errorEntryExists(stuck.id)
      healthyKept <- errorEntryExists(healthy.id)
      second <- repairer.scan(storeId, RepairPolicy.Default)
      stuckKeptAfter <- errorEntryExists(stuck.id)
    yield
      first.repaired shouldBe 1
      first.deferred shouldBe 1
      withClue("the stuck object's entry stays for a later pass: ")(stuckKept shouldBe true)
      healthyKept shouldBe false
      withClue("once its object reads again, a later scan repairs it: "):
        second.repaired shouldBe 1
        stuckKeptAfter shouldBe false

  test("a store whose pool records it on another host is not scanned, so its entries stay for that host"):
    val target = RecordingTarget(List(storeId))
    for
      ptr <- allocateObjectPointer()
      os <- client.read(ptr)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1, 2, 3), os.timestamp)
      elsewhere <- StoreRepairer(client, target, Some(HostId(new UUID(5, 5)))).scan(storeId, RepairPolicy.Default)
      keptForOwner <- errorEntryExists(ptr.id)
      repairsElsewhere = target.repairs
      owned <- StoreRepairer(client, target, Some(HostId.BootstrapHostId)).scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      elsewhere.seen shouldBe 0
      repairsElsewhere shouldBe Nil
      keptForOwner shouldBe true
      owned.repaired shouldBe 1
      stillThere shouldBe false

  /** Rewrites the pool's entry for the store to name `hostId` and `deviceId`, as a transfer would */
  private def movePoolEntry(sid: StoreId, hostId: HostId, deviceId: StorageDeviceId): Future[Unit] =
    client.transactUntilSuccessful: tx =>
      for
        ptr <- client.getStoragePoolPointer(sid.poolId)
        kvos <- client.read(ptr)
      yield
        val cfg = StoragePoolState(kvos)
        cfg.stores(sid.poolIndex) = StoragePoolState.StoreEntry(hostId, deviceId)
        tx.update(ptr, None, None,
          List(KeyValueUpdate.KeyRevision(StoragePoolState.ConfigKey, kvos.contents(StoragePoolState.ConfigKey).revision)),
          List(Insert(StoragePoolState.ConfigKey, cfg.encode())))

  test("a store whose pool records it on this host but another device is not scanned"):
    val target = RecordingTarget(List(storeId))
    target.device = Some(StorageDeviceId(new UUID(6, 6)))
    for
      ptr <- allocateObjectPointer()
      os <- client.read(ptr)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1, 2, 3), os.timestamp)
      result <- StoreRepairer(client, target, Some(HostId.BootstrapHostId)).scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      result.seen shouldBe 0
      target.repairs shouldBe Nil
      stillThere shouldBe true

  test("a store with no device in the host's view is not scanned"):
    val target = RecordingTarget(List(storeId))
    target.device = None
    for
      ptr <- allocateObjectPointer()
      os <- client.read(ptr)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1, 2, 3), os.timestamp)
      result <- StoreRepairer(client, target, Some(HostId.BootstrapHostId)).scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      result.seen shouldBe 0
      target.repairs shouldBe Nil
      stillThere shouldBe true

  test("a scan stops deleting entries once the pool moves the store elsewhere"):
    val target = RecordingTarget(List(storeId))
    // The objects in the order the walk reaches them: the pool moves the store before the second's install
    @volatile var reconciled = List[ObjectId]()
    val state = newState()
    val repairer = StoreRepairer(client, target, Some(HostId.BootstrapHostId), ownershipRecheck = Duration.Zero,
      maxEntriesPerScan = 1,
      testingOnlyBeforeReconcile = (_, ptr) =>
        reconciled = reconciled :+ ptr.id
        if reconciled.size == 2 then
          movePoolEntry(storeId, HostId(new UUID(5, 5)), StorageDeviceId.BootstrapStorageDeviceId)
        else
          Future.unit)
    for
      a <- allocateObjectPointer()
      b <- allocateObjectPointer()
      osA <- client.read(a)
      osB <- client.read(b)
      _ <- seedErrorEntry(a.id, Array[Byte](1), osA.timestamp)
      _ <- seedErrorEntry(b.id, Array[Byte](1), osB.timestamp)
      result <- repairer.scan(storeId, RepairPolicy.Default, state = state)
      firstThere <- errorEntryExists(reconciled.head)
      secondThere <- errorEntryExists(reconciled(1))
    yield
      reconciled.toSet shouldBe Set(a.id, b.id)
      result.repaired shouldBe 1
      firstThere shouldBe false
      secondThere shouldBe true
      withClue("the entry whose delete the fence kept back was not handled: "):
        state.errorLap.start().from shouldBe buildErrorKey(0.toByte, reconciled(1))

  test("an entry is removed when its object was updated again after the miss"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    for
      ptr <- allocateObjectPointer()
      missed <- client.read(ptr).map(_.timestamp)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1), missed)
      // The update lands after the entry was written, so the entry's key timestamp predates it
      updated <- updateObject(ptr)
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      updated should be > missed
      result.repaired shouldBe 1
      result.deferred shouldBe 0
      stillThere shouldBe false

  test("an entry whose missed update is newer than the repaired state is left in place"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    for
      ptr <- allocateObjectPointer()
      os <- client.read(ptr)
      _ <- seedErrorEntry(ptr.id, Array[Byte](1), HLCTimestamp.happensAfter(os.timestamp))
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      target.repairs should contain (ptr.id)
      result.repaired shouldBe 0
      result.deferred shouldBe 1
      stillThere shouldBe true

  test("an update missed while the repair is underway leaves the entry in place"):
    // The repair reads the object, then the store misses an update and the entry is rewritten
    // with that update's timestamp before the repair completes.
    @volatile var ptr: Option[KeyValueObjectPointer] = None
    val target = RecordingTarget(List(storeId), duringRepair = objectId =>
      for
        missed <- updateObject(ptr.get)
        _ <- seedErrorEntry(objectId, Array[Byte](1), missed)
      yield ())
    val repairer = StoreRepairer(client, target)
    for
      p <- allocateObjectPointer()
      _ = ptr = Some(p)
      os <- client.read(p)
      _ <- seedErrorEntry(p.id, Array[Byte](1), os.timestamp)
      _ <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(p.id)
    yield
      target.repairs should contain (p.id)
      stillThere shouldBe true

  test("an aged entry with no allocation is deleted from the store and the tree"):
    val objectId = ObjectId(new UUID(7, 7))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    // minErrorEntryAgeForDeletion of zero makes a freshly seeded entry immediately eligible.
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](4, 5))
      result <- repairer.scan(storeId, policy)
      stillThere <- errorEntryExists(objectId)
    yield
      target.deletions shouldBe List((objectId, Seq[Byte](4, 5)))
      result.repaired shouldBe 1
      stillThere shouldBe false

  test("an empty store pointer reaches repairDelete as empty bytes"):
    val objectId = ObjectId(new UUID(8, 8))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte]())
      _ <- repairer.scan(storeId, policy)
    yield
      target.deletions shouldBe List((objectId, Seq.empty[Byte]))

  test("a fresh entry with no allocation is deferred, not deleted"):
    val objectId = ObjectId(new UUID(9, 9))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    for
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(objectId)
    yield
      target.deletions shouldBe Nil
      result.seen shouldBe 1
      result.deferred shouldBe 1
      result.repaired shouldBe 0
      stillThere shouldBe true

  // repair-process 9.2, clock skew: the age gate compares the repairing host's HLC with the marker transaction's, so a
  // repairer whose clock runs ahead opens it early. It only paces: the read decides, and a committed allocation its
  // stores have not applied yet reads as AllocationPending, never as a deletion: the read waits for the allocation to
  // apply (the stores park it) and then finds the object live. An age of zero is the gate a fast enough repairing clock
  // sees
  test("an entry past the age gate whose allocation has committed but not yet applied is kept, not deleted (G8)"):
    @volatile var allocating: Option[TransactionId] = None
    @volatile var held: List[TxResolved] = Nil
    net.recordTxMessage =
      case p: TxPrepare if allocating.isEmpty && p.txd.allocatingObjects.nonEmpty =>
        allocating = Some(p.transactionId)
        false
      case _ => false
    // No store learns the outcome, so every commit voter holds the allocation unapplied
    net.dropTxMessage =
      case r: TxResolved if allocating.contains(r.transactionId) =>
        synchronized { held = r :: held }
        true
      case _ => false
    def pumpFor(millis: Long): Future[Unit] =
      val until = System.nanoTime() + millis * 1000000
      def loop(): Future[Unit] =
        if System.nanoTime() > until then Future.unit
        else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
      loop()
    val target = RecordingTarget(List(storeId))
    for
      ptr <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        client.getStoragePool(PoolId.BootstrapPoolId).flatMap: pool =>
          new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(Key(Array[Byte](9)) -> Value(Array[Byte](9))))
      listed <- client.getStoragePool(PoolId.BootstrapPoolId).flatMap(_.allocationTree.get(Key(ptr.id.toBytes)))
      _ <- seedErrorEntry(ptr.id, ptr.storePointer)
      scan = StoreRepairer(client, target).scan(storeId, noDeletionAge)
      _ <- pumpFor(300)
      scanDoneEarly = scan.isCompleted
      deletionsEarly = target.deletions
      _ = net.dropTxMessage = _ => false
      _ = net.recordTxMessage = _ => false
      _ = synchronized(held).foreach(net.deliverTransactionMessage)
      result <- scan
      _ <- net.waitForTransactionsToComplete()
      after <- client.read(ptr)
    yield
      listed shouldBe None
      held should not be empty
      withClue("the scan's read waited for the allocation to apply: "):
        scanDoneEarly shouldBe false
        deletionsEarly shouldBe Nil
      target.deletions shouldBe Nil
      result.seen shouldBe 1
      after.pointer.id shouldBe ptr.id

  /** A RecordingTarget whose repair writes fail as an FSIF store's do over a foreign occupant of the slot */
  private def occupiedTarget(occupant: ObjectId): RecordingTarget = new RecordingTarget(List(storeId)):
    override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                           p: Promise[ReconcileResult]): Unit =
      synchronized { repairs = repairs :+ os.pointer.id }
      p.failure(new RepairSlotOccupied(os.pointer.id, occupant))

  test("a repair over a foreign occupant the allocation tree does not list drops the occupant and keeps the entry"):
    // repair-process 6.5: a missed delete of the occupant left it in the slot the repaired object now has
    val occupant = ObjectId(new UUID(21, 21))
    val target = occupiedTarget(occupant)
    val repairer = StoreRepairer(client, target)
    for
      ptr <- allocateObjectPointer()
      _ <- seedErrorEntry(ptr.id, ptr.storePointer)
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      target.repairs shouldBe List(ptr.id)
      target.deletions shouldBe List((occupant, ptr.storePointer.toSeq))
      result.deferred shouldBe 1
      stillThere shouldBe true

  test("a repair over a foreign occupant leaves it when the repaired object was deleted after its read"):
    // repair-process 6.5: the slot freed by that deletion may hold a live object the allocation tree does not list yet
    val occupant = ObjectId(new UUID(23, 23))
    val target = occupiedTarget(occupant)
    val repairer = StoreRepairer(client, target, testingOnlyBeforeReconcile = (_, ptr) =>
      client.read(ptr.asInstanceOf[KeyValueObjectPointer]).flatMap: os =>
        client.transactUntilSuccessful: tx =>
          tx.setRefcount(ptr, os.refcount, ObjectRefcount(os.refcount.updateSerial + 1, 0))
          Future.unit
      .flatMap(_ => net.waitForTransactionsToComplete()))
    for
      ptr <- allocateObjectPointer()
      _ <- seedErrorEntry(ptr.id, ptr.storePointer)
      result <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      target.repairs shouldBe List(ptr.id)
      target.deletions shouldBe Nil
      result.deferred shouldBe 1
      stillThere shouldBe true

  test("a repair over a foreign occupant the allocation tree still lists leaves the occupant"):
    for
      occupant <- allocateObjectPointer()
      ptr <- allocateObjectPointer()
      target = occupiedTarget(occupant.id)
      _ <- seedErrorEntry(ptr.id, ptr.storePointer)
      result <- StoreRepairer(client, target).scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(ptr.id)
    yield
      target.deletions shouldBe Nil
      result.deferred shouldBe 1
      stillThere shouldBe true

  test("an aged entry of unknown type is deleted only on a proof, and a live one is left"):
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    val gone = ObjectId(new UUID(22, 22))
    for
      live <- allocateObjectPointer()
      _ <- forgetAllocation(live.id)
      _ <- seedErrorEntry(gone, Array[Byte](1), objectType = 2)
      _ <- seedErrorEntry(live.id, live.storePointer, objectType = 2)
      target = RecordingTarget(List(storeId))
      _ <- StoreRepairer(client, target).scan(storeId, policy)
      goneEntry <- errorEntryExists(gone)
      liveEntry <- errorEntryExists(live.id)
    yield
      target.deletions shouldBe List((gone, Seq[Byte](1)))
      target.repairs shouldBe Nil
      goneEntry shouldBe false
      liveEntry shouldBe true

  test("a store that departs mid-scan stops receiving repair calls"):
    val objectId = ObjectId(new UUID(10, 10))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      _ = target.departed.set(true)
      result <- repairer.scan(storeId, policy)
      stillThere <- errorEntryExists(objectId)
    yield
      target.deletions shouldBe Nil
      result.seen shouldBe 0
      stillThere shouldBe true

  test("a failed deletion leaves the error tree entry in place"):
    val objectId = ObjectId(new UUID(11, 11))
    val failing = new RepairTarget:
      def repairableStoreIds: List[StoreId] = List(storeId)
      def isRepairable(storeId: StoreId): Boolean = repairableStoreIds.contains(storeId)
      def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
      def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
        p.failure(StoreNotHosted(sid))
      def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                    p: Promise[ReconcileResult]): Unit =
        p.failure(StoreNotHosted(sid))
      def repairDelete(sid: StoreId, oid: ObjectId,
                       sp: Array[Byte], completion: Promise[Unit]): Unit =
        completion.failure(StoreNotHosted(sid))
    val repairer = StoreRepairer(client, failing)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      _ <- repairer.scan(storeId, policy)
      stillThere <- errorEntryExists(objectId)
    yield
      stillThere shouldBe true

  test("a deletion the store defers while the object is in use keeps the entry for a later pass"):
    // repair-process 9.2: Frontend.deleteObjectForRepair refuses while a read, commit or transaction is on the object
    val objectId = ObjectId(new UUID(11, 12))
    var refuse = true
    var deletes = 0
    val busy = new RepairTarget:
      def repairableStoreIds: List[StoreId] = List(storeId)
      def isRepairable(storeId: StoreId): Boolean = repairableStoreIds.contains(storeId)
      def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
      def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
        p.failure(StoreNotHosted(sid))
      def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                    p: Promise[ReconcileResult]): Unit =
        p.failure(StoreNotHosted(sid))
      def repairDelete(sid: StoreId, oid: ObjectId,
                       sp: Array[Byte], completion: Promise[Unit]): Unit =
        if refuse then completion.failure(new io.github.aspen_ddp.aspen.server.store.Frontend.RepairDeleteDeferred("busy"))
        else
          deletes += 1
          completion.success(())
    val repairer = StoreRepairer(client, busy)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      _ <- repairer.scan(storeId, policy)
      deferred <- errorEntryExists(objectId)
      _ = refuse = false
      _ <- repairer.scan(storeId, policy)
      gone <- errorEntryExists(objectId)
    yield
      deferred shouldBe true
      deletes shouldBe 1
      gone shouldBe false

  test("a failed update leaves the error tree entry in place"):
    val failing = new RepairTarget:
      def repairableStoreIds: List[StoreId] = List(storeId)
      def isRepairable(storeId: StoreId): Boolean = repairableStoreIds.contains(storeId)
      def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = false
      def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
        p.failure(StoreNotHosted(sid))
      def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                    p: Promise[ReconcileResult]): Unit =
        p.failure(StoreNotHosted(sid))
      def repairDelete(sid: StoreId, oid: ObjectId,
                       sp: Array[Byte], completion: Promise[Unit]): Unit =
        completion.failure(StoreNotHosted(sid))
    val repairer = StoreRepairer(client, failing)
    for
      objectId <- allocateObject()
      _ <- seedErrorEntry(objectId, Array[Byte](2))
      _ <- repairer.scan(storeId, RepairPolicy.Default)
      stillThere <- errorEntryExists(objectId)
    yield
      stillThere shouldBe true

  // Idempotence only. This does NOT prove the recursion fix: in TestNetwork the store that
  // misses updates is index 2, so a re-tracking regression would write its entry outside the
  // [0,1) range this scan covers. Task 1's missedUpdateTrackingEnabled test is the direct proof
  // that repair transactions disable tracking; this one checks a drained range stays drained.
  test("a second scan after a drained tree finds nothing"):
    val objectId = ObjectId(new UUID(12, 12))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      first <- repairer.scan(storeId, policy)
      _ <- net.waitForTransactionsToComplete()
      second <- repairer.scan(storeId, policy)
    yield
      first.seen shouldBe 1
      second.seen shouldBe 0

  test("a malformed errorTree entry does not hang the scan"):
    val objectId = ObjectId(new UUID(13, 13))
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      // Seed a too-short key (only 5 bytes instead of 17) directly into the errorTree
      tree <- errorTree
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- tree.set(Key(Array[Byte](0, 1, 2, 3, 4)), Value(Array[Byte]()))(using tx)
      _ <- tx.commit()
      // Seed a valid entry after the malformed one to prove the scan continued
      _ <- seedErrorEntry(objectId, Array[Byte](1))
      result <- repairer.scan(storeId, policy)
      validEntryStillThere <- errorEntryExists(objectId)
    yield
      // Both entries count as seen -- the malformed one is counted before it is decoded -- but
      // only the valid one is repaired. The point is that the scan completes at all: before the
      // decode was moved inside a Future, the throw escaped foreachInRange's failure handling
      // and left the walk's promise uncompleted, hanging this scan forever.
      target.deletions shouldBe List((objectId, Seq[Byte](1)))
      result.seen shouldBe 2
      result.repaired shouldBe 1
      validEntryStillThere shouldBe false

  // ---- Repair through the live host -----------------------------------------------------------
  //
  // TestNetwork can make a store miss a transaction outright: while its transaction messages are dropped it hears
  // nothing of the transaction, so the finalizer marks it in the errorTree. Dropping another store for the next
  // transaction makes the first one part of that transaction's write threshold, so it applies it.

  private def sid(i: Int): StoreId = net.stores(i).storeId

  /** The state store `i` has persisted for an object */
  private def stored(i: Int, id: ObjectId): Option[io.github.aspen_ddp.aspen.server.store.ObjectState] =
    net.stores(i).m.get(id)

  /** Whether store `i` holds a live copy. MapBackend keeps a deleted object's zero-refcount state; repairDelete drops
    * it
    */
  private def storeHasObject(i: Int, id: ObjectId): Boolean = stored(i, id).exists(_.metadata.refcount.count > 0)

  private def storeKeys(i: Int, ptr: KeyValueObjectPointer): Set[Key] =
    stored(i, ptr.id).flatMap(_.kvState).map(_.content.keySet).getOrElse(Set())

  private def storeRefcount(i: Int, ptr: DataObjectPointer): Option[ObjectRefcount] =
    stored(i, ptr.id).map(_.metadata.refcount)

  /** The keys of store `i`'s errorTree entries */
  private def errorEntries(i: Int): Future[List[Key]] =
    @volatile var keys: List[Key] = Nil
    val min = Key(Array[Byte](i.toByte))
    val max = Key(Array[Byte]((i + 1).toByte))
    for
      tree <- errorTree
      _ <- tree.foreachInRange(min, max, (_, key, _) => { synchronized { keys = key :: keys }; Future.unit })
    yield keys

  /** The keys of store `i`'s UnackedCommits entries */
  private def unackedEntries(i: Int): Future[List[Key]] =
    @volatile var keys: List[Key] = Nil
    val min = Key(Array[Byte](i.toByte))
    val max = Key(Array[Byte]((i + 1).toByte))
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      _ <- pool.unackedCommitsTree.foreachInRange(min, max,
             (_, key, _) => { synchronized { keys = key :: keys }; Future.unit })
    yield keys

  /** Deletes store `i`'s errorTree entries, so that only its UnackedCommits entries drive its repair */
  private def dropErrorEntries(i: Int): Future[Unit] =
    for
      keys <- errorEntries(i)
      tree <- errorTree
      _ <- keys.foldLeft(Future.unit): (f, key) =>
             f.flatMap: _ =>
               val tx = TestTransactions.replaySafe(client.newRepairTransaction())
               tree.delete(key)(using tx).flatMap(_ => pump(tx.commit(), deadline())).map(_ => ())
      _ <- settle()
      remaining <- errorEntries(i)
    yield
      remaining shouldBe empty

  /** Completes with `f`, draining the host's events while it is pending: the host only queues repair work */
  private def pump[T](f: Future[T], deadline: Long): Future[T] =
    if f.isCompleted then
      f
    else if System.nanoTime() > deadline then
      net.printTransactionStatus()
      Future.failed(new AssertionError("Timed out pumping events"))
    else
      Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => pump(f, deadline))

  private def deadline(): Long = System.nanoTime() + Duration(30, SECONDS).toNanos

  /** Completes once store `i` joins transactions started from now on (TestNetwork.loadFloorPassed), draining events */
  private def untilLoadFloorPassed(i: Int, until: Long = deadline()): Future[Unit] =
    if net.loadFloorPassed(net.stores(i).storeId) then
      Future.unit
    else if System.nanoTime() > until then
      Future.failed(new AssertionError(s"store $i never passed its load floor"))
    else
      Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => untilLoadFloorPassed(i, until))

  /** Completes once no host has transactions, draining the host's events meanwhile. Finalization actions, the
    * errorTree marks among them, need events drained after their last message
    */
  private def settle(until: Long = deadline()): Future[Unit] =
    net.handleEvents()
    if !net.hasTransactions then
      Future.unit
    else if System.nanoTime() > until then
      net.printTransactionStatus()
      Future.failed(new AssertionError("Transactions never completed"))
    else
      Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => settle(until))

  /** Commits a transaction built by `build` that store `i` misses outright: none of its messages reach the store.
    * The store is reported offline meanwhile, so it is not chosen as the transaction's designated leader
    */
  private def missedBy(i: Int)(build: Transaction => Unit): Future[Unit] = missedByTx(i)(build).map(_ => ())

  /** missedBy, completing with the missed transaction's id. `newTx` makes the transaction: a
    * `client.newRepairTransaction()` commits an untracked write, one the store misses with no entry recorded
    */
  private def missedByTx(i: Int, newTx: => Transaction = client.newTransaction())
                        (build: Transaction => Unit): Future[TransactionId] =
    missedByTxAsync(i, newTx)(tx => { build(tx); Future.unit })

  /** missedByTx for a `build` that completes asynchronously, as a TKVL write does */
  private def missedByTxAsync(i: Int, newTx: => Transaction)(build: Transaction => Future[Unit]): Future[TransactionId] =
    net.unreachableStores = Set(sid(i))
    val tx = TestTransactions.replaySafe(newTx)
    build(tx).flatMap: _ =>
      net.droppedTx = net.droppedTx + ((sid(i), tx.id))
      pump(tx.commit(), deadline())
    .transformWith: committed =>
      settle().transform: settled =>
        net.droppedTx = net.droppedTx - ((sid(i), tx.id))
        net.unreachableStores = Set()
        committed.flatMap(_ => settled).map(_ => tx.id)

  /** missedByTx, standing in for a commit voter that crashed holding its vote and dropped it on recovery: its copies
    * lack the change, and it has the UnackedCommits entry the finalizer writes for a voter that sent no TxCommitted,
    * naming `objects`. A store that missed the transaction outright gets no entry: it never voted
    */
  private def missedByCrashedVoter(i: Int, objects: ObjectPointer*)(build: Transaction => Unit): Future[TransactionId] =
    val start = HLCTimestamp.now
    for
      txid <- missedByTx(i)(build)
      entry = MissedUnackedCommit(sid(i), txid, UnackedCommitEntry(start, None, objects.toList))
      _ <- pump(client.missedUpdateMarker.mark(Nil, List(entry)), deadline())
      _ <- settle()
    yield txid

  /** Scans store `i` through the live host until its errorTree and UnackedCommits ranges are empty */
  private def scanUntilQuiet(i: Int, repairer: StoreRepairer = StoreRepairer(client, SeamTarget()),
                             passes: Int = 20): Future[Unit] =
    for
      _ <- settle()
      _ <- pump(repairer.scan(sid(i), RepairPolicy.Default), deadline())
      _ <- settle()
      errors <- errorEntries(i)
      unacked <- unackedEntries(i)
      remaining = errors ++ unacked
      _ <- if remaining.isEmpty then Future.unit
           else if passes <= 1 then Future.failed(new AssertionError(s"store $i never went quiet: $remaining"))
           else scanUntilQuiet(i, repairer, passes - 1)
    yield ()

  private def scanAllUntilQuiet(): Future[Unit] =
    (0 until net.stores.size).foldLeft(Future.unit)((f, i) => f.flatMap(_ => scanUntilQuiet(i)))

  private val k0 = Key(Array[Byte](0))
  private val k1 = Key(Array[Byte](1))
  private val k2 = Key(Array[Byte](2))
  private val k3 = Key(Array[Byte](3))

  /** A KeyValue object every store holds, with `initial` as its content */
  private def sharedKVObject(initial: Map[Key, Value]): Future[KeyValueObjectPointer] =
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateKeyValueObject(initial)
               yield p
      _ <- scanAllUntilQuiet()
    yield
      withClue("every store holds the object before the scenario: "):
        (0 until net.stores.size).foreach(i => storeKeys(i, ptr) shouldBe initial.keySet)
      ptr

  /** A revision-less update of `ptr`. Each Delete requires its key's revision as an online store holds it, and each
    * Insert `Exists` or `DoesNotExist` as most online stores hold it (a store that missed a write may differ): the
    * builder refuses an unchecked write (BlindKeyValueWrite)
    */
  private def kvUpdate(ptr: KeyValueObjectPointer, ops: List[io.github.aspen_ddp.aspen.common.objects.KeyValueOperation])
                      (tx: Transaction): Unit =
    val online = (0 until net.stores.size).filterNot(i => net.unreachableStores.contains(sid(i)))
    def heldAt(key: Key) = online.map(i => stored(i, ptr.id).flatMap(_.kvState).flatMap(_.content.get(key)))
    val checks = ops.collect {
      case d: io.github.aspen_ddp.aspen.common.objects.Delete =>
        KeyValueUpdate.KeyRevision(d.key, heldAt(d.key).flatten.head.revision)
      case i: Insert =>
        val held = heldAt(i.key)
        if held.count(_.nonEmpty) * 2 > held.size then KeyValueUpdate.Exists(i.key)
        else KeyValueUpdate.DoesNotExist(i.key)
    }
    tx.update(ptr, None, None, checks, ops)

  test("a store that missed a KV insert and then applied a later update to another key gets the missed key"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- missedBy(0)(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      marked <- errorEntries(2)
      _ = withClue("store 2 missed only the first insert: "):
            storeKeys(2, kvPtr) shouldBe Set(k0, k2)
            marked should not be empty
      _ <- scanUntilQuiet(2)
      remaining <- errorEntries(2)
    yield
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      remaining shouldBe empty

  test("a store that missed a KV delete and then applied a later update to another key loses the deleted key"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(io.github.aspen_ddp.aspen.common.objects.Delete(k1))))
      _ <- missedBy(0)(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      marked <- errorEntries(2)
      _ = withClue("store 2 missed only the delete: "):
            storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
            marked should not be empty
      _ <- scanUntilQuiet(2)
      remaining <- errorEntries(2)
    yield
      storeKeys(2, kvPtr) should not contain k1
      storeKeys(2, kvPtr) shouldBe Set(k0, k2)
      remaining shouldBe empty

  test("a store that missed a refcount change on a DataObject and then applied a later data write gets the refcount"):
    for
      dataPtr <- client.transactUntilSuccessful: tx =>
                   given Transaction = tx
                   tx.replaySafe("test")
                   for
                     pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                     p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
                   yield p
      _ <- scanAllUntilQuiet()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedBy(2)(_.setRefcount(dataPtr, before.refcount, expected))
      _ <- missedBy(0)(_.overwrite(dataPtr, before.revision, DataBuffer(Array[Byte](2))))
      marked <- errorEntries(2)
      _ = withClue("store 2 missed only the refcount change: "):
            storeRefcount(2, dataPtr) shouldBe Some(before.refcount)
            stored(2, dataPtr.id).map(_.data.getByteArray.toSeq) shouldBe Some(Seq[Byte](2))
            marked should not be empty
      _ <- scanUntilQuiet(2)
      remaining <- errorEntries(2)
    yield
      storeRefcount(2, dataPtr) shouldBe Some(expected)
      remaining shouldBe empty

  test("a store that missed a DataObject data write and then applied a later refcount change gets the missed data"):
    for
      dataPtr <- client.transactUntilSuccessful: tx =>
                   given Transaction = tx
                   tx.replaySafe("test")
                   for
                     pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                     p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
                   yield p
      _ <- scanAllUntilQuiet()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedBy(2)(_.overwrite(dataPtr, before.revision, DataBuffer(Array[Byte](2))))
      _ <- missedBy(0)(_.setRefcount(dataPtr, before.refcount, expected))
      marked <- errorEntries(2)
      _ = withClue("store 2 missed only the data write: "):
            storeRefcount(2, dataPtr) shouldBe Some(expected)
            stored(2, dataPtr.id).map(_.data.getByteArray.toSeq) shouldBe Some(Seq[Byte](1))
            marked should not be empty
      _ <- scanUntilQuiet(2)
      after <- client.read(dataPtr)
      remaining <- errorEntries(2)
    yield
      stored(2, dataPtr.id).map(_.data.getByteArray.toSeq) shouldBe Some(Seq[Byte](2))
      stored(2, dataPtr.id).map(_.metadata.revision) shouldBe Some(after.revision)
      storeRefcount(2, dataPtr) shouldBe Some(expected)
      remaining shouldBe empty

  test("a commit applied between the snapshot and the install survives and is retried next pass"):
    // The repair reads the object before k3 is inserted, so the read lacks k3. The store applies the insert before
    // the install: only the snapshot check keeps the install from deleting it
    @volatile var target: Option[KeyValueObjectPointer] = None
    @volatile var paused = false
    val repairer = StoreRepairer(client, SeamTarget(), testingOnlyBeforeReconcile = (s, ptr) =>
      if !paused && s == sid(2) && target.exists(_.id == ptr.id) then
        paused = true
        missedBy(0)(kvUpdate(target.get, List(Insert(k3, Array[Byte](3)))))
      else
        Future.unit)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ = target = Some(kvPtr)
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- pump(repairer.scan(sid(2), RepairPolicy.Default), deadline())
      _ <- settle()
      afterFirstPass <- errorEntries(2)
      keysAfterFirstPass = storeKeys(2, kvPtr)
      _ <- scanUntilQuiet(2, repairer)
      remaining <- errorEntries(2)
    yield
      paused shouldBe true
      keysAfterFirstPass should contain (k3)
      keysAfterFirstPass should contain (k1)
      afterFirstPass should not be empty
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k3)
      remaining shouldBe empty

  /** Builds and starts committing a transaction whose messages are held back from every store: it takes its start
    * timestamp now but reaches no store until `deliver`. Completes with the transaction's id, its commit, and
    * `deliver`, which hands the held prepares to every store but those in `missing`, and keeps dropping every message
    * of it to those (they miss it outright). They are reported offline while it is built, so none leads it: a leader
    * whose messages are dropped would stall it. The commit settles only after `deliver`
    */
  private def heldTx(missing: Set[Int] = Set())(build: Transaction => Unit)
                    : Future[(TransactionId, Future[Unit], () => Future[Unit])] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    build(tx)
    val held = scala.collection.mutable.ListBuffer[TxPrepare]()
    net.recordTxMessage = m => m.transactionId == tx.id
    net.dropTxMessage = m => m.transactionId == tx.id
    net.unreachableStores = missing.map(sid)
    val committed = tx.commit().map(_ => ())

    def untilHeld(until: Long): Future[Unit] =
      val prepares = net.takeRecordedTxMessages().collect { case p: TxPrepare => p }
      held ++= prepares
      if held.map(_.to).toSet.size == net.stores.size then Future.unit
      else if System.nanoTime() > until then Future.failed(new AssertionError("prepares never sent"))
      else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => untilHeld(until))

    def deliver(): Future[Unit] =
      val dropped = missing.map(sid)
      net.recordTxMessage = _ => false
      net.dropTxMessage = _ => false
      net.unreachableStores = dropped
      net.droppedTx = net.droppedTx ++ dropped.map(s => (s, tx.id))
      held.filterNot(p => dropped.contains(p.to)).foreach(net.deliverTransactionMessage)
      pump(committed, deadline()).transformWith: c =>
        settle().transform: s =>
          net.droppedTx = net.droppedTx -- dropped.map(s => (s, tx.id))
          net.unreachableStores = Set()
          c.flatMap(_ => s)

    untilHeld(deadline()).map: _ =>
      net.unreachableStores = Set()
      (tx.id, committed, () => deliver())

  /** Store `i`'s object timestamp for `ptr` */
  private def storeTimestamp(i: Int, ptr: ObjectPointer): Option[HLCTimestamp] =
    stored(i, ptr.id).map(_.metadata.timestamp)

  test("an entry for a blind write applied ahead of an earlier-started one completes in one pass (repair F3)"):
    // T0 starts first but applies last on every store; store 2 misses T1. The entry records T1's start. Applies keep
    // the object timestamp monotone, so the read's timestamp reaches T1's start and the gate passes
    val repairer = StoreRepairer(client, SeamTarget())
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      (_, _, deliverT0) <- heldTx()(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      t1Applied = storeTimestamp(0, kvPtr).get
      _ <- deliverT0()
      marked <- errorEntries(2)
      _ = withClue("store 2 missed only T1, and T0 applied last without lowering the timestamp: "):
            storeKeys(2, kvPtr) shouldBe Set(k0, k2)
            storeKeys(0, kvPtr) shouldBe Set(k0, k1, k2)
            storeTimestamp(0, kvPtr) shouldBe Some(t1Applied)
            marked should not be empty
      _ <- pass(2, repairer, DeferralState())
      remaining <- errorEntries(2)
    yield
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      remaining shouldBe empty

  /** Store 2 misses T2 (inserting k2), so its entry for the object holds T2's start. A repair pass reads the object,
    * and before it reconciles, T (inserting k1), started before T2, commits without store 2 and its finalizer marks
    * the object at T's start, older than the held mark. Returns the object, T's id, a timestamp no later than T's
    * start, and the repairer, whose reconcile counter for store 2 is `reconciles`
    */
  private def markedDuringRepair(reconciles: java.util.concurrent.atomic.AtomicInteger)
      : Future[(KeyValueObjectPointer, TransactionId, HLCTimestamp, () => Future[Unit], StoreRepairer)] =
    @volatile var target: Option[ObjectId] = None
    @volatile var deliverT: Option[() => Future[Unit]] = None
    val repairer = StoreRepairer(client, SeamTarget(), testingOnlyBeforeReconcile = (s, ptr) =>
      if s == sid(2) && target.contains(ptr.id) then
        reconciles.incrementAndGet()
        deliverT match
          case Some(deliver) =>
            deliverT = None
            deliver()
          case None => Future.unit
      else
        Future.unit)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      beforeT = HLCTimestamp.now
      (txid, _, deliver) <- heldTx(missing = Set(2))(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      marks <- errorEntries(2)
      _ = withClue("store 2 missed T2 and holds T2's entry: "):
            storeKeys(2, kvPtr) shouldBe Set(k0)
            marks should not be empty
      _ = target = Some(kvPtr.id)
    yield (kvPtr, txid, beforeT, () => { deliverT = Some(deliver); Future.unit }, repairer)

  test("a mark for an earlier-started transaction committed during a repair keeps the entry for the next pass (RP-W1)"):
    val reconciles = java.util.concurrent.atomic.AtomicInteger(0)
    for
      (kvPtr, _, _, armT, repairer) <- markedDuringRepair(reconciles)
      _ <- armT()
      _ <- pass(2, repairer, DeferralState())
      afterFirstPass <- errorEntries(2)
      keysAfterFirstPass = storeKeys(2, kvPtr)
      _ <- scanUntilQuiet(2, repairer)
    yield
      withClue("the first pass installed a read older than T, and T's older mark kept the entry: "):
        keysAfterFirstPass shouldBe Set(k0, k2)
        afterFirstPass should not be empty
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)

  test("an errorTree pass whose entry delete fails does not stand in for a UnackedCommits entry (RP-W1)"):
    val reconciles = java.util.concurrent.atomic.AtomicInteger(0)
    for
      (kvPtr, txid, beforeT, armT, repairer) <- markedDuringRepair(reconciles)
      // Store 2 owes T as a voter that forgot it without applying
      entry = MissedUnackedCommit(sid(2), txid, UnackedCommitEntry(beforeT, None, List(kvPtr)))
      _ <- pump(new MissedUpdateMarker(client).mark(Nil, List(entry)), deadline())
      _ <- settle()
      _ <- armT()
      _ <- pass(2, repairer, DeferralState())
      entries <- unackedEntries(2)
    yield
      withClue("the UnackedCommits entry reconciles the object itself, after T committed: "):
        reconciles.get shouldBe 2
        storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      entries shouldBe empty

  test("an entry whose missed transaction started before the store's copied timestamp completes with its content"):
    // Store 2's copy is installed by repair from a read, so its timestamp is copied (as a rebuild's is), and is
    // later than T0's start: T0 started before that read but reaches the other stores only afterwards. The entry for
    // T0 completes only once a read reflects T0, and the install gives store 2 T0's key
    val repairer = StoreRepairer(client, SeamTarget())
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      (_, _, deliverT0) <- heldTx(missing = Set(2))(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- pass(2, repairer, DeferralState())
      copied = storeTimestamp(2, kvPtr).get
      afterCopy <- errorEntries(2)
      _ = withClue("store 2's copy was installed by repair: "):
            storeKeys(2, kvPtr) shouldBe Set(k0, k1)
            afterCopy shouldBe empty
      _ <- deliverT0()
      marked <- errorEntries(2)
      _ = withClue("store 2 missed T0, whose start precedes its copied timestamp: "):
            storeKeys(2, kvPtr) shouldBe Set(k0, k1)
            storeTimestamp(2, kvPtr) shouldBe Some(copied)
            marked should not be empty
      _ <- pass(2, repairer, DeferralState())
      remaining <- errorEntries(2)
    yield
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      remaining shouldBe empty

  // ---- UnackedCommits entries, deferral and proofs ---------------------------------------------------------------

  /** The live host, with test seams: `live` stands in for transactions a store still holds live, `lockedKeys` and
    * `objectLocked` for locks every read of an object reports. Only a proof transaction gets past those locks: the
    * reconciliation that follows a committed proof ignores what the read reported on the proven parts. `mayJoin`
    * stands in for the store's forget floor: by default every transaction is below it, as the host's would be once its
    * horizon passed, so these scenarios need not wait the horizon out (the host's own answer: HostRepairTargetSuite)
    */
  private class SeamTarget extends RepairTarget:
    @volatile var live: Set[(StoreId, TransactionId)] = Set()
    @volatile var mayJoin: (StoreId, HLCTimestamp) => Boolean = (_, _) => false
    override def mayJoinTransaction(storeId: StoreId, start: HLCTimestamp): Boolean = mayJoin(storeId, start)
    @volatile var lockedKeys: Map[ObjectId, Set[Key]] = Map()
    @volatile var objectLocked: Set[ObjectId] = Set()

    def repairableStoreIds: List[StoreId] = net.smgr.repairableStoreIds
    def isRepairable(storeId: StoreId): Boolean = net.smgr.isRepairable(storeId)
    def holdsTransaction(storeId: StoreId, txid: TransactionId): Boolean =
      live.contains((storeId, txid)) || net.smgr.holdsTransaction(storeId, txid)
    def snapshot(storeId: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
      net.smgr.snapshot(storeId, pointer, p)
    def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                  p: Promise[ReconcileResult]): Unit =
      val id = read.pointer.id
      read.readLocks = ReadLocks(read.readLocks.keys ++ lockedKeys.getOrElse(id, Set()),
                                 read.readLocks.objectLevel || objectLocked.contains(id))
      net.smgr.reconcile(storeId, snapshot, read, p)
    def repairDelete(storeId: StoreId, objectId: ObjectId, storePointer: Array[Byte], completion: Promise[Unit]): Unit =
      net.smgr.repairDelete(storeId, objectId, storePointer, completion)

  /** One scan of store `i`, then settle */
  private def pass(i: Int, repairer: StoreRepairer, deferral: DeferralState,
                   policy: RepairPolicy = RepairPolicy.Default): Future[ScanResult] =
    for
      _ <- settle()
      result <- pump(repairer.scan(sid(i), policy, deferral), deadline())
      _ <- settle()
    yield result

  private def passes(n: Int, i: Int, repairer: StoreRepairer, deferral: DeferralState): Future[Unit] =
    (1 to n).foldLeft(Future.unit)((f, _) => f.flatMap(_ => pass(i, repairer, deferral).map(_ => ())))

  private def sharedDataObject(): Future[DataObjectPointer] =
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
               yield p
      _ <- scanAllUntilQuiet()
    yield ptr

  test("a repair stale for several passes asks the store to wait for the object to settle, and completes (repair F8)"):
    // Store 2's copy is busy at every install unless the repair waits for it to settle (the Frontend side of that
    // wait: FrontendSuite "a repair asked to wait for its object to settle ...")
    @volatile var asked = List[Boolean]()
    val target = new SeamTarget:
      override def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        if storeId == sid(2) then synchronized { asked = snapshot.awaitSettle :: asked }
        if storeId == sid(2) && !snapshot.awaitSettle then p.success(ReconcileResult(Set(), false, stale = true))
        else super.reconcile(storeId, snapshot, read, p)
    val repairer = StoreRepairer(client, target)
    val deferral = DeferralState()
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- passes(StoreRepairer.ParkAfterStalePasses, 2, repairer, deferral)
      afterStale <- errorEntries(2)
      _ = withClue("each busy pass leaves the entry: "):
            afterStale should not be empty
            storeKeys(2, kvPtr) shouldBe Set(k0)
      _ <- pass(2, repairer, deferral)
      remaining <- errorEntries(2)
    yield
      asked.reverse shouldBe List.fill(StoreRepairer.ParkAfterStalePasses)(false) :+ true
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)
      remaining shouldBe empty
      deferral.size shouldBe 0

  test("a complete pass resets an entry's stale count, and a lock-deferred one keeps it"):
    Future.successful:
      val deferral = DeferralState()
      val key = Key(Array[Byte](1, 2, 3))
      val stale = ReconcileResult(Set(), false, stale = true)
      deferral.recordStale(key, stale) shouldBe 1
      deferral.recordStale(key, stale) shouldBe 2
      deferral.staleCount(key) shouldBe 2
      deferral.recordStale(key, ReconcileResult(Set(k0), false, stale = false)) shouldBe 0
      withClue("a repair that started waiting for the object goes on waiting: "):
        deferral.staleCount(key) shouldBe 2
      deferral.recordStale(key, ReconcileResult(Set(), false, stale = false)) shouldBe 0
      deferral.staleCount(key) shouldBe 0
      deferral.recordStale(key, stale) shouldBe 1
      deferral.clear(key)
      deferral.staleCount(key) shouldBe 0

  test("a UnackedCommits entry for a transaction the store holds live is skipped"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      before <- unackedEntries(2)
      _ = target.live += (sid(2) -> txid)
      result <- pass(2, repairer, DeferralState())
      after <- unackedEntries(2)
    yield
      before shouldBe List(UnackedCommitEntry.key(sid(2), txid))
      after shouldBe before
      result.unackedSeen shouldBe 1
      result.deferred shouldBe 1
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)

  // ---- Applied stub cleanup ---------------------------------------------------------------------------------------

  private def storeFrontend(i: Int) = net.smgr.control.router.loaded(sid(i)).frontend

  /** Gives store `i` an applied stub for `txid`, durable */
  private def writeStub(i: Int, txid: TransactionId): Future[Unit] =
    for
      _ <- pump(net.smgr.control.router.onStore(sid(i))(_.frontend.recordAppliedStub(txid, HLCTimestamp.now)(())), deadline())
      _ <- settle()
    yield ()

  private def hasStub(i: Int, txid: TransactionId): Boolean = storeFrontend(i).hasAppliedStub(txid)

  // A store expires its stubs itself (Frontend.expireStubs; transaction-recovery 5.4): the scan reads and drops none
  test("deleting an UnackedCommits entry leaves the store's stub for it"):
    val repairer = StoreRepairer(client, SeamTarget())
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      _ <- writeStub(2, txid)
      _ <- scanUntilQuiet(2, repairer)
      remaining <- unackedEntries(2)
    yield
      remaining shouldBe empty
      hasStub(2, txid) shouldBe true

  test("a UnackedCommits entry whose delete the ownership fence refuses keeps the entry"):
    // The pool moves store 2 to another host after the scan's first check, before the entry's delete, which re-checks
    // (ownershipRecheck = Duration.Zero): the entry stays for the store's current copy
    val target = new SeamTarget:
      override def localDevice(storeId: StoreId): Option[StorageDeviceId] = net.smgr.localDevice(storeId)
    val moved = new AtomicBoolean(false)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      poolState <- client.getStoragePoolState(sid(2).poolId)
      owner = poolState.stores(sid(2).poolIndex)
      repairer = StoreRepairer(client, target, Some(owner.hostId), ownershipRecheck = Duration.Zero,
        testingOnlyBeforeReconcile = (_, _) =>
          if moved.compareAndSet(false, true) then
            movePoolEntry(sid(2), HostId(new UUID(5, 5)), owner.storageDeviceId)
          else
            Future.unit)
      result <- pass(2, repairer, DeferralState())
      remaining <- unackedEntries(2)
    yield
      moved.get shouldBe true
      // The entry's object was reconciled, so only the fence kept its delete from running
      storeKeys(2, kvPtr) shouldBe Set(k0)
      result.repaired shouldBe 0
      remaining shouldBe List(UnackedCommitEntry.key(sid(2), txid))

  test("a scan cancelled part way starts no further entry and keeps the store's deferral state (repair F9)"):
    // Two objects, each with an entry, repaired one at a time. The first reconcile cancels the scan: the second entry is left untouched, and
    // the cancelled scan does not prune the deferral state by the few entries it saw
    val control = ScanControl()
    @volatile var reconciled = List[ObjectId]()
    val repairer = StoreRepairer(client, SeamTarget(), maxEntriesPerScan = 1, testingOnlyBeforeReconcile = (s, ptr) =>
      if s == sid(2) then
        synchronized { reconciled = ptr.id :: reconciled }
        control.cancel()
      Future.unit)
    val deferral = DeferralState()
    val unrelated = StoreRepairer.errorDeferralKey(Key(Array[Byte](2, 9)))
    deferral.record(unrelated, ReconcileResult(Set(k0), false, false))
    for
      a <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      b <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(a, List(Insert(k1, Array[Byte](1)))))
      _ <- missedBy(2)(kvUpdate(b, List(Insert(k1, Array[Byte](1)))))
      before <- errorEntries(2)
      _ = before.size shouldBe 2
      _ <- settle()
      result <- pump(repairer.scan(sid(2), RepairPolicy.Default, deferral, control), deadline())
      _ <- settle()
      after <- errorEntries(2)
    yield
      reconciled.size shouldBe 1
      result.seen shouldBe 1
      control.sawEntries shouldBe true
      after.size shouldBe 1
      deferral.deferredKeys(unrelated) shouldBe Some(Set(k0))

  test("a UnackedCommits entry is reconciled and deleted once the store no longer holds it"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      _ = target.live += (sid(2) -> txid)
      _ <- pass(2, repairer, DeferralState())
      held <- unackedEntries(2)
      _ = target.live = Set()
      _ <- scanUntilQuiet(2, repairer)
      remaining <- unackedEntries(2)
    yield
      held should not be empty
      remaining shouldBe empty
      storeKeys(2, kvPtr) should not contain k1
      storeKeys(2, kvPtr) shouldBe Set(k0)

  // A silent voter has an errorTree mark for every object its UnackedCommits entry names (the marker marks every store
  // that sent no TxCommitted). The errorTree pass's completed repair already covers the entry, so the UnackedCommits
  // pass does not read and reconcile the object a second time (repair-process 5.3)
  test("a UnackedCommits entry whose objects the errorTree pass repaired is deleted without reconciling them again"):
    @volatile var target: Option[ObjectId] = None
    val reconciles = java.util.concurrent.atomic.AtomicInteger(0)
    val repairer = StoreRepairer(client, SeamTarget(), testingOnlyBeforeReconcile = (s, ptr) =>
      if s == sid(2) && target.contains(ptr.id) then reconciles.incrementAndGet()
      Future.unit)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      _ = target = Some(kvPtr.id)
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      marks <- errorEntries(2)
      entries <- unackedEntries(2)
      result <- pass(2, repairer, DeferralState())
      remainingMarks <- errorEntries(2)
      remainingEntries <- unackedEntries(2)
    yield
      marks should not be empty
      entries shouldBe List(UnackedCommitEntry.key(sid(2), txid))
      remainingMarks shouldBe empty
      remainingEntries shouldBe empty
      result.unackedSeen shouldBe 1
      reconciles.get shouldBe 1
      storeKeys(2, kvPtr) shouldBe Set(k0)

  test("a UnackedCommits entry whose object's errorTree repair was deferred reconciles the object itself"):
    @volatile var target: Option[ObjectId] = None
    val reconciles = java.util.concurrent.atomic.AtomicInteger(0)
    val seam = SeamTarget()
    val repairer = StoreRepairer(client, seam, writeHold = WriteHoldPolicy.Disabled, testingOnlyBeforeReconcile = (s, ptr) =>
      if s == sid(2) && target.contains(ptr.id) then reconciles.incrementAndGet()
      Future.unit)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      _ = target = Some(kvPtr.id)
      _ <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ = seam.lockedKeys = Map(kvPtr.id -> Set(k1))
      _ <- pass(2, repairer, DeferralState())
      deferredReconciles = reconciles.get
      marks <- errorEntries(2)
      entries <- unackedEntries(2)
      _ = seam.lockedKeys = Map()
      _ <- scanUntilQuiet(2, repairer)
    yield
      withClue("a mark left deferred does not stand in for the entry's own reconcile: "):
        deferredReconciles shouldBe 2
        marks should not be empty
        entries should not be empty
      storeKeys(2, kvPtr) shouldBe Set(k0)

  test("an errorTree mark older than a UnackedCommits entry does not stand in for the entry's reconcile"):
    @volatile var target: Option[ObjectId] = None
    val reconciles = java.util.concurrent.atomic.AtomicInteger(0)
    val repairer = StoreRepairer(client, SeamTarget(), testingOnlyBeforeReconcile = (s, ptr) =>
      if s == sid(2) && target.contains(ptr.id) then reconciles.incrementAndGet()
      Future.unit)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ = target = Some(kvPtr.id)
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      // An entry for a transaction that started after the marked miss
      txid = TransactionId(UUID.randomUUID())
      later = MissedUnackedCommit(sid(2), txid, UnackedCommitEntry(HLCTimestamp.now, None, List(kvPtr)))
      _ <- pump(new MissedUpdateMarker(client).mark(Nil, List(later)), deadline())
      _ <- settle()
      _ = reconciles.set(0)
      _ <- pass(2, repairer, DeferralState())
      marks <- errorEntries(2)
      entries <- unackedEntries(2)
    yield
      withClue("the mark's repair completes, and the entry still reconciles the object: "):
        marks shouldBe empty
        reconciles.get shouldBe 2
      // No read reaches the entry's timestamp, so it stays
      entries shouldBe List(UnackedCommitEntry.key(sid(2), txid))
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)

  // A replay may create a Tx for T at a store whose floor T is still above, after the scan's holdsTransaction check,
  // and apply T late through the entry once its reconcile is done. Deleting the entry then would leave that apply
  // unrepaired (repair-process 5.4), so the entry waits until no new Tx for T can appear
  test("a UnackedCommits entry whose transaction the store may still join is left for a later pass"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      before <- unackedEntries(2)
      _ = target.mayJoin = (s, _) => s == sid(2)
      result <- pass(2, repairer, DeferralState())
      held <- unackedEntries(2)
      keysWhileJoinable = storeKeys(2, kvPtr)
      _ = target.mayJoin = (_, _) => false
      _ <- scanUntilQuiet(2, repairer)
      remaining <- unackedEntries(2)
    yield
      before shouldBe List(UnackedCommitEntry.key(sid(2), txid))
      withClue("while the store may join T the entry is neither reconciled nor deleted: "):
        held shouldBe before
        result.deferred shouldBe 1
        keysWhileJoinable shouldBe Set(k0, k1)
      remaining shouldBe empty
      storeKeys(2, kvPtr) shouldBe Set(k0)

  test("an errorTree entry whose transaction the store may still join is reconciled but kept for a later pass"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      before <- errorEntries(2)
      _ = target.mayJoin = (s, _) => s == sid(2)
      result <- pass(2, repairer, DeferralState())
      held <- errorEntries(2)
      keysWhileJoinable = storeKeys(2, kvPtr)
      _ = target.mayJoin = (_, _) => false
      _ <- scanUntilQuiet(2, repairer)
      remaining <- errorEntries(2)
    yield
      before should not be empty
      // A mark moves the entry to the newest miss, so the entry of an object written continually stays joinable:
      // the store must catch up on the object meanwhile, or it votes abort on every write and is marked again
      withClue("while the store may join the missed transaction its object is reconciled, but its entry kept: "):
        held shouldBe before
        result.deferred shouldBe before.size
        keysWhileJoinable shouldBe Set(k0, k1)
      remaining shouldBe empty
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)

  // The store's load floor may be lower after its next load (Frontend.loadFloorMillis), so its refusing the transaction
  // now does not make the entry safe to delete (repair-process 5.4)
  test("an errorTree entry whose transaction only the store's present load refuses is reconciled but kept until the horizon"):
    val repairer = StoreRepairer(client, net.smgr)
    def floorAbove(start: HLCTimestamp): Boolean =
      net.smgr.control.router.loaded(sid(2)).frontend.belowForgetFloor(start)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      missedAt = HLCTimestamp.now
      // Loaded by a clock set back, the store's floor, its load plus the lead, ends up just past the missed transaction:
      // it refuses that one and joins the repair's own at once
      _ = stoppedHostClock = Some(missedAt.wallTime - TransactionHorizon.MaxStartLead.toMillis + 1)
      _ <- pump(net.restartStore(net.stores(2)), deadline())
      _ = stoppedHostClock = None
      _ <- untilLoadFloorPassed(2)
      before <- errorEntries(2)
      refusedAtLoad = floorAbove(missedAt)
      result <- pass(2, repairer, DeferralState())
      held <- errorEntries(2)
      keysWhileYoung = storeKeys(2, kvPtr)
      // Every transaction from here on starts after `missedAt`, so within the horizon of this clock
      _ = stoppedHostClock = Some(missedAt.wallTime + net.smgr.transactionHorizon.toMillis + 1)
      _ <- pass(2, repairer, DeferralState())
      remaining <- errorEntries(2)
    yield
      refusedAtLoad shouldBe true
      before.size shouldBe 1
      withClue("within the horizon the object is reconciled and its entry kept: "):
        held shouldBe before
        result.deferred shouldBe 1
        keysWhileYoung shouldBe Set(k0, k1)
      withClue("once the horizon has passed: "):
        remaining shouldBe empty

  // A re-run finalizer, or a replay of its marker batch, can write an entry again after the scan deleted it (the
  // marker keeps no tombstone). The store held no Tx for the transaction when it was deleted and never rejoins one it
  // forgot, so the entry only costs a reconcile that changes nothing
  test("a UnackedCommits entry written again after the scan deleted it changes nothing and is deleted again"):
    val repairer = StoreRepairer(client, SeamTarget())
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- dropErrorEntries(2)
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      key = UnackedCommitEntry.key(sid(2), txid)
      entry <- pool.unackedCommitsTree.get(key).map(vs => UnackedCommitEntry.decode(vs.get.value.bytes))
      _ <- scanUntilQuiet(2, repairer)
      deleted <- unackedEntries(2)
      repaired = stored(2, kvPtr.id).map(_.metadata)
      _ <- pump(new MissedUpdateMarker(client).mark(Nil, List(MissedUnackedCommit(sid(2), txid, entry))), deadline())
      recreated <- unackedEntries(2)
      _ <- scanUntilQuiet(2, repairer)
      remaining <- unackedEntries(2)
    yield
      deleted shouldBe empty
      recreated shouldBe List(key)
      remaining shouldBe empty
      stored(2, kvPtr.id).map(_.metadata) shouldBe repaired
      storeKeys(2, kvPtr) shouldBe Set(k0)
      hasStub(2, txid) shouldBe false

  test("a UnackedCommits entry for a deleted object deletes it from the store"):
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, before.refcount.setCount(0)))
      _ <- dropErrorEntries(2)
      _ = withClue("store 2 missed the deletion: "):
            storeHasObject(2, dataPtr.id) shouldBe true
            storeHasObject(0, dataPtr.id) shouldBe false
      marked <- unackedEntries(2)
      _ <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState(), noDeletionAge)
      remaining <- unackedEntries(2)
    yield
      marked should not be empty
      storeHasObject(2, dataPtr.id) shouldBe false
      stored(2, dataPtr.id) shouldBe None
      remaining shouldBe empty

  // cross-document-review 2.6: a client keeps a deleted object's pointer and the last state it read (an application's
  // own pointer, amoebafs's cached inode or segment, a TKVL cached node), while one store missed the deletion and
  // still serves a live copy, a zombie slice. Nothing the client can build from that state reads or revives the
  // object: every store that applied the deletion fails each requirement on it (MissingObject), and the zombies are
  // at most width - writeThreshold stores, short of both thresholds. The zombie itself is unchanged, and repair
  // removes it.

  /** Commits a transaction `build` makes, completing with the failure it ends with */
  private def attemptFails(build: Transaction => Unit): Future[Throwable] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    build(tx)
    pump(tx.commit(), deadline()).failed.flatMap(e => settle().map(_ => e))

  private def provesDeletion(e: Throwable): Boolean = e match
    case io: io.github.aspen_ddp.aspen.client.InvalidObject => io.provesDeletion
    case _ => false

  test("a deleted DataObject's stale pointer and state cannot read or revive it through a zombie slice (G7)"):
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      deleted = before.refcount.setCount(0)
      _ <- missedBy(2)(_.setRefcount(dataPtr, before.refcount, deleted))
      _ = withClue("store 2 missed the deletion: "):
            storeHasObject(2, dataPtr.id) shouldBe true
            storeHasObject(0, dataPtr.id) shouldBe false
            storeHasObject(1, dataPtr.id) shouldBe false
      zombie = stored(2, dataPtr.id).map(s => (s.metadata.revision, s.metadata.refcount))
      readFailure <- client.read(dataPtr).failed
      overwrite <- attemptFails(_.overwrite(dataPtr, before.revision, DataBuffer(Array[Byte](2))))
      bump <- attemptFails(_.bumpVersion(dataPtr, before.revision))
      revive <- attemptFails(_.setRefcount(dataPtr, before.refcount, before.refcount.increment()))
      // The deleter knows the zero refcount it wrote: raising it fails too
      reviveFromZero <- attemptFails(_.setRefcount(dataPtr, deleted, deleted.setCount(1)))
      _ <- settle()
      afterAttempts = stored(2, dataPtr.id).map(s => (s.metadata.revision, s.metadata.refcount))
      rereadFailure <- client.read(dataPtr).failed
      _ <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState(), noDeletionAge)
    yield
      withClue("the read proves the deletion: ")(provesDeletion(readFailure) shouldBe true)
      List(overwrite, bump, revive, reviveFromZero).foreach(_ shouldBe a[io.github.aspen_ddp.aspen.client.TransactionAborted])
      withClue("the zombie was not written: ")(afterAttempts shouldBe zombie)
      withClue("no read or transaction spread it: "):
        storeHasObject(0, dataPtr.id) shouldBe false
        storeHasObject(1, dataPtr.id) shouldBe false
      provesDeletion(rereadFailure) shouldBe true
      withClue("repair removed the zombie: ")(storeHasObject(2, dataPtr.id) shouldBe false)

  test("a deleted KeyValue object's stale pointer cannot take a key write through a zombie slice (G7)"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      before <- client.read(kvPtr)
      _ <- missedBy(2)(_.setRefcount(kvPtr, before.refcount, before.refcount.setCount(0)))
      _ = withClue("store 2 missed the deletion: "):
            storeHasObject(2, kvPtr.id) shouldBe true
            storeHasObject(0, kvPtr.id) shouldBe false
      readFailure <- client.read(kvPtr).failed
      // A revision-less DoesNotExist insert needs nothing of the object's state, so a client needs only the pointer
      // to send it
      blindInsert <- attemptFails(_.update(kvPtr, None, None, List(KeyValueUpdate.DoesNotExist(k1)),
                       List(Insert(k1, Array[Byte](1)))))
      keyed <- attemptFails(_.update(kvPtr, None, None,
                 List(KeyValueUpdate.KeyRevision(k0, before.contents(k0).revision), KeyValueUpdate.DoesNotExist(k2)),
                 List(Delete(k0), Insert(k2, Array[Byte](2)))))
      atRevision <- attemptFails(_.update(kvPtr, Some(before.revision), None, Nil, List(Insert(k3, Array[Byte](3)))))
      _ <- settle()
      zombieKeys = storeKeys(2, kvPtr)
      _ <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState(), noDeletionAge)
    yield
      provesDeletion(readFailure) shouldBe true
      List(blindInsert, keyed, atRevision).foreach(_ shouldBe a[io.github.aspen_ddp.aspen.client.TransactionAborted])
      withClue("the zombie took no key: ")(zombieKeys shouldBe Set(k0))
      storeHasObject(0, kvPtr.id) shouldBe false
      storeHasObject(1, kvPtr.id) shouldBe false
      withClue("repair removed the zombie: ")(storeHasObject(2, kvPtr.id) shouldBe false)

  /** Writes the object's allocationTree entry back, standing in for a DeletionFinalizationAction that has yet to run:
    * the object is deleted, and only its record lingers
    */
  private def restoreAllocation(ptr: ObjectPointer): Future[Unit] =
    val key = Key(ptr.id.toBytes)
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- pool.allocationTree.set(key, Value(ptr.toArray))(using tx)
      _ <- tx.commit()
      held <- pool.allocationTree.get(key)
    yield
      held shouldBe defined

  // A deleted object whose allocation entry has not been removed yet fails its repair read with InvalidObject. A
  // read that proves the deletion drops the slice whether or not the allocation tree still lists the object
  test("an errorTree entry for a deleted object the allocation tree still lists deletes it from the store"):
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      _ <- missedBy(2)(_.setRefcount(dataPtr, before.refcount, before.refcount.setCount(0)))
      marked <- errorEntries(2)
      _ <- restoreAllocation(dataPtr)
      _ = withClue("store 2 missed the deletion: "):
            storeHasObject(2, dataPtr.id) shouldBe true
            storeHasObject(0, dataPtr.id) shouldBe false
      result <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState())
      remaining <- errorEntries(2)
    yield
      marked should not be empty
      storeHasObject(2, dataPtr.id) shouldBe false
      stored(2, dataPtr.id) shouldBe None
      remaining shouldBe empty
      result.repaired shouldBe 1

  test("a UnackedCommits entry for a deleted object the allocation tree still lists deletes it from the store"):
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, before.refcount.setCount(0)))
      _ <- dropErrorEntries(2)
      marked <- unackedEntries(2)
      _ <- restoreAllocation(dataPtr)
      _ = withClue("store 2 missed the deletion: "):
            storeHasObject(2, dataPtr.id) shouldBe true
      _ <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState())
      remaining <- unackedEntries(2)
    yield
      marked should not be empty
      storeHasObject(2, dataPtr.id) shouldBe false
      stored(2, dataPtr.id) shouldBe None
      remaining shouldBe empty

  // repair-process 9.2: an object absent from the allocation tree may be live, its AllocationFinalizationAction
  // late. A read decides, not the entry's age, and the object is repaired instead of dropped
  test("an aged errorTree entry for a live object the allocation tree does not list repairs it, not deletes it"):
    val repairer = StoreRepairer(client, SeamTarget())
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      marked <- errorEntries(2)
      _ <- forgetAllocation(kvPtr.id)
      _ <- pass(2, repairer, DeferralState(), noDeletionAge)
      remaining <- errorEntries(2)
    yield
      marked should not be empty
      storeHasObject(2, kvPtr.id) shouldBe true
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)
      remaining shouldBe empty

  test("an aged UnackedCommits entry for a live object the allocation tree does not list repairs it, not deletes it"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ <- dropErrorEntries(2)
      marked <- unackedEntries(2)
      _ <- forgetAllocation(kvPtr.id)
      _ <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState(), noDeletionAge)
      remaining <- unackedEntries(2)
    yield
      marked should not be empty
      storeHasObject(2, kvPtr.id) shouldBe true
      storeKeys(2, kvPtr) shouldBe Set(k0, k1)
      remaining shouldBe empty

  /** A policy treating any entry whose object has no allocation as a deletion, however young */
  private val noDeletionAge: RepairPolicy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))

  test("a young UnackedCommits entry whose object has no allocation yet does not delete the live object"):
    // An allocation's RefcountUpdate is traceless, so a store missing it gets an entry before
    // AllocationFinalizationAction records the allocation: absent from the allocation tree is not yet a deletion
    val oid = ObjectId(new UUID(7, 70))
    val ptr = DataObjectPointer(oid, PoolId.BootstrapPoolId, Array[Byte]())
    val txid = TransactionId(new UUID(7, 71))
    net.stores(2).bootstrapAllocate(oid, io.github.aspen_ddp.aspen.common.objects.ObjectType.Data,
      io.github.aspen_ddp.aspen.common.objects.Metadata(io.github.aspen_ddp.aspen.common.objects.ObjectRevision(txid),
        ObjectRefcount(1, 1), HLCTimestamp.now), DataBuffer(Array[Byte](3)))
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- pool.unackedCommitsTree.set(UnackedCommitEntry.key(sid(2), txid),
             Value(UnackedCommitEntry(HLCTimestamp.now, None, List(ptr)).encode))(using tx)
      _ <- pump(tx.commit(), deadline())
      result <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState())
      remaining <- unackedEntries(2)
    yield
      storeHasObject(2, oid) shouldBe true
      remaining shouldBe List(UnackedCommitEntry.key(sid(2), txid))
      result.unackedSeen shouldBe 1
      result.deferred shouldBe 1

  test("a store holding none of its entries' transactions live clears every UnackedCommits entry in one scan"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, expected))
      _ <- dropErrorEntries(2)
      marked <- unackedEntries(2)
      result <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState())
      remaining <- unackedEntries(2)
    yield
      marked.size shouldBe 2
      result.unackedSeen shouldBe 2
      remaining shouldBe empty
      storeKeys(2, kvPtr) shouldBe Set(k0)
      storeRefcount(2, dataPtr) shouldBe Some(expected)

  // A rebuild drops the store's CRL, so it holds none of its entries' transactions live, and rebuilds its copies from
  // current reads: no hook in rebuild is needed, the first scan passes every entry at once and changes nothing. The
  // rebuild's end state is stood in for by store 2 restarted with no CRL state and a peer's copies (Replication, so
  // the slices are the same)
  test("after a rebuild, the first scan clears the store's UnackedCommits entries and changes nothing"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1))))
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1))))
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, expected))
      _ <- dropErrorEntries(2)
      marked <- unackedEntries(2)
      _ = net.stores(2).m = net.stores(0).m.map: (id, os) =>
            id -> new io.github.aspen_ddp.aspen.server.store.ObjectState(id, os.metadata, os.objectType, os.data)
      _ <- pump(net.restartStore(net.stores(2)), deadline())
      _ <- settle()
      // The repair pass's transactions start once the restarted store joins new ones
      _ <- untilLoadFloorPassed(2)
      rebuilt = Map(kvPtr.id -> stored(2, kvPtr.id).map(_.metadata), dataPtr.id -> stored(2, dataPtr.id).map(_.metadata))
      result <- pass(2, StoreRepairer(client, SeamTarget()), DeferralState())
      remaining <- unackedEntries(2)
    yield
      withClue("the rebuilt store holds the transactions' changes: "):
        storeKeys(2, kvPtr) shouldBe Set(k0)
        storeRefcount(2, dataPtr) shouldBe Some(expected)
      marked.size shouldBe 2
      result.unackedSeen shouldBe 2
      result.repaired shouldBe 2
      remaining shouldBe empty
      Map(kvPtr.id -> stored(2, kvPtr.id).map(_.metadata), dataPtr.id -> stored(2, dataPtr.id).map(_.metadata)) shouldBe
        rebuilt
      storeKeys(2, kvPtr) shouldBe Set(k0)

  /** An object every store holds with k0, k1 and k2, and a transaction store 2 missed that deletes k1 and k2. Every
    * read reports k2 locked. Completes with the object and the deferral key of the missed transaction's entry
    */
  private def lockedKeyScenario(target: SeamTarget): Future[(KeyValueObjectPointer, Key)] =
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1)),
                                  k2 -> Value(Array[Byte](2))))
      txid <- missedByCrashedVoter(2, kvPtr)(kvUpdate(kvPtr, List(Delete(k1), Delete(k2))))
      _ <- dropErrorEntries(2)
      _ = target.lockedKeys += kvPtr.id -> Set(k2)
    yield
      withClue("store 2 missed the deletes: "):
        storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      (kvPtr, StoreRepairer.unackedDeferralKey(UnackedCommitEntry.key(sid(2), txid), kvPtr.id))

  test("one permanently locked key is deferred while every other key of the object is reconciled at once"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      result <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
    yield
      storeKeys(2, kvPtr) shouldBe Set(k0, k2)
      deferral.deferredKeys(entryKey) shouldBe Some(Set(k2))
      result.deferred shouldBe 1
      remaining should not be empty

  test("a key deferred for proofAfterDeferrals passes is proven and reconciled"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ <- passes(n - 1, 2, repairer, deferral)
      keysBeforeProof = storeKeys(2, kvPtr)
      entriesBeforeProof <- unackedEntries(2)
      _ <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
    yield
      keysBeforeProof shouldBe Set(k0, k2)
      entriesBeforeProof should not be empty
      storeKeys(2, kvPtr) shouldBe Set(k0)
      (0 until net.stores.size).foreach(i => storeKeys(i, kvPtr) shouldBe Set(k0))
      remaining shouldBe empty
      deferral.deferredKeys(entryKey) shouldBe None

  test("an errorTree entry re-marked between passes keeps its lock deferrals and reaches a proof"):
    // Every later mark of (store 2, object) rewrites the entry, moving its revision, as a commit error on a hot key
    // does. The rewritten entry keeps its counts, and starts over only with a whole-object pass
    @volatile var proofs = 0
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled, testingOnlyOnProof = (_, _, _) => proofs += 1)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    def remark(kvPtr: KeyValueObjectPointer): Future[Unit] =
      val again = MissedUpdate(sid(2), kvPtr.id, Some(kvPtr.objectType), kvPtr.storePointer, HLCTimestamp.Zero)
      pump(new MissedUpdateMarker(client).mark(List(again)), deadline()).flatMap(_ => settle())
    def entryRevision(kvPtr: KeyValueObjectPointer): Future[Option[ObjectRevision]] =
      errorTree.flatMap(_.get(MissedUpdateMarker.errorKey(sid(2), kvPtr.id))).map(_.map(_.revision))
    def remarkedPasses(left: Int, kvPtr: KeyValueObjectPointer): Future[Unit] =
      if left == 0 then Future.unit
      else
        for
          before <- entryRevision(kvPtr)
          _ <- remark(kvPtr)
          after <- entryRevision(kvPtr)
          _ = withClue("the mark rewrote the entry: ")(after should not be before)
          _ <- pass(2, repairer, deferral)
          _ <- remarkedPasses(left - 1, kvPtr)
        yield ()
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1)),
                                  k2 -> Value(Array[Byte](2))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Delete(k1), Delete(k2))))
      _ = target.lockedKeys += kvPtr.id -> Set(k2)
      marked <- errorEntries(2)
      _ = marked should not be empty
      _ <- remarkedPasses(n - 1, kvPtr)
      keysBeforeProof = storeKeys(2, kvPtr)
      _ = proofs shouldBe 0
      _ <- remarkedPasses(1, kvPtr)
      remaining <- errorEntries(2)
    yield
      keysBeforeProof shouldBe Set(k0, k2)
      proofs shouldBe 1
      storeKeys(2, kvPtr) shouldBe Set(k0)
      remaining shouldBe empty
      deferral.size shouldBe 0

  test("a hot object alternating stale and lock-deferred passes still reaches a proof (RP-W2)"):
    // Store 2's copy is busy at every install the store does not wait out, and k2 is locked whenever it settles.
    // Stale passes neither count toward the proof nor reset its count, and once parking starts it continues until a
    // complete pass, so the parked, lock-deferred passes run up to the proof
    @volatile var proofs = 0
    val target = new SeamTarget:
      override def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        if storeId == sid(2) && !snapshot.awaitSettle then p.success(ReconcileResult(Set(), false, stale = true))
        else super.reconcile(storeId, snapshot, read, p)
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled, testingOnlyOnProof = (_, _, _) => proofs += 1)
    val deferral = DeferralState()
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ <- passes(StoreRepairer.ParkAfterStalePasses + RepairPolicy.Default.proofAfterDeferrals, 2, repairer, deferral)
      remaining <- unackedEntries(2)
    yield
      proofs shouldBe 1
      storeKeys(2, kvPtr) shouldBe Set(k0)
      remaining shouldBe empty
      deferral.size shouldBe 0
      deferral.staleCount(entryKey) shouldBe 0

  test("a stale pass neither counts toward nor resets an entry's lock deferrals"):
    Future.successful:
      val deferral = DeferralState()
      val key = Key(Array[Byte](1, 2, 3))
      val locked = ReconcileResult(Set(k0), false, stale = false)
      val stale = ReconcileResult(Set(), false, stale = true)
      deferral.record(key, locked) shouldBe 1
      deferral.deferredKeys(key) shouldBe Some(Set(k0))
      withClue("a stale pass does not count: "):
        deferral.record(key, stale) shouldBe 0
      withClue("a stale pass left something undone, so the next pass reconciles the whole object: "):
        deferral.deferredKeys(key) shouldBe None
      deferral.record(key, locked) shouldBe 2
      deferral.record(key, ReconcileResult(Set(), false, stale = false)) shouldBe 0
      deferral.size shouldBe 0
      deferral.record(key, locked) shouldBe 1

  test("a rewritten entry keeps its counts and drops only the next pass's narrowing"):
    Future.successful:
      val deferral = DeferralState()
      val key = StoreRepairer.errorDeferralKey(Key(Array[Byte](2, 9)))
      val r1 = ObjectRevision(TransactionId(new UUID(1, 1)))
      val r2 = ObjectRevision(TransactionId(new UUID(2, 2)))
      deferral.record(key, ReconcileResult(Set(k0), false, stale = false), Some(r1)) shouldBe 1
      deferral.recordStale(key, ReconcileResult(Set(), false, stale = true)) shouldBe 1
      deferral.deferredKeys(key, Some(r1)) shouldBe Some(Set(k0))
      withClue("the rewrite may name other keys, so the next pass reconciles the whole object: "):
        deferral.deferredKeys(key, Some(r2)) shouldBe None
      deferral.staleCount(key) shouldBe 1
      deferral.record(key, ReconcileResult(Set(k0), false, stale = false), Some(r2)) shouldBe 2
      deferral.clear(key)
      deferral.size shouldBe 0
      deferral.staleCount(key) shouldBe 0

  test("a record pruned during a pass does not let that pass narrow the next one of a rewritten entry"):
    Future.successful:
      val deferral = DeferralState()
      val key = StoreRepairer.errorDeferralKey(Key(Array[Byte](2, 9)))
      val r1 = ObjectRevision(TransactionId(new UUID(1, 1)))
      val r2 = ObjectRevision(TransactionId(new UUID(2, 2)))
      deferral.record(key, ReconcileResult(Set(k0), false, stale = false), Some(r1)) shouldBe 1
      (1 to 2).foreach(_ => deferral.endLap(StoreRepairer.ErrorTreeDeferrals))
      deferral.record(key, ReconcileResult(Set(k0), false, stale = false), Some(r1)) shouldBe 1
      deferral.deferredKeys(key, Some(r2)) shouldBe None
      withClue("a pass at the revision observed before keeps the narrowing: "):
        deferral.record(key, ReconcileResult(Set(k0), false, stale = false), Some(r2)) shouldBe 2
        deferral.deferredKeys(key, Some(r2)) shouldBe Some(Set(k0))

  test("an entry rewritten after its record was pruned during a suspect's pass is repaired whole"):
    // The suspect's pass defers k2. While it runs, its entry is deleted and a whole lap passes without it, which prunes
    // its record. The entry written next is for a miss of k1, which a pass of k2 alone would leave unrepaired
    val target = SeamTarget()
    val reached = Promise[Unit]()
    val letGo = Promise[Unit]()
    val hold = java.util.concurrent.atomic.AtomicBoolean(false)
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled,
      testingOnlyBeforeReconcile = (s, _) =>
        if s == sid(2) && hold.compareAndSet(true, false) then
          reached.success(())
          letGo.future
        else
          Future.unit)
    val deferral = DeferralState()
    val state = newState()
    def scan(): Future[ScanResult] =
      for
        _ <- settle()
        result <- pump(repairer.scan(sid(2), RepairPolicy.Default, deferral, state = state), deadline())
        _ <- settle()
      yield result
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1)),
                                  k2 -> Value(Array[Byte](2))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Delete(k2))))
      found <- pump(repairer.lookupEntry(sid(2), kvPtr.id), deadline())
      (key, value) = found.get
      _ = target.lockedKeys += kvPtr.id -> Set(k2)
      _ = hold.set(true)
      suspect = repairer.repairSuspect(sid(2), key, value, RepairPolicy.Default, deferral, state, () => false).flatten
      _ <- pump(reached.future, deadline())
      // As by an earlier pass, whose delete was still queued when this one took the claim
      tree <- errorTree
      _ <- pump(repairer.deleteEntryIfUnchanged(PoolId.BootstrapPoolId, tree, value.revision, key), deadline())
      // The first ends the lap that saw the suspect, the second one that did not
      _ <- scan()
      _ <- scan()
      _ = letGo.success(())
      _ <- pump(suspect, deadline())
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Delete(k1))))
      _ = target.lockedKeys = Map()
      before <- errorEntries(2)
      behind = storeKeys(2, kvPtr)
      _ <- scan()
      after <- errorEntries(2)
    yield
      before should contain (key)
      behind shouldBe Set(k0, k1, k2)
      withClue("the store has caught up, and only so may the entry be gone: "):
        storeKeys(2, kvPtr) shouldBe Set(k0)
        after should not contain key

  test("an entry rewritten while an earlier repair's delete waits is repaired whole, and that delete leaves it"):
    // The first repair completes and its delete waits. The second, of the same revision, defers k2 and so narrows the
    // next pass to it. The mark written then is for a miss of k1, which a pass of k2 alone would leave unrepaired
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    val state = newState()
    val earlierBatch = Promise[Unit]()
    state.errorDeleter.delete(Key(Array[Byte](0)), ObjectRevision.Null, () => Future.successful(true),
      _ => earlierBatch.future, (_, _) => Future.unit, _ => Future.successful(Map()))
    /** Repairs the entry as it now is. Completes with its revision and whether it is then deleted */
    def repair(id: ObjectId): Future[(ObjectRevision, Future[Boolean])] =
      for
        found <- pump(repairer.lookupEntry(sid(2), id), deadline())
        (key, value) = found.get
        deleted <- pump(repairer.repairSuspect(sid(2), key, value, RepairPolicy.Default, deferral, state, () => false),
                        deadline())
      yield (value.revision, deleted)
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0)), k1 -> Value(Array[Byte](1)),
                                  k2 -> Value(Array[Byte](2))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Delete(k2))))
      entryKey = MissedUpdateMarker.errorKey(sid(2), kvPtr.id)
      (r1, firstDelete) <- repair(kvPtr.id)
      afterFirst = storeKeys(2, kvPtr)
      _ = target.lockedKeys += kvPtr.id -> Set(k2)
      (r1Again, secondDelete) <- repair(kvPtr.id)
      secondDeleted <- pump(secondDelete, deadline())
      narrowed = deferral.deferredKeys(StoreRepairer.errorDeferralKey(entryKey), Some(r1))
      firstWaits = !firstDelete.isCompleted
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Delete(k1))))
      _ = target.lockedKeys = Map()
      _ = earlierBatch.success(())
      firstFailure <- pump(firstDelete.failed, deadline())
      afterFirstDelete <- errorEntries(2)
      behind = storeKeys(2, kvPtr)
      (r2, thirdDelete) <- repair(kvPtr.id)
      thirdDeleted <- pump(thirdDelete, deadline())
      afterThird <- errorEntries(2)
    yield
      withClue("the first repair completed, and its delete still waited once the second had ended incomplete: "):
        afterFirst shouldBe Set(k0, k1)
        r1Again shouldBe r1
        secondDeleted shouldBe false
        narrowed shouldBe Some(Set(k2))
        firstWaits shouldBe true
      withClue("the mark rewrote the entry, and the waiting delete left it: "):
        r2 should not be r1
        firstFailure shouldBe KeyNotAtRevision(entryKey, r1)
        afterFirstDelete should contain (entryKey)
        behind shouldBe Set(k0, k1)
      withClue("the store has caught up, and only so may the entry be gone: "):
        storeKeys(2, kvPtr) shouldBe Set(k0)
        thirdDeleted shouldBe true
        afterThird should not contain entryKey

  test("an aborted proof leaves the key deferred for a later pass"):
    // On the proof's pass, k2 is written between the read and the proof: the proof requires k2 absent, as the read
    // saw it, and aborts
    val target = SeamTarget()
    @volatile var writeK2: Option[KeyValueObjectPointer] = None
    @volatile var proofs: List[ReadLocks] = Nil
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled, testingOnlyOnProof = (_, _, proven) => proofs = proofs :+ proven,
                                 testingOnlyBeforeReconcile = (s, ptr) =>
      writeK2.filter(p => s == sid(2) && p.id == ptr.id) match
        case Some(p) =>
          writeK2 = None
          val tx = TestTransactions.replaySafe(client.newTransaction())
          kvUpdate(p, List(Insert(k2, Array[Byte](7))))(tx)
          pump(tx.commit(), deadline()).flatMap(_ => settle())
        case None => Future.unit)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ <- passes(n - 1, 2, repairer, deferral)
      proofsBefore = proofs
      _ = writeK2 = Some(kvPtr)
      _ <- pass(2, repairer, deferral)
      proofsOnAbortPass = proofs
      afterAbort <- unackedEntries(2)
      keysAfterAbort = storeKeys(2, kvPtr)
      deferredAfterAbort = deferral.deferredKeys(entryKey)
      _ <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
    yield
      writeK2 shouldBe None
      proofsBefore shouldBe empty
      withClue("the n-th pass ran a proof, which aborted and proved nothing: "):
        proofsOnAbortPass shouldBe List(ReadLocks(Set(), false))
      afterAbort should not be empty
      deferredAfterAbort shouldBe Some(Set(k2))
      keysAfterAbort shouldBe Set(k0, k2)
      (0 until net.stores.size).foreach(i => storeKeys(i, kvPtr) shouldBe Set(k0, k2))
      remaining shouldBe empty

  test("a refcount under an object lock is deferred and then proven"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, expected))
      _ <- dropErrorEntries(2)
      _ = target.objectLocked += dataPtr.id
      first <- pass(2, repairer, deferral)
      _ <- passes(n - 2, 2, repairer, deferral)
      refcountBeforeProof = storeRefcount(2, dataPtr)
      entriesBeforeProof <- unackedEntries(2)
      _ <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
    yield
      first.deferred shouldBe 1
      refcountBeforeProof shouldBe Some(before.refcount)
      entriesBeforeProof should not be empty
      storeRefcount(2, dataPtr) shouldBe Some(expected)
      remaining shouldBe empty

  // RP-W11: a DataObject's object level is its refcount and its data revision. A DataUpdate committed after the read
  // leaves the refcount as read, so a refcount proof alone would prove the stale revision too, and the reconcile would
  // return complete over a copy that lacks the update
  test("a DataObject's object-level proof fails when a data write committed after the read"):
    @volatile var armed = false
    @volatile var proofs = List[ReadLocks]()
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled,
      testingOnlyBeforeReconcile = (s, ptr) =>
        if armed && s == sid(2) then
          armed = false
          // The pass has read the object: the write commits after the read, missed by store 2
          val dataPtr = ptr.asInstanceOf[DataObjectPointer]
          client.read(dataPtr).flatMap: now =>
            missedBy(2)(_.overwrite(dataPtr, now.revision, DataBuffer(Array[Byte](2))))
        else
          Future.unit,
      testingOnlyOnProof = (_, _, proven) => proofs = proven :: proofs)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      expected = before.refcount.setCount(before.refcount.count + 1)
      _ <- missedByCrashedVoter(2, dataPtr)(_.setRefcount(dataPtr, before.refcount, expected))
      _ <- dropErrorEntries(2)
      _ = target.objectLocked += dataPtr.id
      _ <- passes(n - 1, 2, repairer, deferral)
      _ = armed = true
      _ <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
      dataAfterProof = stored(2, dataPtr.id).map(_.data.getByteArray.toSeq)
      _ = target.objectLocked -= dataPtr.id
      _ <- scanUntilQuiet(2, repairer)
      after <- client.read(dataPtr)
    yield
      armed shouldBe false
      proofs.map(_.objectLevel) shouldBe List(false)
      dataAfterProof shouldBe Some(Seq[Byte](1))
      remaining should not be empty
      stored(2, dataPtr.id).map(_.data.getByteArray.toSeq) shouldBe Some(Seq[Byte](2))
      stored(2, dataPtr.id).map(_.metadata.revision) shouldBe Some(after.revision)
      storeRefcount(2, dataPtr) shouldBe Some(expected)

  // ---- Write holds: a lock-deferred pass escalates to a held proof in the same pass ---------------------------------

  /** A SeamTarget whose first reconcile of `target` on store 2 reports `keys` (and the object level, if
    * `objectLevel`) locked, as a read taken while a writer held them would. Later reconciles see only the real locks,
    * so the first pass is lock-deferred whatever the writer's timing, and what follows is the real hold
    */
  private class FirstReadLocked(keys: Set[Key] = Set(), objectLevel: Boolean = false) extends SeamTarget:
    @volatile var target: Option[ObjectId] = None
    private val first = AtomicBoolean(true)
    override def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                           p: Promise[ReconcileResult]): Unit =
      if storeId == sid(2) && target.contains(read.pointer.id) && first.compareAndSet(true, false) then
        read.readLocks = ReadLocks(read.readLocks.keys ++ keys, read.readLocks.objectLevel || objectLevel)
      super.reconcile(storeId, snapshot, read, p)

  /** A background writer: runs `step(n)` for n = 0, 1, ... one after another until stopped or a step fails. Steps
    * make progress only while the test drains events (pump, settle)
    */
  private final class Writer(step: Int => Future[Unit]):
    @volatile private var stopped = false
    @volatile var commits = 0
    @volatile var failures: List[Throwable] = Nil
    private val done = Promise[Unit]()

    private def loop(n: Int): Unit =
      if stopped then
        done.trySuccess(())
      else
        Future.unit.flatMap(_ => step(n)).onComplete:
          case scala.util.Success(_) =>
            commits += 1
            loop(n + 1)
          case scala.util.Failure(e) =>
            failures = e :: failures
            done.trySuccess(())

    loop(0)

    /** Completes once `n` steps have committed, draining events meanwhile */
    def untilCommits(n: Int, until: Long = deadline()): Future[Unit] =
      if commits >= n || done.isCompleted then Future.unit
      else if System.nanoTime() > until then Future.failed(new AssertionError("the writer never got going"))
      else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => untilCommits(n, until))

    /** Stops the writer: completes once its last step finished, draining events meanwhile */
    def stop(): Future[Unit] =
      stopped = true
      pump(done.future, deadline())

  /** Runs `f`, and stops `writer` on every outcome before completing with it */
  private def stoppingWriter[T](writer: Writer)(f: => Future[T]): Future[T] =
    Future.unit.flatMap(_ => f).transformWith(t => writer.stop().transformWith(_ => Future.fromTry(t)))

  /** Inserts a fresh key into `ptr`, untracked: a commit that store 2 misses records no entry that would race the
    * repair's entry delete. A newRepairTransaction is otherwise an ordinary writer: it locks, votes and is held
    */
  private def kvWriterStep(ptr: KeyValueObjectPointer)(n: Int): Future[Unit] =
    val key = Key(Array[Byte](10) ++ ByteBuffer.allocate(4).putInt(n).array())
    val tx = TestTransactions.replaySafe(client.newRepairTransaction())
    tx.update(ptr, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))
    tx.commit().map(_ => ())

  /** Overwrites `ptr`'s data at its current revision, untracked (kvWriterStep) */
  private def dataWriterStep(ptr: DataObjectPointer)(n: Int): Future[Unit] =
    client.read(ptr).flatMap: os =>
      val tx = client.newRepairTransaction()
      tx.overwrite(ptr, os.revision, DataBuffer(Array[Byte](n.toByte)))
      tx.commit().map(_ => ())

  /** Counts the OpenWriteHold requests sent */
  private def countHoldOpens(): java.util.concurrent.atomic.AtomicInteger =
    val opens = java.util.concurrent.atomic.AtomicInteger(0)
    net.dropClientRequest =
      case _: OpenWriteHold => opens.incrementAndGet(); false
      case _ => false
    opens

  test("a store missing a hot KeyValue object catches up in one pass while a writer keeps writing"):
    val target = FirstReadLocked(keys = Set(k0))
    val repairer = StoreRepairer(client, target)
    val opens = countHoldOpens()
    @volatile var allocated: Option[KeyValueObjectPointer] = None
    for
      _ <- missedByTxAsync(2, client.newTransaction()): tx =>
             given Transaction = tx
             for
               pool <- client.getStoragePool(PoolId.BootstrapPoolId)
               p <- new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(k0 -> Value(Array[Byte](0))))
             yield allocated = Some(p)
      kvPtr = allocated.get
      _ = target.target = Some(kvPtr.id)
      marked <- errorEntries(2)
      _ = withClue("store 2 missed the allocation: "):
            storeHasObject(2, kvPtr.id) shouldBe false
            marked should not be empty
      writer = Writer(kvWriterStep(kvPtr))
      result <- stoppingWriter(writer):
                  writer.untilCommits(3).flatMap(_ => pump(repairer.scan(sid(2), RepairPolicy.Default), deadline()))
      _ <- settle()
      remaining <- errorEntries(2)
    yield
      opens.get should be > 0
      writer.failures shouldBe Nil
      writer.commits should be >= 3
      result.deferred shouldBe 0
      storeHasObject(2, kvPtr.id) shouldBe true
      withClue("store 2 holds every committed write, those withheld by the hold included: "):
        storeKeys(2, kvPtr) shouldBe storeKeys(0, kvPtr)
      remaining shouldBe empty

  test("a store with a stale copy of a hot DataObject catches up in one pass"):
    val target = FirstReadLocked(objectLevel = true)
    val repairer = StoreRepairer(client, target)
    val opens = countHoldOpens()
    for
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      _ <- missedBy(2)(_.overwrite(dataPtr, before.revision, DataBuffer(Array[Byte](2))))
      _ = target.target = Some(dataPtr.id)
      marked <- errorEntries(2)
      _ = withClue("store 2 holds the older revision: "):
            stored(2, dataPtr.id).map(_.metadata.revision) shouldBe Some(before.revision)
            marked should not be empty
      writer = Writer(dataWriterStep(dataPtr))
      result <- stoppingWriter(writer):
                  writer.untilCommits(3).flatMap(_ => pump(repairer.scan(sid(2), RepairPolicy.Default), deadline()))
      _ <- settle()
      after <- client.read(dataPtr)
      remaining <- errorEntries(2)
    yield
      opens.get should be > 0
      writer.failures shouldBe Nil
      writer.commits should be >= 3
      result.deferred shouldBe 0
      stored(2, dataPtr.id).map(_.metadata.revision) shouldBe Some(after.revision)
      stored(2, dataPtr.id).map(_.data.getByteArray.toSeq) shouldBe Some(after.data.getByteArray.toSeq)
      remaining shouldBe empty

  test("a held attempt whose read finds no locks completes without a proof"):
    @volatile var proofs = 0
    @volatile var writer: Option[Writer] = None
    val target = FirstReadLocked(keys = Set(k0))
    // The writer stops between the pass's first read and its reconcile, so before the held read
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, _) => proofs += 1,
      testingOnlyBeforeReconcile = (s, ptr) =>
        if s == sid(2) && target.target.contains(ptr.id) then
          writer.fold(Future.unit): w =>
            writer = None
            w.stop()
        else
          Future.unit)
    val opens = countHoldOpens()
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ = target.target = Some(kvPtr.id)
      w = Writer(kvWriterStep(kvPtr))
      _ = writer = Some(w)
      result <- stoppingWriter(w):
                  w.untilCommits(3).flatMap(_ => pump(repairer.scan(sid(2), RepairPolicy.Default), deadline()))
      _ <- settle()
      remaining <- errorEntries(2)
    yield
      writer shouldBe None
      opens.get should be > 0
      w.failures shouldBe Nil
      proofs shouldBe 0
      result.deferred shouldBe 0
      storeKeys(2, kvPtr) shouldBe storeKeys(0, kvPtr)
      storeKeys(2, kvPtr) should contain (k1)
      remaining shouldBe empty

  /** A write of `key` into `ptr`, which commits only once no store holds new writers of `ptr` (no heartbeats run, so
    * a hold left open would never expire here)
    */
  private def writeCommits(ptr: KeyValueObjectPointer, key: Key): Future[Unit] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    kvUpdate(ptr, List(Insert(key, Array[Byte](9))))(tx)
    pump(tx.commit(), System.nanoTime() + Duration(5, SECONDS).toNanos).flatMap(_ => settle()).map(_ => ())

  test("a hold whose drain never completes is released and falls back to per-pass counting"):
    @volatile var proofs = 0
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, _) => proofs += 1,
                                 writeHold = WriteHoldPolicy.Default.copy(drainWait = FiniteDuration(50, MILLISECONDS)))
    val deferral = DeferralState()
    val admits = java.util.concurrent.atomic.AtomicInteger(0)
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ = net.dropClientRequest =
            case _: AdmitWrites => admits.incrementAndGet(); true
            case _ => false
      result <- pass(2, repairer, deferral)
      _ = net.dropClientRequest = _ => false
      remaining <- unackedEntries(2)
      _ <- writeCommits(kvPtr, k3)
    yield
      admits.get should be > 0
      proofs shouldBe 0
      result.deferred shouldBe 1
      remaining should not be empty
      storeKeys(2, kvPtr) shouldBe Set(k0, k2, k3)
      deferral.deferredKeys(entryKey) shouldBe Some(Set(k2))
      withClue("the pass counted one lock deferral: "):
        deferral.record(entryKey, ReconcileResult(Set(k2), false, stale = false)) shouldBe 2

  test("a hold whose proof collides is released and falls back"):
    // After the held read, every store's hold expires (as one past its limit does) and a writer inserts k2, which the
    // held read saw absent: the held proof requires it absent and aborts
    @volatile var reads = 0
    @volatile var proofs: List[ReadLocks] = Nil
    @volatile var collide: Option[KeyValueObjectPointer] = None
    val target = SeamTarget()
    // The collision commits inside the attempt's proof deadline, so a limit no load can exhaust: the test expires the
    // holds itself
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, proven) => proofs = proofs :+ proven,
      writeHold = WriteHoldPolicy.Default.copy(limit = FiniteDuration(60, SECONDS)),
      testingOnlyBeforeReconcile = (s, ptr) =>
        collide.filter(p => s == sid(2) && p.id == ptr.id) match
          case Some(p) =>
            reads += 1
            if reads < 2 then
              Future.unit
            else
              collide = None
              net.stores.indices.foreach: i =>
                net.smgr.control.router.post(sid(i))(_.frontend.expireWriteHolds(Long.MaxValue))
              val tx = TestTransactions.replaySafe(client.newTransaction())
              kvUpdate(p, List(Insert(k2, Array[Byte](7))))(tx)
              pump(tx.commit(), deadline()).flatMap(_ => settle())
          case None => Future.unit)
    val deferral = DeferralState()
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ = collide = Some(kvPtr)
      result <- pass(2, repairer, deferral)
      remaining <- unackedEntries(2)
      _ <- writeCommits(kvPtr, k3)
    yield
      collide shouldBe None
      withClue("the held proof ran and proved nothing: "):
        proofs shouldBe List(ReadLocks(Set(), false))
      result.deferred shouldBe 1
      remaining should not be empty
      deferral.deferredKeys(entryKey) shouldBe Some(Set(k2))
      withClue("the pass counted one lock deferral: "):
        deferral.record(entryKey, ReconcileResult(Set(k2), false, stale = false)) shouldBe 2
      all((0 until net.stores.size).map(i => storeKeys(i, kvPtr))) should contain (k3)

  test("a writer locked only at a store whose open reply came late is admitted and drained, in one pass"):
    // W locks the object at store 1 only. Store 1 hears the open only after the admit went out, so `opened` completes
    // without it at openWait. Its late reply names W: W is admitted at stores 0 and 2, where it was held, commits, and
    // drains at store 1. The drain does not count store 2, the behind one, and the held proof then commits
    @volatile var proofs: List[ReadLocks] = Nil
    @volatile var admitSent = false
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, proven) => proofs = proofs :+ proven)
    val deferral = DeferralState()
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      _ <- settle()
      w = TestTransactions.replaySafe(client.newTransaction())
      _ = kvUpdate(kvPtr, List(Insert(k3, Array[Byte](3))))(w)
      _ = net.recordTxMessage = m => m.transactionId == w.id
      _ = net.dropTxMessage = m => m.transactionId == w.id
      _ = net.unreachableStores = Set(sid(1))
      committed = w.commit().map(_ => ())
      prepares <- untilPreparesSent(w.id)
      _ = net.unreachableStores = Set()
      // W votes and locks at store 1; its vote is dropped, so it stays there
      _ = prepares.filter(_.to == sid(1)).foreach(net.deliverTransactionMessage)
      _ = net.dropClientRequest =
            case r: OpenWriteHold => r.toStore == sid(1) && !admitSent
            case _: AdmitWrites => admitSent = true; false
            case _ => false
      scan = repairer.scan(sid(2), RepairPolicy.Default, deferral)
      result <- pumpDelivering(scan, () => admitSent): () =>
                  net.recordTxMessage = _ => false
                  net.dropTxMessage = _ => false
                  prepares.filterNot(_.to == sid(1)).foreach(net.deliverTransactionMessage)
      _ = net.dropClientRequest = _ => false
      _ <- pump(committed, deadline())
      _ <- settle()
    yield
      admitSent shouldBe true
      withClue("the held proof committed: "):
        proofs shouldBe List(ReadLocks(Set(k2), false))
      result.deferred shouldBe 0
      storeKeys(0, kvPtr) should contain (k3)
      storeKeys(2, kvPtr) shouldBe storeKeys(0, kvPtr)

  /** The client prepares of transaction `txid` (recorded), once one has been sent to every store */
  private def untilPreparesSent(txid: TransactionId, until: Long = deadline()): Future[List[TxPrepare]] =
    val held = scala.collection.mutable.ListBuffer[TxPrepare]()
    def loop(): Future[List[TxPrepare]] =
      held ++= net.takeRecordedTxMessages().collect { case p: TxPrepare if p.transactionId == txid => p }
      if held.map(_.to).toSet.size == net.stores.size then Future.successful(held.toList)
      else if System.nanoTime() > until then Future.failed(new AssertionError("prepares never sent"))
      else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
    loop()

  /** `pump`, running `action` once, on the test's thread, as soon as `when` holds */
  private def pumpDelivering[T](f: Future[T], when: () => Boolean, until: Long = deadline())
                               (action: () => Unit): Future[T] =
    var done = false
    def loop(): Future[T] =
      if !done && when() then
        done = true
        action()
      if f.isCompleted then f
      else if System.nanoTime() > until then Future.failed(new AssertionError("Timed out pumping events"))
      else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
    loop()

  test("a held attempt past its proof deadline releases without a proof and falls back"):
    // A limit no larger than the proof margin leaves no time for a proof
    @volatile var proofs = 0
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, _) => proofs += 1,
                                 writeHold = WriteHoldPolicy.Default.copy(limit = WriteHoldPolicy.ProofMargin))
    val deferral = DeferralState()
    for
      (kvPtr, entryKey) <- lockedKeyScenario(target)
      result <- pass(2, repairer, deferral)
      _ <- writeCommits(kvPtr, k3)
    yield
      proofs shouldBe 0
      result.deferred shouldBe 1
      deferral.deferredKeys(entryKey) shouldBe Some(Set(k2))
      withClue("the hold was released: "):
        storeKeys(0, kvPtr) should contain (k3)

  test("a future dated entry is never eligible for deletion repair"):
    Future.successful:
      val now = HLCTimestamp(1_756_742_400_000L << 16)
      val future = HLCTimestamp((1_756_742_400_000L + 5_000) << 16)
      StoreRepairer.errorEntryMayBeDeleted(future, now, Duration(60, SECONDS)).shouldBe(false)

  test("a freshly written entry is not yet eligible for deletion repair"):
    Future.successful:
      val now = HLCTimestamp(1_756_742_400_000L << 16)
      val recent = HLCTimestamp((1_756_742_400_000L - 5_000) << 16)
      StoreRepairer.errorEntryMayBeDeleted(recent, now, Duration(60, SECONDS)).shouldBe(false)

  test("an aged entry is eligible for deletion repair"):
    Future.successful:
      val now = HLCTimestamp(1_756_742_400_000L << 16)
      val old = HLCTimestamp((1_756_742_400_000L - 120_000) << 16)
      StoreRepairer.errorEntryMayBeDeleted(old, now, Duration(60, SECONDS)).shouldBe(true)

  test("a deletion repair deletes its entry under the entry's KeyRevision"):
    val objectId = ObjectId(new UUID(7, 8))
    val errorKey = buildErrorKey(0.toByte, objectId)
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    for
      _ <- seedErrorEntry(objectId, Array[Byte](4, 5))
      tree <- errorTree
      entry <- tree.get(errorKey)
      audit = new PinAudit(client)
      _ <- repairer.scan(storeId, policy)
      _ = audit.stop()
      stillThere <- errorEntryExists(objectId)
    yield
      stillThere shouldBe false
      audit.built should not be empty
      audit.unpinned shouldBe empty
      val keyReqs = audit.built.flatMap(_.description.requirements).collect:
        case kvu: KeyValueUpdate => kvu.requirements
      keyReqs.flatten should contain (KeyValueUpdate.KeyRevision(errorKey, entry.get.revision))

  // Deleting an entry can empty its node, which then absorbs its right neighbor or is left empty. Either needs the
  // upper-tier finalization action the tree's own delete registers, or the tier above keeps an entry for a deleted
  // node and the tree never shrinks.
  test("deleting entries that join tier-0 nodes removes their upper-tier entries"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val policy = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration(0, SECONDS))
    // Each entry carries a 400 KiB store pointer, so the 1 MiB tier-0 nodes hold two each
    val objectIds = (1 to 8).toList.map(i => ObjectId(new UUID(11, i)))
    val bigPointer = Array.fill[Byte](400 * 1024)(3)

    for
      _ <- objectIds.foldLeft(Future.unit)((f, oid) => f.flatMap(_ => seedErrorEntry(oid, bigPointer)))
      _ <- net.waitForTransactionsToComplete()
      tree <- errorTree
      (seededTier, _, _) <- tree.rootManager.getFreshRootNode()
      // One scan: its walk resumes past the joins its own deletes cause
      _ <- repairer.scan(storeId, policy)
      _ <- net.waitForTransactionsToComplete()
      present <- Future.sequence(objectIds.map(errorEntryExists))
      (tier, _, _) <- tree.rootManager.getFreshRootNode()
    yield
      seededTier should be >= 1
      present should not contain true
      target.deletions.map(_._1) should contain theSameElementsAs objectIds
      tier shouldBe 0

  test("repair proofs of a key and of a DataObject's object level are marked replay-safe"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    val n = RepairPolicy.Default.proofAfterDeferrals
    for
      (kvPtr, _) <- lockedKeyScenario(target)
      _ <- passes(n - 1, 2, repairer, deferral)
      audit = new PinAudit(client)
      _ <- pass(2, repairer, deferral)
      _ = audit.stop()
      dataPtr <- sharedDataObject()
      before <- client.read(dataPtr)
      audit2 = new PinAudit(client)
      proven <- RepairProofs.proveObjectLevel(client, before)
      _ = audit2.stop()
      // A held proof, on the first pass of another object's entry
      _ = target.lockedKeys = Map()
      (heldPtr, _) <- lockedKeyScenario(target)
      audit3 = new PinAudit(client)
      held <- pass(2, StoreRepairer(client, target), DeferralState())
      _ = audit3.stop()
    yield
      audit.unpinned shouldBe empty
      audit.replaySafeWith("repair proof changes nothing") should not be empty
      held.deferred shouldBe 0
      audit3.unpinned shouldBe empty
      audit3.replaySafeWith("repair proof changes nothing") should not be empty
      proven shouldBe true
      audit2.unpinned shouldBe empty
      audit2.replaySafeWith("repair proof changes nothing").size shouldBe 1

  test("a repair proof of the object level is marked replay-safe"):
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      read <- client.read(kvPtr)
      audit = new PinAudit(client)
      proven <- RepairProofs.proveObjectLevel(client, read)
      _ = audit.stop()
    yield
      proven shouldBe true
      audit.unpinned shouldBe empty
      audit.replaySafeWith("repair proof changes nothing").size shouldBe 1

  // ---- Several entries at once -----------------------------------------------------------------------------------

  /** Allocates `n` objects, each with an ErrorTree entry against store 0 */
  private def objectsWithEntries(n: Int): Future[List[KeyValueObjectPointer]] =
    for
      ptrs <- client.transactUntilSuccessful: tx =>
                given Transaction = tx
                tx.replaySafe("test")
                client.getStoragePool(PoolId.BootstrapPoolId).flatMap: pool =>
                  val allocator = new PoolObjectAllocator(client, pool)
                  (1 to n).foldLeft(Future.successful(List[KeyValueObjectPointer]())): (f, _) =>
                    f.flatMap: ptrs =>
                      allocator.allocateKeyValueObject(Map(Key(Array[Byte](9)) -> Value(Array[Byte](9)))).map(_ :: ptrs)
      _ <- net.waitForTransactionsToComplete()
      _ <- seedErrorEntries(ptrs.map(ptr =>
             buildErrorKey(0.toByte, ptr.id) -> buildErrorValue(HLCTimestamp.Zero, Array[Byte](1))))
    yield ptrs

  private def seedErrorEntries(entries: List[(Key, Value)]): Future[Unit] =
    for
      tree <- errorTree
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- tree.prepareUpdates(entries.map((k, v) => TKVLInsert(k, v)), Nil)(using tx)
      _ <- tx.commit()
      _ <- net.waitForTransactionsToComplete()
    yield ()

  /** UnackedCommits entries of store 0, each naming `objects` */
  private def seedUnackedEntries(n: Int, objects: List[ObjectPointer]): Future[List[TransactionId]] =
    val txids = List.fill(n)(TransactionId(UUID.randomUUID()))
    val entries = txids.map(txid =>
      MissedUnackedCommit(storeId, txid, UnackedCommitEntry(HLCTimestamp.Zero, None, objects)))
    for
      _ <- client.missedUpdateMarker.mark(Nil, entries)
      _ <- net.waitForTransactionsToComplete()
    yield txids

  private def newState(): StoreRepairState = StoreRepairState(RepairDeadlines(client))

  /** Takes every one of `permits`, which has `limit`, so fails if any is still held */
  private def allFree(permits: RepairPermits, limit: Int): org.scalatest.Assertion =
    List.fill(limit)(permits.acquire(suspect = false)).forall(_.isCompleted) shouldBe true

  test("a scan repairs 8 entries at once, and each completion admits one more"):
    val held = HeldRepairs()
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId), duringRepair = held.hold))
    for
      ptrs <- objectsWithEntries(20)
      scan = repairer.scan(storeId, RepairPolicy.Default)
      _ <- (8 until 20).foldLeft(held.begun(8)): (f, n) =>
             // Round trips, in which a further entry would have begun
             f.flatMap(_ => errorEntries(0)).flatMap(_ => errorEntries(0)).flatMap: _ =>
               held.started.size shouldBe n
               held.inFlight shouldBe 8
               held.endOne()
               held.begun(n + 1)
      _ = scan.isCompleted shouldBe false
      _ = held.endAll()
      result <- scan
      left <- errorEntries(0)
    yield
      held.mostAtOnce shouldBe 8
      held.started.toSet shouldBe ptrs.map(_.id).toSet
      result shouldBe ScanResult(seen = 20, repaired = 20, deferred = 0)
      left shouldBe empty

  test("a scan cancelled with repairs under way starts no more, and ends once they have settled"):
    val held = HeldRepairs()
    val control = ScanControl()
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId), duringRepair = held.hold))
    for
      _ <- objectsWithEntries(20)
      scan = repairer.scan(storeId, RepairPolicy.Default, DeferralState(), control)
      _ <- held.begun(8)
      _ = control.cancel()
      _ = (1 to 7).foreach(_ => held.endOne())
      // A round trip, in which a scan that did not wait for the eighth would have ended
      _ <- errorEntries(0)
      endedEarly = scan.isCompleted
      _ = held.endOne()
      result <- scan
      left <- errorEntries(0)
    yield
      endedEarly shouldBe false
      result shouldBe ScanResult(seen = 8, repaired = 8, deferred = 0, cutOff = true)
      held.started.size shouldBe 8
      left.size shouldBe 12

  test("no UnackedCommits entry is touched until the last errorTree entry's delete has settled"):
    val deleting, letGo = Promise[Unit]()
    val touchedEarly = new AtomicBoolean(false)
    val touched = new AtomicBoolean(false)
    // Holds back the outcome of the errorTree deletes, which have committed by then
    val deadlines = new RepairDeadlines:
      def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T] =
        if what.startsWith("delete of") && !letGo.isCompleted then
          f.flatMap: result =>
            deleting.trySuccess(())
            letGo.future.map(_ => result)
        else
          f
    val target = new RecordingTarget(List(storeId)):
      override def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean =
        touched.set(true)
        if !letGo.isCompleted then touchedEarly.set(true)
        false
    val repairer = StoreRepairer(client, target, deadlines = Some(deadlines))
    for
      ptrs <- objectsWithEntries(3)
      _ <- seedUnackedEntries(1, ptrs)
      scan = repairer.scan(storeId, RepairPolicy.Default)
      _ <- deleting.future
      // Round trips, in which a scan that did not wait would have reached the entry
      _ <- unackedEntries(0)
      _ <- unackedEntries(0)
      _ = letGo.success(())
      result <- scan
      left <- unackedEntries(0)
    yield
      touchedEarly.get shouldBe false
      touched.get shouldBe true
      withClue("each object was repaired once, by its errorTree entry: "):
        target.repairs.toSet shouldBe ptrs.map(_.id).toSet
        target.repairs.size shouldBe 3
      result shouldBe ScanResult(seen = 3, repaired = 4, deferred = 0, unackedSeen = 1)
      left shouldBe empty

  test("an errorTree entry whose object is claimed is skipped, counted deferred, and stays"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val state = newState()
    val deferral = DeferralState()
    for
      ptrs <- objectsWithEntries(2)
      claimed = ptrs.head.id
      entryKey = StoreRepairer.errorDeferralKey(buildErrorKey(0.toByte, claimed))
      _ = deferral.record(entryKey, ReconcileResult(Set(k0), false, false))
      _ = deferral.endLap(StoreRepairer.ErrorTreeDeferrals)
      claim = state.claims.tryClaim(claimed).get
      first <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      kept <- errorEntryExists(claimed)
      repairedFirst = target.repairs
      deferralsKept = deferral.deferredKeys(entryKey)
      _ = claim.release()
      second <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      keptAfter <- errorEntryExists(claimed)
    yield
      first shouldBe ScanResult(seen = 2, repaired = 1, deferred = 1)
      kept shouldBe true
      repairedFirst shouldBe List(ptrs(1).id)
      withClue("the scan saw the entry, so it does not forget its deferrals: "):
        deferralsKept shouldBe Some(Set(k0))
      second.repaired shouldBe 1
      keptAfter shouldBe false

  test("a UnackedCommits entry the store holds live, or may still join, keeps its deferral record through a lap"):
    @volatile var holds, joins = false
    val target = new RecordingTarget(List(storeId)):
      override def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = holds
      override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = joins
    val repairer = StoreRepairer(client, target)
    val deferral = DeferralState()
    val state = newState()
    for
      ptr <- allocateObjectPointer()
      key <- seedUnackedEntry(1, List(ptr))
      record = StoreRepairer.unackedDeferralKey(key, ptr.id)
      _ = deferral.record(record, ReconcileResult(Set(k0), false, false))
      _ = deferral.endLap(StoreRepairer.UnackedDeferrals)
      _ = holds = true
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      whileHeld = deferral.deferredKeys(record)
      _ = holds = false
      _ = joins = true
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      whileJoinable = deferral.deferredKeys(record)
    yield
      whileHeld shouldBe Some(Set(k0))
      whileJoinable shouldBe Some(Set(k0))
      target.repairs shouldBe empty

  test("a claimed entry rewritten meanwhile still has its next pass reconcile the whole object"):
    // The claim's holder is repairing the entry's previous revision, and records what it deferred after the skip
    @volatile var only: List[Option[Set[Key]]] = Nil
    val recording = new RecordingTarget(List(storeId)):
      override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        synchronized { only = snapshot.only :: only }
        super.reconcile(sid, snapshot, os, p)
    val repairer = StoreRepairer(client, recording)
    val state = newState()
    val deferral = DeferralState()
    for
      ptrs <- objectsWithEntries(1)
      id = ptrs.head.id
      entryKey = StoreRepairer.errorDeferralKey(buildErrorKey(0.toByte, id))
      previous = ObjectRevision(TransactionId(new UUID(3, 3)))
      claim = state.claims.tryClaim(id).get
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      _ = deferral.record(entryKey, ReconcileResult(Set(k0), false, false), Some(previous))
      _ = claim.release()
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
    yield
      only shouldBe List(None)

  test("two UnackedCommits entries naming one object reconcile it one after the other, and both complete"):
    val held = HeldRepairs()
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId), duringRepair = held.hold))
    for
      ptr <- allocateObjectPointer()
      _ <- seedUnackedEntries(2, List(ptr))
      scan = repairer.scan(storeId, RepairPolicy.Default)
      _ <- held.begun(1)
      // Round trips, in which the other entry would have begun its own reconcile
      _ <- unackedEntries(0)
      _ <- unackedEntries(0)
      begunTogether = held.started.size
      _ = held.endOne()
      _ <- held.begun(2)
      _ = held.endOne()
      result <- scan
      left <- unackedEntries(0)
    yield
      begunTogether shouldBe 1
      held.started shouldBe Vector(ptr.id, ptr.id)
      result shouldBe ScanResult(seen = 0, repaired = 2, deferred = 0, unackedSeen = 2)
      left shouldBe empty

  test("a sweep waits for a claimed node, then reconciles it"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val state = newState()
    for
      _ <- objectsWithEntries(1)
      nodes <- errorTree.flatMap(treeNodes)
      node = nodes.head._2.id
      claim = state.claims.tryClaim(node).get
      swept = repairer.sweepBootstrapTrees(storeId, RepairPolicy.Default, DeferralState(), state = state)
      // Round trips, in which a sweep that did not wait would have gone on
      _ <- errorEntries(0)
      _ <- errorEntries(0)
      before = target.repairs
      _ = claim.release()
      result <- swept
    yield
      before shouldBe empty
      target.repairs should contain (node)
      result.incomplete shouldBe 0
      withClue("the sweep gave the claim back: "):
        state.claims.tryClaim(node) should not be empty

  test("a repair past its deadline frees its permit and claim, and its late end changes nothing"):
    val begun, release = Promise[Unit]()
    val target = new RecordingTarget(List(storeId)):
      override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        begun.trySuccess(())
        p.completeWith(release.future.map(_ => ReconcileResult(Set(), false, false)))
    val deadlines = ManualDeadlines()
    val permits = RepairPermits(() => 1)
    val state = newState()
    val deferral = DeferralState()
    val repairer = StoreRepairer(client, target, permits = permits, deadlines = Some(deadlines))
    for
      ptrs <- objectsWithEntries(1)
      id = ptrs.head.id
      entryKey = StoreRepairer.errorDeferralKey(buildErrorKey(0.toByte, id))
      _ = deferral.record(entryKey, ReconcileResult(Set(k0), true, false))
      control = ScanControl()
      scan = repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
      _ <- begun.future
      _ = deadlines.expire()
      result <- scan
      kept <- errorEntryExists(id)
      claimFree = state.claims.tryClaim(id)
      permitFree = permits.acquire(suspect = false).isCompleted
      deletesBefore = deadlines.steps.size
      _ = release.success(())
      late <- deadlines.steps.last.transform(scala.util.Success(_))
      keptAfterLateEnd <- errorEntryExists(id)
    yield
      deadlines.limits shouldBe List(StoreRepairer.RepairDeadline)
      result shouldBe ScanResult(seen = 1, repaired = 0, deferred = 1)
      kept shouldBe true
      withClue("an entry given up is handled, so the lap ended: "):
        state.errorLap.start().from shouldBe Key.AbsoluteMinimum
      claimFree should not be empty
      permitFree shouldBe true
      withClue("the late end stops at the deferral record, and deletes nothing: "):
        late shouldBe scala.util.Failure(RepairGivenUp(entryKey))
        deferral.size shouldBe 1
        deadlines.steps.size shouldBe deletesBefore
        keptAfterLateEnd shouldBe true

  test("a delete past its deadline leaves its entry counted as deferred, and the scan ends"):
    val deadlines = new RepairDeadlines:
      def within[T](limit: FiniteDuration, what: String)(f: => Future[T]): Future[T] =
        if what.startsWith("delete of") then Future.failed(RepairTimedOut(what, limit)) else f
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), deadlines = Some(deadlines))
    for
      _ <- objectsWithEntries(3)
      result <- repairer.scan(storeId, RepairPolicy.Default)
      left <- errorEntries(0)
    yield
      result shouldBe ScanResult(seen = 3, repaired = 0, deferred = 3)
      left.size shouldBe 3

  test("an entry deleted since the scan read it is no error, one rewritten is, and neither counts as repaired"):
    @volatile var gone, rewritten: Option[ObjectId] = None
    def deleteEntry(id: ObjectId): Future[Unit] =
      val tx = TestTransactions.replaySafe(client.newRepairTransaction())
      errorTree.flatMap(_.delete(buildErrorKey(0.toByte, id))(using tx)).flatMap(_ => tx.commit()).map(_ => ())
    // Each changes once, while the scan's repair of its object is under way
    val target = RecordingTarget(List(storeId), duringRepair = id =>
      if gone.contains(id) then
        gone = None
        deleteEntry(id)
      else if rewritten.contains(id) then
        rewritten = None
        seedErrorEntry(id, Array[Byte](2))
      else
        Future.unit)
    val errors = java.util.concurrent.ConcurrentLinkedQueue[String]()
    val handler = new scribe.handler.LogHandler:
      def log(record: scribe.LogRecord): Unit =
        if record.level == scribe.Level.Error then errors.add(record.logOutput.plainText)
    // One entry at a time, so the two changes of the tree do not collide
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val scanned = LogCapture.duringFuture(classOf[StoreRepairer].getName, handler):
      for
        ptrs <- objectsWithEntries(2)
        _ <- seedUnackedEntries(1, ptrs)
        _ = gone = Some(ptrs.head.id)
        _ = rewritten = Some(ptrs(1).id)
        result <- repairer.scan(storeId, RepairPolicy.Default)
      yield (ptrs.map(_.id), result)
    for
      (ids, result) <- scanned
      kept <- Future.sequence(ids.map(errorEntryExists))
    yield
      def errorsOf(id: ObjectId) =
        errors.toArray(Array[String]()).count(_.contains(buildErrorKey(0.toByte, id).toString))
      errorsOf(ids.head) shouldBe 0
      errorsOf(ids(1)) shouldBe 1
      kept shouldBe List(false, true)
      withClue("only the UnackedCommits entry is repaired: "):
        result shouldBe ScanResult(seen = 2, repaired = 1, deferred = 0, unackedSeen = 1)
      withClue("neither object stands as completed, so that entry reconciles both again: "):
        ids.map(id => target.repairs.count(_ == id)) shouldBe List(2, 2)

  test("a malformed entry and one whose repair throws leave the other entries of the scan repaired"):
    @volatile var throwing: Option[ObjectId] = None
    val target = new RecordingTarget(List(storeId)):
      override def snapshot(sid: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit =
        if throwing.contains(pointer.id) then throw new Exception("snapshot threw")
        super.snapshot(sid, pointer, p)
    val permits = RepairPermits(() => 16)
    val state = newState()
    val repairer = StoreRepairer(client, target, permits = permits)
    val malformed = Key(Array[Byte](0, 1, 2, 3, 4))
    for
      ptrs <- objectsWithEntries(20)
      _ = throwing = Some(ptrs(10).id)
      _ <- seedErrorEntries(List(malformed -> Value(Array[Byte]())))
      result <- repairer.scan(storeId, RepairPolicy.Default, DeferralState(), state = state)
      left <- errorEntries(0)
    yield
      result.seen shouldBe 21
      withClue("failed entries are handled, so the lap ended: "):
        state.errorLap.start().from shouldBe Key.AbsoluteMinimum
      result.repaired shouldBe 19
      left.toSet shouldBe Set(malformed, buildErrorKey(0.toByte, ptrs(10).id))
      ptrs.forall(ptr => state.claims.tryClaim(ptr.id).isDefined) shouldBe true
      allFree(permits, 16)

  test("a scan cancelled while its entry waits for a permit gives the permit back and repairs nothing"):
    // `limit` is read at each grant decision, so its next reading after the test took the permit is the scan's request
    val taken = new AtomicBoolean(false)
    val asked = Promise[Unit]()
    val permits = RepairPermits: () =>
      if taken.get then asked.trySuccess(())
      1
    val target = RecordingTarget(List(storeId))
    val control = ScanControl()
    val state = newState()
    for
      ptrs <- objectsWithEntries(1)
      permit <- permits.acquire(suspect = false)
      _ = taken.set(true)
      scan = StoreRepairer(client, target, permits = permits)
               .scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- asked.future
      _ = control.cancel()
      _ = permit.release()
      result <- scan
      kept <- errorEntryExists(ptrs.head.id)
    yield
      result.repaired shouldBe 0
      target.repairs shouldBe empty
      kept shouldBe true
      state.claims.tryClaim(ptrs.head.id) should not be empty
      allFree(permits, 1)

  test("a scan cancelled while its entry waits for a claim gives the claim back and repairs nothing"):
    val seen = Promise[Unit]()
    val target = new RecordingTarget(List(storeId)):
      override def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean =
        seen.trySuccess(())
        false
    val permits = RepairPermits(() => 1)
    val control = ScanControl()
    val state = newState()
    for
      ptr <- allocateObjectPointer()
      _ <- seedUnackedEntries(1, List(ptr))
      claim = state.claims.tryClaim(ptr.id).get
      scan = StoreRepairer(client, target, permits = permits)
               .scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- seen.future
      // Waiting for a claim takes no permit
      permitFree = permits.acquire(suspect = false)
      _ = permitFree.isCompleted shouldBe true
      _ = permitFree.foreach(_.release())
      _ = control.cancel()
      _ = claim.release()
      result <- scan
      left <- unackedEntries(0)
    yield
      result.repaired shouldBe 0
      target.repairs shouldBe empty
      left.size shouldBe 1
      withClue("it was not handled, so it is the next scan's first: ")(state.unackedLap.start().from shouldBe left.head)
      state.claims.tryClaim(ptr.id) should not be empty

  test("a repair given up records nothing more"):
    Future.successful:
      val state = DeferralState()
      val key = Key(Array[Byte](1))
      val record = EntryDeferral(state, key, None)
      val deferred = ReconcileResult(Set(k0), false, false)
      record.record(deferred) shouldBe 1
      record.giveUp()
      a[RepairGivenUp] should be thrownBy record.record(deferred)
      a[RepairGivenUp] should be thrownBy record.recordStale(deferred.copy(stale = true))
      a[RepairGivenUp] should be thrownBy record.clear()
      state.deferredKeys(key) shouldBe Some(Set(k0))
      EntryDeferral(state, key, None).record(deferred) shouldBe 2

  // ---- Laps: a scan resumes where the last one stopped ----------------------------------------------------------

  /** The objects in the order a walk of the errorTree reaches their entries */
  private def inWalkOrder(ptrs: List[KeyValueObjectPointer]): List[ObjectId] =
    ptrs.map(_.id).sortBy(buildErrorKey(0.toByte, _))(using ByteArrayKeyOrdering)

  /** Just after the errorTree entry of `id`: where a part that has handled it, and all before it, stopped */
  private def justAfterEntry(id: ObjectId): Key = Key(buildErrorKey(0.toByte, id).bytes :+ 0.toByte)

  /** Its repairs of `stale` are stale, so their entries are deferred */
  private class StaleTarget(duringRepair: ObjectId => Future[Unit] = _ => Future.unit)
    extends RecordingTarget(List(storeId), duringRepair):
    @volatile var stale: Set[ObjectId] = Set()
    override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                           p: Promise[ReconcileResult]): Unit =
      val done = Promise[ReconcileResult]()
      super.reconcile(sid, snapshot, os, done)
      p.completeWith(done.future.map(_.copy(stale = stale.contains(os.pointer.id))))

  test("a scan cut off part way is resumed by the next, and a deferred entry is revisited only in the next lap"):
    val control = ScanControl()
    @volatile var cancelAt: Option[ObjectId] = None
    val target = StaleTarget: id =>
      if cancelAt.contains(id) then control.cancel()
      Future.unit
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val state = newState()
    val deferral = DeferralState()
    for
      ptrs <- objectsWithEntries(4)
      ids = inWalkOrder(ptrs)
      _ = target.stale = Set(ids(0))
      _ = cancelAt = Some(ids(1))
      first <- repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
      repairedFirst = target.repairs
      second <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      repairedSecond = target.repairs.drop(2)
      third <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
    yield
      repairedFirst shouldBe ids.take(2)
      first shouldBe ScanResult(seen = 2, repaired = 1, deferred = 1, cutOff = true)
      repairedSecond shouldBe ids.drop(2)
      second shouldBe ScanResult(seen = 2, repaired = 2, deferred = 0)
      target.repairs.drop(4) shouldBe List(ids(0))
      third shouldBe ScanResult(seen = 1, repaired = 0, deferred = 1)

  /** Has the lap's next part start after `keys`, as if an earlier scan had handled them */
  private def alreadyHandled(lap: Lap, keys: List[Key]): Unit =
    val part = lap.start()
    part.walking()
    keys.foreach: key =>
      part.reached()
      part.begin(key)
      part.done(key)

  test("an entry a cancelled scan passed over while it waited for a permit is the next scan's first"):
    val taken = new AtomicBoolean(false)
    val asked = Promise[Unit]()
    val permits = RepairPermits: () =>
      if taken.get then asked.trySuccess(())
      1
    val target = RecordingTarget(List(storeId))
    val control = ScanControl()
    val state = newState()
    val repairer = StoreRepairer(client, target, permits = permits)
    for
      ptrs <- objectsWithEntries(2)
      ids = inWalkOrder(ptrs)
      _ = alreadyHandled(state.errorLap, List(buildErrorKey(0.toByte, ids(0))))
      permit <- permits.acquire(suspect = false)
      _ = taken.set(true)
      scan = repairer.scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- asked.future
      _ = control.cancel()
      _ = permit.release()
      _ <- scan
      from = state.errorLap.start().from
      second <- repairer.scan(storeId, RepairPolicy.Default, state = state)
    yield
      withClue("a busy permit does not send the lap back to its beginning: "):
        from shouldBe buildErrorKey(0.toByte, ids(1))
      second shouldBe ScanResult(seen = 1, repaired = 1, deferred = 0)

  /** A UnackedCommits entry of store 0 for the transaction (0, `n`), so that entries sort by `n`. Returns its key */
  private def seedUnackedEntry(n: Int, objects: List[ObjectPointer]): Future[Key] =
    val txid = TransactionId(new UUID(0, n))
    val entry = MissedUnackedCommit(storeId, txid, UnackedCommitEntry(HLCTimestamp.Zero, None, objects))
    for
      _ <- client.missedUpdateMarker.mark(Nil, List(entry))
      _ <- net.waitForTransactionsToComplete()
    yield UnackedCommitEntry.key(storeId, txid)

  private def justAfter(key: Key): Key = Key(key.bytes :+ 0.toByte)

  private def allocateObjects(n: Int): Future[List[KeyValueObjectPointer]] =
    (1 to n).foldLeft(Future.successful(List[KeyValueObjectPointer]())): (f, _) =>
      f.flatMap(ptrs => allocateObjectPointer().map(_ :: ptrs))

  test("a UnackedCommits entry whose first object a cancelled scan has started runs to its end, delete included"):
    val control = ScanControl()
    val target = RecordingTarget(List(storeId), duringRepair = _ => { control.cancel(); Future.unit })
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val state = newState()
    for
      objects <- allocateObjects(3)
      key <- seedUnackedEntry(1, objects)
      later <- seedUnackedEntry(2, objects)
      result <- repairer.scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      left <- unackedEntries(0)
    yield
      target.repairs shouldBe objects.map(_.id)
      withClue("the cancelled scan starts no other entry: "):
        result shouldBe ScanResult(seen = 0, repaired = 1, deferred = 0, unackedSeen = 1, cutOff = true)
        left shouldBe List(later)
      state.unackedLap.start().from shouldBe justAfter(key)

  test("a UnackedCommits entry cancelled while it waits for its first permit is the next scan's first"):
    val taken = new AtomicBoolean(false)
    val asked = Promise[Unit]()
    val permits = RepairPermits: () =>
      if taken.get then asked.trySuccess(())
      1
    val target = RecordingTarget(List(storeId))
    val control = ScanControl()
    val state = newState()
    val repairer = StoreRepairer(client, target, permits = permits)
    for
      objects <- allocateObjects(2)
      key <- seedUnackedEntry(1, objects)
      permit <- permits.acquire(suspect = false)
      _ = taken.set(true)
      scan = repairer.scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- asked.future
      _ = control.cancel()
      _ = permit.release()
      _ <- scan
      repairedFirst = target.repairs
      from = state.unackedLap.start().from
      second <- repairer.scan(storeId, RepairPolicy.Default, state = state)
    yield
      repairedFirst shouldBe empty
      from shouldBe key
      second shouldBe ScanResult(seen = 0, repaired = 1, deferred = 0, unackedSeen = 1)

  test("a UnackedCommits entry running on after its scan was cancelled stops when the store leaves, and is kept"):
    val control = ScanControl()
    val begun, left = Promise[Unit]()
    val target = RecordingTarget(List(storeId), duringRepair = _ =>
      control.cancel()
      begun.trySuccess(())
      left.future)
    val repairer = StoreRepairer(client, target)
    val state = newState()
    for
      objects <- allocateObjects(3)
      key <- seedUnackedEntry(1, objects)
      scan = repairer.scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- begun.future
      _ = target.departed.set(true)
      _ = left.success(())
      result <- scan
      kept <- unackedEntries(0)
    yield
      target.repairs shouldBe List(objects.head.id)
      result.repaired shouldBe 0
      kept shouldBe List(key)
      state.unackedLap.start().from shouldBe justAfter(key)

  test("a UnackedCommits entry too slow for any scan does not keep an earlier one from being repaired"):
    @volatile var control = ScanControl()
    @volatile var slow: Set[ObjectId] = Set()
    // Every scan that starts on the slow entry is cut off by it, and leaves it incomplete
    val target = StaleTarget: id =>
      if slow.contains(id) then control.cancel()
      Future.unit
    val repairer = StoreRepairer(client, target)
    val state = newState()
    val deferral = DeferralState()
    def cutOffScan(): Future[Unit] =
      control = ScanControl()
      repairer.scan(storeId, RepairPolicy.Default, deferral, control, state).map(_ => ())
    for
      objects <- allocateObjects(3)
      other <- allocateObjectPointer()
      _ = slow = objects.map(_.id).toSet
      _ = target.stale = slow
      slowKey <- seedUnackedEntry(9, objects)
      _ <- cutOffScan()
      earlier <- seedUnackedEntry(1, List(other))
      // The first ends the lap, and the second starts the next one
      _ <- cutOffScan()
      _ <- cutOffScan()
      left <- unackedEntries(0)
    yield
      target.repairs should contain (other.id)
      left shouldBe List(slowKey)

  test("a UnackedCommits entry an earlier scan is still repairing is left to it, and holds up no later scan"):
    val held = HeldRepairs()
    @volatile var hung: Set[ObjectId] = Set()
    val target = RecordingTarget(List(storeId), duringRepair = id =>
      if hung.contains(id) then held.hold(id) else Future.unit)
    val repairer = StoreRepairer(client, target)
    val control = ScanControl()
    val state = newState()
    val deferral = DeferralState()
    def soon[T](what: String)(f: Future[T]): Future[T] = within(FiniteDuration(10, SECONDS), what)(f)
    for
      objects <- allocateObjects(2)
      other <- allocateObjectPointer()
      _ = hung = Set(objects.head.id)
      key <- seedUnackedEntry(9, objects)
      record = StoreRepairer.unackedDeferralKey(key, objects.last.id)
      _ = deferral.record(record, ReconcileResult(Set(k0), false, false))
      _ = deferral.endLap(StoreRepairer.UnackedDeferrals)
      first = repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
      _ <- held.begun(1)
      _ = control.cancel()
      earlierKey <- seedUnackedEntry(1, List(other))
      second <- soon("the scan that ends the lap")(repairer.scan(storeId, RepairPolicy.Default, deferral, state = state))
      third <- soon("the next lap's scan")(repairer.scan(storeId, RepairPolicy.Default, deferral, state = state))
      leftMeanwhile <- unackedEntries(0)
      recordKept = deferral.deferredKeys(record)
      _ = held.endAll()
      result <- first
      leftAfter <- unackedEntries(0)
    yield
      second shouldBe ScanResult.Empty
      third shouldBe ScanResult(seen = 0, repaired = 1, deferred = 1, unackedSeen = 2)
      leftMeanwhile shouldBe List(key)
      withClue("the entry was seen in the lap, so its deferrals are not forgotten: ")(recordKept shouldBe Some(Set(k0)))
      result.repaired shouldBe 1
      leftAfter shouldBe empty
      target.repairs shouldBe List(objects.head.id, other.id, objects.last.id)

  /** Repairs of objects in `hung` stay open until the test ends them */
  private class HungTarget(held: HeldRepairs) extends RecordingTarget(List(storeId)):
    @volatile var hung: Set[ObjectId] = Set()
    override def reconcile(sid: StoreId, snapshot: RepairSnapshot, os: ClientObjectState,
                           p: Promise[ReconcileResult]): Unit =
      val done = Promise[ReconcileResult]()
      super.reconcile(sid, snapshot, os, done)
      val id = os.pointer.id
      p.completeWith((if hung.contains(id) then held.hold(id) else Future.unit).flatMap(_ => done.future))

  test("while as many UnackedCommits entries of earlier scans as a scan repairs at once run on, a scan starts none"):
    val held = HeldRepairs()
    val target = HungTarget(held)
    val repairer = StoreRepairer(client, target)
    val control = ScanControl()
    val state = newState()
    val deferral = DeferralState()
    def soon[T](what: String)(f: Future[T]): Future[T] = within(FiniteDuration(100, SECONDS), what)(f)
    for
      hung <- allocateObjects(8)
      others <- allocateObjects(3)
      _ = target.hung = hung.map(_.id).toSet
      _ <- Future.traverse(hung.zipWithIndex)((ptr, i) => seedUnackedEntry(i + 1, List(ptr)))
      first = repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
      _ <- held.begun(8)
      _ = control.cancel()
      later <- Future.traverse(others.zipWithIndex)((ptr, i) => seedUnackedEntry(i + 20, List(ptr)))
      errors <- objectsWithEntries(1)
      second <- soon("the scan held up")(repairer.scan(storeId, RepairPolicy.Default, deferral, state = state))
      startedMeanwhile = target.repairs.toSet -- hung.map(_.id)
      third <- soon("the next scan held up")(repairer.scan(storeId, RepairPolicy.Default, deferral, state = state))
      _ = held.endAll()
      _ <- first
      left <- unackedEntries(0)
      fourth <- soon("the scan that goes on")(repairer.scan(storeId, RepairPolicy.Default, deferral, state = state))
      leftAfter <- unackedEntries(0)
    yield
      withClue("the errorTree part goes on: "):
        startedMeanwhile shouldBe Set(errors.head.id)
        second shouldBe ScanResult(seen = 1, repaired = 1, deferred = 0, heldUp = true)
      third shouldBe ScanResult(seen = 0, repaired = 0, deferred = 0, heldUp = true)
      withClue("so that the store is not taken for a quiet one: ")(third.foundEntries shouldBe true)
      left.toSet shouldBe later.toSet
      fourth shouldBe ScanResult(seen = 0, repaired = 3, deferred = 0, unackedSeen = 3)
      leftAfter shouldBe empty

  test("a scan's own UnackedCommits entries, or fewer of earlier scans, do not hold it up"):
    val held = HeldRepairs()
    val target = HungTarget(held)
    val repairer = StoreRepairer(client, target)
    val control = ScanControl()
    val state = newState()
    for
      objects <- allocateObjects(17)
      _ = target.hung = objects.map(_.id).toSet
      _ <- Future.traverse(objects.take(7).zipWithIndex)((ptr, i) => seedUnackedEntry(i + 1, List(ptr)))
      first = repairer.scan(storeId, RepairPolicy.Default, control = control, state = state)
      _ <- held.begun(7)
      _ = control.cancel()
      _ <- Future.traverse(objects.drop(7).zipWithIndex)((ptr, i) => seedUnackedEntry(i + 20, List(ptr)))
      second = repairer.scan(storeId, RepairPolicy.Default, state = state)
      _ <- within(FiniteDuration(100, SECONDS), "8 entries more")(held.begun(15))
      // The first scan's 7, then the first of the second's
      _ = (1 to 8).foreach(_ => held.endOne())
      _ <- within(FiniteDuration(100, SECONDS), "one entry in the place of the second scan's first")(held.begun(16))
      _ = held.endOne()
      _ <- within(FiniteDuration(100, SECONDS), "the last entry")(held.begun(17))
      _ = held.endAll()
      _ <- first
      result <- second
    yield
      result shouldBe ScanResult(seen = 0, repaired = 10, deferred = 0, unackedSeen = 10)

  test("a store that is not repairable for a moment does not end its lap, and its next scan resumes"):
    // It is repairable again by the time the walk asks next
    val target = new RecordingTarget(List(storeId), duringRepair = _ => Future.unit):
      @volatile var refusals = 0
      override def isRepairable(sid: StoreId): Boolean =
        if repairs.size == 1 && refusals == 0 then
          refusals += 1
          false
        else
          super.isRepairable(sid)
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val state = newState()
    for
      ptrs <- objectsWithEntries(3)
      ids = inWalkOrder(ptrs)
      first <- repairer.scan(storeId, RepairPolicy.Default, state = state)
      second <- repairer.scan(storeId, RepairPolicy.Default, state = state)
    yield
      first shouldBe ScanResult(seen = 1, repaired = 1, deferred = 0)
      second shouldBe ScanResult(seen = 2, repaired = 2, deferred = 0)
      target.repairs shouldBe ids

  test("a cancelled scan that ends late neither moves the lap nor ends it"):
    val held = HeldRepairs()
    val control = ScanControl()
    val state = newState()
    val deferral = DeferralState()
    val gone = StoreRepairer.errorDeferralKey(Key(Array[Byte](0, 9)))
    deferral.record(gone, ReconcileResult(Set(k0), false, false))
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId), duringRepair = held.hold))
    for
      ptrs <- objectsWithEntries(3)
      ids = inWalkOrder(ptrs)
      _ <- seedUnackedEntries(1, ptrs)
      scan = repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
      _ <- held.begun(3)
      // Round trips, in which the walk reaches the end of its range
      _ <- errorEntries(0)
      _ <- errorEntries(0)
      _ = control.cancel()
      // The parts of the scan after it, each having handled one entry
      newer = state.errorLap.start()
      _ = newer.begin(buildErrorKey(0.toByte, ids(0)))
      _ = newer.done(buildErrorKey(0.toByte, ids(0)))
      newerUnacked = state.unackedLap.start()
      _ = held.endAll()
      _ <- scan
      _ = newerUnacked.begin(buildErrorKey(0.toByte, ids(0)))
      _ = newerUnacked.done(buildErrorKey(0.toByte, ids(0)))
    yield
      newer.from shouldBe buildErrorKey(0.toByte, ids(0))
      state.errorLap.start().from shouldBe justAfterEntry(ids(0))
      withClue("it starts no part of the other tree's lap in place of the newer scan's: "):
        state.unackedLap.start().from shouldBe justAfterEntry(ids(0))
      deferral.deferredKeys(gone) shouldBe Some(Set(k0))

  test("the errorTree part starts no entry past its share, and the UnackedCommits entries are repaired in the same scan"):
    val clock = java.util.concurrent.atomic.AtomicLong(1000L)
    val held = HeldRepairs()
    val target = RecordingTarget(List(storeId), duringRepair = held.hold)
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 2, clock = () => clock.get)
    val state = newState()
    // Bounded, so that a scan that starts too much fails the test rather than hangs it
    def soon[T](what: String)(f: Future[T]): Future[T] = within(FiniteDuration(10, SECONDS), what)(f)
    for
      ptrs <- objectsWithEntries(5)
      ids = inWalkOrder(ptrs)
      other <- allocateObjectPointer()
      _ <- seedUnackedEntries(1, List(other))
      scan = repairer.scan(storeId, RepairPolicy.Default, state = state)
      _ <- held.begun(2)
      _ = clock.addAndGet(StoreRepairer.ErrorTreeShare.toMillis - 1)
      _ = held.endOne()
      // Still within the share, so the freed slot is used
      _ <- held.begun(3)
      _ = clock.addAndGet(1)
      _ = held.endOne()
      // Round trips, in which a fourth entry, or the UnackedCommits part, would have begun
      _ <- errorEntries(0)
      _ <- errorEntries(0)
      startedWithOneOpen = held.started
      _ = held.endOne()
      _ <- soon("the UnackedCommits entry's repair")(held.begun(4))
      _ = held.endAll()
      first <- soon("the first scan")(scan)
      errorsLeft <- errorEntries(0)
      unackedLeft <- unackedEntries(0)
      second = repairer.scan(storeId, RepairPolicy.Default, state = state)
      _ <- soon("the rest of the errorTree entries' repairs")(held.begun(6))
      _ = held.endAll()
      result <- soon("the second scan")(second)
    yield
      startedWithOneOpen shouldBe ids.take(3)
      first shouldBe ScanResult(seen = 3, repaired = 4, deferred = 0, unackedSeen = 1, cutOff = true)
      errorsLeft.size shouldBe 2
      unackedLeft shouldBe empty
      held.started shouldBe (ids.take(3) :+ other.id) ++ ids.drop(3)
      result shouldBe ScanResult(seen = 2, repaired = 2, deferred = 0)

  test("UnackedCommits entries are repaired while new errorTree entries keep coming"):
    // Every repair takes a whole share, so each scan handles one errorTree entry of the two added before it
    val clock = java.util.concurrent.atomic.AtomicLong(0L)
    val target = RecordingTarget(List(storeId), duringRepair = _ =>
      clock.addAndGet(StoreRepairer.ErrorTreeShare.toMillis)
      Future.unit)
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1, clock = () => clock.get)
    val state = newState()
    def rounds(left: Int, results: List[(ScanResult, Int, Int)]): Future[List[(ScanResult, Int, Int)]] =
      if left == 0 then
        Future.successful(results)
      else
        for
          _ <- objectsWithEntries(2)
          other <- allocateObjectPointer()
          _ <- seedUnackedEntries(1, List(other))
          result <- repairer.scan(storeId, RepairPolicy.Default, state = state)
          errors <- errorEntries(0)
          unacked <- unackedEntries(0)
          all <- rounds(left - 1, (result, errors.size, unacked.size) :: results)
        yield all
    rounds(3, Nil).map: results =>
      results.map(_._3) shouldBe List(0, 0, 0)
      results.map(_._1.unackedSeen) shouldBe List(1, 1, 1)
      withClue("errorTree entries were left every time: ")(results.map(_._2).min should be > 0)

  test("deferral records outlive a cut-off errorTree part, and only its lap's end drops those not seen in it"):
    val clock = java.util.concurrent.atomic.AtomicLong(0L)
    val target = StaleTarget: _ =>
      clock.addAndGet(StoreRepairer.ErrorTreeShare.toMillis / 2)
      Future.unit
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1, clock = () => clock.get)
    val state = newState()
    val deferral = DeferralState()
    val goneError = StoreRepairer.errorDeferralKey(Key(Array[Byte](0, 9)))
    val goneUnacked = StoreRepairer.unackedDeferralKey(Key(Array[Byte](0, 9)), ObjectId(new UUID(9, 9)))
    val sweptNode = StoreRepairer.sweepDeferralKey(ObjectId(new UUID(9, 9)))
    List(goneError, goneUnacked, sweptNode).foreach(deferral.record(_, ReconcileResult(Set(k0), false, false)))
    def kept(key: Key): Boolean = deferral.deferredKeys(key).isDefined
    // They were recorded in a lap before the one the scans make
    List(StoreRepairer.ErrorTreeDeferrals, StoreRepairer.UnackedDeferrals).foreach(deferral.endLap)
    for
      ptrs <- objectsWithEntries(3)
      ids = inWalkOrder(ptrs)
      staleKey = StoreRepairer.errorDeferralKey(buildErrorKey(0.toByte, ids(0)))
      _ = target.stale = Set(ids(0))
      first <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      afterFirst = (kept(goneError), kept(goneUnacked), kept(sweptNode), deferral.staleCount(staleKey))
      second <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
      afterSecond = (kept(goneError), kept(sweptNode), deferral.staleCount(staleKey))
    yield
      first shouldBe ScanResult(seen = 2, repaired = 1, deferred = 1, cutOff = true)
      withClue("only the UnackedCommits lap ended: ")(afterFirst shouldBe (true, false, true, 1))
      second shouldBe ScanResult(seen = 1, repaired = 1, deferred = 0)
      withClue("the entry seen in the lap's first part keeps its count: "):
        afterSecond shouldBe (false, true, 1)

  test("a lap over many entries holds none of those passed, and leaves nothing behind"):
    val state = newState()
    val deferral = DeferralState()
    @volatile var most = 0
    def held: Int = state.errorLap.size + state.unackedLap.size + deferral.size
    val target = RecordingTarget(List(storeId), duringRepair = _ =>
      synchronized { most = math.max(most, held) }
      Future.unit)
    // Too recent to be repaired, as the allocation tree does not list their objects: deferred, with nothing to remember
    val absent = List.fill(20)(ObjectId(UUID.randomUUID()))
    for
      ptrs <- objectsWithEntries(20)
      _ <- seedErrorEntries(absent.map(id => buildErrorKey(0.toByte, id) -> buildErrorValue(HLCTimestamp.Zero, Array[Byte](1))))
      other <- allocateObjectPointer()
      _ <- seedUnackedEntries(20, List(other))
      result <- StoreRepairer(client, target).scan(storeId, RepairPolicy.Default, deferral, state = state)
    yield
      result shouldBe ScanResult(seen = 40, repaired = 40, deferred = 20, unackedSeen = 20)
      withClue("no more than the entries under way: ")(most should be <= StoreRepairer.MaxEntriesPerScan)
      state.errorLap.size shouldBe 0
      state.unackedLap.size shouldBe 0
      deferral.size shouldBe 0

  test("the end of the errorTree lap leaves the deferral records of a cut-off UnackedCommits part"):
    val control = ScanControl()
    val target = RecordingTarget(List(storeId), duringRepair = _ => { control.cancel(); Future.unit })
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val state = newState()
    val deferral = DeferralState()
    val goneError = StoreRepairer.errorDeferralKey(Key(Array[Byte](0, 9)))
    val goneUnacked = StoreRepairer.unackedDeferralKey(Key(Array[Byte](0, 9)), ObjectId(new UUID(9, 9)))
    List(goneError, goneUnacked).foreach(deferral.record(_, ReconcileResult(Set(k0), false, false)))
    // They were recorded in a lap before the one the scan makes
    List(StoreRepairer.ErrorTreeDeferrals, StoreRepairer.UnackedDeferrals).foreach(deferral.endLap)
    for
      ptr <- allocateObjectPointer()
      _ <- seedUnackedEntries(2, List(ptr))
      result <- repairer.scan(storeId, RepairPolicy.Default, deferral, control, state)
    yield
      result.unackedSeen shouldBe 1
      deferral.deferredKeys(goneError) shouldBe None
      deferral.deferredKeys(goneUnacked) shouldBe Some(Set(k0))

  /** Seeds errorTree entries that fill more than one node, and deletes the second node, so that a walk fails when it
    * reaches it. The objects of the entries before it, in walk order. They do not exist, so their repairs are deletions
    */
  private def errorTreeWithUnreadableNode(): Future[List[ObjectId]] =
    for
      (ids, node) <- errorTreeOfTwoNodes()
      state <- client.read(node)
      tx = client.newTransaction()
      _ = tx.setRefcount(node, state.refcount, state.refcount.decrement())
      _ <- tx.commit()
      _ <- net.waitForTransactionsToComplete()
    yield ids

  /** Seeds four errorTree entries, which fill more than one node. The objects of those in the first, in walk order, and
    * the second node
    */
  private def errorTreeOfTwoNodes(): Future[(List[ObjectId], KeyValueObjectPointer)] =
    // Each entry carries a 400 KiB store pointer, so the 1 MiB tier-0 nodes hold two each
    val bigPointer = Array.fill[Byte](400 * 1024)(3)
    for
      _ <- (1 to 4).foldLeft(Future.unit)((f, n) => f.flatMap(_ => seedErrorEntry(ObjectId(new UUID(12, n)), bigPointer)))
      _ <- net.waitForTransactionsToComplete()
      tree <- errorTree
      nodes <- treeNodes(tree).map(_.collect { case (0, ptr) => ptr })
      first <- client.read(nodes(0))
    yield
      (first.contents.keys.toList.sorted(using ByteArrayKeyOrdering).map(StoreRepairer.decodeObjectId), nodes(1))

  /** Fails the deletion of each object once `until` completes, so the entries stay */
  private class FailingDeletions(until: Future[Unit]) extends RecordingTarget(List(storeId)):
    override def repairDelete(sid: StoreId, objectId: ObjectId, storePointer: Array[Byte],
                              completion: Promise[Unit]): Unit =
      synchronized { deletions = deletions :+ (objectId, Nil) }
      completion.completeWith(until.flatMap(_ => Future.failed(new Exception("deletion failed"))))

  private val anyAge = RepairPolicy.Default.copy(minErrorEntryAgeForDeletion = Duration.Zero)

  test("a failed tree walk keeps the position it reached, unless it reached no entry: the next then starts over"):
    val target = FailingDeletions(Future.unit)
    val repairer = StoreRepairer(client, target)
    val state = newState()
    for
      ids <- errorTreeWithUnreadableNode()
      first <- repairer.scan(storeId, anyAge, state = state).transform(scala.util.Success(_))
      from = state.errorLap.start().from
      second <- repairer.scan(storeId, anyAge, state = state).transform(scala.util.Success(_))
      attemptedByThen = target.deletions.map(_._1)
      third <- repairer.scan(storeId, anyAge, state = state).transform(scala.util.Success(_))
    yield
      ids should not be empty
      first.isFailure shouldBe true
      from shouldBe justAfterEntry(ids.last)
      second.isFailure shouldBe true
      withClue("the second scan repeats nothing the first handled: "):
        attemptedByThen should contain theSameElementsAs ids
      third.isFailure shouldBe true
      withClue("the third starts at the beginning, as the second reached no entry: "):
        target.deletions.drop(attemptedByThen.size).map(_._1) should contain theSameElementsAs ids

  test("after a scan whose tree read hung before it reached an entry, the next starts at the beginning"):
    val target = FailingDeletions(Future.unit)
    val repairer = StoreRepairer(client, target)
    val state = newState()
    val control = ScanControl()
    val hung = Promise[Unit]()
    // The answers to the first scan's reads of the second node, held back until the test sends them on
    @volatile var hanging: Option[ObjectId] = None
    @volatile var reads: Set[UUID] = Set()
    @volatile var answers: List[ReadResponse] = Nil
    net.observeRead = r =>
      if hanging.contains(r.objectPointer.id) then
        reads += r.readUUID
        hung.trySuccess(())
    net.dropClientResponse =
      case rr: ReadResponse if reads.contains(rr.readUUID) =>
        answers = rr :: answers
        true
      case _ => false
    for
      (ids, node) <- errorTreeOfTwoNodes()
      _ = alreadyHandled(state.errorLap, ids.map(buildErrorKey(0.toByte, _)))
      _ = hanging = Some(node.id)
      first = repairer.scan(storeId, anyAge, DeferralState(), control, state)
      _ <- hung.future
      _ = hanging = None
      _ = control.cancel()
      second <- repairer.scan(storeId, anyAge, state = state)
      attempted = target.deletions.map(_._1)
      endedEarly = first.isCompleted
      // A newer part, which has handled one entry when the hung read returns
      _ = alreadyHandled(state.errorLap, List(buildErrorKey(0.toByte, ids.head)))
      _ = net.dropClientResponse = _ => false
      _ = answers.foreach(net.sendClientResponse)
      result <- within(FiniteDuration(10, SECONDS), "the hung scan")(first)
    yield
      second.seen shouldBe 4
      attempted.take(2) should contain theSameElementsAs ids
      endedEarly shouldBe false
      withClue("the late return changes nothing: "):
        result shouldBe ScanResult.Empty
        target.deletions.size shouldBe 4
        state.errorLap.start().from shouldBe justAfterEntry(ids.head)

  test("a part whose scan ended before it could walk keeps the position"):
    // The ErrorTree part's share has passed by the time it would start
    val calls = java.util.concurrent.atomic.AtomicLong(0L)
    val pastShare = StoreRepairer(client, RecordingTarget(List(storeId)),
                                  clock = () => calls.getAndIncrement() * StoreRepairer.ErrorTreeShare.toMillis)
    val held = HeldRepairs()
    val holding = StoreRepairer(client, RecordingTarget(List(storeId), duringRepair = held.hold))
    val control = ScanControl()
    val state = newState()
    val unackedKey = Key(Array[Byte](0, 5))
    for
      ptrs <- objectsWithEntries(2)
      ids = inWalkOrder(ptrs)
      _ = alreadyHandled(state.errorLap, List(buildErrorKey(0.toByte, ids(0))))
      _ <- pastShare.scan(storeId, RepairPolicy.Default, state = state)
      errorFrom = state.errorLap.start().from
      // This scan is cancelled in its ErrorTree part, so its UnackedCommits part never starts
      _ = alreadyHandled(state.unackedLap, List(unackedKey))
      scan = holding.scan(storeId, RepairPolicy.Default, DeferralState(), control, state)
      _ <- held.begun(1)
      _ = control.cancel()
      _ = held.endAll()
      _ <- scan
    yield
      errorFrom shouldBe justAfterEntry(ids(0))
      state.unackedLap.start().from shouldBe justAfter(unackedKey)

  test("a scan whose tree walk fails with repairs outstanding ends only once they have settled"):
    val release = Promise[Unit]()
    val target = FailingDeletions(release.future)
    val repairer = StoreRepairer(client, target)
    for
      _ <- errorTreeWithUnreadableNode()
      scan = repairer.scan(storeId, anyAge)
      tree <- errorTree
      // This walk goes the same way, and fails: by the end of the last, so has the scan's
      _ <- (1 to 3).foldLeft(Future.unit): (f, _) =>
             f.flatMap(_ => tree.foreachInRange(Key(Array[Byte](0)), Key(Array[Byte](1)), (_, _, _) => Future.unit).failed)
              .map(_ => ())
      endedEarly = scan.isCompleted
      _ = release.success(())
      result <- scan.transform(scala.util.Success(_))
    yield
      endedEarly shouldBe false
      result.isFailure shouldBe true

  // ---- The bootstrap tree sweep ---------------------------------------------------------------------------------
  //
  // Writes to the bootstrap pool's own ErrorTree and UnackedCommits nodes run untracked, so a bootstrap store that
  // misses one gets no entry; only sweepBootstrapTrees heals its copy.

  /** Inserts `key` into the bootstrap errorTree in an untracked transaction store `i` misses */
  private def untrackedErrorTreeWrite(i: Int, key: Key, value: Value): Future[Unit] =
    errorTree.flatMap: tree =>
      missedByTxAsync(i, client.newRepairTransaction())(tx => tree.set(key, value)(using tx).map(_ => ()))
    .map(_ => ())

  /** Every node of `tree`, with its tier */
  private def treeNodes(tree: TieredKeyValueList): Future[List[(Int, KeyValueObjectPointer)]] =
    @volatile var nodes: List[(Int, KeyValueObjectPointer)] = Nil
    tree.foreachNode((tier, ptr) => { synchronized { nodes = (tier, ptr) :: nodes }; Future.unit })
      .map(_ => nodes.reverse)

  private def nodeKeys(i: Int, id: ObjectId): Set[Key] =
    stored(i, id).flatMap(_.kvState).map(_.content.keySet).getOrElse(Set())

  /** Store `i`'s copy of a node: its keys and revision */
  private def nodeCopy(i: Int, id: ObjectId): Option[(Set[Key], io.github.aspen_ddp.aspen.common.objects.ObjectRevision)] =
    stored(i, id).map(s => (nodeKeys(i, id), s.metadata.revision))

  private def sweep(i: Int, repairer: StoreRepairer, deferral: DeferralState): Future[SweepResult] =
    for
      _ <- settle()
      result <- pump(repairer.sweepBootstrapTrees(sid(i), RepairPolicy.Default, deferral), deadline())
      _ <- settle()
    yield result

  test("a bootstrap store that missed an untracked errorTree write is reconciled by a sweep"):
    val key = buildErrorKey(1.toByte, ObjectId(UUID.randomUUID()))
    for
      _ <- settle()
      _ <- untrackedErrorTreeWrite(2, key, buildErrorValue(HLCTimestamp.now, Array[Byte](1)))
      tree <- errorTree
      nodes <- treeNodes(tree)
      tier0 = nodes.collect { case (0, ptr) => ptr }
      heldBefore = tier0.exists(ptr => nodeKeys(2, ptr.id).contains(key))
      heldElsewhere = tier0.exists(ptr => nodeKeys(0, ptr.id).contains(key))
      entries <- errorEntries(2)
      result <- sweep(2, StoreRepairer(client, SeamTarget()), DeferralState())
    yield
      heldElsewhere shouldBe true
      withClue("store 2 missed the write, with no entry: "):
        heldBefore shouldBe false
        entries shouldBe empty
      tier0.exists(ptr => nodeKeys(2, ptr.id).contains(key)) shouldBe true
      result.reconciled should be >= 1

  test("a sweep reconciles a stale upper-tier node"):
    // Each entry carries a 400 KiB store pointer, so the 1 MiB tier-0 nodes hold two each and the tree grows a tier
    val bigPointer = Array.fill[Byte](400 * 1024)(3)
    def entryKey(n: Int) = buildErrorKey(1.toByte, ObjectId(new UUID(12, n)))
    def seed(ns: Range): Future[Unit] =
      ns.foldLeft(Future.unit): (f, n) =>
        f.flatMap(_ => untrackedErrorTreeWrite(2, entryKey(n), buildErrorValue(HLCTimestamp.Zero, bigPointer)))
    val repairer = StoreRepairer(client, SeamTarget())
    val deferral = DeferralState()
    def sweepUntilConverged(passes: Int): Future[Int] =
      sweep(2, repairer, deferral).flatMap: result =>
        if !result.needsAnotherPass then Future.successful(passes)
        else if passes <= 1 then Future.failed(new AssertionError(s"the sweep never converged: $result"))
        else sweepUntilConverged(passes - 1)
    for
      _ <- settle()
      _ <- seed(1 to 4)
      tree <- errorTree
      (tier, _, root) <- tree.rootManager.getFreshRootNode()
      // Store 2 also misses the splits' (tracked) writes of the upper tier: their entries are dropped below, so only
      // the sweep can heal its copy
      _ <- net.withStoreBehind(sid(2), root.get.pointer.id)(seed(5 to 8))
      _ <- dropErrorEntries(2)
      before <- treeNodes(tree)
      staleUpper = before.filter((t, ptr) => t >= 1 && nodeCopy(2, ptr.id) != nodeCopy(0, ptr.id))
      _ <- sweepUntilConverged(5)
      after <- treeNodes(tree)
    yield
      tier should be >= 1
      staleUpper should not be empty
      after.foreach: (t, ptr) =>
        withClue(s"tier $t node ${ptr.id}: "):
          nodeCopy(2, ptr.id) shouldBe nodeCopy(0, ptr.id)
      succeed

  test("a sweep of a converged store changes nothing and needs no further pass"):
    val repairer = StoreRepairer(client, SeamTarget())
    val deferral = DeferralState()
    for
      _ <- scanAllUntilQuiet()
      _ <- sweep(2, repairer, deferral)
      second <- sweep(2, repairer, deferral)
    yield
      second.reconciled shouldBe 0
      second.needsAnotherPass shouldBe false

  test("a store that becomes unrepairable mid-sweep leaves the sweep needing another pass"):
    // Unrepairable means not repairable here (offline, rebuilding), not only departed: it may be repairable again at
    // the next tick, so the skipped nodes must keep the store's pacing at the floor
    val unrepairable = new AtomicBoolean(false)
    val target = new SeamTarget:
      override def isRepairable(storeId: StoreId): Boolean = !unrepairable.get && super.isRepairable(storeId)
      override def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState,
                             p: Promise[ReconcileResult]): Unit =
        unrepairable.set(true)
        super.reconcile(storeId, snapshot, read, p)
    for
      _ <- scanAllUntilQuiet()
      _ <- settle()
      result <- pump(StoreRepairer(client, target).sweepBootstrapTrees(sid(2), RepairPolicy.Default, DeferralState()),
                     deadline())
    yield
      result.needsAnotherPass shouldBe true

  test("a sweep never runs the counted proof"):
    // With holds off (or every held attempt failing) the node stays deferred: the counted proof, which holds nothing,
    // would collide with the marker traffic these nodes carry
    val target = SeamTarget()
    @volatile var proofs = 0
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled,
                                 testingOnlyOnProof = (_, _, _) => proofs += 1)
    val deferral = DeferralState()
    val key = buildErrorKey(1.toByte, ObjectId(UUID.randomUUID()))
    val n = RepairPolicy.Default.proofAfterDeferrals + 1
    def sweeps(left: Int, results: List[SweepResult]): Future[List[SweepResult]] =
      if left == 0 then Future.successful(results.reverse)
      else sweep(2, repairer, deferral).flatMap(r => sweeps(left - 1, r :: results))
    for
      _ <- untrackedErrorTreeWrite(2, key, buildErrorValue(HLCTimestamp.now, Array[Byte](1)))
      tree <- errorTree
      nodes <- treeNodes(tree)
      holder = nodes.collect { case (0, ptr) if nodeKeys(0, ptr.id).contains(key) => ptr }.head
      _ = target.lockedKeys += holder.id -> Set(key)
      results <- sweeps(n, Nil)
    yield
      proofs shouldBe 0
      results.foreach(_.incomplete should be >= 1)
      nodeKeys(2, holder.id) should not contain key

  test("a sweep whose held attempts fail never falls back to the counted proof"):
    // A limit no larger than the proof margin makes every held attempt skip its proof, as a failed one
    val target = SeamTarget()
    @volatile var proofs = 0
    val repairer = StoreRepairer(client, target, testingOnlyOnProof = (_, _, _) => proofs += 1,
                                 writeHold = WriteHoldPolicy.Default.copy(limit = WriteHoldPolicy.ProofMargin))
    val deferral = DeferralState()
    val key = buildErrorKey(1.toByte, ObjectId(UUID.randomUUID()))
    val n = RepairPolicy.Default.proofAfterDeferrals + 1
    def sweeps(left: Int, results: List[SweepResult]): Future[List[SweepResult]] =
      if left == 0 then Future.successful(results.reverse)
      else sweep(2, repairer, deferral).flatMap(r => sweeps(left - 1, r :: results))
    for
      _ <- untrackedErrorTreeWrite(2, key, buildErrorValue(HLCTimestamp.now, Array[Byte](1)))
      tree <- errorTree
      nodes <- treeNodes(tree)
      holder = nodes.collect { case (0, ptr) if nodeKeys(0, ptr.id).contains(key) => ptr }.head
      _ = target.lockedKeys += holder.id -> Set(key)
      opens = countHoldOpens()
      results <- sweeps(n, Nil)
    yield
      withClue("every sweep tried a held attempt: "):
        opens.get should be >= n
      proofs shouldBe 0
      results.foreach(_.incomplete should be >= 1)
      nodeKeys(2, holder.id) should not contain key

  test("a sweep after a lock deferral reconciles the whole node, not only the deferred key"):
    // Sweep 1 defers the locked key; store 2 then misses an untracked write of another key of the same node. No
    // entry records that miss, so sweep 2 must reconcile the whole node. Holds are off so that sweep 1 stays deferred
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val deferral = DeferralState()
    val locked = buildErrorKey(1.toByte, ObjectId(new UUID(13, 1)))
    val later = buildErrorKey(1.toByte, ObjectId(new UUID(13, 2)))
    for
      _ <- settle()
      _ <- seedErrorEntry(ObjectId(new UUID(13, 0)), Array[Byte](1))
      _ <- untrackedErrorTreeWrite(2, locked, buildErrorValue(HLCTimestamp.now, Array[Byte](1)))
      tree <- errorTree
      nodes <- treeNodes(tree)
      holder = nodes.collect { case (0, ptr) if nodeKeys(0, ptr.id).contains(locked) => ptr }.head
      _ = target.lockedKeys += holder.id -> Set(locked)
      first <- sweep(2, repairer, deferral)
      _ <- untrackedErrorTreeWrite(2, later, buildErrorValue(HLCTimestamp.now, Array[Byte](2)))
      missedLater = !nodeKeys(2, holder.id).contains(later)
      laterInHolder = nodeKeys(0, holder.id).contains(later)
      second <- sweep(2, repairer, deferral)
    yield
      first.incomplete should be >= 1
      withClue("store 2 missed the later write to the same node: "):
        laterInHolder shouldBe true
        missedLater shouldBe true
      nodeKeys(2, holder.id) should contain (later)
      second.reconciled should be >= 1

  test("a bootstrap store behind on a hot errorTree node catches up in one sweep while a writer keeps writing"):
    // The writer stands for marker traffic: untracked writes to the node, one after another, so the sweep's first read
    // of it reports a lock and only a held proof can catch store 2 up while the writes go on
    val key = buildErrorKey(1.toByte, ObjectId(new UUID(14, 0)))
    val target = FirstReadLocked(keys = Set(key))
    val repairer = StoreRepairer(client, target)
    for
      _ <- settle()
      _ <- untrackedErrorTreeWrite(2, key, buildErrorValue(HLCTimestamp.now, Array[Byte](1)))
      tree <- errorTree
      nodes <- treeNodes(tree)
      holder = nodes.collect { case (0, ptr) if nodeKeys(0, ptr.id).contains(key) => ptr }.head
      missed = !nodeKeys(2, holder.id).contains(key)
      _ = target.target = Some(holder.id)
      opens = countHoldOpens()
      writer = Writer: n =>
                 val tx = TestTransactions.replaySafe(client.newRepairTransaction())
                 tree.set(buildErrorKey(1.toByte, ObjectId(new UUID(14, n + 1))),
                          buildErrorValue(HLCTimestamp.now, Array[Byte](2)))(using tx)
                   .flatMap(_ => tx.commit()).map(_ => ())
      result <- stoppingWriter(writer):
                  writer.untilCommits(3).flatMap(_ => sweep(2, repairer, DeferralState()))
      _ <- settle()
    yield
      withClue("store 2 missed the untracked write: "):
        missed shouldBe true
      opens.get should be > 0
      writer.failures shouldBe Nil
      writer.commits should be >= 3
      result.incomplete shouldBe 0
      nodeKeys(2, holder.id) should contain (key)
      nodeCopy(2, holder.id) shouldBe nodeCopy(0, holder.id)

  test("a sweep of a node the store already holds as read opens no write hold, even when the read reports a lock"):
    // Every bootstrap store sweeps every node: one that is current on a hot node must not hold its writers
    val id = ObjectId(new UUID(15, 0))
    val key = buildErrorKey(0.toByte, id)
    val target = FirstReadLocked(keys = Set(key))
    val repairer = StoreRepairer(client, target)
    for
      _ <- settle()
      _ <- seedErrorEntry(id, Array[Byte](1))
      _ <- settle()
      tree <- errorTree
      nodes <- treeNodes(tree)
      holder = nodes.collect { case (0, ptr) if nodeKeys(0, ptr.id).contains(key) => ptr }.head
      converged = nodeCopy(2, holder.id) == nodeCopy(0, holder.id)
      _ = target.target = Some(holder.id)
      opens = countHoldOpens()
      result <- sweep(2, repairer, DeferralState())
    yield
      withClue("store 2 holds the node as the other stores do: "):
        converged shouldBe true
      opens.get shouldBe 0
      result.incomplete should be >= 1

  test("sweeping a store of another pool is rejected"):
    val repairer = StoreRepairer(client, SeamTarget())
    recoverToSucceededIf[IllegalArgumentException]:
      repairer.sweepBootstrapTrees(StoreId(PoolId(UUID.randomUUID()), 0.toByte), RepairPolicy.Default,
                                   DeferralState())

  // ---- Reads while the metadata pool cannot be read -------------------------------------------------------------

  private val shortReads = FiniteDuration(200, MILLISECONDS)

  private def allStores: Set[StoreId] = net.stores.map(_.storeId).toSet

  test("a suspect's lookup during an outage ends by itself, and the next one after it succeeds"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    for
      id <- allocateObject()
      _ <- seedErrorEntry(id, Array[Byte](1))
      err <- failureInOutage(repairer.lookupEntry(storeId, id))
      found <- repairer.lookupEntry(storeId, id)
      warm <- failureInOutage(repairer.lookupEntry(storeId, id))
    yield
      err shouldBe a [ReadTimeout]
      found.isDefined shouldBe true
      warm shouldBe a [ReadTimeout]

  test("a scan during an outage fails with ReadTimeout and leaves no read running"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    val state = StoreRepairState(RepairDeadlines(client))
    def scan() = repairer.scan(storeId, RepairPolicy.Default, state = state)
    for
      id <- allocateObject()
      _ <- seedErrorEntry(id, Array[Byte](1))
      // Known beforehand, so that it is the walk of the ErrorTree that times out
      _ <- repairer.reads.trees(storeId.poolId)
      err <- failureInOutage(scan())
      after <- scan()
    yield
      err shouldBe a [ReadTimeout]
      after.repaired shouldBe 1

  test("a scan whose walk times out after seeing entries fails, and the next one goes on where it stopped"):
    // Each entry carries a 400 KiB store pointer, so the 1 MiB tier-0 nodes hold two each
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    val state = StoreRepairState(RepairDeadlines(client))
    val control = ScanControl()
    def scan(control: ScanControl) = within(FiniteDuration(10, SECONDS), "the scan"):
      repairer.scan(storeId, RepairPolicy.Default, control = control, state = state)
    for
      _ <- (1 to 4).foldLeft(Future.unit): (f, n) =>
             f.flatMap(_ => seedErrorEntry(ObjectId(new UUID(12, n)), Array.fill[Byte](400 * 1024)(3)))
      _ <- settle()
      tree <- errorTree
      nodes <- treeNodes(tree)
      leaves = nodes.collect { case (0, ptr) => ptr }
      last <- client.read(leaves.last)
      err <- net.withObjectReadsSilenced(Set(leaves.last.id))(scan(control).failed)
      after <- scan(ScanControl())
    yield
      leaves.size should be > 1
      last.contents.size should be > 0
      err shouldBe a [ReadTimeout]
      control.sawEntries shouldBe true
      after.seen shouldBe last.contents.size

  test("the ownership check during an outage leaves no read running"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), Some(HostId.BootstrapHostId),
                                 objectReadTimeout = shortReads)
    for
      id <- allocateObject()
      _ <- seedErrorEntry(id, Array[Byte](1))
      err <- failureInOutage(repairer.scan(storeId, RepairPolicy.Default))
      after <- repairer.scan(storeId, RepairPolicy.Default)
    yield
      err shouldBe a [ReadTimeout]
      after.repaired shouldBe 1

  test("a bootstrap sweep during an outage leaves no read running"):
    val repairer = StoreRepairer(client, SeamTarget(), objectReadTimeout = shortReads)
    for
      // Known beforehand, so that it is the walk of the ErrorTree that times out
      _ <- repairer.reads.trees(storeId.poolId)
      err <- failureInOutage(repairer.sweepBootstrapTrees(storeId, RepairPolicy.Default, DeferralState()))
    yield
      err shouldBe a [ReadTimeout]

  test("an entry whose allocation tree read times out is deferred, and a later scan repairs it"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    val state = StoreRepairState(RepairDeadlines(client))
    def scan() = within(FiniteDuration(10, SECONDS), "the scan"):
      repairer.scan(storeId, RepairPolicy.Default, state = state)
    for
      id <- allocateObject()
      _ <- seedErrorEntry(id, Array[Byte](1))
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      nodes <- treeNodes(pool.allocationTree)
      first <- net.withObjectReadsSilenced(nodes.map(_._2.id).toSet)(scan())
      keptAfterFirst <- errorEntryExists(id)
      second <- scan()
    yield
      first.repaired shouldBe 0
      first.deferred shouldBe 1
      keptAfterFirst shouldBe true
      second.repaired shouldBe 1

  test("a timed-out repair read does not fail an untimed read of the same tree"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    for
      id <- allocateObject()
      _ <- seedErrorEntry(id, Array[Byte](1))
      tree <- errorTree
      _ = net.readSilencedStores = allStores
      untimed = tree.get(buildErrorKey(0.toByte, id))
      err <- within(FiniteDuration(10, SECONDS), "the lookup")(repairer.lookupEntry(storeId, id).failed)
      endedEarly = untimed.isCompleted
      _ = net.readSilencedStores = Set()
      found <- within(FiniteDuration(10, SECONDS), "the untimed read")(untimed)
    yield
      err shouldBe a [ReadTimeout]
      endedEarly shouldBe false
      found.isDefined shouldBe true

  // ---- A sweep in parts, which knows what it has not repaired ----------------------------------------------------

  private def errorKey(ptr: ObjectPointer): (RepairTree, Key) = (RepairTree.Error, buildErrorKey(0.toByte, ptr.id))

  /** One part of a sweep of store `i` through the live host, then settle */
  private def livePart(i: Int, repairer: StoreRepairer, progress: SweepProgress,
                       deferral: DeferralState = DeferralState()): Future[Boolean] =
    for
      _ <- settle()
      done <- pump(repairer.sweepPart(sid(i), RepairPolicy.Default, deferral, newState(), progress, ScanControl()),
                   deadline())
      _ <- settle()
    yield done

  /** One part of a sweep of store 0 */
  private def part(repairer: StoreRepairer, progress: SweepProgress, state: StoreRepairState = newState(),
                   deferral: DeferralState = DeferralState(), control: ScanControl = ScanControl()): Future[Boolean] =
    within(FiniteDuration(20, SECONDS), "the sweep part"):
      repairer.sweepPart(storeId, RepairPolicy.Default, deferral, state, progress, control)

  test("a sweep brings a stale object up to date though its entry carries only a newer, joinable miss"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target)
    val progress = SweepProgress()
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      first <- errorTree.flatMap(_.get(buildErrorKey(2.toByte, kvPtr.id)))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      second <- errorTree.flatMap(_.get(buildErrorKey(2.toByte, kvPtr.id)))
      newest = second.get.value.bytes
      // Only the newer transaction is one the store may still join
      _ = target.mayJoin = (_, start) => start.asLong == ByteBuffer.wrap(newest).getLong
      done <- livePart(2, repairer, progress)
      left <- errorEntries(2)
    yield
      withClue("the second miss took the entry over: ")(newest should not be first.get.value.bytes)
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)
      left should contain (buildErrorKey(2.toByte, kvPtr.id))
      done shouldBe true

  test("a locked object holds a sweep up until it is unlocked, and its other entries are not revisited"):
    val target = SeamTarget()
    @volatile var reads = List[ObjectId]()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled,
      testingOnlyBeforeReconcile = (_, ptr) =>
        synchronized { reads = ptr.id :: reads }
        Future.unit)
    val progress = SweepProgress()
    for
      locked <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      other <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(locked, List(Insert(k1, Array[Byte](1)))))
      _ <- missedBy(2)(kvUpdate(other, List(Insert(k1, Array[Byte](1)))))
      // Their entries stay, so that a second visit would find them
      _ = target.mayJoin = (_, _) => true
      _ = target.lockedKeys = Map(locked.id -> Set(k1))
      first <- livePart(2, repairer, progress)
      waitsFor = progress.unrepaired
      walked = RepairTree.values.forall(progress.isFinished)
      readsFirst = reads
      _ = reads = Nil
      _ = target.lockedKeys = Map()
      second <- livePart(2, repairer, progress)
    yield
      first shouldBe false
      walked shouldBe true
      waitsFor shouldBe Set((RepairTree.Error, buildErrorKey(2.toByte, locked.id)))
      readsFirst.count(_ == other.id) shouldBe 1
      second shouldBe true
      reads shouldBe List(locked.id)
      storeKeys(2, locked) shouldBe Set(k0, k1)

  test("an entry rewritten between a sweep's walk and its retry is repaired whole before the sweep completes"):
    val target = SeamTarget()
    val repairer = StoreRepairer(client, target, writeHold = WriteHoldPolicy.Disabled)
    val progress = SweepProgress()
    val deferral = DeferralState()
    for
      kvPtr <- sharedKVObject(Map(k0 -> Value(Array[Byte](0))))
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k1, Array[Byte](1)))))
      _ = target.lockedKeys = Map(kvPtr.id -> Set(k1))
      first <- livePart(2, repairer, progress, deferral)
      narrowed = deferral.size
      _ <- missedBy(2)(kvUpdate(kvPtr, List(Insert(k2, Array[Byte](2)))))
      _ = target.lockedKeys = Map()
      second <- livePart(2, repairer, progress, deferral)
    yield
      first shouldBe false
      narrowed shouldBe 1
      second shouldBe true
      storeKeys(2, kvPtr) shouldBe Set(k0, k1, k2)

  test("an entry added behind a sweep's walk does not hold it up"):
    @volatile var behind: Option[Key] = None
    val target = RecordingTarget(List(storeId), duringRepair = _ =>
      // An entry that could not be repaired, below every other
      behind match
        case None =>
          val key = buildErrorKey(0.toByte, ObjectId(new UUID(0, 0)))
          behind = Some(key)
          seedErrorEntries(List(key -> Value(Array[Byte](1))))
        case _ => Future.unit)
    val progress = SweepProgress()
    for
      ptrs <- objectsWithEntries(3)
      done <- part(StoreRepairer(client, target, maxEntriesPerScan = 1), progress)
      left <- errorEntries(0)
    yield
      done shouldBe true
      target.repairs shouldBe inWalkOrder(ptrs)
      left shouldBe behind.toList

  test("a joinable UnackedCommits entry does not hold a sweep up, even if the store holds it live. A live one does"):
    @volatile var holds, joins = false
    val target = new RecordingTarget(List(storeId)):
      override def holdsTransaction(sid: StoreId, txid: TransactionId): Boolean = holds
      override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = joins
    val repairer = StoreRepairer(client, target)
    val live = SweepProgress()
    for
      ptr <- allocateObjectPointer()
      key <- seedUnackedEntry(1, List(ptr))
      _ = joins = true
      joinable <- part(repairer, SweepProgress())
      _ = holds = true
      joinableLive <- part(repairer, SweepProgress())
      _ = joins = false
      whileLive <- part(repairer, live)
      waitsFor = live.unrepaired
      repairedMeanwhile = target.repairs
      _ = holds = false
      afterwards <- part(repairer, live)
    yield
      joinable shouldBe true
      joinableLive shouldBe true
      whileLive shouldBe false
      waitsFor shouldBe Set((RepairTree.Unacked, key))
      repairedMeanwhile shouldBe empty
      afterwards shouldBe true
      target.repairs shouldBe List(ptr.id)

  test("an errorTree entry for a fresh object the allocation tree does not list does not hold a sweep up"):
    @volatile var joins = false
    val target = new RecordingTarget(List(storeId)):
      override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = joins
    val repairer = StoreRepairer(client, target)
    for
      _ <- seedErrorEntry(ObjectId(new UUID(9, 9)), Array[Byte](1))
      young <- part(repairer, SweepProgress())
      _ = joins = true
      joinable <- part(repairer, SweepProgress())
      left <- errorEntries(0)
    yield
      young shouldBe true
      joinable shouldBe true
      left.size shouldBe 1
      target.deletions shouldBe empty

  // The rewritten entry hides the miss it was found with. Only a repair, not its new age, settles it
  test("an entry a sweep found unrepaired and later finds young and unlisted holds it up until it is repaired"):
    val target = StaleTarget()
    val repairer = StoreRepairer(client, target)
    val progress = SweepProgress()
    for
      ptr <- objectsWithEntries(1).map(_.head)
      _ = target.stale = Set(ptr.id)
      first <- part(repairer, progress)
      _ = target.stale = Set()
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      listed <- pool.allocationTree.get(Key(ptr.id.toBytes))
      _ <- forgetAllocation(ptr.id)
      second <- part(repairer, progress)
      waitsFor = progress.unrepaired
      tx = TestTransactions.replaySafe(client.newRepairTransaction())
      _ <- pool.allocationTree.set(Key(ptr.id.toBytes), listed.get.value)(using tx)
      _ <- tx.commit()
      third <- part(repairer, progress)
    yield
      first shouldBe false
      second shouldBe false
      waitsFor shouldBe Set(errorKey(ptr))
      third shouldBe true

  test("a sweep part cancelled midway and followed by another covers every entry once"):
    val control = ScanControl()
    @volatile var cancelAt: Option[ObjectId] = None
    val target = RecordingTarget(List(storeId), duringRepair = id =>
      if cancelAt.contains(id) then control.cancel()
      Future.unit)
    val repairer = StoreRepairer(client, target, maxEntriesPerScan = 1)
    val progress = SweepProgress()
    val state = newState()
    for
      ptrs <- objectsWithEntries(4)
      lone <- allocateObjectPointer()
      _ <- seedUnackedEntry(1, List(lone))
      ids = inWalkOrder(ptrs)
      _ = cancelAt = Some(ids(1))
      first <- part(repairer, progress, state, control = control)
      repairedFirst = target.repairs
      finishedFirst = progress.isFinished(RepairTree.Error)
      second <- part(repairer, progress, state)
    yield
      first shouldBe false
      finishedFirst shouldBe false
      repairedFirst shouldBe ids.take(2)
      second shouldBe true
      target.repairs shouldBe ids :+ lone.id

  test("a sweep part cancelled at its last entry has not finished the walk"):
    val control = ScanControl()
    val target = RecordingTarget(List(storeId), duringRepair = _ => { control.cancel(); Future.unit })
    val progress = SweepProgress()
    for
      _ <- objectsWithEntries(1)
      done <- part(StoreRepairer(client, target), progress, control = control)
    yield
      done shouldBe false
      progress.isFinished(RepairTree.Error) shouldBe false

  test("an ordinary scan between two parts of a sweep leaves the position of both right"):
    val control = ScanControl()
    @volatile var cancelAt: Option[(ObjectId, ScanControl)] = None
    val target = RecordingTarget(List(storeId), duringRepair = id =>
      cancelAt.filter(_._1 == id).foreach(_._2.cancel())
      Future.unit)
    // Every entry stays, so that each walk shows what it covers
    val joinable = new RepairTarget:
      export target.{isRepairable, repairableStoreIds, holdsTransaction, snapshot, reconcile, repairDelete}
      override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = true
    val repairer = StoreRepairer(client, joinable, maxEntriesPerScan = 1)
    val progress = SweepProgress()
    val state = newState()
    val deferral = DeferralState()
    for
      ptrs <- objectsWithEntries(5)
      ids = inWalkOrder(ptrs)
      record = StoreRepairer.errorDeferralKey(buildErrorKey(0.toByte, ObjectId(new UUID(0, 0))))
      _ = deferral.record(record, ReconcileResult(Set(k0), false, false))
      _ = cancelAt = Some((ids(2), control))
      first <- part(repairer, progress, state, deferral, control)
      scanControl = ScanControl()
      _ = cancelAt = Some((ids(0), scanControl))
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, scanControl, state)
      _ = cancelAt = None
      second <- part(repairer, progress, state, deferral)
      swept = target.repairs
      recordAfterSweep = deferral.deferredKeys(record)
      _ <- repairer.scan(storeId, RepairPolicy.Default, deferral, state = state)
    yield
      first shouldBe false
      second shouldBe true
      swept shouldBe ids.take(3) ++ ids.take(1) ++ ids.drop(3)
      withClue("a sweep ends no lap of the scans: ")(recordAfterSweep shouldBe Some(Set(k0)))
      withClue("the scan goes on where the scan before it stopped: "):
        target.repairs.drop(swept.size) shouldBe ids.drop(1)

  test("an entry whose delete fails because it was rewritten counts as repaired, a malformed one does not"):
    @volatile var rewritten = false
    val target = RecordingTarget(List(storeId), duringRepair = id =>
      if rewritten then
        Future.unit
      else
        rewritten = true
        seedErrorEntry(id, Array[Byte](2)))
    val repairer = StoreRepairer(client, target)
    val progress = SweepProgress()
    val malformed = buildErrorKey(0.toByte, ObjectId(new UUID(0, 0)))
    for
      ptrs <- objectsWithEntries(1)
      done <- part(repairer, SweepProgress())
      left <- errorEntries(0)
      _ <- seedErrorEntries(List(malformed -> Value(Array[Byte](1))))
      withMalformed <- part(repairer, progress)
    yield
      done shouldBe true
      left shouldBe List(buildErrorKey(0.toByte, ptrs.head.id))
      withMalformed shouldBe false
      progress.unrepaired shouldBe Set((RepairTree.Error, malformed))

  test("an entry whose object another repair has claimed holds a sweep up, until that repair has deleted it"):
    val target = RecordingTarget(List(storeId))
    val repairer = StoreRepairer(client, target)
    val progress = SweepProgress()
    val state = newState()
    for
      ptr <- objectsWithEntries(1).map(_.head)
      claim = state.claims.tryClaim(ptr.id).get
      first <- part(repairer, progress, state)
      waitsFor = progress.unrepaired
      _ = claim.release()
      _ <- repairer.scan(storeId, RepairPolicy.Default, state = state)
      repaired = target.repairs
      second <- part(repairer, progress, state)
    yield
      first shouldBe false
      waitsFor shouldBe Set(errorKey(ptr))
      second shouldBe true
      withClue("the missing entry is not repaired again: ")(target.repairs shouldBe repaired)

  test("a UnackedCommits entry running on after its part was cancelled holds the sweep up until it ends"):
    val held = HeldRepairs()
    val target = RecordingTarget(List(storeId), duringRepair = held.hold)
    val repairer = StoreRepairer(client, target)
    val control = ScanControl()
    val progress = SweepProgress()
    val state = newState()
    for
      ptr <- allocateObjectPointer()
      key <- seedUnackedEntry(1, List(ptr))
      first = part(repairer, progress, state, control = control)
      _ <- held.begun(1)
      _ = control.cancel()
      second <- part(repairer, progress, state)
      walked = RepairTree.values.forall(progress.isFinished)
      waitsFor = progress.unrepaired
      _ = held.endAll()
      firstDone <- first
      third <- part(repairer, progress, state)
    yield
      second shouldBe false
      walked shouldBe true
      waitsFor shouldBe Set((RepairTree.Unacked, key))
      withClue("a cancelled part never says the sweep is done: ")(firstDone shouldBe false)
      third shouldBe true
      target.repairs shouldBe List(ptr.id)

  test("a sweep part held up by hung UnackedCommits entries of earlier scans leaves the sweep unfinished"):
    val held = HeldRepairs()
    val target = HungTarget(held)
    val repairer = StoreRepairer(client, target)
    val control = ScanControl()
    val progress = SweepProgress()
    val state = newState()
    for
      hung <- allocateObjects(8)
      last <- allocateObjectPointer()
      _ = target.hung = hung.map(_.id).toSet
      _ <- Future.traverse(hung.zipWithIndex)((ptr, i) => seedUnackedEntry(i + 1, List(ptr)))
      scan = repairer.scan(storeId, RepairPolicy.Default, control = control, state = state)
      _ <- held.begun(8)
      _ = control.cancel()
      _ <- seedUnackedEntry(20, List(last))
      heldUp <- part(repairer, progress, state)
      walked = progress.isFinished(RepairTree.Unacked)
      startedMeanwhile = target.repairs.contains(last.id)
      _ = held.endAll()
      _ <- scan
      afterwards <- part(repairer, progress, state)
    yield
      heldUp shouldBe false
      walked shouldBe false
      startedMeanwhile shouldBe false
      afterwards shouldBe true
      target.repairs should contain (last.id)

  test("a sweep does not finish on a store that left, or that its pool has moved elsewhere"):
    val target = RecordingTarget(List(storeId))
    // Nothing is deleted, so no delete finds out that the store has moved
    @volatile var atRepair: () => Future[Unit] = () => Future.unit
    val joinable = new RepairTarget:
      export target.{isRepairable, repairableStoreIds, holdsTransaction, snapshot, reconcile, repairDelete}
      override def localDevice(sid: StoreId): Option[StorageDeviceId] = target.localDevice(sid)
      override def mayJoinTransaction(sid: StoreId, start: HLCTimestamp): Boolean = true
    val repairer = StoreRepairer(client, joinable, Some(HostId.BootstrapHostId), ownershipRecheck = Duration.Zero,
                                 testingOnlyBeforeReconcile = (_, _) => atRepair())
    val left = SweepProgress()
    for
      _ <- objectsWithEntries(1)
      _ = atRepair = () => { target.departed.set(true); Future.unit }
      afterLeaving <- part(repairer, left)
      _ = target.departed.set(false)
      _ = atRepair = () => movePoolEntry(storeId, HostId(new UUID(5, 5)), StorageDeviceId.BootstrapStorageDeviceId)
      afterMoving <- part(repairer, SweepProgress())
      elsewhere <- part(repairer, SweepProgress())
      nodesElsewhere <- repairer.sweepBootstrapTrees(storeId, RepairPolicy.Default, DeferralState())
    yield
      nodesElsewhere.allCurrent shouldBe false
      afterLeaving shouldBe false
      left.isFinished(RepairTree.Error) shouldBe false
      afterMoving shouldBe false
      elsewhere shouldBe false

  test("a sweep part whose tree read fails has not finished the walk"):
    val repairer = StoreRepairer(client, RecordingTarget(List(storeId)), objectReadTimeout = shortReads)
    val progress = SweepProgress()
    for
      _ <- repairer.reads.trees(storeId.poolId)
      _ <- failureInOutage(part(repairer, progress))
      finished = RepairTree.values.filter(progress.isFinished).toList
      done <- part(repairer, progress)
    yield
      finished shouldBe empty
      done shouldBe true

  test("a sweep with more unrepaired entries than it remembers starts over"):
    val target = StaleTarget()
    val repairer = StoreRepairer(client, target)
    val progress = SweepProgress(maxUnrepaired = 2)
    for
      ptrs <- objectsWithEntries(3)
      _ = target.stale = ptrs.map(_.id).toSet
      first <- part(repairer, progress)
      startedOver = !RepairTree.values.exists(progress.isFinished)
      _ = target.stale = Set()
      before = target.repairs.size
      second <- part(repairer, progress)
    yield
      first shouldBe false
      startedOver shouldBe true
      second shouldBe true
      target.repairs.drop(before).toSet shouldBe ptrs.map(_.id).toSet

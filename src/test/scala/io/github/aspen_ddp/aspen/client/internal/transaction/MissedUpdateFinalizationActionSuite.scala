package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.{MissedUnackedCommit, MissedUpdate}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, ObjectType, Value}
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, RefcountUpdate, DataUpdate, DataUpdateOperation, ExclusiveRevisionLock, SharedKeyGuard, SharedRevisionLock, TransactionDescription, TransactionId}

import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.ClientId
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceSetId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.RocksDBConfig

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Tests for MissedUpdateFinalizationAction's storePointer persistence.
  *
  * The trigger (markMissedUpdates() called directly) is synthetic because none of the three ways
  * to make a store miss a commit work in TestNetwork: leaving store2 unloaded makes Host reply
  * StoreNotFound, which BaseReadDriver answers by immediately re-reading, and TestNetwork's
  * synchronous re-entrant loop turns that into unbounded recursion; a silent store is only
  * reachable via the private closeStore; and backend commit errors are discarded by
  * Tx.commitComplete. Everything downstream of the trigger is real — real TKVL, real transaction,
  * real Paxos across three MapBackends.
  */
class MissedUpdateFinalizationActionSuite extends IntegrationTestSuite:

  given ExecutionContext = executionContext

  /** Build the 17-byte errorTree key for a store and object: [poolIndex:1][objectUuid:16].
    *
    * Deliberately written out here rather than shared with the production encoder, so that a
    * bug in the key layout cannot cancel itself out between writer and reader.
    */
  private def buildErrorKey(storeId: StoreId, objectId: ObjectId): Key =
    val keyBytes = new Array[Byte](17)
    val bb = ByteBuffer.wrap(keyBytes)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.put(storeId.poolIndex)
    bb.putLong(objectId.uuid.getMostSignificantBits)
    bb.putLong(objectId.uuid.getLeastSignificantBits)
    Key(keyBytes)

  private val missedTimestamp = HLCTimestamp(1000L)

  /** Splits an errorTree value into [missedTimestamp:8][objectType:1][storePointer...], written out here for
    * the same reason as buildErrorKey. Type codes: 0 Data, 1 KeyValue, 2 unknown
    */
  private def decodeErrorValue(value: Value): (HLCTimestamp, Byte, Seq[Byte]) =
    val bb = ByteBuffer.wrap(value.bytes)
    bb.order(ByteOrder.BIG_ENDIAN)
    (HLCTimestamp(bb.getLong()), value.bytes(8), value.bytes.toSeq.drop(9))

  private def pointerWith(storePointer: Array[Byte]): DataObjectPointer =
    DataObjectPointer(ObjectId(UUID.randomUUID()), Radicle.poolId, storePointer)

  /** One DataUpdate requirement per pointer -- allReferencedObjectsSet is derived from the
    * requirements, so this is what makes the pointers visible to the action.
    */
  private def txdFor(ptrs: ObjectPointer*): TransactionDescription =
    TransactionDescription(
      transactionId = TransactionId(UUID.randomUUID()),
      startTimestamp = missedTimestamp,
      primaryObject = ptrs.head,
      designatedLeaderUID = 0.toByte,
      requirements = ptrs.toList.map: p =>
        DataUpdate(p, ObjectRevision(TransactionId(UUID.randomUUID())), DataUpdateOperation.Overwrite),
      finalizationActions = Nil,
      primaryObjectIDA = net.ida,
      poolIDAMap = Map(ptrs.head.poolId -> net.ida)
    )

  atest("errorTree value carries the missed timestamp and the object's storePointer bytes"):
    val storePointer = Array[Byte](1, 2, 3, 4)
    val ptr = pointerWith(storePointer)

    // commitErrors is left untouched, so every store takes the `case None` branch and the
    // pointer -- and its storePointer -- comes straight from allHostedObjects.
    val fa = new MissedUpdateFinalizationAction(client, txdFor(ptr))
    fa.markMissedUpdates()

    for
      _ <- fa.complete
      pool <- client.getStoragePool(Radicle.poolId)
      entry0 <- pool.errorTree.get(buildErrorKey(net.storeId0, ptr.id))
      entry1 <- pool.errorTree.get(buildErrorKey(net.storeId1, ptr.id))
      entry2 <- pool.errorTree.get(buildErrorKey(net.storeId2, ptr.id))
    yield
      entry0.isDefined shouldBe true
      decodeErrorValue(entry0.get.value) shouldBe ((missedTimestamp, 0.toByte, storePointer.toSeq))
      entry1.isDefined shouldBe true
      decodeErrorValue(entry1.get.value) shouldBe ((missedTimestamp, 0.toByte, storePointer.toSeq))
      entry2.isDefined shouldBe true
      decodeErrorValue(entry2.get.value) shouldBe ((missedTimestamp, 0.toByte, storePointer.toSeq))

  atest("storePointer is recovered by id when commitErrors reports the object"):
    val storePointer = Array[Byte](5, 6, 7, 8)
    val ptr = pointerWith(storePointer)

    // Naming a single store keeps commitErrors smaller than allDataStores, so the all-clear
    // branch in updateCommitErrors does not fire and complete the promise before any write.
    val fa = new MissedUpdateFinalizationAction(client, txdFor(ptr))
    fa.updateCommitErrors(Map(net.storeId2 -> List(ptr.id)), Set())
    fa.markMissedUpdates()

    for
      _ <- fa.complete
      pool <- client.getStoragePool(Radicle.poolId)
      entry <- pool.errorTree.get(buildErrorKey(net.storeId2, ptr.id))
    yield
      entry.isDefined shouldBe true
      decodeErrorValue(entry.get.value) shouldBe ((missedTimestamp, 0.toByte, storePointer.toSeq))

  atest("a commitErrors id absent from the txd still records an entry"):
    val ptr = pointerWith(Array[Byte](9, 10))
    val unrelatedId = ObjectId(UUID.randomUUID())

    // The record must survive even though no pointer can be found for the id. Dropping it
    // would lose the fact that a store missed an update, which no repair pass would revisit.
    val fa = new MissedUpdateFinalizationAction(client, txdFor(ptr))
    fa.updateCommitErrors(Map(net.storeId1 -> List(unrelatedId)), Set())
    fa.markMissedUpdates()

    for
      _ <- fa.complete
      pool <- client.getStoragePool(Radicle.poolId)
      entry <- pool.errorTree.get(buildErrorKey(net.storeId1, unrelatedId))
    yield
      entry.isDefined shouldBe true
      decodeErrorValue(entry.get.value) shouldBe ((missedTimestamp, 2.toByte, ObjectPointer.EmptyArray.toSeq))

  atest("an empty storePointer round-trips after the timestamp"):
    // Guards against a fix that writes an encoded pointer or a length prefix rather than the
    // raw bytes -- both would show up here as bytes after the timestamp.
    val ptr = pointerWith(ObjectPointer.EmptyArray)

    val fa = new MissedUpdateFinalizationAction(client, txdFor(ptr))
    fa.markMissedUpdates()

    for
      _ <- fa.complete
      pool <- client.getStoragePool(Radicle.poolId)
      entry <- pool.errorTree.get(buildErrorKey(net.storeId0, ptr.id))
    yield
      entry.isDefined shouldBe true
      decodeErrorValue(entry.get.value) shouldBe ((missedTimestamp, 0.toByte, ObjectPointer.EmptyArray.toSeq))

  atest("marking the same object twice is idempotent"):
    val storePointer = Array[Byte](11, 12, 13)
    val ptr = pointerWith(storePointer)
    val txd = txdFor(ptr)

    // Two separate action instances rather than calling markMissedUpdates() twice on one.
    // An action's completionPromise resolves once and stays resolved, so a second call on the
    // same instance would leave `complete` already satisfied and the assertion would race the
    // second write instead of waiting for it.
    val first = new MissedUpdateFinalizationAction(client, txd)
    first.markMissedUpdates()

    for
      _ <- first.complete
      second = new MissedUpdateFinalizationAction(client, txd)
      _ = second.markMissedUpdates()
      _ <- second.complete
      pool <- client.getStoragePool(Radicle.poolId)
      entry <- pool.errorTree.get(buildErrorKey(net.storeId0, ptr.id))
    yield
      // The re-mark is for the same miss, not a later one, so the first entry is kept.
      entry.isDefined shouldBe true
      decodeErrorValue(entry.get.value) shouldBe ((missedTimestamp, 0.toByte, storePointer.toSeq))

  /** Stages an errorTree write for `poolId` on a fresh transaction, applies limitTracking and
    * returns whether tracking is still enabled. The transaction is aborted afterward.
    */
  private def trackingAfterErrorWrite(poolId: PoolId): Future[Boolean] =
    for
      pool <- client.getStoragePool(poolId)
      tx = client.newTransaction()
      _ <- pool.errorTree.set(Key(Array[Byte](1)), Value(Array[Byte](2)))(using tx)
      _ = MissedUpdateFinalizationAction.limitTracking(poolId, tx)
      enabled = tx.missedUpdateTrackingEnabled
      _ = tx.abort(new Exception("test complete"))
    yield enabled

  atest("an ErrorTree write for the bootstrap pool disables tracking"):
    trackingAfterErrorWrite(Radicle.poolId).map(_ shouldBe false)

  atest("an ErrorTree write for the initial metadata pool keeps tracking"):
    // Its trees live in the bootstrap pool, so the write cannot loop back on itself
    trackingAfterErrorWrite(PoolId.InitialMetadataPoolId).map(_ shouldBe true)

  atest("an ErrorTree write for an ordinary pool keeps tracking"):
    for
      poolId <- client.createNewStoragePool("tracking-pool", Replication(1, 1), None, RocksDBConfig(),
                                            StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      enabled <- trackingAfterErrorWrite(poolId)
    yield enabled shouldBe true

  private def missed(store: StoreId, objectId: ObjectId = ObjectId(UUID.randomUUID()),
                     timestamp: HLCTimestamp = missedTimestamp,
                     storePointer: Array[Byte] = Array[Byte](1)): MissedUpdate =
    MissedUpdate(store, objectId, Some(ObjectType.Data), storePointer, timestamp)

  test("an errorTree entry value round-trips the timestamp, the object type and the storePointer"):
    val oid = ObjectId(new UUID(3, 4))
    val pool = PoolId(new UUID(5, 6))
    val ts = HLCTimestamp(123456789L)
    for (objectType, sp) <- List((Some(ObjectType.Data), Array[Byte](1, 2, 3, 4)), (Some(ObjectType.KeyValue), Array[Byte]()),
                                 (Some(ObjectType.KeyValue), Array[Byte](9)), (None, Array[Byte](7))) do
      val e = MissedUpdateFinalizationAction.decodeErrorEntry(
        MissedUpdateFinalizationAction.encodeErrorEntry(ts, objectType, sp))
      e.missedTimestamp shouldBe ts
      e.objectType shouldBe objectType
      e.storePointer.toList shouldBe sp.toList
      val ptr = e.pointer(pool, oid)
      ptr.map(_.objectType) shouldBe objectType
      ptr shouldBe objectType.map: t =>
        if t == ObjectType.Data then DataObjectPointer(oid, pool, sp) else KeyValueObjectPointer(oid, pool, sp)
    succeed

  /** A marker whose write transactions wait for `release` if one is given, counting them and whether they track */
  private class ObservedMarker(release: Option[Future[Unit]] = None, maxEntries: Int = 256)
    extends MissedUpdateMarker(client, maxEntries):
    @volatile var commits = 0
    @volatile var tracking: Option[Boolean] = None
    val firstCommit: Promise[Unit] = Promise()

    override private[aspen] def commitErrorTreeTransaction(tx: Transaction): Future[Unit] =
      commits += 1
      tracking = Some(tx.missedUpdateTrackingEnabled)
      firstCommit.trySuccess(())
      release.getOrElse(Future.unit).flatMap(_ => super.commitErrorTreeTransaction(tx))

  /** Writes an entry for a store of `poolId` and returns whether the transaction that committed it
    * still tracks missed updates, which pins limitTracking to after the errorTree write.
    */
  private def trackingAfterMark(poolId: PoolId): Future[Boolean] =
    val marker = new ObservedMarker
    marker.mark(List(missed(StoreId(poolId, 0.toByte)))).map(_ => marker.tracking.get)

  atest("a mark disables tracking for a bootstrap pool entry"):
    trackingAfterMark(Radicle.poolId).map(_ shouldBe false)

  atest("a mark keeps tracking for an ordinary pool entry"):
    for
      poolId <- client.createNewStoragePool("mark-pool", Replication(1, 1), None, RocksDBConfig(),
                                            StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      enabled <- trackingAfterMark(poolId)
    yield enabled shouldBe true

  atest("all of a transaction's entries are written in one transaction"):
    val marker = new ObservedMarker
    val objects = List.fill(2)(ObjectId(UUID.randomUUID()))
    val stores = List(net.storeId0, net.storeId1, net.storeId2)

    for
      _ <- marker.mark(for s <- stores; o <- objects yield missed(s, o))
      pool <- client.getStoragePool(Radicle.poolId)
      entries <- Future.sequence(for s <- stores; o <- objects yield pool.errorTree.get(buildErrorKey(s, o)))
    yield
      marker.commits shouldBe 1
      entries.forall(_.isDefined) shouldBe true

  atest("entries arriving during a write wait for one later write"):
    val release = Promise[Unit]()
    val marker = new ObservedMarker(Some(release.future))
    val first = missed(net.storeId0)
    val second = missed(net.storeId1)
    val third = missed(net.storeId2)

    val firstWritten = marker.mark(List(first))

    for
      _ <- marker.firstCommit.future
      laterWritten = List(marker.mark(List(second)), marker.mark(List(third)))
      queuedDuringWrite = marker.queued
      commitsDuringWrite = marker.commits
      _ = release.success(())
      _ <- firstWritten
      _ <- Future.sequence(laterWritten)
      pool <- client.getStoragePool(Radicle.poolId)
      entries <- Future.sequence(List(first, second, third).map(u => pool.errorTree.get(buildErrorKey(u.store, u.objectId))))
    yield
      queuedDuringWrite shouldBe 2
      commitsDuringWrite shouldBe 1
      marker.commits shouldBe 2
      marker.queued shouldBe 0
      entries.forall(_.isDefined) shouldBe true

  atest("waiting entries for the same store and object keep the newest miss, in either order"):
    val release = Promise[Unit]()
    val marker = new ObservedMarker(Some(release.future))
    val older = HLCTimestamp(1000L << 16)
    val newer = HLCTimestamp(2000L << 16)
    val rising = ObjectId(UUID.randomUUID())
    val falling = ObjectId(UUID.randomUUID())

    val blocker = marker.mark(List(missed(net.storeId1)))

    for
      _ <- marker.firstCommit.future
      written = List(marker.mark(List(missed(net.storeId0, rising, older))),
                     marker.mark(List(missed(net.storeId0, rising, newer, Array[Byte](7)))),
                     marker.mark(List(missed(net.storeId0, falling, newer, Array[Byte](7)))),
                     marker.mark(List(missed(net.storeId0, falling, older))))
      queuedDuringWrite = marker.queued
      _ = release.success(())
      _ <- blocker
      _ <- Future.sequence(written)
      pool <- client.getStoragePool(Radicle.poolId)
      risingEntry <- pool.errorTree.get(buildErrorKey(net.storeId0, rising))
      fallingEntry <- pool.errorTree.get(buildErrorKey(net.storeId0, falling))
    yield
      queuedDuringWrite shouldBe 2
      decodeErrorValue(risingEntry.get.value) shouldBe ((newer, 0.toByte, Seq[Byte](7)))
      decodeErrorValue(fallingEntry.get.value) shouldBe ((newer, 0.toByte, Seq[Byte](7)))

  atest("a backlog larger than a batch takes several writes"):
    val marker = new ObservedMarker(maxEntries = 2)
    val updates = List.fill(5)(missed(net.storeId0))

    for
      _ <- marker.mark(updates)
      pool <- client.getStoragePool(Radicle.poolId)
      entries <- Future.sequence(updates.map(u => pool.errorTree.get(buildErrorKey(u.store, u.objectId))))
    yield
      marker.commits shouldBe 3
      entries.forall(_.isDefined) shouldBe true

  atest("a batch holds at most maxEntriesPerBatch entries of the two trees together, half for each when both wait"):
    // Three of each kind with a cap of two: one of each per write, so three writes. Capping each tree separately took
    // two of each per write, and two writes
    val marker = new ObservedMarker(maxEntries = 2)
    val updates = List.fill(3)(missed(net.storeId0))
    val entry = UnackedCommitEntry(missedTimestamp, None, List(pointerWith(Array[Byte](3))))
    val txids = List.fill(3)(TransactionId(UUID.randomUUID()))
    val unacked = txids.map(MissedUnackedCommit(net.storeId0, _, entry))

    for
      _ <- marker.mark(updates, unacked)
      pool <- client.getStoragePool(Radicle.poolId)
      entries <- Future.sequence(updates.map(u => pool.errorTree.get(buildErrorKey(u.store, u.objectId))))
      written <- unackedEntries(Radicle.poolId, txids*)
    yield
      marker.commits shouldBe 3
      entries.forall(_.isDefined) shouldBe true
      written.size shouldBe 3

  private def revision = ObjectRevision(TransactionId(UUID.randomUUID()))

  /** Which of these stores have an entry for the object */
  private def markedStores(ptr: ObjectPointer, stores: List[StoreId]): Future[List[StoreId]] =
    for
      pool <- client.getStoragePool(Radicle.poolId)
      found <- Future.sequence(stores.map(s => pool.errorTree.get(buildErrorKey(s, ptr.id)).map(e => (s, e.isDefined))))
    yield found.collect { case (s, true) => s }

  /** An update of `updated` that holds locks on `shared` and `exclusive`, and on `updated` too */
  private def txdWithLocks(updated: ObjectPointer, shared: ObjectPointer, exclusive: ObjectPointer) =
    txdFor(updated).copy(requirements =
      List(DataUpdate(updated, revision, DataUpdateOperation.Overwrite),
           SharedRevisionLock(updated, revision), SharedRevisionLock(shared, revision), ExclusiveRevisionLock(exclusive, revision)))

  test("only objects locked and never changed by a transaction are lock-only"):
    val List(updated, shared, exclusive) = List.fill(3)(pointerWith(Array[Byte]()))
    txdWithLocks(updated, shared, exclusive).lockOnlyObjects shouldBe Set(shared.id, exclusive.id)

  test("an object only a SharedKeyGuard names is lock-only"):
    val List(updated, guarded) = List.fill(2)(pointerWith(Array[Byte]()))
    val guard = SharedKeyGuard(KeyValueObjectPointer(guarded.id, guarded.poolId, Array[Byte]()), None,
      List(SharedKeyGuard.Item.Absent(Key(Array[Byte](1)))))
    txdFor(updated).copy(requirements = List(DataUpdate(updated, revision, DataUpdateOperation.Overwrite), guard))
      .lockOnlyObjects shouldBe Set(guarded.id)

  /** A description built by a TransactionBuilder: `updated` is written (with a guard on it folded into its update)
    * and `guarded` is only guarded
    */
  private def builtWithGuards(updated: KeyValueObjectPointer, guarded: KeyValueObjectPointer): TransactionDescription =
    val b = new TransactionBuilder(TransactionId(UUID.randomUUID()), (_, _) => 0.toByte, ClientId(UUID.randomUUID()))
    val k1 = Key(Array[Byte](1))
    val k2 = Key(Array[Byte](2))
    b.update(updated, None, None, List(KeyValueUpdate.KeyRevision(k1, revision)), List(Insert(k1, Array[Byte](1))))
    b.guardKeys(updated, None, List(SharedKeyGuard.Item.Absent(k2)))
    b.guardKeys(guarded, None, List(SharedKeyGuard.Item.Present(k1, revision)))
    b.disableMissedUpdateTracking()
    b.buildTransaction(Map(Radicle.poolId -> net.ida), Map(), Map())._1.copy(startTimestamp = missedTimestamp)

  private def kvPointer(): KeyValueObjectPointer =
    KeyValueObjectPointer(ObjectId(UUID.randomUUID()), Radicle.poolId, Array[Byte]())

  test("a builder's guard-only object is lock-only, and an object whose guard folded into its update is not"):
    val List(updated, guarded) = List.fill(2)(kvPointer())
    builtWithGuards(updated, guarded).lockOnlyObjects shouldBe Set(guarded.id)

  atest("a store that never replied is marked for an object whose guard folded into its update, not for a guarded one"):
    val List(updated, guarded) = List.fill(2)(kvPointer())
    val fa = new MissedUpdateFinalizationAction(client, builtWithGuards(updated, guarded))
    fa.markMissedUpdates()
    val stores = List(net.storeId0, net.storeId1, net.storeId2)
    for
      _ <- fa.complete
      marked <- markedStores(updated, stores)
      markedGuarded <- markedStores(guarded, stores)
    yield
      marked shouldBe stores
      markedGuarded shouldBe Nil

  atest("a store that never replied is not marked for objects the transaction only locks"):
    val List(updated, shared, exclusive) = List.fill(3)(pointerWith(Array[Byte]()))
    val fa = new MissedUpdateFinalizationAction(client, txdWithLocks(updated, shared, exclusive))
    fa.markMissedUpdates()
    val stores = List(net.storeId0, net.storeId1, net.storeId2)
    for
      _ <- fa.complete
      marked <- markedStores(updated, stores)
      markedShared <- markedStores(shared, stores)
      markedExclusive <- markedStores(exclusive, stores)
    yield
      marked shouldBe stores
      markedShared shouldBe Nil
      markedExclusive shouldBe Nil

  atest("a commit error on an object the transaction only locks is not marked"):
    val List(updated, shared, exclusive) = List.fill(3)(pointerWith(Array[Byte]()))
    val fa = new MissedUpdateFinalizationAction(client, txdWithLocks(updated, shared, exclusive))
    fa.updateCommitErrors(Map(net.storeId2 -> List(shared.id, exclusive.id)), Set())
    fa.markMissedUpdates()
    for
      _ <- fa.complete
      markedShared <- markedStores(shared, List(net.storeId2))
      markedExclusive <- markedStores(exclusive, List(net.storeId2))
    yield
      markedShared shouldBe Nil
      markedExclusive shouldBe Nil

  test("commit errors only on objects the transaction only locks need no marks"):
    val List(updated, shared, exclusive) = List.fill(3)(pointerWith(Array[Byte]()))
    val txd = txdWithLocks(updated, shared, exclusive)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.updateCommitErrors(txd.allDataStores.map(_ -> List(shared.id)).toMap, Set())
    fa.complete.isCompleted shouldBe true

  atest("an action with no marks to write completes"):
    val ptr = pointerWith(Array[Byte](1))
    val txd = txdFor(ptr)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.updateCommitErrors(txd.allDataStores.map(_ -> Nil).toMap, Set())
    fa.markMissedUpdates()

    fa.complete.map(_ => succeed)

  // UnackedCommits entries

  /** The pool's UnackedCommits entries for `txids`. Only those: the system's own transactions write entries too
    * when a store misses one under load
    */
  private def unackedEntries(poolId: PoolId, txids: TransactionId*): Future[Map[Key, UnackedCommitEntry]] =
    for
      pool <- client.getStoragePool(poolId)
      all <- pool.unackedCommitsTree.foldLeft(Map[Key, UnackedCommitEntry]()): (acc, contents) =>
        acc ++ contents.map((k, vs) => k -> UnackedCommitEntry.decode(vs.value.bytes))
    yield all.filter((k, _) => txids.contains(UnackedCommitEntry.decodeTransactionId(k)))

  private def refcountTxd(ptr: ObjectPointer): TransactionDescription =
    txdFor(ptr).copy(requirements = List(RefcountUpdate(ptr, ObjectRefcount(0, 1), ObjectRefcount(1, 0))))

  private def kvTxd(ptr: KeyValueObjectPointer, deletes: Boolean): TransactionDescription =
    txdFor(ptr).copy(requirements =
      List(KeyValueUpdate(ptr, None, None, List(KeyValueUpdate.MayExist(Key(Array[Byte](1)))), deletes)))

  private def runMark(txd: TransactionDescription, commitErrors: Map[StoreId, List[ObjectId]]): Future[Unit] =
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.updateCommitErrors(commitErrors, Set())
    fa.markMissedUpdates()
    fa.complete

  atest("a store that sent no TxCommitted for a refcount change gets a UnackedCommits entry"):
    val ptr = pointerWith(Array[Byte](4, 2))
    val txd = refcountTxd(ptr)
    for
      _ <- runMark(txd, Map(net.storeId0 -> Nil, net.storeId1 -> Nil))
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield
      entries shouldBe Map(UnackedCommitEntry.key(net.storeId2, txd.transactionId) ->
        UnackedCommitEntry(txd.startTimestamp, None, List(ptr)))

  /** Marks `txd` as a driver that counted `voters` reports them, with every store in `commitErrors` having replied */
  private def runMarkWithVoters(txd: TransactionDescription, voters: Set[StoreId],
                                commitErrors: Map[StoreId, List[ObjectId]]): Future[Unit] =
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.commitVoters(Some(voters), Map())
    fa.updateCommitErrors(commitErrors, Set())
    fa.markMissedUpdates()
    fa.complete

  atest("a store that never voted commit gets an ErrorTree mark but no UnackedCommits entry"):
    // store2 was offline throughout: it holds no commit vote to recover, so repair through the ErrorTree is enough
    val ptr = pointerWith(Array[Byte](4, 3))
    val txd = refcountTxd(ptr)
    for
      _ <- runMarkWithVoters(txd, Set(net.storeId0, net.storeId1), Map(net.storeId0 -> Nil, net.storeId1 -> Nil))
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
      marked <- markedStores(ptr, List(net.storeId0, net.storeId1, net.storeId2))
    yield
      entries shouldBe empty
      marked shouldBe List(net.storeId2)

  atest("a commit voter that sent no TxCommitted gets a UnackedCommits entry"):
    // store1 voted commit and then crashed before applying: on recovery it looks for this entry
    val ptr = pointerWith(Array[Byte](4, 4))
    val txd = refcountTxd(ptr)
    for
      _ <- runMarkWithVoters(txd, Set(net.storeId0, net.storeId1), Map(net.storeId0 -> Nil))
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield
      entries.keySet shouldBe Set(UnackedCommitEntry.key(net.storeId1, txd.transactionId))

  atest("a commit voter that reported but keeps the state for replay gets a UnackedCommits entry and its marks " +
        "(R-W4, Q-W5)"):
    // store1's backend commit failed and keeps T's CRL state: after a reload its
    // recovered vote learns T late, and only this entry makes it apply again. store2 reported the same error without
    // keeping anything, so it is repaired through its mark alone
    val ptr = pointerWith(Array[Byte](4, 9))
    val txd = refcountTxd(ptr)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.commitVoters(Some(Set(net.storeId0, net.storeId1, net.storeId2)), Map())
    fa.updateCommitErrors(Map(net.storeId0 -> Nil, net.storeId1 -> List(ptr.id), net.storeId2 -> List(ptr.id)),
      keptForReplay = Set(net.storeId1))
    fa.markMissedUpdates()
    for
      _ <- fa.complete
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
      marked <- markedStores(ptr, List(net.storeId0, net.storeId1, net.storeId2))
    yield
      entries shouldBe Map(UnackedCommitEntry.key(net.storeId1, txd.transactionId) ->
        UnackedCommitEntry(txd.startTimestamp, None, List(ptr)))
      marked shouldBe List(net.storeId1, net.storeId2)
      fa.handedOffStores shouldBe Set(net.storeId1)

  atest("a store keeping state for replay that was not a counted voter gets no UnackedCommits entry"):
    val ptr = pointerWith(Array[Byte](4, 10))
    val txd = refcountTxd(ptr)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.commitVoters(Some(Set(net.storeId0, net.storeId1)), Map())
    fa.updateCommitErrors(Map(net.storeId0 -> Nil, net.storeId1 -> Nil, net.storeId2 -> List(ptr.id)),
      keptForReplay = Set(net.storeId2))
    fa.markMissedUpdates()
    for
      _ <- fa.complete
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield
      entries shouldBe empty

  atest("an UnackedCommits entry records the voter's incarnation, and unknown for a store the driver never heard"):
    // The driver learned the commit without counting votes, hearing only store0's prepare reply. No store sent
    // TxCommitted, so every store gets an entry: store0's with its incarnation, the others' unknown
    val ptr = pointerWith(Array[Byte](4, 8))
    val txd = refcountTxd(ptr)
    val i0 = StoreIncarnation.random()
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.commitVoters(None, Map(net.storeId0 -> i0))
    fa.markMissedUpdates()
    for
      _ <- fa.complete
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield
      entries shouldBe Map(
        UnackedCommitEntry.key(net.storeId0, txd.transactionId) -> UnackedCommitEntry(txd.startTimestamp, Some(i0), List(ptr)),
        UnackedCommitEntry.key(net.storeId1, txd.transactionId) -> UnackedCommitEntry(txd.startTimestamp, None, List(ptr)),
        UnackedCommitEntry.key(net.storeId2, txd.transactionId) -> UnackedCommitEntry(txd.startTimestamp, None, List(ptr)))

  atest("a finalizer that wrote entries for stores 1 and 2 reports handedOffStores == {1, 2}"):
    val ptr = pointerWith(Array[Byte](4, 6))
    val txd = refcountTxd(ptr)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.commitVoters(Some(Set(net.storeId0, net.storeId1, net.storeId2)), Map())
    fa.updateCommitErrors(Map(net.storeId0 -> Nil), Set())
    fa.handedOffStores shouldBe empty
    fa.markMissedUpdates()
    for _ <- fa.complete yield
      fa.handedOffStores shouldBe Set(net.storeId1, net.storeId2)

  atest("a cancelled marker that wrote nothing owes nothing"):
    val ptr = pointerWith(Array[Byte](4, 7))
    val txd = refcountTxd(ptr)
    val fa = new MissedUpdateFinalizationAction(client, txd)
    fa.updateCommitErrors(Map(net.storeId0 -> Nil), Set())
    fa.cancel()
    fa.markMissedUpdates()
    fa.handedOffStores shouldBe empty

  atest("a voter without TxCommitted gets a UnackedCommits entry for a data overwrite too"):
    val ptr = pointerWith(Array[Byte](4, 5))
    val txd = txdFor(ptr).copy(requirements =
      List(DataUpdate(ptr, ObjectRevision(TransactionId(UUID.randomUUID())), DataUpdateOperation.Overwrite)))
    for
      _ <- runMarkWithVoters(txd, Set(net.storeId0, net.storeId1), Map(net.storeId0 -> Nil))
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield
      entries shouldBe Map(UnackedCommitEntry.key(net.storeId1, txd.transactionId) ->
        UnackedCommitEntry(txd.startTimestamp, None, List(ptr)))

  atest("a flagged KV delete without a required revision gets an entry, and so does an insert-only update"):
    val delPtr = KeyValueObjectPointer(ObjectId(UUID.randomUUID()), Radicle.poolId)
    val insPtr = KeyValueObjectPointer(ObjectId(UUID.randomUUID()), Radicle.poolId)
    val deleteTx = kvTxd(delPtr, deletes = true)
    val insertTx = kvTxd(insPtr, deletes = false)
    val seen = Map(net.storeId0 -> Nil, net.storeId1 -> Nil)
    for
      _ <- runMark(deleteTx, seen)
      _ <- runMark(insertTx, seen)
      entries <- unackedEntries(Radicle.poolId, deleteTx.transactionId, insertTx.transactionId)
    yield
      entries.keySet shouldBe Set(UnackedCommitEntry.key(net.storeId2, deleteTx.transactionId),
                                  UnackedCommitEntry.key(net.storeId2, insertTx.transactionId))

  atest("a store that sent TxCommitted with object errors gets no UnackedCommits entry"):
    val ptr = pointerWith(Array[Byte](1))
    val txd = refcountTxd(ptr)
    for
      _ <- runMark(txd, Map(net.storeId0 -> Nil, net.storeId1 -> Nil, net.storeId2 -> List(ptr.id)))
      entries <- unackedEntries(Radicle.poolId, txd.transactionId)
    yield entries.isEmpty shouldBe true

  atest("a transaction spanning two pools writes each store's entry to its own pool's tree, naming only its objects"):
    for
      poolB <- client.createNewStoragePool("unacked-pool-b", Replication(1, 1), None, RocksDBConfig(),
                                           StorageDeviceSetId.BootstrapStorageDeviceSetId, 0L)
      ptrA = pointerWith(Array[Byte](1))
      ptrB = DataObjectPointer(ObjectId(UUID.randomUUID()), poolB, Array[Byte](2))
      txd = txdFor(ptrA).copy(
        requirements = List(RefcountUpdate(ptrA, ObjectRefcount(0, 1), ObjectRefcount(1, 0)),
                            RefcountUpdate(ptrB, ObjectRefcount(0, 1), ObjectRefcount(1, 0))),
        poolIDAMap = Map(Radicle.poolId -> net.ida, poolB -> Replication(1, 1)))
      _ <- runMark(txd, Map.empty)
      a <- unackedEntries(Radicle.poolId, txd.transactionId)
      b <- unackedEntries(poolB, txd.transactionId)
    yield
      a.values.toList shouldBe List.fill(3)(UnackedCommitEntry(txd.startTimestamp, None, List(ptrA)))
      b shouldBe Map(UnackedCommitEntry.key(StoreId(poolB, 0.toByte), txd.transactionId) ->
        UnackedCommitEntry(txd.startTimestamp, None, List(ptrB)))

  atest("UnackedCommits entries are written in the same transaction as the pool's ErrorTree marks"):
    val marker = new ObservedMarker
    val txid = TransactionId(UUID.randomUUID())
    val entry = UnackedCommitEntry(missedTimestamp, None, List(pointerWith(Array[Byte](3))))
    for
      _ <- marker.mark(List(missed(net.storeId0), missed(net.storeId1)),
                       List(MissedUnackedCommit(net.storeId0, txid, entry), MissedUnackedCommit(net.storeId1, txid, entry)))
      entries <- unackedEntries(Radicle.poolId, txid)
    yield
      marker.commits shouldBe 1
      entries.keySet shouldBe Set(UnackedCommitEntry.key(net.storeId0, txid), UnackedCommitEntry.key(net.storeId1, txid))

  test("a unacked commit entry round-trips and its key names the transaction"):
    val ptr = pointerWith(Array[Byte](9, 9, 9))
    val entry = UnackedCommitEntry(missedTimestamp, None, List(ptr, pointerWith(Array[Byte]())))
    val txid = TransactionId(UUID.randomUUID())
    UnackedCommitEntry.decode(entry.encode) shouldBe entry
    UnackedCommitEntry.decodeTransactionId(UnackedCommitEntry.key(net.storeId1, txid)) shouldBe txid

  // ---- Chunked UnackedCommits entries: an entry too large for a tree node is written in pieces ----------------

  test("an entry within the limit is its only chunk; a larger one splits in order, each chunk within it"):
    val ptrs = List.tabulate(10)(i => pointerWith(Array[Byte](5, i.toByte)))
    val entry = UnackedCommitEntry(missedTimestamp, None, ptrs)
    entry.chunks(entry.encodedSize) shouldBe List(entry)
    entry.encode.length shouldBe entry.encodedSize

    val limit = entry.encodedSize / 3
    val chunks = entry.chunks(limit)
    chunks.size should be > 1
    chunks.flatMap(_.objects) shouldBe ptrs
    chunks.foreach: c =>
      c.timestamp shouldBe missedTimestamp
      c.objects should not be empty
      c.encodedSize should be <= limit

    // A limit too small for one object still makes progress: one object per chunk
    entry.chunks(1).map(_.objects) shouldBe ptrs.map(List(_))

  test("chunk 0's key is the entry's key; later chunks sort after it and name the same transaction"):
    val txid = TransactionId(UUID.randomUUID())
    val head = UnackedCommitEntry.key(net.storeId1, txid)
    UnackedCommitEntry.key(net.storeId1, txid, 0) shouldBe head
    UnackedCommitEntry.isHeadKey(head) shouldBe true
    val later = (1 to 3).map(UnackedCommitEntry.key(net.storeId1, txid, _))
    later.foreach: k =>
      UnackedCommitEntry.isHeadKey(k) shouldBe false
      UnackedCommitEntry.decodeTransactionId(k) shouldBe txid
      k.bytes.take(17).toSeq shouldBe head.bytes.toSeq
    val ordering = io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering
    (head +: later).sliding(2).foreach(pair => ordering.compare(pair(0), pair(1)) should be < 0)
    succeed

  test("an entry no larger than half a leaf node, less its pair's overhead, is written whole"):
    UnackedCommitEntry.maxEncodedSize(4096) shouldBe 4096 / 2 - 64

  /** A marker whose entries are written whole only up to `maxEntry` encoded bytes */
  private class SmallEntryMarker(maxEntry: Int) extends MissedUpdateMarker(client):
    override private[aspen] def maxUnackedEntrySize(pool: io.github.aspen_ddp.aspen.client.StoragePool): Future[Int] =
      Future.successful(maxEntry)

  atest("an entry too large for the tree is written as chunks under consecutive keys, head first"):
    val txid = TransactionId(UUID.randomUUID())
    val ptrs = List.tabulate(12)(i => pointerWith(Array[Byte](6, i.toByte)))
    val entry = UnackedCommitEntry(missedTimestamp, None, ptrs)
    val limit = entry.encodedSize / 4
    val marker = new SmallEntryMarker(limit)
    for
      _ <- marker.mark(Nil, List(MissedUnackedCommit(net.storeId0, txid, entry)))
      entries <- unackedEntries(Radicle.poolId, txid)
    yield
      val expected = entry.chunks(limit)
      entries.keySet shouldBe expected.indices.map(UnackedCommitEntry.key(net.storeId0, txid, _)).toSet
      expected.indices.foreach(i => entries(UnackedCommitEntry.key(net.storeId0, txid, i)) shouldBe expected(i))
      entries.values.flatMap(_.objects).toSet shouldBe ptrs.toSet

  atest("a real tree's limit writes an ordinary entry whole"):
    val txid = TransactionId(UUID.randomUUID())
    val entry = UnackedCommitEntry(missedTimestamp, None, List.tabulate(3)(i => pointerWith(Array[Byte](7, i.toByte))))
    for
      pool <- client.getStoragePool(Radicle.poolId)
      max <- client.missedUpdateMarker.maxUnackedEntrySize(pool)
      leaf <- pool.unackedCommitsTree.leafNodeSize
      _ <- client.missedUpdateMarker.mark(Nil, List(MissedUnackedCommit(net.storeId0, txid, entry)))
      entries <- unackedEntries(Radicle.poolId, txid)
    yield
      max shouldBe UnackedCommitEntry.maxEncodedSize(leaf)
      entries shouldBe Map(UnackedCommitEntry.key(net.storeId0, txid) -> entry)

  // An entry that fits no node fails the same way on every attempt: the write gives up rather than retrying in place,
  // and the finalizer's failure path takes over (FinalizerRunner.start)
  atest("a write that fails with NodeSizeExceeded gives up"):
    val marker = new MissedUpdateMarker(client):
      override private[aspen] def commitErrorTreeTransaction(tx: Transaction): Future[Unit] =
        Future.failed(new io.github.aspen_ddp.aspen.client.tkvl.NodeSizeExceeded)
    marker.mark(List(missed(net.storeId0))).failed.map(_ shouldBe a [io.github.aspen_ddp.aspen.client.tkvl.NodeSizeExceeded])

  atest("a mark batch is checked and marked replay-safe"):
    val marker = new ObservedMarker
    val txid = TransactionId(UUID.randomUUID())
    val entry = UnackedCommitEntry(missedTimestamp, None, List(pointerWith(Array[Byte](3))))
    val update = missed(net.storeId0)
    val errorKey = buildErrorKey(update.store, update.objectId)
    val unackedKey = UnackedCommitEntry.key(net.storeId0, txid)
    for
      _ <- marker.mark(List(update))
      audit = new PinAudit(client)
      // A rewrite of a held key carries its KeyRevision, so a concurrent mark of it aborts one of the two; a new key
      // carries DoesNotExist
      _ <- marker.mark(List(update.copy(missedTimestamp = HLCTimestamp(2000L << 16))),
                       List(MissedUnackedCommit(net.storeId0, txid, entry)))
      _ = audit.stop()
    yield
      audit.unpinned shouldBe empty
      audit.replaySafeWith("missed-update marks only move forward") should not be empty
      val keyReqs = audit.built.flatMap(_.description.requirements).collect:
        case kvu: KeyValueUpdate => kvu.requirements
      .flatten
      keyReqs.exists:
        case KeyValueUpdate.KeyRevision(k, _) => k == errorKey
        case _ => false
      .shouldBe(true)
      keyReqs.exists:
        case KeyValueUpdate.DoesNotExist(k) => k == unackedKey
        case _ => false
      .shouldBe(true)

  // Monotone entries (repair-process 2.6): writes by separate markers, as by two clients, a re-run finalizer or a
  // replay

  atest("an older miss marked after a newer one keeps the newer mark and writes it again"):
    val objectId = ObjectId(UUID.randomUUID())
    val older = HLCTimestamp(1000L << 16)
    val newer = HLCTimestamp(2000L << 16)
    val second = new ObservedMarker
    for
      _ <- new MissedUpdateMarker(client).mark(List(missed(net.storeId0, objectId, newer, Array[Byte](7))))
      pool <- client.getStoragePool(Radicle.poolId)
      before <- pool.errorTree.get(buildErrorKey(net.storeId0, objectId))
      _ <- second.mark(List(missed(net.storeId0, objectId, older)))
      after <- pool.errorTree.get(buildErrorKey(net.storeId0, objectId))
    yield
      decodeErrorValue(after.get.value) shouldBe ((newer, 0.toByte, Seq[Byte](7)))
      // The rewrite moves the entry's revision, failing a repair's delete that read before the older miss committed
      after.get.revision should not be before.get.revision
      second.commits shouldBe 1

  atest("a newer miss marked after an older one replaces the older mark"):
    val objectId = ObjectId(UUID.randomUUID())
    val older = HLCTimestamp(1000L << 16)
    val newer = HLCTimestamp(2000L << 16)
    for
      _ <- new MissedUpdateMarker(client).mark(List(missed(net.storeId0, objectId, older)))
      _ <- new MissedUpdateMarker(client).mark(List(missed(net.storeId0, objectId, newer, Array[Byte](7))))
      pool <- client.getStoragePool(Radicle.poolId)
      entry <- pool.errorTree.get(buildErrorKey(net.storeId0, objectId))
    yield
      decodeErrorValue(entry.get.value) shouldBe ((newer, 0.toByte, Seq[Byte](7)))

  atest("an UnackedCommits entry written again is kept as it was"):
    val txid = TransactionId(UUID.randomUUID())
    val entry = UnackedCommitEntry(missedTimestamp, None, List(pointerWith(Array[Byte](3))))
    val key = UnackedCommitEntry.key(net.storeId0, txid)
    for
      _ <- new MissedUpdateMarker(client).mark(Nil, List(MissedUnackedCommit(net.storeId0, txid, entry)))
      pool <- client.getStoragePool(Radicle.poolId)
      before <- pool.unackedCommitsTree.get(key)
      _ <- new MissedUpdateMarker(client).mark(Nil, List(MissedUnackedCommit(net.storeId0, txid, entry)))
      after <- pool.unackedCommitsTree.get(key)
    yield
      before.isDefined shouldBe true
      after.get.revision shouldBe before.get.revision

  // Cancellation (a late resolution, or TxFinalized from another driver): nothing is written once cancelled

  /** Runs tasks only when told to. `runAll(ignoreCancel = true)` also runs cancelled ones: a timer that fires anyway */
  private class ManualTasks extends io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager(ExecutionContext.parasitic):
    private final class Task(fn: () => Unit) extends io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager.ScheduledTask:
      @volatile var cancelled = false
      def cancel(): Unit = cancelled = true
      def run(ignoreCancel: Boolean): Unit = if ignoreCancel || !cancelled then fn()
    private var tasks: List[Task] = Nil
    def scheduled: Int = synchronized(tasks.size)
    def allCancelled: Boolean = synchronized(tasks.forall(_.cancelled))
    override def schedule(delay: scala.concurrent.duration.Duration)(fn: => Unit) = synchronized:
      val t = new Task(() => fn)
      tasks = t :: tasks
      t
    def runAll(ignoreCancel: Boolean = false): Unit =
      val ts = synchronized { val t = tasks; tasks = Nil; t }
      ts.reverse.foreach(_.run(ignoreCancel))

  private class RecordingMarker(txd: TransactionDescription, tasks: ManualTasks)
    extends MissedUpdateFinalizationAction(client, txd):
    @volatile var writes = 0
    override protected def scheduler: io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager = tasks
    override protected def writeMarks(errors: List[MissedUpdate], unacked: List[MissedUnackedCommit]): Future[Unit] =
      writes += 1
      super.writeMarks(errors, unacked)

  atest("an executed marker writes when its timer fires"):
    val tasks = new ManualTasks
    val fa = new RecordingMarker(refcountTxd(pointerWith(Array[Byte](7, 1))), tasks)
    fa.execute()
    tasks.scheduled shouldBe 1
    tasks.runAll()
    fa.complete.map(_ => fa.writes shouldBe 1)

  test("a cancel before the timer fires writes nothing, even if the timer fires anyway"):
    val tasks = new ManualTasks
    val fa = new RecordingMarker(refcountTxd(pointerWith(Array[Byte](7, 2))), tasks)
    fa.execute()
    fa.cancel()
    tasks.allCancelled shouldBe true
    tasks.runAll(ignoreCancel = true)
    fa.writes shouldBe 0

  // The order a cancel racing the Finalizer's deferred execute produced: the cancel found nothing scheduled to cancel
  test("a cancel that precedes the deferred execute writes nothing"):
    val tasks = new ManualTasks
    val fa = new RecordingMarker(refcountTxd(pointerWith(Array[Byte](7, 3))), tasks)
    fa.cancel()
    fa.execute()
    tasks.scheduled shouldBe 0
    fa.markMissedUpdates()
    fa.writes shouldBe 0

  private class PendingWriteMarker(txd: TransactionDescription) extends MissedUpdateFinalizationAction(client, txd):
    val write: scala.concurrent.Promise[Unit] = scala.concurrent.Promise()
    override protected def writeMarks(errors: List[MissedUpdate], unacked: List[MissedUnackedCommit]): Future[Unit] =
      write.future

  atest("a late TxCommitted making every store clean cannot complete the marker before its writes land"):
    val txd = refcountTxd(pointerWith(Array[Byte](7, 4)))
    val fa = new PendingWriteMarker(txd)
    fa.commitVoters(Some(Set(net.storeId0, net.storeId1, net.storeId2)), Map())
    fa.updateCommitErrors(Map(net.storeId0 -> Nil, net.storeId1 -> Nil), Set())
    fa.handedOffStores shouldBe empty
    fa.markMissedUpdates()
    // The planned set is known from the hand-off, before the write lands
    fa.handedOffStores shouldBe Set(net.storeId2)

    // The store whose entry is being written now reports in
    fa.updateCommitErrors(Map(net.storeId0 -> Nil, net.storeId1 -> Nil, net.storeId2 -> Nil), Set())
    fa.complete.isCompleted shouldBe false

    fa.write.success(())
    for _ <- fa.complete yield
      fa.handedOffStores shouldBe Set(net.storeId2)

  // A mark of several pools whose write fails part way (one pool's batch committed, another gave up)
  // fails as a whole. The planned set still lists every store, cancelled or not, and the action fails, so its driver
  // starts the finalizer again (paxos-transactions 7.7)
  for cancelAfter <- List(false, true) do
    atest(s"a partially failed mark still lists every planned store (cancelled after hand-off: $cancelAfter)"):
      val txd = refcountTxd(pointerWith(Array[Byte](7, 5)))
      val fa = new PendingWriteMarker(txd)
      fa.commitVoters(Some(Set(net.storeId0, net.storeId1, net.storeId2)), Map())
      fa.updateCommitErrors(Map(net.storeId0 -> Nil), Set())
      fa.markMissedUpdates()
      if cancelAfter then fa.cancel()
      val err = new Exception("one pool's batch gave up")
      fa.write.failure(err)
      for failed <- fa.complete.failed yield
        failed shouldBe err
        fa.handedOffStores shouldBe Set(net.storeId1, net.storeId2)

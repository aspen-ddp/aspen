package io.github.aspen_ddp.aspen.server.store

import java.util.UUID

import io.github.aspen_ddp.aspen.common.ida.{AppendDelta, RandomAccessReedSolomon, Replication, XorRegion}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Delete, Insert, Key, SetMax, SetRight, KeyValueOperation, KeyValueObjectPointer, Metadata, ObjectId, ObjectRefcount, ObjectRevision, ObjectType, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{FullContentLock, KeyRevision}
import io.github.aspen_ddp.aspen.common.transaction.{StaleObjectState, KeyTimestampError, TransactionRequirement, ContentMismatch, DataUpdate, DataUpdateOperation, KeyExistenceError, KeyValueUpdate, LocalTimeError, LocalTimeRequirement, MissingObjectUpdate, ObjectExists, ObjectTypeError, RefcountMismatch, RefcountUpdate, MissingObject, RequirementCheckFailure, RequirementError, ExclusiveRevisionLock, RevisionMismatch, SharedKeyGuard, SharedRevisionLock, SliceSizeExceeded, TransactionCollision, TransactionId, UnflaggedDelete, BlindWrite, CarriedRevisionRefused, CarriedRevisions, AppendMismatch, VersionBump, WithinRangeError, GuardedKeyWritten, FalsePin}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.HashMap
import scala.language.implicitConversions

object RequirementsCheckerSuite {
  val oid1 = ObjectId(new UUID(0,1))
  val oid2 = ObjectId(new UUID(0,2))
  val rev1 = ObjectRevision(TransactionId(new UUID(0, 3)))
  val rev2 = ObjectRevision(TransactionId(new UUID(0, 4)))
  val ref1 = ObjectRefcount(1,1)
  val ref2 = ObjectRefcount(2,2)
  val ts1  = HLCTimestamp(1)
  val ts2  = HLCTimestamp(2)
  val tx1 = TransactionId(new UUID(0, 5))
  val tx2 = TransactionId(new UUID(0, 6))

  val p1 = DataObjectPointer(oid1, PoolId(new UUID(0,0)), Array[Byte]())
  val p2 = DataObjectPointer(oid2, PoolId(new UUID(0,0)), Array[Byte]())

  val kp1 = KeyValueObjectPointer(oid1, PoolId(new UUID(0,0)), Array[Byte]())
}

class RequirementsCheckerSuite extends AnyFunSuite with Matchers {

  import RequirementsCheckerSuite._

  def mkobjs(): (ObjectState, ObjectState) = {

    val o1 = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    val o2 = new ObjectState(
      oid2,
      Metadata(rev2, ref2, ts2),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    (o1, o2)
  }

  /* def check(transactionId: TransactionId,
            requirements: List[TransactionRequirement],
            objects: HashMap[ObjectId, ObjectState],
            objectUpdates: HashMap[ObjectId, DataBuffer]):
  (HashMap[ObjectId, Value], List[Value]) = {*/

  test("DataUpdate okay") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  // Slice of data store `store` holding `content`, plus a delta appending `more` to it
  private def appendFixture(content: Array[Byte], more: Array[Byte], store: Int = 0) = {
    val ida = RandomAccessReedSolomon(5, 3, 4, 8)
    val slice = ida.encode(DataBuffer(content))(store)
    val delta = ida.appendDeltas(content.length, more)(store)
    (slice, delta)
  }

  private def checkAppend(slice: DataBuffer, payload: Option[DataBuffer], reqRev: ObjectRevision = rev1,
                          op: DataUpdateOperation.Value = DataUpdateOperation.Append) = {
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.Data, slice)
    o.lockedToTransaction = Some(tx1)
    val req = DataUpdate(p1, reqRev, op)
    val updates = payload.map(p => HashMap[ObjectId, DataBuffer](oid1 -> p)).getOrElse(HashMap[ObjectId, DataBuffer]())
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), HashMap(oid1 -> o), updates)
  }

  test("Append with matching revision and delta passes") {
    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array.tabulate[Byte](30)(i => (i + 50).toByte))
    val (oerrs, errs) = checkAppend(slice, Some(delta.encode))
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("Append with wrong revision fails with RevisionMismatch") {
    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1, 2, 3))
    val (oerrs, errs) = checkAppend(slice, Some(delta.encode), rev2)
    assert(oerrs == Map(oid1 -> RevisionMismatch()))
    assert(errs.isEmpty)
  }

  test("Append whose expected slice length differs fails with AppendMismatch") {
    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1, 2, 3))
    val longer = DataBuffer(slice.getByteArray ++ Array.fill[Byte](8)(0))
    val (oerrs, errs) = checkAppend(longer, Some(delta.encode))
    assert(oerrs == Map(oid1 -> AppendMismatch()))
    assert(errs.isEmpty)
  }

  test("Append whose expected trailer differs fails with AppendMismatch") {
    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1, 2, 3), store = 2)
    // Store k-1 holds the trailer, so its delta carries an expected tail
    assert(delta.expectedTail.isDefined)
    val changed = slice.getByteArray
    changed(changed.length - 1) = (changed(changed.length - 1) ^ 0x55).toByte
    val (oerrs, errs) = checkAppend(DataBuffer(changed), Some(delta.encode))
    assert(oerrs == Map(oid1 -> AppendMismatch()))
    assert(errs.isEmpty)
  }

  test("Append with an undecodable payload fails with AppendMismatch") {
    val (slice, _) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1, 2, 3))
    val (oerrs, errs) = checkAppend(slice, Some(DataBuffer(Array[Byte](1, 2, 3))))
    assert(oerrs == Map(oid1 -> AppendMismatch()))
    assert(errs.isEmpty)
  }

  test("WriteRange with a matching mid-slice delta passes") {
    val (slice, _) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1))
    val delta = AppendDelta(slice.size, slice.size, List(XorRegion(2, Array[Byte](5, 6))), None)
    val (oerrs, errs) = checkAppend(slice, Some(delta.encode), op = DataUpdateOperation.WriteRange)
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("WriteRange whose expected slice length differs fails with AppendMismatch") {
    val (slice, _) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1))
    val delta = AppendDelta(slice.size + 8, slice.size + 8, List(XorRegion(2, Array[Byte](5, 6))), None)
    val (oerrs, errs) = checkAppend(slice, Some(delta.encode), op = DataUpdateOperation.WriteRange)
    assert(oerrs == Map(oid1 -> AppendMismatch()))
    assert(errs.isEmpty)
  }

  test("WriteRange without an object update fails with MissingObjectUpdate") {
    val (slice, _) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1))
    val (oerrs, errs) = checkAppend(slice, None, op = DataUpdateOperation.WriteRange)
    assert(oerrs == Map(oid1 -> MissingObjectUpdate()))
    assert(errs.isEmpty)
  }

  test("Append without an object update fails with MissingObjectUpdate") {
    val (slice, _) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array[Byte](1, 2, 3))
    val (oerrs, errs) = checkAppend(slice, None)
    assert(oerrs == Map(oid1 -> MissingObjectUpdate()))
    assert(errs.isEmpty)
  }

  test("VersionBump okay") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = VersionBump(p1, rev1)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1,HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("ExclusiveRevisionLock okay") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = ExclusiveRevisionLock(p1, rev1)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("every requirement on a deleted object (refcount zero) fails with MissingObject") {
    val deleted = ObjectRefcount(2, 0)
    def objects(): HashMap[ObjectId, ObjectState] =
      HashMap(oid1 -> new ObjectState(oid1, Metadata(rev1, deleted, ts1), ObjectType.Data, DataBuffer(new Array[Byte](0))))
    val updates: HashMap[ObjectId, DataBuffer] = HashMap(oid1 -> DataBuffer.Empty)
    def kvObjects(): HashMap[ObjectId, ObjectState] =
      val o = new ObjectState(oid1, Metadata(rev1, deleted, ts1), ObjectType.Data, DataBuffer(new Array[Byte](0)))
      o.kvState = Some(new KVObjectState)
      HashMap(oid1 -> o)
    val kvReq = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.DoesNotExist(Key(Array[Byte](1)))))
    val (kvErrs, kvNonObject) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(kvReq), kvObjects(), updates)
    kvErrs shouldBe Map(oid1 -> MissingObject())
    kvNonObject shouldBe empty

    for req <- List[TransactionRequirement](
           ExclusiveRevisionLock(p1, rev1),
           SharedRevisionLock(p1, rev1),
           VersionBump(p1, rev1),
           DataUpdate(p1, rev1, DataUpdateOperation.Overwrite),
           RefcountUpdate(p1, deleted, ObjectRefcount(3, 1)),
           SharedKeyGuard(kp1, None, List(SharedKeyGuard.Item.Present(Key(Array[Byte](1)), rev1))))
    do
      val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects(), updates)
      withClue(req.toString) {
        oerrs shouldBe Map(oid1 -> MissingObject())
        errs shouldBe empty
      }
  }

  private def sharedLockFixture(): Map[ObjectId, ObjectState] =
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.Data, DataBuffer(new Array[Byte](0)))
    Map(o.objectId -> o)

  private val tx3 = TransactionId(new UUID(0, 7))
  private val tx4 = TransactionId(new UUID(0, 8))

  test("SharedRevisionLock okay") {
    val objects = sharedLockFixture()
    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(SharedRevisionLock(p1, rev1)),
      objects, Map())
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("two SharedRevisionLocks on one object both pass") {
    val objects = sharedLockFixture()
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(SharedRevisionLock(p1, rev1)),
      objects, Map())
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  /** Fixed clock for the exclusive preference window, so no test depends on wall-clock timing */
  private val now = 1000000L
  private val window = SharedRevisionLock.ExclusivePreferenceWindow.toNanos

  /** Locks tx1 shared, then checks a tx2 DataUpdate on the same object at time `now` */
  private def collideWithSharedLock(objects: Map[ObjectId, ObjectState]): Map[ObjectId, RequirementError] =
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now,
      List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)), objects, Map(oid1 -> DataBuffer.Empty),
      nanoTime = () => now)
    assert(errs.isEmpty)
    oerrs

  private def checkSharedAt(objects: Map[ObjectId, ObjectState], time: Long) =
    RequirementsTesting.check(tx3, HLCTimestamp.now, List(SharedRevisionLock(p1, rev1)), objects, Map(),
      nanoTime = () => time)

  test("DataUpdate collides with a held SharedRevisionLock") {
    val objects = sharedLockFixture()
    val oerrs = collideWithSharedLock(objects)
    assert(oerrs == Map(oid1 -> TransactionCollision(tx1)))
    assert(objects(oid1).exclusiveWaitUntil == now + window)
  }

  // transaction-requirements 8.3: only a writer that fails on nothing but the shared holders opens the window
  test("a writer at a stale revision reports the mismatch and opens no exclusive preference window") {
    val objects = sharedLockFixture()
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now,
      List(DataUpdate(p1, rev2, DataUpdateOperation.Overwrite)), objects, Map(oid1 -> DataBuffer.Empty),
      nanoTime = () => now)
    assert(oerrs == Map(oid1 -> RevisionMismatch()))
    assert(errs.isEmpty)
    assert(objects(oid1).exclusiveWaitUntil == 0)
    val (soerrs, serrs) = checkSharedAt(objects, now + 1)
    assert(soerrs.isEmpty)
    assert(serrs.isEmpty)
  }

  test("a writer that fails on another object opens no exclusive preference window") {
    val objects = sharedLockFixture() ++ Map(oid2 -> mkobjs()._2)
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val reqs = List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite), VersionBump(p2, rev1))
    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, reqs, objects,
      Map(oid1 -> DataBuffer.Empty), nanoTime = () => now)
    assert(oerrs == Map(oid1 -> TransactionCollision(tx1), oid2 -> RevisionMismatch()))
    assert(errs.isEmpty)
    assert(objects(oid1).exclusiveWaitUntil == 0)
  }

  test("a writer that fails a non-object requirement opens no exclusive preference window") {
    val objects = sharedLockFixture()
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val reqs = List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite),
      LocalTimeRequirement(HLCTimestamp(1), LocalTimeRequirement.Requirement.LessThan))
    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, reqs, objects,
      Map(oid1 -> DataBuffer.Empty), nanoTime = () => now)
    assert(oerrs == Map(oid1 -> TransactionCollision(tx1)))
    assert(errs == List(LocalTimeError()))
    assert(objects(oid1).exclusiveWaitUntil == 0)
  }

  test("SharedRevisionLock refused during the exclusive preference window") {
    val objects = sharedLockFixture()
    collideWithSharedLock(objects)
    val (oerrs, errs) = checkSharedAt(objects, now + window - 1)
    assert(oerrs.keySet == Set(oid1))
    assert(oerrs(oid1).isInstanceOf[TransactionCollision])
    assert(errs.isEmpty)
  }

  test("SharedRevisionLock accepted once the exclusive preference window closes") {
    val objects = sharedLockFixture()
    collideWithSharedLock(objects)
    val (oerrs, errs) = checkSharedAt(objects, now + window)
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("a committed transaction's re-check ignores locks held by other transactions") {
    val objects = sharedLockFixture()
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    objects(oid1).lockedToTransaction = Some(tx3)
    val reqs = List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite))
    val updates = Map(oid1 -> DataBuffer.Empty)

    RequirementsTesting.check(tx2, HLCTimestamp.now, reqs, objects, updates)._1.keySet shouldBe Set(oid1)
    objects(oid1).exclusiveWaitUntil = 0

    val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, reqs, objects, updates, applying = true)
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
    // Applying takes no locks, so it does not hold off shared lockers either
    assert(objects(oid1).exclusiveWaitUntil == 0)
  }

  test("unlock releases only locks held by the unlocking transaction") {
    val objects = sharedLockFixture()
    objects(oid1).lockedToTransaction = Some(tx2)
    RequirementsLocker.unlock(tx1, List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)), objects, Map())
    assert(objects(oid1).lockedToTransaction == Some(tx2))
  }

  test("a committing SharedRevisionLock is applied during the exclusive preference window") {
    val objects = sharedLockFixture()
    collideWithSharedLock(objects)
    // Tx unlocks before applying, so the re-check at apply time must not be refused by the window
    RequirementsLocker.unlock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    val result = RequirementsTesting.apply(tx1, HLCTimestamp.now, List(SharedRevisionLock(p1, rev1)), objects, Map())
    assert(result.uncommittable.isEmpty)
  }

  test("SharedRevisionLock fails on revision mismatch") {
    val objects = sharedLockFixture()
    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(SharedRevisionLock(p1, rev2)),
      objects, Map())
    assert(oerrs == Map(oid1 -> RevisionMismatch()))
    assert(errs.isEmpty)
  }

  test("SharedRevisionLock unlock releases the object for exclusive use") {
    val objects = sharedLockFixture()
    RequirementsLocker.lock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    assert(objects(oid1).lockHolders == Set(tx1))
    RequirementsLocker.unlock(tx1, List(SharedRevisionLock(p1, rev1)), objects, Map())
    assert(objects(oid1).sharedLocks.isEmpty)
    val (oerrs, _) = RequirementsTesting.check(tx2, HLCTimestamp.now,
      List(DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)), objects, Map(oid1 -> DataBuffer.Empty))
    assert(oerrs.isEmpty)
  }

  test("VersionBump failure on tx collision") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx2)

    val req = VersionBump(p1, rev1)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> TransactionCollision(tx2))
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("ExclusiveRevisionLock failure on tx collision") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx2)

    val req = ExclusiveRevisionLock(p1, rev1)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> TransactionCollision(tx2))
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("ExclusiveRevisionLock failure on revision mismatch") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    val req = ExclusiveRevisionLock(p1, rev2)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> RevisionMismatch())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  // A deleted object has no ObjectState on its stores, so a replay that pins it cannot pass there
  test("a revision requirement on an object absent from the store fails") {
    for req <- List(ExclusiveRevisionLock(p1, rev1), DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)) do
      val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), HashMap[ObjectId, ObjectState](),
        HashMap[ObjectId, DataBuffer](oid1 -> DataBuffer.Empty))
      withClue(s"$req: ") {
        oerrs shouldBe Map(oid1 -> MissingObject())
        errs shouldBe empty
      }
  }

  test("VersionBump failure on revision mismatch") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    val req = VersionBump(p1, rev2)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> RevisionMismatch())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("Refcount okay") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = RefcountUpdate(p1, ref1, ref2)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("DataUpdate no collision when already locked to same transaction") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    o.lockedToTransaction = Some(tx1)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("Missing object update data") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> MissingObjectUpdate())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("Transaction collision") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = DataUpdate(p1, rev1, DataUpdateOperation.Overwrite)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    o.lockedToTransaction = Some(tx2)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> TransactionCollision(tx2))
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("Revision mismatch") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = DataUpdate(p1, rev2, DataUpdateOperation.Overwrite)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> RevisionMismatch())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("Refcount mismatch") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = RefcountUpdate(p1, ref2, ref1)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    expected += (o.objectId -> RefcountMismatch())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("Localtime GreaterThan holds when the local time is later") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = LocalTimeRequirement(ts1, LocalTimeRequirement.Requirement.GreaterThan)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("Localtime LessThan fails when the local time is later") {
    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.lockedToTransaction = Some(tx1)

    val req = LocalTimeRequirement(ts1, LocalTimeRequirement.Requirement.LessThan)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap
    var expected: HashMap[ObjectId, RequirementError] = new HashMap

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs == List(LocalTimeError()))
  }

  test("Localtime comparisons hold exactly as named against the local time") {
    import LocalTimeRequirement.Requirement.{Equals, GreaterThan, LessThan}

    def holds(req: LocalTimeRequirement.Requirement.Value, ts: Long, now: Long): Boolean =
      try
        RequirementsChecker.checkLocalTime(LocalTimeRequirement(HLCTimestamp(ts), req), HLCTimestamp(now))
        true
      catch case _: Throwable => false

    assert(holds(Equals, 5, 5))
    assert(!holds(Equals, 5, 4))
    assert(!holds(Equals, 5, 6))
    assert(holds(LessThan, 5, 4))
    assert(!holds(LessThan, 5, 5))
    assert(!holds(LessThan, 5, 6))
    assert(holds(GreaterThan, 5, 6))
    assert(!holds(GreaterThan, 5, 5))
    assert(!holds(GreaterThan, 5, 4))
  }

  test("KeyValues checks") {
    val k1 = Key(Array[Byte](1))
    val k2 = Key(Array[Byte](2))
    val k3 = Key(Array[Byte](3))
    val k4 = Key(Array[Byte](4))

    var content: HashMap[Key, ValueState] = new HashMap

    content += (k1 -> new ValueState(Value(Array[Byte]()), rev1, ts1))
    // tx2 holds k2's lock. A required object revision locks the whole object, so it collides with that lock for any
    // other transaction: the checks below that are about something else run as tx2
    content += (k2 -> new ValueState(Value(Array[Byte]()), rev1, ts1))

    val kvos = new KVObjectState
    kvos.content = content
    kvos.keyLocks = Map(k2 -> tx2)

    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.kvState = Some(kvos)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    {
      val lst = List(KeyRevision(k1, rev1), KeyRevision(k2, rev1))
      val req = KeyValueUpdate(kp1, Some(rev1), Some(FullContentLock(lst)), List())

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val lst = List(KeyRevision(k1, rev1), KeyRevision(k2, rev1))
      val req = KeyValueUpdate(kp1, Some(rev1), Some(FullContentLock(lst)), List())

      val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> TransactionCollision(tx2))
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val lst = List(KeyRevision(k1, rev2), KeyRevision(k2, rev1))
      val req = KeyValueUpdate(kp1, Some(rev1), Some(FullContentLock(lst)), List())

      // Checked as tx2, which holds k2's lock: for any other transaction the lock collision is reported first
      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> ContentMismatch())
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val lst = List(KeyRevision(k1, rev1))
      val req = KeyValueUpdate(kp1, Some(rev1), Some(FullContentLock(lst)), List())

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> ContentMismatch())
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val lst = List(KeyRevision(k1, rev2), KeyRevision(k2, rev1), KeyRevision(k3, rev1))
      val req = KeyValueUpdate(kp1, Some(rev1), Some(FullContentLock(lst)), List())

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> ContentMismatch())
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.KeyRevision(k1, rev1)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.KeyRevision(k1, rev2)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> RevisionMismatch())
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {// content lock prevents regular locking
      kvos.contentLocked = Some(tx2)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.Exists(k1)))

      val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> TransactionCollision(tx2))
      assert(oerrs == expected)
      assert(errs.isEmpty)
      kvos.contentLocked = None
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.Exists(k1)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.MayExist(k1)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.MayExist(k4)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.DoesNotExist(k1)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> KeyExistenceError())
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.DoesNotExist(k4)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.Exists(k2)))

      val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> TransactionCollision(tx2))
      assert(oerrs == expected)
      assert(errs.isEmpty)
    }

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.TimestampEquals(k1, ts1)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    // k1 and k2 hold timestamp ts1. Each comparison holds exactly as named: the key's timestamp against the given one
    def timestampCheck(kreq: KeyValueUpdate.KeyRequirement): Map[ObjectId, RequirementError] =
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(kreq))
      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)
      assert(errs.isEmpty)
      oerrs

    val ts0 = HLCTimestamp(0)
    assert(timestampCheck(KeyValueUpdate.TimestampLessThan(k2, ts2)).isEmpty)
    assert(timestampCheck(KeyValueUpdate.TimestampLessThan(k2, ts1)) == Map(o.objectId -> KeyTimestampError()))
    assert(timestampCheck(KeyValueUpdate.TimestampLessThan(k2, ts0)) == Map(o.objectId -> KeyTimestampError()))
    assert(timestampCheck(KeyValueUpdate.TimestampGreaterThan(k1, ts0)).isEmpty)
    assert(timestampCheck(KeyValueUpdate.TimestampGreaterThan(k1, ts1)) == Map(o.objectId -> KeyTimestampError()))
    assert(timestampCheck(KeyValueUpdate.TimestampGreaterThan(k1, ts2)) == Map(o.objectId -> KeyTimestampError()))
    assert(timestampCheck(KeyValueUpdate.TimestampEquals(k1, ts2)) == Map(o.objectId -> KeyTimestampError()))

    {
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k2, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
    }

    {
      kvos.min = Some(k1)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k2, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
      kvos.min = None
    }

    {
      kvos.max = Some(k3)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k2, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
      kvos.max = None
    }

    {
      kvos.min = Some(k1)
      kvos.max = Some(k3)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k2, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      assert(oerrs.isEmpty)
      assert(errs.isEmpty)
      kvos.min = None
      kvos.max = None
    }

    {
      kvos.min = Some(k3)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k2, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> WithinRangeError())
      assert(oerrs == expected)
      assert(errs.isEmpty)
      kvos.min = None
    }

    {
      kvos.min = Some(k2)
      kvos.max = Some(k4)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k1, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> WithinRangeError())
      assert(oerrs == expected)
      assert(errs.isEmpty)
      kvos.min = None
      kvos.max = None
    }

    {
      kvos.min = Some(k1)
      kvos.max = Some(k3)
      val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.WithinRange(k4, ByteArrayKeyOrdering)))

      val (oerrs, errs) = RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)

      var expected: HashMap[ObjectId, RequirementError] = new HashMap
      expected += (o.objectId -> WithinRangeError())
      assert(oerrs == expected)
      assert(errs.isEmpty)
      kvos.min = None
      kvos.max = None
    }
  }

  test("unexpected error checking an object requirement fails that object") {
    // A malformed key requirement makes the inner match throw a MatchError. The check cannot
    // be evaluated, so it must be reported as an error against the object rather than ignored.
    val kvos = new KVObjectState

    val o = new ObjectState(
      oid1,
      Metadata(rev1, ref1, ts1),
      ObjectType.Data,
      DataBuffer(new Array[Byte](0))
    )

    o.kvState = Some(kvos)

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    var updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o.objectId -> o)
    updates += (o.objectId -> DataBuffer.Empty)

    val req = KeyValueUpdate(kp1, Some(rev1), None, List(null))

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    var expected: HashMap[ObjectId, RequirementError] = new HashMap
    expected += (o.objectId -> RequirementCheckFailure())
    assert(oerrs == expected)
    assert(errs.isEmpty)
  }

  test("unexpected error checking a non-object requirement fails the transaction") {
    // A LocalTimeRequirement with no valid comparison makes checkLocalTime throw a MatchError.
    // There is no object to attribute it to, so it becomes a non-object error.
    val (o1, _) = mkobjs()

    var objects: HashMap[ObjectId, ObjectState] = new HashMap
    val updates: HashMap[ObjectId, DataBuffer] = new HashMap

    objects += (o1.objectId -> o1)

    val req = LocalTimeRequirement(ts1, null)

    val (oerrs, errs) = RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates)

    assert(oerrs.isEmpty)
    assert(errs == List(RequirementCheckFailure()))
  }

  // --- Max slice size ---------------------------------------------------------------------------

  private def checkSized(op: DataUpdateOperation.Value, current: DataBuffer, payload: DataBuffer,
                         maxSliceSize: Option[Long]) =
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.Data, current)
    val req = DataUpdate(p1, rev1, op)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), HashMap(oid1 -> o), HashMap(oid1 -> payload),
      maxSliceSize)

  test("Overwrite exactly at the max slice size passes") {
    val (oerrs, errs) = checkSized(DataUpdateOperation.Overwrite, DataBuffer(new Array[Byte](0)),
      DataBuffer(new Array[Byte](100)), Some(100))
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("Overwrite one byte over the max slice size fails with SliceSizeExceeded") {
    val (oerrs, errs) = checkSized(DataUpdateOperation.Overwrite, DataBuffer(new Array[Byte](0)),
      DataBuffer(new Array[Byte](101)), Some(100))
    assert(oerrs == Map(oid1 -> SliceSizeExceeded(101, 100)))
    assert(errs.isEmpty)
  }

  test("shrinking Overwrite of an object already above the max slice size passes") {
    val (oerrs, errs) = checkSized(DataUpdateOperation.Overwrite, DataBuffer(new Array[Byte](200)),
      DataBuffer(new Array[Byte](150)), Some(100))
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("growing Overwrite of an object already above the max slice size fails") {
    val (oerrs, errs) = checkSized(DataUpdateOperation.Overwrite, DataBuffer(new Array[Byte](200)),
      DataBuffer(new Array[Byte](201)), Some(100))
    assert(oerrs == Map(oid1 -> SliceSizeExceeded(201, 100)))
    assert(errs.isEmpty)
  }

  test("Append whose new slice length crosses the max slice size fails with SliceSizeExceeded") {
    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), Array.tabulate[Byte](30)(_.toByte))
    assert(delta.newSliceLength > slice.size)
    val atLimit = checkSized(DataUpdateOperation.Append, slice, delta.encode, Some(delta.newSliceLength.toLong))
    assert(atLimit._1.isEmpty)
    assert(atLimit._2.isEmpty)
    val (oerrs, errs) = checkSized(DataUpdateOperation.Append, slice, delta.encode,
      Some(delta.newSliceLength.toLong - 1))
    assert(oerrs == Map(oid1 -> SliceSizeExceeded(delta.newSliceLength, delta.newSliceLength - 1)))
    assert(errs.isEmpty)
  }

  test("WriteRange whose new slice length crosses the max slice size fails with SliceSizeExceeded") {
    val slice = DataBuffer(Array.tabulate[Byte](16)(_.toByte))
    val delta = AppendDelta(16, 20, List(XorRegion(16, Array[Byte](1, 2, 3, 4))), None)
    val atLimit = checkSized(DataUpdateOperation.WriteRange, slice, delta.encode, Some(20))
    assert(atLimit._1.isEmpty)
    assert(atLimit._2.isEmpty)
    val (oerrs, errs) = checkSized(DataUpdateOperation.WriteRange, slice, delta.encode, Some(19))
    assert(oerrs == Map(oid1 -> SliceSizeExceeded(20, 19)))
    assert(errs.isEmpty)
  }

  test("WriteRange inside an object already above the max slice size passes") {
    val slice = DataBuffer(Array.tabulate[Byte](16)(_.toByte))
    val delta = AppendDelta(16, 16, List(XorRegion(2, Array[Byte](1, 2))), None)
    val (oerrs, errs) = checkSized(DataUpdateOperation.WriteRange, slice, delta.encode, Some(8))
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  /** A KeyRevision for each key `ops` delete, as a Delete needs (refuseBlindWrites) */
  private def deleteRevisions(kvos: KVObjectState, ops: List[KeyValueOperation]): List[KeyValueUpdate.KeyRequirement] =
    ops.collect { case d: Delete => KeyRevision(d.key, kvos.content(d.key).revision) }

  private def checkKVSized(kvos: KVObjectState, ops: List[KeyValueOperation], maxSliceSize: Option[Long]) =
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.KeyValue, kvos.encode())
    o.kvState = Some(kvos)
    val req = KeyValueUpdate(kp1, Some(rev1), None, deleteRevisions(kvos, ops),
      deletesKeys = ops.exists(_.isInstanceOf[Delete]))
    val payload = KeyValueOperation.encode(ops, Replication(3, 2))(0)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), HashMap(oid1 -> o), HashMap(oid1 -> payload),
      maxSliceSize)

  test("KeyValue insert that pushes the serialized size over the max slice size fails") {
    val k = Key(Array[Byte](1))
    val v = Array.fill[Byte](10)(7)
    // Empty state: mask byte + 1-byte count. Entry: 16-byte revision + 8-byte timestamp
    // + (1 + 1) key + (1 + 10) value.
    val newSize = 2 + 24 + 2 + 11
    assert(KVObjectState.encodedSize(None, None, None, None,
      Map(k -> new ValueState(Value(v), rev1, ts1))) == newSize)

    val atLimit = checkKVSized(new KVObjectState, List(Insert(k, v)), Some(newSize.toLong))
    assert(atLimit._1.isEmpty)
    assert(atLimit._2.isEmpty)

    val (oerrs, errs) = checkKVSized(new KVObjectState, List(Insert(k, v)), Some(newSize.toLong - 1))
    assert(oerrs == Map(oid1 -> SliceSizeExceeded(newSize, newSize - 1)))
    assert(errs.isEmpty)
  }

  test("KeyValue delete from an object already above the max slice size passes") {
    val kvos = new KVObjectState
    kvos.content = Map(
      Key(Array[Byte](1)) -> new ValueState(Value(Array.fill[Byte](50)(1)), rev1, ts1),
      Key(Array[Byte](2)) -> new ValueState(Value(Array.fill[Byte](50)(2)), rev1, ts1))
    val (oerrs, errs) = checkKVSized(kvos, List(new Delete(Key(Array[Byte](1)))), Some(10))
    assert(oerrs.isEmpty)
    assert(errs.isEmpty)
  }

  test("maxSliceSize None never fails on size") {
    val big = DataBuffer(new Array[Byte](1 << 20))
    val ow = checkSized(DataUpdateOperation.Overwrite, DataBuffer(new Array[Byte](0)), big, None)
    assert(ow._1.isEmpty)
    assert(ow._2.isEmpty)

    val (slice, delta) = appendFixture(Array.tabulate[Byte](20)(_.toByte), new Array[Byte](10000))
    val ap = checkSized(DataUpdateOperation.Append, slice, delta.encode, None)
    assert(ap._1.isEmpty)
    assert(ap._2.isEmpty)

    val kv = checkKVSized(new KVObjectState, List(Insert(Key(Array[Byte](1)), new Array[Byte](10000))), None)
    assert(kv._1.isEmpty)
    assert(kv._2.isEmpty)
  }


  /** checkKVSized with `reserved` held on the object (ObjectState.sliceReservations) by other commit votes */
  private def checkKVReserved(kvos: KVObjectState, ops: List[KeyValueOperation], reserved: Map[TransactionId, SliceGrowth],
                              limit: Long, applying: Boolean = false) =
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.KeyValue, kvos.encode())
    o.kvState = Some(kvos)
    o.sliceReservations = reserved
    val req = KeyValueUpdate(kp1, Some(rev1), None, deleteRevisions(kvos, ops),
      deletesKeys = ops.exists(_.isInstanceOf[Delete]))
    val payload = KeyValueOperation.encode(ops, Replication(3, 2))(0)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), HashMap(oid1 -> o), HashMap(oid1 -> payload),
      Some(limit), applying = applying)._1

  private def kvWith(n: Int, valueSize: Int = 1): KVObjectState =
    val kvos = new KVObjectState
    kvos.content = (0 until n).map(i => Key(BigInt(i + 1000).toByteArray) ->
      new ValueState(Value(new Array[Byte](valueSize)), rev1, ts1)).toMap
    kvos

  test("A growing KeyValue update counts the growth other commit votes hold reserved, at vote and at apply") {
    val kvos = kvWith(1)
    val ins = List(Insert(Key(Array[Byte](1)), new Array[Byte](10)))
    val alone = kvos.encodedSizeAfter(ins, ObjectRevision(tx1), HLCTimestamp.now).toLong
    val other = Map(tx2 -> SliceGrowth(37, 1))
    checkKVReserved(kvos, ins, Map(), alone) shouldBe empty
    checkKVReserved(kvos, ins, other, alone + 37) shouldBe empty
    checkKVReserved(kvos, ins, other, alone + 36) shouldBe Map(oid1 -> SliceSizeExceeded(alone + 37, alone + 36))
    checkKVReserved(kvos, ins, other, alone + 36, applying = true) shouldBe
      Map(oid1 -> SliceSizeExceeded(alone + 37, alone + 36))
    // A transaction's own reservation is not counted twice
    checkKVReserved(kvos, ins, Map(tx1 -> SliceGrowth(37, 1)), alone) shouldBe empty
    // Shrinking reservations lower nothing: they may not apply first
    checkKVReserved(kvos, ins, Map(tx2 -> SliceGrowth(-100, -1)), alone - 1) shouldBe
      Map(oid1 -> SliceSizeExceeded(alone, alone - 1))
  }

  test("The reserved entries count toward the entry-count varint") {
    // 126 entries: a one-byte count. This insert and a reserved one make 128, a two-byte count
    val kvos = kvWith(126)
    val ins = List(Insert(Key(Array[Byte](1)), new Array[Byte](10)))
    val alone = kvos.encodedSizeAfter(ins, ObjectRevision(tx1), HLCTimestamp.now).toLong
    val other = Map(tx2 -> SliceGrowth(37, 1))
    checkKVReserved(kvos, ins, other, alone + 38) shouldBe empty
    checkKVReserved(kvos, ins, other, alone + 37) shouldBe Map(oid1 -> SliceSizeExceeded(alone + 38, alone + 37))
  }

  test("A KeyValue update that grows nothing passes beside reservations past the limit") {
    val kvos = kvWith(3, valueSize = 50)
    val del = List(new Delete(Key(BigInt(1000).toByteArray)))
    checkKVReserved(kvos, del, Map(tx2 -> SliceGrowth(500, 5)), 10) shouldBe empty
    // A smaller value for an existing key
    val smaller = List(Insert(Key(BigInt(1001).toByteArray), new Array[Byte](10)))
    checkKVReserved(kvos, smaller, Map(tx2 -> SliceGrowth(500, 5)), 10) shouldBe empty
  }

  test("KVObjectState.growth plus the count varint change is encodedSizeAfter's change") {
    val kvos = kvWith(127, valueSize = 5)
    kvos.max = Some(Key(Array[Byte](9)))
    val ts = HLCTimestamp.now
    val cases = List(
      List(Insert(Key(Array[Byte](1)), new Array[Byte](10))),
      List(new Delete(Key(BigInt(1000).toByteArray))),
      List(Insert(Key(BigInt(1001).toByteArray), new Array[Byte](300)), new Delete(Key(BigInt(1002).toByteArray)),
        Insert(Key(Array[Byte](2)), new Array[Byte](1)), SetMax(Key(Array[Byte](1, 2, 3))), SetRight(new Array[Byte](4))),
      List(Insert(Key(Array[Byte](3)), new Array[Byte](1)), new Delete(Key(Array[Byte](3)))))
    for ops <- cases do
      val g = kvos.growth(ops, ObjectRevision(tx1), ts)
      val count = kvos.content.size
      val after = kvos.encodedSizeAfter(ops, ObjectRevision(tx1), ts)
      val varint = (n: Int) => io.github.aspen_ddp.aspen.common.util.Varint.getUnsignedIntEncodingLength(n)
      withClue(ops.toString) {
        (kvos.encodedSize + g.bytes + varint(count + g.entries) - varint(count)) shouldBe after
      }
  }

  test("A commit vote reserves its slice growth with its locks and releases it with them") {
    val kvos = kvWith(1)
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.KeyValue, kvos.encode())
    o.kvState = Some(kvos)
    val key = Key(Array[Byte](1))
    val req = KeyValueUpdate(kp1, None, None, List(KeyValueUpdate.DoesNotExist(key)))
    val ops = List(Insert(key, new Array[Byte](10)))
    val payload = KeyValueOperation.encode(ops, Replication(3, 2))(0)
    val ts = HLCTimestamp.now
    val objects = HashMap(oid1 -> o)
    val growth = RequirementsChecker.sliceGrowth(tx1, ts, List(req), objects, HashMap(oid1 -> payload))
    growth shouldBe Map(oid1 -> kvos.growth(ops, ObjectRevision(tx1), ts))
    growth(oid1).entries shouldBe 1
    val writes = KVWrites.from(List(req), Map(oid1 -> payload))
    RequirementsLocker.lock(tx1, List(req), objects, writes, growth = growth)
    o.sliceReservations shouldBe Map(tx1 -> growth(oid1))
    RequirementsLocker.unlock(tx1, List(req), objects, writes)
    o.sliceReservations shouldBe empty
  }

  private def emptyKVObject(): Map[ObjectId, ObjectState] =
    val o = new ObjectState(oid1, Metadata(rev1, ref1, ts1), ObjectType.KeyValue, DataBuffer(new Array[Byte](0)))
    o.kvState = Some(new KVObjectState)
    Map(o.objectId -> o)

  test("a transaction's own KV locks do not collide with its re-check") {
    val objects = emptyKVObject()
    val k = Key(Array[Byte](1))
    val req = KeyValueUpdate(kp1, Some(rev1), None, List(KeyValueUpdate.DoesNotExist(k),
      KeyValueUpdate.WithinRange(k, ByteArrayKeyOrdering)))
    val updates = Map(oid1 -> DataBuffer.Empty)

    RequirementsLocker.lock(tx1, List(req), objects, Map())

    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates) shouldBe (Map(), Nil)
    RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)._1 shouldBe
      Map(oid1 -> TransactionCollision(tx1))

    RequirementsLocker.unlock(tx1, List(req), objects, Map())
    RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates) shouldBe (Map(), Nil)
  }

  test("a full content lock on an empty object collides with another transaction's content lock") {
    val objects = emptyKVObject()
    val req = KeyValueUpdate(kp1, None, Some(FullContentLock(Nil)), Nil)
    val updates = Map(oid1 -> DataBuffer.Empty)

    RequirementsLocker.lock(tx1, List(req), objects, Map())

    RequirementsTesting.check(tx2, HLCTimestamp.now, List(req), objects, updates)._1 shouldBe
      Map(oid1 -> TransactionCollision(tx1))
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(req), objects, updates) shouldBe (Map(), Nil)
  }

  // ---- Object-level requirements and key-level locks collide in both arrival orders ----

  private val kk1 = Key(Array[Byte](1))
  private val kk9 = Key(Array[Byte](9))

  /** A KeyValue object at rev1 holding kk1 at rev1 */
  private def kvObjectWithKey(): Map[ObjectId, ObjectState] =
    val objects = emptyKVObject()
    objects(oid1).kvState.get.content += (kk1 -> new ValueState(Value(Array[Byte]()), rev1, ts1))
    objects

  private val keyLevel = KeyValueUpdate(kp1, None, None, List(KeyRevision(kk1, rev1)))
  private val absentKey = KeyValueUpdate(kp1, None, None, List(KeyValueUpdate.DoesNotExist(kk9)))
  private val objectRevision = KeyValueUpdate(kp1, Some(rev1), None, Nil)
  private val keyObjectRevision = KeyValueUpdate(kp1, None, None, List(KeyValueUpdate.KeyObjectRevision(kk9, rev1)))
  private val contentLock = KeyValueUpdate(kp1, None, Some(FullContentLock(List(KeyRevision(kk1, rev1)))), Nil)
  private val refcount = RefcountUpdate(kp1, ref1, ref2)
  private val versionBump = VersionBump(kp1, rev1)
  private val revisionLock = ExclusiveRevisionLock(kp1, rev1)
  private val shared = SharedRevisionLock(kp1, rev1)

  /** tx1 locks `first`, then tx2 is checked with `second`. Returns tx2's errors */
  private def lockThenCheck(first: TransactionRequirement, second: TransactionRequirement) =
    val objects = kvObjectWithKey()
    val updates = Map(oid1 -> DataBuffer.Empty)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(first), objects, updates, nanoTime = () => 0L) shouldBe
      (Map(), Nil)
    RequirementsLocker.lock(tx1, List(first), objects, Map())
    RequirementsTesting.check(tx2, HLCTimestamp.now, List(second), objects, updates, nanoTime = () => 0L)._1

  private val conflicting: List[(String, TransactionRequirement, TransactionRequirement)] = List(
    ("a required object revision", objectRevision, keyLevel),
    ("a required object revision", objectRevision, absentKey),
    ("a key's object revision requirement", keyObjectRevision, keyLevel),
    ("a full content lock", contentLock, keyLevel),
    ("a full content lock", contentLock, absentKey),
    ("a refcount update", refcount, keyLevel),
    ("a version bump", versionBump, keyLevel),
    ("a revision lock", revisionLock, absentKey),
    ("a SharedRevisionLock", shared, keyLevel),
    ("a SharedRevisionLock", shared, absentKey))

  for ((name, objectLevel, keyReq), i) <- conflicting.zipWithIndex do
    test(s"$name and a held key lock collide in both arrival orders ($i)") {
      lockThenCheck(objectLevel, keyReq) shouldBe Map(oid1 -> TransactionCollision(tx1))
      lockThenCheck(keyReq, objectLevel) shouldBe Map(oid1 -> TransactionCollision(tx1))
    }

  test("key-level requirements on different keys do not collide") {
    lockThenCheck(keyLevel, absentKey) shouldBe Map()
    lockThenCheck(absentKey, keyLevel) shouldBe Map()
  }

  test("a stale object state fails every check, also when applying") {
    val objects = kvObjectWithKey()
    objects(oid1).reloadRequired = true
    for applying <- List(false, true) do
      RequirementsTesting.check(tx1, HLCTimestamp.now, List(keyLevel), objects, Map(oid1 -> DataBuffer.Empty),
        applying = applying)._1 shouldBe Map(oid1 -> StaleObjectState())
      RequirementsTesting.check(tx1, HLCTimestamp.now, List(shared), objects, Map(), applying = applying)._1 shouldBe
        Map(oid1 -> StaleObjectState())
  }

  // ---- A KeyValue update's operations lock what they write ----

  private def kvData(ops: List[KeyValueOperation]): DataBuffer = KeyValueOperation.encode(ops, Replication(3, 2))(0)

  /** A KeyValueUpdate of oid1 with no requirements beyond `reqs`, and its object data */
  private case class KVTx(txid: TransactionId, reqs: List[KeyValueUpdate.KeyRequirement], ops: List[KeyValueOperation],
                          requiredRevision: Option[ObjectRevision] = None):
    val requirements: List[TransactionRequirement] = List(KeyValueUpdate(kp1, requiredRevision, None, reqs,
      deletesKeys = ops.exists(_.isInstanceOf[Delete])))
    val updates: Map[ObjectId, DataBuffer] = Map(oid1 -> kvData(ops))
    def writes: Map[ObjectId, KVWrites] = KVWrites.from(requirements, updates)
    def check(objects: Map[ObjectId, ObjectState], applying: Boolean = false): Map[ObjectId, RequirementError] =
      RequirementsTesting.check(txid, HLCTimestamp.now, requirements, objects, updates, applying = applying,
        nanoTime = () => 0L)._1
    def lock(objects: Map[ObjectId, ObjectState]): Unit = RequirementsLocker.lock(txid, requirements, objects, writes)
    def unlock(objects: Map[ObjectId, ObjectState]): Unit =
      RequirementsLocker.unlock(txid, requirements, objects, writes)

  /** `first` passes and locks, then `second` is checked. Returns second's errors */
  private def lockThenCheckKV(objects: Map[ObjectId, ObjectState], first: KVTx, second: KVTx) =
    first.check(objects) shouldBe Map()
    first.lock(objects)
    second.check(objects)

  private def insert(key: Key) = Insert(key, Array[Byte](7))

  // Key-level inserts (no required revision), each checking its key as an Insert must (refuseBlindWrites)
  private val insertPresent = (t: TransactionId) => KVTx(t, List(KeyValueUpdate.Exists(kk1)), List(insert(kk1)))
  private val insertAbsent = (t: TransactionId) => KVTx(t, List(KeyValueUpdate.DoesNotExist(kk9)), List(insert(kk9)))

  test("two MayExist requirements on an absent key collide") {
    val may = (t: TransactionId) => KVTx(t, List(KeyValueUpdate.MayExist(kk9)), Nil)
    lockThenCheckKV(emptyKVObject(), may(tx1), may(tx2)) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  test("two key-level inserts of one key collide, absent or present") {
    lockThenCheckKV(emptyKVObject(), insertAbsent(tx1), insertAbsent(tx2)) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
    lockThenCheckKV(kvObjectWithKey(), insertPresent(tx1), insertPresent(tx2)) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("key-level inserts of different keys do not collide") {
    lockThenCheckKV(kvObjectWithKey(), insertPresent(tx1), insertAbsent(tx2)) shouldBe Map()
    lockThenCheckKV(kvObjectWithKey(), insertAbsent(tx1), insertPresent(tx2)) shouldBe Map()
  }

  test("a key-level insert and key requirements on its key collide in both arrival orders") {
    val pairs = List(
      (() => kvObjectWithKey(), KVTx(_, List(KeyRevision(kk1, rev1)), Nil), insertPresent),
      (() => kvObjectWithKey(), KVTx(_, List(KeyValueUpdate.Exists(kk1)), Nil), insertPresent),
      (() => emptyKVObject(), KVTx(_, List(KeyValueUpdate.DoesNotExist(kk9)), Nil), insertAbsent))
    for (mk, req, write) <- pairs do
      lockThenCheckKV(mk(), req(tx1), write(tx2)) shouldBe Map(oid1 -> TransactionCollision(tx1))
      lockThenCheckKV(mk(), write(tx1), req(tx2)) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  test("a vote's planned locks collide exactly as the locks it takes (Tx.lockOrderBlocked)") {
    val kinds: List[TransactionId => KVTx] = List(
      insertPresent, insertAbsent,
      KVTx(_, List(KeyRevision(kk1, rev1)), Nil),
      KVTx(_, List(KeyRevision(kk9, rev1)), Nil),
      KVTx(_, List(KeyValueUpdate.Exists(kk1)), Nil),
      KVTx(_, List(KeyValueUpdate.MayExist(kk1)), Nil),
      KVTx(_, List(KeyValueUpdate.MayExist(kk9)), Nil),
      KVTx(_, List(KeyValueUpdate.DoesNotExist(kk9)), Nil),
      KVTx(_, List(KeyValueUpdate.WithinRange(kk9, ByteArrayKeyOrdering)), Nil),
      KVTx(_, List(KeyValueUpdate.KeyObjectRevision(kk9, rev1)), Nil),
      KVTx(_, List(KeyRevision(kk1, rev1)), List(Delete(kk1))),
      KVTx(_, Nil, Nil, requiredRevision = Some(rev1)))
    val collided = for holderKind <- kinds; waiterKind <- kinds yield
      val (holder, waiter) = (holderKind(tx1), waiterKind(tx2))
      val objects = kvObjectWithKey()
      val planned = RequirementsLocker.plannedLocks(holder.requirements, objects, holder.writes).map(_._2)
      val view = RequirementsChecker.PlannedLocks(tx1, objects(oid1), planned)
      val fromPlan = RequirementsChecker.lockHoldersIn(tx2, waiter.requirements, waiter.writes,
        o => if o == oid1 then Some(view) else None)
      holder.lock(objects)
      withClue(s"holder $holder, waiter $waiter: ") {
        fromPlan shouldBe RequirementsChecker.lockHolders(tx2, waiter.requirements, objects, waiter.writes, Set(oid1))
      }
      fromPlan.nonEmpty
    collided.toSet shouldBe Set(true, false)
  }

  test("a key Delete without deletesKeys is rejected") {
    val (objErrors, _) = RequirementsTesting.check(tx1, HLCTimestamp.now,
      List(KeyValueUpdate(kp1, None, None, Nil, deletesKeys = false)), kvObjectWithKey(),
      Map(oid1 -> kvData(List(Delete(kk1)))))
    objErrors(oid1) shouldBe UnflaggedDelete()
  }

  test("a pinned update whose operations the store does not hold fails MissingObjectUpdate, not FalsePin") {
    val (objErrors, _) = RequirementsTesting.check(tx1, HLCTimestamp.now,
      List(KeyValueUpdate(kp1, None, None, List(KeyRevision(kk1, rev1)), pinned = true)), kvObjectWithKey(), Map())
    objErrors(oid1) shouldBe MissingObjectUpdate()
  }

  test("a pinned update that writes none of its checked keys fails FalsePin") {
    val (objErrors, _) = RequirementsTesting.check(tx1, HLCTimestamp.now,
      List(KeyValueUpdate(kp1, None, None, List(KeyRevision(kk1, rev1)), pinned = true)), kvObjectWithKey(),
      Map(oid1 -> kvData(Nil)))
    objErrors(oid1) shouldBe FalsePin()
  }

  test("a flagged key Delete passes") {
    val (objErrors, _) = RequirementsTesting.check(tx1, HLCTimestamp.now,
      List(KeyValueUpdate(kp1, None, None, List(KeyRevision(kk1, rev1)), deletesKeys = true)), kvObjectWithKey(),
      Map(oid1 -> kvData(List(Delete(kk1)))))
    objErrors shouldBe empty
  }

  test("a key Delete collides with a lock on its key") {
    val delete = KVTx(tx2, List(KeyRevision(kk1, rev1)), List(Delete(kk1)))
    lockThenCheckKV(kvObjectWithKey(), KVTx(tx1, List(KeyValueUpdate.Exists(kk1)), Nil), delete) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("an object-level operation locks the whole object") {
    val relink = (t: TransactionId) => KVTx(t, Nil, List(SetRight(Array[Byte](1))), requiredRevision = Some(rev1))
    val withinRange = (t: TransactionId) => KVTx(t, List(KeyValueUpdate.WithinRange(kk9, ByteArrayKeyOrdering)), Nil)
    for other <- List(withinRange, insertAbsent, insertPresent) do
      lockThenCheckKV(kvObjectWithKey(), relink(tx1), other(tx2)) shouldBe Map(oid1 -> TransactionCollision(tx1))
      lockThenCheckKV(kvObjectWithKey(), other(tx1), relink(tx2)) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  // repair-process 1.2 (Q8): a blind Delete leaves no trace for a repair snapshot, and a blind object-level change does
  // not move the revision a repair proof locks. The store refuses them, as TransactionBuilder does
  test("a key Delete with no KeyRevision on its key and no content lock is refused") {
    KVTx(tx1, Nil, List(Delete(kk1))).check(kvObjectWithKey()) shouldBe Map(oid1 -> BlindWrite())
    // A KeyRevision on another key does not cover it
    KVTx(tx1, List(KeyRevision(kk9, rev1)), List(Delete(kk1))).check(kvObjectWithKey()) shouldBe
      Map(oid1 -> BlindWrite())
    // Nor does the object's required revision: an Insert of the key moves no revision, so a Delete applied after one
    // would pass its re-check and remove the key unreported (transaction-requirements 9.3)
    KVTx(tx1, Nil, List(Delete(kk1)), requiredRevision = Some(rev1)).check(kvObjectWithKey()) shouldBe
      Map(oid1 -> BlindWrite())
    KVTx(tx1, Nil, List(Delete(kk1)), requiredRevision = Some(rev1)).check(kvObjectWithKey(), applying = true) shouldBe
      Map(oid1 -> BlindWrite())
    // Refused at the apply re-check too
    KVTx(tx1, Nil, List(Delete(kk1))).check(kvObjectWithKey(), applying = true) shouldBe Map(oid1 -> BlindWrite())
  }

  test("an Insert with no requirement that checks its key, and no required revision or content lock, is refused") {
    KVTx(tx1, Nil, List(insert(kk9))).check(kvObjectWithKey()) shouldBe Map(oid1 -> BlindWrite())
    // MayExist, WithinRange and KeyObjectRevision check nothing of the key's own state, nor does another key's check
    for req <- List(KeyValueUpdate.MayExist(kk9), KeyValueUpdate.WithinRange(kk9, ByteArrayKeyOrdering),
                    KeyValueUpdate.KeyObjectRevision(kk9, rev1), KeyRevision(kk1, rev1)) do
      KVTx(tx1, List(req), List(insert(kk9))).check(kvObjectWithKey()) shouldBe Map(oid1 -> BlindWrite())
    // Refused at the apply re-check too
    KVTx(tx1, Nil, List(insert(kk9))).check(kvObjectWithKey(), applying = true) shouldBe Map(oid1 -> BlindWrite())
  }

  test("an Insert passes with a check on its key, a required revision or a content lock") {
    for req <- List(KeyValueUpdate.DoesNotExist(kk9)) do
      KVTx(tx1, List(req), List(insert(kk9))).check(kvObjectWithKey()) shouldBe Map()
    for req <- List(KeyRevision(kk1, rev1), KeyValueUpdate.Exists(kk1)) do
      KVTx(tx1, List(req), List(insert(kk1))).check(kvObjectWithKey()) shouldBe Map()
    KVTx(tx1, Nil, List(insert(kk9)), requiredRevision = Some(rev1)).check(kvObjectWithKey()) shouldBe Map()
    val locked = KeyValueUpdate(kp1, None, Some(KeyValueUpdate.FullContentLock(List(KeyRevision(kk1, rev1)))), Nil)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(locked), kvObjectWithKey(),
      Map(oid1 -> kvData(List(insert(kk9)))), nanoTime = () => 0L)._1 shouldBe Map()
  }

  test("an object-level operation with no required revision is refused, even under a content lock") {
    KVTx(tx1, Nil, List(SetRight(Array[Byte](1)))).check(kvObjectWithKey()) shouldBe Map(oid1 -> BlindWrite())
    KVTx(tx1, Nil, List(SetMax(kk9))).check(kvObjectWithKey()) shouldBe Map(oid1 -> BlindWrite())
    // A content lock does not move the revision a repair proof locks
    val locked = KeyValueUpdate(kp1, None, Some(KeyValueUpdate.FullContentLock(List(KeyRevision(kk1, rev1)))), Nil)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(locked), kvObjectWithKey(),
      Map(oid1 -> kvData(List(SetMax(kk9)))), nanoTime = () => 0L)._1 shouldBe Map(oid1 -> BlindWrite())
  }

  test("object-level operations pass with a required revision, deletes with their key's KeyRevision or a content " +
       "lock, and both in an allocation") {
    val ops = List(Delete(kk1), SetMax(kk9), SetRight(Array[Byte](1)))
    KVTx(tx1, List(KeyRevision(kk1, rev1)), ops, requiredRevision = Some(rev1)).check(kvObjectWithKey()) shouldBe Map()

    val locked = KeyValueUpdate(kp1, None, Some(KeyValueUpdate.FullContentLock(List(KeyRevision(kk1, rev1)))), Nil,
      deletesKeys = true)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(locked), kvObjectWithKey(),
      Map(oid1 -> kvData(List(Delete(kk1)))), nanoTime = () => 0L)._1 shouldBe Map()

    // The initial content of an object the transaction allocates
    val initial = KeyValueUpdate(kp1, None, None, Nil, deletesKeys = true)
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(initial), kvObjectWithKey(), Map(oid1 -> kvData(ops)),
      nanoTime = () => 0L, allocating = Set(oid1))._1 shouldBe Map()
    RequirementsTesting.check(tx1, HLCTimestamp.now, List(initial), kvObjectWithKey(), Map(oid1 -> kvData(ops)),
      nanoTime = () => 0L)._1 shouldBe Map(oid1 -> BlindWrite())
  }

  test("applying a committed transaction ignores other transactions' write locks") {
    val objects = kvObjectWithKey()
    insertPresent(tx1).lock(objects)
    insertAbsent(tx1).lock(objects)
    insertPresent(tx2).check(objects, applying = true) shouldBe Map()
    insertAbsent(tx2).check(objects, applying = true) shouldBe Map()
  }

  test("unlock releases write locks after the commit inserted or deleted the key") {
    val objects = kvObjectWithKey()
    val tx = KVTx(tx1, List(KeyValueUpdate.DoesNotExist(kk9), KeyRevision(kk1, rev1)), List(Delete(kk1), insert(kk9)))
    tx.check(objects) shouldBe Map()
    tx.lock(objects)
    objects(oid1).lockedWriteTransactions shouldBe Set(tx1)

    val kvs = objects(oid1).kvState.get
    // As the apply does: the deleted key's entry goes with its lock (KVObjectState.keyLocks)
    kvs.removeKey(kk1)
    kvs.content += kk9 -> new ValueState(Value(Array[Byte](7)), ObjectRevision(tx1), ts1)
    tx.unlock(objects)
    objects(oid1).lockedWriteTransactions shouldBe Set()
  }

  test("unlock leaves another transaction's lock on a written key") {
    val objects = emptyKVObject()
    insertAbsent(tx1).lock(objects)
    insertAbsent(tx2).unlock(objects)
    objects(oid1).lockedWriteTransactions shouldBe Set(tx1)
  }

  // ---- A carried key revision needs a revision-moving update and a proof on another object ----

  private val kp2 = KeyValueObjectPointer(oid2, PoolId(new UUID(0,0)), Array[Byte]())

  /** oid1 empty at rev1 (the destination) and oid2 at rev2 holding kk1 at rev1 (the source) */
  private def carryObjects(): Map[ObjectId, ObjectState] =
    val src = new ObjectState(oid2, Metadata(rev2, ref1, ts1), ObjectType.KeyValue, DataBuffer(new Array[Byte](0)))
    src.kvState = Some(new KVObjectState)
    src.kvState.get.content += (kk1 -> new ValueState(Value(Array[Byte]()), rev1, ts1))
    emptyKVObject() + (oid2 -> src)

  /** The destination moves to a new revision and carries kk1's rev1; `source` is the source's update, if any */
  private val carryDest = KeyValueUpdate(kp1, Some(rev1), None, Nil)
  private val carryData = kvData(List(Insert(kk1, Array[Byte](7), Some(rev1))))

  private def checkCarry(source: Option[KeyValueUpdate], applying: Boolean) =
    val updates = Map(oid1 -> carryData) ++ source.map(_ => oid2 -> DataBuffer.Empty)
    RequirementsTesting.check(tx1, HLCTimestamp.now, carryDest :: source.toList, carryObjects(), updates,
      applying = applying)._1

  test("a carried Insert without a proof votes CarriedRevisionRefused") {
    for applying <- List(false, true) do
      checkCarry(None, applying) shouldBe Map(oid1 -> CarriedRevisionRefused())
      // The source's object revision does not prove the key's revision
      checkCarry(Some(KeyValueUpdate(kp2, Some(rev2), None, Nil)), applying) shouldBe
        Map(oid1 -> CarriedRevisionRefused())
  }

  test("a carried Insert proven on another object passes") {
    val source = KeyValueUpdate(kp2, None, Some(FullContentLock(List(KeyRevision(kk1, rev1)))), Nil)
    for applying <- List(false, true) do
      checkCarry(Some(source), applying) shouldBe Map()
  }

  test("a carried Insert is proven by a source this store does not host, through the description's proofs") {
    // The store checks only its own objects (Tx.requirements); the source, in another pool, is only in the description
    val source = KeyValueUpdate(kp2, None, Some(FullContentLock(List(KeyRevision(kk1, rev1)))), Nil)
    val description = CarriedRevisions.Proofs.of(List(carryDest, source))
    val objects = emptyKVObject()
    for applying <- List(false, true) do
      RequirementsTesting.check(tx1, HLCTimestamp.now, List(carryDest), objects, Map(oid1 -> carryData),
        applying = applying)._1 shouldBe Map(oid1 -> CarriedRevisionRefused())
      RequirementsChecker.check(tx1, HLCTimestamp.now, List(carryDest), objects, Map(oid1 -> carryData),
        applying = applying, carryProofs = description)._1 shouldBe Map()
    val result = RequirementsApplyer.apply(tx1, HLCTimestamp.now, List(carryDest), objects, Map(oid1 -> carryData),
      carryProofs = description)
    result.uncommittable shouldBe empty
    objects(oid1).kvState.get.content.keySet shouldBe Set(kk1)
  }

  test("an update that carries no revision never asks for the proofs") {
    val unasked = new CarriedRevisions.Proofs:
      def carryProofs = throw new AssertionError("proofs asked for")
    val plain = KeyValueUpdate(kp1, Some(rev1), None, Nil)
    for applying <- List(false, true) do
      RequirementsChecker.check(tx1, HLCTimestamp.now, List(plain), emptyKVObject(),
        Map(oid1 -> kvData(List(Insert(kk1, Array[Byte](7))))), applying = applying,
        carryProofs = unasked)._1 shouldBe Map()
  }

  test("KVWrites notes whether an update carries a revision") {
    KVWrites.of(List(Insert(kk1, Array[Byte](7)))).carries shouldBe false
    KVWrites.of(List(Insert(kk1, Array[Byte](7)), Insert(kk1, Array[Byte](7), Some(rev1)))).carries shouldBe true
  }

  test("every requirement on an allocated object the store already holds fails with ObjectExists (Req F11)") {
    val (o1, o2) = mkobjs()
    // Refcount and revision as a never-revised allocation leaves them: the requirements alone would pass
    o1.metadata = Metadata(ObjectRevision.Allocating, ObjectRefcount.Allocating, ts1)
    val reqs = List(
      RefcountUpdate(p1, ObjectRefcount.Allocating, ObjectRefcount.Default),
      DataUpdate(p1, ObjectRevision.Allocating, DataUpdateOperation.Overwrite),
      DataUpdate(p2, rev2, DataUpdateOperation.Overwrite))
    val objects = HashMap(oid1 -> o1, oid2 -> o2)
    val updates = HashMap(oid1 -> DataBuffer(Array[Byte](1)), oid2 -> DataBuffer(Array[Byte](2)))
    RequirementsTesting.check(tx1, HLCTimestamp.now, reqs, objects, updates)._1 shouldBe empty
    RequirementsTesting.check(tx1, HLCTimestamp.now, reqs, objects, updates, allocatedOver = Set(oid1))._1 shouldBe
      Map(oid1 -> ObjectExists())

    val result = RequirementsTesting.apply(tx1, HLCTimestamp.now, reqs, objects, updates, allocatedOver = Set(oid1))
    result.uncommittable shouldBe Set(oid1)
    o1.metadata.revision shouldBe ObjectRevision.Allocating
    o2.metadata.revision shouldBe ObjectRevision(tx1)
  }

  test("an allocated object the store holds at the transaction's own revision counts as already applied") {
    val (o1, _) = mkobjs()
    o1.metadata = Metadata(ObjectRevision(tx1), ObjectRefcount.Default, ts1)
    val reqs = List(RefcountUpdate(kp1, ObjectRefcount.Allocating, ObjectRefcount.Allocating))
    RequirementsApplyer.appliedBy(tx1, ts1, reqs, HashMap(oid1 -> o1)) shouldBe empty
    RequirementsApplyer.appliedBy(tx1, ts1, reqs, HashMap(oid1 -> o1), allocatedOver = Set(oid1)) shouldBe Set(oid1)
    o1.metadata = Metadata(rev1, ObjectRefcount.Default, ts1)
    RequirementsApplyer.appliedBy(tx1, ts1, reqs, HashMap(oid1 -> o1), allocatedOver = Set(oid1)) shouldBe empty
  }

  // ---- SharedKeyGuard: the guard's checks and lock class G ----

  private val ga = Key(Array[Byte](0x20))
  private val gb = Key(Array[Byte](0x30))
  private val gc = Key(Array[Byte](0x40))
  private val gOut = Key(Array[Byte](0x60))
  private val presentA = SharedKeyGuard.Item.Present(ga, rev1)
  private val absentB = SharedKeyGuard.Item.Absent(gb)

  /** A KeyValue object at rev1 bounded by [0x10, 0x50], holding `ga` and `gc` at rev1, `gb` absent */
  private def guardObject(): Map[ObjectId, ObjectState] =
    val objects = emptyKVObject()
    val kvs = objects(oid1).kvState.get
    kvs.content += ga -> new ValueState(Value(Array[Byte]()), rev1, ts1)
    kvs.content += gc -> new ValueState(Value(Array[Byte]()), rev1, ts1)
    kvs.min = Some(Key(Array[Byte](0x10)))
    kvs.max = Some(Key(Array[Byte](0x50)))
    objects

  private def guard(items: SharedKeyGuard.Item*): SharedKeyGuard =
    SharedKeyGuard(kp1, Some(ByteArrayKeyOrdering), items.toList)

  /** One transaction's requirements and object data on oid1 */
  private case class Reqs(reqs: List[TransactionRequirement], ops: Option[List[KeyValueOperation]] = None):
    val updates: Map[ObjectId, DataBuffer] = ops.map(o => Map(oid1 -> kvData(o))).getOrElse(Map())
    def writes: Map[ObjectId, KVWrites] = KVWrites.from(reqs, updates)
    def check(txid: TransactionId, objects: Map[ObjectId, ObjectState], applying: Boolean = false,
              txTimestamp: HLCTimestamp = HLCTimestamp.now, time: Long = 0L) =
      RequirementsTesting.check(txid, txTimestamp, reqs, objects, updates, applying = applying,
        nanoTime = () => time)
    def lock(txid: TransactionId, objects: Map[ObjectId, ObjectState]): Unit =
      check(txid, objects) shouldBe (Map(), Nil)
      RequirementsLocker.lock(txid, reqs, objects, writes)

  private def guarding(items: SharedKeyGuard.Item*) = Reqs(List(guard(items*)))
  /** A key-level KeyValue update: `reqs`, and `ops` as its operations */
  private def kvUpdate(reqs: List[KeyValueUpdate.KeyRequirement], ops: List[KeyValueOperation] = Nil,
                       requiredRevision: Option[ObjectRevision] = None) =
    Reqs(List(KeyValueUpdate(kp1, requiredRevision, None, reqs, deletesKeys = ops.exists(_.isInstanceOf[Delete]))),
      Some(ops))
  private val writeA = kvUpdate(List(KeyRevision(ga, rev1)), List(insert(ga)))
  private val insertB = kvUpdate(List(KeyValueUpdate.DoesNotExist(gb)), List(insert(gb)))
  private val writeC = kvUpdate(List(KeyRevision(gc, rev1)), List(insert(gc)))
  private val wholeObject = kvUpdate(Nil, requiredRevision = Some(rev1))

  /** tx1 locks `held`, then tx2 is checked with `request`. Returns tx2's object errors */
  private def heldThenRequest(held: Reqs, request: Reqs,
                              objects: Map[ObjectId, ObjectState] = guardObject()): Map[ObjectId, RequirementError] =
    held.lock(tx1, objects)
    val (oerrs, errs) = request.check(tx2, objects)
    errs shouldBe Nil
    oerrs

  test("SharedKeyGuard passes on a present key at its revision and an absent key") {
    guarding(presentA, absentB).check(tx2, guardObject()) shouldBe (Map(), Nil)
  }

  test("SharedKeyGuard fails on a present item at the wrong revision with RevisionMismatch") {
    guarding(SharedKeyGuard.Item.Present(ga, rev2)).check(tx2, guardObject())._1 shouldBe
      Map(oid1 -> RevisionMismatch())
  }

  test("SharedKeyGuard fails on an absent item whose key is present, or a present item whose key is absent") {
    guarding(SharedKeyGuard.Item.Absent(ga)).check(tx2, guardObject())._1 shouldBe Map(oid1 -> KeyExistenceError())
    guarding(SharedKeyGuard.Item.Present(gb, rev1)).check(tx2, guardObject())._1 shouldBe
      Map(oid1 -> KeyExistenceError())
  }

  test("SharedKeyGuard fails on a key timestamp later than the transaction's with KeyTimestampError") {
    val objects = guardObject()
    objects(oid1).kvState.get.content += ga -> new ValueState(Value(Array[Byte]()), rev1, HLCTimestamp(100))
    guarding(presentA).check(tx2, objects, txTimestamp = HLCTimestamp(50))._1 shouldBe
      Map(oid1 -> KeyTimestampError())
  }

  test("SharedKeyGuard fails on a key outside [min, max] under within, and passes it with within = None") {
    guarding(SharedKeyGuard.Item.Absent(gOut)).check(tx2, guardObject())._1 shouldBe Map(oid1 -> WithinRangeError())
    Reqs(List(SharedKeyGuard(kp1, None, List(SharedKeyGuard.Item.Absent(gOut))))).check(tx2, guardObject()) shouldBe
      (Map(), Nil)
  }

  test("SharedKeyGuard on an object that is not a KeyValue object fails with ObjectTypeError") {
    val objects = sharedLockFixture()
    guarding(presentA).check(tx2, objects)._1 shouldBe Map(oid1 -> ObjectTypeError())
  }

  test("two guards on the same key both pass, present and absent") {
    heldThenRequest(guarding(presentA, absentB), guarding(presentA, absentB)) shouldBe Map()
  }

  // Both directions: a guard checked against a held S (getGuardState, which tests no shared lock), and a
  // SharedRevisionLock checked against held G (getSharedState's checkPartLocks, which G holders are kept out of)
  test("a guard and a SharedRevisionLock pass beside each other, whichever is held") {
    heldThenRequest(Reqs(List(SharedRevisionLock(kp1, rev1))), guarding(presentA, absentB)) shouldBe Map()
    heldThenRequest(guarding(presentA, absentB), Reqs(List(SharedRevisionLock(kp1, rev1)))) shouldBe Map()
  }

  test("a guard passes beside a held WithinRange-only update") {
    val within = kvUpdate(List(KeyValueUpdate.WithinRange(gb, ByteArrayKeyOrdering)))
    heldThenRequest(within, guarding(presentA, absentB)) shouldBe Map()
  }

  test("a guard on a passes while other keys are K- or N-locked") {
    heldThenRequest(kvUpdate(List(KeyRevision(gc, rev1))), guarding(presentA)) shouldBe Map()
    heldThenRequest(kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))), guarding(presentA)) shouldBe Map()
  }

  test("a guard collides with a held K or N lock on its key") {
    heldThenRequest(kvUpdate(List(KeyRevision(ga, rev1))), guarding(presentA)) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
    heldThenRequest(kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))), guarding(absentB)) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("a guard collides with a held exclusive (X) or content (C) lock") {
    heldThenRequest(Reqs(List(ExclusiveRevisionLock(kp1, rev1))), guarding(absentB)) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
    val content = Reqs(List(KeyValueUpdate(kp1, None,
      Some(FullContentLock(List(KeyRevision(ga, rev1), KeyRevision(gc, rev1)))), Nil)), Some(Nil))
    heldThenRequest(content, guarding(absentB)) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  test("a guard collides with an open exclusive preference window, naming its own transaction") {
    val objects = guardObject()
    objects(oid1).exclusiveWaitUntil = now + window
    guarding(absentB).check(tx2, objects, time = now)._1 shouldBe Map(oid1 -> TransactionCollision(tx2))
    guarding(absentB).check(tx2, objects, time = now + window) shouldBe (Map(), Nil)
  }

  test("a key-level write of a key collides with a held guard on it, and opens no object window") {
    val objects = guardObject()
    heldThenRequest(guarding(presentA), writeA, objects) shouldBe Map(oid1 -> TransactionCollision(tx1))
    objects(oid1).exclusiveWaitUntil shouldBe 0L
    heldThenRequest(guarding(absentB), insertB) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  test("a key-level requirement on a guarded key collides with the guard") {
    heldThenRequest(guarding(presentA), kvUpdate(List(KeyValueUpdate.Exists(ga)))) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
    heldThenRequest(guarding(absentB), kvUpdate(List(KeyValueUpdate.MayExist(gb)))) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("a key-level write of another key passes beside a guard") {
    heldThenRequest(guarding(presentA, absentB), writeC) shouldBe Map()
  }

  test("a whole-object request collides with a held guard on any key") {
    heldThenRequest(guarding(absentB), wholeObject) shouldBe Map(oid1 -> TransactionCollision(tx1))
    heldThenRequest(guarding(presentA), Reqs(List(VersionBump(kp1, rev1)))) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("a requirement's own failure is reported before its collision with a guard") {
    heldThenRequest(guarding(presentA), kvUpdate(List(KeyRevision(ga, rev2)), List(insert(ga)))) shouldBe
      Map(oid1 -> RevisionMismatch())
  }

  test("applying a committed transaction ignores held guards") {
    val objects = guardObject()
    guarding(presentA, absentB).lock(tx1, objects)
    for request <- List(writeA, insertB, wholeObject) do
      withClue(request.toString) {
        request.check(tx2, objects, applying = true) shouldBe (Map(), Nil)
      }
  }

  test("lockHolders reports a guard holder to a writer of its key and to a whole-object request only") {
    val objects = guardObject()
    guarding(presentA, absentB).lock(tx1, objects)
    def holders(r: Reqs) = RequirementsChecker.lockHolders(tx2, r.reqs, objects, r.writes, Set(oid1))
    holders(writeA) shouldBe Set(tx1)
    holders(insertB) shouldBe Set(tx1)
    holders(wholeObject) shouldBe Set(tx1)
    holders(Reqs(List(VersionBump(kp1, rev1)))) shouldBe Set(tx1)
    holders(writeC) shouldBe Set()
    holders(guarding(presentA)) shouldBe Set()
    holders(Reqs(List(SharedRevisionLock(kp1, rev1)))) shouldBe Set()
  }

  test("lockHolders reports K, N, X and C holders to a guard, and no S or R holder") {
    def holders(held: Reqs, waiter: Reqs) =
      val objects = guardObject()
      held.lock(tx1, objects)
      RequirementsChecker.lockHolders(tx2, waiter.reqs, objects, waiter.writes, Set(oid1))
    holders(kvUpdate(List(KeyRevision(ga, rev1))), guarding(presentA)) shouldBe Set(tx1)
    holders(kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))), guarding(absentB)) shouldBe Set(tx1)
    holders(kvUpdate(List(KeyRevision(gc, rev1))), guarding(presentA, absentB)) shouldBe Set()
    holders(Reqs(List(ExclusiveRevisionLock(kp1, rev1))), guarding(absentB)) shouldBe Set(tx1)
    holders(Reqs(List(SharedRevisionLock(kp1, rev1))), guarding(absentB)) shouldBe Set()
    holders(kvUpdate(List(KeyValueUpdate.WithinRange(gb, ByteArrayKeyOrdering))), guarding(absentB)) shouldBe Set()
  }

  test("a guard's planned locks collide exactly as the locks it takes") {
    val kinds: List[Reqs] = List(
      guarding(presentA), guarding(absentB), guarding(presentA, absentB),
      writeA, insertB, writeC, wholeObject,
      kvUpdate(List(KeyRevision(ga, rev1))),
      kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))),
      kvUpdate(List(KeyValueUpdate.WithinRange(gb, ByteArrayKeyOrdering))),
      Reqs(List(SharedRevisionLock(kp1, rev1))),
      Reqs(List(ExclusiveRevisionLock(kp1, rev1))))
    val guards = kinds.take(3)
    val pairs = (for g <- guards; k <- kinds yield List(g -> k, k -> g)).flatten.distinct
    val collided = for (holder, waiter) <- pairs yield
      val objects = guardObject()
      val planned = RequirementsLocker.plannedLocks(holder.reqs, objects, holder.writes).map(_._2)
      val view = RequirementsChecker.PlannedLocks(tx1, objects(oid1), planned)
      val fromPlan = RequirementsChecker.lockHoldersIn(tx2, waiter.reqs, waiter.writes,
        o => if o == oid1 then Some(view) else None)
      holder.lock(tx1, objects)
      withClue(s"holder $holder, waiter $waiter: ") {
        fromPlan shouldBe RequirementsChecker.lockHolders(tx2, waiter.reqs, objects, waiter.writes, Set(oid1))
      }
      fromPlan.nonEmpty
    collided.toSet shouldBe Set(true, false)
  }
  // ---- Preference windows: by key for key-level writers, by object for whole-object requests ----

  /** tx1 locks `held`, then tx2 is checked with `request` at `now`. Returns tx2's object errors */
  private def heldThenRequestAtNow(held: Reqs, request: Reqs,
                                   objects: Map[ObjectId, ObjectState]): Map[ObjectId, RequirementError] =
    held.lock(tx1, objects)
    val (oerrs, errs) = request.check(tx2, objects, time = now)
    errs shouldBe Nil
    oerrs

  private def keyWindows(objects: Map[ObjectId, ObjectState]) = objects(oid1).kvState.get.keyGuardWaitUntil

  test("a writer of a key blocked only by guards opens that key's window") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(presentA), writeA, objects) shouldBe Map(oid1 -> TransactionCollision(tx1))
    keyWindows(objects).get(ga) shouldBe Some(now + window)
    objects(oid1).exclusiveWaitUntil shouldBe 0L
  }

  test("a guard on a key collides with that key's open window, naming its own transaction, until it closes") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(presentA), writeA, objects)
    guarding(presentA).check(tx3, objects, time = now + window - 1)._1 shouldBe
      Map(oid1 -> TransactionCollision(tx3))
    guarding(presentA).check(tx3, objects, time = now + window) shouldBe (Map(), Nil)
    keyWindows(objects) shouldBe empty
  }

  test("a guard on another key passes during a key's window") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(presentA), writeA, objects)
    guarding(absentB).check(tx3, objects, time = now + 1) shouldBe (Map(), Nil)
    keyWindows(objects).keySet shouldBe Set(ga)
  }

  test("a writer of a key blocked by guards that also fails a revision check opens no window") {
    val objects = guardObject() ++ Map(oid2 -> mkobjs()._2)
    val request = Reqs(writeA.reqs :+ VersionBump(p2, rev1), writeA.ops)
    heldThenRequestAtNow(guarding(presentA), request, objects) shouldBe
      Map(oid1 -> TransactionCollision(tx1), oid2 -> RevisionMismatch())
    keyWindows(objects) shouldBe empty
    objects(oid1).exclusiveWaitUntil shouldBe 0L
  }

  test("a whole-object request blocked only by guards opens the object window") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(absentB), wholeObject, objects) shouldBe Map(oid1 -> TransactionCollision(tx1))
    objects(oid1).exclusiveWaitUntil shouldBe now + window
    keyWindows(objects) shouldBe empty
    for item <- List(presentA, absentB, SharedKeyGuard.Item.Present(gc, rev1)) do
      guarding(item).check(tx3, objects, time = now + 1)._1 shouldBe Map(oid1 -> TransactionCollision(tx3))
  }

  test("a whole-object request blocked by a held S and a held G opens the object window") {
    // S is found first (getState), so this exercises the Shared collision's path to the object window
    val objects = guardObject()
    Reqs(List(SharedRevisionLock(kp1, rev1))).lock(tx3, objects)
    heldThenRequestAtNow(guarding(absentB), wholeObject, objects)(oid1) shouldBe a[TransactionCollision]
    objects(oid1).exclusiveWaitUntil shouldBe now + window
    guarding(presentA).check(tx4, objects, time = now + 1)._1 shouldBe Map(oid1 -> TransactionCollision(tx4))
  }

  test("a writer of several guarded keys opens every one of their windows in a single attempt") {
    val objects = guardObject()
    guarding(presentA, absentB).lock(tx1, objects)
    val request = kvUpdate(List(KeyRevision(ga, rev1), KeyValueUpdate.DoesNotExist(gb)), List(insert(ga), insert(gb)))
    request.check(tx2, objects, time = now)._1 shouldBe Map(oid1 -> TransactionCollision(tx1))
    keyWindows(objects) shouldBe Map(ga -> (now + window), gb -> (now + window))
    objects(oid1).exclusiveWaitUntil shouldBe 0L
  }

  test("a key-level writer blocked by guards does not open the object window") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(absentB), insertB, objects) shouldBe Map(oid1 -> TransactionCollision(tx1))
    objects(oid1).exclusiveWaitUntil shouldBe 0L
    keyWindows(objects).keySet shouldBe Set(gb)
    guarding(presentA).check(tx3, objects, time = now + 1) shouldBe (Map(), Nil)
  }

  test("applying a committed transaction ignores an open key window") {
    val objects = guardObject()
    heldThenRequestAtNow(guarding(presentA), writeA, objects)
    guarding(presentA).check(tx3, objects, applying = true, time = now + 1) shouldBe (Map(), Nil)
  }

  test("any check on the object prunes every expired key window") {
    val objects = guardObject()
    val keys = (0 until 100).map(i => Key(Array[Byte](0x21, i.toByte)))
    guarding(keys.map(SharedKeyGuard.Item.Absent(_))*).lock(tx1, objects)
    for k <- keys do
      kvUpdate(List(KeyValueUpdate.DoesNotExist(k)), List(insert(k))).check(tx2, objects, time = now)._1 shouldBe
        Map(oid1 -> TransactionCollision(tx1))
    keyWindows(objects).size shouldBe 100
    Reqs(List(SharedRevisionLock(kp1, rev1))).check(tx3, objects, time = now + window - 1)
    keyWindows(objects).size shouldBe 100
    Reqs(List(SharedRevisionLock(kp1, rev1))).check(tx3, objects, time = now + window + 1)
    keyWindows(objects) shouldBe empty
  }

  test("KVObjectState.keyWindowOpen removes the key's expired entry when it tests it") {
    val kvs = new KVObjectState
    kvs.keyGuardWaitUntil = Map(ga -> (now + window), gb -> now)
    kvs.keyWindowOpen(ga, now) shouldBe true
    kvs.keyWindowOpen(gb, now) shouldBe false
    kvs.keyGuardWaitUntil.keySet shouldBe Set(ga)
    kvs.keyWindowOpen(gc, now) shouldBe false
  }

  // ---- Step 2: shared key items inside a KeyValueUpdate that also writes the object ----

  private val sharedA = KeyValueUpdate.SharedKeyRevision(ga, rev1)
  private val sharedAbsentB = KeyValueUpdate.SharedDoesNotExist(gb)
  /** Guards a at rev1 and writes c at its revision */
  private val sharedAWriteC = kvUpdate(List(sharedA, KeyRevision(gc, rev1)), List(insert(gc)))
  /** Guards a at rev1 and inserts the absent b */
  private val sharedAInsertB = kvUpdate(List(sharedA, KeyValueUpdate.DoesNotExist(gb)), List(insert(gb)))
  /** Guards the absent b and writes c */
  private val sharedBWriteC = kvUpdate(List(sharedAbsentB, KeyRevision(gc, rev1)), List(insert(gc)))

  test("a shared item beside a key write passes, and locks G on its key and K on the written key") {
    val objects = guardObject()
    sharedAWriteC.lock(tx1, objects)
    val kvs = objects(oid1).kvState.get
    kvs.keyGuards shouldBe Map(ga -> Set(tx1))
    kvs.keyLocks shouldBe Map(gc -> tx1)
    objects(oid1).lockedWriteTransactions shouldBe Set(tx1)
  }

  test("a SharedDoesNotExist item beside a key write passes, and locks G on its key") {
    val objects = guardObject()
    sharedBWriteC.lock(tx1, objects)
    objects(oid1).kvState.get.keyGuards shouldBe Map(gb -> Set(tx1))
    objects(oid1).kvState.get.absentKeyLocks shouldBe Map()
  }

  test("two updates guarding the same key and writing different keys both pass") {
    heldThenRequest(sharedAWriteC, sharedAInsertB) shouldBe Map()
  }

  test("a shared item passes beside a standalone guard on its key") {
    heldThenRequest(guarding(presentA), sharedAWriteC) shouldBe Map()
  }

  test("a shared item passes beside a WithinRange on its own key in the same update (ruling R1)") {
    val update = kvUpdate(List(sharedA, KeyValueUpdate.WithinRange(ga, ByteArrayKeyOrdering), KeyRevision(gc, rev1)),
      List(insert(gc)))
    update.check(tx2, guardObject()) shouldBe (Map(), Nil)
  }

  test("a shared item checks its key: revision, existence and timestamp") {
    kvUpdate(List(KeyValueUpdate.SharedKeyRevision(ga, rev2), KeyRevision(gc, rev1)), List(insert(gc)))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> RevisionMismatch())
    kvUpdate(List(KeyValueUpdate.SharedKeyRevision(gb, rev1), KeyRevision(gc, rev1)), List(insert(gc)))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> KeyExistenceError())
    kvUpdate(List(KeyValueUpdate.SharedDoesNotExist(ga), KeyRevision(gc, rev1)), List(insert(gc)))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> KeyExistenceError())
    val objects = guardObject()
    objects(oid1).kvState.get.content += ga -> new ValueState(Value(Array[Byte]()), rev1, HLCTimestamp(100))
    objects(oid1).kvState.get.content += gc -> new ValueState(Value(Array[Byte]()), rev1, HLCTimestamp(1))
    sharedAWriteC.check(tx2, objects, txTimestamp = HLCTimestamp(50))._1 shouldBe Map(oid1 -> KeyTimestampError())
  }

  test("a shared item has no within check of its own") {
    val update = kvUpdate(List(KeyValueUpdate.SharedDoesNotExist(gOut), KeyRevision(gc, rev1)), List(insert(gc)))
    update.check(tx2, guardObject()) shouldBe (Map(), Nil)
  }

  test("a shared item collides with a held K lock on its key") {
    heldThenRequest(kvUpdate(List(KeyRevision(ga, rev1))), sharedAWriteC) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("a SharedDoesNotExist item collides with a held N lock on its key") {
    heldThenRequest(kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))), sharedBWriteC) shouldBe
      Map(oid1 -> TransactionCollision(tx1))
  }

  test("a shared item collides with its key's open window, naming its own transaction, not with the object window") {
    val objects = guardObject()
    objects(oid1).kvState.get.keyGuardWaitUntil = Map(ga -> (now + window))
    sharedAWriteC.check(tx2, objects, time = now)._1 shouldBe Map(oid1 -> TransactionCollision(tx2))
    sharedAWriteC.check(tx2, objects, time = now + window) shouldBe (Map(), Nil)

    val other = guardObject()
    other(oid1).exclusiveWaitUntil = now + window
    sharedAWriteC.check(tx2, other, time = now) shouldBe (Map(), Nil)
  }

  // A shared item in an update that also takes the whole object (a required revision or a content lock; the builder
  // drops a guard's items under a content lock, but a direct one is valid): the item is checked as in a key-level
  // update, and the update, being a whole-object request, collides with every other guard holder on the object, with
  // object scope (the design's matrix, "whole-object request" row)
  private val sharedAObjectWrite = kvUpdate(List(sharedA), List(insert(gc)), requiredRevision = Some(rev1))
  private val sharedAContentLock = Reqs(List(KeyValueUpdate(kp1, None,
    Some(FullContentLock(List(KeyRevision(ga, rev1), KeyRevision(gc, rev1)))), List(sharedA))), Some(List(insert(gc))))

  test("a shared item in a whole-object update is checked and locks G on its key") {
    for update <- List(sharedAObjectWrite, sharedAContentLock) do
      withClue(update.toString) {
        val objects = guardObject()
        update.lock(tx1, objects)
        objects(oid1).kvState.get.keyGuards shouldBe Map(ga -> Set(tx1))
      }
    kvUpdate(List(KeyValueUpdate.SharedKeyRevision(ga, rev2)), List(insert(gc)), requiredRevision = Some(rev1))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> RevisionMismatch())
    Reqs(List(KeyValueUpdate(kp1, None, Some(FullContentLock(List(KeyRevision(ga, rev1), KeyRevision(gc, rev1)))),
      List(KeyValueUpdate.SharedDoesNotExist(ga)))), Some(List(insert(gc))))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> KeyExistenceError())
  }

  test("a whole-object update with a shared item collides with any held guard and opens the object window") {
    for (update, held) <- List(sharedAObjectWrite, sharedAContentLock).flatMap(u =>
        List(u -> guarding(presentA), u -> guarding(absentB))) do
      withClue(s"$update beside $held: ") {
        val objects = guardObject()
        heldThenRequestAtNow(held, update, objects) shouldBe Map(oid1 -> TransactionCollision(tx1))
        objects(oid1).exclusiveWaitUntil shouldBe now + window
        keyWindows(objects) shouldBe empty
      }
  }

  test("a guard collides with a held whole-object update holding a shared item on its key, through X or C") {
    // The update's shared item alone would not collide with the guard; its whole-object lock does: X for the
    // required revision, C for the content lock
    heldThenRequest(sharedAObjectWrite, guarding(presentA)) shouldBe Map(oid1 -> TransactionCollision(tx1))
    heldThenRequest(sharedAContentLock, guarding(presentA)) shouldBe Map(oid1 -> TransactionCollision(tx1))
  }

  test("a shared item on a key the update writes fails with GuardedKeyWritten") {
    kvUpdate(List(KeyValueUpdate.SharedKeyRevision(gc, rev1)), List(insert(gc))).check(tx2, guardObject())._1 shouldBe
      Map(oid1 -> GuardedKeyWritten())
    kvUpdate(List(sharedAbsentB, KeyRevision(gc, rev1)), List(insert(gc), insert(gb)))
      .check(tx2, guardObject())._1 shouldBe Map(oid1 -> GuardedKeyWritten())
  }

  test("a writer of a key collides with a step-2 holder's guard on it and opens the key window") {
    val objects = guardObject()
    sharedAWriteC.lock(tx1, objects)
    writeA.check(tx2, objects, time = now)._1 shouldBe Map(oid1 -> TransactionCollision(tx1))
    keyWindows(objects).keySet shouldBe Set(ga)
    RequirementsChecker.lockHolders(tx2, writeA.reqs, objects, writeA.writes, Set(oid1)) shouldBe Set(tx1)
  }

  test("unlock releases a shared item's guard and the update's key lock") {
    val objects = guardObject()
    sharedAWriteC.lock(tx1, objects)
    RequirementsLocker.unlock(tx1, sharedAWriteC.reqs, objects, sharedAWriteC.writes)
    objects(oid1).kvState.get.keyGuards shouldBe Map()
    objects(oid1).kvState.get.keyLocks shouldBe Map()
    objects(oid1).lockHolders shouldBe Set()
  }

  test("applying a committed step-2 update ignores held locks and an open key window") {
    val objects = guardObject()
    kvUpdate(List(KeyRevision(ga, rev1))).lock(tx1, objects)
    objects(oid1).kvState.get.keyGuardWaitUntil = Map(ga -> (now + window))
    sharedAWriteC.check(tx2, objects, applying = true, time = now) shouldBe (Map(), Nil)
  }

  test("step-2 planned locks collide exactly as the locks they take") {
    val kinds: List[Reqs] = List(
      sharedAWriteC, sharedAInsertB, sharedBWriteC,
      guarding(presentA), guarding(absentB),
      writeA, insertB, writeC, wholeObject,
      kvUpdate(List(KeyRevision(ga, rev1))),
      kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))),
      kvUpdate(List(KeyValueUpdate.WithinRange(gb, ByteArrayKeyOrdering))),
      Reqs(List(SharedRevisionLock(kp1, rev1))),
      Reqs(List(ExclusiveRevisionLock(kp1, rev1))))
    val step2 = kinds.take(3)
    val pairs = (for s <- step2; k <- kinds yield List(s -> k, k -> s)).flatten.distinct
    val collided = for (holder, waiter) <- pairs yield
      val objects = guardObject()
      val planned = RequirementsLocker.plannedLocks(holder.reqs, objects, holder.writes).map(_._2)
      val view = RequirementsChecker.PlannedLocks(tx1, objects(oid1), planned)
      val fromPlan = RequirementsChecker.lockHoldersIn(tx2, waiter.reqs, waiter.writes,
        o => if o == oid1 then Some(view) else None)
      holder.lock(tx1, objects)
      withClue(s"holder $holder, waiter $waiter: ") {
        fromPlan shouldBe RequirementsChecker.lockHolders(tx2, waiter.reqs, objects, waiter.writes, Set(oid1))
      }
      fromPlan.nonEmpty
    collided.toSet shouldBe Set(true, false)
  }

  // ---- Ruling R8: a guard item collides with holders of both K(k) and N(k), whatever the key's presence ----

  /** tx1 holds N(gb) (a DoesNotExist), then an Insert of gb applies under it: a committed transaction tx1's lock did
    * not stop, such as a non-voter's. gb is present, at rev1, with N(gb) still held by tx1
    */
  private def presentUnderAbsentLock(): Map[ObjectId, ObjectState] =
    val objects = guardObject()
    kvUpdate(List(KeyValueUpdate.DoesNotExist(gb))).lock(tx1, objects)
    objects(oid1).kvState.get.content += gb -> new ValueState(Value(Array[Byte]()), rev1, ts1)
    objects

  test("R8: a guard on a present key collides with a held N lock on it") {
    val objects = presentUnderAbsentLock()
    val presentB = guarding(SharedKeyGuard.Item.Present(gb, rev1))
    presentB.check(tx2, objects)._1 shouldBe Map(oid1 -> TransactionCollision(tx1))
    RequirementsChecker.lockHolders(tx2, presentB.reqs, objects, presentB.writes, Set(oid1)) shouldBe Set(tx1)
  }

  test("R8: a step-2 SharedKeyRevision on a present key collides with a held N lock on it") {
    val objects = presentUnderAbsentLock()
    val sharedPresentB = kvUpdate(List(KeyValueUpdate.SharedKeyRevision(gb, rev1), KeyRevision(gc, rev1)),
      List(insert(gc)))
    sharedPresentB.check(tx2, objects)._1 shouldBe Map(oid1 -> TransactionCollision(tx1))
    RequirementsChecker.lockHolders(tx2, sharedPresentB.reqs, objects, sharedPresentB.writes, Set(oid1)) shouldBe
      Set(tx1)
  }

  // A K(k) lock on an absent key is not constructible in the checker's view: KVObjectState.keyLocks holds present keys
  // only (removeKey drops the lock with the entry). Only a displaced K holder, which lockHolders counts and the vote
  // check never sees (only a recovered vote can meet one), can outlive its key's deletion
  test("R8: lockHolders reports a displaced K holder of an absent key to a guard on it") {
    val objects = guardObject()
    objects(oid1).displacedLocks = List(LockSlot.Key(gb) -> tx1)
    RequirementsChecker.lockHolders(tx2, guarding(absentB).reqs, objects, Map(), Set(oid1)) shouldBe Set(tx1)
    RequirementsChecker.lockHolders(tx2, sharedBWriteC.reqs, objects, sharedBWriteC.writes, Set(oid1)) shouldBe
      Set(tx1)
  }
}

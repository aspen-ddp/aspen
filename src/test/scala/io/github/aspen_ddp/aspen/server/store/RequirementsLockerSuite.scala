package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{Delete, Key, KeyValueOperation, KeyValueObjectPointer, Metadata, ObjectId, ObjectRefcount, ObjectRevision, ObjectType, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, FullContentLock, KeyRevision}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, KeyValueUpdate, SharedKeyGuard, TransactionId, TransactionRequirement}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

/** Two recovered commit votes may take one single-holder lock slot (transaction-requirements.md, recovered
  * transactions re-acquiring locks): the slot stays locked until both have released it, in either order
  */
class RequirementsLockerSuite extends AnyFunSuite with Matchers:

  private val tx1 = TransactionId(new UUID(0, 1))
  private val tx2 = TransactionId(new UUID(0, 2))
  private val oid = ObjectId(new UUID(0, 9))
  private val rev = ObjectRevision(TransactionId(new UUID(0, 8)))
  private val ptr = KeyValueObjectPointer(oid, PoolId(new UUID(0, 0)), Array[Byte]())
  private val present = Key(Array[Byte](1))
  private val absent = Key(Array[Byte](2))

  private def kvObject(): ObjectState =
    val os = new ObjectState(oid, Metadata(rev, ObjectRefcount(1, 1), HLCTimestamp(1)), ObjectType.KeyValue,
      DataBuffer(new Array[Byte](0)))
    val kvs = os.kvState.get
    kvs.content += present -> new ValueState(Value(Array[Byte](3)), rev, HLCTimestamp(1))
    os

  private def kv(contentLock: Option[FullContentLock] = None,
                 reqs: List[KeyValueUpdate.KeyRequirement] = Nil,
                 requiredRevision: Option[ObjectRevision] = None): KeyValueUpdate =
    KeyValueUpdate(ptr, requiredRevision, contentLock, reqs)

  private case class Slot(name: String, req: TransactionRequirement, holder: ObjectState => Option[TransactionId])

  private val slots = List(
    Slot("exclusive (X)", DataUpdate(ptr, rev, DataUpdateOperation.Overwrite), _.lockedToTransaction),
    Slot("content (C)", kv(contentLock = Some(FullContentLock(Nil))), _.kvState.get.contentLocked),
    Slot("present key (K)", kv(reqs = List(KeyRevision(present, rev))),
      _.kvState.get.keyLocks.get(present)),
    Slot("absent key (N)", kv(reqs = List(DoesNotExist(absent))), _.kvState.get.absentKeyLocks.get(absent)))

  private def lock(os: ObjectState, tx: TransactionId, req: TransactionRequirement): Unit =
    RequirementsLocker.lock(tx, List(req), Map(oid -> os), Map(), recovered = true)

  private def unlock(os: ObjectState, tx: TransactionId, req: TransactionRequirement): Unit =
    RequirementsLocker.unlock(tx, List(req), Map(oid -> os), Map())

  for s <- slots do
    test(s"${s.name}: the slot passes to the displaced holder when the current holder releases it"):
      val os = kvObject()
      lock(os, tx1, s.req)
      lock(os, tx2, s.req)
      s.holder(os) shouldBe Some(tx2)
      os.lockedWriteTransactions shouldBe Set(tx1, tx2)

      unlock(os, tx2, s.req)
      s.holder(os) shouldBe Some(tx1)
      os.displacedLocks shouldBe Nil
      unlock(os, tx1, s.req)
      s.holder(os) shouldBe None
      os.lockedWriteTransactions shouldBe Set()

    test(s"${s.name}: a displaced holder's release leaves the current holder locked"):
      val os = kvObject()
      lock(os, tx1, s.req)
      lock(os, tx2, s.req)

      unlock(os, tx1, s.req)
      s.holder(os) shouldBe Some(tx2)
      os.displacedLocks shouldBe Nil
      unlock(os, tx2, s.req)
      s.holder(os) shouldBe None

  test("a transaction taking one slot through several requirements releases it once for its displaced holder"):
    val os = kvObject()
    val twice = kv(requiredRevision = Some(rev), reqs = List(KeyValueUpdate.KeyObjectRevision(present, rev)))
    lock(os, tx1, DataUpdate(ptr, rev, DataUpdateOperation.Overwrite))
    lock(os, tx2, twice)
    os.displacedLocks shouldBe List(LockSlot.Object -> tx1)

    unlock(os, tx2, twice)
    os.lockedToTransaction shouldBe Some(tx1)
    os.displacedLocks shouldBe Nil

  test("lockedKeys and objectLevelLocked count displaced holders"):
    val os = kvObject()
    os.displacedLocks = List(LockSlot.AbsentKey(absent) -> tx1)
    os.lockedKeys shouldBe Set(absent)
    os.objectLevelLocked shouldBe false
    os.displacedLocks = List(LockSlot.Content -> tx1)
    os.objectLevelLocked shouldBe true

  // ---- SharedKeyGuard: lock class G, by key, apart from keyLocks ----

  private val guard = SharedKeyGuard(ptr, None,
    List(SharedKeyGuard.Item.Present(present, rev), SharedKeyGuard.Item.Absent(absent)))

  private def lockGuard(os: ObjectState, tx: TransactionId, recovered: Boolean = false): Unit =
    RequirementsLocker.lock(tx, List(guard), Map(oid -> os), Map(), recovered = recovered)

  test("a guard's lock adds its holder to keyGuards by key, and unlock leaves keyGuards empty"):
    val os = kvObject()
    lockGuard(os, tx1)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx1), absent -> Set(tx1))
    unlock(os, tx1, guard)
    os.kvState.get.keyGuards shouldBe Map()

  test("two guard holders of one key: unlocking one leaves the other"):
    val os = kvObject()
    lockGuard(os, tx1)
    lockGuard(os, tx2)
    unlock(os, tx1, guard)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx2), absent -> Set(tx2))
    unlock(os, tx2, guard)
    os.kvState.get.keyGuards shouldBe Map()

  test("a recovered guard adds its holder with no displaced lock"):
    val os = kvObject()
    lockGuard(os, tx1)
    lockGuard(os, tx2, recovered = true)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx1, tx2), absent -> Set(tx1, tx2))
    os.displacedLocks shouldBe Nil

  test("an applied Delete of a guarded key leaves the guard holder in keyGuards and no lock in keyLocks"):
    val os = kvObject()
    lockGuard(os, tx1)
    val delete = KeyValueUpdate(ptr, None, None, List(KeyRevision(present, rev)), deletesKeys = true)
    val data = KeyValueOperation.encode(List(Delete(present)), Replication(3, 2))(0)
    val result = RequirementsTesting.apply(tx2, HLCTimestamp(10), List(delete), Map(oid -> os), Map(oid -> data))
    result.uncommittable shouldBe Set()
    os.kvState.get.content.contains(present) shouldBe false
    os.kvState.get.keyGuards(present) shouldBe Set(tx1)
    os.kvState.get.keyLocks.contains(present) shouldBe false
    unlock(os, tx1, guard)
    os.kvState.get.keyGuards shouldBe Map()

  // ---- Step 2: shared key items inside a writing KeyValueUpdate ----

  private val step2 = kv(reqs = List(KeyValueUpdate.SharedKeyRevision(present, rev),
    KeyValueUpdate.SharedDoesNotExist(absent)), requiredRevision = Some(rev))

  test("a step-2 update's shared items add its holder to keyGuards, and unlock removes it"):
    val os = kvObject()
    lock(os, tx1, step2)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx1), absent -> Set(tx1))
    os.kvState.get.keyLocks shouldBe Map()
    os.kvState.get.absentKeyLocks shouldBe Map()
    unlock(os, tx1, step2)
    os.kvState.get.keyGuards shouldBe Map()
    os.lockHolders shouldBe Set()

  test("two recovered step-2 holders of one key share its guard with no displaced lock"):
    val os = kvObject()
    val shared = kv(reqs = List(KeyValueUpdate.SharedKeyRevision(present, rev)))
    lock(os, tx1, shared)
    lock(os, tx2, shared)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx1, tx2))
    os.displacedLocks shouldBe Nil
    unlock(os, tx1, shared)
    os.kvState.get.keyGuards shouldBe Map(present -> Set(tx2))

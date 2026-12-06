package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueObjectPointer, KeyValueOperation, Metadata, ObjectId, ObjectRefcount, ObjectRevision, ObjectType, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, Exists, FullContentLock, KeyRevision, MayExist, WithinRange}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedRevisionLock, TransactionId, TransactionRequirement}
import io.github.aspen_ddp.aspen.common.objects.ByteArrayKeyOrdering
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.security.MessageDigest
import java.util.UUID
import scala.util.Random

/** Present-key locks (LockSlot.Key) through the lock, apply and unlock paths: what a Delete, an Insert and a later
  * release do to them, and lock listing (ObjectState.lockedKeys, lockedWriteTransactions) against a walk of every
  * entry. The random-sequence fingerprint pins the observable lock state of every step as it was when present-key
  * locks lived in their ValueState entries
  */
class KeyLocksSuite extends AnyFunSuite with Matchers:

  private val oid = ObjectId(new UUID(0, 9))
  private val ptr = KeyValueObjectPointer(oid, PoolId(new UUID(0, 0)), Array[Byte]())
  private val rev0 = ObjectRevision(TransactionId(new UUID(0, 8)))
  private val ida = Replication(3, 2)

  private def key(i: Int): Key = Key(Array[Byte](i.toByte))
  private def tx(i: Int): TransactionId = TransactionId(new UUID(0, i))

  private def kvObject(present: Int*): ObjectState =
    val os = new ObjectState(oid, Metadata(rev0, ObjectRefcount(1, 1), HLCTimestamp(1)), ObjectType.KeyValue,
      DataBuffer(new Array[Byte](0)))
    val kvs = os.kvState.get
    present.foreach(i => kvs.content += key(i) -> new ValueState(Value(Array[Byte](1)), rev0, HLCTimestamp(1)))
    os.data = kvs.encode()
    os

  private def holders(os: ObjectState, slot: LockSlot): Set[TransactionId] =
    new RequirementsChecker.HeldLocks(os).slot(slot)

  private def kv(reqs: List[KeyValueUpdate.KeyRequirement] = Nil,
                 contentLock: Option[FullContentLock] = None,
                 requiredRevision: Option[ObjectRevision] = None): KeyValueUpdate =
    KeyValueUpdate(ptr, requiredRevision, contentLock, reqs)

  private def lock(os: ObjectState, t: TransactionId, req: TransactionRequirement,
                   writes: Map[ObjectId, KVWrites] = Map(), recovered: Boolean = true): Unit =
    RequirementsLocker.lock(t, List(req), Map(oid -> os), writes, recovered = recovered)

  private def unlock(os: ObjectState, t: TransactionId, req: TransactionRequirement,
                     writes: Map[ObjectId, KVWrites] = Map()): Unit =
    RequirementsLocker.unlock(t, List(req), Map(oid -> os), writes)

  /** Applies `ops` as transaction `t` committed at `ts`, checked by `checks` */
  private def applyOps(os: ObjectState, t: TransactionId, ts: HLCTimestamp, ops: List[KeyValueOperation],
                       checks: List[KeyValueUpdate.KeyRequirement]): Unit =
    val payload = KeyValueOperation.encode(ops, ida)(0)
    val deletes = ops.exists(_.isInstanceOf[Delete])
    val update = KeyValueUpdate(ptr, None, None, checks, deletesKeys = deletes)
    val result = RequirementsTesting.apply(t, ts, List(update), Map(oid -> os), Map(oid -> payload))
    withClue(s"apply of $ops by $t: ")(result.skippedReasons shouldBe Map())
    result.failed shouldBe Set()

  private def deleteKey(os: ObjectState, k: Key, t: TransactionId, ts: HLCTimestamp): Unit =
    applyOps(os, t, ts, List(new Delete(k)), List(KeyRevision(k, os.kvState.get.content(k).revision)))

  private def insertKey(os: ObjectState, k: Key, t: TransactionId, ts: HLCTimestamp): Unit =
    val check = if os.kvState.get.content.contains(k) then Exists(k) else DoesNotExist(k)
    applyOps(os, t, ts, List(new Insert(k, Array[Byte](2))), List(check))

  /** The holder of a present key's own slot, without displaced holders: the lock its entry carried when present-key
    * locks lived in ValueState (the reference walks below are the old lockedKeys / lockedWriteTransactions over it)
    */
  private def presentHolder(os: ObjectState, k: Key): Option[TransactionId] =
    os.kvState.get.content.get(k).flatMap(_ => os.kvState.get.keyLocks.get(k))

  /** ObjectState.lockedKeys and lockedWriteTransactions as computed by a walk of every content entry */
  private def referenceLockedKeys(os: ObjectState): Set[Key] =
    val kvs = os.kvState.get
    kvs.content.keysIterator.filter(k => presentHolder(os, k).nonEmpty).toSet ++ kvs.absentKeyLocks.keySet ++
      os.displacedLocks.iterator.collect {
        case (LockSlot.Key(k), _) => k
        case (LockSlot.AbsentKey(k), _) => k
      }

  private def referenceLockedWriteTransactions(os: ObjectState): Set[TransactionId] =
    val kvs = os.kvState.get
    os.lockedToTransaction.toSet ++ kvs.content.keysIterator.flatMap(k => presentHolder(os, k)) ++
      kvs.absentKeyLocks.values ++ kvs.contentLocked ++ kvs.rangeLocks ++ os.displacedLocks.map(_._2)

  test("deleting a locked present key leaves no lock on it, and the holder's later release is harmless"):
    val os = kvObject(1)
    val req = kv(List(KeyRevision(key(1), rev0)))
    lock(os, tx(1), req, recovered = false)
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1))

    deleteKey(os, key(1), tx(2), HLCTimestamp(10))
    os.kvState.get.content.contains(key(1)) shouldBe false
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()
    os.lockedWriteTransactions shouldBe Set()

    unlock(os, tx(1), req)
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    holders(os, LockSlot.AbsentKey(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()
    os.lockedWriteTransactions shouldBe Set()

    // Inserted again, the key starts unlocked
    insertKey(os, key(1), tx(3), HLCTimestamp(11))
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()
    os.kvState.get.keyLocks shouldBe Map()

  test("a key deleted under a displaced holder stays listed until the displaced holder releases"):
    val os = kvObject(1)
    val req = kv(List(KeyRevision(key(1), rev0)))
    lock(os, tx(1), req)
    lock(os, tx(2), req)
    os.displacedLocks shouldBe List(LockSlot.Key(key(1)) -> tx(1))

    deleteKey(os, key(1), tx(3), HLCTimestamp(10))
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1))
    os.lockedKeys shouldBe Set(key(1))
    os.lockedWriteTransactions shouldBe Set(tx(1))

    unlock(os, tx(2), req)
    os.displacedLocks shouldBe List(LockSlot.Key(key(1)) -> tx(1))
    unlock(os, tx(1), req)
    os.displacedLocks shouldBe Nil
    os.lockedKeys shouldBe Set()
    os.lockedWriteTransactions shouldBe Set()

  test("a displaced holder of a deleted key gets the slot back from the next holder of the key inserted again"):
    val os = kvObject(1)
    val req = kv(List(KeyRevision(key(1), rev0)))
    lock(os, tx(1), req)
    lock(os, tx(2), req)
    deleteKey(os, key(1), tx(3), HLCTimestamp(10))
    insertKey(os, key(1), tx(4), HLCTimestamp(11))
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1))

    val later = kv(List(Exists(key(1))))
    lock(os, tx(5), later)
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1), tx(5))
    unlock(os, tx(5), later)
    presentHolder(os, key(1)) shouldBe Some(tx(1))
    os.displacedLocks shouldBe Nil
    unlock(os, tx(2), req)
    presentHolder(os, key(1)) shouldBe Some(tx(1))
    unlock(os, tx(1), req)
    presentHolder(os, key(1)) shouldBe None
    os.lockedKeys shouldBe Set()

  test("an Insert over a locked key keeps the lock, whether it wins or is superseded"):
    val os = kvObject(1)
    val req = kv(List(Exists(key(1))))
    lock(os, tx(1), req, recovered = false)

    insertKey(os, key(1), tx(2), HLCTimestamp(10))
    os.kvState.get.content(key(1)).revision shouldBe ObjectRevision(tx(2))
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1))

    insertKey(os, key(1), tx(3), HLCTimestamp(5))
    os.kvState.get.content(key(1)).revision shouldBe ObjectRevision(tx(2))
    holders(os, LockSlot.Key(key(1))) shouldBe Set(tx(1))
    os.lockedKeys shouldBe Set(key(1))
    os.lockedWriteTransactions shouldBe Set(tx(1))

    unlock(os, tx(1), req)
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()

  test("a present-key lock on an absent key takes nothing, and an Insert of the key does not lock it"):
    val os = kvObject()
    val req = kv(List(KeyRevision(key(1), rev0)))
    lock(os, tx(1), req)
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()
    os.lockedWriteTransactions shouldBe Set()

    insertKey(os, key(1), tx(2), HLCTimestamp(10))
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    unlock(os, tx(1), req)
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    os.lockedKeys shouldBe Set()

  test("a blind write's lock follows the key: an absent-key lock stays absent-key after its Insert applies"):
    val os = kvObject()
    val writes = Map(oid -> KVWrites(Set(key(1)), objectLevel = false, carries = false))
    val req = kv(List(MayExist(key(1))))
    lock(os, tx(1), req, writes, recovered = false)
    holders(os, LockSlot.AbsentKey(key(1))) shouldBe Set(tx(1))

    insertKey(os, key(1), tx(1), HLCTimestamp(10))
    holders(os, LockSlot.Key(key(1))) shouldBe Set()
    holders(os, LockSlot.AbsentKey(key(1))) shouldBe Set(tx(1))
    os.lockedKeys shouldBe Set(key(1))
    unlock(os, tx(1), req, writes)
    os.lockedKeys shouldBe Set()
    os.lockedWriteTransactions shouldBe Set()

  // ---- random sequences of lock, unlock and apply ------------------------------------------------------------

  private val Keys = 6
  private val Lockers = 6

  private case class Held(t: TransactionId, req: TransactionRequirement, writes: Map[ObjectId, KVWrites])

  /** A random lock a recovered commit vote of `t` takes (no check), over every lock kind */
  private def randomLock(rnd: Random, os: ObjectState, t: TransactionId): Held =
    val k = key(rnd.nextInt(Keys))
    val kvs = os.kvState.get
    val keyRev = kvs.content.get(k).map(_.revision).getOrElse(rev0)
    def w(keys: Set[Key], objectLevel: Boolean) = Map(oid -> KVWrites(keys, objectLevel, carries = false))
    rnd.nextInt(10) match
      case 0 => Held(t, kv(List(KeyRevision(k, keyRev))), Map())
      case 1 => Held(t, kv(List(Exists(k))), Map())
      case 2 => Held(t, kv(List(MayExist(k))), w(Set(k), objectLevel = false))
      case 3 => Held(t, kv(List(DoesNotExist(k))), w(Set(k), objectLevel = false))
      case 4 => Held(t, kv(List(WithinRange(k, ByteArrayKeyOrdering))), Map())
      case 5 => Held(t, kv(contentLock = Some(FullContentLock(Nil))), Map())
      case 6 => Held(t, kv(requiredRevision = Some(os.metadata.revision)), Map())
      case 7 => Held(t, SharedRevisionLock(ptr, os.metadata.revision), Map())
      case 8 => Held(t, kv(List(Exists(k))), w(Set(k, key(rnd.nextInt(Keys))), objectLevel = rnd.nextBoolean()))
      case _ => Held(t, kv(List(KeyRevision(k, keyRev), DoesNotExist(key(rnd.nextInt(Keys))))), Map())

  private def fingerprint(os: ObjectState): String =
    val kvs = os.kvState.get
    def ids(s: Iterable[TransactionId]): String = s.map(_.uuid.getLeastSignificantBits).toList.sorted.mkString(",")
    def keys(s: Iterable[Key]): String = s.map(_.bytes(0).toInt).toList.sorted.mkString(",")
    val perKey = (0 until Keys).map { i =>
      s"$i:${kvs.content.contains(key(i))}:K[${ids(holders(os, LockSlot.Key(key(i))))}]" +
        s"N[${ids(holders(os, LockSlot.AbsentKey(key(i))))}]P[${ids(presentHolder(os, key(i)))}]"
    }.mkString(" ")
    s"$perKey X[${ids(holders(os, LockSlot.Object))}] C[${ids(holders(os, LockSlot.Content))}] " +
      s"R[${ids(kvs.rangeLocks)}] S[${ids(os.sharedLocks)}] D[${os.displacedLocks.mkString(";")}] " +
      s"lk[${keys(os.lockedKeys)}] lw[${ids(os.lockedWriteTransactions)}] ol[${os.objectLevelLocked}] " +
      s"lh[${ids(os.lockHolders)}]"

  /** What the random sequences reached, summed over seeds: each must be nonzero for the digest to cover it */
  private val coverage = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)

  /** Runs one random sequence, checking lock listing against the entry walk at every step. Returns its trace */
  private def runSequence(seed: Int): String =
    val rnd = new Random(seed)
    val os = kvObject((0 until Keys).filter(_ => rnd.nextBoolean())*)
    var held = Vector[Held]()
    var nextTx = 100
    var nextTs = 10L
    val trace = new StringBuilder
    for step <- 0 until 80 do
      rnd.nextInt(3) match
        case 0 =>
          val h = randomLock(rnd, os, tx(1 + rnd.nextInt(Lockers)))
          lock(os, h.t, h.req, h.writes)
          held :+= h
        case 1 if held.nonEmpty =>
          val i = rnd.nextInt(held.size)
          val h = held(i)
          held = held.patch(i, Nil, 1)
          unlock(os, h.t, h.req, h.writes)
        case _ =>
          val k = key(rnd.nextInt(Keys))
          nextTx += 1
          nextTs += 1
          if presentHolder(os, k).nonEmpty then coverage("write of a locked present key") += 1
          if os.kvState.get.content.contains(k) && rnd.nextBoolean() then
            if presentHolder(os, k).nonEmpty then coverage("delete of a locked present key") += 1
            deleteKey(os, k, tx(nextTx), HLCTimestamp(nextTs))
          else
            // A present key's Insert is sometimes superseded by the entry already there
            val ts = if rnd.nextInt(4) == 0 then HLCTimestamp(rnd.nextLong(nextTs)) else HLCTimestamp(nextTs)
            insertKey(os, k, tx(nextTx), ts)
      withClue(s"seed $seed step $step: ") {
        os.kvState.get.keyLocks.keySet.subsetOf(os.kvState.get.content.keySet) shouldBe true
        os.lockedKeys shouldBe referenceLockedKeys(os)
        os.lockedWriteTransactions shouldBe referenceLockedWriteTransactions(os)
      }
      if os.displacedLocks.exists(_._1.isInstanceOf[LockSlot.Key]) then coverage("displaced present-key holder") += 1
      if os.displacedLocks.exists((s, _) => s.isInstanceOf[LockSlot.Key] &&
        !os.kvState.get.content.contains(s.asInstanceOf[LockSlot.Key].key)) then
        coverage("displaced holder of an absent key's Key slot") += 1
      if os.kvState.get.absentKeyLocks.nonEmpty then coverage("absent-key lock") += 1
      if os.kvState.get.contentLocked.nonEmpty then coverage("content lock") += 1
      if os.kvState.get.rangeLocks.nonEmpty then coverage("range lock") += 1
      if os.lockedToTransaction.nonEmpty then coverage("object lock") += 1
      trace.append(fingerprint(os)).append('\n')
    // Every release leaves nothing locked
    held.foreach(h => unlock(os, h.t, h.req, h.writes))
    os.lockedKeys shouldBe Set()
    os.lockHolders shouldBe Set()
    os.displacedLocks shouldBe Nil
    trace.append(fingerprint(os)).append('\n')
    trace.toString

  private def digest(seeds: Range): String =
    val md = MessageDigest.getInstance("SHA-256")
    seeds.foreach(seed => md.update(runSequence(seed).getBytes("UTF-8")))
    md.digest().map(b => f"$b%02x").mkString

  test("random lock, unlock and apply sequences: lock listing equals the entry walk, and the trace is unchanged"):
    val d = digest(0 until 300)
    info(s"digest $d; coverage $coverage")
    coverage.keySet shouldBe Set("write of a locked present key", "delete of a locked present key",
      "displaced present-key holder", "displaced holder of an absent key's Key slot", "absent-key lock", "content lock",
      "range lock", "object lock")
    // Golden digest of the per-step lock trace (`fingerprint`) of these sequences. It was computed, and this suite
    // passed, on the code before present-key locks moved out of ValueState (ba6a584b, with presentHolder reading
    // `ValueState.lockedToTransaction`), so it pins that behaviour. Regenerate it only for a deliberate change of lock
    // semantics, or of the sequence generator or fingerprint: run `sbt 'testOnly *KeyLocksSuite'`, take the digest the
    // test prints (`info`, "digest ..."), and say in the commit why the trace changed
    d shouldBe "fd9d4602d0da19795a826855d18f5b7d74f518dcb6e1c4e86fb62fb539fb68ea"

  test("lock listing equals the entry walk over random lock states of every kind"):
    val rnd = new Random(7)
    for round <- 0 until 2000 do
      val os = kvObject((0 until 40).filter(_ => rnd.nextInt(3) != 0)*)
      val kvs = os.kvState.get
      def someTx() = tx(1 + rnd.nextInt(8))
      def someKey() = key(rnd.nextInt(48))
      kvs.content.keysIterator.foreach(k => if rnd.nextInt(4) == 0 then kvs.keyLocks += k -> someTx())
      (0 until rnd.nextInt(4)).foreach(_ => kvs.absentKeyLocks += someKey() -> someTx())
      if rnd.nextInt(4) == 0 then kvs.contentLocked = Some(someTx())
      (0 until rnd.nextInt(3)).foreach(_ => kvs.rangeLocks += someTx())
      if rnd.nextInt(4) == 0 then os.lockedToTransaction = Some(someTx())
      (0 until rnd.nextInt(3)).foreach(_ => os.sharedLocks += someTx())
      os.displacedLocks = List.fill(rnd.nextInt(4)) {
        val slot = rnd.nextInt(4) match
          case 0 => LockSlot.Object
          case 1 => LockSlot.Content
          case 2 => LockSlot.Key(someKey())
          case _ => LockSlot.AbsentKey(someKey())
        slot -> someTx()
      }
      withClue(s"round $round: ") {
        os.lockedKeys shouldBe referenceLockedKeys(os)
        os.lockedWriteTransactions shouldBe referenceLockedWriteTransactions(os)
        os.lockHolders shouldBe referenceLockedWriteTransactions(os) ++ os.sharedLocks
      }

package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.client.{BlindKeyValueWrite, RefcountSerialNotAdvanced, UnpinnedTransaction, AppendNotSupported, AppendPosition, ConflictingRequirements, MultipleDataUpdatesToObject}
import io.github.aspen_ddp.aspen.common.ida.{AppendDelta, RandomAccessReedSolomon, IDA, ReedSolomon}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, SharedKeyGuard, VersionBump}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.network.ClientId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, DeleteLeft, DeleteMax, DeleteMin, DeleteRight, Insert, Key, KeyValueObjectPointer, KeyValueOperation, ObjectId, ObjectRevision, SetLeft, SetMax, SetMin, SetRight}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, Exists, FullContentLock, KeyRevision, MayExist, SharedDoesNotExist, SharedKeyRevision, WithinRange}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, IntegerKeyOrdering}
import io.github.aspen_ddp.aspen.common.objects.ObjectRefcount
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.client.internal.allocation.AllocationFinalizationAction
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class TransactionBuilderSuite extends AnyFunSuite with Matchers {

  private val oid1 = ObjectId(new UUID(0, 1))
  private val tx1 = TransactionId(new UUID(0, 2))
  private val rev1 = ObjectRevision(TransactionId(new UUID(0, 3)))
  private val p1 = DataObjectPointer(oid1, PoolId(new UUID(0, 0)), Array[Byte]())

  private def mkBuilder(): TransactionBuilder =
    new TransactionBuilder(tx1, (_, _) => 0.toByte, ClientId(new UUID(0, 4)))

  private val rs = RandomAccessReedSolomon(5, 3, 4, 8)
  private val L = 30
  private val pos = AppendPosition(p1, rev1, L)
  private val appended = Array.tabulate[Byte](50)(i => (i * 7 + 1).toByte)

  private def build(bldr: TransactionBuilder, ida: IDA) =
    bldr.buildTransaction(Map(p1.poolId -> ida), Map(p1.poolId -> None), Map())

  private val kvp = KeyValueObjectPointer(ObjectId(new UUID(0, 9)), PoolId(new UUID(0, 0)), Array[Byte]())

  private def kvDeletesKeys(ops: List[KeyValueOperation]): Boolean =
    val bldr = mkBuilder()
    bldr.replaySafe("test")
    val deleted = ops.collect { case d: Delete => KeyRevision(d.key, rev1) }
    bldr.update(kvp, Some(rev1), None, deleted, ops)
    val (txd, _, _) = bldr.buildTransaction(Map(kvp.poolId -> Replication(3, 2)),
      Map(kvp.poolId -> None), Map())
    txd.requirements.collectFirst { case r: KeyValueUpdate => r.deletesKeys }.get

  test("every allocated object gets one AllocationFinalizationAction (Rebuild F17)") {
    val bldr = mkBuilder()
    bldr.replaySafe("test")
    val kv2 = KeyValueObjectPointer(ObjectId(new UUID(0, 10)), PoolId(new UUID(0, 0)), Array[Byte]())
    bldr.addAllocatingObject(kvp)
    bldr.addAllocatingObject(kv2)
    bldr.addAllocatingObject(kvp)
    val (txd, _, _) = bldr.buildTransaction(Map(kvp.poolId -> Replication(3, 2)), Map(kvp.poolId -> None), Map())
    val allocActions = txd.finalizationActions.filter(_.typeId.uuid == AllocationFinalizationAction.typeUUID)
    allocActions.map(fa => ObjectPointer(fa.data).id).sortBy(_.uuid) shouldBe List(kvp.id, kv2.id).sortBy(_.uuid)
  }

  test("an update with a key Delete sets deletesKeys") {
    kvDeletesKeys(List(Delete(Key(Array[Byte](1))), Insert(Key(Array[Byte](2)), Array[Byte](1)))) shouldBe true
  }

  test("an update without a key Delete leaves deletesKeys false") {
    kvDeletesKeys(List(Insert(Key(Array[Byte](2)), Array[Byte](1)), DeleteRight(), DeleteLeft(), DeleteMin(),
      DeleteMax())) shouldBe false
  }

  test("append adds an Append DataUpdate with the position's revision") {
    val bldr = mkBuilder()
    bldr.append(pos, DataBuffer(appended))
    assert(!bldr.isEmpty)

    val (txd, _, _) = build(bldr, rs)

    txd.requirements should contain (DataUpdate(p1, rev1, DataUpdateOperation.Append))
  }

  test("append sends each store its own encoded delta") {
    val bldr = mkBuilder()
    bldr.append(pos, DataBuffer(appended))

    val (_, updates, _) = build(bldr, rs)

    val expected = rs.appendDeltas(L, appended)
    updates.size should be (rs.width)
    (0 until rs.width).foreach: i =>
      val td = updates(StoreId(p1.poolId, i.toByte))
      td.localUpdates.size should be (1)
      td.localUpdates.head.objectId should be (oid1)
      AppendDelta.decode(td.localUpdates.head.data) should be (expected(i))
  }

  test("append and overwrite of the same object conflict") {
    val bldr = mkBuilder()
    bldr.append(pos, DataBuffer(appended))

    intercept[MultipleDataUpdatesToObject]:
      bldr.overwrite(p1, rev1, DataBuffer(Array[Byte](1)))

    val b2 = mkBuilder()
    b2.overwrite(p1, rev1, DataBuffer(Array[Byte](1)))
    intercept[MultipleDataUpdatesToObject]:
      b2.append(pos, DataBuffer(appended))

    val b3 = mkBuilder()
    b3.exclusiveLockRevision(p1, rev1)
    intercept[ConflictingRequirements]:
      b3.append(pos, DataBuffer(appended))
  }

  test("building an append for a classic ReedSolomon pool throws AppendNotSupported") {
    val bldr = mkBuilder()
    val classic = ReedSolomon(5, 3, 4)
    bldr.append(pos, DataBuffer(appended))

    val err = intercept[AppendNotSupported]:
      build(bldr, classic)

    err.objectPointer should be (p1)
    err.ida should be (classic)
  }

  test("overwrite records an update") {
    val bldr = mkBuilder()

    assert(bldr.isEmpty)

    bldr.overwrite(p1, rev1, DataBuffer(Array[Byte](1, 2, 3)))

    assert(!bldr.isEmpty)
  }

  // Pin check. Enforcement is switched on per builder: the global switch is shared with suites running in parallel
  private def withPins[T](f: => T): T = f

  private def buildPin(bldr: TransactionBuilder) =
    bldr.buildTransaction(Map(p1.poolId -> Replication(3, 2)),
      Map(p1.poolId -> None), Map())

  private val k1 = Key(Array[Byte](1))
  private val k2 = Key(Array[Byte](2))
  private val ins1 = Insert(k1, Array[Byte](9))
  private val rc1 = ObjectRefcount(1, 1)
  private val rc2 = ObjectRefcount(2, 2)

  test("pin: overwrite at a revision") {
    withPins:
      val b = mkBuilder(); b.overwrite(p1, rev1, DataBuffer(Array[Byte](1))); buildPin(b)
  }
  test("pin: bumpVersion") {
    withPins:
      val b = mkBuilder(); b.bumpVersion(p1, rev1); buildPin(b)
  }
  test("pin: update with a required revision") {
    withPins:
      val b = mkBuilder(); b.update(kvp, Some(rev1), None, Nil, List(ins1)); buildPin(b)
  }
  test("pin: KeyRevision with an Insert of the key") {
    withPins:
      val b = mkBuilder(); b.update(kvp, None, None, List(KeyRevision(k1, rev1)), List(ins1)); buildPin(b)
  }
  test("pin: KeyRevision with a Delete of the key") {
    withPins:
      val b = mkBuilder(); b.update(kvp, None, None, List(KeyRevision(k1, rev1)), List(Delete(k1))); buildPin(b)
  }
  test("pin: setRefcount with a different refcount") {
    withPins:
      val b = mkBuilder(); b.setRefcount(p1, rc1, rc2); buildPin(b)
  }

  test("no pin: allocation only") {
    withPins:
      val b = mkBuilder(); b.addAllocatingObject(p1)
      intercept[UnpinnedTransaction](buildPin(b)).getMessage should include (
        s"${p1.id}: allocated by the transaction (an allocation is not a pin)")
  }
  test("no pin: exclusiveLockRevision only") {
    withPins:
      val b = mkBuilder(); b.exclusiveLockRevision(p1, rev1)
      intercept[UnpinnedTransaction](buildPin(b)).getMessage should include (
        s"${p1.id}: an ExclusiveRevisionLock (a lock is not a pin)")
  }
  test("no pin: DoesNotExist with an Insert") {
    withPins:
      val b = mkBuilder(); b.update(kvp, None, None, List(DoesNotExist(k1)), List(ins1))
      intercept[UnpinnedTransaction](buildPin(b)).getMessage should include (
        s"${kvp.id}: the KeyValue update has no required revision and writes $k1 with no KeyRevision on any of them " +
        "(DoesNotExist is not a pin)")
  }
  test("a Delete guarded only by Exists is a blind write") {
    withPins:
      val b = mkBuilder(); b.update(kvp, None, None, List(Exists(k1)), List(Delete(k1)))
      intercept[BlindKeyValueWrite](buildPin(b))
  }
  test("no pin: KeyRevision with an Insert of another key") {
    withPins:
      val b = mkBuilder()
      b.update(kvp, None, None, List(KeyRevision(k1, rev1), DoesNotExist(k2)), List(Insert(k2, Array[Byte](9))))
      intercept[UnpinnedTransaction](buildPin(b)).getMessage should include (
        s"writes $k2 but has a KeyRevision only on $k1")
  }
  test("no pin: setRefcount to the same refcount") {
    withPins:
      val b = mkBuilder(); b.setRefcount(p1, rc1, rc1)
      val message = intercept[UnpinnedTransaction](buildPin(b)).getMessage
      message should include (s"${p1.id}: the RefcountUpdate leaves the refcount at $rc1")
      message should include ("has no pin and is not marked replay-safe")
      message should include ("Transaction.replaySafe(reason)")
  }

  test("a refcount update that does not advance the update serial is refused, except an allocation's or an identity") {
    val b = mkBuilder(); b.setRefcount(p1, ObjectRefcount(5, 2), ObjectRefcount(5, 1))
    intercept[RefcountSerialNotAdvanced](buildPin(b)) shouldBe
      RefcountSerialNotAdvanced(p1, ObjectRefcount(5, 2), ObjectRefcount(5, 1))
    val c = mkBuilder(); c.replaySafe("test"); c.setRefcount(p1, ObjectRefcount(5, 2), ObjectRefcount(4, 3))
    intercept[RefcountSerialNotAdvanced](buildPin(c))
    val d = mkBuilder(); d.replaySafe("test"); d.setRefcount(p1, rc1, rc1); buildPin(d)
    // Allocation, staged in either order
    val e = mkBuilder(); e.replaySafe("test"); e.setRefcount(p1, ObjectRefcount.Allocating, ObjectRefcount(0, 3))
    e.addAllocatingObject(p1); e.overwrite(p1, ObjectRevision.Allocating, DataBuffer(Array[Byte](1))); buildPin(e)
  }

  // Blind writes (todo 2.2): stores apply a blind Insert last-writer-wins, but keep no tombstone for a Delete and no
  // timestamps for object-level parts, so the builder refuses those blind

  test("a blind Delete is refused even when replay-safe") {
    val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, None, None, Nil, List(Delete(k1)))
    intercept[BlindKeyValueWrite](buildPin(b))
  }
  test("a Delete of one key does not borrow another key's KeyRevision") {
    val b = mkBuilder(); b.update(kvp, None, None, List(KeyRevision(k2, rev1)), List(Delete(k1), Insert(k2, Array[Byte](1))))
    intercept[BlindKeyValueWrite](buildPin(b))
  }
  test("a Delete under only a required object revision is refused: an Insert of its key moves no revision") {
    val b = mkBuilder(); b.update(kvp, Some(rev1), None, Nil, List(Delete(k1)))
    intercept[BlindKeyValueWrite](buildPin(b))
    val c = mkBuilder(); c.update(kvp, Some(rev1), None, List(KeyRevision(k1, rev1)), List(Delete(k1))); buildPin(c)
  }
  test("each blind object-level operation is refused") {
    for op <- List(SetMin(Key(Array[Byte](1))), SetMax(Key(Array[Byte](1))), SetLeft(Array[Byte](1)), SetRight(Array[Byte](1)),
                   DeleteMin(), DeleteMax(), DeleteLeft(), DeleteRight()) do
      val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, None, None, Nil, List(op))
      intercept[BlindKeyValueWrite](buildPin(b))
  }
  test("an object-level operation under only a content lock is refused; a Delete under one is not blind") {
    val lock = Some(FullContentLock(List(KeyRevision(k1, rev1))))
    val b = mkBuilder(); b.update(kvp, None, lock, Nil, List(SetMax(Key(Array[Byte](1)))))
    intercept[BlindKeyValueWrite](buildPin(b))
    val d = mkBuilder(); d.replaySafe("test"); d.update(kvp, None, lock, Nil, List(Delete(k1))); buildPin(d)
  }
  test("an object-level operation under a required object revision is not blind") {
    val b = mkBuilder(); b.update(kvp, Some(rev1), None, Nil, List(SetMin(Key(Array[Byte](1))))); buildPin(b)
  }
  test("an Insert that checks nothing of its key is refused even when replay-safe") {
    for reqs <- List(Nil, List(MayExist(k1)), List(KeyRevision(k2, rev1))) do
      val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, None, None, reqs, List(ins1))
      intercept[BlindKeyValueWrite](buildPin(b))
  }
  test("each refused write's message names the object, the operation's key, what it lacks and the fix") {
    def message(reqs: List[KeyValueUpdate.KeyRequirement], ops: List[KeyValueOperation],
                rev: Option[ObjectRevision] = None): String =
      val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, rev, None, reqs, ops)
      intercept[BlindKeyValueWrite](buildPin(b)).getMessage
    val insert = message(List(MayExist(k1)), List(ins1))
    insert should include (kvp.id.toString)
    insert should include (s"Insert of $k1 has no requirement that checks the key")
    insert should include ("KeyRevision, Exists or DoesNotExist")
    insert should include ("MayExist")
    val delete = message(Nil, List(Delete(k1)), Some(rev1))
    delete should include (s"Delete of $k1 has neither a KeyRevision on the key nor a content lock")
    delete should include ("a required revision")
    val objectLevel = message(Nil, List(SetMax(k2)))
    objectLevel should include ("SetMax changes an object-level field")
    objectLevel should include ("without a required revision")
  }
  test("an Insert passes with a check on its key, a required revision or a content lock") {
    for reqs <- List(List(DoesNotExist(k1)), List(Exists(k1)), List(KeyRevision(k1, rev1))) do
      val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, None, None, reqs, List(ins1)); buildPin(b)
    val r = mkBuilder(); r.update(kvp, Some(rev1), None, Nil, List(ins1)); buildPin(r)
    val c = mkBuilder(); c.replaySafe("test")
    c.update(kvp, None, Some(FullContentLock(List(KeyRevision(k2, rev1)))), Nil, List(ins1)); buildPin(c)
  }
  test("an allocated object's initial content may set object-level parts and keys") {
    val b = mkBuilder()
    b.addAllocatingObject(kvp)
    b.update(kvp, None, None, Nil, List(SetMin(Key(Array[Byte](1))), SetRight(Array[Byte](2)), ins1))
    b.setRefcount(kvp, ObjectRefcount.Allocating, ObjectRefcount.Default)
    b.replaySafe("test")
    buildPin(b)
  }

  test("replaySafe lets a pinless transaction through and records the reason in its notes") {
    withPins:
      val b = mkBuilder(); b.exclusiveLockRevision(p1, rev1); b.replaySafe("harmless")
      val (txd, _, _) = buildPin(b)
      txd.notes should contain ("replay-safe: harmless")
      txd.replaySafe shouldBe true
  }
  test("a description records whether it is replaySafe, for the stores' pin check") {
    val b = mkBuilder(); b.bumpVersion(p1, rev1)
    buildPin(b)._1.replaySafe shouldBe false
  }
  test("a KeyValueUpdate is flagged pinned only when it writes a key it carries a KeyRevision on") {
    def flag(ops: List[KeyValueOperation]): Boolean =
      val inserted = ops.collect { case i: Insert if i.key != k1 => DoesNotExist(i.key) }
      val b = mkBuilder(); b.replaySafe("test"); b.update(kvp, None, None, KeyRevision(k1, rev1) :: inserted, ops)
      buildPin(b)._1.requirements.collectFirst { case u: KeyValueUpdate => u.pinned }.get
    flag(List(ins1)) shouldBe true
    flag(List(Delete(k1), Insert(k2, Array[Byte](1)))) shouldBe true
    flag(List(Insert(k2, Array[Byte](1)))) shouldBe false
  }
  test("replaySafe on a pinned transaction changes nothing") {
    withPins:
      val b = mkBuilder(); b.bumpVersion(p1, rev1); b.replaySafe("harmless")
      val (txd, _, _) = buildPin(b)
      txd.requirements should contain (VersionBump(p1, rev1))
  }

  // SharedKeyGuard: Transaction.guardKeys and the builder's merge (design 2026-12-11-shared-key-guard, Client API)

  private val rev2 = ObjectRevision(TransactionId(new UUID(0, 5)))
  private val k3 = Key(Array[Byte](3))
  private val ins3 = Insert(k3, Array[Byte](9))
  private val ord = ByteArrayKeyOrdering
  private def present(k: Key, r: ObjectRevision = rev1) = SharedKeyGuard.Item.Present(k, r)
  private def absent(k: Key) = SharedKeyGuard.Item.Absent(k)

  private def guardsOf(txd: io.github.aspen_ddp.aspen.common.transaction.TransactionDescription): List[SharedKeyGuard] =
    txd.requirements.collect { case g: SharedKeyGuard => g }
  private def kvUpdateOf(txd: io.github.aspen_ddp.aspen.common.transaction.TransactionDescription): KeyValueUpdate =
    val all = txd.requirements.collect { case u: KeyValueUpdate => u }
    all.size shouldBe 1
    all.head

  /** An update of kvp that writes k3 under KeyRevision(k3), so it is pinned and not blind */
  private def pinnedUpdate(b: TransactionBuilder, reqs: List[KeyValueUpdate.KeyRequirement] = Nil,
                           ops: List[KeyValueOperation] = Nil): Unit =
    b.update(kvp, None, None, KeyRevision(k3, rev1) :: reqs, ins3 :: ops)

  test("guards on one object merge into one SharedKeyGuard; an identical item is kept once") {
    val b = mkBuilder(); b.replaySafe("test")
    b.guardKeys(kvp, Some(ord), List(present(k1)))
    b.guardKeys(kvp, Some(ord), List(absent(k2), present(k1)))
    val gs = guardsOf(buildPin(b)._1)
    gs.size shouldBe 1
    gs.head.objectPointer shouldBe kvp
    gs.head.within shouldBe Some(ord)
    gs.head.items.toSet shouldBe Set(present(k1), absent(k2))
    gs.head.items.size shouldBe 2
  }

  test("guards that contradict each other on one object throw ConflictingRequirements at once") {
    val b = mkBuilder(); b.guardKeys(kvp, None, List(present(k1, rev1)))
    intercept[ConflictingRequirements](b.guardKeys(kvp, None, List(present(k1, rev2))))
    val c = mkBuilder(); c.guardKeys(kvp, None, List(present(k1)))
    intercept[ConflictingRequirements](c.guardKeys(kvp, None, List(absent(k1))))
    val d = mkBuilder(); d.guardKeys(kvp, Some(ord), List(present(k1)))
    intercept[ConflictingRequirements](d.guardKeys(kvp, None, List(present(k2))))
    val e = mkBuilder(); e.guardKeys(kvp, Some(ord), List(present(k1)))
    intercept[ConflictingRequirements](e.guardKeys(kvp, Some(IntegerKeyOrdering), List(present(k2))))
  }

  /** Builds with the guard staged before the update, then after it, and checks both give the same result */
  private def folded(within: Option[ByteArrayKeyOrdering.type], items: List[SharedKeyGuard.Item],
                     reqs: List[KeyValueUpdate.KeyRequirement] = Nil,
                     ops: List[KeyValueOperation] = Nil): KeyValueUpdate =
    val before = mkBuilder(); before.guardKeys(kvp, within, items); pinnedUpdate(before, reqs, ops)
    val after = mkBuilder(); pinnedUpdate(after, reqs, ops); after.guardKeys(kvp, within, items)
    val results = List(before, after).map: b =>
      val txd = buildPin(b)._1
      guardsOf(txd) shouldBe Nil
      kvUpdateOf(txd)
    results(0).requirements.toSet shouldBe results(1).requirements.toSet
    results(0)

  private def foldConflicts(items: List[SharedKeyGuard.Item], reqs: List[KeyValueUpdate.KeyRequirement] = Nil,
                            ops: List[KeyValueOperation] = Nil,
                            contentLock: Option[FullContentLock] = None): Unit =
    def stage(b: TransactionBuilder): Unit =
      b.update(kvp, None, contentLock, KeyRevision(k3, rev1) :: reqs, ins3 :: ops)
    val before = mkBuilder(); before.guardKeys(kvp, None, items); stage(before)
    intercept[ConflictingRequirements](buildPin(before))
    val after = mkBuilder(); stage(after); after.guardKeys(kvp, None, items)
    intercept[ConflictingRequirements](buildPin(after))

  test("a guard on an object the transaction updates folds into the update as shared items") {
    val u = folded(None, List(present(k1), absent(k2)))
    u.requirements.toSet shouldBe Set(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1), SharedDoesNotExist(k2))
    u.pinned shouldBe true
    val w = folded(Some(ord), List(present(k1)))
    w.requirements.toSet shouldBe Set(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1), WithinRange(k1, ord))
  }

  test("the fold adds WithinRange only when the update lacks an identical one") {
    val u = folded(Some(ord), List(present(k1)), reqs = List(WithinRange(k1, ord)))
    u.requirements.count(_ == WithinRange(k1, ord)) shouldBe 1
  }

  test("a present item covered by the update's KeyRevision at its revision is dropped") {
    folded(None, List(present(k1)), reqs = List(KeyRevision(k1, rev1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), KeyRevision(k1, rev1))
  }

  test("an absent item covered by the update's DoesNotExist is dropped") {
    folded(None, List(absent(k1)), reqs = List(DoesNotExist(k1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), DoesNotExist(k1))
  }

  test("Exists is upgraded to KeyRevision by a present item, MayExist to DoesNotExist by an absent one") {
    folded(None, List(present(k1)), reqs = List(Exists(k1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), KeyRevision(k1, rev1))
    folded(None, List(absent(k1)), reqs = List(MayExist(k1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), DoesNotExist(k1))
  }

  test("MayExist is upgraded to KeyRevision by a present item") {
    folded(None, List(present(k1)), reqs = List(MayExist(k1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), KeyRevision(k1, rev1))
  }

  test("an upgraded requirement on a written key makes the update a pin") {
    val b = mkBuilder()
    b.update(kvp, None, None, List(Exists(k1)), List(ins1))
    b.guardKeys(kvp, None, List(present(k1)))
    val u = kvUpdateOf(buildPin(b)._1)
    u.requirements shouldBe List(KeyRevision(k1, rev1))
    u.pinned shouldBe true
  }

  test("a guard item the update's requirement on its key contradicts throws ConflictingRequirements") {
    foldConflicts(List(present(k1)), reqs = List(DoesNotExist(k1)))
    foldConflicts(List(present(k1, rev2)), reqs = List(KeyRevision(k1, rev1)))
    foldConflicts(List(absent(k1)), reqs = List(Exists(k1)))
    foldConflicts(List(absent(k1)), reqs = List(KeyRevision(k1, rev1)))
  }

  test("a content lock covers the guard's items, which are dropped") {
    val lock = Some(FullContentLock(List(KeyRevision(k1, rev1), KeyRevision(k3, rev1))))
    for guardFirst <- List(true, false) do
      val b = mkBuilder(); b.replaySafe("test")
      if guardFirst then b.guardKeys(kvp, Some(ord), List(present(k1), absent(k2)))
      b.update(kvp, Some(rev1), lock, Nil, List(Delete(k1)))
      if !guardFirst then b.guardKeys(kvp, Some(ord), List(present(k1), absent(k2)))
      val txd = buildPin(b)._1
      guardsOf(txd) shouldBe Nil
      kvUpdateOf(txd).requirements shouldBe Nil
  }

  test("a guard item a content lock contradicts throws ConflictingRequirements") {
    val lock = Some(FullContentLock(List(KeyRevision(k1, rev1), KeyRevision(k3, rev1))))
    foldConflicts(List(present(k1, rev2)), contentLock = lock)
    foldConflicts(List(absent(k1)), contentLock = lock)
    foldConflicts(List(present(k2)), contentLock = lock)
  }

  test("a guarded key the update writes, outside the content-lock case, throws ConflictingRequirements") {
    foldConflicts(List(absent(k1)), ops = List(ins1))
    foldConflicts(List(present(k1)), ops = List(Delete(k1)))
  }

  test("a shared item passed directly in update is refused on a key the operations write or another requirement names") {
    val b = mkBuilder()
    intercept[ConflictingRequirements]:
      b.update(kvp, None, None, List(KeyRevision(k3, rev1), SharedDoesNotExist(k1)), List(ins3, ins1))
    val c = mkBuilder()
    intercept[ConflictingRequirements]:
      c.update(kvp, None, None, List(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1), Exists(k1)), List(ins3))
    val d = mkBuilder()
    d.update(kvp, None, None, List(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1), WithinRange(k1, ord)),
      List(ins3))
    kvUpdateOf(buildPin(d)._1).requirements should contain (SharedKeyRevision(k1, rev1))
  }

  test("a guard beside a lock or a version bump of its object throws ConflictingRequirements") {
    val stage: List[TransactionBuilder => Unit] = List(
      _.exclusiveLockRevision(kvp, rev1),
      _.sharedLockRevision(kvp, rev1),
      _.bumpVersion(kvp, rev1))
    for s <- stage do
      val before = mkBuilder(); s(before)
      intercept[ConflictingRequirements](before.guardKeys(kvp, None, List(present(k1))))
      val after = mkBuilder(); after.guardKeys(kvp, None, List(present(k1)))
      intercept[ConflictingRequirements](s(after))
  }

  // A TKVL join's absorbed node: a content-locked update at a required revision plus a refcount change
  private def stageJoinedAway(b: TransactionBuilder): Unit =
    b.update(kvp, Some(rev1), Some(FullContentLock(List(KeyRevision(k1, rev1)))), Nil, Nil)
    b.setRefcount(kvp, rc1, rc2)

  test("a guard beside a refcount change folds away into the object's content-locked update, in either order") {
    for guardFirst <- List(true, false) do
      val b = mkBuilder()
      if guardFirst then b.guardKeys(kvp, Some(ord), List(present(k1), absent(k2)))
      stageJoinedAway(b)
      if !guardFirst then b.guardKeys(kvp, Some(ord), List(present(k1), absent(k2)))
      val (txd, _, _) = buildPin(b)
      guardsOf(txd) shouldBe Nil
      val kvu = kvUpdateOf(txd)
      kvu.requirements shouldBe Nil
      kvu.contentLock shouldBe Some(FullContentLock(List(KeyRevision(k1, rev1))))
  }

  test("a guard contradicting the content lock beside a refcount change throws ConflictingRequirements") {
    for (item, guardFirst) <- List(present(k1, rev2), absent(k1)).flatMap(i => List((i, true), (i, false))) do
      val b = mkBuilder()
      if guardFirst then b.guardKeys(kvp, None, List(item))
      stageJoinedAway(b)
      if !guardFirst then b.guardKeys(kvp, None, List(item))
      intercept[ConflictingRequirements](buildPin(b))
  }

  test("a guard beside a refcount change without a content-locked update throws ConflictingRequirements at build") {
    val stage: List[TransactionBuilder => Unit] = List(
      b => b.setRefcount(kvp, rc1, rc2),
      b => { pinnedUpdate(b); b.setRefcount(kvp, rc1, rc2) })
    for s <- stage; guardFirst <- List(true, false) do
      val b = mkBuilder(); b.replaySafe("test")
      if guardFirst then b.guardKeys(kvp, None, List(present(k1)))
      s(b)
      if !guardFirst then b.guardKeys(kvp, None, List(present(k1)))
      intercept[ConflictingRequirements](buildPin(b))
  }

  test("a guard on an object the transaction allocates throws ConflictingRequirements") {
    val before = mkBuilder(); before.addAllocatingObject(kvp)
    intercept[ConflictingRequirements](before.guardKeys(kvp, None, List(absent(k1))))
    val after = mkBuilder(); after.replaySafe("test"); after.guardKeys(kvp, None, List(absent(k1)))
    after.addAllocatingObject(kvp)
    intercept[ConflictingRequirements](buildPin(after))
  }

  test("a guard-only transaction is unpinned unless replay-safe") {
    val b = mkBuilder(); b.guardKeys(kvp, None, List(present(k1)))
    b.isEmpty shouldBe false
    b.allReferencedPoolIds shouldBe Set(kvp.poolId)
    intercept[UnpinnedTransaction](buildPin(b)).getMessage should include ("a SharedKeyGuard (a lock is not a pin)")
    val c = mkBuilder(); c.guardKeys(kvp, None, List(present(k1))); c.replaySafe("test")
    guardsOf(buildPin(c)._1) shouldBe List(SharedKeyGuard(kvp, None, List(present(k1))))
  }

  test("a direct shared item identical to a guard's item is kept once") {
    folded(None, List(present(k1)), reqs = List(SharedKeyRevision(k1, rev1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1))
    folded(None, List(present(k1)), reqs = List(SharedKeyRevision(k1, rev1)))
      .requirements.count(_ == SharedKeyRevision(k1, rev1)) shouldBe 1
    folded(None, List(absent(k1)), reqs = List(SharedDoesNotExist(k1))).requirements.toSet shouldBe
      Set(KeyRevision(k3, rev1), SharedDoesNotExist(k1))
    folded(None, List(absent(k1)), reqs = List(SharedDoesNotExist(k1)))
      .requirements.count(_ == SharedDoesNotExist(k1)) shouldBe 1
  }

  test("a guard item contradicting a direct shared item throws ConflictingRequirements") {
    foldConflicts(List(present(k1, rev1)), reqs = List(SharedKeyRevision(k1, rev2)))
    foldConflicts(List(absent(k1)), reqs = List(SharedKeyRevision(k1, rev1)))
    foldConflicts(List(present(k1)), reqs = List(SharedDoesNotExist(k1)))
  }

  // The builder matches a guard's object by id, not by pointer: a pointer to the same object may be a
  // DataObjectPointer or carry another store pointer, and is still the same object
  private val kvpAlt = KeyValueObjectPointer(kvp.id, kvp.poolId, Array[Byte](7))
  private val kvpAsData = DataObjectPointer(kvp.id, kvp.poolId, Array[Byte](7))

  test("a guard beside a lock or a version bump through another pointer to its object throws ConflictingRequirements") {
    val stage: List[TransactionBuilder => Unit] = List(
      _.exclusiveLockRevision(kvpAlt, rev1),
      _.sharedLockRevision(kvpAlt, rev1),
      _.bumpVersion(kvpAlt, rev1),
      _.exclusiveLockRevision(kvpAsData, rev1),
      _.sharedLockRevision(kvpAsData, rev1),
      _.bumpVersion(kvpAsData, rev1))
    for s <- stage do
      val before = mkBuilder(); s(before)
      intercept[ConflictingRequirements](before.guardKeys(kvp, None, List(present(k1))))
      val after = mkBuilder(); after.guardKeys(kvp, None, List(present(k1)))
      intercept[ConflictingRequirements](s(after))
  }

  test("a guard beside a DataObject write through another pointer to its object throws ConflictingRequirements") {
    val before = mkBuilder(); before.overwrite(kvpAsData, rev1, DataBuffer(Array[Byte](1)))
    intercept[ConflictingRequirements](before.guardKeys(kvp, None, List(present(k1))))
    val after = mkBuilder(); after.guardKeys(kvp, None, List(present(k1)))
    after.overwrite(kvpAsData, rev1, DataBuffer(Array[Byte](1)))
    intercept[ConflictingRequirements](buildPin(after))
  }

  test("guards and an update through different pointers to one object merge and fold by object id") {
    val b = mkBuilder(); b.replaySafe("test")
    b.guardKeys(kvp, None, List(present(k1)))
    b.guardKeys(kvpAlt, None, List(absent(k2)))
    val gs = guardsOf(buildPin(b)._1)
    gs.size shouldBe 1
    gs.head.items.toSet shouldBe Set(present(k1), absent(k2))
    val c = mkBuilder(); c.guardKeys(kvp, None, List(present(k1)))
    intercept[ConflictingRequirements](c.guardKeys(kvpAlt, None, List(present(k1, rev2))))
    for guardFirst <- List(true, false) do
      val d = mkBuilder()
      if guardFirst then d.guardKeys(kvpAlt, None, List(present(k1)))
      pinnedUpdate(d)
      if !guardFirst then d.guardKeys(kvpAlt, None, List(present(k1)))
      val txd = buildPin(d)._1
      guardsOf(txd) shouldBe Nil
      kvUpdateOf(txd).requirements.toSet shouldBe Set(KeyRevision(k3, rev1), SharedKeyRevision(k1, rev1))
  }

  test("a guard beside a refcount change or an allocation through another pointer to its object is refused") {
    for guardFirst <- List(true, false) do
      val b = mkBuilder(); b.replaySafe("test")
      if guardFirst then b.guardKeys(kvp, None, List(present(k1)))
      b.setRefcount(kvpAlt, rc1, rc2)
      if !guardFirst then b.guardKeys(kvp, None, List(present(k1)))
      intercept[ConflictingRequirements](buildPin(b))
    val before = mkBuilder(); before.addAllocatingObject(kvpAlt)
    intercept[ConflictingRequirements](before.guardKeys(kvp, None, List(absent(k1))))
    val after = mkBuilder(); after.replaySafe("test"); after.guardKeys(kvp, None, List(absent(k1)))
    after.addAllocatingObject(kvpAlt)
    intercept[ConflictingRequirements](buildPin(after))
  }

  test("a guard beside a refcount change through another pointer folds away into the content-locked update") {
    val b = mkBuilder()
    b.guardKeys(kvpAlt, None, List(present(k1)))
    stageJoinedAway(b)
    val txd = buildPin(b)._1
    guardsOf(txd) shouldBe Nil
    kvUpdateOf(txd).requirements shouldBe Nil
  }
}

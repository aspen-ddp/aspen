package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{ReadLocks, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectRefcount, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import scala.concurrent.Future

class RepairProofsSuite extends IntegrationTestSuite:

  private val k0 = Key(Array[Byte](0))
  private val k1 = Key(Array[Byte](1))

  private def kvObject(): Future[KeyValueObjectPointer] =
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(k0 -> Value(Array[Byte](0))))
               yield p
      _ <- net.waitForTransactionsToComplete()
    yield ptr

  private def insert(ptr: KeyValueObjectPointer, key: Key): Future[Unit] =
    for
      _ <- client.transactUntilSuccessful: tx =>
             tx.replaySafe("test")
             client.read(ptr).map: kvos =>
               tx.update(ptr, None, None, List(io.github.aspen_ddp.aspen.client.TestTransactions.keyCheck(kvos, key)), List(Insert(key, Array[Byte](9))))
      _ <- net.waitForTransactionsToComplete()
    yield ()

  test("a key proof commits when the key is still at the revision the read saw"):
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      proven <- RepairProofs.proveKey(client, ptr, k0, Some(read.contents(k0).revision))
      _ <- net.waitForTransactionsToComplete()
      after <- client.read(ptr)
    yield
      proven shouldBe true
      after.contents.keySet shouldBe Set(k0)
      after.contents(k0).revision shouldBe read.contents(k0).revision

  test("a key proof aborts when the key changed since the read"):
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      _ <- insert(ptr, k0)
      proven <- RepairProofs.proveKey(client, ptr, k0, Some(read.contents(k0).revision))
    yield
      proven shouldBe false

  test("a key proof of an absent key commits while it is absent and aborts once it exists"):
    for
      ptr <- kvObject()
      absent <- RepairProofs.proveKey(client, ptr, k1, None)
      _ <- net.waitForTransactionsToComplete()
      _ <- insert(ptr, k1)
      present <- RepairProofs.proveKey(client, ptr, k1, None)
    yield
      absent shouldBe true
      present shouldBe false

  test("an object-level proof commits on an unchanged object and aborts after an object-level change"):
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      unchanged <- RepairProofs.proveObjectLevel(client, read)
      _ <- net.waitForTransactionsToComplete()
      fresh <- client.read(ptr)
      // An object-level change moves the revision
      _ <- client.transactUntilSuccessful: tx =>
             tx.update(ptr, Some(fresh.revision), None, Nil, List(Insert(k1, Array[Byte](9))))
             Future.unit
      _ <- net.waitForTransactionsToComplete()
      changed <- RepairProofs.proveObjectLevel(client, fresh)
    yield
      unchanged shouldBe true
      changed shouldBe false

  test("a DataObject's object-level proof commits on an unchanged object and aborts after a data write"):
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
               yield p
      _ <- net.waitForTransactionsToComplete()
      read <- client.read(ptr)
      unchanged <- RepairProofs.proveObjectLevel(client, read)
      _ <- net.waitForTransactionsToComplete()
      after <- client.read(ptr)
      // A data write leaves the refcount as it was: only the revision shows it
      _ <- client.transactUntilSuccessful: tx =>
             tx.overwrite(ptr, read.revision, DataBuffer(Array[Byte](2)))
             Future.unit
      _ <- net.waitForTransactionsToComplete()
      changed <- RepairProofs.proveObjectLevel(client, read)
    yield
      unchanged shouldBe true
      after.revision shouldBe read.revision
      after.refcount shouldBe read.refcount
      after.data.getByteArray.toSeq shouldBe Seq[Byte](1)
      changed shouldBe false

  test("an object-level proof aborts after a refcount change, which moves no revision"):
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               for
                 pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                 p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
               yield p
      _ <- net.waitForTransactionsToComplete()
      read <- client.read(ptr)
      _ <- client.transactUntilSuccessful: tx =>
             tx.setRefcount(ptr, read.refcount, read.refcount.increment())
             Future.unit
      _ <- net.waitForTransactionsToComplete()
      after <- client.read(ptr)
      stale <- RepairProofs.proveObjectLevel(client, read)
    yield
      after.revision shouldBe read.revision
      stale shouldBe false

  private def errorKey(i: Int, objectId: io.github.aspen_ddp.aspen.common.objects.ObjectId): Key =
    val bb = java.nio.ByteBuffer.allocate(17)
    bb.put(i.toByte).putLong(objectId.uuid.getMostSignificantBits).putLong(objectId.uuid.getLeastSignificantBits)
    Key(bb.array())

  /** Whether the pool's errorTree marks store `i` for `objectId` */
  private def marked(i: Int, objectId: io.github.aspen_ddp.aspen.common.objects.ObjectId): Future[Boolean] =
    client.getStoragePool(PoolId.BootstrapPoolId).flatMap(_.errorTree.get(errorKey(i, objectId))).map(_.isDefined)

  /** Deletes store `i`'s errorTree entry for `objectId`, if any: the test network's stores can miss the allocation */
  private def unmark(i: Int, objectId: io.github.aspen_ddp.aspen.common.objects.ObjectId): Future[Unit] =
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      present <- pool.errorTree.get(errorKey(i, objectId))
      _ <- if present.isEmpty then Future.unit
           else
             val tx = client.newRepairTransaction()
             pool.errorTree.delete(errorKey(i, objectId))(using tx).flatMap(_ => tx.commit()).map(_ => ())
      _ <- net.waitForTransactionsToComplete()
    yield ()

  test("an object-level proof changes no content, so a store that misses it is not marked"):
    val s2 = net.storeId2
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      _ <- unmark(2, ptr.id)
      markedBefore <- marked(2, ptr.id)
      _ = markedBefore shouldBe false
      _ = net.unreachableStores = Set(s2)
      _ = net.dropTxMessage = m => m.to == s2
      proven <- RepairProofs.proveObjectLevel(client, read)
      _ <- net.waitForTransactionsToComplete()
      _ = net.dropTxMessage = _ => false
      _ = net.unreachableStores = Set()
      after <- client.read(ptr)
      isMarked <- marked(2, ptr.id)
    yield
      proven shouldBe true
      after.revision shouldBe read.revision
      after.refcount shouldBe read.refcount
      after.contents.keySet shouldBe read.contents.keySet
      isMarked shouldBe false

  // Repair 13.3 question 4: a repair that read an object before a delete set its refcount to zero proves from that
  // read. Every requirement on a refcount-0 or missing object fails (MissingObject), so each kind of proof aborts, and
  // none brings the object back
  test("every proof from a read taken before the object's deletion aborts, and the object stays deleted"):
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      _ <- client.transactUntilSuccessful: tx =>
             tx.setRefcount(ptr, read.refcount, read.refcount.setCount(0))
             Future.unit
      _ <- net.waitForTransactionsToComplete()
      presentKey <- RepairProofs.proveKey(client, ptr, k0, Some(read.contents(k0).revision))
      absentKey <- RepairProofs.proveKey(client, ptr, k1, None)
      objectLevel <- RepairProofs.proveObjectLevel(client, read)
      _ <- net.waitForTransactionsToComplete()
      after <- client.read(ptr).failed
    yield
      presentKey shouldBe false
      absentKey shouldBe false
      objectLevel shouldBe false
      after match
        case io: io.github.aspen_ddp.aspen.client.InvalidObject => io.provesDeletion shouldBe true
        case other => fail(s"the read after the proofs ended $other, not a proven deletion")

  private val k2 = Key(Array[Byte](2))

  private def kvObject3(): Future[KeyValueObjectPointer] =
    for
      ptr <- kvObject()
      _ <- insert(ptr, k1)
      _ <- insert(ptr, k2)
    yield ptr

  /** Ids of the transactions whose prepares the stores saw while `f` ran */
  private def observedTxIds[T](f: => Future[T]): Future[(T, Set[io.github.aspen_ddp.aspen.common.transaction.TransactionId])] =
    val seen = java.util.concurrent.ConcurrentHashMap.newKeySet[io.github.aspen_ddp.aspen.common.transaction.TransactionId]()
    net.dropTxMessage = m =>
      seen.add(m.transactionId)
      false
    f.flatMap(r => net.waitForTransactionsToComplete().map(_ => r)).map: r =>
      net.dropTxMessage = _ => false
      (r, scala.jdk.CollectionConverters.SetHasAsScala(seen).asScala.toSet)

  test("proveHeld proves every deferred key in one transaction under the given id"):
    val ids = HeldProofIds.fresh()
    for
      ptr <- kvObject3()
      read <- client.read(ptr)
      (locks, seen) <- observedTxIds(RepairProofs.proveHeld(client, read, Set(k0, k1, k2), false, ids))
    yield
      locks shouldBe ReadLocks(Set(k0, k1, k2), false)
      seen shouldBe Set(ids.keys)

  test("proveHeld proves nothing for the keys when one key changed after the read"):
    val ids = HeldProofIds.fresh()
    for
      ptr <- kvObject3()
      read <- client.read(ptr)
      _ <- insert(ptr, k1)
      _ <- net.waitForTransactionsToComplete()
      locks <- RepairProofs.proveHeld(client, read, Set(k0, k1, k2), false, ids)
    yield
      locks shouldBe ReadLocks(Set(), false)

  test("proveHeld proves the object level under its own id"):
    val ids = HeldProofIds.fresh()
    for
      ptr <- kvObject3()
      read <- client.read(ptr)
      (locks, seen) <- observedTxIds(RepairProofs.proveHeld(client, read, Set(k0), true, ids))
    yield
      locks shouldBe ReadLocks(Set(k0), true)
      seen shouldBe ids.all

  test("proveHeld with no keys runs only the object-level proof, and rejects keys of a DataObject read"):
    val ids = HeldProofIds.fresh()
    for
      ptr <- kvObject()
      read <- client.read(ptr)
      (locks, seen) <- observedTxIds(RepairProofs.proveHeld(client, read, Set(), true, ids))
      dptr <- client.transactUntilSuccessful: tx =>
                given Transaction = tx
                tx.replaySafe("test")
                for
                  pool <- client.getStoragePool(PoolId.BootstrapPoolId)
                  p <- new PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](1)))
                yield p
      _ <- net.waitForTransactionsToComplete()
      dread <- client.read(dptr)
    yield
      locks shouldBe ReadLocks(Set(), true)
      seen shouldBe Set(ids.objectLevel)
      an[IllegalArgumentException] should be thrownBy RepairProofs.proveHeld(client, dread, Set(k0), false, ids)

  test("proof transactions that change nothing disable missed-update tracking"):
    Future.successful:
      RepairProofs.newProofTransaction(client).missedUpdateTrackingEnabled shouldBe false

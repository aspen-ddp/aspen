package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.{StoragePool, Transaction}
import io.github.aspen_ddp.aspen.client.internal.MetadataTree
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.network.{TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.objects.{FullObject, Key, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.{ExclusiveRevisionLock, TransactionDescription, TransactionId}

import java.util.UUID
import java.util.concurrent.{CancellationException, ConcurrentLinkedQueue}
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** DeletionFinalizationAction's removal of a deleted object's allocation tree entry, in batches with others */
class DeletionFinalizationActionSuite extends IntegrationTestSuite:

  private def allocate(): Future[KeyValueObjectPointer] =
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      client.getStoragePool(Radicle.poolId).flatMap: pool =>
        new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))))

  /** Pointers to objects that do not exist: all an action needs of its object is the entry */
  private def pointers(count: Int, poolId: PoolId = Radicle.poolId): List[KeyValueObjectPointer] =
    List.fill(count)(new KeyValueObjectPointer(ObjectId(UUID.randomUUID()), poolId, Array[Byte]()))

  private def key(ptr: KeyValueObjectPointer): Key = Key(ptr.id.toBytes)

  private def record(keys: List[Key], valueSize: Int = 40): Future[Unit] =
    for
      pool <- client.getStoragePool(Radicle.poolId)
      _ <- client.transactUntilSuccessful: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        pool.allocationTree.prepareUpdates(keys.map(k => TKVLInsert(k, Value(new Array[Byte](valueSize)))), Nil)
      _ <- waitForTransactionsToComplete()
    yield ()

  private def action(ptr: KeyValueObjectPointer): DeletionFinalizationAction =
    new DeletionFinalizationAction(client, txdFor(ptr), ptr)

  private def started(ptr: KeyValueObjectPointer): DeletionFinalizationAction =
    val a = action(ptr)
    a.execute()
    a

  /** Runs an action for each of `ptrs`, all at once */
  private def removeAll(ptrs: List[KeyValueObjectPointer]): Future[Unit] =
    for
      _ <- allComplete(ptrs.map(started))
      _ <- waitForTransactionsToComplete()
    yield ()

  private def allComplete(actions: List[DeletionFinalizationAction]): Future[Unit] =
    within(60.seconds, "the actions")(Future.sequence(actions.map(_.complete)).map(_ => ()))

  private def failure(a: DeletionFinalizationAction): Future[Throwable] =
    within(60.seconds, "the cancelled action")(a.complete.failed)

  private def txdFor(ptr: KeyValueObjectPointer): TransactionDescription =
    TransactionDescription(
      transactionId = TransactionId(UUID.randomUUID()),
      startTimestamp = HLCTimestamp.now,
      primaryObject = ptr,
      designatedLeaderUID = 0.toByte,
      requirements = List(ExclusiveRevisionLock(ptr, ObjectRevision(TransactionId(UUID.randomUUID())))),
      finalizationActions = Nil,
      primaryObjectIDA = net.ida,
      poolIDAMap = Map(ptr.poolId -> net.ida))

  /** Those of `keys` that the bootstrap pool's allocation tree holds */
  private def held(keys: List[Key]): Future[Set[Key]] =
    for
      pool <- client.getStoragePool(Radicle.poolId)
      found <- Future.sequence(keys.map(k => pool.allocationTree.get(k).map(k -> _)))
    yield found.collect { case (k, Some(_)) => k }.toSet

  /** The tree's node that holds `k` */
  private def nodeOf(pool: StoragePool, k: Key): Future[ObjectId] =
    pool.allocationTree.getContainingNode(k).map(n => ObjectId(n.get.nodeUUID))

  private def updating(audit: PinAudit, node: ObjectId): Int =
    audit.built.count(_.description.allReferencedObjectsSet.exists(_.id == node))

  private def waitUntil(what: String)(done: => Boolean): Future[Unit] =
    def loop(): Future[Unit] =
      if done then Future.unit
      else client.after(1.millis).flatMap(_ => loop())
    within(60.seconds, what)(loop())

  /** Holds back the client's prepares of the first transaction that updates `node`, until `release` */
  private class HeldTransaction(node: ObjectId):
    private val messages = new ConcurrentLinkedQueue[TxMessage]()
    @volatile private var target: Option[TransactionId] = None

    net.dropTxMessage = (m: TxMessage) => m match
      case p: TxPrepare if p.fromClient && p.txd.allReferencedObjectsSet.exists(_.id == node) &&
                           target.forall(_ == p.transactionId) =>
        target = Some(p.transactionId)
        messages.add(p)
        true
      case _ => false

    def isHeld: Boolean = messages.size == net.ida.width

    def release(): Unit =
      net.dropTxMessage = _ => false
      messages.forEach(m => net.deliverTransactionMessage(m))

  atest("a burst of removals takes far fewer transactions than entries and leaves none"):
    val ptrs = pointers(200)
    val kept = pointers(20).map(key)
    for
      _ <- record(ptrs.map(key) ::: kept)
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, kept.head)
      audit = new PinAudit(client)
      _ <- removeAll(ptrs)
      _ = audit.stop()
      after <- held(ptrs.map(key) ::: kept)
    yield
      after should be (kept.toSet)
      // One for the first entry and ceil(199 / 64) for the rest, unless one is retried
      updating(audit, node) should (be >= 4 and be <= 20)
      audit.unpinned shouldBe empty

  atest("deleting many objects at once leaves none of them in the tree"):
    for
      ptrs <- Future.sequence(List.fill(20)(allocate()))
      _ <- waitForTransactionsToComplete()
      before <- held(ptrs.map(key))
      _ <- Future.sequence(ptrs.map: ptr =>
        client.transactUntilSuccessful: tx =>
          client.read(ptr).map(s => tx.setRefcount(ptr, s.refcount, s.refcount.setCount(0))))
      _ <- waitForTransactionsToComplete()
      after <- held(ptrs.map(key))
    yield
      before should be (ptrs.map(key).toSet)
      after shouldBe empty

  atest("a batch that empties a node leaves the tree as single removals do"):
    // Keys that sort together, apart from those of the bootstrap objects: the nodes in their midst hold no others
    val ptrs = (1 to 100).toList.map: i =>
      new KeyValueObjectPointer(ObjectId(new UUID(-1, i)), Radicle.poolId, Array[Byte]())
    val byKey = ptrs.map(p => key(p) -> p).toMap
    def leaves(pool: StoragePool): Future[Int] =
      var count = 0
      pool.allocationTree.foreachNode: (tier, _) =>
        if tier == 0 then count += 1
        Future.unit
      .map(_ => count)
    def keysByNode(pool: StoragePool): Future[List[List[Key]]] =
      var found = List[(ObjectId, Key)]()
      pool.allocationTree.foreach: (node, k, _) =>
        found = (node.pointer.id, k) :: found
        Future.unit
      .map: _ =>
        val inOrder = found.reverse
        inOrder.map(_._1).distinct.map(id => inOrder.collect { case (`id`, k) => k })
    for
      // A node left with one such entry is small enough for its removal to read it whole (TieredKeyValueList.SmallNode)
      _ <- record(ptrs.map(key), valueSize = 48 * 1024)
      pool <- client.getStoragePool(Radicle.poolId)
      nodes <- keysByNode(pool)
      candidates = nodes.filter(ks => ks.size > 1 && ks.forall(byKey.contains))
      // An emptied node absorbs the one after it
      (batched, single) = (candidates(0), candidates(2))
      batchedNode <- nodeOf(pool, batched.head)
      before <- leaves(pool)
      audit = new PinAudit(client)
      _ <- removeAll(batched.map(byKey))
      _ = audit.stop()
      afterBatch <- leaves(pool)
      _ <- single.foldLeft(Future.unit)((previous, k) => previous.flatMap(_ => allComplete(List(started(byKey(k))))))
      _ <- waitForTransactionsToComplete()
      afterSingles <- leaves(pool)
      left <- held(ptrs.map(key))
    yield
      candidates.size should be > 3
      updating(audit, batchedNode) should be < batched.size
      afterBatch should be (before - 1)
      afterSingles should be (before - 2)
      left should be (byKey.keySet -- batched -- single)

  // The batcher's grouping can be out of date by the time a batch commits
  atest("a batch whose keys are in several nodes removes them all"):
    val keys = pointers(24).map(key)
    for
      _ <- record(keys, valueSize = 128 * 1024)
      pool <- client.getStoragePool(Radicle.poolId)
      nodes <- Future.sequence(keys.map(nodeOf(pool, _)))
      (removed, kept) = keys.zipWithIndex.partition(_._2 % 2 == 0)
      _ <- DeletionFinalizationAction.remove(client, pool.allocationTree, removed.map(_._1))
      _ <- waitForTransactionsToComplete()
      after <- held(keys)
    yield
      nodes.distinct.size should be > 1
      after should be (kept.map(_._1).toSet)

  // A node of 64 KiB or less is read whole; this many entries make it larger
  atest("a lone removal from a large allocation tree node does not read it whole"):
    val filler = pointers(1500).map(key)
    val ptrs = pointers(3)
    var whole = Set[ObjectId]()
    for
      _ <- record(filler ::: ptrs.map(key))
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, filler.head)
      _ = net.observeRead = r => if r.readType == FullObject() then net.synchronized { whole += r.objectPointer.id }
      _ <- ptrs.foldLeft(Future.unit)((previous, p) => previous.flatMap(_ => removeAll(List(p))))
      _ = net.observeRead = _ => ()
      after <- held(ptrs.map(key) ::: filler.take(20))
    yield
      whole should not contain node
      after should be (filler.take(20).toSet)

  atest("removing entries the tree does not hold completes without a transaction"):
    val ptrs = pointers(30)
    val present = pointers(1).map(key)
    for
      _ <- record(present)
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, present.head)
      audit = new PinAudit(client)
      _ <- removeAll(ptrs)
      _ = audit.stop()
      after <- held(present)
    yield
      updating(audit, node) should be (0)
      after should be (present.toSet)

  atest("an action completes only once its batch commits, and those that wait meanwhile share the next"):
    val first :: cancelled :: others = pointers(12): @unchecked
    for
      _ <- record((first :: cancelled :: others).map(key))
      pool <- client.getStoragePool(Radicle.poolId)
      poolPtr <- client.getStoragePoolPointer(Radicle.poolId)
      node <- nodeOf(pool, key(first))
      audit = new PinAudit(client)
      transaction = new HeldTransaction(node)
      running = started(first)
      _ <- waitUntil("the first batch's prepares")(transaction.isHeld)
      // The batcher groups an entry it is handed, which reads the pool object that holds the tree's root
      grouped = new java.util.concurrent.atomic.AtomicBoolean(false)
      _ = net.observeRead = r => if r.objectPointer.id == poolPtr.id then grouped.set(true)
      waiting = started(cancelled)
      _ <- waitUntil("the second entry's grouping")(grouped.get)
      _ = net.observeRead = _ => ()
      _ = waiting.cancel()
      _ = running.cancel()
      cause <- failure(waiting)
      next = others.map(started)
      _ <- client.after(20.millis)
      early = (running :: next).filter(_.complete.isCompleted)
      transactions = updating(audit, node)
      _ = transaction.release()
      _ <- allComplete(running :: next)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- held((first :: cancelled :: others).map(key))
    yield
      cause shouldBe a [CancellationException]
      early shouldBe empty
      transactions should be (1)
      // More than one only if one was retried: the others all waited for the held one
      updating(audit, node) should (be >= 2 and be <= 5)
      after should be (Set(key(cancelled)))

  // Not an atest: finalizers wait on the timers of the client, so after its shutdown transactions may never be forgotten
  test("no batch starts once the client is shut down"):
    val List(first, second) = pointers(2): @unchecked
    for
      _ <- record(List(first, second).map(key))
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, key(first))
      audit = new PinAudit(client)
      transaction = new HeldTransaction(node)
      running = started(first)
      _ <- waitUntil("the first batch's prepares")(transaction.isHeld)
      waiting = started(second)
      _ <- client.after(20.millis)
      _ = client.shutdown()
      _ = transaction.release()
      _ <- running.complete
      // Time, in steps of the executor, for the batch that should not start
      _ <- (1 to 1000).foldLeft(Future.unit)((previous, _) => previous.map(_ => handleEvents()))
      _ = audit.stop()
    yield
      updating(audit, node) should be (1)
      waiting.complete.isCompleted should be (false)

  atest("an action cancelled before its entry reaches the batcher fails and removes nothing"):
    val List(before, during) = pointers(2): @unchecked
    for
      _ <- record(List(before, during).map(key))
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, key(before))
      audit = new PinAudit(client)
      neverRun = action(before)
      _ = neverRun.cancel()
      _ = neverRun.execute()
      // The pool is cached, but its Future's callbacks run after this step: the entry is not handed over yet
      running = started(during)
      _ = running.cancel()
      causes <- Future.sequence(List(neverRun, running).map(failure))
      _ <- client.after(20.millis)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- held(List(before, during).map(key))
    yield
      causes.foreach(_ shouldBe a [CancellationException])
      updating(audit, node) should be (0)
      after should be (Set(key(before), key(during)))

  atest("an action waits for a pool that cannot be found yet, unless it is cancelled"):
    val poolId = PoolId(UUID.randomUUID())
    val List(removed, cancelled) = pointers(2, poolId): @unchecked
    for
      _ <- record(List(removed, cancelled).map(key))
      running = started(removed)
      dropped = started(cancelled)
      lookup <- client.getStoragePool(poolId).failed
      _ = dropped.cancel()
      cause <- failure(dropped)
      early = running.complete.isCompleted
      // The pool now exists: another name of the bootstrap pool, with its allocation tree
      poolPtr <- client.getStoragePoolPointer(Radicle.poolId)
      _ <- client.transactUntilSuccessful: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        new MetadataTree(client, radicle, Radicle.StoragePoolsTreeKey).preparePut(poolId.uuid, poolPtr)
      _ <- allComplete(List(running))
      _ <- waitForTransactionsToComplete()
      after <- held(List(removed, cancelled).map(key))
    yield
      lookup shouldBe a [NoSuchElementException]
      cause shouldBe a [CancellationException]
      early should be (false)
      after should be (Set(key(cancelled)))

  atest("an aborted batch is tried again until its entries are gone"):
    val List(ptr, kept) = pointers(2): @unchecked
    for
      _ <- record(List(ptr, kept).map(key))
      pool <- client.getStoragePool(Radicle.poolId)
      node <- nodeOf(pool, key(ptr))
      audit = new PinAudit(client)
      transaction = new HeldTransaction(node)
      running = started(ptr)
      _ <- waitUntil("the batch's prepares")(transaction.isHeld)
      // Written again, so the held transaction's requirement on the entry fails
      _ <- client.transactUntilSuccessful: tx =>
        given Transaction = tx
        pool.allocationTree.set(key(ptr), Value(Array[Byte](1)))
      _ = transaction.release()
      _ <- allComplete(List(running))
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- held(List(ptr, kept).map(key))
    yield
      updating(audit, node) should be >= 3
      after should be (Set(key(kept)))

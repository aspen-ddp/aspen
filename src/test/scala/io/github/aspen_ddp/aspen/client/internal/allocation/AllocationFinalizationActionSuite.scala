package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.{HeldPrepares, IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.client.{ReadTimeout, StoragePool, Transaction}
import io.github.aspen_ddp.aspen.client.internal.pool.SimpleStoragePool
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.network.{TxMessage, TxPrepare, TxResolved}
import io.github.aspen_ddp.aspen.common.transaction.{ExclusiveRevisionLock, SharedRevisionLock, TransactionDescription, TransactionId}

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Random

/** AllocationFinalizationAction's allocation tree insert, in batches with others. Finalization actions run at least
  * once, possibly long after their transaction was finalized: a run must succeed whatever became of the object
  * meanwhile.
  */
class AllocationFinalizationActionSuite extends IntegrationTestSuite:

  private val reason = "cannot add the entry once the object is deleted: its revision lock fails"

  private def allocate(): Future[KeyValueObjectPointer] =
    for
      ptr <- client.transactUntilSuccessful: tx =>
               given Transaction = tx
               tx.replaySafe("test")
               client.getStoragePool(Radicle.poolId).flatMap: pool =>
                 new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))))
      _ <- waitForTransactionsToComplete()
    yield ptr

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

  private def run(ptr: KeyValueObjectPointer): Future[Unit] =
    val action = new AllocationFinalizationAction(client, txdFor(ptr), ptr)
    action.execute()
    for
      _ <- within(60.seconds, "the action")(action.complete)
      _ <- waitForTransactionsToComplete()
    yield ()

  private def entry(ptr: KeyValueObjectPointer): Future[Option[List[Byte]]] =
    for
      pool <- client.getStoragePool(ptr.poolId)
      vs <- pool.allocationTree.get(Key(ptr.id.toBytes))
    yield vs.map(_.value.bytes.toList)

  /** Removes the object's allocation tree entry, as if its AllocationFinalizationAction had not run yet */
  private def removeEntry(ptr: KeyValueObjectPointer): Future[Unit] =
    for
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             client.getStoragePool(ptr.poolId).flatMap(_.allocationTree.delete(Key(ptr.id.toBytes)))
      _ <- waitForTransactionsToComplete()
    yield ()

  private def key(ptr: KeyValueObjectPointer): Key = Key(ptr.id.toBytes)

  private def bootstrapPool: Future[StoragePool] = client.getStoragePool(Radicle.poolId)

  /** Live objects with no entry in the allocation tree, as if their actions had not run yet */
  private def unrecorded(count: Int): Future[List[KeyValueObjectPointer]] =
    for
      pool <- bootstrapPool
      ptrs <- client.transactUntilSuccessful(allocateIn(pool, count))
      _ <- waitForTransactionsToComplete()
      _ <- write(Nil, ptrs.map(key))
    yield ptrs

  private def allocateIn(pool: StoragePool, count: Int)(tx: Transaction): Future[List[KeyValueObjectPointer]] =
    given Transaction = tx
    tx.replaySafe("test")
    val allocator = new PoolObjectAllocator(client, pool)
    Future.sequence(List.fill(count)(allocator.allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))))))

  private def write(inserts: List[(Key, Array[Byte])], deletes: List[Key]): Future[Unit] =
    for
      pool <- bootstrapPool
      _ <- client.transactUntilSuccessful: tx =>
             given Transaction = tx
             tx.replaySafe("test")
             pool.allocationTree.prepareUpdates(inserts.map((k, v) => TKVLInsert(k, Value(v))), deletes)
      _ <- waitForTransactionsToComplete()
    yield ()

  private def delete(ptr: KeyValueObjectPointer): Future[Unit] =
    client.transactUntilSuccessful: tx =>
      client.read(ptr).map(s => tx.setRefcount(ptr, s.refcount, s.refcount.setCount(0)))

  private def started(ptr: KeyValueObjectPointer): AllocationFinalizationAction =
    val action = new AllocationFinalizationAction(client, txdFor(ptr), ptr)
    action.execute()
    action

  private def allComplete(actions: List[AllocationFinalizationAction]): Future[Unit] =
    within(60.seconds, "the actions")(Future.sequence(actions.map(_.complete)).map(_ => ()))

  /** Runs an action for each of `ptrs`, all at once */
  private def runAll(ptrs: List[KeyValueObjectPointer]): Future[Unit] =
    for
      _ <- allComplete(ptrs.map(started))
      _ <- waitForTransactionsToComplete()
    yield ()

  /** The whole tree, as the keys it holds and the values that are object pointers' */
  private def tree(): Future[Map[Key, List[Byte]]] =
    bootstrapPool.flatMap(_.allocationTree.foldLeft(Map[Key, List[Byte]]()): (found, contents) =>
      found ++ contents.view.mapValues(_.value.bytes.toList))

  private def entries(ptrs: List[KeyValueObjectPointer]): Map[Key, List[Byte]] =
    ptrs.map(p => key(p) -> p.toArray.toList).toMap

  /** The tier-0 nodes of the tree */
  private def leaves(): Future[List[KeyValueObjectPointer]] =
    var found = List[KeyValueObjectPointer]()
    for
      pool <- bootstrapPool
      _ <- pool.allocationTree.foreachNode: (tier, node) =>
             if tier == 0 then found = node :: found
             Future.unit
    yield found.reverse

  /** Leaves a few KiB of the tree's only node free, room for some 100 entries. Yields the keys written */
  private def fillNode(): Future[Set[Key]] =
    for
      pool <- bootstrapPool
      size <- pool.allocationTree.leafNodeSize
      // An entry takes up to 64 bytes beside its value
      (large, room) = (32 * 1024, size - 8 * 1024)
      sizes = room % (large + 64) :: List.fill(room / (large + 64))(large)
      filler = sizes.map(n => Key(UUID.randomUUID()) -> new Array[Byte](n))
      _ <- write(filler, Nil)
    yield filler.map(_._1).toSet

  private def locks(audit: PinAudit, ptr: KeyValueObjectPointer): Int =
    audit.built.count(_.description.requirements.exists:
      case SharedRevisionLock(p, _) => p.id == ptr.id
      case _ => false)

  /** Holds back the first transaction that records `ptr` */
  private def holdInsertOf(ptr: KeyValueObjectPointer): HeldPrepares =
    HeldPrepares(net)(_.txd.requirements.exists:
      case SharedRevisionLock(p, _) => p.id == ptr.id
      case _ => false)

  atest("a burst of inserts shares transactions, splits a full node, and records every object"):
    for
      ptrs <- unrecorded(250)
      _ <- fillNode()
      before <- leaves()
      audit = new PinAudit(client)
      _ <- runAll(ptrs)
      _ = audit.stop()
      after <- leaves()
      held <- tree()
    yield
      // One for the first entry and ceil(249 / 64) for the rest, unless some are retried
      audit.replaySafeWith(reason).size should (be >= 5 and be <= 30)
      before.size should be (1)
      after.size should be > 1
      entries(ptrs).toSet.diff(held.toSet) shouldBe empty
      audit.unpinned shouldBe empty

  // The node's entry is its own: the batch updates the node, so it cannot also lock it
  atest("a batch that updates or splits the tree node that one of its entries is for records it"):
    for
      List(node) <- leaves(): @unchecked
      _ <- removeEntry(node)
      _ <- run(node)
      alone <- entry(node)
      ptrs <- unrecorded(200)
      _ <- fillNode()
      List(full) <- leaves(): @unchecked
      _ <- removeEntry(node)
      pool <- bootstrapPool
      batch = (node :: ptrs).map(p => key(p) -> p)
      failed <- within(60.seconds, "the batch")(AllocationFinalizationAction.record(client, pool.allocationTree, batch,
                  5.seconds))
      _ <- waitForTransactionsToComplete()
      after <- leaves()
      held <- tree()
    yield
      alone should be (Some(node.toArray.toList))
      full should be (node)
      failed shouldBe empty
      after.size should be > 1
      entries(node :: ptrs).toSet.diff(held.toSet) shouldBe empty

  atest("a batch whose keys are in several nodes records them all"):
    for
      _ <- write(List.fill(24)(Key(UUID.randomUUID()) -> new Array[Byte](128 * 1024)), Nil)
      nodes <- leaves()
      // Tree nodes other than the first are allocated objects too, and may lie in one another
      _ <- write(Nil, nodes.map(key))
      ptrs <- unrecorded(30)
      _ <- runAll(nodes ::: ptrs)
      held <- tree()
    yield
      nodes.size should be > 1
      entries(nodes ::: ptrs).toSet.diff(held.toSet) shouldBe empty

  atest("an object deleted before its batch gets no entry, and the others are recorded"):
    for
      ptrs <- unrecorded(12)
      (deleted, live) = ptrs.splitAt(4)
      _ <- Future.sequence(deleted.map(delete))
      _ <- waitForTransactionsToComplete()
      audit = new PinAudit(client)
      _ <- runAll(ptrs)
      _ = audit.stop()
      held <- tree()
    yield
      held.view.filterKeys(ptrs.map(key).toSet).toMap should be (entries(live))
      deleted.map(locks(audit, _)).sum should be (0)

  atest("an object deleted during its batch gets no entry, and the others are recorded"):
    for
      ptrs <- unrecorded(12)
      victim = ptrs(5)
      audit = new PinAudit(client)
      transaction = holdInsertOf(victim)
      actions = ptrs.map(started)
      _ <- within(60.seconds, "the batch's prepares")(transaction.held)
      _ <- delete(victim)
      _ = transaction.release()
      _ <- allComplete(actions)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      held <- tree()
    yield
      held.view.filterKeys(ptrs.map(key).toSet).toMap should be (entries(ptrs.filterNot(_ == victim)))
      locks(audit, victim) should be (1)
      audit.unpinned shouldBe empty

  atest("an object updated during its batch fails the batch, and all its entries are recorded in the end"):
    for
      ptrs <- unrecorded(12)
      updated = ptrs(5)
      before <- client.read(updated)
      audit = new PinAudit(client)
      transaction = holdInsertOf(updated)
      actions = ptrs.map(started)
      _ <- within(60.seconds, "the batch's prepares")(transaction.held)
      tx = client.newTransaction()
      _ = tx.update(updated, Some(before.revision), None, Nil, List(Insert(Key(2), Array[Byte](2))))
      _ <- tx.commit()
      early = actions(5).complete.isCompleted
      _ = transaction.release()
      _ <- allComplete(actions)
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- client.read(updated)
      held <- tree()
    yield
      early should be (false)
      entries(ptrs).toSet.diff(held.toSet) shouldBe empty
      locks(audit, updated) should be >= 2
      audit.built.flatMap(_.description.requirements) should contain (SharedRevisionLock(updated, after.revision))

  // A read does not fail while the object's stores are silent or have yet to apply its allocation: it must not hold up
  // the others for as long. A loaded machine can time out other reads too, which are then tried again
  atest("an object whose metadata cannot be read waits alone, and is recorded once it can be"):
    for
      ptrs <- unrecorded(12)
      unreadable :: recorded :: others = ptrs: @unchecked
      _ <- run(recorded)
      pool <- bootstrapPool
      batcher = AllocationFinalizationAction.batcher(client, pool.poolId, pool.allocationTree, 300.millis)
      _ = net.readSilencedObjects = Set(unreadable.id, recorded.id)
      waiting = batcher.add(key(unreadable), unreadable)
      rest = (recorded :: others).map(p => batcher.add(key(p), p).complete)
      // The entry that is there needs no read of its object
      _ <- within(60.seconds, "the other entries")(Future.sequence(rest))
      early = waiting.complete.isCompleted
      during <- tree()
      failed <- AllocationFinalizationAction.record(client, pool.allocationTree,
                  List(unreadable, recorded).map(p => key(p) -> p), 50.millis)
      _ = net.readSilencedObjects = Set()
      _ <- within(60.seconds, "the entry that waited")(waiting.complete)
      _ <- waitForTransactionsToComplete()
      after <- tree()
    yield
      early should be (false)
      entries(recorded :: others).toSet.diff(during.toSet) shouldBe empty
      during.keySet should not contain key(unreadable)
      failed.keySet should be (Set(key(unreadable)))
      failed.values.foreach(_ shouldBe a [ReadTimeout])
      after.get(key(unreadable)) should be (Some(unreadable.toArray.toList))

  /** Records `ptrs`, of which only `inserted` can be read, holding the prepares of the transaction. Yields once they
    * are held. A loaded machine can time out that read too, and then no transaction is made: records again, with twice
    * the timeout
    */
  private def recordHeld(pool: StoragePool, ptrs: List[KeyValueObjectPointer], inserted: KeyValueObjectPointer,
                         timeout: FiniteDuration): Future[(HeldPrepares, Future[Map[Key, Throwable]])] =
    val transaction = holdInsertOf(inserted)
    val batch = AllocationFinalizationAction.record(client, pool.allocationTree, ptrs.map(p => key(p) -> p), timeout)
    Future.firstCompletedOf(List(transaction.held.map(_ => true), batch.map(_ => false))).flatMap: held =>
      if held then Future.successful((transaction, batch))
      else recordHeld(pool, ptrs, inserted, timeout * 2)

  // The look for the entries that are there is an untimed read of the tree: made after the commit, it would leave the
  // recorded entries pending for as long as the tree's pool is silent
  atest("once its transaction commits, a batch with an unreadable entry waits for no read of the tree"):
    for
      ptrs <- unrecorded(3)
      List(unreadable, recorded, inserted) = ptrs: @unchecked
      _ <- run(recorded)
      pool <- bootstrapPool
      List(node) <- leaves(): @unchecked
      _ = net.readSilencedObjects = Set(unreadable.id, recorded.id)
      (transaction, batch) <- within(60.seconds, "the batch's prepares"):
                                recordHeld(pool, ptrs, inserted, 500.millis)
      _ = net.readSilencedObjects = Set(unreadable.id, recorded.id, node.id)
      _ = transaction.release()
      failed <- within(60.seconds, "the batch")(batch)
      _ = net.readSilencedObjects = Set()
      _ <- waitForTransactionsToComplete()
      held <- tree()
    yield
      failed.keySet should be (Set(key(unreadable)))
      entries(List(recorded, inserted)).toSet.diff(held.toSet) shouldBe empty

  atest("entries already recorded are left alone, one with another value is overwritten"):
    for
      ptrs <- unrecorded(40)
      (present, rest) = ptrs.splitAt(30)
      _ <- write(present.map(p => key(p) -> p.toArray) ::: List(key(rest.head) -> Array[Byte](1)), Nil)
      pool <- bootstrapPool
      before <- pool.allocationTree.get(key(present.head))
      List(node) <- leaves(): @unchecked
      audit = new PinAudit(client)
      (failed, reads) <- net.countReads(AllocationFinalizationAction.record(client, pool.allocationTree,
                           ptrs.map(p => key(p) -> p), 5.seconds))
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- pool.allocationTree.get(key(present.head))
      held <- tree()
    yield
      failed shouldBe empty
      entries(ptrs).toSet.diff(held.toSet) shouldBe empty
      present.map(locks(audit, _)).sum should be (0)
      rest.map(locks(audit, _)) should be (rest.map(_ => 1))
      after.map(_.revision) should be (before.map(_.revision))
      reads.getOrElse(node.id, 0) should (be >= 1 and be <= 4)

  atest("a batch whose entries are all recorded or deleted makes no transaction"):
    for
      ptrs <- unrecorded(20)
      (present, deleted) = ptrs.splitAt(10)
      _ <- write(present.map(p => key(p) -> p.toArray), Nil)
      _ <- Future.sequence(deleted.map(delete))
      _ <- waitForTransactionsToComplete()
      audit = new PinAudit(client)
      _ <- runAll(ptrs)
      _ <- runAll(deleted)
      _ = audit.stop()
      held <- tree()
    yield
      audit.builtExceptMarks shouldBe empty
      held.view.filterKeys(ptrs.map(key).toSet).toMap should be (entries(present))

  // Through the actions that the transactions' own finalizers run. Objects are deleted at any point of their insert's
  // life: before its batch, during it and after it. The tree starts nearly full, so it splits on the way
  atest("randomized: concurrent allocations and deletions leave exactly the live objects in the tree"):
    val seed = 20270101L
    /** One of several that run at once: allocates a few objects, then deletes some of its own, and again */
    def worker(pool: StoragePool, rand: Random, rounds: Int, live: List[KeyValueObjectPointer])
    : Future[List[KeyValueObjectPointer]] =
      if rounds == 0 then Future.successful(live)
      else
        for
          allocated <- client.transactUntilSuccessful(allocateIn(pool, 1 + rand.nextInt(6)))
          _ <- (0 until rand.nextInt(20)).foldLeft(Future.unit)((previous, _) => previous.map(_ => handleEvents()))
          (deleted, kept) = (allocated ::: live).partition(_ => rand.nextInt(3) == 0)
          _ <- Future.sequence(deleted.map(delete))
          left <- worker(pool, rand, rounds - 1, kept)
        yield left
    for
      filler <- fillNode()
      pool <- bootstrapPool
      lives <- within(90.seconds, "the workers")(
                 Future.sequence((1 to 24).toList.map(i => worker(pool, new Random(seed + i), 6, Nil))))
      _ <- waitForTransactionsToComplete()
      nodes <- leaves()
      held <- tree()
    yield
      val stored = net.stores.flatMap(_.m.valuesIterator.filter(_.metadata.refcount.count > 0).map(_.objectId)).toSet
      withClue(s"seed $seed: "):
        nodes.size should be > 1
        lives.flatten.map(_.id).toSet.diff(stored) shouldBe empty
        entries(lives.flatten).toSet.diff(held.toSet) shouldBe empty
        (held.keySet -- filler) should be (stored.map(id => Key(id.toBytes)))

  // As the finalizers of two hosts do. Each StoragePool has batchers, a tree and caches of its own, so the two know
  // nothing of each other's batches and contend for the nodes. A leader's and a recovery driver's finalizer, on two
  // hosts, both record or remove one entry. The tree starts nearly full, so it splits on the way
  atest("randomized: two batchers of each kind on one tree leave exactly the live objects in it"):
    val seed = 20270102L
    /** What the finalizers do for one object: its insert and, once it is deleted, its removal */
    def finalizers(pools: List[StoragePool], ptr: KeyValueObjectPointer, deleted: Boolean, rand: Random): Future[Unit] =
      def pause(): Future[Unit] =
        (0 until rand.nextInt(20)).foldLeft(Future.unit)((previous, _) => previous.map(_ => handleEvents()))
      def onSome(add: StoragePool => AllocationTreeBatcher.Pending): Future[Unit] =
        val chosen = rand.nextInt(3) match
          case 2 => pools
          case one => List(pools(one))
        Future.sequence(chosen.map(add(_).complete)).map(_ => ())
      for
        _ <- pause()
        inserted = onSome(_.allocationTreeInserts.add(key(ptr), ptr))
        _ <- pause()
        _ <- if deleted then delete(ptr).flatMap(_ => onSome(_.allocationTreeRemovals.add(key(ptr), ())))
             else Future.unit
        _ <- inserted
      yield ()
    for
      ptrs <- unrecorded(200)
      // Entries of objects that are gone: only these batchers remove them, no finalizer of the client's
      gone = List.fill(60)(new KeyValueObjectPointer(ObjectId(UUID.randomUUID()), Radicle.poolId, Array[Byte]()))
      filler <- fillNode()
      _ <- write(gone.map(p => key(p) -> p.toArray), Nil)
      first <- bootstrapPool
      poolPtr <- client.getStoragePoolPointer(Radicle.poolId)
      second <- client.read(poolPtr).map(SimpleStoragePool(client, _))
      pools = List(first, second)
      rand = new Random(seed)
      (deleted, live) = ptrs.partition(_ => rand.nextInt(3) == 0)
      objects = ptrs.map(p => finalizers(pools, p, deleted.contains(p), new Random(rand.nextLong())))
      removals = gone.zipWithIndex.flatMap: (p, i) =>
        (if i % 3 == 2 then pools else List(pools(i % 3))).map(_.allocationTreeRemovals.add(key(p), ()).complete)
      _ <- within(90.seconds, "the entries")(Future.sequence(objects ::: removals))
      _ <- waitForTransactionsToComplete()
      nodes <- leaves()
      held <- tree()
    yield
      withClue(s"seed $seed: "):
        nodes.size should be > 1
        held.view.filterKeys((ptrs ::: gone).map(key).toSet).toMap should be (entries(live))
        filler.diff(held.keySet) shouldBe empty

  atest("an allocation FA run a second time after the first committed completes without change"):
    for
      ptr <- allocate()
      _ <- removeEntry(ptr)
      state <- client.read(ptr)
      audit = new PinAudit(client)
      _ <- run(ptr)
      first = audit.builtExceptMarks
      afterFirst <- entry(ptr)
      _ <- run(ptr)
      _ = audit.stop()
      afterSecond <- entry(ptr)
    yield
      afterFirst shouldBe Some(ptr.toArray.toList)
      first should not be empty
      audit.unpinned shouldBe empty
      audit.replaySafeWith(reason).size shouldBe first.size
      first.foreach(_.description.requirements should contain (SharedRevisionLock(ptr, state.revision)))
      // The entry is present with this value: the second run stages nothing
      audit.builtExceptMarks.size shouldBe first.size
      afterSecond shouldBe afterFirst

  atest("an allocation FA run after its object was updated completes"):
    for
      ptr <- allocate()
      _ <- removeEntry(ptr)
      before <- client.read(ptr)
      tx = client.newTransaction()
      _ = tx.update(ptr, Some(before.revision), None, Nil, List(Insert(Key(2), Array[Byte](2))))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      updated <- client.read(ptr)
      audit = new PinAudit(client)
      _ <- run(ptr)
      _ = audit.stop()
      after <- entry(ptr)
    yield
      after shouldBe Some(ptr.toArray.toList)
      audit.unpinned shouldBe empty
      audit.built.flatMap(_.description.requirements) should contain (SharedRevisionLock(ptr, updated.revision))

  // A run after the object's deletion: the read proves it deleted, so no entry is recorded and no orphan is left
  // (transaction-requirements 9.4). A run that reads it before the stores apply the allocation retries instead
  // (FrontendSuite "a read of an allocation voted for but not applied answers AllocationPending")
  atest("a run after the object's deletion records no entry"):
    for
      ptr <- allocate()
      _ <- removeEntry(ptr)
      before <- client.read(ptr)
      tx = client.newTransaction()
      _ = tx.setRefcount(ptr, before.refcount, before.refcount.setCount(0))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      audit = new PinAudit(client)
      _ <- run(ptr)
      _ = audit.stop()
      after <- entry(ptr)
    yield
      after shouldBe None
      audit.builtExceptMarks shouldBe empty

  // The allocating transaction's own action runs as soon as it resolves. Its stores have not applied the allocation
  // yet when it reads (here they never hear the outcome until the test delivers it): each answers AllocationPending,
  // which proves nothing, so the action retries and records nothing meanwhile. Taking the miss as a deletion would
  // skip the entry; recording it without a lock would leave an orphan on a later run (transaction-requirements 9.4)
  atest("the action retries until the stores apply the allocation, then records the entry under a lock"):
    @volatile var target: Option[TransactionId] = None
    val held = new java.util.concurrent.ConcurrentLinkedQueue[TxMessage]()
    net.dropTxMessage = (m: TxMessage) => m match
      case r: TxResolved if target.contains(r.transactionId) => held.add(r); true
      case _ => false
    val audit = new PinAudit(client)
    val tx = client.newTransaction()
    tx.replaySafe("test")
    target = Some(tx.id)
    def pumpFor(millis: Long): Future[Unit] =
      val until = System.nanoTime() + millis * 1000000
      def loop(): Future[Unit] =
        if System.nanoTime() > until then Future.unit
        else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
      loop()
    for
      pool <- client.getStoragePool(Radicle.poolId)
      ptr <- new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))))(using
               tx)
      _ <- tx.commit()
      _ <- pumpFor(300)
      during <- entry(ptr)
      _ = net.dropTxMessage = _ => false
      _ = held.forEach(m => net.deliverTransactionMessage(m))
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      after <- entry(ptr)
      state <- client.read(ptr)
    yield
      held should not be empty
      during shouldBe None
      after shouldBe Some(ptr.toArray.toList)
      audit.replaySafeWith(reason).flatMap(_.description.requirements) should contain (
        SharedRevisionLock(ptr, state.revision))

  // An object deleted straight after its allocation meets the action's SharedRevisionLock on it. The stores' votes on
  // the deletion wait for the lock's release instead of colliding with it (Tx.awaitableHolders), so the deletion
  // commits without an abort and a retry. Here the stores keep the lock until the test delivers its resolution
  atest("a deletion that meets the action's shared lock waits for it, then commits"):
    @volatile var target: Option[TransactionId] = None
    val held = new java.util.concurrent.ConcurrentLinkedQueue[TxMessage]()
    def pumpUntil(done: => Boolean, millis: Long): Future[Unit] =
      val until = System.nanoTime() + millis * 1000000
      def loop(): Future[Unit] =
        if done || System.nanoTime() > until then Future.unit
        else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
      loop()
    for
      ptr <- allocate()
      _ <- removeEntry(ptr)
      before <- client.read(ptr)
      _ = net.dropTxMessage = (m: TxMessage) => m match
        case p: TxPrepare if p.txd.requirements.contains(SharedRevisionLock(ptr, before.revision)) =>
          target = Some(p.transactionId); false
        case r: TxResolved if target.contains(r.transactionId) => held.add(r); true
        case _ => false
      action = new AllocationFinalizationAction(client, txdFor(ptr), ptr)
      _ = action.execute()
      // Ends once the resolution is held; the bound only stops a hang, as a loaded machine can take seconds
      _ <- pumpUntil(!held.isEmpty, 30000)
      tx = client.newTransaction()
      _ = tx.setRefcount(ptr, before.refcount, before.refcount.setCount(0))
      deletion = tx.commit()
      _ <- pumpUntil(deletion.isCompleted, 100)
      waited = !deletion.isCompleted
      _ = net.dropTxMessage = _ => false
      _ = held.forEach(m => net.deliverTransactionMessage(m))
      outcome <- deletion.map(_ => None).recover { case e => Some(e) }
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
    yield
      held should not be empty
      waited shouldBe true
      outcome shouldBe None

  // What makes a replay of the action's transaction harmless: once the object is deleted its revision lock fails, on
  // every backend (MapBackend keeps the zero-refcount state; the stores check it as missing)
  atest("a revision lock on a deleted object aborts the transaction"):
    for
      ptr <- allocate()
      other <- allocate()
      before <- client.read(ptr)
      tx = client.newTransaction()
      _ = tx.setRefcount(ptr, before.refcount, before.refcount.setCount(0))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      otherState <- client.read(other)
      replay = client.newTransaction()
      _ = replay.sharedLockRevision(ptr, before.revision)
      _ = replay.update(other, Some(otherState.revision), None, Nil, List(Insert(Key(3), Array[Byte](3))))
      result <- replay.commit().failed
      _ <- waitForTransactionsToComplete()
      after <- client.read(other)
    yield
      result shouldBe a [io.github.aspen_ddp.aspen.client.TransactionAborted]
      after.contents.contains(Key(3)) shouldBe false

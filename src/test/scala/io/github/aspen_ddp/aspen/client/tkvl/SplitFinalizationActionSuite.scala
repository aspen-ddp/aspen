package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{Insert, IntegerKeyOrdering, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.network.{TxMessage, TxResolved}
import io.github.aspen_ddp.aspen.common.transaction.{ExclusiveRevisionLock, TransactionId}

import scala.concurrent.Future

/** SplitFinalizationAction's upper-tier insert. Finalization actions run at least once, possibly long after their
  * transaction was finalized: a run must succeed whatever became of the new node meanwhile.
  */
class SplitFinalizationActionSuite extends IntegrationTestSuite:

  private val k5 = Key(5)

  /** A tier-1 root t over the tier-0 node n0, and n1, a tier-0 node with minimum k5 that t does not index yet.
    * Completes with the root manager, t and n1
    */
  private def tierOneTree(): Future[(KVObjectRootManager, KeyValueObjectPointer, KeyValueObjectPointer)] =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      n1 <- alloc.allocateKeyValueObject(Map(k5 -> Value(Array[Byte](5))), minimum = Some(k5))(using tx0)
      n0 <- alloc.allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))),
              right = Some(Value(KeyValueListPointer(k5, n1).toArray)))(using tx0)
      t <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> Value(n0.toArray)))(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(1, IntegerKeyOrdering, Some(t), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      mgr <- fmgr
      _ <- waitForTransactionsToComplete()
    yield (mgr, t, n1)

  private def runSplit(mgr: RootManager, n1: KeyValueObjectPointer): Future[Unit] =
    val action = new SplitFinalizationAction(client, null, mgr, 1, k5, n1)
    action.execute()
    for
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
    yield ()

  private val reason = "cannot re-add once the node is gone: its revision lock fails"

  // Its inserts into one upper-tier node commit one after another: run together, all but one abort each round and
  // back off, and the last of a burst waited out tens of seconds of backoff after the others were done
  atest("split FAs run one at a time per tree and tier"):
    for
      (mgr, _, n1) <- tierOneTree()
      (other, _, _) <- tierOneTree()
    yield
      def key(m: RootManager, tier: Int) = new SplitFinalizationAction(client, null, m, tier, k5, n1).limitKey
      new SplitFinalizationAction(client, null, mgr, 1, k5, n1).limitOneAtATime shouldBe true
      key(mgr, 1) shouldBe defined
      key(mgr, 1) shouldBe key(mgr, 1)
      key(mgr, 1) should not be key(mgr, 2)
      key(mgr, 1) should not be key(other, 1)

  atest("upper-tier inserts of different keys planned from the same read of a node both commit"):
    // Checked per key, not under the node's revision, so that the split actions of one tier do not serialize
    val k7 = Key(7)
    for
      (_, t, n1) <- tierOneTree()
      pool <- client.getStoragePool(Radicle.poolId)
      node <- KeyValueNodeEncoding.read(client, t, Key.AbsoluteMinimum, IntegerKeyOrdering, "test")
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      _ <- KeyValueNodeEncoding.insert(node, k5, Value(n1.toArray), 4096, pool.allocator, (_, _) => Future.unit,
             PutRequirement.Checked)(using tx1)
      _ <- tx1.commit()
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- KeyValueNodeEncoding.insert(node, k7, Value(n1.toArray), 4096, pool.allocator, (_, _) => Future.unit,
             PutRequirement.Checked)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()
      after <- client.read(t)
    yield
      after.contents.keySet should be(Set(Key.AbsoluteMinimum, k5, k7))

  atest("a split FA run a second time after the first committed completes without change"):
    for
      (mgr, t, n1) <- tierOneTree()
      n1State <- client.read(n1)
      audit = new PinAudit(client)
      _ <- runSplit(mgr, n1)
      first = audit.builtExceptMarks
      afterFirst <- client.read(t)
      _ <- runSplit(mgr, n1)
      _ = audit.stop()
      afterSecond <- client.read(t)
    yield
      afterFirst.contents.get(k5).map(_.value.bytes.toList) shouldBe Some(n1.toArray.toList)
      first should not be empty
      audit.unpinned shouldBe empty
      audit.replaySafeWith(reason).size shouldBe first.size
      first.foreach(_.description.requirements should contain (ExclusiveRevisionLock(n1, n1State.revision)))
      // The entry is present with this value: the second run stages nothing
      audit.builtExceptMarks.size shouldBe first.size
      afterSecond.revision shouldBe afterFirst.revision

  atest("a split FA run after its node was updated completes"):
    for
      (mgr, t, n1) <- tierOneTree()
      before <- client.read(n1)
      tx = client.newTransaction()
      _ = tx.update(n1, Some(before.revision), None, Nil, List(Insert(Key(6), Array[Byte](6))))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      updated <- client.read(n1)
      audit = new PinAudit(client)
      _ <- runSplit(mgr, n1)
      _ = audit.stop()
      tState <- client.read(t)
    yield
      tState.contents.get(k5).map(_.value.bytes.toList) shouldBe Some(n1.toArray.toList)
      audit.unpinned shouldBe empty
      audit.built.flatMap(_.description.requirements) should contain (ExclusiveRevisionLock(n1, updated.revision))

  atest("a split FA run after its node was deleted completes without writing"):
    for
      (mgr, t, n1) <- tierOneTree()
      before <- client.read(n1)
      tx = client.newTransaction()
      _ = tx.setRefcount(n1, before.refcount, before.refcount.setCount(0))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      tBefore <- client.read(t)
      audit = new PinAudit(client)
      _ <- runSplit(mgr, n1)
      _ = audit.stop()
      tState <- client.read(t)
    yield
      audit.builtExceptMarks shouldBe empty
      tState.contents.contains(k5) shouldBe false
      tState.revision shouldBe tBefore.revision

  // transaction-requirements 9.4: the action runs as soon as the split resolves, and its read of the new node can
  // precede the stores applying it. They answer AllocationPending, which proves nothing, so the action retries rather
  // than taking the node to be gone and leaving it unindexed. Here the node's stores hear the outcome of its
  // allocation only when the test delivers it
  atest("a split FA that reads its node before the stores apply it waits, then indexes it"):
    @volatile var target: Option[TransactionId] = None
    val held = new java.util.concurrent.ConcurrentLinkedQueue[TxMessage]()
    def pumpFor(millis: Long): Future[Unit] =
      val until = System.nanoTime() + millis * 1000000
      def loop(): Future[Unit] =
        if System.nanoTime() > until then Future.unit
        else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
      loop()
    for
      (mgr, t, _) <- tierOneTree()
      pool <- client.getStoragePool(Radicle.poolId)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ = target = Some(tx.id)
      _ = net.dropTxMessage = (m: TxMessage) => m match
            case r: TxResolved if target.contains(r.transactionId) => held.add(r); true
            case _ => false
      node <- pool.allocator.allocateKeyValueObject(Map(k5 -> Value(Array[Byte](5))), minimum = Some(k5))(using tx)
      _ <- tx.commit()
      action = new SplitFinalizationAction(client, null, mgr, 1, k5, node)
      _ = action.execute()
      _ <- pumpFor(300)
      completedEarly = action.complete.isCompleted
      during <- client.read(t)
      _ = net.dropTxMessage = _ => false
      _ = held.forEach(m => net.deliverTransactionMessage(m))
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      after <- client.read(t)
    yield
      held should not be empty
      completedEarly shouldBe false
      during.contents.contains(k5) shouldBe false
      after.contents.get(k5).map(_.value.bytes.toList) shouldBe Some(node.toArray.toList)

  // A growth decided from the tier-1 root must not commit once another growth replaced it: it would drop the other
  // growth's root, and its new node with it. The retry finds tier 2 and inserts into it
  atest("a growth decided from a root that changed before its update retries and indexes every node"):
    val kA = Key(10)
    val kB = Key(20)
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      // The tier-1 list r -> a -> b, after two splits whose growths have not run; r is the root
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      child <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      childValue = Value(child.toArray)
      b <- alloc.allocateKeyValueObject(Map(kB -> childValue), minimum = Some(kB))(using tx0)
      a <- alloc.allocateKeyValueObject(Map(kA -> childValue), minimum = Some(kA),
             right = Some(Value(KeyValueListPointer(kB, b).toArray)))(using tx0)
      r <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> childValue),
             right = Some(Value(KeyValueListPointer(kA, a).toArray)))(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(1, IntegerKeyOrdering, Some(r), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      inner <- fmgr
      _ <- waitForTransactionsToComplete()

      // b's growth commits between a's read of the root and a's root update
      growB = () =>
        val action = new SplitFinalizationAction(client, null, inner, 2, kB, b)
        action.execute()
        action.complete.flatMap(_ => waitForTransactionsToComplete())
      action = new SplitFinalizationAction(client, null, new RacingRootManager(inner, growB), 2, kA, a)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()

      root <- inner.readStoredRoot()
      rootState <- client.read(root.orootObject.get.asInstanceOf[KeyValueObjectPointer])
    yield
      root.tier shouldBe 2
      rootState.right shouldBe empty
      val indexed = rootState.contents.values.map(v => KeyValueObjectPointer(v.value.bytes).id).toList
      indexed should contain theSameElementsAs List(r.id, a.id, b.id)

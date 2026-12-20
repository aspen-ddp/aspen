package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, PinAudit}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{Insert, SetRight, IntegerKeyOrdering, Key, KeyValueObjectPointer, Value}

import scala.concurrent.Future

class JoinFinalizationActionSuite extends IntegrationTestSuite:

  private val k3 = Key(3)
  private val k5 = Key(5)
  private val k9 = Key(9)

  /** Tier 2 root t with `rootKeys` (each beyond AbsoluteMinimum pointing at u3) over tier-1 nodes u1 (two entries,
    * linked to u3 when `linkU3`) and u3. Completes with the root manager, u1, u3 and t.
    */
  private def collapsibleTree(rootKeys: List[Key], linkU3: Boolean) =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      child <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      childValue = Value(child.toArray)
      u3 <- alloc.allocateKeyValueObject(Map(k9 -> childValue))(using tx0)
      u1 <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> childValue, k3 -> childValue),
              right = if linkU3 then Some(Value(KeyValueListPointer(k9, u3).toArray)) else None)(using tx0)
      t <- alloc.allocateKeyValueObject(
              ((Key.AbsoluteMinimum -> Value(u1.toArray)) :: rootKeys.map(_ -> Value(u3.toArray))).toMap)(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(2, IntegerKeyOrdering, Some(t), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      mgr <- fmgr
    yield (mgr, u1, u3, t)

  /** Tier 2 root t over the tier-1 list u1 -> u2 -> u3. Completes with the root manager, u2, u3, t and the placeholder
    * child every tier-1 entry names (the node a tier-1 join action's entry names)
    */
  private def twoTierTree() =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      // Tier 2 root t over the tier-1 list u1 -> u2 -> u3. The tier-1 entries point at a placeholder,
      // which the join never reads.
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      child <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      childValue = Value(child.toArray)
      u3 <- alloc.allocateKeyValueObject(Map(k9 -> childValue))(using tx0)
      u2 <- alloc.allocateKeyValueObject(Map(k5 -> childValue),
              right = Some(Value(KeyValueListPointer(k9, u3).toArray)))(using tx0)
      u1 <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> childValue),
              right = Some(Value(KeyValueListPointer(k5, u2).toArray)))(using tx0)
      t <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> Value(u1.toArray),
              k5 -> Value(u2.toArray), k9 -> Value(u3.toArray)))(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(2, IntegerKeyOrdering, Some(t), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      mgr <- fmgr
    yield (mgr, u2, u3, t, child)

  // The upper-tier delete of a join reads the right node before it stages anything, so a commit
  // that does not wait for the staged delete commits without it.
  atest("An upper-tier join commits only after its delete is staged"):
    for
      (mgr, u2, u3, t, child) <- twoTierTree()
      // Deleting u2's only key joins u3 into it
      action = new JoinFinalizationAction(client, null, mgr, 1, k5, child)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()

      u2State <- client.read(u2)
      u3State <- client.readOptional(u3)
      tState <- client.read(t)
    yield
      assert(u2State.contents.keySet == Set(k9))
      assert(u2State.right.isEmpty)
      assert(u3State.isEmpty)
      // The tier-2 join that the tier-1 join queued removed u3's entry
      assert(tState.contents.keySet == Set(Key.AbsoluteMinimum, k5))

  atest("an upper-tier join deletes under KeyRevision, and a second run completes without a transaction"):
    for
      (mgr, _, _, _, child) <- twoTierTree()
      audit = new PinAudit(client)
      action = new JoinFinalizationAction(client, null, mgr, 1, k5, child)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      first = audit.builtExceptMarks
      again = new JoinFinalizationAction(client, null, mgr, 1, k5, child)
      _ = again.execute()
      _ <- again.complete
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
    yield
      first should not be empty
      audit.unpinned shouldBe empty
      first.flatMap(_.description.requirements).exists:
        case kvu: KeyValueUpdate => kvu.requirements.exists:
          case KeyValueUpdate.KeyRevision(k, _) => k == k5
          case _ => false
        case _ => false
      .shouldBe(true)
      // The entry is gone: the repeat run reads that and stages nothing
      audit.builtExceptMarks.size shouldBe first.size

  // At-least-once: a repeat run after the tree grew back to the join's tier must not collapse the new root
  atest("a root join whose entry is gone leaves a two-entry root in place"):
    for
      (mgr, u1, u3, t) <- collapsibleTree(List(k9), linkU3 = true)
      action = new JoinFinalizationAction(client, null, mgr, 2, k5, u3)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      (rootTier, _, orootNode) <- mgr.getFreshRootNode()
      tState <- client.readOptional(t)
    yield
      rootTier shouldBe 2
      orootNode.map(_.pointer) shouldBe Some(t)
      tState.map(_.contents.keySet) shouldBe Some(Set(Key.AbsoluteMinimum, k9))

  // An entry added to the root between the action's read of it and its commit must stop the collapse
  atest("a root join retries when the root gains an entry before it commits"):
    for
      (inner, u1, u3, t) <- collapsibleTree(List(k5), linkU3 = false)
      addEntry = () =>
        for
          tkvos <- client.read(t)
          tx = client.newTransaction()
          _ = tx.update(t, Some(tkvos.revision), None, Nil, List(new Insert(k9, u3.toArray)))
          _ <- tx.commit()
          _ <- waitForTransactionsToComplete()
        yield ()
      mgr = new RacingRootManager(inner, addEntry)
      action = new JoinFinalizationAction(client, null, mgr, 2, k5, u3)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      (rootTier, _, orootNode) <- inner.getFreshRootNode()
      tState <- client.readOptional(t)
    yield
      rootTier shouldBe 2
      orootNode.map(_.pointer) shouldBe Some(t)
      tState.map(_.contents.keySet) shouldBe Some(Set(Key.AbsoluteMinimum, k9))

  /** Tier-1 root r over tier-0 placeholders: AbsoluteMinimum and k5 (naming `child`), linked to a tier-1 node s when
    * `linked`. Completes with the root manager, r, s and the placeholder child
    */
  private def tierOneRoot(linked: Boolean) =
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      child <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      childValue = Value(child.toArray)
      s <- alloc.allocateKeyValueObject(Map(k9 -> childValue), minimum = Some(k9))(using tx0)
      r <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> childValue, k5 -> childValue),
             right = if linked then Some(Value(KeyValueListPointer(k9, s).toArray)) else None)(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(1, IntegerKeyOrdering, Some(r), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      mgr <- fmgr
    yield (mgr, r, s, child)

  // A root that split has a right link until its growth commits: reducing it would orphan the sibling, and the growth
  // would then build a root over two tiers
  atest("a two-entry root with a right link is not reduced"):
    for
      (mgr, r, s, child) <- tierOneRoot(linked = true)
      action = new JoinFinalizationAction(client, null, mgr, 1, k5, child)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      (rootTier, _, orootNode) <- mgr.getFreshRootNode()
      rState <- client.readOptional(r)
    yield
      rootTier shouldBe 1
      orootNode.map(_.pointer) shouldBe Some(r)
      rState.map(_.contents.keySet) shouldBe Some(Set(Key.AbsoluteMinimum))
      rState.flatMap(_.right).map(v => KeyValueListPointer(v.bytes).pointer.id) shouldBe Some(s.id)

  // The root the join decided to reduce is replaced before its root update: the update must abort and the retry reduce
  // the stored root, not put the first child of the root it read in its place
  atest("a reduction decided from a root replaced before its update retries from the stored root"):
    for
      (inner, r, _, child) <- tierOneRoot(linked = false)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      child2 <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      r2 <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> Value(child2.toArray),
              k5 -> Value(child.toArray)))(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      replace = () =>
        val tx = client.newTransaction()
        for
          _ <- inner.prepareRootUpdate(RootId(1, Some(r)), 1, Some(r2))(using tx)
          _ <- tx.commit()
          _ <- waitForTransactionsToComplete()
        yield ()
      action = new JoinFinalizationAction(client, null, new RacingRootManager(inner, replace), 1, k5, child)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      root <- inner.readStoredRoot()
    yield
      root.tier shouldBe 0
      root.orootObject.map(_.id) shouldBe Some(child2.id)

  // The root the join decided to reduce (no right link then) splits and grows to a tier-2 root before the join's root
  // update: the join must abort, and the retry joins within tier 1, leaving the upper root and every tier-0 node. The
  // split's right link changes r, so the reduction's delete of r as read also aborts it: the `from` check is shown by
  // the replaced-root test above, which changes the stored root without touching r
  atest("a reduction decided from a root that grew before its update leaves the upper root"):
    for
      (inner, r, _, child) <- tierOneRoot(linked = false)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      // r: AbsoluteMinimum -> child, k5 -> child (the join's entry). The hook splits off r2 (k9 -> n2) and grows
      txn = TestTransactions.replaySafe(client.newTransaction())
      n2 <- alloc.allocateKeyValueObject(Map[Key, Value]())(using txn)
      _ <- txn.commit()
      _ <- waitForTransactionsToComplete()

      grow = () =>
        val tx = client.newTransaction()
        for
          current <- client.read(r)
          r2 <- alloc.allocateKeyValueObject(Map(k9 -> Value(n2.toArray)), minimum = Some(k9))(using tx)
          _ = tx.update(r, Some(current.revision), None, Nil,
                List(new SetRight(KeyValueListPointer(k9, r2).toArray)))
          _ <- tx.commit()
          _ <- waitForTransactionsToComplete()
          split = new SplitFinalizationAction(client, null, inner, 2, k9, r2)
          _ = split.execute()
          _ <- split.complete
          _ <- waitForTransactionsToComplete()
        yield ()
      action = new JoinFinalizationAction(client, null, new RacingRootManager(inner, grow), 1, k5, child)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()

      root <- inner.readStoredRoot()
      _ = root.tier shouldBe 2
      rootState <- client.read(root.orootObject.get.asInstanceOf[KeyValueObjectPointer])
      tierOne <- Future.sequence(rootState.contents.values.toList.map(v =>
                   client.read(KeyValueObjectPointer(v.value.bytes))))
    yield
      val tierZero = tierOne.flatMap(_.contents.values.map(v => KeyValueObjectPointer(v.value.bytes).id))
      tierZero should contain theSameElementsAs List(child.id, n2.id)

  // A join at a split root whose growth has not run must leave the root alone (it only removes its own entry): a
  // reduction would orphan the sibling, and the growth that follows would build an upper root over two tiers. With the
  // right link the join makes no root update, so the `from` check is exercised by the two tests around this one.
  atest("a join at a split root leaves it for its growth"):
    for
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      // Tier 0: n0 -> n2, after n1 was joined into n0. Tier 1: r (n0, and n1's entry the join removes) -> r2 (n2),
      // after a split of r whose growth has not run; r is the root
      tx0 = TestTransactions.replaySafe(client.newTransaction())
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      hosting <- alloc.allocateKeyValueObject()(using tx0)
      n1 <- alloc.allocateKeyValueObject(Map[Key, Value]())(using tx0)
      n2 <- alloc.allocateKeyValueObject(Map(k9 -> Value(Array[Byte](9))), minimum = Some(k9))(using tx0)
      n0 <- alloc.allocateKeyValueObject(Map(k3 -> Value(Array[Byte](3))),
              right = Some(Value(KeyValueListPointer(k9, n2).toArray)))(using tx0)
      r2 <- alloc.allocateKeyValueObject(Map(k9 -> Value(n2.toArray)), minimum = Some(k9))(using tx0)
      r <- alloc.allocateKeyValueObject(Map(Key.AbsoluteMinimum -> Value(n0.toArray), k5 -> Value(n1.toArray)),
              right = Some(Value(KeyValueListPointer(k9, r2).toArray)))(using tx0)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      tx1 = TestTransactions.replaySafe(client.newTransaction())
      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      fmgr = KVObjectRootManager.setNewRoot(client, hosting, Key(Array[Byte](0)),
                Root(1, IntegerKeyOrdering, Some(r), nodeAllocator))(using tx1)
      _ <- tx1.commit()
      inner <- fmgr
      _ <- waitForTransactionsToComplete()

      // The root has a right link, so the join only removes r's entry and makes no root update; r2's growth, which
      // had not run, then commits
      action = new JoinFinalizationAction(client, null, inner, 1, k5, n1)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      split = new SplitFinalizationAction(client, null, inner, 2, k9, r2)
      _ = split.execute()
      _ <- split.complete
      _ <- waitForTransactionsToComplete()

      root <- inner.readStoredRoot()
      _ = root.tier shouldBe 2
      rootState <- client.read(root.orootObject.get.asInstanceOf[KeyValueObjectPointer])
      tierOne <- Future.sequence(rootState.contents.values.toList.map(v =>
                   client.read(KeyValueObjectPointer(v.value.bytes))))
    yield
      val indexed = tierOne.flatMap(_.contents.values.map(v => KeyValueObjectPointer(v.value.bytes).id))
      indexed should contain theSameElementsAs List(n0.id, n2.id)

  // A later split at the joined node's minimum indexes its new node under the same key; a repeat or late run of the
  // join's action must leave that entry in place
  atest("an upper-tier join leaves an entry at its key that names another node"):
    for
      (mgr, u2, u3, _, _) <- twoTierTree()
      audit = new PinAudit(client)
      // u2's k5 entry names a placeholder child, not u3
      action = new JoinFinalizationAction(client, null, mgr, 1, k5, u3)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      u2State <- client.read(u2)
      u3State <- client.readOptional(u3)
    yield
      audit.builtExceptMarks shouldBe empty
      assert(u2State.contents.keySet == Set(k5))
      assert(u3State.isDefined)

  atest("a root join leaves a two-entry root whose entry at its key names another node"):
    for
      (mgr, u1, _, t) <- collapsibleTree(List(k5), linkU3 = false)
      audit = new PinAudit(client)
      // t's k5 entry names u3, not u1
      action = new JoinFinalizationAction(client, null, mgr, 2, k5, u1)
      _ = action.execute()
      _ <- action.complete
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
      (rootTier, _, orootNode) <- mgr.getFreshRootNode()
      tState <- client.readOptional(t)
    yield
      audit.builtExceptMarks shouldBe empty
      rootTier shouldBe 2
      orootNode.map(_.pointer) shouldBe Some(t)
      tState.map(_.contents.keySet) shouldBe Some(Set(Key.AbsoluteMinimum, k5))

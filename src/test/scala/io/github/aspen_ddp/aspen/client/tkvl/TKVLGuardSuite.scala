package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.{ObjectAllocator, TestTransactions, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.Built
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import scala.concurrent.Future

/** Shared key guards on TKVL trees: `prepareGuardKeys`, `RootManager.prepareGuardEmpty` and the guard parameters of
  * `prepareUpdates`. A KeyValue-object node of this suite holds five entries.
  */
class TKVLGuardSuite extends TKVLBatchSuiteSupport:
  def nodeSize(kind: TreeKind): Int = kind match
    case TreeKind.KeyValueObjects => 400
    case TreeKind.DataObjects => 200

  import SharedKeyGuard.Item

  /** A KeyValue-object tree holding `ks`, its splits finalized */
  private def kvTreeOf(ks: List[Key]): Future[(TieredKeyValueList, KVObjectRootManager)] =
    for
      (_, rm) <- newTree(TreeKind.KeyValueObjects)
      t = new TieredKeyValueList(client, rm)
      _ <- if ks.isEmpty then Future.unit else inTransaction(tx => t.prepareUpdates(inserts(ks), Nil)(using tx))
      _ <- waitForTransactionsToComplete()
    yield
      (t, rm)

  /** Stages a pin on a scratch object of its own: an insert into it at its revision as read */
  private def pinElsewhere(tx: Transaction): Future[Unit] =
    for
      scratch <- rootHost()
      kvos <- client.read(scratch)
    yield
      val k = Key(Array[Byte](9))
      tx.update(scratch, Some(kvos.revision), None, List(TestTransactions.keyCheck(kvos, k)),
        List(Insert(k, Array[Byte](1))))

  /** Runs `body` with every transaction built meanwhile recorded */
  private def audited[A](body: => Future[A]): Future[(A, List[Built])] =
    val audit = new PinAudit(client)
    body.transform: r =>
      audit.stop()
      r.map(a => (a, audit.builtExceptMarks))

  private def guardsOf(b: Built): List[SharedKeyGuard] =
    b.description.requirements.collect { case g: SharedKeyGuard => g }

  private def kvUpdatesOf(b: Built): List[KeyValueUpdate] =
    b.description.requirements.collect { case u: KeyValueUpdate => u }

  private def revisionOf(t: TieredKeyValueList, k: Key): Future[ObjectRevision] = t.get(k).map(_.get.revision)

  private def leafOf(t: TieredKeyValueList, k: Key): Future[java.util.UUID] =
    t.getContainingNode(k).map(_.get.nodeUUID)

  // -----------------------------------------------------------------------------------------------------------------
  // prepareGuardKeys

  atest("KeyValueObjects: guards on a present key at its revision and an absent key commit, with a pin elsewhere"):
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      rev2 <- revisionOf(t, Key(2))
      leaf <- leafOf(t, Key(2))
      tx = client.newTransaction()
      _ <- t.prepareGuardKeys(List(Key(2) -> rev2), List(Key(4)))(using tx)
      _ <- pinElsewhere(tx)
      (_, built) <- audited(tx.commit())
      after <- revisionOf(t, Key(2))
    yield
      val guards = built.flatMap(guardsOf).filter(_.objectPointer.id.uuid == leaf)
      assert(guards.size == 1)
      assert(guards.head.within == Some(ordering))
      assert(guards.head.items.toSet == Set(Item.Present(Key(2), rev2), Item.Absent(Key(4))))
      assert(after == rev2)

  atest("KeyValueObjects: two transactions guarding the same keys both commit"):
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      rev2 <- revisionOf(t, Key(2))
      tx1 = client.newTransaction()
      tx2 = client.newTransaction()
      _ <- t.prepareGuardKeys(List(Key(2) -> rev2), List(Key(4)))(using tx1)
      _ <- t.prepareGuardKeys(List(Key(2) -> rev2), List(Key(4)))(using tx2)
      _ <- pinElsewhere(tx1)
      _ <- pinElsewhere(tx2)
      _ <- Future.sequence(List(tx1.commit(), tx2.commit()))
    yield
      succeed

  atest("KeyValueObjects: a key not at the revision fails KeyNotAtRevision, a present key guarded absent KeyNotAbsent"):
    val stale = ObjectRevision.Null
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      tx1 = client.newTransaction()
      notAt <- t.prepareGuardKeys(List(Key(2) -> stale), Nil)(using tx1).failed
      aborted1 <- tx1.result.failed
      tx2 = client.newTransaction()
      notAbsent <- t.prepareGuardKeys(Nil, List(Key(3)))(using tx2).failed
      aborted2 <- tx2.result.failed
      tx3 = client.newTransaction()
      missing <- t.prepareGuardKeys(List(Key(7) -> stale), Nil)(using tx3).failed
    yield
      assert(notAt == KeyNotAtRevision(Key(2), stale))
      assert(aborted1 == notAt)
      assert(notAbsent == KeyNotAbsent(Key(3)))
      assert(aborted2 == notAbsent)
      assert(missing == KeyNotAtRevision(Key(7), stale))

  atest("KeyValueObjects: a guard fails once a write of its key commits"):
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      rev2 <- revisionOf(t, Key(2))
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareGuardKeys(List(Key(2) -> rev2), List(Key(4)))(using tx)
      _ <- inTransaction(w => t.set(Key(4), value(4))(using w))
      err <- tx.commit().failed
    yield
      assert(err.isInstanceOf[TransactionAborted])

  // TransactionAborted carries no store's reason, so the absent key's case proves WithinRangeError another way: after
  // the split the old node still exists, still lacks key 60 and holds no lock (every transaction completed), so the
  // guard's absent check and lock checks pass there and only its `within` check can fail. A control guard on the same
  // node and key with `within = None` commits.
  atest("KeyValueObjects: a guard whose key a split moved fails, on its within check"):
    val k = Key(50)
    for
      (t, rm) <- kvTreeOf(List(Key(1), Key(2), k))
      rev <- revisionOf(t, k)
      before <- leafOf(t, k)
      present = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareGuardKeys(List(k -> rev), Nil)(using present)
      absent = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareGuardKeys(Nil, List(Key(60)))(using absent)
      // Splits the node: 50 and the range above it move to a new node
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(3 to 5)), Nil)(using tx))
      _ <- waitForTransactionsToComplete()
      after <- leafOf(t, k)
      afterAbsent <- leafOf(t, Key(60))
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      old = nodes.find(_.pointer.id.uuid == before).get
      presentErr <- present.commit().failed
      absentErr <- absent.commit().failed
      control = TestTransactions.replaySafe(client.newTransaction())
      _ = control.guardKeys(old.pointer.asInstanceOf[KeyValueObjectPointer], None, List(Item.Absent(Key(60))))
      _ <- control.commit()
    yield
      assert(after != before)
      assert(afterAbsent != before)
      assert(old.get(Key(60)).isEmpty)
      assert(!old.keyInRange(Key(60)))
      assert(presentErr.isInstanceOf[TransactionAborted])
      assert(absentErr.isInstanceOf[TransactionAborted])

  atest("DataObjects: prepareGuardKeys fails with UnsupportedRequirement, staging nothing"):
    for
      (tree, rm) <- newTree(TreeKind.DataObjects)
      _ <- batch(tree, inserts(keys(1 to 3)), Nil)
      t = new TieredKeyValueList(client, rm)
      tx = client.newTransaction()
      err <- t.prepareGuardKeys(Nil, List(Key(4)))(using tx).failed
      batchErr <- t.prepareUpdates(inserts(List(Key(5))), Nil, guardAbsent = List(Key(4)))(using tx).failed
    yield
      assert(err.isInstanceOf[UnsupportedRequirement])
      assert(batchErr.isInstanceOf[UnsupportedRequirement])
      assert(tx.isEmpty)

  // -----------------------------------------------------------------------------------------------------------------
  // Empty trees

  atest("KeyValueObjects: on an empty tree prepareGuardEmpty guards the host's tree key"):
    for
      (t, rm) <- kvTreeOf(Nil)
      host <- client.read(rm.pointer)
      tx = TestTransactions.replaySafe(client.newTransaction())
      staged <- rm.prepareGuardEmpty()(using tx)
      (_, built) <- audited(tx.commit())
    yield
      assert(staged)
      val guards = built.flatMap(guardsOf)
      assert(guards == List(SharedKeyGuard(rm.pointer, None,
        List(Item.Present(treeKey, host.contents(treeKey).revision)))))

  atest("KeyValueObjects: on an empty tree a present key fails KeyNotAtRevision"):
    val rev = ObjectRevision.Null
    for
      (t, _) <- kvTreeOf(Nil)
      tx = client.newTransaction()
      err <- t.prepareGuardKeys(List(Key(1) -> rev), List(Key(2)))(using tx).failed
      aborted <- tx.result.failed
    yield
      assert(err == KeyNotAtRevision(Key(1), rev))
      assert(aborted == err)

  atest("KeyValueObjects: on an empty tree guarded-absent transactions commit beside each other"):
    for
      (t, rm) <- kvTreeOf(Nil)
      tx1 = client.newTransaction()
      tx2 = client.newTransaction()
      _ <- t.prepareGuardKeys(Nil, List(Key(4)))(using tx1)
      _ <- t.prepareGuardKeys(Nil, List(Key(4), Key(5)))(using tx2)
      _ <- pinElsewhere(tx1)
      _ <- pinElsewhere(tx2)
      _ <- Future.sequence(List(tx1.commit(), tx2.commit()))
      root <- rm.getRoot()
    yield
      assert(root.orootObject.isEmpty)

  atest("KeyValueObjects: on an empty tree a guard aborts when another transaction creates the first node"):
    for
      (t, _) <- kvTreeOf(Nil)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareGuardKeys(Nil, List(Key(4)))(using tx)
      _ <- inTransaction(w => t.set(Key(7), value(7))(using w))
      err <- tx.commit().failed
    yield
      assert(err.isInstanceOf[TransactionAborted])

  // -----------------------------------------------------------------------------------------------------------------
  // Guards in a batch

  atest("KeyValueObjects: batch guards fold into the update of a leaf the batch writes, else stage a SharedKeyGuard"):
    for
      (t, rm) <- kvTreeOf(List(10, 20, 30, 40, 50, 60).map(i => Key(i)))
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      _ = assert(nodes.map(_.entries.map(_._1)) ==
        List(List(Key(10), Key(20), Key(30)), List(Key(40), Key(50), Key(60))))
      (left, right) = (nodes(0).pointer, nodes(1).pointer)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(inserts(List(Key(45))), Nil, guardAbsent = List(Key(55), Key(15)))(using tx)
      (_, built) <- audited(tx.commit())
      held <- t.get(Key(45))
    yield
      val b = built.filter(b => PinAudit.touches(b, right)) match
        case List(one) => one
        case other => fail(s"expected one transaction, got $other")
      val rightUpdates = kvUpdatesOf(b).filter(_.objectPointer.id == right.id)
      assert(rightUpdates.size == 1)
      assert(rightUpdates.head.requirements.contains(KeyValueUpdate.SharedDoesNotExist(Key(55))))
      assert(rightUpdates.head.requirements.contains(KeyValueUpdate.WithinRange(Key(55), ordering)))
      val guards = guardsOf(b)
      assert(guards == List(SharedKeyGuard(left.asInstanceOf[KeyValueObjectPointer], Some(ordering),
        List(Item.Absent(Key(15))))))
      assert(held.isDefined)

  atest("KeyValueObjects: a guarded key the batch inserts or deletes is refused with IllegalArgumentException"):
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      rev2 <- revisionOf(t, Key(2))
      tx = client.newTransaction()
      inserted <- t.prepareUpdates(inserts(List(Key(5))), Nil, guardAbsent = List(Key(5)))(using tx).failed
      deleted <- t.prepareUpdates(Nil, List(Key(2)), guardAtRevision = List(Key(2) -> rev2))(using tx).failed
      atRev <- t.prepareUpdates(Nil, Nil, deletesAtRevision = List(Key(2) -> rev2),
                 guardAtRevision = List(Key(2) -> rev2))(using tx).failed
    yield
      assert(inserted.isInstanceOf[IllegalArgumentException])
      assert(deleted.isInstanceOf[IllegalArgumentException])
      assert(atRev.isInstanceOf[IllegalArgumentException])
      assert(tx.isEmpty)

  atest("KeyValueObjects: a batch that splits a leaf holding a guarded key commits"):
    val k = Key(50)
    for
      (t, rm) <- kvTreeOf(List(Key(1), Key(2), k))
      rev <- revisionOf(t, k)
      before <- leafOf(t, k)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(keys(3 to 5)), Nil, guardAtRevision = List(k -> rev),
             guardAbsent = List(Key(60)))(using tx))
      _ <- waitForTransactionsToComplete()
      after <- leafOf(t, k)
      revAfter <- revisionOf(t, k)
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
    yield
      assert(nodes.size == 2)
      assert(after != before)
      assert(revAfter == rev)

  atest("KeyValueObjects: on an empty tree a batch creating the first node commits with a guarded-absent key"):
    for
      (t, _) <- kvTreeOf(Nil)
      _ <- inTransaction(tx => t.prepareUpdates(inserts(List(Key(1))), Nil, guardAbsent = List(Key(4)))(using tx))
      held <- t.get(Key(1))
      absent <- t.get(Key(4))
    yield
      assert(held.isDefined)
      assert(absent.isEmpty)

  atest("KeyValueObjects: a guard on a node the batch joins away folds into its content lock and commits"):
    for
      (t, rm) <- kvTreeOf(List(10, 20, 30, 40, 50, 60).map(i => Key(i)))
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      _ = assert(nodes.size == 2)
      right = nodes(1).pointer
      rev50 <- revisionOf(t, Key(50))
      tx = TestTransactions.replaySafe(client.newTransaction())
      // Emptied, the left node absorbs its right neighbour, which holds the guarded keys
      _ <- t.prepareUpdates(Nil, nodes.head.entries.map(_._1), guardAtRevision = List(Key(50) -> rev50),
             guardAbsent = List(Key(55)))(using tx)
      (_, built) <- audited(tx.commit())
      _ <- waitForTransactionsToComplete()
      after <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      held <- revisionOf(t, Key(50))
    yield
      val b = built.filter(b => PinAudit.touches(b, right)) match
        case List(one) => one
        case other => fail(s"expected one transaction, got $other")
      assert(guardsOf(b).isEmpty)
      assert(kvUpdatesOf(b).filter(_.objectPointer.id == right.id).forall(_.contentLock.isDefined))
      assert(after.size == 1)
      assert(held == rev50)

  atest("KeyValueObjects: a stale guard on a node the batch joins away aborts"):
    val stale = ObjectRevision.Null
    for
      (t, rm) <- kvTreeOf(List(10, 20, 30, 40, 50, 60).map(i => Key(i)))
      nodes <- tier0Nodes(TreeKind.KeyValueObjects, rm)
      _ = assert(nodes.size == 2)
      tx = client.newTransaction()
      err <- t.prepareUpdates(Nil, nodes.head.entries.map(_._1), guardAtRevision = List(Key(50) -> stale))(using tx)
               .failed
      aborted <- tx.result.failed
      left <- t.get(Key(10))
    yield
      assert(err == KeyNotAtRevision(Key(50), stale))
      assert(aborted == err)
      assert(left.isDefined)

  atest("KeyValueObjects: a guarded key the batch requires is refused with IllegalArgumentException"):
    for
      (t, _) <- kvTreeOf(keys(1 to 3))
      rev2 <- revisionOf(t, Key(2))
      tx = client.newTransaction()
      atRev <- t.prepareUpdates(Nil, Nil, requireAtRevision = List(Key(2) -> rev2),
                 guardAtRevision = List(Key(2) -> rev2))(using tx).failed
      absent <- t.prepareUpdates(Nil, Nil, requireAbsent = List(Key(5)), guardAbsent = List(Key(5)))(using tx).failed
    yield
      assert(atRev.isInstanceOf[IllegalArgumentException])
      assert(absent.isInstanceOf[IllegalArgumentException])
      assert(tx.isEmpty)

  atest("KeyValueObjects: prepareGuardEmpty guards the tree key absent when the host does not hold it"):
    for
      host <- rootHost()
      missing = new KVObjectRootManager(client, Key(Array[Byte](42)), host, NoCache)
      tx = TestTransactions.replaySafe(client.newTransaction())
      staged <- missing.prepareGuardEmpty()(using tx)
      (_, built) <- audited(tx.commit())
    yield
      assert(staged)
      assert(built.flatMap(guardsOf) == List(SharedKeyGuard(host, None, List(Item.Absent(Key(Array[Byte](42)))))))

  // -----------------------------------------------------------------------------------------------------------------
  // Batch guards on an empty tree, through a root manager that keeps the trait's default `prepareGuardEmpty`

  /** `real`, keeping `RootManager`'s default `prepareGuardEmpty` (which delegates to `prepareRequireEmpty`), as root
    * managers other than `KVObjectRootManager` do
    */
  private class DefaultGuardEmpty(real: RootManager) extends RootManager:
    def cache: TierCache = NoCache
    def getRoot(): Future[Root] = real.getRoot()
    def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = real.getFreshRootNode()
    def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = real.getFreshRootNode()
    def readStoredRoot(): Future[Root] = real.readStoredRoot()
    def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
      real.createInitialNode(contents)
    override def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] = real.prepareRequireEmpty()
    def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = real.getAllocatorForTier(tier)
    def getMaxNodeSize(tier: Int): Future[Int] = real.getMaxNodeSize(tier)
    def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                         (using tx: Transaction): Future[Unit] =
      real.prepareRootUpdate(from, newTier, onewRoot)
    def encode(): Array[Byte] = real.encode()
    def typeId: RootManagerTypeId = real.typeId

  /** An empty KeyValue-object tree through `DefaultGuardEmpty`, and the same tree through its real root manager */
  private def defaultGuardTree(): Future[(TieredKeyValueList, TieredKeyValueList)] =
    kvTreeOf(Nil).map((t, rm) => (new TieredKeyValueList(client, new DefaultGuardEmpty(rm)), t))

  atest("Default prepareGuardEmpty: on an empty tree a batch with inserts and guarded-absent keys commits"):
    for
      (t, _) <- defaultGuardTree()
      tx = client.newTransaction()
      _ <- t.prepareUpdates(inserts(List(Key(1))), Nil, guardAbsent = List(Key(4)))(using tx)
      _ <- tx.commit()
      held <- t.get(Key(1))
      absent <- t.get(Key(4))
    yield
      assert(held.isDefined)
      assert(absent.isEmpty)

  atest("Default prepareGuardEmpty: on an empty tree requireAbsent with guarded-absent keys commits"):
    for
      (t, _) <- defaultGuardTree()
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(Nil, Nil, requireAbsent = List(Key(3)), guardAbsent = List(Key(4)))(using tx)
      _ <- tx.commit()
      absent <- t.get(Key(4))
    yield
      assert(absent.isEmpty)

  atest("Default prepareGuardEmpty: on an empty tree a batch's present guard fails KeyNotAtRevision"):
    val rev = ObjectRevision.Null
    for
      (t, _) <- defaultGuardTree()
      tx = client.newTransaction()
      err <- t.prepareUpdates(inserts(List(Key(1))), Nil, guardAtRevision = List(Key(2) -> rev),
               guardAbsent = List(Key(4)))(using tx).failed
      aborted <- tx.result.failed
    yield
      assert(err == KeyNotAtRevision(Key(2), rev))
      assert(aborted == err)

  atest("Default prepareGuardEmpty: on an empty tree a concurrent first node aborts a guarded batch"):
    for
      (t, real) <- defaultGuardTree()
      inserting = client.newTransaction()
      _ <- t.prepareUpdates(inserts(List(Key(1))), Nil, guardAbsent = List(Key(4)))(using inserting)
      requiring = TestTransactions.replaySafe(client.newTransaction())
      _ <- t.prepareUpdates(Nil, Nil, requireAbsent = List(Key(3)), guardAbsent = List(Key(4)))(using requiring)
      _ <- inTransaction(w => real.set(Key(7), value(7))(using w))
      insertErr <- inserting.commit().failed
      requireErr <- requiring.commit().failed
      absent <- t.get(Key(4))
    yield
      assert(insertErr.isInstanceOf[TransactionAborted])
      assert(requireErr.isInstanceOf[TransactionAborted])
      assert(absent.isEmpty)

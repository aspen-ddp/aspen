package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{FullObject, Key, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.{ExclusiveRevisionLock, TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.server.FinalizationGates
import io.github.aspen_ddp.aspen.server.RegisteredTransactionFinalizerFactory.Finalizer

import java.util.UUID
import scala.concurrent.Future

/** DeletionFinalizationAction's removal of a deleted object's allocation tree entry, and its limit */
class DeletionFinalizationActionSuite extends IntegrationTestSuite:

  private def allocate(): Future[KeyValueObjectPointer] =
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      client.getStoragePool(Radicle.poolId).flatMap: pool =>
        new PoolObjectAllocator(client, pool).allocateKeyValueObject(Map(Key(1) -> Value(Array[Byte](1))))

  private def action(ptr: KeyValueObjectPointer): DeletionFinalizationAction =
    new DeletionFinalizationAction(client, txdFor(ptr), ptr)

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

  private def hasEntry(ptr: KeyValueObjectPointer): Future[Boolean] =
    client.getStoragePool(ptr.poolId).flatMap(_.allocationTree.get(Key(ptr.id.toBytes))).map(_.isDefined)

  // Each removal reads the tree's whole node: unlimited, a burst of deletions fills the host's heap
  atest("the deletions of a pool share one gate, apart from other pools' and from the pool's allocations"):
    for ptr <- allocate(); _ <- waitForTransactionsToComplete()
    yield
      val gates = new FinalizationGates(1)
      val otherPool = new KeyValueObjectPointer(ptr.id, PoolId(UUID.randomUUID()), ptr.storePointer)
      val gate = gates.gateOf(action(ptr))
      gate should not be empty
      gates.gateOf(action(ptr)).get should be theSameInstanceAs gate.get
      gates.gateOf(action(otherPool)).get should not be theSameInstanceAs (gate.get)
      gates.gateOf(new AllocationFinalizationAction(client, txdFor(ptr), ptr)).get should not be
        theSameInstanceAs (gate.get)

  atest("a burst of more deletions than run at once removes every entry"):
    val gates = new FinalizationGates(2)
    for
      ptrs <- Future.sequence(List.fill(7)(allocate()))
      _ <- waitForTransactionsToComplete()
      before <- Future.sequence(ptrs.map(hasEntry))
      actions = ptrs.map(action)
      finalizers = actions.map(a => new Finalizer(List(a), Some(gates)))
      gate = gates.gateOf(actions.head).get
      (held, waited) = (gate.holding, gate.waiting)
      _ <- Future.sequence(finalizers.map(_.complete))
      _ <- waitForTransactionsToComplete()
      after <- Future.sequence(ptrs.map(hasEntry))
    yield
      before should contain only true
      (held, waited) should be ((2, 5))
      after should contain only false
      gate.holding should be (0)

  // A node of 64 KiB or less is read whole; this many entries make it larger
  atest("removals from a large allocation tree node do not read it whole"):
    val filler = (1 to 1500).toList.map(_ => Key(UUID.randomUUID()))
    var whole = Set[ObjectId]()
    for
      ptrs <- Future.sequence(List.fill(5)(allocate()))
      _ <- waitForTransactionsToComplete()
      pool <- client.getStoragePool(Radicle.poolId)
      tree = pool.allocationTree
      _ <- client.transactUntilSuccessful: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        tree.prepareUpdates(filler.map(k => TKVLInsert(k, Value(new Array[Byte](40)))), Nil)
      _ <- waitForTransactionsToComplete()
      node <- tree.getContainingNode(Key(ptrs.head.id.toBytes)).map(_.get)
      _ = net.observeRead = r => if r.readType == FullObject() then net.synchronized { whole += r.objectPointer.id }
      finalizers = ptrs.map(p => new Finalizer(List(action(p)), None))
      _ <- Future.sequence(finalizers.map(_.complete))
      _ = net.observeRead = _ => ()
      _ <- waitForTransactionsToComplete()
      after <- Future.sequence(ptrs.map(hasEntry))
      kept <- Future.sequence(filler.take(20).map(tree.get))
    yield
      whole should not contain ObjectId(node.nodeUUID)
      after should contain only false
      kept.forall(_.isDefined) should be (true)

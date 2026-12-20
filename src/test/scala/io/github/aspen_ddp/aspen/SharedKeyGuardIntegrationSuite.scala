package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, TestTransactions, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.network.{TxFinalized, TxMessage, TxResolved}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard, TransactionId}

import scala.concurrent.Future
import scala.language.implicitConversions

/** SharedKeyGuard end to end: guards over one key's state are shared among their holders and collide only with
  * writers of the key. Recovered holders are covered by FrontendSuite.
  */
class SharedKeyGuardIntegrationSuite extends IntegrationTestSuite:

  private val present = Key(Array[Byte](1))
  private val other = Key(Array[Byte](2))
  private val absent = Key(Array[Byte](3))

  /** Allocates a DataObject holding `content`, linked from the radicle under a key derived from `index` */
  private def allocate(index: Int, content: Array[Byte]): Future[DataObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    val radicleKey = Key(Array[Byte](0x47, index.toByte))
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(radicleKey)),
      List(Insert(radicleKey, Array[Byte](1))))
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject(DataBuffer(content))
      _ <- tx.commit()
    yield dp

  /** Allocates a KeyValueObject holding `present` and `other`, but not `absent` */
  private def allocateGuarded(): Future[KeyValueObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    for
      pool <- client.getStoragePool(Radicle.poolId)
      kp <- pool.allocator.allocateKeyValueObject(
        Map(present -> Value(Array[Byte](1)), other -> Value(Array[Byte](2))))
      _ <- tx.commit()
    yield kp

  /** Runs `tx.commit()`, mapping a TransactionAborted to Some */
  private def abortOf(tx: Transaction): Future[Option[TransactionAborted]] =
    tx.commit().map(_ => None).recover { case e: TransactionAborted => Some(e) }

  private def overwriteKey(kp: KeyValueObjectPointer, state: KeyValueObjectState, key: Key, v: Byte): Future[Unit] =
    val tx = client.newTransaction()
    tx.update(kp, None, None, List(KeyValueUpdate.KeyRevision(key, state.contents(key).revision)),
      List(Insert(key, Array[Byte](v))))
    tx.commit().map(_ => ())

  /** Eight transactions guard one key of `kp`, each writing its own DataObject. All commit */
  private def concurrentGuards(item: KeyValueObjectState => SharedKeyGuard.Item): Future[org.scalatest.compatible.Assertion] =
    for
      kp <- allocateGuarded()
      objects <- Future.sequence((1 to 8).map(i => allocate(i, Array[Byte](0))))
      kvState <- client.read(kp)
      states <- Future.sequence(objects.map(client.read(_)))
      _ <- Future.sequence(states.zipWithIndex.map { (state, i) =>
        val tx = client.newTransaction()
        tx.guardKeys(kp, None, List(item(kvState)))
        tx.overwrite(state.pointer, state.revision, DataBuffer(Array[Byte](i.toByte)))
        tx.commit()
      })
      after <- Future.sequence(objects.map(client.read(_)))
      kvAfter <- client.read(kp)
    yield
      after.map(_.data.getByteArray.toList) should be ((0 until 8).map(i => List(i.toByte)))
      kvAfter.revision should be (kvState.revision)
      kvAfter.contents should be (kvState.contents)

  atest("concurrent transactions guarding one key all commit"):
    concurrentGuards(s => SharedKeyGuard.Item.Present(present, s.contents(present).revision))

  atest("concurrent transactions guarding one absent key all commit"):
    concurrentGuards(_ => SharedKeyGuard.Item.Absent(absent))

  /** The holders of G(`key`) on `kp` at every store, as its Frontend's cached state holds them (None: not cached) */
  private def guardHolders(kp: KeyValueObjectPointer, key: Key): List[Option[Set[TransactionId]]] =
    net.stores.map: backend =>
      val sid = backend.storeId
      net.hostFor(sid).control.router.loaded.get(sid)
        .flatMap(_.frontend.objectCache.get(kp.id))
        .flatMap(_.kvState)
        .map(_.keyGuards.getOrElse(key, Set()))

  /** Pumps the hosts until `cond` holds, failing after 30 s */
  private def eventually(what: String)(cond: => Boolean): Future[Unit] =
    val until = System.nanoTime() + 30_000_000_000L
    def loop(): Future[Unit] =
      if cond then Future.unit
      else if System.nanoTime() > until then Future.failed(new AssertionError(s"Never happened: $what"))
      else Future { Thread.sleep(1); net.handleEvents() }.flatMap(_ => loop())
    loop()

  // The leader's outcome of the two transactions (TxResolved, TxFinalized) is held back, so no store learns it and
  // their commit votes keep their locks; the client still completes each commit from the stores' votes alone. Once
  // both have committed, every store has voted for both (the eventually below), and holds both guards on the key at
  // once. The held outcomes are then delivered, and both guards are released
  atest("two transactions hold their guards on one key at the same time, on every store"):
    val lock = new Object
    var holding = Set[TransactionId]()
    var held = List[TxMessage]()
    net.dropTxMessage = m => lock.synchronized:
      m match
        case r: TxResolved if holding.contains(r.transactionId) =>
          held = held :+ r
          true
        case f: TxFinalized if holding.contains(f.transactionId) =>
          held = held :+ f
          true
        case _ => false
    for
      kp <- allocateGuarded()
      objects <- Future.sequence((1 to 2).map(i => allocate(i, Array[Byte](0))))
      kvState <- client.read(kp)
      states <- Future.sequence(objects.map(client.read(_)))
      txs = states.zipWithIndex.map { (state, i) =>
        val tx = client.newTransaction()
        tx.guardKeys(kp, None, List(SharedKeyGuard.Item.Present(present, kvState.contents(present).revision)))
        tx.overwrite(state.pointer, state.revision, DataBuffer(Array[Byte](i.toByte)))
        tx
      }
      ids = txs.map(_.id).toSet
      _ = lock.synchronized { holding = ids }
      _ <- Future.sequence(txs.map(_.commit()))
      _ <- eventually("every store holds both guards")(guardHolders(kp, present).forall(_.contains(ids)))
      during = guardHolders(kp, present)
      stillHeld = lock.synchronized(held).nonEmpty
      _ =
        val toDeliver = lock.synchronized:
          holding = Set()
          net.dropTxMessage = _ => false
          held
        toDeliver.foreach(net.deliverTransactionMessage)
      _ <- net.waitForTransactionsToComplete()
      _ <- eventually("every store released both guards")(guardHolders(kp, present).forall(_.forall(_.isEmpty)))
      after <- Future.sequence(objects.map(client.read(_)))
    yield
      during should be (List.fill(net.stores.size)(Some(ids)))
      stillHeld should be (true)
      after.map(_.data.getByteArray.toList) should be (List(List[Byte](0), List[Byte](1)))

  atest("a write of the guarded key after the read makes the guard fail"):
    for
      kp <- allocateGuarded()
      obj <- allocate(0, Array[Byte](0))
      old <- client.read(kp)
      objState <- client.read(obj)
      _ <- overwriteKey(kp, old, present, 9)
      result <-
        val tx = client.newTransaction()
        tx.guardKeys(kp, None, List(SharedKeyGuard.Item.Present(present, old.contents(present).revision)))
        tx.overwrite(obj, objState.revision, DataBuffer(Array[Byte](2)))
        abortOf(tx)
      objAfter <- client.read(obj)
    yield
      result should not be (None)
      objAfter.revision should be (objState.revision)

  atest("a guard on another key is unaffected by a write"):
    for
      kp <- allocateGuarded()
      obj <- allocate(0, Array[Byte](0))
      old <- client.read(kp)
      objState <- client.read(obj)
      _ <- overwriteKey(kp, old, present, 9)
      result <-
        val tx = client.newTransaction()
        tx.guardKeys(kp, None, List(SharedKeyGuard.Item.Present(other, old.contents(other).revision)))
        tx.overwrite(obj, objState.revision, DataBuffer(Array[Byte](2)))
        abortOf(tx)
      objAfter <- client.read(obj)
    yield
      result should be (None)
      objAfter.data.getByteArray.toList should be (List[Byte](2))

  // A backend commit replaces the object's state in a MapBackend (MapBackend.commit), so an unchanged instance at
  // every store, once every transaction is done, shows no store committed the object. The write that follows shows
  // that a commit would have been seen
  atest("a guard-only transaction makes no backend commit and leaves the object timestamp unchanged"):
    def backendStates(kp: KeyValueObjectPointer) = net.stores.map(_.get(kp.id))
    for
      kp <- allocateGuarded()
      before <- client.read(kp)
      _ <- net.waitForTransactionsToComplete()
      beforeStates = backendStates(kp)
      _ <-
        val tx = TestTransactions.replaySafe(client.newTransaction())
        tx.guardKeys(kp, None, List(SharedKeyGuard.Item.Present(present, before.contents(present).revision),
          SharedKeyGuard.Item.Absent(absent)))
        tx.commit()
      _ <- net.waitForTransactionsToComplete()
      afterStates = backendStates(kp)
      after <- client.read(kp)
      _ <- overwriteKey(kp, after, other, 7)
      _ <- net.waitForTransactionsToComplete()
      writtenStates = backendStates(kp)
    yield
      beforeStates.foreach(_ should not be (None))
      beforeStates.zip(afterStates).foreach((b, a) => (a.get eq b.get) should be (true))
      afterStates.zip(writtenStates).foreach((a, w) => (w.get eq a.get) should be (false))
      after.revision should be (before.revision)
      after.timestamp should be (before.timestamp)
      after.contents should be (before.contents)

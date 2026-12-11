package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, TestTransactions, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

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

  atest("a guard-only transaction makes no backend commit and leaves the object timestamp unchanged"):
    for
      kp <- allocateGuarded()
      before <- client.read(kp)
      _ <-
        val tx = TestTransactions.replaySafe(client.newTransaction())
        tx.guardKeys(kp, None, List(SharedKeyGuard.Item.Present(present, before.contents(present).revision),
          SharedKeyGuard.Item.Absent(absent)))
        tx.commit()
      after <- client.read(kp)
    yield
      after.revision should be (before.revision)
      after.timestamp should be (before.timestamp)
      after.contents should be (before.contents)

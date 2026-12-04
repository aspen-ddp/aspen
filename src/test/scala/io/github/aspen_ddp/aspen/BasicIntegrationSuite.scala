package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.Future
import scala.language.implicitConversions

class BasicIntegrationSuite extends IntegrationTestSuite {

  def k(n: Int): Key = Key(Array[Byte](n.toByte))

  /** Allocates a KeyValue object holding keys 1 through 5 (value of key n is Array(n * 10)) and links it
    * into the radicle under `radicleKey` */
  def allocateFiveKeyObject(radicleKey: Key): Future[KeyValueObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())

    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(radicleKey)), List(Insert(radicleKey, Array[Byte](1))))

    for
      pool <- client.getStoragePool(Radicle.poolId)
      kp <- pool.allocator.allocateKeyValueObject((1 to 5).map(n => k(n) -> Value(Array[Byte]((n * 10).toByte))).toMap)
      _ <- tx.commit()
    yield kp

  atest("Read subset of keys") {
    for
      kp <- allocateFiveKeyObject(k(101))
      subset <- client.readKeys(kp, k(2), k(4), k(9))
      noKeys <- client.readKeys(kp, Nil)
      full <- client.read(kp)
    yield
      subset.contents.keySet should be (Set(k(2), k(4)))
      subset.contents(k(2)).value.bytes.toList should be (List[Byte](20))
      subset.contents(k(4)).value.bytes.toList should be (List[Byte](40))
      subset.partial should be (true)

      noKeys.contents should be (empty)
      noKeys.partial should be (true)

      full.contents.keySet should be ((1 to 5).map(k).toSet)
      full.partial should be (false)
  }

  atest("Read key range") {
    for
      kp <- allocateFiveKeyObject(k(102))
      range <- client.readKeyRange(kp, k(2), k(4), ByteArrayKeyOrdering)
    yield
      range.contents.keySet should be (Set(k(2), k(3), k(4)))
      range.partial should be (true)
  }

  atest("Read metadata of KeyValue object") {
    for
      kp <- allocateFiveKeyObject(k(103))
      meta <- client.readMetadata(kp)
      full <- client.read(kp)
    yield
      meta.pointer should be (kp)
      meta.revision should be (full.revision)
      meta.refcount should be (full.refcount)
      meta.timestamp should be (full.timestamp)
  }

  atest("Read metadata of data object") {
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(k(104))), List(Insert(k(104), Array[Byte](1))))

    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject(Array[Byte](1, 2, 3))
      _ <- tx.commit()
      meta <- client.readMetadata(dp)
      full <- client.read(dp)
    yield
      meta.pointer should be (dp)
      meta.revision should be (full.revision)
      meta.refcount should be (full.refcount)
  }

  atest("Read metadata of deleted object") {
    for
      kp <- allocateFiveKeyObject(k(105))
      meta <- client.readMetadata(kp)
      tx = client.newTransaction()
      _ = tx.setRefcount(kp, meta.refcount, meta.refcount.decrement())
      _ <- tx.commit()
      optional <- client.readMetadataOptional(kp)
      failed <- recoverToSucceededIf[InvalidObject](client.readMetadata(kp))
    yield
      optional should be (None)
      failed
  }

  atest("Read radicle") {
    client.read(radicle).map( kvos => kvos.contents.isEmpty should be (false) )
  }

  atest("Empty transaction commits successfully") {
    val tx = client.newTransaction()
    for
      _ <- tx.commit()
    yield
      tx.result.isCompleted should be (true)
  }

  atest("Insert key value pair into radicle") {
    val key = Key(Array[Byte](100))
    val value = Value(Array[Byte](2))

    def update(kvos: KeyValueObjectState): Future[Unit] = {
      val tx = client.newTransaction()
      tx.update(radicle,
        Some(kvos.revision),
        None,
        List(KeyValueUpdate.DoesNotExist(key)),
        List(Insert(key, value.bytes)))

      tx.commit().map(_=>())
    }

    for {
      ikvos <- client.read(radicle)
      _ <- update(ikvos)
      kvos <- client.read(radicle)
    } yield {
      kvos.contents.isEmpty should be (false)
      kvos.contents.contains(key) should be (true)
      kvos.contents(key).value.bytes.length should be (1)
      kvos.contents(key).value.bytes(0) should be (2)
    }
  }

  atest("Allocate data object") {
    val key = Key(Array[Byte](100))
    val value = Value(Array[Byte](2))

    given tx: Transaction = client.newTransaction()

    for {
      ikvos <- client.read(radicle)

      _ = tx.update(radicle,
        Some(ikvos.revision),
        None,
        List(KeyValueUpdate.DoesNotExist(key)),
        List(Insert(key, value.bytes)))

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      dp <- alloc.allocateDataObject(Array[Byte](0))

      _ <- tx.commit().map(_=>())

      kvos <- client.read(radicle)
      dos <- client.read(dp)
    } yield {
      kvos.contents.isEmpty should be (false)
      kvos.contents.contains(key) should be (true)
      kvos.contents(key).value.bytes.length should be (1)
      kvos.contents(key).value.bytes(0) should be (2)
      dos.data.size should be (1)
    }
  }

  atest("Allocate KeyValue object") {
    val key = Key(Array[Byte](100))
    val value = Value(Array[Byte](2))

    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())

    tx.update(radicle,
      None,
      None,
      List(KeyValueUpdate.DoesNotExist(key)),
      List(Insert(key, value.bytes)))

    for {
      pool <- client.getStoragePool(Radicle.poolId)

      alloc = pool.allocator

      kp <- alloc.allocateKeyValueObject(Map(key -> value))

      _ <- tx.commit().map(_=>())

      kvos <- client.read(radicle)
      kvos2 <- client.read(kp)
    } yield {
      kvos.contents.isEmpty should be (false)
      kvos.contents.contains(key) should be (true)
      kvos.contents(key).value.bytes.length should be (1)
      kvos.contents(key).value.bytes(0) should be (2)

      kvos2.contents.isEmpty should be (false)
      kvos2.contents.contains(key) should be (true)
      kvos2.contents(key).value.bytes.length should be (1)
      kvos2.contents(key).value.bytes(0) should be (2)
    }
  }

  atest("Allocate and delete KeyValue object") {
    val key = Key(Array[Byte](100))
    val value = Value(Array[Byte](2))

    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())

    tx.update(radicle,
      None,
      None,
      List(KeyValueUpdate.DoesNotExist(key)),
      List(Insert(key, value.bytes)))

    for {
      pool <- client.getStoragePool(Radicle.poolId)

      alloc = pool.allocator

      kp <- alloc.allocateKeyValueObject(Map(key -> value))

      _ <- tx.commit().map(_ => ())

      kvos <- client.read(kp)

      tx2 = client.newTransaction()
      _ = tx2.setRefcount(kp, kvos.refcount, kvos.refcount.decrement())
      _ <- tx2.commit()
      //_=println(s"****************************************")
      //_=println(s"* Reading delete object ${kp.id}")
      okvos2 <- client.readOptional(kp)
      //_=println(s"###### Read Refcount: ${okvos2.get.refcount}")
    } yield {
      okvos2.isEmpty should be (true)
    }
  }

  atest("Allocate and update data object") {
    val key = Key(Array[Byte](100))
    val value = Value(Array[Byte](2))

    given tx: Transaction = client.newTransaction()

    for {
      ikvos <- client.read(radicle)

      _ = tx.update(radicle,
        Some(ikvos.revision),
        None,
        List(KeyValueUpdate.DoesNotExist(key)),
        List(Insert(key, value.bytes)))

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      dp <- alloc.allocateDataObject(Array[Byte](0))

      _ <- tx.commit().map(_=>())

      kvos <- client.read(radicle)

      tx2 = client.newTransaction()
      _ = tx2.overwrite(dp, ObjectRevision(tx.id), Array[Byte](5,6))

      _ <- tx2.commit()

      dos <- client.read(dp)
    } yield {
      kvos.contents.isEmpty should be (false)
      kvos.contents.contains(key) should be (true)
      kvos.contents(key).value.bytes.length should be (1)
      kvos.contents(key).value.bytes(0) should be (2)
      dos.data.size should be (2)
      dos.data.get(0) should be (5)
      dos.data.get(1) should be (6)
    }
  }
}

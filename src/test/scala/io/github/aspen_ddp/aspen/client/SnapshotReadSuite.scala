package io.github.aspen_ddp.aspen.client

import java.util.UUID

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.internal.read.SnapshotReader
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.Future
import scala.concurrent.duration.*

/** AspenClient.readSnapshot end to end. The between-pass tests run SnapshotReader with a plain reader that changes an
  * object after reading it in pass 1 and returns the state it read, as if the change had raced the read
  */
class SnapshotReadSuite extends IntegrationTestSuite:

  private val k1 = Key("k1")

  /** A DataObject and a KeyValue object holding k1, both linked from the radicle under a fresh key */
  private def allocate(): Future[(DataObjectPointer, KeyValueObjectPointer)] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    val link = Key(UUID.randomUUID().toString)
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(link)), List(Insert(link, Array[Byte](1))))
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject(Array[Byte](1, 2, 3))
      kp <- pool.allocator.allocateKeyValueObject(Map(k1 -> Value(Array[Byte](1))))
      _ <- tx.commit()
    yield (dp, kp)

  /** Overwrites `dp` (if given) and inserts k1 into `kp` (if given) at their current revisions; T's revision */
  private def write(dp: Option[DataObjectPointer], kp: Option[KeyValueObjectPointer]): Future[ObjectRevision] =
    val tx = client.newTransaction()
    for
      _ <- Future.sequence(dp.toList.map(p => client.read(p).map(s =>
        tx.overwrite(p, s.revision, DataBuffer(Array[Byte](9))))))
      _ <- Future.sequence(kp.toList.map(p => client.read(p).map(s =>
        tx.update(p, Some(s.revision), None, Nil, List(Insert(k1, Array[Byte](9)))))))
      _ <- tx.commit()
    yield tx.revision

  /** A plain reader whose first full read of `target` runs `race` on the state it read, then returns that state */
  private def racing(target: ObjectPointer)(race: ObjectState => Future[Unit]): ObjectReader =
    var raced = false
    new InterceptingReader(client, p =>
      if p == target && !raced then
        raced = true
        val read = p match
          case d: DataObjectPointer => client.read(d)
          case kv: KeyValueObjectPointer => client.read(kv)
        Some(read.flatMap(s => race(s).map(_ => s)))
      else
        None)

  /** A plain reader whose first full read of `target` returns `stale` */
  private def staleOnce(target: ObjectPointer, stale: ObjectState): ObjectReader =
    var served = false
    new InterceptingReader(client, p =>
      if p == target && !served then
        served = true
        Some(Future.successful(stale))
      else
        None)

  atest("quiet objects read in two passes") {
    for
      (dp, kp) <- allocate()
      r <- client.readSnapshot(List(SnapshotRead.Data(dp), SnapshotRead.KeyValue(kp)))
      d <- client.read(dp)
      kv <- client.read(kp)
    yield
      r.passes shouldBe 2
      r(SnapshotRead.Data(dp)).revision shouldBe d.revision
      r(SnapshotRead.KeyValue(kp)).revision shouldBe kv.revision
      r(SnapshotRead.KeyValue(kp)).contents.keySet shouldBe kv.contents.keySet
  }

  atest("a write between passes is detected") {
    for
      (dp, kp) <- allocate()
      written = scala.concurrent.Promise[ObjectRevision]()
      plain = racing(dp)(_ => write(Some(dp), None).map(written.success).map(_ => ()))
      r <- SnapshotReader.run(List(SnapshotRead.Data(dp), SnapshotRead.KeyValue(kp)), plain, client.settledReader, None)
      t <- written.future
    yield
      r(SnapshotRead.Data(dp)).revision shouldBe t
      r.passes shouldBe 4
  }

  atest("a masked transaction is not missed") {
    for
      (dp, kp) <- allocate()
      stale <- client.read(dp)
      t <- write(Some(dp), Some(kp))
      t2 <- write(None, Some(kp))
      plain = staleOnce(dp, stale)
      r <- SnapshotReader.run(List(SnapshotRead.Data(dp), SnapshotRead.KeyValue(kp)), plain, client.settledReader, None)
    yield
      r(SnapshotRead.Data(dp)).revision shouldBe t
      r(SnapshotRead.KeyValue(kp)).revision shouldBe t2
  }

  atest("a blind key insert between passes is detected") {
    for
      (dp, kp) <- allocate()
      inserted = scala.concurrent.Promise[ObjectRevision]()
      plain = racing(kp): _ =>
        val tx = TestTransactions.replaySafe(client.newTransaction())
        tx.update(kp, None, None, List(KeyValueUpdate.Exists(k1)), List(Insert(k1, Array[Byte](7))))
        tx.commit().map(_ => inserted.success(tx.revision)).map(_ => ())
      r <- SnapshotReader.run(List(SnapshotRead.KeyValue(kp)), plain, client.settledReader, None)
      t <- inserted.future
    yield
      r(SnapshotRead.KeyValue(kp)).contents(k1).revision shouldBe t
      r.passes shouldBe 3
  }

  atest("an object deleted between passes fails the read") {
    for
      (dp, kp) <- allocate()
      plain = racing(dp): s =>
        val tx = client.newTransaction()
        tx.setRefcount(dp, s.refcount, s.refcount.decrement())
        tx.commit().map(_ => ())
      failed <- recoverToSucceededIf[InvalidObject](
        SnapshotReader.run(List(SnapshotRead.Data(dp)), plain, client.settledReader, None))
    yield failed
  }

  atest("a deadline in the past fails at once") {
    for
      (dp, kp) <- allocate()
      failed <- recoverToSucceededIf[ReadTimeout](
        client.readSnapshot(List(SnapshotRead.Data(dp)), Some(Deadline.now - 1.second)))
    yield failed
  }

  atest("a key inserted into a range read between passes is detected") {
    val k2 = Key("k2")
    val range = (Key("a"), Key("z"))
    for
      (_, kp) <- allocate()
      inserted = scala.concurrent.Promise[ObjectRevision]()
      plain = new InterceptingReader(client, _ => None):
        private var raced = false
        override def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                                  comment: String): Future[KeyValueObjectState] =
          val read = client.readKeyRange(pointer, startKey, endKey, ordering, comment)
          if raced then
            read
          else
            raced = true
            read.flatMap: s =>
              val tx = TestTransactions.replaySafe(client.newTransaction())
              tx.update(kp, None, None, List(KeyValueUpdate.DoesNotExist(k2)), List(Insert(k2, Array[Byte](5))))
              tx.commit().map: _ =>
                inserted.success(tx.revision)
                s
      request = SnapshotRead.KeyRange(kp, range._1, range._2, ByteArrayKeyOrdering)
      r <- SnapshotReader.run(List(request), plain, client.settledReader, None)
      t <- inserted.future
    yield
      r(request).contents.keySet shouldBe Set(k1, k2)
      r(request).contents(k2).revision shouldBe t
      r.passes shouldBe 3
  }

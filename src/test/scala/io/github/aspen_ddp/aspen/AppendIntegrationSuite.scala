package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.client.{AppendNotSupported, AppendPosition, RangeReadNotSupported, RangedWrite, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.server.repair.{RepairPolicy, StoreRepairer}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.Future
import scala.concurrent.duration.{Duration, SECONDS}
import scala.language.implicitConversions
import scala.util.Random

/** End-to-end coverage of data object append and byte-range reads against live test networks. */
trait AppendIntegrationTests extends IntegrationTestSuite:

  /** Repair leaves an entry while its store may still join the entry's transaction (RepairTarget.mayJoinTransaction),
    * so the store-behind test waits out each missed transaction's forget floor, about the horizon. A 3 s horizon keeps
    * it fast; its transactions reach every store within milliseconds. Not below about 2 s, for slack under load
    * (ReplayIntegrationSuite)
    */
  private val storeBehindTest = "a store behind on appends is repaired and later appends still succeed"

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name == storeBehindTest then testHostOptions.copy(transactionHorizon = Duration(3, SECONDS))
    else testHostOptions

  private def ida: IDA = net.ida

  /** Bytes per row for slicing IDAs. Replication has no rows; any row size exercises it equally. */
  private def rowBytes: Int = ida match
    case a: RandomAccessReedSolomon => a.rowBytes
    case _ => 64

  private def bytesShouldMatch(actual: Array[Byte], expected: Array[Byte]): Unit =
    withClue("length: "):
      actual.length should be (expected.length)
    val mismatch = actual.indices.find(i => actual(i) != expected(i))
    withClue(s"bytes differ at index ${mismatch.getOrElse(-1)}: "):
      mismatch should be (None)

  private def chunkOf(rnd: Random, length: Int): Array[Byte] =
    val a = new Array[Byte](length)
    rnd.nextBytes(a)
    a

  private def sequentially[A, B](items: List[A])(f: A => Future[B]): Future[List[B]] =
    val reversed = items.foldLeft(Future.successful(List.empty[B])): (acc, item) =>
      acc.flatMap(rs => f(item).map(r => r :: rs))
    reversed.map(_.reverse)

  private def linkToRadicle(tx: Transaction, index: Int): Unit =
    val radicleKey = Key(Array[Byte](0x50, index.toByte))
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(radicleKey)),
              List(Insert(radicleKey, Array[Byte](1))))

  /** Allocates an empty DataObject linked from the radicle under a key derived from `index` */
  private def allocate(index: Int): Future[DataObjectPointer] = allocateWith(index, Array[Byte]())

  /** Allocates an object already holding `content`, linked from the radicle */
  private def allocateWith(index: Int, content: Array[Byte]): Future[DataObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    linkToRadicle(tx, index)
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject(DataBuffer(content))
      _ <- tx.commit()
    yield dp

  /** Allocates a DataObject with the bare allocateDataObject(), linked from the radicle */
  private def allocateBare(index: Int): Future[DataObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    linkToRadicle(tx, index)
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject()
      _ <- tx.commit()
    yield dp

  private def appendTo(pos: AppendPosition, chunk: Array[Byte]): Future[AppendPosition] =
    val tx = client.newTransaction()
    val next = tx.append(pos, DataBuffer(chunk))
    tx.commit().map(_ => next)

  /** Appends each chunk in turn, carrying the returned position forward */
  private def appendAll(start: AppendPosition, chunks: List[Array[Byte]]): Future[AppendPosition] =
    chunks.foldLeft(Future.successful(start)): (fpos, chunk) =>
      fpos.flatMap(pos => appendTo(pos, chunk))

  private def fullContent(chunks: List[Array[Byte]]): Array[Byte] =
    if chunks.isEmpty then Array[Byte]() else chunks.reduce(_ ++ _)

  private def silenceableSubsets: List[Set[Int]] =
    val maxSilenced = ida.width - ida.consistentRestoreThreshold
    (0 to maxSilenced).toList.flatMap: size =>
      (0 until ida.width).toList.combinations(size).map(_.toSet)

  private def storeIds(indices: Iterable[Int]): Set[StoreId] =
    indices.map(i => net.stores(i).storeId).toSet

  atest("single writer carries the position across 50 appends"):
    val rnd = new Random(1)
    val chunks = List.fill(50)(chunkOf(rnd, 1 + rnd.nextInt(2000)))
    for
      dp <- allocate(1)
      pos <- client.readAppendPosition(dp)
      last <- appendAll(pos, chunks)
      state <- client.read(dp)
      finalPos <- client.readAppendPosition(dp)
    yield
      val expected = fullContent(chunks)
      bytesShouldMatch(state.data.getByteArray, expected)
      last.length should be (expected.length)
      finalPos should be (last)

  atest("bare allocation reads as empty and accepts appends"):
    val chunks = List(Array[Byte](1, 2, 3), Array[Byte](4, 5))
    for
      dp <- allocateBare(1)
      empty <- client.read(dp)
      pos <- client.readAppendPosition(dp)
      _ <- appendAll(pos, chunks)
      state <- client.read(dp)
    yield
      empty.data.size should be (0)
      pos.length should be (0)
      bytesShouldMatch(state.data.getByteArray, fullContent(chunks))
      succeed

  atest("independent appender learns the position with a tail read"):
    val rnd = new Random(2)
    val chunks = List.fill(20)(chunkOf(rnd, 1 + rnd.nextInt(700)))
    for
      dp <- allocate(1)
      _ <- sequentially(chunks): chunk =>
             client.readAppendPosition(dp).flatMap(pos => appendTo(pos, chunk))
      state <- client.read(dp)
    yield
      bytesShouldMatch(state.data.getByteArray, fullContent(chunks))
      succeed

  atest("long sequence of 1-byte appends"):
    val chunks = List.tabulate(200)(i => Array[Byte]((i * 13 + 5).toByte))
    for
      dp <- allocate(1)
      pos <- client.readAppendPosition(dp)
      _ <- appendAll(pos, chunks)
      state <- client.read(dp)
    yield
      bytesShouldMatch(state.data.getByteArray, fullContent(chunks))
      succeed

  atest("range reads return exact logical bytes"):
    val rnd = new Random(3)
    val R = rowBytes
    // Build a 20 KiB object by appends
    val chunks = List.fill(20)(chunkOf(rnd, 1024))
    val content = fullContent(chunks)
    val L = content.length

    // Trailer-spill object: fewer than 8 bytes free in the final row, so a slicing IDA's trailer
    // lands in a new row. L % R is in (R-8, R).
    val spillLength = 4 * R - 4
    val spillContent = chunkOf(rnd, spillLength)

    def check(dp: DataObjectPointer, content: Array[Byte], offset: Int, length: Option[Int]): Future[Unit] =
      val len = content.length
      client.readRange(dp, offset, length).map: rs =>
        withClue(s"offset $offset length $length: "):
          val end = length.map(l => math.min(offset.toLong + l, len.toLong)).getOrElse(len.toLong)
          val expected = if offset >= len then Array[Byte]() else content.slice(offset, end.toInt)
          rs.offset should be (offset)
          bytesShouldMatch(rs.data.getByteArray, expected)
          val reachesEnd = length.forall(l => offset.toLong + l >= len)
          if reachesEnd && offset <= len then
            rs.objectLength should be (Some(len))
            rs.appendPosition.map(_.length) should be (Some(len))
          else if offset > len then
            // A window starting past the end of a slicing IDA's slices carries no trailer, so the
            // length may be unknown. It must never be wrong.
            rs.objectLength.foreach(_ should be (len))

    val offsets = List(0, 1, R - 1, R, L - 1, L, L + 100)
    val lengths = List(None, Some(0), Some(1), Some(500), Some(L + 5000))

    for
      dp <- allocate(1)
      pos <- client.readAppendPosition(dp)
      _ <- appendAll(pos, chunks)
      _ <- sequentially(for o <- offsets; l <- lengths yield (o, l))((o, l) => check(dp, content, o, l))
      // A bounded window stopping inside a row, and one whose end is past L
      _ <- check(dp, content, R + 3, Some(R / 2))
      _ <- check(dp, content, 2 * R - 5, Some(R + 7))
      _ <- check(dp, content, L - 10, Some(1000))
      sp <- allocateWith(2, spillContent)
      _ <- check(sp, spillContent, 0, None)
      _ <- check(sp, spillContent, spillLength - 10, Some(14))
      _ <- check(sp, spillContent, spillLength - 10, Some(10))
      _ <- check(sp, spillContent, spillLength - 3, Some(4))
      _ <- check(sp, spillContent, spillLength, Some(4))
      _ <- check(sp, spillContent, spillLength + 1, None)
      _ <- check(sp, spillContent, 3 * R, Some(R + 100))
    yield succeed

  atest("tailing follows new appends"):
    val rnd = new Random(4)
    val chunks = List.fill(15)(chunkOf(rnd, 1 + rnd.nextInt(300)))
    for
      dp <- allocate(1)
      pos <- client.readAppendPosition(dp)
      _ <- chunks.foldLeft(Future.successful((pos, 0))): (acc, chunk) =>
             acc.flatMap: (p, lastSeen) =>
               appendTo(p, chunk).flatMap: next =>
                 client.readRange(dp, lastSeen, None).map: rs =>
                   bytesShouldMatch(rs.data.getByteArray, chunk)
                   rs.appendPosition should be (Some(next))
                   (next, next.length)
    yield succeed

  atest("stale position aborts and leaves content intact"):
    val rnd = new Random(5)
    val base = chunkOf(rnd, 777)
    val a = chunkOf(rnd, 100)
    val b = chunkOf(rnd, 150)
    for
      dp <- allocate(1)
      pos0 <- client.readAppendPosition(dp)
      pos <- appendTo(pos0, base)
      txA = client.newTransaction()
      _ = txA.append(pos, DataBuffer(a))
      txB = client.newTransaction()
      _ = txB.append(pos, DataBuffer(b))
      ra <- txA.commit().map(_ => true).recover(_ => false)
      rb <- txB.commit().map(_ => true).recover(_ => false)
      state <- client.read(dp)
    yield
      withClue(s"A committed=$ra B committed=$rb: "):
        (ra != rb) should be (true)
      val winner = if ra then a else b
      bytesShouldMatch(state.data.getByteArray, base ++ winner)
      succeed

  atest("readRange, readAppendPosition and readRanges agree with the written content"):
    val rnd = new Random(11)
    val R = rowBytes
    val content = chunkOf(rnd, 3 * R + 21)
    val L = content.length
    def slice(offset: Int, length: Int): Array[Byte] =
      if offset >= L then Array[Byte]() else content.slice(offset, math.min(offset.toLong + length, L.toLong).toInt)
    val ranges = List((R + 1, 9), (R + 1, 9), (5, 2 * R), (R, R), (0, 0), (L, 4), (L + 3 * R, 4), (L - 3, 100), (0, L))
    for
      dp <- allocateWith(1, content)
      some <- client.readRange(dp, R + 2, Some(11))
      none <- client.readRange(dp, R + 2, None)
      empty <- client.readRange(dp, 4, Some(0))
      pos <- client.readAppendPosition(dp)
      noRanges <- client.readRanges(dp, Nil)
      results <- client.readRanges(dp, ranges)
    yield
      some.offset should be (R + 2)
      bytesShouldMatch(some.data.getByteArray, slice(R + 2, 11))
      none.offset should be (R + 2)
      bytesShouldMatch(none.data.getByteArray, slice(R + 2, Int.MaxValue))
      none.objectLength should be (Some(L))
      bytesShouldMatch(empty.data.getByteArray, Array[Byte]())
      pos.length should be (L)
      noRanges should be (Nil)
      results.length should be (ranges.length)
      ranges.zip(results).foreach: (range, rs) =>
        withClue(s"range $range: "):
          rs.offset should be (range._1)
          bytesShouldMatch(rs.data.getByteArray, slice(range._1, range._2))
      succeed

  atest("readRange with huge lengths and readRanges with negative arguments"):
    val rnd = new Random(12)
    val R = rowBytes
    val content = chunkOf(rnd, 3 * R + 21)
    for
      dp <- allocateWith(1, content)
      huge <- client.readRange(dp, R + 3, Some(Int.MaxValue))
      big <- client.readRange(dp, R + 3, Some(Int.MaxValue - R - 3))
      neg1 <- client.readRanges(dp, List((-1, 4))).map(_ => None).recover { case e => Some(e) }
      neg2 <- client.readRanges(dp, List((0, 4), (2, -1))).map(_ => None).recover { case e => Some(e) }
    yield
      bytesShouldMatch(huge.data.getByteArray, content.drop(R + 3))
      bytesShouldMatch(big.data.getByteArray, content.drop(R + 3))
      neg1.exists(_.isInstanceOf[IllegalArgumentException]) should be (true)
      neg2.exists(_.isInstanceOf[IllegalArgumentException]) should be (true)

  atest("readRanges returns each range's bytes in request order"):
    val rnd = new Random(7)
    val R = rowBytes
    val content = chunkOf(rnd, 3 * R + 17)
    val L = content.length
    // Unsorted, overlapping, row-crossing, past-the-end and empty ranges
    val ranges = List((R + 3, 10), (0, 5), (R - 2, R + 4), (L - 4, 10), (L + 50, 7), (L, 3), (5, 0), (0, L))
    for
      dp <- allocateWith(1, content)
      results <- client.readRanges(dp, ranges)
    yield
      results.length should be (ranges.length)
      ranges.zip(results).foreach: (range, rs) =>
        val (offset, length) = range
        withClue(s"range $range: "):
          rs.offset should be (offset)
          val expected =
            if offset >= L then Array[Byte]()
            else content.slice(offset, math.min(offset + length, L))
          bytesShouldMatch(rs.data.getByteArray, expected)
      succeed

  /** The content after applying non-overlapping writes, zero filling any gap past the end */
  private def applyWrites(content: Array[Byte], writes: List[RangedWrite]): Array[Byte] =
    val newLength = writes.map(_.end.toInt).foldLeft(content.length)(math.max)
    val result = new Array[Byte](newLength)
    System.arraycopy(content, 0, result, 0, content.length)
    writes.foreach(w => System.arraycopy(w.data, 0, result, w.offset, w.data.length))
    result

  atest("readRangedWriteState feeds ranged writes that commit"):
    val rnd = new Random(8)
    val R = rowBytes
    val content = chunkOf(rnd, 3 * R + 17)
    val L = content.length
    // Inside a row, across a row boundary, and extending past the end
    val writes = List(RangedWrite(2, chunkOf(rnd, 3)), RangedWrite(R - 2, chunkOf(rnd, 5)),
                      RangedWrite(L - 3, chunkOf(rnd, 10)))
    for
      dp <- allocateWith(1, content)
      state <- client.readRangedWriteState(dp, writes)
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes)
      _ <- tx.commit()
      after <- client.read(dp)
      next <- client.readAppendPosition(dp)
    yield
      state.length should be (L)
      bytesShouldMatch(after.data.getByteArray, applyWrites(content, writes))
      next.length should be (L + 7)
      succeed

  atest("readRangedWriteState supports a zero filled write beyond the end"):
    val rnd = new Random(9)
    val content = chunkOf(rnd, 100)
    val writes = List(RangedWrite(10, chunkOf(rnd, 4)), RangedWrite(130, chunkOf(rnd, 20)))
    for
      dp <- allocateWith(1, content)
      state <- client.readRangedWriteState(dp, writes)
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes, zeroFill = true)
      _ <- tx.commit()
      after <- client.read(dp)
    yield
      bytesShouldMatch(after.data.getByteArray, applyWrites(content, writes))
      succeed

  atest("a ranged write state made stale by a later commit aborts"):
    val rnd = new Random(10)
    val content = chunkOf(rnd, 100)
    val writes = List(RangedWrite(10, chunkOf(rnd, 4)))
    for
      dp <- allocateWith(1, content)
      state <- client.readRangedWriteState(dp, writes)
      pos <- client.readAppendPosition(dp)
      _ <- appendTo(pos, Array[Byte](1, 2, 3))
      tx = client.newTransaction()
      _ = tx.rangedWrites(state, writes)
      committed <- tx.commit().map(_ => true).recover(_ => false)
      after <- client.read(dp)
    yield
      committed should be (false)
      bytesShouldMatch(after.data.getByteArray, content ++ Array[Byte](1, 2, 3))
      succeed

  /** Host repair work is queued for the harness's event pump, which must run on the test thread */
  private def pumpUntilComplete[T](f: Future[T]): Future[T] =
    if f.isCompleted then
      f
    else
      Future { Thread.sleep(10); net.handleEvents() }.flatMap(_ => pumpUntilComplete(f))

  /** Drives the existing repair path: the missed-update finalization action records the store in the
    * pool's errorTree, and StoreRepairer scans each store's entries, reads the current object and
    * has the host install the store's re-encoded content (trailer included). Retried because the
    * errorTree entry is written asynchronously after the transaction.
    */
  /** The store the "store behind" tests hold back */
  private def laggingStore: StoreId = net.stores.last.storeId

  private def storeRevisions(id: ObjectId): List[Option[ObjectRevision]] =
    net.stores.toList.map(_.m.get(id).map(_.metadata.revision))

  private def repairUntilCurrent(id: ObjectId, revision: ObjectRevision, attempts: Int = 100): Future[Unit] =
    def current: Boolean = net.stores.forall(_.m.get(id).map(_.metadata.revision).contains(revision))
    if current then
      Future.successful(())
    else if attempts <= 0 then
      Future.failed(new AssertionError(
        s"repair never brought every store to $revision: " +
        net.stores.toList.map(_.m.get(id).map(_.metadata.revision))))
    else
      val repairer = StoreRepairer(client, net.smgr)
      for
        _ <- net.waitForTransactionsToComplete()
        _ <- sequentially((0 until ida.width).toList): i =>
               pumpUntilComplete(repairer.scan(net.stores(i).storeId, RepairPolicy.Default))
        _ <- net.waitForTransactionsToComplete()
        _ <- if current then Future.successful(()) else Future(Thread.sleep(50))
        _ <- repairUntilCurrent(id, revision, attempts - 1)
      yield ()

  atest(storeBehindTest):
    val rnd = new Random(6)
    val first = List.fill(20)(chunkOf(rnd, 1 + rnd.nextInt(500)))
    val second = List.fill(5)(chunkOf(rnd, 1 + rnd.nextInt(500)))
    for
      dp <- allocate(1)
      pos <- client.readAppendPosition(dp)
      mid <- net.withStoreBehind(laggingStore, dp.id)(appendAll(pos, first))
      before <- client.read(dp)
      _ = withClue("expected a store to be behind before repair: "):
            storeRevisions(dp.id).exists(!_.contains(mid.revision)) should be (true)
      _ <- repairUntilCurrent(dp.id, mid.revision)
      // Later appends apply as deltas on the repaired slices
      last <- net.withStoreBehind(laggingStore, dp.id)(appendAll(mid, second))
      after <- client.read(dp)
      _ = withClue("expected a store to be behind after the later appends: "):
            storeRevisions(dp.id).exists(!_.contains(last.revision)) should be (true)
      _ <- repairUntilCurrent(dp.id, last.revision)
      _ <- net.waitForTransactionsToComplete()
      results <- sequentially(silenceableSubsets): silenced =>
                   net.withReadSilenced(storeIds(silenced))(client.read(dp)).map(s => silenced -> s.data.getByteArray)
    yield
      bytesShouldMatch(before.data.getByteArray, fullContent(first))
      val expected = fullContent(first ++ second)
      last.length should be (expected.length)
      bytesShouldMatch(after.data.getByteArray, expected)
      results.foreach: (silenced, restored) =>
        withClue(s"silenced ${silenced.toList.sorted}: "):
          bytesShouldMatch(restored, expected)
      succeed


class ReplicationAppendIntegrationSuite extends IntegrationTestSuite with AppendIntegrationTests

class RandomAccessReedSolomonAppendIntegrationSuite extends IntegrationTestSuite with AppendIntegrationTests:
  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)

class NarrowRandomAccessReedSolomonAppendIntegrationSuite extends IntegrationTestSuite with AppendIntegrationTests:
  override def testIda: IDA = RandomAccessReedSolomon(4, 3, 3, 8)


/** KV objects, including partial reads, must keep working in an RandomAccessReedSolomon pool */
class RandomAccessReedSolomonBasicIntegrationSuite extends BasicIntegrationSuite:
  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)


class ClassicReedSolomonAppendRejectionSuite extends IntegrationTestSuite:
  override def testIda: IDA = ReedSolomon(5, 3, 4)

  private def allocate(): Future[DataObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject(DataBuffer(Array.tabulate[Byte](100)(_.toByte)))
      _ <- tx.commit()
    yield dp

  atest("bare allocation reads as empty"):
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    for
      pool <- client.getStoragePool(Radicle.poolId)
      dp <- pool.allocator.allocateDataObject()
      _ <- tx.commit()
      state <- client.read(dp)
    yield
      state.data.size should be (0)

  atest("readAppendPosition fails with RangeReadNotSupported"):
    for
      dp <- allocate()
      r <- client.readAppendPosition(dp).map(_ => None).recover { case e => Some(e) }
      r2 <- client.readRange(dp, 0, None).map(_ => None).recover { case e => Some(e) }
    yield
      r.exists(_.isInstanceOf[RangeReadNotSupported]) should be (true)
      r2.exists(_.isInstanceOf[RangeReadNotSupported]) should be (true)

  atest("readRanges and readRangedWriteState fail with RangeReadNotSupported"):
    for
      dp <- allocate()
      r <- client.readRanges(dp, List((0, 10), (20, 5))).map(_ => None).recover { case e => Some(e) }
      r2 <- client.readRanges(dp, Nil).map(_ => None).recover { case e => Some(e) }
      r3 <- client.readRangedWriteState(dp, List(RangedWrite(0, Array[Byte](1)))).map(_ => None)
              .recover { case e => Some(e) }
    yield
      r.exists(_.isInstanceOf[RangeReadNotSupported]) should be (true)
      r2.exists(_.isInstanceOf[RangeReadNotSupported]) should be (true)
      r3.exists(_.isInstanceOf[RangeReadNotSupported]) should be (true)

  atest("committing an append fails with AppendNotSupported"):
    for
      dp <- allocate()
      state <- client.read(dp)
      tx = client.newTransaction()
      _ = tx.append(AppendPosition(dp, state.revision, state.data.size), DataBuffer(Array[Byte](1, 2, 3)))
      r <- tx.commit().map(_ => None).recover { case e => Some(e) }
    yield
      r.exists(_.isInstanceOf[AppendNotSupported]) should be (true)

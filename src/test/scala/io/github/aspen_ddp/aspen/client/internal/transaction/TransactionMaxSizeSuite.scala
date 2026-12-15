package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.client.{AppendNotSupported, AppendPosition, DataObjectState, ObjectSizeLimitExceeded, RangedWrite, TransactionSizeLimitExceeded, RangedWriteState}
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp, SizeLimits}
import io.github.aspen_ddp.aspen.common.network.ClientId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key, KeyValueObjectPointer, KeyValueOperation, Metadata, ObjectId, ObjectRefcount, ObjectRevision, ObjectType, SetLeft, SetMin}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, RequirementError, SliceSizeExceeded, TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ObjectState, RequirementsChecker, RequirementsTesting}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class TransactionMaxSizeSuite extends AnyFunSuite with Matchers {

  private val pool = PoolId(new UUID(0, 0))
  private val dp = DataObjectPointer(ObjectId(new UUID(0, 1)), pool, Array[Byte]())
  private val kp = KeyValueObjectPointer(ObjectId(new UUID(0, 5)), pool, Array[Byte]())
  private val tx1 = TransactionId(new UUID(0, 2))
  private val rev1 = ObjectRevision(TransactionId(new UUID(0, 3)))

  private val maxSliceSize = 64L
  private val idas: List[IDA] = List(Replication(3, 2), ReedSolomon(5, 3, 4), RandomAccessReedSolomon(5, 3, 4, 8))
  private val appendable: List[IDA] = List(idas.head, idas.last)

  private def mkBuilder(): TransactionBuilder =
    val b = new TransactionBuilder(tx1, (_, _) => 0.toByte, ClientId(new UUID(0, 4)))
    b.replaySafe("test")
    b

  private def build(bldr: TransactionBuilder, ida: IDA, max: Option[Int]) =
    bldr.buildTransaction(Map(pool -> ida), Map(pool -> max), Map())

  private def buildKV(bldr: TransactionBuilder, ida: IDA, sliceLimit: Option[Int]) =
    bldr.buildTransaction(Map(pool -> ida),
      Map(pool -> sliceLimit.map(ida.maxObjectSize(_))), Map(pool -> sliceLimit))

  private def state(ida: IDA, length: Int): RangedWriteState =
    RangedWriteState.fromObject(DataObjectState(dp, rev1, ObjectRefcount(0, 1), HLCTimestamp.now, HLCTimestamp.now,
      ida, 0, DataBuffer(new Array[Byte](length))))

  private def expectExceeded(ptr: io.github.aspen_ddp.aspen.common.objects.ObjectPointer, max: Int, newLength: Long)(f: => Unit): Unit =
    val err = intercept[ObjectSizeLimitExceeded](f)
    err.objectPointer should be (ptr)
    err.newLength should be (newLength)
    err.maxObjectSize should be (max.toLong)

  test("overwrite of exactly maxObjectSize builds; one more byte throws") {
    idas.foreach: ida =>
      val max = ida.maxObjectSize(maxSliceSize)
      val b1 = mkBuilder()
      b1.overwrite(dp, rev1, DataBuffer(new Array[Byte](max)))
      build(b1, ida, Some(max))

      val b2 = mkBuilder()
      b2.overwrite(dp, rev1, DataBuffer(new Array[Byte](max + 1)))
      expectExceeded(dp, max, max + 1L)(build(b2, ida, Some(max)))
  }

  test("append growing to exactly maxObjectSize builds; one more byte throws") {
    appendable.foreach: ida =>
      val max = ida.maxObjectSize(maxSliceSize)
      val b1 = mkBuilder()
      b1.append(AppendPosition(dp, rev1, 10), DataBuffer(new Array[Byte](max - 10)))
      build(b1, ida, Some(max))

      val b2 = mkBuilder()
      b2.append(AppendPosition(dp, rev1, 10), DataBuffer(new Array[Byte](max - 9)))
      expectExceeded(dp, max, max + 1L)(build(b2, ida, Some(max)))
  }

  test("ranged write ending exactly at maxObjectSize builds; one byte over throws") {
    appendable.foreach: ida =>
      val max = ida.maxObjectSize(maxSliceSize)
      val b1 = mkBuilder()
      b1.rangedWrites(state(ida, 10), List(RangedWrite(max - 4, new Array[Byte](4))), true)
      build(b1, ida, Some(max))

      val b2 = mkBuilder()
      b2.rangedWrites(state(ida, 10), List(RangedWrite(max - 3, new Array[Byte](4))), true)
      expectExceeded(dp, max, max + 1L)(build(b2, ida, Some(max)))
  }

  test("data object allocation with initial content is limited") {
    idas.foreach: ida =>
      val max = ida.maxObjectSize(maxSliceSize)
      def allocate(len: Int): TransactionBuilder =
        val b = mkBuilder()
        b.addAllocatingObject(dp)
        b.overwrite(dp, ObjectRevision.Allocating, DataBuffer(new Array[Byte](len)))
        b.setRefcount(dp, ObjectRefcount.Allocating, ObjectRefcount(0, 1))
        b

      build(allocate(max), ida, Some(max))
      expectExceeded(dp, max, max + 1L)(build(allocate(max + 1), ida, Some(max)))
  }

  test("key-value allocation is limited by the stores' exact slice measure, at the KeyValue limit") {
    idas.foreach: ida =>
      def ops(keyLen: Int): List[KeyValueOperation] =
        List(Insert(Key(Array.fill[Byte](keyLen)(1)), new Array[Byte](37)), SetMin(Key(new Array[Byte](3))),
          SetLeft(new Array[Byte](11)))

      // Keys are replicated, so each extra key byte adds exactly one byte to every slice (while its length
      // varint stays one byte). A 60-byte key makes the store measure land exactly on the KeyValue limit, which the
      // pool's slice limit sets (IDA.maxKVSliceSize)
      val atLimit = 60
      val kvLimit = KVObjectState.allocationSliceSize(ida, ops(0)) + atLimit
      KVObjectState.allocationSliceSize(ida, ops(atLimit)) should be (kvLimit)
      val sliceLimit = Iterator.from(kvLimit).find(m => ida.maxKVSliceSize(m) == kvLimit).get
      sliceLimit should be > kvLimit

      def allocate(keyLen: Int): TransactionBuilder =
        val b = mkBuilder()
        b.addAllocatingObject(kp)
        b.update(kp, None, None, Nil, ops(keyLen))
        b

      /** The stores' votes on the per-store payloads the builder produced for the allocation */
      def storeErrors(keyLen: Int): List[Option[RequirementError]] =
        val (txd, updates, _) = buildKV(allocate(keyLen), ida, None)
        val reqs = txd.requirements.collect { case r: KeyValueUpdate => r }
        (0 until ida.width).toList.map: i =>
          val payload = updates(StoreId(pool, i.toByte)).localUpdates.find(_.objectId == kp.id).get.data
          val os = new ObjectState(kp.id, Metadata(ObjectRevision.Allocating, ObjectRefcount.Allocating,
            txd.startTimestamp), ObjectType.KeyValue, DataBuffer.Empty)
          val (oerrs, _) = RequirementsTesting.check(txd.transactionId, txd.startTimestamp, reqs,
            Map(kp.id -> os), Map(kp.id -> payload), Some(sliceLimit.toLong), Some(kvLimit.toLong),
            allocating = txd.allocatingObjects)
          oerrs.get(kp.id)

      buildKV(allocate(atLimit), ida, Some(sliceLimit))
      storeErrors(atLimit).foreach(_ should be (None))

      expectExceeded(kp, kvLimit, kvLimit + 1L)(buildKV(allocate(atLimit + 1), ida, Some(sliceLimit)))
      storeErrors(atLimit + 1).foreach(_ should be (Some(SliceSizeExceeded(kvLimit + 1L, kvLimit.toLong))))
  }

  test("an oversized append on an IDA without append support reports AppendNotSupported") {
    val rs = ReedSolomon(5, 3, 4)
    val max = rs.maxObjectSize(maxSliceSize)
    val b = mkBuilder()
    b.append(AppendPosition(dp, rev1, 10), DataBuffer(new Array[Byte](max)))
    intercept[AppendNotSupported](build(b, rs, Some(max)))
  }

  test("a pool without a limit still builds ordinary overwrites") {
    val ars = RandomAccessReedSolomon(5, 3, 4, 8)
    val b = mkBuilder()
    b.overwrite(dp, rev1, DataBuffer(new Array[Byte](100)))
    build(b, ars, None)
  }

  test("with no pool limit, an 8 MiB overwrite builds; one more byte throws at the global cap") {
    val cap = SizeLimits.MaxObjectBytes
    idas.foreach: ida =>
      val b1 = mkBuilder()
      b1.overwrite(dp, rev1, DataBuffer(new Array[Byte](cap)))
      build(b1, ida, None)

      val b2 = mkBuilder()
      b2.overwrite(dp, rev1, DataBuffer(new Array[Byte](cap + 1)))
      expectExceeded(dp, cap, cap + 1L)(build(b2, ida, None))
  }

  test("with no pool limit, an append reaching 8 MiB builds; one more byte throws at the global cap") {
    val cap = SizeLimits.MaxObjectBytes
    appendable.foreach: ida =>
      val b1 = mkBuilder()
      b1.append(AppendPosition(dp, rev1, cap - 10), DataBuffer(new Array[Byte](10)))
      build(b1, ida, None)

      val b2 = mkBuilder()
      b2.append(AppendPosition(dp, rev1, cap - 10), DataBuffer(new Array[Byte](11)))
      expectExceeded(dp, cap, cap + 1L)(build(b2, ida, None))
  }

  test("with no pool limit, a ranged write ending at 8 MiB builds; one byte over throws at the global cap") {
    val cap = SizeLimits.MaxObjectBytes
    appendable.foreach: ida =>
      val b1 = mkBuilder()
      b1.rangedWrites(state(ida, 10), List(RangedWrite(cap - 4, new Array[Byte](4))), true)
      build(b1, ida, None)

      val b2 = mkBuilder()
      b2.rangedWrites(state(ida, 10), List(RangedWrite(cap - 3, new Array[Byte](4))), true)
      expectExceeded(dp, cap, cap + 1L)(build(b2, ida, None))
  }

  test("a KV allocation past the cap-derived slice throws with no pool limit") {
    idas.foreach: ida =>
      val b = mkBuilder()
      b.addAllocatingObject(kp)
      b.update(kp, None, None, Nil, List(Insert(Key(Array[Byte](1)), new Array[Byte](SizeLimits.MaxObjectBytes))))
      val err = intercept[ObjectSizeLimitExceeded](buildKV(b, ida, None))
      err.objectPointer should be (kp)
      err.maxObjectSize should be (ida.maxKVSliceSize(ida.minSliceSizeFor(SizeLimits.MaxObjectBytes)))
  }

  private def fourDataPointers: List[DataObjectPointer] =
    (10 until 14).toList.map(i => DataObjectPointer(ObjectId(new UUID(0, i)), pool, Array[Byte]()))

  private def overwriteAll(ptrs: List[DataObjectPointer]): TransactionBuilder =
    val b = mkBuilder()
    val data = DataBuffer(new Array[Byte](SizeLimits.MaxObjectBytes))
    ptrs.foreach(b.overwrite(_, rev1, data))
    b

  test("four 8 MiB objects on a replicated pool exceed the per-store cap") {
    val ida = Replication(3, 2)
    val bldr = overwriteAll(fourDataPointers)
    var built: Option[TransactionDescription] = None
    bldr.onBuilt = Some(b => built = Some(b.description))
    val err = intercept[TransactionSizeLimitExceeded](build(bldr, ida, None))
    err.maxBytes should be (SizeLimits.MaxStoreTransactionBytes)
    err.storeId.poolId should be (pool)
    // Every store of the replicated pool counts the same bytes: the tie goes to the lowest index
    err.storeId.poolIndex should be (0)
    err.bytes should be (SizeLimits.storeTransactionBytes(built.get.serialize().size.toLong,
      Iterator.fill(4)(SizeLimits.MaxObjectBytes.toLong)))
  }

  test("the same four objects build on an erasure-coded pool, where no store exceeds the cap") {
    build(overwriteAll(fourDataPointers), ReedSolomon(5, 3, 4), None)
  }

  test("three 8 MiB objects build on a replicated pool") {
    build(overwriteAll(fourDataPointers.take(3)), Replication(3, 2), None)
  }

  test("a description over the cap with no data updates is rejected: every receiving store logs it") {
    // Requirements only (version bumps carry no data), made large by 64 KiB of store-locating content per pointer
    val ptrs = (0 until 520).toList.map: i =>
      DataObjectPointer(ObjectId(new UUID(1, i)), pool, new Array[Byte](64 * 1024))
    val bldr = mkBuilder()
    ptrs.foreach(bldr.bumpVersion(_, rev1))
    var built: Option[TransactionDescription] = None
    bldr.onBuilt = Some(b => built = Some(b.description))
    val err = intercept[TransactionSizeLimitExceeded](build(bldr, Replication(3, 2), None))
    err.maxBytes should be (SizeLimits.MaxStoreTransactionBytes)
    err.storeId should be (StoreId(pool, 0))
    err.bytes should be (SizeLimits.storeTransactionBytes(built.get.serialize().size.toLong, Iterator.empty))
    err.bytes should be > SizeLimits.MaxStoreTransactionBytes
  }

  test("a description just under the cap with no data updates builds") {
    val ptrs = (0 until 3).toList.map: i =>
      DataObjectPointer(ObjectId(new UUID(1, i)), pool, new Array[Byte](64 * 1024))
    val bldr = mkBuilder()
    ptrs.foreach(bldr.bumpVersion(_, rev1))
    val (_, updates, _) = build(bldr, Replication(3, 2), None)
    updates.values.forall(_.localUpdates.isEmpty) should be (true)
  }
}

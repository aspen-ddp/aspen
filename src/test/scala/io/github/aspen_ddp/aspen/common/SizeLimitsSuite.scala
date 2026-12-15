package io.github.aspen_ddp.aspen.common

import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, Replication, ReedSolomon}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.paxos.PersistentState
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, ObjectUpdate,
  TransactionDescription, TransactionDisposition, TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.server.crl.{CrlAdmission, TransactionRecoveryState}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class SizeLimitsSuite extends AnyFunSuite with Matchers:

  test("the caps are 8 MiB and 32 MiB"):
    SizeLimits.MaxObjectBytes should be (8 << 20)
    SizeLimits.MaxStoreTransactionBytes should be (32L << 20)

  test("storeTransactionBytes matches CrlAdmission.recoveredBytes"):
    val poolId = PoolId(new UUID(7, 1))
    val ida = Replication(3, 2)
    val ptr = DataObjectPointer(ObjectId(new UUID(7, 2)), poolId, Array[Byte]())
    val txd = TransactionDescription(TransactionId(new UUID(7, 4)), HLCTimestamp(1), ptr, 0,
      List(DataUpdate(ptr, ObjectRevision(TransactionId(new UUID(7, 3))), DataUpdateOperation.Overwrite)),
      Nil, None, Nil, Nil, ida, Map(poolId -> ida))
    val trs = TransactionRecoveryState(StoreId(poolId, 0), txd.serialize(),
      List(ObjectUpdate(ptr.id, DataBuffer(new Array[Byte](100))), ObjectUpdate(ptr.id, DataBuffer(new Array[Byte](0)))),
      TransactionDisposition.VoteCommit, TransactionStatus.Unresolved, PersistentState.initial)
    SizeLimits.storeTransactionBytes(trs.serializedTxd.size, trs.objectUpdates.iterator.map(_.data.size.toLong)) should be (
      CrlAdmission.recoveredBytes(trs))

  test("minSliceSizeFor is the tightest slice holding the object"):
    val idas: List[IDA] = List(Replication(3, 2), ReedSolomon(5, 3, 4), RandomAccessReedSolomon(5, 3, 4, 8))
    for ida <- idas; n <- List(1, 1000, SizeLimits.MaxObjectBytes) do
      val s = ida.minSliceSizeFor(n)
      ida.maxObjectSize(s) should be >= n
      if s > ida.minSliceSize then
        ida.maxObjectSize(s - 1) should be < n

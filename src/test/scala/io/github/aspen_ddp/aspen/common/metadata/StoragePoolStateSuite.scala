package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.backend.RocksDBConfig
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class StoragePoolStateSuite extends AnyFunSuite with Matchers:

  private val idas: List[IDA] = List(Replication(3, 2), ReedSolomon(5, 3, 4), RandomAccessReedSolomon(5, 3, 4, 8))

  private def pool(ida: IDA, declared: Option[Int], backend: Option[Int] = None) =
    StoragePoolState(PoolId(UUID.randomUUID()), "p", ida, declared, Array.empty, RocksDBConfig(backend),
      StorageDeviceSetId(UUID.randomUUID()), StoragePoolGroupId(UUID.randomUUID()))

  test("a pool with no declared or backend limit is capped at the global object size"):
    idas.foreach: ida =>
      val ps = pool(ida, None)
      ps.maxObjectSize should be (Some(SizeLimits.MaxObjectBytes))
      ps.effectiveMaxSliceSize should be (Some(ida.minSliceSizeFor(SizeLimits.MaxObjectBytes).toInt))
      ps.declaredMaxSliceSize should be (None)

  test("a declared limit below the cap is kept, whether declared by the pool or its backend"):
    idas.foreach: ida =>
      pool(ida, Some(64)).effectiveMaxSliceSize should be (Some(64))
      pool(ida, Some(64)).maxObjectSize should be (Some(ida.maxObjectSize(64)))
      pool(ida, Some(1 << 30), Some(64)).effectiveMaxSliceSize should be (Some(64))

  test("a declared limit above the cap is clamped"):
    idas.foreach: ida =>
      val ps = pool(ida, Some(1 << 30))
      ps.effectiveMaxSliceSize should be (Some(ida.minSliceSizeFor(SizeLimits.MaxObjectBytes).toInt))
      ps.maxObjectSize should be (Some(SizeLimits.MaxObjectBytes))

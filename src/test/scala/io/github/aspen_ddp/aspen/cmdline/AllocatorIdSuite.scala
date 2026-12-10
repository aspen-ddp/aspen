package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.metadata.IDAPolicy
import io.github.aspen_ddp.aspen.common.Radicle

import scala.concurrent.{ExecutionContext, Future}

class AllocatorIdSuite extends IntegrationTestSuite:

  private def bootstrapPoolName(): Future[String] =
    given ExecutionContext = executionContext
    client.listStoragePools().map(_.find(_._2 == Radicle.poolId).get._1)

  atest("A pool and a group resolve by name"):
    given ExecutionContext = executionContext
    for
      poolName <- bootstrapPoolName()
      groupId <- client.createAllocationGroup("a-group", level = 0, idaPolicy = IDAPolicy.AllowAll)
      _ <- waitForTransactionsToComplete()
      pool <- CommandSupport.allocatorId(client, poolName)
      group <- CommandSupport.allocatorId(client, "a-group")
    yield
      pool should be (PoolObjectAllocatorId(Radicle.poolId))
      group should be (GroupObjectAllocatorId(groupId))

  atest("A UUID resolves in either case"):
    given ExecutionContext = executionContext
    for
      groupId <- client.createAllocationGroup("a-group", level = 0, idaPolicy = IDAPolicy.AllowAll)
      _ <- waitForTransactionsToComplete()
      pool <- CommandSupport.allocatorId(client, Radicle.poolId.uuid.toString.toUpperCase)
      group <- CommandSupport.allocatorId(client, groupId.uuid.toString)
    yield
      pool should be (PoolObjectAllocatorId(Radicle.poolId))
      group should be (GroupObjectAllocatorId(groupId))

  atest("An unknown name fails with a ConfigError"):
    given ExecutionContext = executionContext
    recoverToExceptionIf[ConfigError](CommandSupport.allocatorId(client, "nothing")).map: err =>
      err.getMessage should include ("'nothing'")

  atest("A name shared by a pool and a group fails with a ConfigError, and the UUID of either resolves"):
    given ExecutionContext = executionContext
    for
      poolName <- bootstrapPoolName()
      groupId <- client.createAllocationGroup(poolName, level = 0, idaPolicy = IDAPolicy.AllowAll)
      _ <- waitForTransactionsToComplete()
      err <- recoverToExceptionIf[ConfigError](CommandSupport.allocatorId(client, poolName))
      group <- CommandSupport.allocatorId(client, groupId.uuid.toString)
    yield
      err.getMessage should include ("Give the UUID of one")
      group should be (GroupObjectAllocatorId(groupId))

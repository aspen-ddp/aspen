package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.common.eventlog.EventLogDurableService
import io.github.aspen_ddp.aspen.common.network.snapshot.NetworkCachingService
import io.github.aspen_ddp.aspen.common.rebalancing.RebalancingDurableService
import io.github.aspen_ddp.aspen.compute.systemtask.SystemTaskExecutorService

object TypeFactories:

  val factories: List[RegisteredTypeFactory] = List(
    RebalancingDurableService,
    SystemTaskExecutorService,
    NetworkCachingService,
    EventLogDurableService
  )
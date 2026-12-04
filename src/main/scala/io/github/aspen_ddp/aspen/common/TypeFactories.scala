package io.github.aspen_ddp.aspen.common

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.internal.allocation.{FsifIndexAllocationStrategy, FsifReleaseIndicesTask}
import io.github.aspen_ddp.aspen.common.eventlog.DroppedEvent
import io.github.aspen_ddp.aspen.common.metadata.management.{FailedStorageDeviceDurableTask, MigratePoolToSetDurableTask, UpdateAllocationGroupUsageTask}

object TypeFactories:

  val factories: List[RegisteredTypeFactory] = List(
    UpdateAllocationGroupUsageTask,
    MigratePoolToSetDurableTask,
    FailedStorageDeviceDurableTask,
    FsifIndexAllocationStrategy,
    FsifReleaseIndicesTask,
    DroppedEvent
  )

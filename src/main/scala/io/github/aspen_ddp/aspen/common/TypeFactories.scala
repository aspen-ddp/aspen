package io.github.aspen_ddp.aspen.common

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.internal.allocation.{FsifIndexAllocationStrategy, FsifReleaseIndicesTask}
import io.github.aspen_ddp.aspen.common.eventlog.DroppedEvent
import io.github.aspen_ddp.aspen.common.metadata.management.{FailedStorageDeviceDurableTask, MigratePoolToSetDurableTask, UpdateAllocationGroupUsageTask, UpdatePoolGroupDurableTask}

object TypeFactories:

  val factories: List[RegisteredTypeFactory] = List(
    UpdateAllocationGroupUsageTask,
    MigratePoolToSetDurableTask,
    UpdatePoolGroupDurableTask,
    FailedStorageDeviceDurableTask,
    FsifIndexAllocationStrategy,
    FsifReleaseIndicesTask,
    DroppedEvent
  )

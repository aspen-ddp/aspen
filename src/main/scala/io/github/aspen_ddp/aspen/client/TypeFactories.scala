package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.client.internal.allocation.{AllocationFinalizationAction, DeletionFinalizationAction}
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateFinalizationAction
import io.github.aspen_ddp.aspen.client.tkvl.{JoinFinalizationAction, KVObjectRootManager, SplitFinalizationAction, TailRemovalFinalizationAction}

object TypeFactories:

  val factories: List[RegisteredTypeFactory] = List(
    KVObjectRootManager,
    SplitFinalizationAction,
    JoinFinalizationAction,
    TailRemovalFinalizationAction,
    AllocationFinalizationAction,
    DeletionFinalizationAction,
    MissedUpdateFinalizationAction,
  )
  

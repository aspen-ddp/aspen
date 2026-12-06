package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.transaction.{CarriedRevisions, RequirementError, TransactionId, TransactionRequirement}

/** RequirementsChecker.check and RequirementsApplyer.apply for tests whose requirements are the whole description:
  * the carried-revision proofs are taken from `requirements`, as a Tx takes them from its description
  */
object RequirementsTesting:
  def check(transactionId: TransactionId,
            txTimestamp: HLCTimestamp,
            requirements: List[TransactionRequirement],
            objects: Map[ObjectId, ObjectState],
            objectUpdates: Map[ObjectId, DataBuffer],
            maxSliceSize: Option[Long] = None,
            maxKVSliceSize: Option[Long] = None,
            applying: Boolean = false,
            nanoTime: () => Long = () => System.nanoTime(),
            allocatedOver: Set[ObjectId] = Set(),
            allocating: Set[ObjectId] = Set()): (Map[ObjectId, RequirementError], List[RequirementError]) =
    RequirementsChecker.check(transactionId, txTimestamp, requirements, objects, objectUpdates, maxSliceSize,
      maxKVSliceSize, applying, nanoTime, allocatedOver, allocating, CarriedRevisions.Proofs.of(requirements))

  def apply(transactionId: TransactionId,
            timestamp: HLCTimestamp,
            requirements: List[TransactionRequirement],
            objects: Map[ObjectId, ObjectState],
            objectUpdates: Map[ObjectId, DataBuffer],
            maxSliceSize: Option[Long] = None,
            maxKVSliceSize: Option[Long] = None,
            allocatedOver: Set[ObjectId] = Set(),
            allocating: Set[ObjectId] = Set()): RequirementsApplyer.Result =
    RequirementsApplyer.apply(transactionId, timestamp, requirements, objects, objectUpdates, maxSliceSize,
      maxKVSliceSize, allocatedOver, allocating, CarriedRevisions.Proofs.of(requirements))

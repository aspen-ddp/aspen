package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, SteppedDurableTask, TaskExecutor}

import java.util.UUID
import scala.concurrent.Future

/** A system DurableTask that clears the bitmap bits of indices freed by FSIF pool deletions whose transaction
  * called `deferAllocationRelease()`. One task covers every FSIF pool the transaction deleted from. It is enrolled in
  * the deleting transaction, so it exists iff the delete committed. Each step frees the indices of one bitmap, so its
  * transaction waits only for that bitmap's other users. The step's commit records it done, so no index is freed twice.
  */
object FsifReleaseIndicesTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("5e2b7c91-0d4a-4f63-b8e5-a17c3f9d2e48")

  /** One state entry per bitmap: this prefix, the pool's UUID, a colon and the bitmap's number, mapping to the encoded
    * indices, which are the pool's */
  private val PoolPrefix = "pool:"

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    new FsifReleaseIndicesTask(pointer, client)

  /** Enrolls a task, within the transaction, that clears the bits of the indices given for each pool and bitmap */
  def prepare(client: AspenClient, release: Map[(PoolId, Int), Seq[Int]])(using Transaction): Future[Unit] =
    val initial = SteppedDurableTask.getInitialContent(release.map: (target, indices) =>
      val (poolId, bitmap) = target
      s"$PoolPrefix${poolId.uuid}:$bitmap" -> FsifIndexBitmap.encodeIndices(indices))._2.bytes
    client.prepareSystemDurableTask(typeUUID, Map(SteppedDurableTask.StepStateKey -> initial))

class FsifReleaseIndicesTask(taskPointer: DurableTaskPointer, client: AspenClient)
  extends SteppedDurableTask(taskPointer, client):

  import FsifReleaseIndicesTask.*

  /** Clears the bits of one state entry's indices. The state is kept as it is, so stepsFor always gives the same steps */
  private def release(key: String)(tx: Transaction, state: Map[String, Array[Byte]],
                                   stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    val poolId = PoolId(UUID.fromString(key.drop(PoolPrefix.length).takeWhile(_ != ':')))
    client.getStoragePool(poolId).flatMap: pool =>
      pool.allocationStrategy match
        case strategy: FsifIndexAllocationStrategy.Strategy =>
          strategy.prepareRelease(poolId, FsifIndexBitmap.decodeIndices(state(key)))
        case other =>
          Future.failed(StopRetrying(new IllegalStateException(
            s"FSIF index release: pool $poolId uses ${other.getClass.getName}, not the FSIF allocation strategy")))
    .map(_ => state)

  /** Unused: the steps follow from the state */
  val steps: Array[SteppedDurableTask.Step] = Array.empty

  /** One step per entry, in key order, which is the same after a restart */
  override protected def stepsFor(state: Map[String, Array[Byte]]): Array[SteppedDurableTask.Step] =
    state.keys.filter(_.startsWith(PoolPrefix)).toArray.sorted.map(key => release(key))

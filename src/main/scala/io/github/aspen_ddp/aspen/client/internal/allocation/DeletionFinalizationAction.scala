package io.github.aspen_ddp.aspen.client.internal.allocation
import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import io.github.aspen_ddp.aspen.client.{AspenClient, FinalizationAction, FinalizationActionFactory, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.{FinalizationActionId, SerializedFinalizationAction, TransactionDescription}

import scala.concurrent.{ExecutionContext, Future}

/** Removes a deleted object's entry from its pool's allocation tree, in a batch with the other removals that wait for
  * the same pool (`StoragePool.allocationTreeRemovals`). It completes once the transaction that removes the entry has
  * committed, or if the tree does not hold it. A failure fails the action, and the driver starts the finalizer again
  * (FinalizerRunner.start)
  */
class DeletionFinalizationAction(val client: AspenClient,
                                 val txd: TransactionDescription,
                                 val deletedObject: ObjectPointer) extends FinalizationAction {

  private val entry = new AllocationTreeEntry[Unit](client, deletedObject.poolId, Key(deletedObject.id.toBytes), (),
    _.allocationTreeRemovals)

  logger.debug(s"Created DeletionFinalizationAction for object ${deletedObject.id}")

  def complete: Future[Unit] = entry.complete

  def execute(): Unit = entry.record()

  /** Takes the removal out of the queue and fails the action, unless it is in a batch already */
  override def cancel(): Unit = entry.cancel()
}

object DeletionFinalizationAction extends RegisteredTypeFactory with FinalizationActionFactory {
  val typeUUID: UUID = UUID.fromString("35A0AA38-F066-406F-9778-287F7C49012C")

  /** The batcher of the removals from a pool's allocation tree */
  private[aspen] def batcher(client: AspenClient,
                             poolId: PoolId,
                             allocationTree: TieredKeyValueList): AllocationTreeBatcher[Unit] =
    given ExecutionContext = client.clientContext
    AllocationTreeEntry.batcher(client, allocationTree, s"Allocation tree removals of pool ${poolId.uuid}"): entries =>
      remove(client, allocationTree, entries.map(_._1)).map(_ => Map())

  /** Removes `keys` from `tree` in one transaction, whichever nodes hold them. Keys it does not hold stage nothing. One
    * key alone is removed without reading its whole node, up to 1 MiB from every store, if that is large
    */
  private[allocation] def remove(client: AspenClient, tree: TieredKeyValueList, keys: List[Key]): Future[Unit] =
    given ExecutionContext = client.clientContext
    client.transact: tx =>
      given Transaction = tx
      keys match
        case key :: Nil => tree.deleteByKeyRead(key)
        case _ => tree.prepareUpdates(Nil, keys)

  def createFinalizationAction(client: AspenClient,
                               txd: TransactionDescription,
                               data: Array[Byte]): FinalizationAction = {
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    val deletedObject = ObjectPointer.fromByteBuffer(bb)

    new DeletionFinalizationAction(client, txd, deletedObject)
  }

  def createSerializedFA(deletedObject: ObjectPointer): SerializedFinalizationAction = {
    SerializedFinalizationAction(FinalizationActionId(typeUUID), deletedObject.toArray)
  }

  def addToTransaction(deletedObject: ObjectPointer,
                       tx: Transaction): Unit = {
    tx.addFinalizationAction(FinalizationActionId(typeUUID), Some(deletedObject.toArray))
  }

}


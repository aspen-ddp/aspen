package io.github.aspen_ddp.aspen.client.internal.allocation
import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import io.github.aspen_ddp.aspen.client.{AspenClient, FinalizationAction, FinalizationActionFactory, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{FinalizationActionId, SerializedFinalizationAction, TransactionDescription}
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future, Promise}

class DeletionFinalizationAction(val client: AspenClient,
                                 val txd: TransactionDescription,
                                 val deletedObject: ObjectPointer) extends FinalizationAction {

  given ExecutionContext = client.clientContext

  private val completionPromise: Promise[Unit] = Promise()
  
  logger.debug(s"Created DeletionFinalizationAction for object ${deletedObject.id}")

  def complete: Future[Unit] = completionPromise.future

  /** Every action of a pool removes one key from its allocation tree, reading the whole node that holds it (up to
    * 1 MiB, from every store) on every attempt. The removals do not collide, each requiring and locking only its own
    * key, but a burst of deletions ran all these reads at once and exhausted the host's heap. Limited per pool, as
    * AllocationFinalizationAction is and for the same reasons
    */
  override def limitKey: Option[Any] = Some(deletedObject.poolId)

  def execute(): Unit = {
    val fcomplete = client.retryStrategy.retryUntilSuccessful {
      for {
        pool <- client.getStoragePool(deletedObject.poolId)
        tx = client.newTransaction()
        _ <- pool.allocationTree.delete(Key(deletedObject.id.toBytes))(using tx)
        _ <- tx.commit()
      } yield ()
    }
    // A failure fails the action, and the driver starts the finalizer again (FinalizerRunner.start)
    completionPromise.completeWith(fcomplete)
  }
}

object DeletionFinalizationAction extends RegisteredTypeFactory with FinalizationActionFactory {
  val typeUUID: UUID = UUID.fromString("35A0AA38-F066-406F-9778-287F7C49012C")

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


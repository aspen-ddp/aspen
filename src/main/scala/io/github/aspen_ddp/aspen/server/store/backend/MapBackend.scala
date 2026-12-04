package io.github.aspen_ddp.aspen.server.store.backend
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Metadata, ObjectId, ObjectType, ReadError}
import io.github.aspen_ddp.aspen.common.store.{ReadState, StoreId}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.objects.ObjectPointer
import io.github.aspen_ddp.aspen.server.store.ObjectState

import scala.concurrent.{Future, Promise}

/** An in-memory backend for tests. It gives no durability: a commit's completion means only that the map holds it,
  * so a crash loses the store's data whatever the CRL holds, and the CRL's record of a committed transaction may be
  * deleted (Frontend, after the backend commit) with nothing durable left (crash-recovery-log 3.4). No
  * BackendOpener constructs it. A backend used outside tests must complete a commit only once it is durable (RocksDB:
  * synced writes; FSIF: the journal force)
  */
class MapBackend(val storeId: StoreId) extends Backend {

  private var chandler: Option[CompletionHandler] = None

  var m: Map[ObjectId, ObjectState] = Map()

  override def close(): Future[Unit] = Future.unit
  
  override def estimateSize(): Long = 0
  
  override def path: os.Path = os.root

  override def setCompletionHandler(handler: CompletionHandler): Unit = {
    chandler = Some(handler)
  }

  override def bootstrapAllocate(objectId: ObjectId,
                                 objectType: ObjectType.Value,
                                 metadata: Metadata,
                                 data: DataBuffer): Unit = {
    val os = new ObjectState(objectId, metadata, objectType, data)

    m += (objectId -> os)
  }

  override def bootstrapOverwrite(objectId: ObjectId, data:DataBuffer): Unit = {
    m(objectId).data = data
  }

  override def rebuildWrite(pointer: ObjectPointer,
                   objectType: ObjectType.Value,
                   metadata: Metadata,
                   data: DataBuffer): Future[Unit] =
    m += (pointer.id -> new ObjectState(pointer.id, metadata, objectType, data))
    Future.unit

  /** In memory: nothing to force */
  def rebuildFlush(): Future[Unit] = Future.unit

  override def read(pointer: ObjectPointer): Unit = {
    chandler.foreach { handler =>
      val objectId = pointer.id
      m.get(objectId) match {
        case None =>
          handler.complete(Read(storeId, objectId, Right(ReadError.ObjectNotFound)))
        case Some(os) =>
          val rs = ReadState(os.objectId, os.metadata, os.objectType, os.data, Set())
          handler.complete(Read(storeId, objectId, Left(rs)))
      }
    }
  }

  override def commit(state: CommitState, transactionId: TransactionId): Unit = {
    val os = new ObjectState(objectId = state.objectId,
      metadata = state.metadata,
      objectType = state.objectType,
      data = state.data)
    m += (state.objectId -> os)
    chandler.foreach { handler =>
      handler.complete(Commit(storeId, state.objectId, transactionId, Left(())))
    }
  }

  def get(objectId: ObjectId): Option[ObjectState] = m.get(objectId)

  override def repair(state: CommitState, complete: Promise[Unit]): Unit =
    val os = new ObjectState(objectId = state.objectId,
      metadata = state.metadata,
      objectType = state.objectType,
      data = state.data)
    m += (state.objectId -> os)
    complete.success(())

  override def repairDelete(objectId: ObjectId, storePointer: Array[Byte], complete: Promise[Unit]): Unit =
    // Objects are keyed by ObjectId alone, so the storePointer is not needed here.
    m -= objectId
    complete.success(())
}

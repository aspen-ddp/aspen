package io.github.aspen_ddp.aspen.server.store.backend

import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ReadError}
import io.github.aspen_ddp.aspen.common.store.{ReadState, StoreId}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

sealed abstract class Completion {
  val storeId: StoreId
}

case class Read(storeId: StoreId,
                objectId: ObjectId,
                result: Either[ReadState, ReadError.Value]) extends Completion

case class Commit(storeId: StoreId,
                  objectId: ObjectId,
                  transactionId: TransactionId,
                  result: Either[Unit, CommitError.Value]) extends Completion
package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.AspenError
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{ObjectPointer, ObjectRefcount}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import java.util.UUID

sealed abstract class TransactionError extends AspenError

abstract class TransactionCreationError extends TransactionError

/** Used if multiple data modifications are attempted on the same object within a single transaction */
final case class MultipleDataUpdatesToObject(objectPointer:ObjectPointer) extends TransactionCreationError

/** Used if revision modifications and revision-locks are applied to the same object */
final case class ConflictingRequirements(objectPointer:ObjectPointer) extends TransactionCreationError

/** Used if an append is attempted on an object whose pool IDA does not support appends (e.g. classic ReedSolomon) */
final case class AppendNotSupported(objectPointer:ObjectPointer, ida: IDA) extends TransactionCreationError

/** Used if a ranged write is attempted on an object whose pool IDA does not support them (e.g. classic ReedSolomon) */
final case class RangeWriteNotSupported(objectPointer:ObjectPointer, ida: IDA) extends TransactionCreationError

/** Used if a ranged write starts beyond the current end of the object and zero fill was not requested */
final case class RangeWriteBeyondEnd(objectPointer:ObjectPointer, currentLength: Int, offset: Int) extends TransactionCreationError

/** Used if an overwrite, append, ranged write or allocation's initial content would make an object larger than
  * the pool's derived `maxObjectSize` (its `maxSliceSize` converted through the pool's IDA), which never exceeds the
  * global cap `SizeLimits.MaxObjectBytes` (8 MiB) or the largest length the pool's IDA can represent; a pool with no
  * declared limit is held to the cap. `maxObjectSize` is the limit that applied.
  *
  * For the initial content of a key-value object allocation the check is made on slices instead: `newLength` is
  * the slice each store would hold (`KVObjectState.allocationSliceSize`) and `maxObjectSize` is the pool's
  * effective slice limit (`StoragePool.maxSliceSize`), since that is what the stores enforce for key-value objects.
  */
final case class ObjectSizeLimitExceeded(objectPointer:ObjectPointer, newLength: Long, maxObjectSize: Long) extends TransactionCreationError

/** The transaction would give `storeId` more than `maxBytes` (`SizeLimits.MaxStoreTransactionBytes`, 32 MiB) to log:
  * `bytes` is what `SizeLimits.storeTransactionBytes` counts for its serialized description and object data. Every
  * store of every referenced object receives the description, so a store with no object data counts too. Stores
  * refuse such a transaction (`StoreAdmission`, Oversized), so the builder rejects it. When several stores exceed it,
  * the one with the most bytes is reported (lowest StoreId on a tie). Replicated pools send every store each whole
  * object; erasure-coded pools send about 1/k of it
  */
final case class TransactionSizeLimitExceeded(storeId: StoreId, bytes: Long, maxBytes: Long) extends TransactionCreationError

/** Thrown when a transaction has no pin (see `Pins`: an update at a required revision, a version bump, a key update
  * that requires the key's revision while writing that key, or a refcount change) and was not marked with
  * `Transaction.replaySafe`. Replaying such a transaction after it committed would succeed a second time, so the
  * builder refuses it. `found` says, per requirement, why it is not a pin (`Pins.whyUnpinned`); the exception's message
  * carries it with the ways to add a pin.
  */
final case class UnpinnedTransaction(transactionId: TransactionId, found: List[String] = Nil)
  extends TransactionCreationError:
  override def getMessage: String =
    val held =
      if found.isEmpty then "It has no requirement on any object."
      else found.mkString("It has:\n  ", "\n  ", "")
    s"Transaction $transactionId has no pin and is not marked replay-safe: a delayed replay of it after it commits " +
      "could commit again. Add a pin: a data overwrite or version bump at the object's revision as read, a KeyValue " +
      "update with a required revision, a KeyRevision on a key the same update inserts or deletes, or a refcount " +
      "change; or, if a replay is provably harmless, mark it with Transaction.replaySafe(reason). " + held

/** Thrown, outside an allocated object's initial content, for a KeyValue update that deletes a key with neither a
  * `KeyRevision` on it nor a content lock, changes min, max, left or right without a required revision, or Inserts a
  * key with no requirement that checks it (`KeyValueUpdate.checkedKeys`), no required revision and no content lock.
  * Stores keep no tombstone or object-level timestamp to order such writes by, so two of them applied in opposite
  * orders at two stores would leave one permanently diverged (transaction-requirements 2.5, R15). A programming error:
  * the retry helpers do not retry it. `reason` names the operation, its key, what it lacks and what would satisfy the
  * rule; the exception's message carries it.
  */
final case class BlindKeyValueWrite(objectPointer: ObjectPointer, reason: String) extends TransactionCreationError:
  override def getMessage: String =
    s"Refused KeyValue update of object ${objectPointer.id} (transaction-requirements 2.5): $reason"

/** Thrown by TransactionBuilder for a key-value update holding an Insert that carries a key's revision the
  * carried-revision rule refuses (common.transaction.CarriedRevisions): the update must require a revision or allocate
  * the object, and a requirement on another object of the transaction must state the carried (key, revision).
  * Retrying cannot help, so the retry helpers do not retry it. `reason` names the key and what is missing.
  */
final case class UnprovenCarriedRevision(objectPointer: ObjectPointer, reason: String)
  extends TransactionCreationError:
  override def getMessage: String = s"Refused carried key revision in update of object ${objectPointer.id}: $reason"

/** Thrown for a refcount update whose new refcount does not advance `ObjectRefcount.updateSerial` past the required
  * one (e.g. (5, 2) -> (5, 1)), outside an allocation of the object and an update that keeps the required refcount.
  * A later change could then return the refcount to a committed transaction's required value, and a recovered commit
  * vote would re-apply the old count over it (`RefcountUpdate.advancesSerial`). Derive the new refcount with
  * `ObjectRefcount.update`, `increment`, `decrement` or `setCount`. A programming error.
  */
final case class RefcountSerialNotAdvanced(objectPointer: ObjectPointer,
                                           requiredRefcount: ObjectRefcount,
                                           newRefcount: ObjectRefcount) extends TransactionCreationError:
  override def getMessage: String =
    s"Refused refcount update of object ${objectPointer.id} from $requiredRefcount to $newRefcount: the new refcount " +
      "must advance the update serial (use ObjectRefcount.update, increment, decrement or setCount)"

/** Used if multiple refcount modifications are attempted on the same object within a single transaction */
final case class MultipleRefcountUpdatesToObject(objectPointer:ObjectPointer) extends TransactionCreationError

/** Thrown if a transaction that already registers or unregisters a DurableService is to do so for `serviceUUID` too.
  * Both could update one node of the services tree, which a transaction may do only once. A programming error: the
  * retry helpers do not retry it
  */
final case class MultipleDurableServices(serviceUUID: UUID) extends TransactionCreationError:
  override def getMessage: String =
    s"Refused to register or unregister DurableService $serviceUUID: the transaction already does so for a service, and " +
      "may for only one"

/** Thrown if attempts are made to add content to a transaction that has already had commit() called */
final case class PostCommitTransactionModification() extends TransactionCreationError

/** Thrown if abort() or abortAndThrow() is called on a transaction that has already had commit() called.
  * Once the commit process has begun the outcome is decided by the stores, so the abort cannot take effect.
  * `reason` is the abort reason that was rejected.
  */
final case class AbortAfterCommit(reason: Throwable) extends TransactionCreationError

/** Used when procedure adding content to a transaction detects a logical flaw that causes the overall
  * Transaction to become invalid.
  *
  * For example, while attempting to insert key/value pairs into a BTree node it could be discovered that one or more
  * of the keys is outside the valid key range owned by the node. In this case, the transaction cannot be allowed to
  * succeed so the transaction will be failed and the "reason" attribute will be set to an instance of KeyOutOfRange.
  *
  */
final case class InvalidTransaction(reason: Throwable) extends TransactionCreationError


abstract class TransactionProcessingError extends TransactionError {
  def txd: TransactionDescription
}

/** The transaction aborted. `cause` is what the client learned from the stores' abort votes (`AbortCause`) */
final case class TransactionAborted(txd: TransactionDescription, cause: AbortCause = AbortCause.Unknown)
  extends TransactionProcessingError

/** Why a transaction aborted, as far as its client learned from the abort votes that reached it before the outcome */
enum AbortCause:
  /** Every abort vote received failed only requirements that committed state broke (`RequirementError.stale`):
    * another transaction committed first. A retry from a fresh read usually succeeds, so retry strategies do not back
    * off far (`ExponentialBackoffRetryStrategy.staleBackoffLimit`)
    */
  case Stale
  /** An abort vote failed for another reason: a collision with a transaction still holding locks, a slice-size
    * reservation, a store-local refusal
    */
  case Other
  /** No abort vote reached the client before the outcome */
  case Unknown

/** The transaction may have committed or aborted and the client can no longer find out: it was not resolved within the
  * transaction horizon, so no store will join it again. A new instance of the transaction can never change the
  * outcome, but an instance already in progress at stores may still resolve it. Not a subtype of `TransactionAborted`,
  * which is final; retry helpers retry both.
  */
final case class TransactionOutcomeUnknown(txd: TransactionDescription) extends TransactionProcessingError


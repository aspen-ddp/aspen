package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyOrdering, KeyValueObjectPointer, KeyValueOperation, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.FullContentLock
import io.github.aspen_ddp.aspen.common.transaction.{FinalizationActionId, KeyValueUpdate, SharedKeyGuard, TransactionId}

import scala.concurrent.Future

trait Transaction {

  def client: AspenClient

  val id: TransactionId

  def revision: ObjectRevision = ObjectRevision(id)

  // All returns are what the new object revision/refcount will be if the transaction completes successfully

  /** Appends data to the object at the given position. Returns the position that holds once this transaction
    * commits. Throws IllegalArgumentException if data is empty. If the object's pool IDA does not support
    * appends, building the transaction fails with AppendNotSupported.
    */
  def append(position: AppendPosition, data: DataBuffer): AppendPosition

  /** Overwrites byte ranges of the object described by `state`, sending only the changed bytes. The update
    * requires the state's revision, so a stale state aborts the transaction. Writes may be given in any order.
    * A write may extend the object. One starting beyond its current end requires `zeroFill`, which fills the gap
    * with zeros.
    *
    * Throws IllegalArgumentException if `writes` is empty, any write is empty or has a negative offset, writes
    * overlap (touching is fine), or `state` lacks the current bytes under a write. Building the transaction fails
    * with RangeWriteNotSupported if the pool's IDA does not support ranged writes (classic ReedSolomon),
    * RangeWriteBeyondEnd for a gap without `zeroFill`, and ObjectSizeLimitExceeded if the result would exceed the
    * pool's derived maxObjectSize (which never exceeds the IDA's length limit or the 8 MiB global cap,
    * `SizeLimits.MaxObjectBytes`).
    *
    * The caller's arrays (`RangedWrite.data` and any state pieces) are held by reference until the transaction
    * commits and must not be modified.
    */
  def rangedWrites(state: RangedWriteState, writes: List[RangedWrite], zeroFill: Boolean = false): Unit

  def rangedWrite(state: RangedWriteState, write: RangedWrite, zeroFill: Boolean = false): Unit =
    rangedWrites(state, List(write), zeroFill)

  def overwrite(objectPointer: DataObjectPointer,
                requiredRevision: ObjectRevision,
                data: DataBuffer): Unit

  def update(pointer: KeyValueObjectPointer,
             requiredRevision: Option[ObjectRevision],
             contentLock: Option[FullContentLock],
             requirements: List[KeyValueUpdate.KeyRequirement],
             operations: List[KeyValueOperation]): Unit

  def setRefcount(objectPointer: ObjectPointer,
                  requiredRefcount: ObjectRefcount,
                  refcount: ObjectRefcount): Unit

  /** Ensures the object revision matches the specified value and blocks other transactions attempting to modify the
    *  revision while this transaction is being executed.
    */
  def exclusiveLockRevision(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit

  /** Like exclusiveLockRevision, but any number of concurrent transactions may hold the lock on the same object. It blocks
    * only transactions that modify or exclusively lock the object, so an overwrite of the object aborts every
    * transaction that shared-locks the old revision and has not yet committed.
    */
  def sharedLockRevision(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit

  /** Holds each item (a key present at a revision, or absent) on a KeyValue object until the transaction resolves,
    * without locking the object or the keys' slots: any number of transactions may guard the same keys, and only a
    * write of a guarded key (or of the whole object) collides. With `within`, each key must also lie in the object's
    * `[min, max]` under that ordering (a TKVL node). A guard is a lock, not a pin.
    *
    * It may be called any number of times per object, before or after an update of the object; the guards are
    * merged when the transaction is built, so independent callers need not coordinate:
    *  - guards on one object become one SharedKeyGuard. An item repeated identically is kept once; two items on one
    *    key that differ (another revision, present against absent), or two different `within`, throw
    *    ConflictingRequirements at once;
    *  - on an object the transaction also updates with `update`, the guard folds into that update: each item becomes
    *    a shared key requirement (plus `WithinRange` when `within` is set). An item on a key the update already
    *    checks must agree with it (`KeyRevision(k, r)` covers a present item at r, `DoesNotExist(k)` an absent one;
    *    `Exists`/`MayExist` are upgraded). Under a `FullContentLock` every item must agree with the lock's list and
    *    is dropped. Otherwise an item on a key the update Inserts or Deletes is refused: a key read and written takes
    *    `KeyRevision`/`DoesNotExist`. These refusals throw ConflictingRequirements from commit;
    *  - a guard beside `exclusiveLockRevision`, `sharedLockRevision`, `setRefcount`, `bumpVersion` or an allocation of
    *    the object throws ConflictingRequirements.
    * An empty `items` stages nothing.
    */
  def guardKeys(pointer: KeyValueObjectPointer, within: Option[KeyOrdering], items: List[SharedKeyGuard.Item]): Unit

  /** Increments the overwrite count on the object revision by 1 but leaves the object data untouched */
  def bumpVersion(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit

  def ensureHappensAfter(timestamp: HLCTimestamp): Unit

  def addFinalizationAction(finalizationActionId: FinalizationActionId,
                            serializedContent: Option[Array[Byte]]): Unit



  /** Asks the allocation strategies of the pools this transaction deletes from to release what they reserved for the
   *  deleted objects after the transaction commits, instead of within it. Intended for bulk deletes, where releasing
   *  in-transaction (e.g. clearing many bits of a shared allocation index) would risk collisions with concurrent
   *  allocations. A no-op for ordinary pools. Applies to every deletion in the transaction.
   *
   *  A transaction's deferred FSIF deletions, in any number of FSIF pools, enroll one system durable task, which
   *  updates the shared system task registry, so a transaction that also enrolls a system durable task of its own
   *  fails with IllegalArgumentException.
   *
   *  These failures, like an FSIF deletion whose storePointer is not a valid index, are permanent: rebuilding the
   *  same transaction fails again. Generic retry loops (`retryUntilSuccessful`, `ExponentialBackoffRetryStrategy`)
   *  do not distinguish them and will retry forever, so do not wrap such transactions in unbounded retries.
   *
   *  Throws PostCommitTransactionModification if commit() has already been called.
   */
  def deferAllocationRelease(): Unit

  /** True if deferAllocationRelease() has been called. Passed to each allocation strategy's prepareCommit */
  private[aspen] def allocationReleaseDeferred: Boolean

  /** Every object the transaction deletes, in every pool, in the order the deletions were added. For allocation
   *  strategies whose commit hook covers more than its own pool's deletions
   */
  private[aspen] def deletedObjects: List[ObjectPointer]

  /** True if the transaction already updates `objectPointer` (and so cannot also revision-lock it) */
  def updates(objectPointer: ObjectPointer): Boolean

  /** Per-transaction state for allocation strategies. Returns the value stored under `key`, first storing `init` if
   *  there is none; `init` runs at most once per key. Synchronized, and usable both before commit() and while the
   *  commit hooks run.
   */
  private[aspen] def attachment[T <: AnyRef](key: AnyRef)(init: => T): T

  /** Adds a human-readable note that may be used for debugging transactions */
  def note(note: String): Unit

  /** Records that replaying this transaction after it committed is harmless, which exempts it from the pin
    * requirement. The reason is added to the transaction's notes as "replay-safe: reason".
    */
  def replaySafe(reason: String): Unit

  /** Permanently marks the transaction as unable to commit and throws `reason`.
   *
   *  Use this when a precondition check fails while building a transaction. Throwing unwinds
   *  the builder so no further work -- allocations in particular -- is performed against a
   *  transaction that can never commit. Only the first reason is propagated: if the
   *  transaction is already aborted, this always throws its own `reason`, not the earlier one.
   *
   *  Throws AbortAfterCommit instead if commit() has already been called.
   */
  def abortAndThrow(reason: Throwable): Nothing

  /** Permanently marks the transaction as unable to commit, without throwing.
   *
   *  For recording a failure that has already been raised elsewhere, such as from a callback
   *  on an already-failed Future. Prefer abortAndThrow when this is the site that detects the
   *  failure. Only the first reason is propagated.
   *
   *  Throws AbortAfterCommit if commit() has already been called: once the commit process has
   *  begun the outcome is decided by the stores, so calling abort() at that point is a logic error.
   */
  def abort(reason: Throwable): Unit

  /** True if no updates have been added to the transaction. Says nothing about whether the
   *  transaction has been aborted -- inspect `result` for that.
   */
  def isEmpty: Boolean


  def result: Future[HLCTimestamp]

  /** Begins the transaction commit process and returns a Future to its completion. This is the same future as
    *  returned by 'result'
    *
    *  The future successfully completes if the transaction commits. Otherwise it will fail with a TransactionError subclass.
    *
    *  A TransactionAborted failure is final: the transaction did not and will not commit.
    *
    *  A TransactionOutcomeUnknown failure means the transaction was not resolved within the transaction horizon
    *  (20 s after it started). It may have committed or aborted. No new instance can change that, because stores no
    *  longer join a transaction past the horizon, but an instance already in progress at stores may still resolve.
    *  The retry helpers retry it as they do an abort.
    */
  def commit(): Future[HLCTimestamp]

  protected[client] def addAllocatingObject(objectPtr: ObjectPointer): Unit

  /** Used by allocations to ensure they receive notice of the allocating transaction result
    */
  protected[client] def addNotifyOnResolution(storesToNotify: Set[StoreId]): Unit

  /** Used by AspenClient.newRepairTransaction (repair proofs) and, via MissedUpdateFinalizationAction.limitTracking,
    *  by ErrorTree writes and repair entry deletions that reference the pool the entry is about. Such a write could miss an
    *  update on the very tree it writes, a circular loop. ErrorTree writes for other pools keep
    *  tracking since their trees live in other pools.
    *  This method should NOT be used for any other purposes.
    *
    */
  protected[client] def disableMissedUpdateTracking(): Unit

  /** True unless disableMissedUpdateTracking() has been called. Exists so the repair service's
    *  transaction factory is testable; the flag is otherwise write-only.
    */
  private[aspen] def missedUpdateTrackingEnabled: Boolean

  /** The ids of every pool holding an object this transaction requires, updates or allocates */
  private[aspen] def referencedPoolIds: Set[PoolId]

}

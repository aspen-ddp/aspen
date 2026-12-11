package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.ida.EncodedAppendDelta
import io.github.aspen_ddp.aspen.common.objects._
import io.github.aspen_ddp.aspen.common.transaction._
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import scribe.Logging

import scala.language.implicitConversions

object RequirementsApplyer extends Logging {

  /** Outcome of applying a transaction's updates to local object state.
    *
    * @param skipped Objects that failed their requirement checks. Their state is untouched.
    * @param failed  Objects whose update threw an unexpected error partway through application.
    *                Their in-memory state is potentially corrupt: it must not be committed and
    *                the caller must discard it rather than serve it to later readers.
    */
  case class Result(skippedReasons: Map[ObjectId, RequirementError], failed: Set[ObjectId]) {

    def skipped: Set[ObjectId] = skippedReasons.keySet

    /** Objects that must not be committed by this transaction */
    def uncommittable: Set[ObjectId] = skipped | failed
  }

  /** Objects the requirements modify: those named by a DataUpdate, KeyValueUpdate, RefcountUpdate or VersionBump.
    * Objects named only by ExclusiveRevisionLock, SharedRevisionLock or SharedKeyGuard are unchanged. Exhaustive,
    * with no wildcard, so a new requirement must be classified here (an unchanged object gets no backend commit).
    */
  def changedObjects(requirements: List[TransactionRequirement]): Set[ObjectId] =
    requirements.iterator.flatMap { (r: TransactionRequirement) =>
      r match
        case r: DataUpdate => Some(r.objectPointer.id)
        case r: KeyValueUpdate => Some(r.objectPointer.id)
        case r: RefcountUpdate => Some(r.objectPointer.id)
        case r: VersionBump => Some(r.objectPointer.id)
        case _: ExclusiveRevisionLock => None
        case _: SharedRevisionLock => None
        case _: SharedKeyGuard => None
        case _: LocalTimeRequirement => None
    }.toSet

  /** The objects in `objects` that already show `transactionId`'s update, which proves that it committed: only applying
    * a committed update, or repair and rebuild copying a committed state, gives an object that revision. An object
    * shows it when its revision is the transaction's, for an update that moves the revision (DataUpdate, VersionBump,
    * KeyValueUpdate with a required revision), or, for a KeyValueUpdate without one, when an entry holds both the
    * transaction's revision and its `timestamp` (the start timestamp `apply` stamps on the entries it writes). A
    * RefcountUpdate, a KeyValueUpdate that only deletes, or one whose Inserts later writes superseded
    * (`KVObjectState.insertWins`), leaves no trace. An object the transaction allocates (`allocatedOver`, see
    * RequirementsChecker.check) shows it at the transaction's revision too.
    *
    * The timestamp matters because a TKVL move carries a key's revision (`Insert.revision`) into another object: an
    * entry may hold revision r without r's transaction having written it there, even in an object r wrote blindly
    * that this store missed. The carried entry's timestamp is its mover's, strictly later than r's: every move site
    * calls `ensureHappensAfter` on each entry it carries, as read, before the builder takes the start timestamp from
    * `HLCTimestamp.now`. So only r's own write has r's timestamp. A KeyValue allocation moves no revision, so an
    * allocated node whose entries are all carried shows no trace either; the move's source update, at a required
    * revision, still does (transaction-requirements 2.6).
    */
  def appliedBy(transactionId: TransactionId,
                timestamp: HLCTimestamp,
                requirements: List[TransactionRequirement],
                objects: Map[ObjectId, ObjectState],
                allocatedOver: Set[ObjectId] = Set()): Set[ObjectId] =
    val rev = ObjectRevision(transactionId)
    def atRevision(oid: ObjectId): Option[ObjectState] = objects.get(oid).filter(_.metadata.revision == rev)
    val byUpdate = requirements.iterator.flatMap { (r: TransactionRequirement) =>
      r match
        case r: DataUpdate => atRevision(r.objectPointer.id)
        case r: VersionBump => atRevision(r.objectPointer.id)
        case r: KeyValueUpdate if r.requiredRevision.isDefined => atRevision(r.objectPointer.id)
        case r: KeyValueUpdate =>
          objects.get(r.objectPointer.id).filter(_.kvState.exists(_.content.valuesIterator.exists(vs =>
            vs.revision == rev && vs.timestamp == timestamp)))
        case _ => None
    }.map(_.objectId).toSet
    byUpdate ++ allocatedOver.filter(oid => atRevision(oid).nonEmpty)

  def apply(transactionId: TransactionId,
            timestamp: HLCTimestamp,
            requirements: List[TransactionRequirement],
            objects: Map[ObjectId, ObjectState],
            objectUpdates: Map[ObjectId, DataBuffer],
            maxSliceSize: Option[Long] = None,
            maxKVSliceSize: Option[Long] = None,
            allocatedOver: Set[ObjectId] = Set(),
            allocating: Set[ObjectId] = Set(),
            carryProofs: CarriedRevisions.Proofs): Result = {

    // Get a list of all objects that are unfit for accepting the changes in this transaction
    val skippedReasons = RequirementsChecker.check(transactionId, timestamp, requirements, objects, objectUpdates,
      maxSliceSize, maxKVSliceSize, applying = true, allocatedOver = allocatedOver, allocating = allocating,
      carryProofs = carryProofs)._1

    var failedObjects: Set[ObjectId] = Set()

    // Object timestamps are monotone (transaction-requirements 9.3). A revision-moving update's check already rejects
    // an object timestamp later than the transaction's (ObjectTimestampError); blind KeyValue and Refcount updates have
    // no such check, and a late one must not lower the timestamp
    def later(current: HLCTimestamp): HLCTimestamp = if current > timestamp then current else timestamp

    // Filter out all non-object requirements and any objects not fit for accepting tx changes
    val reqIter = requirements.iterator.filter(r => r.isInstanceOf[TransactionObjectRequirement]).map { r =>
      val tr = r.asInstanceOf[TransactionObjectRequirement]
      (tr.objectPointer, tr)
    }.filter { t => !skippedReasons.contains(t._1.id) }

    // Note: reqIter is lazy, so failures recorded below are visible to later iterations
    for ((ptr, req) <- reqIter if !failedObjects.contains(ptr.id)) {
      try {
        req match {

          case r: DataUpdate =>
            val s = objects(ptr.id)
            s.metadata = s.metadata.copy(
              revision=ObjectRevision(transactionId),
              timestamp=later(s.metadata.timestamp))

            r.operation match {
              case DataUpdateOperation.Overwrite => s.data = objectUpdates(ptr.id)

              case DataUpdateOperation.Append | DataUpdateOperation.WriteRange =>
                s.data = EncodedAppendDelta.parse(objectUpdates(ptr.id)).applyTo(s.data)
            }

          case r: KeyValueUpdate =>

            val state = objects(ptr.id)
            val kvs = state.kvState.get

            // Every update advances the object's timestamp, never lowers it, so the object's timestamp tells repair
            // whether a store has caught up whatever order it applied updates in. Only an update with a required
            // revision moves the revision.
            state.metadata = r.requiredRevision match {
              case Some(_) => state.metadata.copy(revision=ObjectRevision(transactionId),
                                                  timestamp=later(state.metadata.timestamp))
              case None => state.metadata.copy(timestamp=later(state.metadata.timestamp))
            }

            val kvops = KeyValueOperation.decode(objectUpdates(ptr.id), ObjectRevision(transactionId), timestamp)

            for (op <- kvops) {
              op match {
                case o: SetMin => kvs.min = Some(Key(o.value))
                case o: SetMax => kvs.max = Some(Key(o.value))
                case o: SetLeft => kvs.left = Some(Value(o.value))
                case o: SetRight => kvs.right = Some(Value(o.value))
                case _: DeleteMin => kvs.min = None
                case _: DeleteMax => kvs.max = None
                case _: DeleteLeft => kvs.left = None
                case _: DeleteRight => kvs.right = None
                case o: Insert =>
                  // Last writer wins: an Insert a later write of the key superseded leaves the key alone. The key
                  // keeps its lock (kvs.keyLocks is untouched): an apply ignores other transactions' locks, and a
                  // recovered blind write applying again (its re-check passes) must not unlock a later vote on the key.
                  // A moved key keeps its carried revision, and the entry the transaction's timestamp
                  val existing = kvs.content.get(o.key)
                  val revision = o.revision.getOrElse(ObjectRevision(transactionId))
                  if KVObjectState.insertWins(existing, revision, timestamp) then
                    kvs.content += (o.key -> new ValueState(Value(o.value), revision, timestamp))
                // The key's lock goes with its entry (KVObjectState.keyLocks)
                case o: Delete => kvs.removeKey(o.key)
              }
            }

            state.data = kvs.encode()

          case r: RefcountUpdate =>
            val s = objects(ptr.id)
            s.metadata = s.metadata.copy(
              refcount=r.newRefcount,
              timestamp=later(s.metadata.timestamp))

          case _: VersionBump =>
            val s = objects(ptr.id)
            s.metadata = s.metadata.copy(
              revision=ObjectRevision(transactionId),
              timestamp=later(s.metadata.timestamp))

          case _: ExclusiveRevisionLock =>

          case _: SharedRevisionLock =>

          case _: SharedKeyGuard =>
        }
      } catch {
        // Updates are applied in place, so an object that throws partway through is left in a
        // partially-updated, potentially corrupt state. Mark it failed so the caller neither
        // commits it nor keeps it in memory.
        case e: Throwable =>
          logger.error(s"Unexpected error applying requirement $req of transaction " +
            s"$transactionId to object ${ptr.id}. Object state is potentially corrupt " +
            s"and will not be committed.", e)
          failedObjects += ptr.id
      }
    }

    Result(skippedReasons, failedObjects)
  }
}

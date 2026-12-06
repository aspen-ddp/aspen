package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.client.{DataObjectState, KeyValueObjectState, ReadLocks, ObjectState as ClientObjectState}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState as ClientValueState
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId

import java.util.UUID

/** A store's copy of an object as repair recorded it: per key its revision and entry timestamp, and the object's
  * revision, refcount, timestamp and object-level parts. Taken on the store's executor before the repair reads the object, and again
  * before it installs, so that anything the store applied in between is left alone. See Reconcile.
  *
  * @param objectLevel min, max, left and right, as the store holds them (left and right are the store's IDA slices).
  *                    None for DataObjects and for objects the store does not hold
  * @param only set by the repairer, not the store: a later pass of a KeyValue object whose earlier pass deferred only
  *             these keys reconciles only them, leaving the rest of the object (refcount, object-level parts,
  *             timestamp and other keys) as it is. None reconciles the whole object
  * @param proven set by the repairer: parts a committed proof transaction showed the read to be current on
  *               (RepairProofs). The locks the read reports on them are ignored; the store's own locks still defer
  *               them
  * @param awaitSettle set by the repairer once the object's repair has been stale for several passes
  *                    (repair-process 8.2): a store whose object is unsettled (a commit or repair write in flight,
  *                    or held for recovery) parks the reconcile until the object settles, up to
  *                    Frontend.RepairSettleWait, instead of answering stale at once
  */
final case class RepairSnapshot(objectId: ObjectId, revision: ObjectRevision, refcount: ObjectRefcount,
                                timestamp: HLCTimestamp, keyVersions: Map[Key, KeyVersion],
                                objectLevel: Option[KVObjectLevel],
                                only: Option[Set[Key]] = None,
                                proven: ReadLocks = ReadLocks.None,
                                awaitSettle: Boolean = false,
                                /** Set by the repairer: the entry's minimum timestamp (the newest merged miss's start,
                                  * or the UnackedCommits transaction's start), Zero for the bootstrap sweep. A complete
                                  * pass that changes nothing is recorded at it (Frontend.recordRepairInstall) */
                                minTimestamp: HLCTimestamp = HLCTimestamp.Zero,
                                /** When the store recorded it, in its own sequence (Frontend.snapshotForRepair): a
                                  * repair reads only after its snapshot, so a later snapshot means a later read. Used
                                  * only to release a rebuilt store's inherited-growth lock (Frontend.inheritedGrowthLocks) */
                                takenAt: Long = 0L,
                                /** The Frontend instance that recorded it (Frontend.repairEpoch): `takenAt` orders
                                  * only that instance's snapshots. A repair routes by StoreId, so its reconcile can
                                  * reach a later instance of the store (a same-host reopen); None from no instance */
                                takenBy: Option[UUID] = None):

  /** The store holds no copy: a live object never has a zero count */
  def isMissing: Boolean = refcount.count == 0

object RepairSnapshot:

  /** The snapshot of an object the store does not hold */
  def missing(objectId: ObjectId): RepairSnapshot =
    RepairSnapshot(objectId, ObjectRevision.Null, ObjectRefcount(0, 0), HLCTimestamp.Zero, Map(), None)

  def of(os: ObjectState): RepairSnapshot =
    RepairSnapshot(os.objectId, os.metadata.revision, os.metadata.refcount, os.metadata.timestamp,
      os.kvState.map(_.content.map((k, vs) => k -> KeyVersion(vs.revision, vs.timestamp))).getOrElse(Map()),
      os.kvState.map(kvs => KVObjectLevel(kvs.min, kvs.max, kvs.left, kvs.right)))

/** A key's entry as a repair snapshot records it. A TKVL move keeps a key's revision but gives the entry the moving
  * transaction's timestamp, so the same revision can sit at different timestamps (transaction-requirements 2.6) */
final case class KeyVersion(revision: ObjectRevision, timestamp: HLCTimestamp)

/** The object-level parts of a KeyValue object other than its revision. Values compare by content */
final case class KVObjectLevel(min: Option[Key], max: Option[Key], left: Option[Value], right: Option[Value]):

  override def equals(other: Any): Boolean = other match
    case that: KVObjectLevel =>
      min == that.min && max == that.max &&
        KeyValueObjectState.cmp(left.map(_.bytes), that.left.map(_.bytes)) &&
        KeyValueObjectState.cmp(right.map(_.bytes), that.right.map(_.bytes))
    case _ => false

  override def hashCode: Int =
    def h(v: Option[Value]): Int = v.map(x => java.util.Arrays.hashCode(x.bytes)).getOrElse(0)
    (min, max, h(left), h(right)).##

object KVObjectLevel:
  val Empty: KVObjectLevel = KVObjectLevel(None, None, None, None)

/** What a reconciliation left undone. Keys and object-level parts reported locked are deferred; `stale` means
  * something the repair would have changed differed from the snapshot (it was left for a later pass), or the read
  * could not be used. Only a complete result lets the repair drop its entry. `changed` is true when the store
  * installed anything
  */
final case class ReconcileResult(deferredKeys: Set[Key], objectLevelDeferred: Boolean, stale: Boolean,
                                   changed: Boolean = false):
  def complete: Boolean = deferredKeys.isEmpty && !objectLevelDeferred && !stale

/** What to change on the store. Every value is in the store's form: key values, left and right are its IDA slices,
  * `data` its slice of a DataObject. Each field is None or empty when that part stays as it is
  *
  * @param objectLevel KeyValue min, max, left and right, set together with `revision`
  * @param revision the KeyValue object's revision, or a DataObject's alongside `data`
  */
final case class ReconcilePlan(installs: Map[Key, ClientValueState],
                               deletes: Set[Key],
                               refcount: Option[ObjectRefcount],
                               objectLevel: Option[KVObjectLevel],
                               revision: Option[ObjectRevision],
                               data: Option[DataBuffer],
                               timestamp: Option[HLCTimestamp],
                               result: ReconcileResult):

  def changesNothing: Boolean =
    installs.isEmpty && deletes.isEmpty && refcount.isEmpty && objectLevel.isEmpty && revision.isEmpty &&
      data.isEmpty && timestamp.isEmpty

object ReconcilePlan:
  def nothing(result: ReconcileResult): ReconcilePlan =
    ReconcilePlan(Map(), Set(), None, None, None, None, None, result)

/** Exact reconciliation of one object on one store (missed-update repair).
  *
  * The repair snapshots the store's copy, reads the object, then installs, on the store's executor. A read restores
  * from at least a read threshold of stores and a committed transaction collected commit votes from at least a write
  * threshold, so some responder voted for every committed transaction: it applied it, or it still holds its locks and
  * the read reports the key (or the object) locked. An unlocked key in the read therefore reflects every committed
  * transaction, and making the store's key equal to it is exact, with no timestamp gate. Anything the store changed
  * after the snapshot was written by a newer committed transaction and is left alone.
  */
object Reconcile:

  /** What to change on the store. `read` is the store's IDA slice view of the restored object. Keys in `locks`, and
    * object-level parts when `locks.objectLevel`, are deferred; anything differing from `snapshot` in `current` is
    * left alone and reported stale. */
  def plan(snapshot: RepairSnapshot, current: RepairSnapshot, read: ClientObjectState, storeId: StoreId,
           locks: ReadLocks): ReconcilePlan =
    if storeId.poolId != read.pointer.poolId then
      ReconcilePlan.nothing(ReconcileResult(Set(), false, stale = true))
    else if current.isMissing && !snapshot.isMissing then
      // Deleted on the store since the snapshot: installing the read would resurrect the slice
      ReconcilePlan.nothing(ReconcileResult(Set(), false, stale = true))
    else
      val p = read match
        case kv: KeyValueObjectState if !kv.partial && storeId.poolIndex < kv.ida.width =>
          planKeyValue(snapshot, current, kv, storeId, locks)
        case d: DataObjectState if storeId.poolIndex < d.ida.width =>
          planData(snapshot, current, d, storeId, locks)
        case _ =>
          // Partial or metadata-only reads cannot rebuild the store's copy
          ReconcilePlan.nothing(ReconcileResult(Set(), false, stale = true))
      // A copy is created only with its refcount: without one it would hold the zero count of a deleted object
      if current.isMissing && p.refcount.isEmpty && !p.changesNothing then
        ReconcilePlan.nothing(p.result.copy(stale = true))
      else
        p

  /** The read's refcount when its serial is higher than the store's, or when the store holds no copy. None when it
    * is not taken, and whether the store's refcount changed since the snapshot (left alone, so stale)
    */
  private def planRefcount(snapshot: RepairSnapshot, current: RepairSnapshot,
                           read: ClientObjectState): (Option[ObjectRefcount], Boolean) =
    val wanted = current.isMissing || read.refcount.updateSerial > current.refcount.updateSerial
    if !wanted then
      (None, false)
    else if current.refcount != snapshot.refcount then
      (None, true)
    else
      (Some(read.refcount), false)

  private def planData(snapshot: RepairSnapshot, current: RepairSnapshot, read: DataObjectState, storeId: StoreId,
                       locks: ReadLocks): ReconcilePlan =
    if current.isMissing && locks.objectLevel then
      // Creating the copy needs its refcount, which is deferred
      ReconcilePlan.nothing(ReconcileResult(Set(), objectLevelDeferred = true, stale = false))
    else
      val (refcount, refcountStale) =
        if locks.objectLevel then (None, false) else planRefcount(snapshot, current, read)

      // Deferred under an object-level lock, as KeyValue object-level parts are. HLC timestamps are per
      // transaction, so a read no older than the store's copy reflects every transaction the store applied. A
      // refcount change advances the timestamp without the revision, so equal timestamps with differing revisions
      // mean the store missed a data write: the revision, not the timestamp, decides. A read older than the store
      // with a differing revision is not proof the store caught up: the store may have missed a data write and
      // applied a later refcount update the read's responders have yet to apply (repair-process 6.3). It is left for a
      // later pass, which reads once they have
      val (data, dataStale) =
        if locks.objectLevel || read.revision == current.revision then
          (None, false)
        else if read.timestamp < current.timestamp || current.revision != snapshot.revision then
          (None, true)
        else
          (Some(read.ida.encode(read.data)(storeId.poolIndex)), false)

      ReconcilePlan(Map(), Set(), refcount, None,
        revision = data.map(_ => read.revision),
        data = data,
        timestamp = data.flatMap(_ => Option.when(read.timestamp > current.timestamp)(read.timestamp)),
        ReconcileResult(Set(), locks.objectLevel, refcountStale || dataStale))

  private def planKeyValue(snapshot: RepairSnapshot, current: RepairSnapshot, read: KeyValueObjectState,
                           storeId: StoreId, locks: ReadLocks): ReconcilePlan =
    if current.isMissing && locks.objectLevel then
      ReconcilePlan.nothing(ReconcileResult(locks.keys, objectLevelDeferred = true, stale = false))
    else
      val idx = storeId.poolIndex
      def slice(v: Value): Value = Value(read.ida.encode(v.bytes)(idx))

      var stale = false
      var installs = Map[Key, ClientValueState]()
      var deletes = Set[Key]()

      val allKeys = current.keyVersions.keySet ++ read.contents.keySet ++ snapshot.keyVersions.keySet
      val keys = snapshot.only.fold(allKeys)(allKeys.intersect)
      keys.iterator.filterNot(locks.keys.contains).foreach { key =>
        // Revision and entry timestamp both: a TKVL move keeps a key's revision at the mover's timestamp, and a store
        // that missed both moves of a key out of and back into this node holds it at the same revision but its older
        // timestamp. Left so, an Exists-checked Insert started between the two would apply here alone (insertWins;
        // transaction-requirements 2.6)
        val have = current.keyVersions.get(key)
        val want = read.contents.get(key).map(vs => KeyVersion(vs.revision, vs.timestamp))
        if have != want then
          if have != snapshot.keyVersions.get(key) then
            stale = true
          else
            read.contents.get(key) match
              case Some(vs) => installs += key -> ClientValueState(slice(vs.value), vs.revision, vs.timestamp)
              case None => deletes += key
      }

      // A pass of only the keys an earlier pass deferred leaves the rest of the object as it is: it was reconciled then
      val wholeObject = snapshot.only.isEmpty
      val objectLevelLeft = locks.objectLevel || !wholeObject

      val (refcount, refcountStale) =
        if objectLevelLeft then (None, false) else planRefcount(snapshot, current, read)

      val (objectLevel, revision) =
        if objectLevelLeft then
          (None, None)
        else
          val have = current.objectLevel.getOrElse(KVObjectLevel.Empty)
          val want = KVObjectLevel(read.minimum, read.maximum, read.left.map(slice), read.right.map(slice))
          if have == want && current.revision == read.revision && !current.isMissing then
            (None, None)
          else if current.objectLevel != snapshot.objectLevel || current.revision != snapshot.revision then
            stale = true
            (None, None)
          else
            (Some(want), Some(read.revision))

      val timestamp = if wholeObject && read.timestamp > current.timestamp then Some(read.timestamp) else None

      ReconcilePlan(installs, deletes, refcount, objectLevel, revision, None, timestamp,
        ReconcileResult(snapshot.only.fold(locks.keys)(locks.keys.intersect), locks.objectLevel && wholeObject,
          stale || refcountStale))

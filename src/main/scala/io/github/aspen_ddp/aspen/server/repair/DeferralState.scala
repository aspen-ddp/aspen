package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.server.store.ReconcileResult

/** Lock deferrals of one store's repair entries, kept in memory across its scans by RepairService. A host restart
  * forgets them: the next pass then reconciles each whole object again and restarts the count.
  *
  * Keyed per entry and object (StoreRepairer.errorDeferralKey, unackedDeferralKey). An errorTree entry's key survives
  * its rewrites by later marks, so its counts do too: marks of a hot object would otherwise keep it from ever reaching
  * a proof or parking. Only parts deferred by a lock count: `deferredKeys` and `objectLevelDeferred`, the latter
  * including a refcount deferred under an object lock. A pass that is only `stale` defers nothing by a lock: the object
  * is retried whole on the next pass, but the pass neither counts toward `RepairPolicy.proofAfterDeferrals` nor
  * triggers a proof, since a proof cannot help an object whose copy is busy with an outstanding write. Nor does it
  * reset the count: on a hot object stale and lock-deferred passes alternate, and only a complete pass shows the locks
  * are gone. Stale passes are counted on their own (`recordStale`): after `StoreRepairer.ParkAfterStalePasses` of them
  * the store is asked to wait for the object to settle before reconciling (RepairSnapshot.awaitSettle, repair-process
  * 8.2), and keeps being asked until a complete pass, so a parked pass that meets a lock is followed by another parked
  * pass rather than by a stale one. Together these let a hot object's lock deferrals reach a proof.
  *
  * A pass may narrow the next one to the keys it deferred (`deferredKeys`), but only one of the same entry revision: a
  * rewritten entry may name a miss of other keys. So each narrowing carries the revision its pass observed, and is used
  * only by a pass that observed the same. Entries never rewritten in place (UnackedCommits) and the sweep's nodes have
  * none.
  *
  * Only an entry with something to remember has a record, so the memory used does not follow the backlog. A record not
  * `seen` or written during a whole lap of its tree is dropped at the lap's end (`endLap`), perhaps while a pass of its
  * entry runs. That loses counts, or a narrowing, which is safe: the next pass is then of the whole object.
  *
  * Safe to call from any thread.
  */
final class DeferralState:

  import DeferralState.{Narrowing, Record}

  private var records: Map[Key, Record] = Map()
  /** How many laps of each tree have ended, by the first byte of the tree's deferral keys */
  private var laps: Map[Byte, Long] = Map().withDefaultValue(0L)

  private def lapOf(entryKey: Key): Long = laps(entryKey.bytes(0))

  private def recordOf(entryKey: Key): Record = records.getOrElse(entryKey, Record(0, 0, None, 0))

  /** Keeps `record`, seen in the current lap, unless it has nothing to remember */
  private def update(entryKey: Key, record: Record): Unit =
    if record.deferrals == 0 && record.stalePasses == 0 then
      records -= entryKey
    else
      records += entryKey -> record.copy(lap = lapOf(entryKey))

  /** What a pass that observed `revision` and left `result` leaves for the next to do. None: the whole object */
  private def narrowing(result: ReconcileResult, revision: Option[ObjectRevision]): Option[Narrowing] =
    Option.when(!result.objectLevelDeferred && !result.stale)(Narrowing(result.deferredKeys, revision))

  /** The entry was seen, by the walk or as a suspect: the end of the current lap keeps its record, if it has one */
  def seen(entryKey: Key): Unit = synchronized:
    records.get(entryKey).foreach(update(entryKey, _))

  /** Records whether one pass's final result was stale. Returns the count of stale passes since the last complete
    * one, this one included, or 0 when it was not stale. A complete pass resets the count; a lock-deferred one keeps
    * it, so a repair that has started waiting for the object to settle goes on waiting
    */
  def recordStale(entryKey: Key, result: ReconcileResult): Int = synchronized:
    val record = recordOf(entryKey)
    if result.stale then
      update(entryKey, record.copy(stalePasses = record.stalePasses + 1))
      record.stalePasses + 1
    else
      if result.complete then update(entryKey, record.copy(stalePasses = 0))
      0

  /** Stale passes of the entry's object since its last complete pass */
  def staleCount(entryKey: Key): Int = synchronized(recordOf(entryKey).stalePasses)

  /** Records one pass's reconciliation of the entry's object. Returns the count of passes in which something was
    * deferred by a lock since the last complete one, this one included, or 0 when this pass deferred nothing by a lock.
    * A complete pass resets the count. A pass that is only stale keeps the count as it is (it triggers no proof), and
    * the next pass reconciles the whole object.
    *
    * @param revision the revision of the entry that the pass observed. None for an entry that has none here
    */
  def record(entryKey: Key, result: ReconcileResult, revision: Option[ObjectRevision] = None): Int = synchronized:
    val record = recordOf(entryKey)
    if result.complete then
      update(entryKey, record.copy(deferrals = 0, only = None))
      0
    else if result.deferredKeys.isEmpty && !result.objectLevelDeferred then
      update(entryKey, record.copy(only = None))
      0
    else
      // The next pass may reconcile only the deferred keys once everything else of the object is settled
      update(entryKey, record.copy(deferrals = record.deferrals + 1, only = narrowing(result, revision)))
      record.deferrals + 1

  /** Records the result of the reconcile that followed a proof on the same pass, in place of that pass's pre-proof
    * result: a complete result resets the count. Otherwise it is kept (the pass was already counted), and the next pass
    * reconciles only what is still deferred, or the whole object after a stale result
    */
  def afterProof(entryKey: Key, result: ReconcileResult, revision: Option[ObjectRevision] = None): Unit = synchronized:
    val record = recordOf(entryKey)
    if result.complete then
      update(entryKey, record.copy(deferrals = 0, only = None))
    else
      update(entryKey, record.copy(only = narrowing(result, revision)))

  def clear(entryKey: Key): Unit = synchronized:
    records -= entryKey

  /** The keys a pass that observed `revision` reconciles, when the last pass observed the same, deferred only keys and
    * left nothing else undone. None means the whole object
    */
  def deferredKeys(entryKey: Key, revision: Option[ObjectRevision] = None): Option[Set[Key]] = synchronized:
    recordOf(entryKey).only.filter(_.revision == revision).map(_.keys)

  /** A lap of one tree has ended (Lap): forgets each of the tree's entries neither seen nor recorded in it, as it is
    * gone.
    *
    * @param tree the first byte of the tree's deferral keys: StoreRepairer.ErrorTreeDeferrals or UnackedDeferrals. All
    *             other keys are kept. The sweep's are pruned with `retainSweep`
    */
  private[repair] def endLap(tree: Byte): Unit = synchronized:
    val ended = laps(tree)
    records = records.filter((k, r) => k.bytes(0) != tree || r.lap == ended)
    laps = laps.updated(tree, ended + 1)

  /** Forgets every sweep key not in `sweepKeys`: the nodes a complete sweep did not visit are gone */
  private[repair] def retainSweep(sweepKeys: Set[Key]): Unit = synchronized:
    records = records.filter((k, _) => !StoreRepairer.isSweepDeferralKey(k) || sweepKeys.contains(k))

  private[repair] def size: Int = synchronized(records.size)

object DeferralState:

  /** @param keys all that a pass which observed `revision` left undone of what the entry records at it */
  private final case class Narrowing(keys: Set[Key], revision: Option[ObjectRevision])

  /** @param deferrals passes that deferred something by a lock, since the last complete one
    * @param stalePasses stale passes since the last complete one
    * @param only what the last pass left to a next one of the same entry revision
    * @param lap the lap of its tree that the entry was last seen in
    */
  private final case class Record(deferrals: Int, stalePasses: Int, only: Option[Narrowing], lap: Long)

/** One repair's use of its entry's record in `state`. A repair given up at its deadline may still finish, while a later
  * repair of the same entry runs, and what it then recorded would be mixed with the later one's. So once `giveUp` has
  * returned, each change fails with RepairGivenUp instead, which also ends the repair there.
  * Safe to call from any thread.
  *
  * @param revision the entry's revision that the repair was given. None for a UnackedCommits entry, which is never
  *                 rewritten in place, and for a sweep's node
  */
private[repair] final class EntryDeferral(state: DeferralState, entryKey: Key, revision: Option[ObjectRevision]):
  private var givenUp = false

  def giveUp(): Unit = synchronized { givenUp = true }

  def staleCount: Int = state.staleCount(entryKey)
  def deferredKeys: Option[Set[Key]] = state.deferredKeys(entryKey, revision)

  def record(result: ReconcileResult): Int = change(state.record(entryKey, result, revision))
  def afterProof(result: ReconcileResult): Unit = change(state.afterProof(entryKey, result, revision))
  def recordStale(result: ReconcileResult): Int = change(state.recordStale(entryKey, result))
  def clear(): Unit = change(state.clear(entryKey))

  private def change[T](f: => T): T = synchronized:
    if givenUp then throw RepairGivenUp(entryKey)
    f

/** A repair went on after it was given up at its deadline. No one waits for it any more */
private[repair] final case class RepairGivenUp(entryKey: Key)
  extends Exception(s"the repair recorded under $entryKey was given up at its deadline")

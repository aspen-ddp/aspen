package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.ReadTimeout
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import scribe.Logging

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** Deletes the repaired entries of one store from one of its pool's trees (ErrorTree or UnackedCommits), with one
  * delete transaction outstanding at a time. Run concurrently, two deletes that take a node's last keys could each
  * still see the other's key, and neither would start the removal of the emptied node.
  *
  * Entries queue while a delete is outstanding, and the next transaction takes up to `maxPerBatch` of them in the order
  * they came. On a busy tree some entries have been rewritten by a later mark by then, or are gone, and one fails the
  * whole batch with KeyNotAtRevision. The tree is then asked which are, those fail, and the rest go as a batch again.
  * If that read times out, the batch is given up. After `MaxBatchAttempts` batches, or any other failure, the entries
  * left are deleted on their own, one after another. What the tree answers only decides which entries are left out: every delete requires its entry's revision.
  *
  * At most one delete of a key waits, so the queue grows with the number of entries, not with how often the object of
  * one is repaired while its delete waits.
  *
  * Each step is given up after `StoreRepairer.RepairDeadline`, and the next batch then runs. A delete given up may still
  * commit, even beside a later one. That is safe, since every delete requires its entry's revision; at worst it leaves
  * an empty node, which readers step over.
  *
  * Safe from any thread.
  */
final class EntryDeleter(deadlines: RepairDeadlines, maxPerBatch: Int = EntryDeleter.MaxDeletesPerBatch)
                        (using ec: ExecutionContext) extends Logging:

  import EntryDeleter.{Entry, MaxBatchAttempts}
  import StoreRepairer.RepairDeadline

  /** In the order the keys came. An entry that replaces another of its key keeps the place */
  private val waiting = mutable.LinkedHashMap.empty[Key, Entry]
  private var running = false

  /** Queues the delete of the entry `key`, if it is still at `revision`.
    *
    * If a delete of the key waits already, a request at the same revision shares it. The waiting delete has yet to
    * start, so for each caller it comes after its repair. A request at another revision takes the waiting one's place,
    * and that one's caller gets false. Revisions have no order, so this may drop the one the tree holds: its entry then
    * stays for a later pass.
    *
    * A batch may hold entries of several callers, and uses the functions of its first. All callers of one deleter must
    * therefore pass functions that do the same.
    *
    * @param stillOwned whether the store is still this host's. Asked before each batch, and again before a failed
    *   batch's entries are deleted, together or singly
    * @param batch deletes all of the entries in one transaction, or none
    * @param single deletes one entry
    * @param current the revision each of the keys is held at in the tree, without those it does not hold
    * @return true once the delete committed; false, with the entry not deleted, if the store is no longer owned or a
    *   later request took this one's place. Fails if the entry's own delete failed, with KeyNotAtRevision if the entry
    *   was found rewritten and RepairEntryGone if it was found gone, if ownership could not be checked, with
    *   ReadTimeout if the lookup of stale entries timed out, or with RepairTimedOut if a step was
    *   given up before the entry was known to be deleted. After RepairTimedOut the entry may be gone, or go later: the caller must treat it as still there, and a later pass finds out
    */
  def delete(key: Key, revision: ObjectRevision,
             stillOwned: () => Future[Boolean],
             batch: List[(Key, ObjectRevision)] => Future[Unit],
             single: (Key, ObjectRevision) => Future[Unit],
             current: List[Key] => Future[Map[Key, ObjectRevision]]): Future[Boolean] =
    val (entry, replaced, start) = synchronized:
      waiting.get(key) match
        case Some(same) if same.revision == revision => (same, None, false)
        case other =>
          val added = Entry(key, revision, stillOwned, batch, single, current)
          waiting.update(key, added)
          val idle = !running
          running = true
          (added, other, idle)
    // Completed outside the lock: its callbacks may run on this thread
    replaced.foreach(_.deleted.success(false))
    if start then runNext()
    entry.deleted.future

  /** Whether no delete waits or runs */
  private[repair] def testingOnlyIdle: Boolean = synchronized(!running)

  /** Runs the next batch, and the one after it when that has settled. Called only by whoever holds `running` */
  private def runNext(): Unit =
    val entries = synchronized:
      val next = waiting.valuesIterator.take(maxPerBatch).toList
      waiting --= next.map(_.key)
      running = next.nonEmpty
      next
    if entries.nonEmpty then
      run(entries).onComplete: outcome =>
        // A failure is that of every entry it left unsettled
        outcome.failed.foreach(err => entries.foreach(_.deleted.tryFailure(err)))
        runNext()

  /** Settles each of `entries`, or fails with what the rest are to fail with. `attempt` counts the batches tried */
  private def run(entries: List[Entry], attempt: Int = 1): Future[Unit] =
    val first = entries.head
    ifOwned(entries):
      bounded(s"delete of ${entries.size} entries")(first.batch(entries.map(e => (e.key, e.revision)))).transformWith:
        case Success(_) =>
          entries.foreach(_.deleted.success(true))
          Future.unit
        case Failure(err: RepairTimedOut) =>
          // It may still commit, and single deletes would collide with it
          logger.warn(s"Gave up a batch of repair entry deletes: $err")
          Future.failed(err)
        case Failure(_: KeyNotAtRevision) if attempt < MaxBatchAttempts =>
          runWithoutStale(entries, attempt)
        case Failure(err) =>
          runSingly(entries, s"their batch failed: $err")

  /** Fails those of `entries` that the tree no longer holds at their revision, and deletes the rest as a batch */
  private def runWithoutStale(entries: List[Entry], attempt: Int): Future[Unit] =
    bounded(s"lookup of ${entries.size} entries")(entries.head.current(entries.map(_.key))).transformWith:
      case Success(held) =>
        val (left, stale) = entries.partition(e => held.get(e.key).contains(e.revision))
        logger.info(s"${stale.size} of ${entries.size} repair entries to delete were rewritten or are gone")
        stale.foreach: e =>
          e.deleted.failure:
            if held.contains(e.key) then
              KeyNotAtRevision(e.key, e.revision)
            else
              RepairEntryGone(e.key)
        if left.isEmpty then
          Future.unit
        else
          run(left, attempt + 1)
      case Failure(err @ (_: RepairTimedOut | _: ReadTimeout)) =>
        // The tree is probably unavailable
        logger.warn(s"Gave up a batch of repair entry deletes: $err")
        Future.failed(err)
      case Failure(err) =>
        runSingly(entries, s"the lookup of the stale ones failed: $err")

  private def runSingly(entries: List[Entry], why: String): Future[Unit] =
    logger.info(s"Deleting ${entries.size} repair entries one at a time, as $why")
    ifOwned(entries)(deleteSingly(entries))

  /** `f`, or every entry settled as not deleted if the store is no longer owned */
  private def ifOwned(entries: List[Entry])(f: => Future[Unit]): Future[Unit] =
    bounded("ownership check")(entries.head.stillOwned()).flatMap: owned =>
      if owned then
        f
      else
        entries.foreach(_.deleted.success(false))
        Future.unit

  /** One after another. A delete that times out ends it, failing the entries left with it: the tree is probably
    * unavailable, and each further entry could hold the deleter for another deadline
    */
  private def deleteSingly(entries: List[Entry]): Future[Unit] =
    entries.foldLeft(Future.unit): (previous, e) =>
      previous.flatMap: _ =>
        bounded(s"delete of entry ${e.key}")(e.single(e.key, e.revision)).transformWith:
          case Success(_) =>
            e.deleted.success(true)
            Future.unit
          case Failure(err: RepairTimedOut) =>
            Future.failed(err)
          case Failure(err) =>
            e.deleted.failure(err)
            Future.unit

  /** `f` within RepairDeadline. One that throws fails the result */
  private def bounded[T](what: String)(f: => Future[T]): Future[T] =
    Future.delegate(deadlines.within(RepairDeadline, what)(f))

object EntryDeleter:

  /** How many entries one transaction deletes at most */
  val MaxDeletesPerBatch: Int = 64

  /** How many times a batch is tried, each time without the entries found stale, before what is left goes singly */
  val MaxBatchAttempts: Int = 3

  /** A queued delete. `deleted` is what the caller of `delete` waits for */
  private final class Entry(val key: Key, val revision: ObjectRevision,
                            val stillOwned: () => Future[Boolean],
                            val batch: List[(Key, ObjectRevision)] => Future[Unit],
                            val single: (Key, ObjectRevision) => Future[Unit],
                            val current: List[Key] => Future[Map[Key, ObjectRevision]]):
    val deleted: Promise[Boolean] = Promise()

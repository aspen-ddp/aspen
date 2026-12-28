package io.github.aspen_ddp.aspen.server.repair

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
  * they came. If it fails, each of its entries is deleted on its own, one after another, since one entry rewritten
  * by a later mark fails the whole batch.
  *
  * Each step is given up after `StoreRepairer.RepairDeadline`, and the next batch then runs. A delete given up may still
  * commit, even beside a later one. That is safe, since every delete requires its entry's revision; at worst it leaves
  * an empty node, which readers step over.
  *
  * Safe from any thread.
  */
final class EntryDeleter(deadlines: RepairDeadlines, maxPerBatch: Int = EntryDeleter.MaxDeletesPerBatch)
                        (using ec: ExecutionContext) extends Logging:

  import EntryDeleter.Entry
  import StoreRepairer.RepairDeadline

  private val waiting = mutable.Queue.empty[Entry]
  private var running = false

  /** Queues the delete of the entry `key`, if it is still at `revision`.
    *
    * A batch may hold entries of several callers, and uses the functions of its first. All callers of one deleter must
    * therefore pass functions that do the same.
    *
    * @param stillOwned whether the store is still this host's. Asked before each batch, and again before a failed
    *   batch's entries are deleted singly
    * @param batch deletes all of the entries in one transaction, or none
    * @param single deletes one entry
    * @return true once the delete committed; false, with the entry not deleted, if the store is no longer owned. Fails
    *   if the entry's own delete failed, if ownership could not be checked, or with RepairTimedOut if a step was given
    *   up before the entry was known to be deleted. After RepairTimedOut the entry may be gone, or go later: the caller
    *   must treat it as still there, and a later pass finds out
    */
  def delete(key: Key, revision: ObjectRevision,
             stillOwned: () => Future[Boolean],
             batch: List[(Key, ObjectRevision)] => Future[Unit],
             single: (Key, ObjectRevision) => Future[Unit]): Future[Boolean] =
    val entry = Entry(key, revision, stillOwned, batch, single)
    val start = synchronized:
      waiting.enqueue(entry)
      val idle = !running
      running = true
      idle
    if start then runNext()
    entry.deleted.future

  /** Runs the next batch, and the one after it when that has settled. Called only by whoever holds `running` */
  private def runNext(): Unit =
    val entries = synchronized:
      val next = List.fill(math.min(maxPerBatch, waiting.size))(waiting.dequeue())
      running = next.nonEmpty
      next
    if entries.nonEmpty then
      run(entries).onComplete: outcome =>
        // A failure is that of every entry it left unsettled
        outcome.failed.foreach(err => entries.foreach(_.deleted.tryFailure(err)))
        runNext()

  /** Settles each of `entries`, or fails with what the rest are to fail with */
  private def run(entries: List[Entry]): Future[Unit] =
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
        case Failure(err) =>
          logger.info(s"Deleting ${entries.size} repair entries one at a time, as their batch failed: $err")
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

  /** A queued delete. `deleted` is what the caller of `delete` waits for */
  private final class Entry(val key: Key, val revision: ObjectRevision,
                            val stillOwned: () => Future[Boolean],
                            val batch: List[(Key, ObjectRevision)] => Future[Unit],
                            val single: (Key, ObjectRevision) => Future[Unit]):
    val deleted: Promise[Boolean] = Promise()

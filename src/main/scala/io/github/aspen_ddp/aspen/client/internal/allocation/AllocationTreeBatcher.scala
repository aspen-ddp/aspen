package io.github.aspen_ddp.aspen.client.internal.allocation

import java.util.concurrent.CancellationException

import scala.collection.mutable
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NoStackTrace
import scala.util.{Failure, Success, Try}

import io.github.aspen_ddp.aspen.client.ExponentialBackoffRetryStrategy.NeverRetried
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId}
import io.github.aspen_ddp.aspen.common.util.LogRateLimit
import scribe.Logging

/** Gathers the entries waiting to be written to a pool's allocation tree, so that one commit of a tree node carries
  * many of them. Stores persist the commits to one object one at a time, so with a commit for each entry the queue for
  * a node grows without limit.
  *
  * It repeats: group the waiting entries by the node that holds their key, then start a batch for each node that has
  * none running, oldest entry first. It never waits to fill a batch: a lone entry starts at once, and those that arrive
  * during a node's batch form its next one. One grouping runs at a time, and none while `maxNodes` batches run.
  *
  * A failed batch's entries each go next in a batch of at most half its size, so an entry that cannot be committed ends
  * alone and the others are recorded without it. Entries sent back wait out a backoff, which delays no other entry.
  *
  * Two entries can have one key (a leader's and a recovery driver's finalizer both run an action). They share its place
  * in a batch when they wait together, and each completes, fails or is cancelled by itself.
  *
  * An entry is tried for as long as it fails, and its action only waits meanwhile. So once one has failed `WarnAfter`
  * times the cause is logged, at most once per `WarnPeriod`. Contention seldom fails an entry that often.
  *
  * Once `stopped` holds no grouping or batch starts. A running batch still settles its entries; the others stay pending.
  *
  * The functions are called without the lock, `group` and `commit` possibly on the thread that adds an entry. `backoff`
  * and `schedule` must not throw, nor may `stopped`.
  *
  * @param what     names the entries in the log
  * @param group    names the node of each key; None is an empty tree, which is treated as one node. The answer may be
  *                 out of date: `commit` must find the real nodes itself. A key it leaves out is grouped again after a
  *                 backoff, as all are when it fails
  * @param commit   records a batch, given oldest first and each key once. Its Future holds the keys it did not record,
  *                 each with the reason: these go back alone to wait, and the rest are recorded. If it fails, none is
  * @param backoff  the delay before an entry is tried again, from its number of failures and the last one's cause
  * @param schedule runs the function once the delay has passed
  * @param stopped  true for good once the batcher's owner has shut down. Cheap: it is asked for every entry added
  * @param maxBatch the keys in one batch at most
  * @param maxNodes the batches running at once at most, each of which may hold a node in memory
  * @param wallClockMillis paces the warnings
  */
private[aspen] class AllocationTreeBatcher[V](what: String,
                                              group: List[Key] => Future[Map[Option[ObjectId], List[Key]]],
                                              commit: List[(Key, V)] => Future[Map[Key, Throwable]],
                                              backoff: (Int, Throwable) => Duration,
                                              schedule: (Duration, () => Unit) => Unit,
                                              stopped: () => Boolean = () => false,
                                              maxBatch: Int = AllocationTreeBatcher.MaxBatch,
                                              maxNodes: Int = AllocationTreeBatcher.MaxNodes,
                                              wallClockMillis: () => Long = () => System.currentTimeMillis())
                                             (using ExecutionContext) extends Logging:
  import AllocationTreeBatcher.*

  require(maxBatch > 0, s"maxBatch must be positive, not $maxBatch")
  require(maxNodes > 0, s"maxNodes must be positive, not $maxNodes")

  /** An entry's variables are guarded by the batcher's lock */
  private final class Entry(val key: Key, val value: V, val arrival: Long) extends Pending:
    val promise: Promise[Unit] = Promise()
    var state: State = State.Waiting
    var failures = 0
    /** The size of the largest batch it may join */
    var limit: Int = maxBatch
    /** The node the last grouping that held it named. It can be out of date, which is harmless */
    var node: Option[Node] = None
    /** Cancelled while in a batch: it is not tried again */
    var cancelled = false

    def complete: Future[Unit] = promise.future

    def cancel(): Unit =
      val left = AllocationTreeBatcher.this.synchronized:
        state match
          case State.Waiting | State.BackingOff =>
            waiting.remove(arrival)
            state = State.Done
            true
          case State.Taken =>
            cancelled = true
            false
          case State.Done => false
      if left then promise.failure(cancellation())

  private final class Batch(val node: Node, val entries: List[Entry]):
    /** Each key once, with its oldest entry's value */
    val content: List[(Key, V)] = entries.distinctBy(_.key).map(e => e.key -> e.value)

  /** The entries in state Waiting, by arrival */
  private val waiting = mutable.TreeMap[Long, Entry]()

  /** The nodes with a batch running */
  private val running = mutable.Set[Node]()

  private var grouping = false

  private var arrivals = 0L

  private val failureLog = new LogRateLimit(WarnPeriod.toMillis, wallClockMillis)

  /** Queues an entry, which completes once a commit has recorded it */
  def add(key: Key, value: V): Pending =
    val entry = synchronized:
      val e = new Entry(key, value, arrivals)
      arrivals += 1
      waiting(e.arrival) = e
      e
    groupWaiting()
    entry

  /** Starts a grouping if there is anything to group. Called after every change that can give it something: an arrival,
    * a return from backoff, the end of a batch or of a grouping.
    *
    * An entry last found in a node whose batch is still running could not start, so it is left out until that batch
    * ends. Otherwise every arrival would group the whole backlog of a busy node again
    */
  private def groupWaiting(): Unit =
    val round = synchronized:
      if grouping || running.size >= maxNodes || stopped() then Nil
      else
        val free = waiting.valuesIterator.filterNot(_.node.exists(running.contains)).toList
        grouping = free.nonEmpty
        free
    if round.nonEmpty then
      attempt(group(round.map(_.key).distinct)).onComplete(grouped(round, _))

  private def grouped(round: List[Entry], result: Try[Map[Node, List[Key]]]): Unit =
    val (batches, left, cause) = synchronized:
      grouping = false
      // An entry can have been cancelled during the grouping
      val present = round.filter(_.state == State.Waiting)
      result match
        case Failure(cause) =>
          present.foreach(take)
          (Nil, present, cause)
        case Success(groups) =>
          val nodes = groups.iterator.flatMap((node, keys) => keys.iterator.map(_ -> node)).toMap
          val (named, omitted) = present.partition(e => nodes.contains(e.key))
          named.foreach(e => e.node = nodes.get(e.key))
          omitted.foreach(take)
          (if stopped() then Nil else startable(), omitted, NotGrouped)
    batches.foreach: batch =>
      attempt(commit(batch.content)).onComplete(ended(batch, _))
    sendBack(left, cause)
    groupWaiting()

  /** Takes the next batch of each node that has none running, while fewer than `maxNodes` run. Both the nodes and the
    * entries of each batch go in arrival order. Needs the lock
    *
    * It chooses from every waiting entry with a known node, not only those just grouped: a batch that ended during the
    * grouping freed older entries that the grouping left out, and newer ones must not overtake them
    */
  private def startable(): List[Batch] =
    val byNode = mutable.LinkedHashMap[Node, mutable.ListBuffer[Entry]]()
    for e <- waiting.valuesIterator; node <- e.node if !running.contains(node) do
      byNode.getOrElseUpdate(node, mutable.ListBuffer()) += e
    byNode.iterator
      .takeWhile(_ => running.size < maxNodes)
      .map: (node, candidates) =>
        running += node
        val batch = new Batch(node, oldest(candidates.toList))
        batch.entries.foreach(take)
        batch
      .toList

  /** The entries of a node's next batch: as many as its oldest entry may be tried with. One that may only be tried in a
    * smaller batch waits until it is the oldest, rather than holding this one to its size
    */
  private def oldest(candidates: List[Entry]): List[Entry] =
    val limit = candidates.head.limit
    val keys = mutable.Set[Key]()
    candidates.filter: e =>
      e.limit >= limit && (keys.contains(e.key) || keys.size < limit && keys.add(e.key))

  private def ended(batch: Batch, result: Try[Map[Key, Throwable]]): Unit =
    val size = batch.content.size
    synchronized:
      running -= batch.node
      if result.isFailure then
        batch.entries.foreach(_.limit = math.max(1, size / 2))
    result match
      case Success(unrecorded) =>
        val (back, recorded) = batch.entries.partition(e => unrecorded.contains(e.key))
        settle(recorded, Success(()))
        back.groupBy(_.key).foreach: (key, entries) =>
          unrecorded(key) match
            case NeverRetried(reason) => settle(entries, Failure(reason))
            case cause => sendBack(entries, cause)
      case Failure(NeverRetried(reason)) if size == 1 => settle(batch.entries, Failure(reason))
      case Failure(cause) => sendBack(batch.entries, cause)
    groupWaiting()

  /** Returns taken entries to the queue after a backoff. Those with as many failures return together, to share batches
    */
  private def sendBack(entries: List[Entry], cause: Throwable): Unit =
    val (cancelled, retried) = synchronized:
      val (cancelled, retried) = entries.partition(_.cancelled)
      retried.foreach: e =>
        e.failures += 1
        e.state = State.BackingOff
      (cancelled, retried.groupBy(_.failures))
    if cancelled.nonEmpty then
      settle(cancelled, Failure(cancellation()))
    retried.foreach: (failures, together) =>
      schedule(backoff(failures, cause), () => requeue(together))
    // Last: an entry's retry never depends on the logging
    warnOfFailing(retried, cause)

  /** Logs the cause if any of the entries, given by their number of failures, has failed `WarnAfter` times */
  private def warnOfFailing(retried: Map[Int, List[Entry]], cause: Throwable): Unit =
    val failing = retried.filter((failures, _) => failures >= WarnAfter)
    if failing.nonEmpty then
      failureLog.admit().foreach: held =>
        val (failures, entries) = failing.maxBy(_._1)
        logger.warn(s"$what: ${failing.values.map(_.size).sum} failed $WarnAfter times or more and will be tried " +
                    s"again. ${entries.minBy(_.arrival).key} failed $failures times, now with: $cause" +
                    LogRateLimit.heldText(held))

  private def requeue(entries: List[Entry]): Unit =
    synchronized:
      entries.filter(_.state == State.BackingOff).foreach: e =>
        e.state = State.Waiting
        waiting(e.arrival) = e
    groupWaiting()

  /** Removes a waiting entry from the queue, to go in a batch or into backoff. Needs the lock */
  private def take(e: Entry): Unit =
    waiting.remove(e.arrival)
    e.state = State.Taken

  /** Completes taken entries */
  private def settle(entries: List[Entry], result: Try[Unit]): Unit =
    synchronized:
      entries.foreach(_.state = State.Done)
    entries.foreach(_.promise.complete(result))

  private def attempt[T](start: => Future[T]): Future[T] =
    try start
    catch case cause: Throwable => Future.failed(cause)

private[aspen] object AllocationTreeBatcher:
  /** The entries of one commit at most: far below the transaction caps, inserts with a lock each included */
  val MaxBatch: Int = 64

  /** The batches of one batcher running at once at most. Each may read a tree node, up to 1 MiB from every store */
  val MaxNodes: Int = 16

  /** The failures of one entry from which on they are logged */
  val WarnAfter: Int = 5

  /** A batcher warns of failing entries at most this often */
  val WarnPeriod: FiniteDuration = 1.minute

  /** An entry handed to a batcher */
  trait Pending:
    /** Completes once a commit has recorded the entry. Fails if it is cancelled, or gets by itself an error that is
      * never retried
      */
    def complete: Future[Unit]

    /** Takes the entry out of the queue and fails it with a CancellationException, unless it is in a batch. Then the
      * batch runs to its end, and the entry fails only if it was not recorded
      */
    def cancel(): Unit

  /** A tree node, or None for an empty tree's */
  private type Node = Option[ObjectId]

  private enum State:
    case Waiting
    /** In a batch, or on its way from a batch or a grouping into backoff */
    case Taken
    case BackingOff
    case Done

  private object NotGrouped extends Exception("the grouping named no node for the key") with NoStackTrace

  private def cancellation(): CancellationException = new CancellationException("cancelled before it was recorded")

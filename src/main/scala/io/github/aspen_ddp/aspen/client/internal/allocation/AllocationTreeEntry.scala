package io.github.aspen_ddp.aspen.client.internal.allocation

import java.util.concurrent.CancellationException

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.client.{AspenClient, ExponentialBackoffRetryStrategy, StoragePool, StopRetrying}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.pool.PoolId

/** A finalization action's entry for its pool's allocation tree, recorded by one of the pool's batchers.
  *
  * The pool is looked up with the client's retry strategy, then the entry is handed to the batcher, which tries it until
  * it is recorded. So `complete` stays open until a transaction holding the entry has committed, the entry is
  * cancelled, or it meets an error that is never retried
  *
  * @param batcherOf the pool's batcher for entries of this kind
  */
private[allocation] class AllocationTreeEntry[V](client: AspenClient,
                                                 poolId: PoolId,
                                                 key: Key,
                                                 value: V,
                                                 batcherOf: StoragePool => AllocationTreeBatcher[V]):

  given ExecutionContext = client.clientContext

  private val promise = Promise[Unit]()

  /** Guarded by this object's lock, which is never held while the batcher is called: it may commit on this thread */
  private var cancelled = false

  /** The entry in the batcher's queue, once handed over. Guarded as `cancelled` is */
  private var pending: Option[AllocationTreeBatcher.Pending] = None

  def complete: Future[Unit] = promise.future

  /** Starts recording the entry. Does nothing once it is cancelled */
  def record(): Unit =
    client.retryStrategy.retryUntilSuccessful:
      if isCancelled then
        Future.failed(StopRetrying(cancellation()))
      else
        client.getStoragePool(poolId)
    .onComplete:
      case Success(pool) => handOver(batcherOf(pool))
      case Failure(cause) => promise.tryFailure(cause)

  /** Fails the entry with a CancellationException unless it is in a batch, which runs to its end and decides. A cancel
    * that meets the hand-over can fail an entry that is then recorded all the same: the action's work is idempotent
    */
  def cancel(): Unit =
    val handedOver = synchronized:
      cancelled = true
      pending
    handedOver match
      case Some(entry) => entry.cancel()
      case None => promise.tryFailure(cancellation())

  private def handOver(batcher: AllocationTreeBatcher[V]): Unit =
    if !isCancelled then
      val entry = batcher.add(key, value)
      promise.completeWith(entry.complete)
      val cancelledMeanwhile = synchronized:
        pending = Some(entry)
        cancelled
      if cancelledMeanwhile then
        entry.cancel()

  private def isCancelled: Boolean = synchronized(cancelled)

  private def cancellation(): CancellationException = new CancellationException("cancelled before it was recorded")

private[allocation] object AllocationTreeEntry:

  /** A batcher of entries for `tree`, with the backoff and the timer of the client's retries. Neither throws, as the
    * batcher requires: the backoff's window is never empty, and a timer that was shut down drops what it is given
    *
    * @param what   as AllocationTreeBatcher's
    * @param commit as AllocationTreeBatcher's
    */
  def batcher[V](client: AspenClient, tree: TieredKeyValueList, what: String)
                (commit: List[(Key, V)] => Future[Map[Key, Throwable]]): AllocationTreeBatcher[V] =
    val retries = new ExponentialBackoffRetryStrategy(client)
    new AllocationTreeBatcher[V](
      what = what,
      group = tree.groupByNode,
      commit = commit,
      backoff = retries.backoff,
      schedule = (delay, retry) => client.backgroundTaskManager.schedule(delay)(retry()),
      stopped = () => client.isShutDown)(using client.clientContext)

package io.github.aspen_ddp.aspen.amoebafs.nfs

import com.github.benmanes.caffeine.cache.Ticker
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Flushes of file handles evicted from AmoebaNFS's handle cache, keyed by inode number.
  *
  * An evicted handle may still hold UNSTABLE writes that the client has not yet COMMITted. COMMIT
  * runs against whatever handle is cached now, so it must also wait for the evicted handles' flushes,
  * and must report their failures: otherwise a COMMIT can succeed for data that was never written.
  * A successful flush is forgotten as soon as it completes. A failed one is kept until a COMMIT
  * (drain) reports it, unless it failed because the inode was deleted: a COMMIT of a deleted inode reports STALE
  * when it loads the inode, before any drain, so that failure would never be reported.
  *
  * No COMMIT may ever come (the client died, or only makes synchronous writes), so a failure is forgotten after
  * `failureRetention`. A COMMIT later than that would succeed for lost data, so the retention is far longer than a
  * client holds back a COMMIT. The number of failures is not capped for the same reason: an outage that fails many
  * flushes must not push out failures that are about to be reported. Only an inode's latest failure is kept, as a
  * COMMIT reports only one.
  */
class EvictedFlushes(failureRetention: FiniteDuration = 1.day, ticker: Ticker = Ticker.systemTicker())
                    (using ec: ExecutionContext):
  /** Flushes whose completion has not been handled yet */
  private var pending: Map[Long, List[Future[Unit]]] = Map()

  /** The latest undrained failure of each inode. Accessed only while synchronized, as `pending` is */
  private val failures: Cache[Long, Throwable] =
    Scaffeine().expireAfterWrite(failureRetention).ticker(ticker).build[Long, Throwable]()

  def add(inode: Long, flush: Future[Unit]): Unit =
    synchronized:
      pending += inode -> (flush :: pending.getOrElse(inode, Nil))
    flush.onComplete: result =>
      synchronized:
        // A flush no longer pending was drained: that COMMIT reports its failure
        if remove(inode, flush) then
          result match
            case Success(_) | Failure(WriteFailed(_: InvalidInode)) =>
            case Failure(cause) => failures.put(inode, cause)

  /** Completes when every tracked flush of `inode` has completed. Fails if any of them failed. */
  def drain(inode: Long): Future[Unit] =
    val flushes = synchronized:
      val failed = failures.getIfPresent(inode).map(Future.failed[Unit])
      val l = failed.toList ::: pending.getOrElse(inode, Nil)
      failures.invalidate(inode)
      pending -= inode
      l
    flushes.foldLeft(Future.unit)((acc, f) => acc.flatMap(_ => f))

  def isEmpty: Boolean = synchronized:
    failures.cleanUp() // the size counts expired entries until they are cleaned up
    pending.isEmpty && failures.estimatedSize() == 0

  /** Whether `flush` was still pending */
  private def remove(inode: Long, flush: Future[Unit]): Boolean =
    val (removed, rest) = pending.getOrElse(inode, Nil).partition(_ eq flush)
    if rest.isEmpty then
      pending -= inode
    else
      pending += inode -> rest
    removed.nonEmpty

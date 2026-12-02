package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Flushes of file handles evicted from AmoebaNFS's handle cache, keyed by inode number.
  *
  * An evicted handle may still hold UNSTABLE writes that the client has not yet COMMITted. COMMIT
  * runs against whatever handle is cached now, so it must also wait for the evicted handles' flushes,
  * and must report their failures: otherwise a COMMIT can succeed for data that was never written.
  * A successful flush is forgotten as soon as it completes. A failed one is kept until a COMMIT
  * (drain) reports it, unless it failed because the inode was deleted: a COMMIT of a deleted inode reports STALE
  * when it loads the inode, before any drain, so that failure would be kept forever.
  */
class EvictedFlushes(using ec: ExecutionContext):
  private var pending: Map[Long, List[Future[Unit]]] = Map()

  def add(inode: Long, flush: Future[Unit]): Unit =
    synchronized:
      pending += inode -> (flush :: pending.getOrElse(inode, Nil))
    flush.onComplete:
      case Success(_) => remove(inode, flush)
      case Failure(WriteFailed(_: InvalidInode)) => remove(inode, flush)
      case Failure(_) => // kept for the next drain to report

  /** Completes when every tracked flush of `inode` has completed. Fails if any of them failed. */
  def drain(inode: Long): Future[Unit] =
    val flushes = synchronized:
      val l = pending.getOrElse(inode, Nil)
      pending -= inode
      l
    flushes.foldLeft(Future.unit)((acc, f) => acc.flatMap(_ => f))

  def isEmpty: Boolean = synchronized { pending.isEmpty }

  private def remove(inode: Long, flush: Future[Unit]): Unit = synchronized:
    pending.get(inode).foreach: l =>
      l.filterNot(_ eq flush) match
        case Nil => pending -= inode
        case rest => pending += inode -> rest

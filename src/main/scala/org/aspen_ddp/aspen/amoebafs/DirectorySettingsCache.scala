package org.aspen_ddp.aspen.amoebafs

import com.github.benmanes.caffeine.cache.Ticker
import com.github.blemale.scaffeine.{Cache, Scaffeine}
import org.aspen_ddp.aspen.amoebafs.error.InvalidInode
import org.aspen_ddp.aspen.common.objects.ObjectId

import scala.collection.immutable.VectorMap
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

object DirectorySettingsCache:

  /** Bounds how long a change by another server that this one was not told of goes unnoticed */
  private val EntryLifetime: FiniteDuration = 1.minute

  private val MaxEntries: Long = 10_000

  /** A walk that cached parents may have misled. `used` are the directories it came by */
  private case class Misled(used: Iterable[ObjectId], cause: Throwable)

/** Each directory's own settings and parent, by which the settings of its ancestors are found. An entry holds nothing
  * inherited, so a change of a directory invalidates only that directory's entry, and everything below it follows.
  *
  * Keyed by the inode object, as inode numbers can be reused. Keeps no reference to the `read` of a walk that has
  * ended: the cache can outlive the FileSystem that uses it.
  */
class DirectorySettingsCache(ticker: Ticker = Ticker.systemTicker())(using ExecutionContext):
  import DirectorySettingsCache.*

  type Read = DirectoryPointer => Future[(DirectorySettings, Option[DirectoryPointer])]

  private type Entry = (DirectorySettings, Option[DirectoryPointer])

  /** Guarded by this, together with `reading` */
  private val entries: Cache[ObjectId, Entry] =
    Scaffeine().ticker(ticker).expireAfterWrite(EntryLifetime).maximumSize(MaxEntries).build[ObjectId, Entry]()

  /** The reads in flight that no invalidation has overtaken */
  private var reading: Map[ObjectId, Future[Entry]] = Map()

  /** `directory` and its ancestors, nearest first. `read` yields a directory's own settings and parent, and must
    * include every change acknowledged before it, or an invalidation could be followed by a read of the old state.
    * It must fail with InvalidInode for a deleted directory, which is how a walk over an outdated parent shows.
    *
    * Cached parents can be out of date after moves by other servers, and then lead to a deleted directory or in a
    * circle. Such a walk starts again without the entries it used, once. Fails with InvalidInode or
    * IllegalStateException if that one ends the same way.
    */
  def chain(directory: DirectoryPointer)(read: Read): Future[List[(DirectoryPointer, DirectorySettings)]] =
    walk(directory, VectorMap(), read).flatMap:
      case Right(chain) => Future.successful(chain)
      case Left(first) =>
        // At once, so that nothing read before the last of them is dropped is used again
        synchronized:
          first.used.foreach(invalidate)
        walk(directory, VectorMap(), read).map:
          case Right(chain) => chain
          case Left(second) => throw second.cause

  /** Drops what is known of the directory with the inode object `directory`. Walks that start afterwards read it again.
    * A read of it in flight still answers the walks that wait for it
    */
  def invalidate(directory: ObjectId): Unit = synchronized:
    entries.invalidate(directory)
    reading -= directory

  /** @param passed the directories below `directory` that the walk came by, nearest to its start first */
  private def walk(directory: DirectoryPointer, passed: VectorMap[ObjectId, (DirectoryPointer, DirectorySettings)],
                   read: Read): Future[Either[Misled, List[(DirectoryPointer, DirectorySettings)]]] =
    val id = directory.pointer.id
    if passed.contains(id) then
      val cause = new IllegalStateException(s"Directory ${directory.uuid} is its own ancestor")
      Future.successful(Left(Misled(passed.keys, cause)))
    else
      entry(directory, read).transformWith:
        case Success((settings, oparent)) =>
          val chain = passed + (id -> (directory, settings))
          oparent match
            case Some(parent) => walk(parent, chain, read)
            case None => Future.successful(Right(chain.values.toList))
        case Failure(e: InvalidInode) => Future.successful(Left(Misled(passed.keys ++ Iterable(id), e)))
        case Failure(cause) => Future.failed(cause)

  private def entry(directory: DirectoryPointer, read: Read): Future[Entry] = synchronized:
    val id = directory.pointer.id
    entries.getIfPresent(id).map(Future.successful).orElse(reading.get(id)).getOrElse:
      val promise = Promise[Entry]()
      reading += id -> promise.future
      Future.delegate(read(directory)).onComplete: result =>
        // Before the walks go on, so that whoever sees one complete finds its entries
        synchronized:
          if reading.get(id).contains(promise.future) then
            reading -= id
            result.foreach(entries.put(id, _))
        promise.complete(result)
      promise.future

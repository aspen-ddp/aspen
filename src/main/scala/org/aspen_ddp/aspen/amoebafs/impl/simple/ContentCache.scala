package org.aspen_ddp.aspen.amoebafs.impl.simple

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import org.aspen_ddp.aspen.client.DataObjectState

/** The cached segments of all files of a filesystem, bounded by their total size. One cache for all, since a bound per
  * file adds up over the hundreds of files a server keeps open.
  */
class ContentCache(maxBytes: Long):

  import ContentCache.Key

  // Evicts on the caller's thread, so the bound holds when a put returns
  private val cache: Cache[Key, DataObjectState] = Scaffeine()
    .maximumWeight(maxBytes)
    .weigher[Key, DataObjectState]((_, dos) => dos.data.size)
    .executor(_.run())
    .build[Key, DataObjectState]()

  /** The total size of the cached segments. For tests */
  private[simple] def heldBytes: Long =
    cache.cleanUp()
    cache.asMap().valuesIterator.map(_.data.size.toLong).sum

  /** One file object's part of the cache */
  class FilePart:
    // Names the part's entries. Not this object, so that entries do not keep their file alive
    private var owner = new Object

    private def key(offset: Long): Key = synchronized(Key(owner, offset))

    def get(offset: Long): Option[DataObjectState] = cache.getIfPresent(key(offset))

    def put(offset: Long, dos: DataObjectState): Unit = cache.put(key(offset), dos)

    def invalidate(offset: Long): Unit = cache.invalidate(key(offset))

    /** Takes effect at once. The old entries can no longer be found, and are evicted as the cache fills */
    def invalidateAll(): Unit = synchronized:
      owner = new Object

object ContentCache:
  private case class Key(owner: Object, offset: Long)

  /** An eighth of the heap, up to 512 MiB */
  def defaultMaxBytes: Long = math.min(Runtime.getRuntime.maxMemory / 8, 512L * 1024 * 1024)

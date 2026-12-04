package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

/** The cached content pages of all files of a filesystem, bounded by the memory they take. One cache for all, since a bound
  * per file adds up over the hundreds of files a server keeps open.
  */
class ContentCache(maxBytes: Long):

  import ContentCache.{EntryOverhead, Key, Page}

  // Evicts on the caller's thread, so the bound holds when a put returns
  private val cache: Cache[Key, Page] = Scaffeine()
    .maximumWeight(maxBytes)
    .weigher[Key, Page]((_, page) => page.data.size + EntryOverhead)
    .executor(_.run())
    .build[Key, Page]()

  /** The total size of the cached pages. For tests */
  private[simple] def heldBytes: Long =
    cache.cleanUp()
    cache.asMap().valuesIterator.map(_.data.size.toLong).sum

  /** One file object's part of the cache, by the pages' offsets in the file */
  class FilePart:
    // Names the part's entries. Not this object, so that entries do not keep their file alive
    private var owner = new Object

    private def key(offset: Long): Key = synchronized(Key(owner, offset))

    def get(offset: Long): Option[Page] = cache.getIfPresent(key(offset))

    def put(offset: Long, page: Page): Unit = cache.put(key(offset), page)

    def invalidate(offset: Long): Unit = cache.invalidate(key(offset))

    /** Takes effect at once. The old entries can no longer be found, and are evicted as the cache fills */
    def invalidateAll(): Unit = synchronized:
      owner = new Object

object ContentCache:
  /** Content of a segment at `revision`. Shorter than a full page where the segment ends: zeros follow */
  case class Page(revision: ObjectRevision, data: DataBuffer)

  /** About what an entry takes besides its data. Without it, tiny pages would take several times the bound, and empty
    * ones would never be evicted
    */
  private val EntryOverhead = 512

  private case class Key(owner: Object, offset: Long)

  /** An eighth of the heap, up to 512 MiB */
  def defaultMaxBytes: Long = math.min(Runtime.getRuntime.maxMemory / 8, 512L * 1024 * 1024)

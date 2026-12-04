package io.github.aspen_ddp.aspen.amoebadisk

import com.github.blemale.scaffeine.{Cache, Scaffeine}

import java.util.Arrays
import scala.concurrent.ExecutionContext

/** Known committed bytes of one block object, as sorted non-overlapping (offset, bytes) pieces. Immutable: merging
  * builds a new block, and the piece arrays are never mutated once held, so a block may be shared freely.
  */
final class CleanBlock private (val pieces: Vector[(Int, Array[Byte])]):

  val bytes: Long = pieces.foldLeft(0L)((n, p) => n + p._2.length)

  /** This block with `data` at `offset` replacing the parts of the pieces it overlaps. Takes ownership of `data` */
  def merge(offset: Int, data: Array[Byte]): CleanBlock = mergeAll(Vector((offset, data)))

  /** This block with the sorted, non-overlapping `added` replacing the parts of the pieces they overlap, in one pass
    * over both. Takes ownership of their arrays
    */
  def mergeAll(added: IndexedSeq[(Int, Array[Byte])]): CleanBlock =
    val news = added.filter(_._2.nonEmpty)
    if news.isEmpty then
      this
    else
      val b = Vector.newBuilder[(Int, Array[Byte])]
      var i = 0
      // Where the last piece taken from `news` ends
      var replacedTo = 0
      pieces.foreach: (o, d) =>
        val e = o + d.length
        // The start of what is left of this piece
        var pos = math.max(o, replacedTo)
        while i < news.length && news(i)._1 < e do
          val (a, bytes) = news(i)
          if pos < a then
            b += ((pos, Arrays.copyOfRange(d, pos - o, a - o)))
          b += news(i)
          replacedTo = a + bytes.length
          pos = math.max(pos, replacedTo)
          i += 1
        if pos == o then
          b += ((o, d))
        else if pos < e then
          b += ((pos, Arrays.copyOfRange(d, pos - o, d.length)))
      while i < news.length do
        b += news(i)
        i += 1
      CleanBlock(b.result())

object CleanBlock:
  val empty: CleanBlock = CleanBlock(Vector.empty)


/** Committed block content held by the owner, bounded to `maxBytes` of piece data. Entries are evicted whole, by
  * the cache's size policy. Maintenance runs on the calling thread, so the bound holds once each call returns.
  * Thread-safe; `VirtualDisk` calls it under its monitor, which keeps a merge consistent with the block's revision.
  */
final class CleanCache(maxBytes: Long):

  private val cache: Cache[Long, CleanBlock] = Scaffeine()
    .executor(ExecutionContext.parasitic)
    .maximumWeight(maxBytes)
    .weigher[Long, CleanBlock]((_, block) => math.min(block.bytes, Int.MaxValue).toInt)
    .build[Long, CleanBlock]()

  def get(index: Long): Option[CleanBlock] = cache.getIfPresent(index)

  /** Adds `bytes` at `offset` to the block's entry, replacing what it overlaps. Takes ownership of `bytes` */
  def merge(index: Long, offset: Int, bytes: Array[Byte]): Unit = mergeAll(index, Vector((offset, bytes)))

  /** Adds the sorted, non-overlapping pieces to the block's entry, replacing what they overlap. Takes ownership of
    * their arrays
    */
  def mergeAll(index: Long, added: IndexedSeq[(Int, Array[Byte])]): Unit =
    if added.exists(_._2.nonEmpty) then
      cache.asMap().updateWith(index): block =>
        Some(block.getOrElse(CleanBlock.empty).mergeAll(added))

  def invalidate(index: Long): Unit = cache.invalidate(index)

  def clear(): Unit = cache.invalidateAll()

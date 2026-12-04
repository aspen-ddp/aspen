package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}

import java.util.Arrays

/** Overwrites the object's bytes at `offset` with `data`. Bytes beyond the current end of the object extend it */
final case class RangedWrite(offset: Int, data: Array[Byte]):

  def end: Long = offset.toLong + data.length

  override def equals(other: Any): Boolean = other match
    case that: RangedWrite => offset == that.offset && Arrays.equals(data, that.data)
    case _ => false

  override def hashCode: Int = 31 * Arrays.hashCode(data) + offset


/** The object state a ranged write needs: the object's revision, its logical length, and the current bytes
  * under every range that will be written. The revision becomes the revision requirement of the update, so a
  * stale state aborts the transaction.
  *
  * `pieces` holds (offset, bytes) pairs of known content lying within the object. They are sorted by offset and each
  * ends after the one before it, so `oldBytes` can binary search them: a commit of many small writes asks for each
  * write's bytes.
  */
final class RangedWriteState private[aspen] (
  val pointer: DataObjectPointer,
  val revision: ObjectRevision,
  val length: Int,
  pieces: IndexedSeq[(Int, Array[Byte])]):

  /** The existing bytes in [offset, offset + len) clipped to the object length. Throws IllegalArgumentException
    * if this state does not hold all of them
    */
  def oldBytes(offset: Int, len: Int): Array[Byte] =
    require(offset >= 0 && len >= 0, s"Invalid range offset $offset length $len")
    val end = math.min(offset.toLong + len, length.toLong).toInt
    if offset >= end then
      Array.emptyByteArray
    else
      val result = new Array[Byte](end - offset)
      var pos = offset
      var i = firstEndingAfter(offset)
      while pos < end do
        // Piece i is the first that ends after pos, so no other holds pos if it starts later
        if i >= pieces.length || pieces(i)._1 > pos then
          throw new IllegalArgumentException(s"Ranged write state for ${pointer.id} does not hold byte $pos")
        val (o, b) = pieces(i)
        val n = math.min(end, o + b.length) - pos
        System.arraycopy(b, pos - o, result, pos - offset, n)
        pos += n
        i += 1
      result

  /** The index of the first piece that ends after `pos`, else their count */
  private def firstEndingAfter(pos: Int): Int =
    var lo = 0
    var hi = pieces.length
    while lo < hi do
      val mid = (lo + hi) >>> 1
      val (o, b) = pieces(mid)
      if o + b.length <= pos then lo = mid + 1 else hi = mid
    lo


object RangedWriteState:

  /** Uses the full content of a normal read. No further read is needed */
  def fromObject(state: DataObjectState): RangedWriteState =
    val data = state.data.getByteArray
    new RangedWriteState(state.pointer, state.revision, data.length, Vector((0, data)))

  /** Builds a state from byte ranges read at a single revision of an object of `length` bytes.
    * Each piece is (offset, bytes read) and must lie within the object. They may be in any order and overlap.
    *
    * For an application that already holds the bytes, from a cache or its own ranged reads, and so need not read them
    * again. They must be the object's bytes at `revision`: the update requires that revision but cannot check them
    */
  def fromRanges(
    pointer: DataObjectPointer,
    revision: ObjectRevision,
    length: Int,
    pieces: List[(Int, Array[Byte])]): RangedWriteState =
    // A piece ending no later than one before it adds no bytes
    val rising = Vector.newBuilder[(Int, Array[Byte])]
    var covered = 0
    pieces.sortBy(_._1).foreach: (o, b) =>
      checkWithin(o, b, length)
      if o + b.length > covered then
        rising += ((o, b))
        covered = o + b.length
    fromSortedRanges(pointer, revision, length, rising.result())

  /** As `fromRanges`, for pieces already sorted by offset, each ending after the one before it. They are used as given,
    * without a sort or copy, so the caller must not change them afterwards
    */
  def fromSortedRanges(
    pointer: DataObjectPointer,
    revision: ObjectRevision,
    length: Int,
    pieces: IndexedSeq[(Int, Array[Byte])]): RangedWriteState =
    require(length >= 0, s"Invalid object length $length")
    var lastOffset = 0
    var lastEnd = 0
    pieces.foreach: (o, b) =>
      checkWithin(o, b, length)
      require(o >= lastOffset && o + b.length > lastEnd, s"Piece at $o of ${b.length} bytes is out of order")
      lastOffset = o
      lastEnd = o + b.length
    new RangedWriteState(pointer, revision, length, pieces)

  private def checkWithin(offset: Int, bytes: Array[Byte], length: Int): Unit =
    require(offset >= 0 && offset.toLong + bytes.length <= length,
      s"Piece at $offset of ${bytes.length} bytes lies outside an object of $length bytes")

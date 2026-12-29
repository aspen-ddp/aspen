package io.github.aspen_ddp.aspen.client.internal.allocation

/** Divides the external indices of an FSIF pool, `[0, indexCount)`, into `bitmapCount` contiguous ranges whose sizes
  * differ by at most one. Each range is tracked by a bitmap object of its own.
  */
final case class FsifIndexPartition(indexCount: Int, bitmapCount: Int):
  require(bitmapCount >= 1 && bitmapCount <= indexCount,
    s"bitmapCount must be in [1, $indexCount] (the index count): $bitmapCount")

  /** The first index of the bitmap's range */
  def start(bitmap: Int): Int = (bitmap.toLong * indexCount / bitmapCount).toInt

  def size(bitmap: Int): Int = start(bitmap + 1) - start(bitmap)

  /** The bitmap whose range holds `index`: the largest whose start is not past it */
  def bitmapOf(index: Int): Int = (((index + 1L) * bitmapCount - 1) / indexCount).toInt

object FsifIndexPartition:
  /** Bitmap objects of a pool whose creator does not say */
  val DefaultBitmaps: Int = 25

  /** All of a pool's bitmaps are allocated in the transaction that creates it, and its state names each */
  val MaxBitmaps: Int = 256

  /** The partition for `requested` bitmaps, fewer if the pool has fewer indices
    *
    * @throws IllegalArgumentException if `requested` is not in `[1, MaxBitmaps]`
    */
  def forRequested(indexCount: Int, requested: Int): FsifIndexPartition =
    require(requested >= 1 && requested <= MaxBitmaps,
      s"the number of allocation bitmaps must be in [1, $MaxBitmaps]: $requested")
    FsifIndexPartition(indexCount, math.min(requested, indexCount))

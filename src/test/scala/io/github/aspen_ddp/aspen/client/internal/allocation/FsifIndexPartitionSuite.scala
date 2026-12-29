package io.github.aspen_ddp.aspen.client.internal.allocation

import io.github.aspen_ddp.aspen.server.store.backend.fsif.FsifLayout

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class FsifIndexPartitionSuite extends AnyFunSuite with Matchers:

  private val cases = List((1, 25), (24, 25), (25, 25), (26, 25), (3000, 25), (1025, 2), (7, 1))

  test("every index belongs to exactly the range that holds it"):
    for (indexCount, requested) <- cases do
      val p = FsifIndexPartition.forRequested(indexCount, requested)
      withClue(s"$p: "):
        (0 until indexCount).foreach: i =>
          val b = p.bitmapOf(i)
          b should (be >= 0 and be < p.bitmapCount)
          i should (be >= p.start(b) and be < p.start(b) + p.size(b))

  test("the ranges cover the index space, none is empty and their sizes differ by at most one"):
    for (indexCount, requested) <- cases do
      val p = FsifIndexPartition.forRequested(indexCount, requested)
      val sizes = (0 until p.bitmapCount).map(p.size)
      withClue(s"$p, sizes $sizes: "):
        p.bitmapCount should be(math.min(indexCount, requested))
        sizes.sum should be(indexCount)
        sizes.min should be > 0
        sizes.max - sizes.min should be <= 1

  test("a request outside 1 to 256 is refused"):
    an[IllegalArgumentException] should be thrownBy FsifIndexPartition.forRequested(1000, 0)
    an[IllegalArgumentException] should be thrownBy FsifIndexPartition.forRequested(1000, 257)
    FsifIndexPartition.forRequested(1000, 256).bitmapCount should be(256)

  test("a partition has between one bitmap and one per index"):
    an[IllegalArgumentException] should be thrownBy FsifIndexPartition(10, 0)
    an[IllegalArgumentException] should be thrownBy FsifIndexPartition(10, 11)

  test("the largest pool does not overflow"):
    val p = FsifIndexPartition(FsifLayout.MaxSegmentCount, 256)
    p.bitmapOf(FsifLayout.MaxSegmentCount - 1) should be(255)
    p.start(255) + p.size(255) should be(FsifLayout.MaxSegmentCount)

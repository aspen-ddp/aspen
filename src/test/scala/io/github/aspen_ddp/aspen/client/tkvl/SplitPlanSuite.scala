package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite

/** Expectations were derived by hand from the loop formerly duplicated in KeyValueListNode.insert/rename:
 *  halfSize = total / 2; start with the last key; keep taking the next lower key until the moved size
 *  plus that key's size reaches halfSize.
 */
class SplitPlanSuite extends AnyFunSuite:

  private def sizes(pairs: (String, Int)*): List[(Key, Int)] = pairs.map((k, s) => (Key(k), s)).toList

  private def keys(names: String*): List[Key] = names.map(Key(_)).toList

  test("equal sizes move the upper half"):
    // total 50, half 25: [e]=10, +d=20 < 25, +c=30 >= 25 stops
    assert(SplitPlan.keysToMove(sizes("a" -> 10, "b" -> 10, "c" -> 10, "d" -> 10, "e" -> 10)) == keys("d", "e"))

  test("a single key moves that key"):
    assert(SplitPlan.keysToMove(sizes("a" -> 10)) == keys("a"))

  test("two keys move the last one"):
    // half 10: [b]=10, +a=20 >= 10 stops
    assert(SplitPlan.keysToMove(sizes("a" -> 10, "b" -> 10)) == keys("b"))

  test("a large last key moves alone"):
    // total 140, half 70: [e]=100, +d=110 >= 70 stops
    assert(SplitPlan.keysToMove(sizes("a" -> 10, "b" -> 10, "c" -> 10, "d" -> 10, "e" -> 100)) == keys("e"))

  test("a large first key stays left"):
    // total 55, half 27: [d]=5, +c=10, +b=15 < 27, +a=55 >= 27 stops
    assert(SplitPlan.keysToMove(sizes("a" -> 40, "b" -> 5, "c" -> 5, "d" -> 5)) == keys("b", "c", "d"))

  private def plainFit(sizes: IndexedSeq[Int], maxNodeSize: Int): (Int, Int) => Boolean =
    (i, j) => sizes.slice(i, j).sum <= maxNodeSize

  test("runs use the fewest nodes, as near equal as the greedy choice allows"):
    // 10 entries of 10 in nodes of 40: three nodes; the first run aims at 100 / 3 = 33 and takes 30, the second
    // aims at 70 / 2 = 35 and takes the first of the equally near 30 and 40
    val sizes = IndexedSeq.fill(10)(10)
    assert(SplitPlan.runs(sizes, 40, plainFit(sizes, 40)).contains(List(0, 3, 6)))

  test("runs always make at least two nodes"):
    val sizes = IndexedSeq(1, 1)
    assert(SplitPlan.runs(sizes, 100, plainFit(sizes, 100)).contains(List(0, 1)))

  test("runs are None when no division fits"):
    assert(SplitPlan.runs(IndexedSeq(1, 1, 1), 100, (_, _) => false).isEmpty)

  test("runs of a node of many small entries are planned in memory linear in its entries"):
    // 400,000 entries, 500 to a node: keeping every start's possible ends took 200 million list cells, more than a
    // test JVM's heap
    val sizes = IndexedSeq.fill(400000)(1)
    val prefix = sizes.scanLeft(0)(_ + _)
    assert(SplitPlan.runs(sizes, 500, (i, j) => prefix(j) - prefix(i) <= 500)
      .contains((0 until 400000 by 500).toList))

  test("runs size few of a start's possible runs"):
    // 400,000 entries, 500 to a node: every start's every end, 200 million fits calls, took ~30 s for a 100,000 entry
    // batch of small entries
    val sizes = IndexedSeq.fill(400000)(1)
    val prefix = sizes.scanLeft(0)(_ + _)
    var calls = 0L
    assert(SplitPlan.runs(sizes, 500, (i, j) => { calls += 1; prefix(j) - prefix(i) <= 500 })
      .contains((0 until 400000 by 500).toList))
    assert(calls < 3L * sizes.size, s"$calls fits calls")

  /** runs as it was before it skipped the ends that cannot lower a start's count: asks `fits` of every end */
  private def everyEndRuns(sizes: IndexedSeq[Int], maxNodeSize: Int, fits: (Int, Int) => Boolean): Option[List[Int]] =
    val n = sizes.size
    val prefix = sizes.scanLeft(0)(_ + _)
    def pairs(i: Int, j: Int): Int = prefix(j) - prefix(i)
    def ends(i: Int): Iterator[Int] =
      Iterator.range(i + 1, n + 1).takeWhile(j => pairs(i, j) <= maxNodeSize).filter(j => !(i == 0 && j == n))
        .filter(j => fits(i, j))
    val nodes = new Array[Int](n + 1)
    java.util.Arrays.fill(nodes, -1)
    nodes(n) = 0
    for i <- (n - 1) to 0 by -1 do
      nodes(i) = ends(i).foldLeft(-1)((fewest, j) =>
        if nodes(j) < 0 then fewest
        else if fewest < 0 then nodes(j) + 1
        else math.min(fewest, nodes(j) + 1))
    if nodes(0) < 0 then None
    else
      def choose(i: Int): List[Int] =
        if i == n then Nil
        else
          val target = pairs(i, n) / nodes(i)
          val j = ends(i).filter(j => nodes(j) == nodes(i) - 1).minBy(j => math.abs(pairs(i, j) - target))
          i :: choose(j)
      Some(choose(0))

  test("runs plan as asking fits of every end does, whatever fits refuses"):
    // Random sizes, and a fits that also refuses some runs at random (as a long key's overhead can), so the counts
    // are not monotone in the end
    val random = new scala.util.Random(7)
    for round <- 0 until 300 do
      val n = 2 + random.nextInt(60)
      val sizes = IndexedSeq.fill(n)(1 + random.nextInt(20))
      val maxNodeSize = 20 + random.nextInt(80)
      val refused = Set.fill(random.nextInt(n * 3))((random.nextInt(n), 1 + random.nextInt(n)))
      val prefix = sizes.scanLeft(0)(_ + _)
      val fits = (i: Int, j: Int) => prefix(j) - prefix(i) <= maxNodeSize && !refused.contains((i, j))
      assert(SplitPlan.runs(sizes, maxNodeSize, fits) == everyEndRuns(sizes, maxNodeSize, fits),
        s"round $round: sizes $sizes, maxNodeSize $maxNodeSize, refused $refused")

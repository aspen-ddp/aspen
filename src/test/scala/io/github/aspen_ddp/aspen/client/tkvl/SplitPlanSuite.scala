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

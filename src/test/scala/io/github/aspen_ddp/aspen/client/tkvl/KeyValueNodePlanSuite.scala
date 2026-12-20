package io.github.aspen_ddp.aspen.client.tkvl

import java.util.UUID

import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Delete, Insert, Key, KeyValueObjectPointer, ObjectId,
  ObjectRevision, SetMax, SetRight, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState}
import org.scalatest.funsuite.AnyFunSuite

import scala.util.Random

/** Verifies the KeyValueListNode planning functions without a cluster. Plans are applied to an in-memory list of
  * nodes with `KVObjectState.applyOps` and measured with `KVObjectState.encodedSizeIDA`, which is how the stores
  * measure a slice, so a node over `maxNodeSize` here is a node a store would refuse.
  */
class KeyValueNodePlanSuite extends AnyFunSuite:
  import KeyValueListNode.*

  private val ordering = ByteArrayKeyOrdering

  /** A node as a store holds it */
  private case class Stored(pointer: KeyValueObjectPointer,
                            minimum: Key,
                            max: Option[Key],
                            right: Option[Value],
                            content: Map[Key, ValueState])

  private var declinedJoins = 0
  private var multiSplits = 0
  private var batchJoins = 0
  private var removedWithSplit = 0

  private class Tier(ida: IDA, val maxNodeSize: Int):
    private var nextId = 1
    var nodes: Vector[Stored] = Vector.empty

    def newPointer(): KeyValueObjectPointer =
      val n = nextId
      nextId += 1
      new KeyValueObjectPointer(ObjectId(new UUID(1, n)), PoolId(new UUID(2, 0)), new Array[Byte](40))

    nodes = Vector(Stored(newPointer(), Key.AbsoluteMinimum, None, None, Map()))

    def tailOf(n: Stored): Option[KeyValueListPointer] = n.right.map(v => KeyValueListPointer(v.bytes))

    def shapeOf(n: Stored): NodeShape =
      val contents = n.content.map((k, vs) => k -> KeyValueObjectState.ValueState(vs.value, vs.revision, vs.timestamp))
      val tail = tailOf(n)
      // As if the node's last update wrote its newest entry, so that appends may split it at its end
      val lastUpdate = contents.valuesIterator.map(_.timestamp).maxOption
      NodeShape(n.pointer, ida, ordering, n.minimum, tail.map(_.minimum), tail, contents, lastUpdate)

    def sizeOf(n: Stored): Int = KVObjectState.encodedSizeIDA(ida, Some(n.minimum), n.max, None, n.right, n.content)

    def indexFor(key: Key): Int =
      nodes.lastIndexWhere(n => ordering.compare(n.minimum, key) <= 0)

    private def apply(n: Stored, ops: List[io.github.aspen_ddp.aspen.common.objects.KeyValueOperation]): Stored =
      val (_, max, _, right, content) = KVObjectState.applyOps(Some(n.minimum), n.max, None, n.right, n.content, ops)
      n.copy(max = max, right = right, content = content)

    /** A moved entry as the new node stores it: a carried entry keeps its revision */
    private def storedEntry(e: NewEntry): ValueState =
      new ValueState(e.value, e.carried.map(_.revision).getOrElse(ObjectRevision.Null), HLCTimestamp.Zero)

    private def applyPlan(index: Int, plan: ChangePlan): Unit =
      val n = nodes(index)
      plan match
        case InPlace(_, ops) => nodes = nodes.updated(index, apply(n, ops))

        case Split(_, newMinimum, newContent, newTail, leftOps) =>
          val newPtr = newPointer()
          val rightNode = Stored(newPtr, newMinimum, None, newTail,
            newContent.map((k, e) => k -> storedEntry(e)))
          val rightPtr = KeyValueListPointer(newMinimum, newPtr)
          val left = apply(n, SetMax(newMinimum) :: SetRight(rightPtr.toArray) :: leftOps)
          nodes = nodes.patch(index, Vector(left, rightNode), 1)

        case SplitMany(_, newNodes, newTail, leftOps) =>
          multiSplits += 1
          val ptrs = newNodes.map(_ => newPointer())
          val stored = newNodes.indices.map: j =>
            val nn = newNodes(j)
            val next = newNodes.lift(j + 1).map(m => KeyValueListPointer(m.minimum, ptrs(j + 1)))
            Stored(ptrs(j), nn.minimum, next.map(_.minimum), next.map(p => Value(p.toArray)).orElse(newTail),
              nn.content.map((k, e) => k -> storedEntry(e)))
          val first = KeyValueListPointer(newNodes.head.minimum, ptrs.head)
          val left = apply(n, SetMax(first.minimum) :: SetRight(first.toArray) :: leftOps)
          nodes = nodes.patch(index, left +: stored, 1)

    /** Throws NodeSizeExceeded like the executors do */
    def insert(key: Key, value: Value): Unit =
      val index = indexFor(key)
      applyPlan(index, planInsert(shapeOf(nodes(index)), key, value, maxNodeSize, PutRequirement.Checked))

    /** Splits the node at `index` if it is over the limit, as `SplitFinalizationAction` settles a node */
    def settle(index: Int): Boolean =
      planSettle(shapeOf(nodes(index)), maxNodeSize) match
        case None => false
        case Some(plan) =>
          applyPlan(index, plan)
          true

    def rename(oldKey: Key, newKey: Key): Unit =
      val index = indexFor(oldKey)
      applyPlan(index, planRename(shapeOf(nodes(index)), oldKey, newKey, maxNodeSize))

    def delete(key: Key): Unit =
      val index = indexFor(key)
      val n = nodes(index)
      planDelete(shapeOf(n), key) match
        case NothingToDelete =>
        case RemoveKey(_) => nodes = nodes.updated(index, apply(n, List(Delete(key))))
        case ConsiderJoin(rp) =>
          val r = nodes(index + 1)
          assert(r.pointer == rp.pointer)
          val source = JoinSource(rp, r.max, tailOf(r),
            r.content.map((k, vs) => k -> KeyValueObjectState.ValueState(vs.value, vs.revision, vs.timestamp)))
          planJoin(shapeOf(n), key, source) match
            case None =>
              declinedJoins += 1
              nodes = nodes.updated(index, apply(n, List(Delete(key))))
            case Some(ops) => nodes = nodes.patch(index, Vector(apply(n, ops)), 2)
      removeEmptyNodes()

    /** Applies a batch as `ListBatch` does: every node holding ops is planned once, before anything changes, and an
      * emptied node absorbs its right neighbor only if the batch leaves the neighbor alone. Throws like the
      * executors, leaving the tier as it was, as an aborted transaction would.
      */
    def batch(ops: List[BatchOp]): Unit =
      val saved = nodes
      try
        val groups = BatchOp.sorted(ops, ordering).groupBy(op => indexFor(op.key))
        val plans = groups.toList.map((i, gops) => i -> planBatch(shapeOf(nodes(i)), BatchOp.sorted(gops, ordering), maxNodeSize))
        // Right to left, so that the indices of the nodes still to change stay valid
        plans.sortBy(-_._1).foreach: (i, plan) =>
          plan match
            case Unchanged | RequirementsOnly(_) =>
            case Change(change) => applyPlan(i, change)
            case Empties(_, removed) =>
              val n = nodes(i)
              val joined =
                if tailOf(n).isDefined && !groups.contains(i + 1) then
                  val r = nodes(i + 1)
                  val source = JoinSource(KeyValueListPointer(r.minimum, r.pointer), r.max, tailOf(r),
                    r.content.map((k, vs) => k -> KeyValueObjectState.ValueState(vs.value, vs.revision, vs.timestamp)))
                  planBatchJoin(shapeOf(n), removed, source) match
                    case Some(joinOps) =>
                      batchJoins += 1
                      nodes = nodes.patch(i, Vector(apply(n, joinOps)), 2)
                      true
                    case None => false
                else
                  false
              if !joined then
                nodes = nodes.updated(i, apply(n, removed.map(Delete(_))))
        removeEmptyNodes()
      catch
        case e: Throwable =>
          nodes = saved
          throw e

    /** What `TailRemovalFinalizationAction` does for every emptied node. A node whose predecessor cannot be relinked
      * is left in place.
      */
    def removeEmptyNodes(): Unit =
      nodes.filter(n => n.content.isEmpty && n.minimum != Key.AbsoluteMinimum).foreach(n => removeEmpty(n.pointer))

    private def removeEmpty(pointer: KeyValueObjectPointer): Unit =
      val index = nodes.indexWhere(_.pointer == pointer)
      assert(index > 0, "the first node is never removed")
      val pred = nodes(index - 1)
      try
        val plan = planRelink(shapeOf(pred), tailOf(nodes(index)), maxNodeSize)
        if plan.isInstanceOf[Split] then removedWithSplit += 1
        applyPlan(index - 1, plan)
        nodes = nodes.filterNot(_.pointer == pointer)
      catch
        case _: NodeSizeExceeded => stuck += pointer

    /** Empty nodes whose removal threw NodeSizeExceeded */
    var stuck: Set[KeyValueObjectPointer] = Set.empty

    def entries: List[(Key, Value)] =
      nodes.iterator.flatMap: n =>
        n.content.toList.sortWith((a, b) => ordering.compare(a._1, b._1) < 0).map((k, vs) => k -> vs.value)
      .toList

    /** What the stores and the tier's readers rely on */
    def checkInvariants(context: String): Unit =
      nodes.zipWithIndex.foreach: (n, i) =>
        assert(sizeOf(n) <= maxNodeSize, s"$context: node $i is ${sizeOf(n)} bytes, over $maxNodeSize")
        val upper = nodes.lift(i + 1).map(_.minimum)
        n.content.keys.foreach: k =>
          assert(ordering.compare(k, n.minimum) >= 0, s"$context: key below node $i's minimum")
          assert(upper.forall(u => ordering.compare(k, u) < 0), s"$context: key above node $i's range")
        assert(tailOf(n).map(_.minimum) == upper, s"$context: node $i's right pointer does not lead to node ${i + 1}")
      nodes.zipWithIndex.foreach: (n, i) =>
        assert(i == 0 || n.content.nonEmpty || stuck.contains(n.pointer), s"$context: node $i is empty")
      val keys = entries.map(_._1)
      assert(keys == keys.sortWith((a, b) => ordering.compare(a, b) < 0), s"$context: tier is out of order")

  private def key(bytes: Int*): Key = Key(bytes.map(_.toByte).toArray)

  private def padded(length: Int, fill: Int): Key = Key(Array.fill[Byte](length)(fill.toByte))

  private def value(length: Int): Value = Value(new Array[Byte](length))

  private def randomKey(rnd: Random): Key =
    // Few distinct leading bytes with widely varying lengths so that a short key can sort after a long one that
    // shares its prefix, giving nodes whose minimum is much longer than that of the node to their right
    val len = if rnd.nextInt(4) == 0 then 1 + rnd.nextInt(120) else 1 + rnd.nextInt(6)
    Key(Array.tabulate[Byte](len)(i => if i == len - 1 then rnd.nextInt(256).toByte else (1 + rnd.nextInt(3)).toByte))

  private def randomValue(rnd: Random): Value =
    value(if rnd.nextBoolean() then rnd.nextInt(8) else rnd.nextInt(250))

  private val idas: List[(String, IDA)] = List("Replication" -> Replication(3, 2), "ReedSolomon" -> ReedSolomon(5, 3, 4))

  for (idaName, ida) <- idas; limit <- List(400, 1024, 4096); seed <- 1 to 10 do
    test(s"random inserts, overwrites, renames and deletes keep every node within the limit ($idaName, limit $limit, seed $seed)"):
      val rnd = new Random(seed)
      val tier = new Tier(ida, limit)
      var model = Map.empty[List[Byte], List[Byte]]
      var applied = 0

      for step <- 0 until 300 do
        val k = randomKey(rnd)
        val v = randomValue(rnd)
        val roll = rnd.nextInt(10)
        val context = s"step $step"

        def tryChange(change: => Unit, expected: => Unit): Unit =
          val before = tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList)
          try
            change
            expected
            applied += 1
          catch
            case _: NodeSizeExceeded =>
              // A rejected change must leave the tier untouched
              assert(tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList) == before, context)

        if roll < 4 then
          // Mostly keys that exist, since random keys almost never collide
          val victim = if model.nonEmpty && rnd.nextInt(5) > 0 then Key(model.keys.drop(rnd.nextInt(model.size)).head.toArray) else k
          tier.delete(victim)
          model -= victim.bytes.toList
        else if roll < 5 && model.nonEmpty then
          // Rename within the node that holds the key, as the node-level operation requires
          val old = Key(model.keys.drop(rnd.nextInt(model.size)).head.toArray)
          val target = tier.indexFor(old)
          val newKey = randomKey(rnd)
          if tier.indexFor(newKey) == target && !model.contains(newKey.bytes.toList) then
            tryChange(tier.rename(old, newKey), { model = model - old.bytes.toList + (newKey.bytes.toList -> model(old.bytes.toList)) })
        else
          tryChange(tier.insert(k, v), { model += k.bytes.toList -> v.bytes.toList })

        tier.checkInvariants(context)

      assert(tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList).toMap == model)
      assert(applied > 50)
      assert(tier.nodes.size > 1 || limit > 1024)

  test("a split with a long new minimum leaves both nodes within the limit"):
    // Nine ~100 byte pairs with a short stored maximum and right pointer, then an insert that splits near a
    // 100 byte key. The new maximum and right pointer each grow by the key's length, which the pairs alone ignore.
    val tier = new Tier(Replication(3, 2), 1024)
    (1 to 8).foreach(i => tier.insert(key(1, i), value(60)))
    tier.insert(key(9), value(60))
    (1 to 3).foreach(i => tier.insert(padded(100, i), value(60)))
    tier.checkInvariants("long minimum")
    assert(tier.nodes.size > 1)

  test("a pair too large for any node is rejected"):
    val tier = new Tier(Replication(3, 2), 400)
    intercept[NodeSizeExceeded](tier.insert(key(1), value(400)))
    assert(tier.entries.isEmpty)

  test("a batch of many small entries into one node is planned as a SplitMany"):
    // 100,000 entries of ~16 bytes, ~4,000 to a 64 KiB node: no split into two fits, which planSplit found by
    // summing every candidate split's pairs anew, ~10 billion steps, before planMultiSplit's SplitMany. The time is
    // printed, not asserted (a wall-clock bound is flaky on a loaded machine): SplitPlanSuite's count of fits calls
    // guards the complexity deterministically.
    val shape = NodeShape(new KeyValueObjectPointer(ObjectId(new UUID(1, 1)), PoolId(new UUID(2, 0)), new Array[Byte](40)),
      Replication(3, 2), ordering, Key.AbsoluteMinimum, None, None, Map())
    val ops = (0 until 100000).toList.map: i =>
      BatchOp.Put(Key(BigInt(i).toByteArray.reverse.padTo(4, 0.toByte).reverse), value(4), PutRequirement.Checked)
    val start = System.nanoTime()
    val plan = planBatch(shape, ops, 64 * 1024)
    val seconds = (System.nanoTime() - start) / 1e9
    plan match
      case Change(SplitMany(_, newNodes, _, _)) => assert(newNodes.size > 20)
      case other => fail(s"Not a SplitMany: $other")
    println(f"planning a 100,000-entry batch into one node took $seconds%.2f s")

  test("a node that cannot be split into two fitting nodes is rejected and left alone"):
    // Two pairs that each fit alone but cannot share a node, and a long key that makes the left node's maximum
    // and right pointer too large to leave room for either
    val tier = new Tier(Replication(3, 2), 400)
    tier.insert(key(1), value(200))
    intercept[NodeSizeExceeded](tier.insert(padded(150, 2), value(200)))
    assert(tier.entries.map(_._1) == List(key(1)))
    tier.checkInvariants("rejected split")

  private def entry(v: Value) = new ValueState(v, ObjectRevision.Null, HLCTimestamp.Zero)

  private def linkTo(minimum: Key, pointer: KeyValueObjectPointer): Option[Value] =
    Some(Value(KeyValueListPointer(minimum, pointer).toArray))

  /** Pairs added to an empty node with the given bounds for as long as it stays within `limit` */
  private def filled(ida: IDA, limit: Int, minimum: Key, max: Option[Key], right: Option[Value], prefix: Int,
                     valueLength: Int): Map[Key, ValueState] =
    Iterator.from(0).scanLeft(Map[Key, ValueState]())((c, i) => c + (key(prefix, i) -> entry(value(valueLength))))
      .takeWhile(c => KVObjectState.encodedSizeIDA(ida, Some(minimum), max, None, right, c) <= limit).toList.last

  /** A head node over `limit` that no split into two can bring within it, as concurrent inserts of disjoint keys can
    * leave a node: each checks only its own insert against the node it read (an upper tier, whose split finalization
    * actions run in parallel, routinely). Pairs total just under two nodes, so each half also carries an overhead.
    */
  private def overfilledTier(ida: IDA, limit: Int): Tier =
    val tier = new Tier(ida, limit)
    val content = filled(ida, 2 * limit - 4, Key.AbsoluteMinimum, None, None, 0, 40)
    tier.nodes = Vector(tier.nodes(0).copy(content = content))
    assert(tier.sizeOf(tier.nodes(0)) > limit)
    intercept[NodeSizeExceeded](planSplit(tier.shapeOf(tier.nodes(0)),
      content.map((k, vs) => k -> KeyValueObjectState.ValueState(vs.value, vs.revision, vs.timestamp)), limit))
    tier

  for (idaName, ida) <- idas do
    test(s"an insert into a node over the limit that no split into two can hold splits it into more ($idaName)"):
      val tier = overfilledTier(ida, 512)
      val before = tier.entries.map(_._1)
      tier.insert(key(0, 200), value(40))
      tier.checkInvariants("overfilled insert")
      assert(tier.nodes.size > 2)
      assert(tier.entries.map(_._1) == before :+ key(0, 200))

    test(s"settling a node over the limit splits it into nodes within it, keeping every entry ($idaName)"):
      val tier = overfilledTier(ida, 512)
      val before = tier.entries.map(_._1)
      assert(tier.settle(0))
      tier.checkInvariants("settled")
      assert(tier.nodes.size > 2)
      assert(tier.entries.map(_._1) == before)
      assert(tier.nodes.indices.forall(i => !tier.settle(i)))

    test(s"settling a node within the limit plans nothing ($idaName)"):
      val tier = new Tier(ida, 512)
      tier.nodes = Vector(tier.nodes(0).copy(content = filled(ida, 512, Key.AbsoluteMinimum, None, None, 0, 40)))
      assert(planSettle(tier.shapeOf(tier.nodes(0)), 512).isEmpty)

    test(s"a rename in a node over the limit that no split into two can hold splits it into more ($idaName)"):
      val tier = overfilledTier(ida, 512)
      val before = tier.entries.map(_._1)
      tier.rename(key(0, 1), key(0, 200, 1))
      tier.checkInvariants("overfilled rename")
      assert(tier.nodes.size > 2)
      assert(tier.entries.map(_._1) == before.filterNot(_ == key(0, 1)) :+ key(0, 200, 1))

    test(s"relinking a predecessor over the limit that no split into two can hold splits it into more ($idaName)"):
      val tier = overfilledTier(ida, 512)
      val head = tier.nodes(0)
      val emptyPtr = tier.newPointer()
      val rightPtr = tier.newPointer()
      val emptyMin = key(5)
      val rightMin = key(6)
      tier.nodes = Vector(
        head.copy(max = Some(emptyMin), right = linkTo(emptyMin, emptyPtr)),
        Stored(emptyPtr, emptyMin, Some(rightMin), linkTo(rightMin, rightPtr), Map()),
        Stored(rightPtr, rightMin, None, None, Map(rightMin -> entry(value(1)))))
      val before = tier.entries.map(_._1)
      tier.removeEmptyNodes()
      assert(tier.stuck.isEmpty)
      tier.checkInvariants("overfilled relink")
      assert(!tier.nodes.exists(_.pointer == emptyPtr))
      assert(tier.nodes.last.pointer == rightPtr)
      assert(tier.entries.map(_._1) == before)

  test("an emptied node whose join is declined is removed, with its predecessor pointing at the right neighbor"):
    // The emptied node's minimum is much longer than the right node's, so absorbing the right node would make it larger
    val ida = Replication(3, 2)
    val tier = new Tier(ida, 1024)
    val longMin = padded(120, 1)
    val rightMin = key(5)
    val headPtr = tier.nodes(0).pointer
    val leftPtr = tier.newPointer()
    val rightPtr = tier.newPointer()
    val rightContent = filled(ida, 1024, rightMin, None, None, 5, 40)
    val right = Stored(rightPtr, rightMin, None, None, rightContent)
    val left = Stored(leftPtr, longMin, Some(rightMin), linkTo(rightMin, rightPtr), Map(longMin -> entry(value(10))))
    val head = Stored(headPtr, Key.AbsoluteMinimum, Some(longMin), linkTo(longMin, leftPtr), Map(key(0) -> entry(value(10))))
    tier.nodes = Vector(head, left, right)
    assert(tier.sizeOf(right) <= 1024)

    tier.delete(longMin)

    tier.checkInvariants("removed")
    assert(tier.nodes.map(_.pointer) == Vector(headPtr, rightPtr))
    assert(tier.nodes(1).content.size == rightContent.size)
    assert(tier.tailOf(tier.nodes(0)).map(_.pointer) == Some(rightPtr))

  test("removing an emptied node splits the predecessor when the longer link no longer fits"):
    val ida = Replication(3, 2)
    val tier = new Tier(ida, 400)
    val emptyMin = key(5)
    val rightMin = padded(120, 9)
    val headPtr = tier.nodes(0).pointer
    val emptyPtr = tier.newPointer()
    val rightPtr = tier.newPointer()
    val headContent = filled(ida, 400, Key.AbsoluteMinimum, Some(emptyMin), linkTo(emptyMin, emptyPtr), 0, 20)
    val head = Stored(headPtr, Key.AbsoluteMinimum, Some(emptyMin), linkTo(emptyMin, emptyPtr), headContent)
    // Empty, as after a delete whose join was declined when the neighbor was another node with a shorter minimum
    val empty = Stored(emptyPtr, emptyMin, Some(rightMin), linkTo(rightMin, rightPtr), Map())
    val right = Stored(rightPtr, rightMin, None, None, Map(rightMin -> entry(value(1))))
    tier.nodes = Vector(head, empty, right)
    assert(headContent.size > 3)
    assert(KVObjectState.encodedSizeIDA(ida, Some(Key.AbsoluteMinimum), Some(rightMin), None, linkTo(rightMin, rightPtr),
      headContent) > 400)

    tier.removeEmptyNodes()

    tier.checkInvariants("split")
    assert(tier.nodes.size == 3)
    assert(tier.nodes.forall(_.content.nonEmpty))
    assert(!tier.nodes.exists(_.pointer == emptyPtr))
    assert(tier.nodes.last.pointer == rightPtr)
    assert(tier.entries.map(_._1.bytes.toList).toSet == (headContent.keys ++ Set(rightMin)).map(_.bytes.toList).toSet)

  test("an emptied node is left in place when its predecessor can neither hold the link nor split"):
    val ida = Replication(3, 2)
    val tier = new Tier(ida, 400)
    val emptyMin = key(5)
    val rightMin = padded(120, 9)
    val headPtr = tier.nodes(0).pointer
    val emptyPtr = tier.newPointer()
    val rightPtr = tier.newPointer()
    // A single pair that fits with the short link but not with the long one
    val pairLength = (1 to 400).findLast: n =>
      KVObjectState.encodedSizeIDA(ida, Some(Key.AbsoluteMinimum), Some(emptyMin), None, linkTo(emptyMin, emptyPtr),
        Map(key(0) -> entry(value(n)))) <= 400
    .get
    val head = Stored(headPtr, Key.AbsoluteMinimum, Some(emptyMin), linkTo(emptyMin, emptyPtr),
      Map(key(0) -> entry(value(pairLength))))
    // Empty, as after a delete whose join was declined when the neighbor was another node with a shorter minimum
    val empty = Stored(emptyPtr, emptyMin, Some(rightMin), linkTo(rightMin, rightPtr), Map())
    val right = Stored(rightPtr, rightMin, None, None, Map(rightMin -> entry(value(1))))
    tier.nodes = Vector(head, empty, right)

    tier.removeEmptyNodes()

    assert(tier.nodes.map(_.pointer) == Vector(headPtr, emptyPtr, rightPtr))
    assert(tier.stuck == Set(emptyPtr))
    tier.checkInvariants("left in place")

  test("a join whose result is no larger than the absorbed node is performed"):
    val tier = new Tier(Replication(3, 2), 1024)
    (1 to 14).foreach(i => tier.insert(key(i), value(100)))
    assert(tier.nodes.size > 1)
    val before = tier.nodes.size
    tier.entries.filter(_._1.bytes(0) <= tier.nodes(1).minimum.bytes(0) - 1).foreach(e => tier.delete(e._1))
    tier.checkInvariants("join")
    assert(tier.nodes.size < before)
    assert(tier.entries.size == tier.nodes.map(_.content.size).sum)

  test("overwriting the only key of a node with a value that fits alone stays in place"):
    val tier = new Tier(Replication(3, 2), 400)
    tier.insert(key(1), value(150))
    // 250 bytes fit in a 400 byte node by themselves but not alongside the 150 bytes being replaced
    tier.insert(key(1), value(250))
    tier.checkInvariants("overwrite")
    assert(tier.nodes.size == 1)
    assert(tier.entries.map((k, v) => k -> v.bytes.length) == List(key(1) -> 250))

  test("renaming the only key of a node to a longer key that fits alone stays in place"):
    val tier = new Tier(Replication(3, 2), 400)
    tier.insert(key(1), value(250))
    tier.rename(key(1), padded(20, 2))
    tier.checkInvariants("rename")
    assert(tier.nodes.size == 1)
    assert(tier.entries.map(_._1) == List(padded(20, 2)))

  test("overwriting a key never splits a node when the value does not grow"):
    for seed <- 1 to 20 do
      val rnd = new Random(seed)
      val tier = new Tier(Replication(3, 2), 1024)
      var model = Map.empty[List[Byte], Value]
      // Fill the nodes as full as inserts allow
      while tier.nodes.size < 4 do
        val k = randomKey(rnd)
        val v = randomValue(rnd)
        tier.insert(k, v)
        model += k.bytes.toList -> v
      val nodeCount = tier.nodes.size
      model.foreach: (k, v) =>
        tier.insert(Key(k.toArray), v)
        tier.checkInvariants(s"seed $seed")
      assert(tier.nodes.size == nodeCount, s"seed $seed: overwriting with identical values split a node")

  test("insert requirements"):
    val ida = Replication(3, 2)
    val tier = new Tier(ida, 1024)
    tier.insert(key(1), value(10))
    val shape = tier.shapeOf(tier.nodes(0))
    intercept[io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists]:
      planInsert(shape, key(1), value(10), 1024, PutRequirement.MustNotExist)
    planInsert(shape, key(2), value(10), 1024, PutRequirement.MustNotExist) match
      case InPlace(reqs, ops) =>
        assert(reqs.map(_.getClass.getSimpleName) == List("WithinRange", "DoesNotExist"))
        assert(ops.map(_.getClass.getSimpleName) == List("Insert"))
      case other => fail(s"Expected InPlace, got $other")

  /** A node holding `held` at known revisions, for requirement checks */
  private def shapeHolding(held: (Key, ObjectRevision)*): NodeShape =
    val ptr = new KeyValueObjectPointer(ObjectId(new UUID(1, 1)), PoolId(new UUID(2, 0)), new Array[Byte](40))
    val contents = held.map((k, rev) => k -> KeyValueObjectState.ValueState(value(10), rev, HLCTimestamp.now)).toMap
    NodeShape(ptr, Replication(3, 2), ordering, Key.AbsoluteMinimum, None, None, contents)

  private def keyReqs(plan: Any): List[KeyValueUpdate.KeyRequirement] = plan match
    case InPlace(reqs, _) => reqs.filterNot(_.isInstanceOf[KeyValueUpdate.WithinRange])
    case Change(p) => keyReqs(p)
    case Empties(reqs, _) => reqs
    case other => fail(s"Unexpected plan $other")

  test("a Checked put of a present key requires its KeyRevision"):
    val rev = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev)
    assert(keyReqs(planInsert(shape, key(1), value(10), 1024, PutRequirement.Checked)) ==
      List(KeyValueUpdate.KeyRevision(key(1), rev)))
    assert(keyReqs(planBatch(shape, List(BatchOp.Put(key(1), value(10), PutRequirement.Checked)), 1024)) ==
      List(KeyValueUpdate.KeyRevision(key(1), rev)))

  test("a Checked put of an absent key requires DoesNotExist"):
    val shape = shapeHolding(key(1) -> new ObjectRevision(UUID.randomUUID()))
    assert(keyReqs(planInsert(shape, key(2), value(10), 1024, PutRequirement.Checked)) ==
      List(KeyValueUpdate.DoesNotExist(key(2))))
    assert(keyReqs(planBatch(shape, List(BatchOp.Put(key(2), value(10), PutRequirement.Checked)), 1024)) ==
      List(KeyValueUpdate.DoesNotExist(key(2))))

  test("an AtRevision put requires the given revision"):
    val rev = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> new ObjectRevision(UUID.randomUUID()))
    assert(keyReqs(planInsert(shape, key(1), value(10), 1024, PutRequirement.AtRevision(rev))) ==
      List(KeyValueUpdate.KeyRevision(key(1), rev)))

  test("a planned delete requires the key's KeyRevision, not Exists"):
    val rev1 = new ObjectRevision(UUID.randomUUID())
    val rev2 = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev1, key(2) -> rev2)
    assert(deleteRequirements(shape, key(1)) == List(KeyValueUpdate.KeyRevision(key(1), rev1)))
    assert(keyReqs(planBatch(shape, List(BatchOp.Remove(key(2))), 1024)) ==
      List(KeyValueUpdate.KeyRevision(key(2), rev2)))
    assert(keyReqs(planBatch(shape, List(BatchOp.Remove(key(1)), BatchOp.Remove(key(2))), 1024)) ==
      List(KeyValueUpdate.KeyRevision(key(1), rev1), KeyValueUpdate.KeyRevision(key(2), rev2)))
    // A key the node does not hold is not deleted, as before
    assert(planDelete(shape, key(3)) == NothingToDelete)
    assert(planBatch(shape, List(BatchOp.Remove(key(3))), 1024) == Unchanged)

  test("a delete at a revision requires that revision and fails unless the node holds the key at it"):
    val rev1 = new ObjectRevision(UUID.randomUUID())
    val rev2 = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev1, key(2) -> rev2)
    assert(keyReqs(planBatch(shape, List(BatchOp.Remove(key(2), Some(rev2))), 1024)) ==
      List(KeyValueUpdate.KeyRevision(key(2), rev2)))
    // Emptying the node at the revisions read
    assert(keyReqs(planBatch(shape, List(BatchOp.Remove(key(1), Some(rev1)), BatchOp.Remove(key(2), Some(rev2))),
      1024)) == List(KeyValueUpdate.KeyRevision(key(1), rev1), KeyValueUpdate.KeyRevision(key(2), rev2)))
    // Changed since read, and gone since read
    assertThrows[KeyNotAtRevision](planBatch(shape, List(BatchOp.Remove(key(2), Some(rev1))), 1024))
    assertThrows[KeyNotAtRevision](planBatch(shape, List(BatchOp.Remove(key(3), Some(rev1))), 1024))

  test("requireAtRevision only plans a requirement-only update"):
    val rev = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev)
    assert(planBatch(shape, List(BatchOp.Require(key(1), Some(rev))), 1024) ==
      RequirementsOnly(List(KeyValueUpdate.KeyRevision(key(1), rev))))

  test("requireAbsent only plans a requirement-only update that also keeps the key in the node's range"):
    val shape = shapeHolding(key(1) -> new ObjectRevision(UUID.randomUUID()))
    // WithinRange: a split moving the key's range to a new node, which may then take the key, fails the check
    assert(planBatch(shape, List(BatchOp.Require(key(2), None)), 1024) ==
      RequirementsOnly(List(KeyValueUpdate.WithinRange(key(2), ordering), KeyValueUpdate.DoesNotExist(key(2)))))

  test("a requirement the node as read already contradicts fails at once"):
    val rev = new ObjectRevision(UUID.randomUUID())
    val other = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev)
    assert(intercept[KeyNotAtRevision](planBatch(shape, List(BatchOp.Require(key(1), Some(other))), 1024)) ==
      KeyNotAtRevision(key(1), other))
    assert(intercept[KeyNotAtRevision](planBatch(shape, List(BatchOp.Require(key(2), Some(other))), 1024)) ==
      KeyNotAtRevision(key(2), other))
    assert(intercept[KeyNotAbsent](planBatch(shape, List(BatchOp.Require(key(1), None)), 1024)) ==
      KeyNotAbsent(key(1)))

  test("a requirement rides with the node's writes"):
    val rb = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(2) -> rb)
    planBatch(shape, List(put(key(1), value(10)), BatchOp.Require(key(2), Some(rb))), 1024) match
      case Change(InPlace(reqs, ops)) =>
        assert(reqs.contains(KeyValueUpdate.KeyRevision(key(2), rb)))
        assert(ops.map { case i: Insert => (i.key, i.value.toList); case o => o } ==
          List((key(1), value(10).bytes.toList)))
      case other => fail(s"Expected an in-place change, got $other")

  test("a requirement survives a split of its node, whichever side its key lands on"):
    val rb = new ObjectRevision(UUID.randomUUID())
    for b <- List(key(1), key(200)) do
      val shape = shapeHolding(b -> rb)
      val ops = BatchOp.sorted(BatchOp.Require(b, Some(rb)) :: (10 to 19).toList.map(i => put(key(i), value(150))),
        ordering)
      planBatch(shape, ops, 1024) match
        case Change(Split(reqs, _, _, _, _)) => assert(reqs.contains(KeyValueUpdate.KeyRevision(b, rb)))
        case Change(SplitMany(reqs, _, _, _)) => assert(reqs.contains(KeyValueUpdate.KeyRevision(b, rb)))
        case other => fail(s"Expected a split, got $other")

  test("a requirement is kept when the batch empties its node"):
    val rev1 = new ObjectRevision(UUID.randomUUID())
    val rev2 = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev1, key(2) -> rev2)
    val ops = List(BatchOp.Remove(key(1)), BatchOp.Remove(key(2)), BatchOp.Require(key(3), None))
    planBatch(shape, ops, 1024) match
      case Empties(reqs, removed) =>
        assert(reqs.contains(KeyValueUpdate.DoesNotExist(key(3))))
        assert(removed == List(key(1), key(2)))
      case other => fail(s"Expected Empties, got $other")

  test("a batch names each key at most once, requirements included"):
    val rev = new ObjectRevision(UUID.randomUUID())
    val ins = List(TKVLInsert(key(1), value(1)))
    assertThrows[IllegalArgumentException](BatchOp.from(ins, Nil, requireAbsent = List(key(1))))
    assertThrows[IllegalArgumentException](BatchOp.from(Nil, List(key(1)), requireAtRevision = List(key(1) -> rev)))
    assertThrows[IllegalArgumentException](BatchOp.from(Nil, Nil, List(key(1) -> rev), requireAbsent = List(key(1))))
    assertThrows[IllegalArgumentException](
      BatchOp.from(Nil, Nil, requireAtRevision = List(key(1) -> rev), requireAbsent = List(key(1))))
    assertThrows[IllegalArgumentException](BatchOp.from(Nil, Nil,
      requireAtRevision = List(key(1) -> rev, key(1) -> new ObjectRevision(UUID.randomUUID()))))
    assert(BatchOp.from(Nil, Nil, requireAtRevision = List(key(1) -> rev), requireAbsent = List(key(2))) ==
      List(BatchOp.Require(key(1), Some(rev)), BatchOp.Require(key(2), None)))

  test("rename requires KeyRevision on the old key and KeyRevision or DoesNotExist on the new key"):
    val rev1 = new ObjectRevision(UUID.randomUUID())
    val rev2 = new ObjectRevision(UUID.randomUUID())
    val shape = shapeHolding(key(1) -> rev1, key(2) -> rev2)
    assert(keyReqs(planRename(shape, key(1), key(2), 1024)).toSet ==
      Set(KeyValueUpdate.KeyRevision(key(1), rev1), KeyValueUpdate.KeyRevision(key(2), rev2)))
    assert(keyReqs(planRename(shape, key(1), key(3), 1024)).toSet ==
      Set(KeyValueUpdate.KeyRevision(key(1), rev1), KeyValueUpdate.DoesNotExist(key(3))))

  test("delete plans"):
    val tier = new Tier(Replication(3, 2), 1024)
    tier.insert(key(1), value(10))
    val shape = tier.shapeOf(tier.nodes(0))
    assert(planDelete(shape, key(9)) == NothingToDelete)
    assert(planDelete(shape, key(1)) == RemoveKey(key(1)))

  /** Keys 1..n, each at its own revision */
  private def revisions(n: Int): Map[Key, ObjectRevision] =
    (1 to n).map(i => key(i) -> new ObjectRevision(UUID.randomUUID())).toMap

  /** A node holding each of `held` with a value of `size` bytes */
  private def shapeAt(held: Map[Key, ObjectRevision], size: Int): NodeShape =
    shapeHolding(held.toSeq*).copy(contents =
      held.map((k, rev) => k -> KeyValueObjectState.ValueState(value(size), rev, HLCTimestamp.now)))

  /** Checks that every key of `content` the node held and the plan does not write carries its revision as read, and
    * that no other key carries. Returns how many keys carry.
    */
  private def checkCarried(content: Map[Key, NewEntry], held: Map[Key, ObjectRevision], written: Set[Key]): Int =
    content.foreach: (k, e) =>
      if written.contains(k) || !held.contains(k) then
        assert(e.carried.isEmpty, s"$k is written and must not carry")
      else
        assert(e.carried.map(_.revision) == held.get(k), s"$k must carry its revision as read")
    content.keySet.count(k => held.contains(k) && !written.contains(k))

  test("a split carries moved keys and not keys the batch writes"):
    val held = revisions(10)
    // A rewrite of the last held key and a new key after it: both land on the new side
    val written = Set(key(10), key(11))
    val ops = List(put(key(10), value(95)), put(key(11), value(90)))
    planBatch(shapeAt(held, 90), ops, 1024) match
      case Change(Split(_, _, newContent, _, _)) =>
        assert(written.subsetOf(newContent.keySet))
        assert(checkCarried(newContent, held, written) > 0)
      case other => fail(s"Expected a split, got $other")

  test("a multi-split carries every moved key"):
    val held = revisions(30)
    val written = Set(key(20), key(31), key(32))
    val ops = List(put(key(20), value(60)), put(key(31), value(60)), put(key(32), value(60)))
    planBatch(shapeAt(held, 60), ops, 400) match
      case Change(SplitMany(_, newNodes, _, _)) =>
        assert(newNodes.size > 1)
        assert(written.subsetOf(newNodes.flatMap(_.content.keys).toSet))
        assert(newNodes.map(n => checkCarried(n.content, held, written)).sum > 0)
      case other => fail(s"Expected a multi-split, got $other")

  test("an insert replacing a held key that splits the node does not carry it"):
    val held = revisions(10)
    planInsert(shapeAt(held, 90), key(10), value(200), 1024, PutRequirement.Checked) match
      case Split(_, _, newContent, _, _) =>
        assert(newContent.contains(key(10)))
        assert(checkCarried(newContent, held, Set(key(10))) > 0)
      case other => fail(s"Expected a split, got $other")

  test("a renamed key never carries"):
    val held = revisions(10)
    // A much longer new key, sorting after every held key, that no longer fits beside them
    val newKey = Key(Array.fill[Byte](100)(11))
    planRename(shapeAt(held, 90), key(1), newKey, 1024) match
      case Split(_, _, newContent, _, _) =>
        assert(newContent.contains(newKey))
        assert(checkCarried(newContent, held - key(1), Set(newKey)) > 0)
      case other => fail(s"Expected a split, got $other")

  test("a batch join's inserts carry the absorbed entries' revisions"):
    val held = revisions(1)
    val absorbed = (5 to 7).map(i => key(i) -> new ObjectRevision(UUID.randomUUID())).toMap
    val rightPtr = KeyValueListPointer(key(5), new KeyValueObjectPointer(ObjectId(new UUID(1, 2)),
      PoolId(new UUID(2, 0)), new Array[Byte](40)))
    val source = JoinSource(rightPtr, None, None,
      absorbed.map((k, rev) => k -> KeyValueObjectState.ValueState(value(10), rev, HLCTimestamp.now)))
    planBatchJoin(shapeAt(held, 10), List(key(1)), source) match
      case Some(ops) =>
        val inserts = ops.collect { case i: Insert => i }
        assert(inserts.map(i => i.key -> i.revision).toMap == absorbed.map((k, rev) => k -> Some(rev)))
      case None => fail("Expected a join")

  private def put(k: Key, v: Value, mustNotExist: Boolean = false): BatchOp =
    BatchOp.Put(k, v, if mustNotExist then PutRequirement.MustNotExist else PutRequirement.Checked)

  /** A random batch: new keys, overwrites and deletes of held keys, and deletes of absent keys */
  private def randomBatch(rnd: Random, model: Map[List[Byte], List[Byte]], size: Int, limit: Int): List[BatchOp] =
    val held = model.keys.toVector
    // Values small enough for the limit that a large batch is rarely rejected for one entry
    def randomValue(rnd: Random): Value = value(if rnd.nextBoolean() then rnd.nextInt(8) else rnd.nextInt(limit / 6))
    val ops = (0 until size).map: _ =>
      rnd.nextInt(10) match
        case r if r < 3 && held.nonEmpty => BatchOp.Remove(Key(held(rnd.nextInt(held.size)).toArray))
        case r if r < 4 => BatchOp.Remove(randomKey(rnd))
        case r if r < 6 && held.nonEmpty => put(Key(held(rnd.nextInt(held.size)).toArray), randomValue(rnd))
        case _ => put(randomKey(rnd), randomValue(rnd))
    // One op per key
    ops.groupBy(_.key).values.map(_.head).toList

  private def applyToModel(model: Map[List[Byte], List[Byte]], ops: List[BatchOp]): Map[List[Byte], List[Byte]] =
    ops.foldLeft(model):
      case (m, p: BatchOp.Put) => m + (p.key.bytes.toList -> p.value.bytes.toList)
      case (m, BatchOp.Remove(k, _)) => m - k.bytes.toList
      case (m, _: BatchOp.Require) => m

  for (idaName, ida) <- idas; limit <- List(400, 1024, 4096); seed <- 1 to 3 do
    test(s"random batches keep every node within the limit and match the model ($idaName, limit $limit, seed $seed)"):
      val rnd = new Random(seed)
      val tier = new Tier(ida, limit)
      var model = Map.empty[List[Byte], List[Byte]]
      var applied = 0

      for step <- 0 until 60 do
        // Mostly small batches, sometimes one large enough to need a split into several nodes
        val size = if rnd.nextInt(5) == 0 then 50 + rnd.nextInt(150) else 1 + rnd.nextInt(12)
        val ops = randomBatch(rnd, model, size, limit)
        val before = tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList)
        try
          tier.batch(ops)
          model = applyToModel(model, ops)
          applied += 1
        catch
          case _: NodeSizeExceeded =>
            assert(tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList) == before, s"step $step")

        tier.checkInvariants(s"step $step")
        assert(tier.entries.map((k, v) => k.bytes.toList -> v.bytes.toList).toMap == model, s"step $step")

      assert(applied > 20)

  test("a batch filling an empty node many times over splits it into many nodes"):
    val tier = new Tier(Replication(3, 2), 1024)
    tier.batch((1 to 200).toList.map(i => put(key(i / 256, i % 256), value(40))))
    tier.checkInvariants("bulk")
    assert(tier.nodes.size > 5)
    assert(tier.entries.size == 200)

  test("a batch emptying several adjacent nodes leaves them for removal instead of joining batch nodes"):
    val tier = new Tier(Replication(3, 2), 1024)
    tier.batch((1 to 60).toList.map(i => put(key(i), value(60))))
    assert(tier.nodes.size >= 4)
    val doomed = tier.nodes(1).content.keys ++ tier.nodes(2).content.keys
    tier.batch(doomed.toList.map(BatchOp.Remove(_)))
    tier.checkInvariants("emptied")
    assert(tier.entries.size == 60 - doomed.size)

  test("a must-not-exist put of a held key is rejected"):
    val tier = new Tier(Replication(3, 2), 1024)
    tier.batch(List(put(key(1), value(10))))
    intercept[io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists](
      tier.batch(List(put(key(0), value(10), mustNotExist = true), put(key(1), value(10), mustNotExist = true))))
    assert(tier.entries.map(_._1) == List(key(1)))
    planBatch(tier.shapeOf(tier.nodes(0)), List(put(key(2), value(10), mustNotExist = true)), 1024) match
      case Change(InPlace(reqs, _)) => assert(reqs.map(_.getClass.getSimpleName) == List("WithinRange", "DoesNotExist"))
      case other => fail(s"Expected an in-place change, got $other")

  /** A plan with its operations reduced to comparable values, since operations compare by reference */
  private def describe(plan: Any): Any =
    def op(o: io.github.aspen_ddp.aspen.common.objects.KeyValueOperation): Any = o match
      case i: io.github.aspen_ddp.aspen.common.objects.Insert => ("Insert", i.key, i.value.toList)
      case d: Delete => ("Delete", d.key)
      case m: SetMax => ("SetMax", m.value.toList)
      case r: SetRight => ("SetRight", r.value.toList)
      case other => other.getClass.getSimpleName
    plan match
      case InPlace(reqs, ops) => ("InPlace", reqs, ops.map(op))
      case Split(reqs, min, content, tail, ops) =>
        ("Split", reqs, min, content.map((k, e) => k -> (e.value.bytes.toList, e.carried)), tail.map(_.bytes.toList), ops.map(op))
      case SplitMany(reqs, newNodes, tail, ops) =>
        ("SplitMany", reqs, newNodes.map(n => (n.minimum, n.content.map((k, e) => k -> (e.value.bytes.toList, e.carried)))),
          tail.map(_.bytes.toList), ops.map(op))
      case other => other

  for seed <- 1 to 5 do
    test(s"a batch of one op plans what the single-key plan functions do (seed $seed)"):
      val rnd = new Random(seed)
      val tier = new Tier(Replication(3, 2), 1024)
      var model = Map.empty[List[Byte], List[Byte]]
      var compared = 0

      for step <- 0 until 200 do
        val k = randomKey(rnd)
        val shape = tier.shapeOf(tier.nodes(tier.indexFor(k)))

        locally:
          val v = randomValue(rnd)
          val requirement = if rnd.nextBoolean() then PutRequirement.MustNotExist else PutRequirement.Checked
          val single = scala.util.Try(planInsert(shape, k, v, 1024, requirement))
          val batched = scala.util.Try(planBatch(shape, List(BatchOp.Put(k, v, requirement)), 1024))
          (single, batched) match
            case (scala.util.Success(p), scala.util.Success(Change(b))) => assert(describe(p) == describe(b), s"step $step")
            case (scala.util.Failure(e1), scala.util.Failure(e2)) => assert(e1.getClass == e2.getClass, s"step $step")
            case other => fail(s"step $step: $other")
          compared += 1

        if shape.contents.nonEmpty then
          val held = shape.contents.keys.toVector(rnd.nextInt(shape.contents.size))
          (planDelete(shape, held), planBatch(shape, List(BatchOp.Remove(held)), 1024)) match
            case (RemoveKey(_), Change(InPlace(reqs, ops))) =>
              assert(reqs == List(KeyValueUpdate.KeyRevision(held, shape.contents(held).revision)) && describe(InPlace(Nil, ops)) == describe(InPlace(Nil, List(Delete(held)))))
            case (RemoveKey(_), Empties(reqs, removed)) =>
              assert(shape.contents.size == 1 && shape.tail.isEmpty && removed == List(held))
            case (ConsiderJoin(_), Empties(_, removed)) => assert(removed == List(held))
            case other => fail(s"step $step: $other")
        assert(planBatch(shape, List(BatchOp.Remove(padded(130, 3))), 1024) == Unchanged || shape.contents.contains(padded(130, 3)))

        // Grow the tier
        try
          tier.insert(k, randomValue(rnd))
        catch case _: NodeSizeExceeded => ()

      assert(compared == 200)

  // ---------------------------------------------------------------------------------------------------------------
  // End splits: a node appended past at its newest key

  private val endLimit = 1024

  /** A node holding key(1) to key(count), each with a value of 90 bytes, entry i written at `stamp(i)`, last updated
    * by the newest of those writes
    */
  private def stampedShape(count: Int)(stamp: Int => Long): NodeShape =
    shapeHolding().copy(
      contents = (1 to count).map: i =>
        key(i) -> KeyValueObjectState.ValueState(value(90), new ObjectRevision(new UUID(3, i)), HLCTimestamp(stamp(i)))
      .toMap,
      lastUpdate = Some(HLCTimestamp((1 to count).map(stamp).max)))

  /** Eight entries (117 bytes a pair under Replication(3, 2)), too many for a ninth in place, with room left for a
    * maximum and right pointer
    */
  private def fullShape(stamp: Int => Long): NodeShape = stampedShape(8)(stamp)

  private def pending(v: Value): KeyValueObjectState.ValueState =
    KeyValueObjectState.ValueState(v, ObjectRevision.Null, HLCTimestamp.now)

  /** The keys a balanced split of `full` moves, as planned before end splits */
  private def balancedMove(shape: NodeShape, full: Map[Key, KeyValueObjectState.ValueState]): Set[Key] =
    planSplit(shape, full, endLimit).toSet

  private def deletes(ops: List[io.github.aspen_ddp.aspen.common.objects.KeyValueOperation]): List[Key] =
    ops.collect { case d: Delete => d.key }

  test("an append past a node whose largest key is newest splits at the end"):
    val shape = fullShape(i => 100L + i)
    planInsert(shape, key(9), value(90), endLimit, PutRequirement.Checked) match
      case Split(_, newMinimum, newContent, _, leftOps) =>
        assert(newMinimum == key(9))
        assert(newContent.keySet == Set(key(9)))
        assert(deletes(leftOps).isEmpty)
      case other => fail(s"Expected a split, got $other")

  test("a tie for newest at the largest key counts"):
    val shape = fullShape(_ => 100L)
    planInsert(shape, key(9), value(90), endLimit, PutRequirement.Checked) match
      case Split(_, newMinimum, newContent, _, leftOps) =>
        assert(newMinimum == key(9))
        assert(newContent.keySet == Set(key(9)))
        assert(deletes(leftOps).isEmpty)
      case other => fail(s"Expected a split, got $other")

  test("an append past a node whose largest key is not newest splits balanced"):
    // key(8), the largest, is the oldest
    val shape = fullShape(i => if i == 8 then 50L else 100L + i)
    val expected = balancedMove(shape, shape.contents + (key(9) -> pending(value(90))))
    assert(expected.size > 1)
    planInsert(shape, key(9), value(90), endLimit, PutRequirement.Checked) match
      case Split(_, _, newContent, _, _) => assert(newContent.keySet == expected)
      case other => fail(s"Expected a split, got $other")

  test("a node whose last update is newer than its largest key splits balanced"):
    // As an end split leaves its left node: its maximum and right pointer written after its keys
    val shape = fullShape(i => 100L + i).copy(lastUpdate = Some(HLCTimestamp(500L)))
    val expected = balancedMove(shape, shape.contents + (key(9) -> pending(value(90))))
    assert(expected.size > 1)
    planInsert(shape, key(9), value(90), endLimit, PutRequirement.Checked) match
      case Split(_, _, newContent, _, _) => assert(newContent.keySet == expected)
      case other => fail(s"Expected a split, got $other")

  test("a key inside the node's range splits balanced"):
    val shape = fullShape(i => 100L + i)
    val inside = key(5, 1)
    val expected = balancedMove(shape, shape.contents + (inside -> pending(value(90))))
    planInsert(shape, inside, value(90), endLimit, PutRequirement.Checked) match
      case Split(_, _, newContent, _, _) => assert(newContent.keySet == expected)
      case other => fail(s"Expected a split, got $other")

  test("a batch of keys all above the node moves them all"):
    val shape = fullShape(i => 100L + i)
    val written = List(key(9), key(10), key(11))
    planBatch(shape, written.map(put(_, value(90))), endLimit) match
      case Change(Split(_, newMinimum, newContent, _, leftOps)) =>
        assert(newMinimum == key(9))
        assert(newContent.keySet == written.toSet)
        assert(newContent.values.forall(_.carried.isEmpty))
        assert(leftOps.isEmpty)
      case other => fail(s"Expected a split, got $other")

  test("a batch mixing keys above and inside the node splits balanced"):
    val shape = fullShape(i => 100L + i)
    val written = List(key(5, 1), key(9), key(10))
    val expected = balancedMove(shape, shape.contents ++ written.map(_ -> pending(value(90))))
    planBatch(shape, written.map(put(_, value(90))), endLimit) match
      case Change(Split(_, _, newContent, _, _)) =>
        assert(newContent.keySet == expected)
        assert(newContent.keySet != Set(key(9), key(10)))
      case other => fail(s"Expected a split, got $other")

  test("an end split that does not fit with the node whole moves its largest keys too"):
    // At 1000 bytes the eight entries fit, a ninth does not, and neither does the maximum and right pointer the left
    // node gains: key(8) moves with the new key
    val shape = fullShape(i => 100L + i)
    planInsert(shape, key(9), value(90), 1000, PutRequirement.Checked) match
      case Split(_, newMinimum, newContent, _, leftOps) =>
        assert(newMinimum == key(8))
        assert(newContent.keySet == Set(key(8), key(9)))
        assert(newContent(key(8)).carried.map(_.revision) == Some(shape.contents(key(8)).revision))
        assert(newContent(key(9)).carried.isEmpty)
        assert(deletes(leftOps) == List(key(8)))
      case other => fail(s"Expected a split, got $other")
    // A node read over the limit (as concurrent inserts leave it) moves as many as it needs, fewer than half
    val over = stampedShape(14)(i => 100L + i)
    planInsert(over, key(15), value(90), endLimit, PutRequirement.Checked) match
      case Split(_, newMinimum, newContent, _, leftOps) =>
        val moved = newContent.keySet - key(15)
        assert(moved.nonEmpty && moved.size < 7)
        assert(moved == (15 - moved.size until 15).map(key(_)).toSet)
        assert(newMinimum == key(15 - moved.size))
        assert(deletes(leftOps).toSet == moved)
      case other => fail(s"Expected a split, got $other")

  test("an end split that does not fit falls back"):
    // Half the node or more would have to move: today's plan
    val shape = stampedShape(25)(i => 100L + i)
    val full = shape.contents + (key(26) -> pending(value(90)))
    val runs = planMultiSplit(shape, full, endLimit).tail
    planInsert(shape, key(26), value(90), endLimit, PutRequirement.Checked) match
      case SplitMany(_, newNodes, _, _) => assert(newNodes.map(_.content.keySet) == runs.map(_.toSet))
      case other => fail(s"Expected a multi-split, got $other")

  test("split counters count each kind"):
    val end = fullShape(i => 100L + i)
    val balanced = fullShape(i => if i == 8 then 50L else 100L + i)
    val many = stampedShape(25)(i => 100L + i)

    // Other suites may plan splits at the same time: an interval holding only this plan's count is looked for
    def countedOnce(expected: SplitCounts)(plan: => ChangePlan): Unit =
      val deltas = (1 to 50).iterator.map: _ =>
        val before = SplitCounters.snapshot()
        plan
        SplitCounters.snapshot() - before
      .toList
      assert(deltas.forall(d => d.end >= expected.end && d.balanced >= expected.balanced && d.many >= expected.many))
      assert(deltas.contains(expected), s"no interval counted exactly $expected: $deltas")

    countedOnce(SplitCounts(1, 0, 0))(planInsert(end, key(9), value(90), endLimit, PutRequirement.Checked))
    countedOnce(SplitCounts(0, 1, 0))(planInsert(balanced, key(9), value(90), endLimit, PutRequirement.Checked))
    countedOnce(SplitCounts(0, 0, 1))(planInsert(many, key(26), value(90), endLimit, PutRequirement.Checked))
    countedOnce(SplitCounts(0, 0, 0))(planInsert(end, key(0), value(1), 4 * endLimit, PutRequirement.Checked))

  test("the random runs decline joins"):
    // Runs after the random tests above, which count what they exercise
    assert(declinedJoins > 0, "no join was declined")
    assert(multiSplits > 0, "no batch split a node into more than two")
    assert(batchJoins > 0, "no batch joined an emptied node")

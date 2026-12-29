package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, ObjectAllocator, ObjectReader, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, ExclusiveRevisionLock}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, FullContentLock, KeyObjectRevision, KeyRequirement, KeyRevision, WithinRange}
import io.github.aspen_ddp.aspen.server.store.KVObjectState
import io.github.aspen_ddp.aspen.common.util.Varint
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** `lastUpdate` is the object's timestamp as read (`KeyValueObjectState.timestamp`), which every update of the object
  * advances. None for a node not built from a read; such a node never splits at its end (`KeyValueListNode.endSplit`)
  * `reportedSize` is the whole object's size as the stores reported it, which a partial node's `contents` do not show
  */
class KeyValueListNode(val reader: ObjectReader,
                       val ida: IDA,
                       val pointer: KeyValueObjectPointer,
                       val ordering: KeyOrdering,
                       val minimum: Key,
                       val revision: ObjectRevision,
                       val refcount: ObjectRefcount,
                       val contents: Map[Key, ValueState],
                       val tail: Option[KeyValueListPointer],
                       val storedMaximum: Option[Key] = None,
                       val lastUpdate: Option[HLCTimestamp] = None,
                       val reportedSize: Option[KeyValueObjectState.ReportedSize] = None) extends ListNode with Logging {

  given ExecutionContext = reader.client.clientContext

  /** The node's range ends at its right neighbor's minimum. `storedMaximum` is the maximum stored in the object,
    * which the store checks inserts against and which counts toward the node's size. The two can differ: a split's
    * new right node stores none. Nodes built from a read of the object carry it; a batch join sizes the joined node
    * with it (see `applyBatch`).
    */
  def maximum: Option[Key] = tail.map(rp => rp.minimum)

  def link: Option[NodeLink] = tail.map(rp => NodeLink(rp.minimum, rp.pointer))

  def entries: List[(Key, Value)] =
    contents.iterator.map((k, vs) => (k, vs.value)).toList.sortWith((a, b) => ordering.compare(a._1, b._1) < 0)

  def get(key: Key): Option[Value] = contents.get(key).map(_.value)

  def size: Int = contents.size

  def refresh(): Future[KeyValueListNode] = reader.read(pointer, s"Refresh KVListNode node ${pointer.id}. Minimum: $minimum").map { kvos =>
    new KeyValueListNode(reader, kvos.ida, pointer, ordering, minimum,
      kvos.revision, kvos.refcount, kvos.contents, kvos.right.map(v => KeyValueListPointer(v.bytes)), kvos.maximum,
      Some(kvos.timestamp))
  }

  def keyInRange(key: Key): Boolean = {
    ordering.compare(key, minimum) >= 0 && maximum.forall( ordering.compare(key, _) < 0 )
  }

  def shape: KeyValueListNode.NodeShape =
    KeyValueListNode.NodeShape(pointer, ida, ordering, minimum, maximum, tail, contents, lastUpdate)

  def fullContentLock: FullContentLock = FullContentLock(contents.iterator.map(t => KeyRevision(t._1, t._2.revision)).toList)

  def fetchContainingNode(target: Key,
                          blacklist: Set[ObjectId] = Set()): Future[KeyValueListNode] = {
    // exit immediately if the requested key is below the minimum range
    if (ordering.compare(target, minimum) < 0)
      return Future.failed(new BelowMinimumError(minimum, target))

    val p = Promise[KeyValueListNode]()

    def scan(right: KeyValueListPointer): Unit = reader.read(right.pointer, s"Scanning right KVListNode node ${right.pointer.id}. Minimum: ${right.minimum}. target: $target") onComplete {
      case Failure(err) => p.failure(err)

      case Success(kvos) =>
        val node = new KeyValueListNode(reader, kvos.ida, right.pointer, ordering, right.minimum,
          kvos.revision, kvos.refcount, kvos.contents, kvos.right.map(v => KeyValueListPointer(v.bytes)), kvos.maximum,
          Some(kvos.timestamp))

        node.tail match {
          case None =>
            p.success(node)
          case Some(next) =>
            if (node.keyInRange(target) || blacklist.contains(next.pointer.id))
              p.success(node)
            else
              scan(next)
        }
    }

    tail match {
      case None => p.success(this)
      case Some(ptr) =>
        if (keyInRange(target) || blacklist.contains(ptr.pointer.id))
          p.success(this)
        else
          scan(ptr)
    }

    p.future
  }

  def fetch(key: Key): Future[Option[ValueState]] = fetchContainingNode(key).map { node =>
    node.contents.get(key)
  }

  def insert(key: Key,
             value: Value,
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit,
             requirement: PutRequirement = PutRequirement.Checked
            )(using tx: Transaction): Future[Unit] = fetchContainingNode(key).flatMap { node =>
    logger.trace(s"KeyValueListNode got containing node for key $key. Min: ${node.minimum}")
    KeyValueListNode.insert(node, ordering, key, value, maxNodeSize, allocator, prepareForSplit, requirement)
  }

  def rename(oldKey: Key,
             newKey: Key,
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit,
            )(using tx: Transaction): Future[Unit] = fetchContainingNode(oldKey).flatMap { node =>
    KeyValueListNode.rename(node, ordering, oldKey, newKey, maxNodeSize, allocator, prepareForSplit)
  }

  /** Deletes `key`. The result is true if the node is left empty, as when its join with the right node was
    * declined. See `KeyValueListNode.delete`.
    */
  def delete(key: Key,
             prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit
            )(using tx: Transaction): Future[Boolean] = fetchContainingNode(key).flatMap { node =>
    KeyValueListNode.delete(node, key, reader, prepareForJoin)
  }

  def delete(key: Key,
             requiredRevision: Option[ObjectRevision],
             requirements: List[KeyValueUpdate.KeyRequirement],
             prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit]
            )(using tx: Transaction): Future[Boolean] = fetchContainingNode(key).flatMap { node =>
    KeyValueListNode.delete(node, key, requiredRevision, requirements, reader, prepareForJoin)
  }

  /** As `delete`, but None, with nothing added to the transaction, when the containing node does not hold `key` */
  def deleteIfPresent(key: Key,
                      requiredRevision: Option[ObjectRevision],
                      requirements: List[KeyValueUpdate.KeyRequirement],
                      prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit]
                     )(using tx: Transaction): Future[Option[Boolean]] = fetchContainingNode(key).flatMap { node =>
    if node.contents.contains(key) then
      KeyValueListNode.delete(node, key, requiredRevision, requirements, reader, prepareForJoin).map(Some(_))
    else
      Future.successful(None)
  }

  /** Applies a batch of inserts and deletes to this list, scanning right from the node holding the smallest key. Each
    * node is updated once, so keys sharing a node can change together; a node can split into several and a node the
    * batch empties may absorb its right neighbor (see `ListBatch`). A failure once an earlier node is staged aborts
    * the transaction. Returns the nodes left empty, which the caller removes from the list, see
    * `TailRemovalFinalizationAction`.
    */
  def prepareUpdates(inserts: List[TKVLInsert],
                     deletes: List[Key],
                     maxNodeSize: Int,
                     allocator: ObjectAllocator,
                     prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit,
                     prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit
                    )(using tx: Transaction): Future[List[KeyValueListNode]] =
    val ops = BatchOp.sorted(BatchOp.from(inserts, deletes), ordering)
    if ops.isEmpty then
      Future.successful(Nil)
    else
      fetchContainingNode(ops.head.key).flatMap: node =>
        ListBatch.update(reader, node, ops, maxNodeSize, allocator,
          (k, p) => prepareForSplit(k, KeyValueListNode.kvPointer(p)),
          (k, p) => prepareForJoin(k, KeyValueListNode.kvPointer(p)))
      .map(_.map(TieredKeyValueList.kvNode))

  def splitAt(ordering: KeyOrdering,
              splitAtKey: Key,
              inclusive: Boolean,
              optionalDownPointer: Option[KeyValueObjectPointer],
              allocator: ObjectAllocator,
             )(using tx: Transaction): Future[KeyValueListPointer] = fetchContainingNode(splitAtKey).flatMap { node =>
    KeyValueListNode.splitAt(node, ordering, splitAtKey, inclusive, optionalDownPointer, allocator)
  }

  /** Reads the node `nodeTail` points at. Every rightward walk advances through here.
   *
   *  `ctx` is the diagnostic handed to the reader. Callers name themselves and the node they
   *  are advancing *from*.
   */
  private def readNext(nodeTail: KeyValueListPointer, ctx: String): Future[KeyValueListNode] =
    reader.read(nodeTail.pointer, ctx).map { kvos =>
      new KeyValueListNode(reader, kvos.ida, kvos.pointer, ordering, nodeTail.minimum,
        kvos.revision, kvos.refcount, kvos.contents,
        kvos.right.map(v => KeyValueListPointer(v.bytes)), kvos.maximum, Some(kvos.timestamp))
    }

  def foldLeft[B](initialZ: B)(fn: (B, Map[Key, ValueState]) => B): Future[B] = {
    val p = Promise[B]()

    def recurse(z: B, node: KeyValueListNode): Unit = {
      val newz = fn(z, node.contents)

      node.tail match {
        case None => p.success(newz)

        case Some(nodeTail) =>
          readNext(nodeTail, s"foldLeft() KVListNode node ${node.pointer.id}. Minimum: ${node.minimum}.") onComplete {

            case Failure(err) => p.failure(err)

            case Success(nextNode) => recurse(newz, nextNode)
          }
      }
    }

    recurse(initialZ, this)

    p.future
  }

  /** Visit every entry in this node and in every node to its right.
   *
   *  Exactly `foreachFrom(Key.AbsoluteMinimum, fn)`: all three KeyOrderings compare every key
   *  as greater than or equal to the empty key, so foreachFrom's filter is a total no-op at
   *  that bound.
   *
   *  A failing `fn` is logged and the walk continues to the next key. A failing read fails the
   *  returned future.
   */
  def foreach(fn: (KeyValueListNode, Key, ValueState) => Future[Unit]): Future[Unit] =
    walkFrom(Key.AbsoluteMinimum, fn, "foreach")

  /** Visit every entry at or above `minKey`, from this node rightward.
   *
   *  The open-ended counterpart to foreachInRange: keys are arbitrary-length byte arrays, so
   *  there is no maximum key that could serve as an upper bound.
   *
   *  Every node's contents are filtered, not just the head node's. When reached through
   *  TieredKeyValueList.foreachFrom the filter is a no-op past the first node, but filtering
   *  unconditionally keeps this correct when called directly on a node to the left of minKey.
   *
   *  As with foreach and foreachInRange, a failing `fn` is logged and the walk continues.
   */
  def foreachFrom(minKey: Key,
                  fn: (KeyValueListNode, Key, ValueState) => Future[Unit]): Future[Unit] =
    walkFrom(minKey, fn, "foreachFrom")

  /** Shared body of foreach and foreachFrom.
   *
   *  `label` is the name of the method the caller actually invoked; it appears in both the
   *  read diagnostics and the `fn`-failure log so those stay accurate across the two entry
   *  points.
   */
  private def walkFrom(minKey: Key,
                       fn: (KeyValueListNode, Key, ValueState) => Future[Unit],
                       label: String): Future[Unit] =
    val p = Promise[Unit]()

    def inRange(node: KeyValueListNode): List[(Key, ValueState)] =
      node.contents.filter(tpl => ordering.compare(tpl._1, minKey) >= 0)
        .toList.sortWith((a, b) => ordering.compare(a._1, b._1) < 0)

    // The only place a node is paired with a list of contents. Routing every node through a
    // function of one argument leaves the walk nowhere to pair a node with some other node's
    // contents, which is the defect this branch fixed twice.
    def advance(node: KeyValueListNode): Unit = recurse(node, inRange(node))

    def recurse(node: KeyValueListNode, contents: List[(Key, ValueState)]): Unit = {
      contents.headOption match
        case Some((key, value)) =>
          fn(node, key, value) onComplete:
            case Failure(err) =>
              logger.error(f"Failure in KeyValueListNode.$label: $err", err)
              recurse(node, contents.tail)
            case Success(_) =>
              recurse(node, contents.tail)

        case None =>
          node.tail match
            case None =>
              p.success(())

            case Some(nodeTail) =>
              readNext(nodeTail, s"$label() KVListNode node ${node.pointer.id}. Minimum: ${node.minimum}.") onComplete {

                case Failure(err) =>
                  p.failure(err)

                case Success(nextNode) =>
                  advance(nextNode)
              }
    }

    advance(this)

    p.future

  /** Visit every entry in `[minKey, maxKey)`, from this node rightward.
   *
   *  Kept separate from walkFrom rather than folded into it behind an optional upper bound:
   *  the bounded and unbounded walks are easier to tell apart as distinct methods.
   *
   *  As with foreach and foreachFrom, a failing `fn` is logged and the walk continues.
   */
  def foreachInRange(minKey: Key,
                     maxKey: Key,
                     fn: (KeyValueListNode, Key, ValueState) => Future[Unit]): Future[Unit] =
    val p = Promise[Unit]()

    def inRange(node: KeyValueListNode): List[(Key, ValueState)] =
      node.contents
        .filter(tpl => ordering.compare(tpl._1, minKey) >= 0 && ordering.compare(tpl._1, maxKey) < 0)
        .toList.sortWith((a, b) => ordering.compare(a._1, b._1) < 0)

    // As in walkFrom: the only place a node is paired with a list of contents.
    def advance(node: KeyValueListNode): Unit = recurse(node, inRange(node))

    def recurse(node: KeyValueListNode, contents: List[(Key, ValueState)]): Unit = {
      contents.headOption match
        case Some((key, value)) =>
          fn(node, key, value) onComplete:
            case Failure(err) =>
              logger.error(f"Failure in KeyValueListNode.foreachInRange: $err", err)
              recurse(node, contents.tail)
            case Success(_) =>
              recurse(node, contents.tail)

        case None =>
          node.tail match
            case None =>
              p.success(())

            case Some(nodeTail) =>
              // nodeTail.minimum is the minimum key of the node we are about to read. The
              // range is [minKey, maxKey), so a next node whose minimum is at or above maxKey
              // holds nothing in range and neither does anything to its right.
              if ordering.compare(maxKey, nodeTail.minimum) <= 0 then
                p.success(())
              else
                readNext(nodeTail, s"foreachInRange() KVListNode node ${node.pointer.id}. Minimum: ${node.minimum}.") onComplete {

                  case Failure(err) =>
                    p.failure(err)

                  case Success(nextNode) =>
                    advance(nextNode)
                }
    }

    advance(this)

    p.future
}

object KeyValueListNode extends Logging {

  private[tkvl] def kvPointer(pointer: ObjectPointer): KeyValueObjectPointer = pointer match
    case p: KeyValueObjectPointer => p
    case p => throw new IllegalArgumentException(
      s"A KeyValue-object TKVL requires a KeyValueObjectPointer, got ${p.getClass.getName}")
  def apply(reader: ObjectReader,
            pointer: KeyValueListPointer,
            ordering: KeyOrdering,
            kvos: KeyValueObjectState): KeyValueListNode = {
    new KeyValueListNode(reader, kvos.ida, pointer.pointer, ordering, pointer.minimum, kvos.revision,
      kvos.refcount, kvos.contents, kvos.right.map(v => KeyValueListPointer(v.bytes)), kvos.maximum,
      Some(kvos.timestamp), kvos.reportedSize)
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Planning. Everything in this section is a pure function of the node's shape: it decides what an insert, rename,
  // delete or relink must do (fit in place, split, join, or fail) and returns that as a plan, touching no Transaction,
  // allocator or reader.
  //
  // This separation exists FOR TESTING. The size arithmetic and split/join decisions are subtle (a split changes the
  // overhead of both nodes, a join changes the minimum, and every node must stay within the store's slice limit), and
  // they are easy to get wrong in ways only many edge cases reveal. Written inline with the transaction calls, they
  // could only be exercised through a full Aspen system, which is slow and cannot explore enough cases. As plain
  // functions they are tested directly, over thousands of randomized operations, in KeyValueNodePlanSuite. Keep
  // decision logic here and keep the executors below limited to applying a plan.

  /** What the planning functions need to know about a node */
  final case class NodeShape(pointer: KeyValueObjectPointer,
                             ida: IDA,
                             ordering: KeyOrdering,
                             minimum: Key,
                             maximum: Option[Key],
                             tail: Option[KeyValueListPointer],
                             contents: Map[Key, ValueState],
                             lastUpdate: Option[HLCTimestamp] = None)

  /** The outcome of planning an insert or rename */
  sealed abstract class ChangePlan

  /** The change fits in the node. `ops` are applied to it as is */
  final case class InPlace(requirements: List[KeyRequirement], ops: List[KeyValueOperation]) extends ChangePlan

  /** The node must split. The keys of `newContent` move to a new node allocated with `newMinimum` as its minimum
    * and `newTail` as its right pointer. Once allocated, the node is updated with `SetMax(newMinimum)`,
    * `SetRight(pointer to the new node)` and `leftOps`.
    */
  final case class Split(requirements: List[KeyRequirement],
                         newMinimum: Key,
                         newContent: Map[Key, NewEntry],
                         newTail: Option[Value],
                         leftOps: List[KeyValueOperation]) extends ChangePlan

  /** The outcome of planning a delete once the last key of a node is known to need the right neighbor */
  sealed abstract class DeletePlan

  /** The key is not in the node */
  case object NothingToDelete extends DeletePlan

  /** Delete the key from the node. If it was the node's last key the node is left empty */
  final case class RemoveKey(key: Key) extends DeletePlan

  /** The node's last key is deleted and the node needs its right neighbor to decide whether to join with it */
  final case class ConsiderJoin(right: KeyValueListPointer) extends DeletePlan

  /** The right neighbor, as read, that a node may absorb */
  final case class JoinSource(pointer: KeyValueListPointer,
                              maximum: Option[Key],
                              right: Option[KeyValueListPointer],
                              contents: Map[Key, ValueState])

  /** Bytes of a node's stored slice that are not content entries, counted exactly as the store measures a slice
    * (`KVObjectState.encodedSizeIDA`): the mask byte, the minimum and maximum keys, the IDA-encoded right pointer
    * and the content-count varint, sized for `contentCount + 1` entries. The minimum is always counted, even for a
    * node that does not store one. Content pairs are sized with `KVObjectState.idaEncodedPairSize`, which also
    * matches the store, so a node whose pairs fit in `maxNodeSize - nodeOverhead(...)` has slices of at most
    * `maxNodeSize` bytes. This is what lets `NodeAllocator` compare `maxNodeSize` directly against a slice limit.
    */
  def nodeOverhead(ida: IDA,
                   minimum: Key,
                   maximum: Option[Key],
                   tail: Option[KeyValueListPointer],
                   contentCount: Int): Int =
    exactOverhead(ida, minimum, maximum, tail, contentCount + 1)

  /** As `nodeOverhead` for a node holding exactly `contentCount` entries */
  private def exactOverhead(ida: IDA,
                            minimum: Key,
                            maximum: Option[Key],
                            tail: Option[KeyValueListPointer],
                            contentCount: Int): Int =
    val withoutContent = KVObjectState.encodedSizeIDA(ida, Some(minimum), maximum, None,
      tail.map(p => Value(p.toArray)), Map())
    withoutContent - Varint.getUnsignedIntEncodingLength(0) + Varint.getUnsignedIntEncodingLength(contentCount)

  private def pairsSize(ida: IDA, contents: Map[Key, ValueState]): Int =
    contents.foldLeft(0)((sz, t) => sz + KVObjectState.idaEncodedPairSize(ida, t._1, t._2.value))

  /** An entry of a node a split allocates. `carried` is the entry as the node was read when the split moves it
    * unchanged: the new node keeps its revision (a carried `Insert`, proven by the split's `FullContentLock` on the
    * node, built from the same read). None for an entry the change writes (a put, the key inserted or renamed), even
    * one the node held: its value changes, so its revision must.
    */
  final case class NewEntry(value: Value, carried: Option[ValueState])

  /** The entry of `fullContent(k)` in a new node: carried if the node as read held it and the change does not write it */
  private def newEntry(shape: NodeShape, fullContent: Map[Key, ValueState], written: Set[Key])(k: Key): NewEntry =
    NewEntry(fullContent(k).value, if written.contains(k) then None else shape.contents.get(k))

  /** Placeholder for an entry that is not stored yet. Only its value's size matters to the planning functions */
  private def pendingEntry(value: Value): ValueState = ValueState(value, ObjectRevision.Null, HLCTimestamp.now)

  /** The keys that move to the new right node when a node splits with `fullContent` (the node's content plus the
    * pending change). Starts from `SplitPlan.keysToMove`, which balances the pairs alone. Splitting also changes
    * the overhead of both nodes: the left node's stored maximum and right pointer become the new minimum and a
    * pointer carrying it, and the right node's minimum becomes the new minimum. When a long new minimum leaves
    * either node above `maxNodeSize`, the split point nearest the balanced one that fits both nodes is used.
    * Throws NodeSizeExceeded if no split point fits. The planners use it only when the change does not append past
    * the node or no end split fits (`endSplit`).
    */
  def planSplit(shape: NodeShape,
                fullContent: Map[Key, ValueState],
                maxNodeSize: Int): List[Key] = {
    val keys = fullContent.keysIterator.toArray

    scala.util.Sorting.quickSort(keys)(using shape.ordering)

    val sizes = keys.iterator.map { k =>
      (k, KVObjectState.idaEncodedPairSize(shape.ida, k, fullContent(k).value))
    }.toList
    // prefix(i): the pairs of keys(0 until i), so that each split point is sized in constant time
    val prefix = sizes.iterator.map(_._2).scanLeft(0)(_ + _).toArray
    val total = prefix(keys.length)

    // Both nodes must fit with the split at `index`: the left node keeps keys(0 until index)
    def fits(index: Int): Boolean = {
      val newMinimum = keys(index)
      val leftPairs = prefix(index)
      val rightPairs = total - prefix(index)
      // The new node's pointer is not known yet. This node's is the same size for a node of the same pool
      val rightPtr = KeyValueListPointer(newMinimum, shape.pointer)
      val leftOverhead = nodeOverhead(shape.ida, shape.minimum, Some(newMinimum), Some(rightPtr), index)
      val rightOverhead = nodeOverhead(shape.ida, newMinimum, None, shape.tail, keys.length - index)
      leftPairs + leftOverhead <= maxNodeSize && rightPairs + rightOverhead <= maxNodeSize
    }

    val preferred = keys.length - SplitPlan.keysToMove(sizes).length

    if (keys.length > 1 && preferred >= 1 && fits(preferred))
      keys.iterator.drop(preferred).toList
    else {
      // Pairs filling more than two nodes cannot be split in two: SplitMany's case, so the batch's common one
      val candidates =
        if total > 2 * maxNodeSize then IndexedSeq.empty
        else (1 until keys.length).filter(fits)

      if (candidates.isEmpty)
        throw new NodeSizeExceeded

      keys.iterator.drop(candidates.minBy(i => math.abs(i - preferred))).toList
    }
  }

  /** The key requirements of a put of `key` to the node `shape` was read from. `Checked` derives the per-write check
    * from the node as read: `KeyRevision` of a held key, `DoesNotExist` of an absent one. A competing write of the
    * key fails that check as an ordinary abort, which the caller retries; only `MustNotExist` throws
    * KeyAlreadyExists, and only when the node read holds the key.
    */
  def putRequirements(shape: NodeShape, key: Key, requirement: PutRequirement): List[KeyRequirement] =
    requirement match
      case PutRequirement.Checked =>
        shape.contents.get(key) match
          case Some(vs) => KeyRevision(key, vs.revision) :: Nil
          case None => DoesNotExist(key) :: Nil
      case PutRequirement.MustNotExist =>
        if shape.contents.contains(key) then
          throw new KeyAlreadyExists(key)
        DoesNotExist(key) :: Nil
      case PutRequirement.AtRevision(revision) => KeyRevision(key, revision) :: Nil

  /** The key requirements of a delete of `key` from the node `shape` was read from: the key's `KeyRevision` as read.
    * Nothing for a key the node does not hold, which is not deleted.
    */
  def deleteRequirements(shape: NodeShape, key: Key): List[KeyRequirement] =
    shape.contents.get(key).map(vs => KeyRevision(key, vs.revision)).toList

  /** The key requirements of `require` on the node `shape` was read from: the key's `KeyRevision` at the given
    * revision, or that it does not exist. An absent key is also kept within the node's range: a split could otherwise
    * move the range to a new node, which might then take the key while this node still lacks it. Throws
    * `KeyNotAtRevision` / `KeyNotAbsent` if the node as read already contradicts the requirement.
    */
  def requireRequirements(shape: NodeShape, require: BatchOp.Require): List[KeyRequirement] =
    require.revision match
      case Some(rev) =>
        if !shape.contents.get(require.key).exists(_.revision == rev) then
          throw KeyNotAtRevision(require.key, rev)
        KeyRevision(require.key, rev) :: Nil
      case None =>
        if shape.contents.contains(require.key) then
          throw KeyNotAbsent(require.key)
        WithinRange(require.key, shape.ordering) :: DoesNotExist(require.key) :: Nil

  /** Plans an insert of `key`/`value`. Throws NodeSizeExceeded if the pair cannot fit in any node and
    * KeyAlreadyExists if `requirement` demands the key be new and it is not
    */
  def planInsert(shape: NodeShape,
                 key: Key,
                 value: Value,
                 maxNodeSize: Int,
                 requirement: PutRequirement): ChangePlan = {
    val currentSize = pairsSize(shape.ida, shape.contents)
    val newPairSize = KVObjectState.idaEncodedPairSize(shape.ida, key, value)
    val maxSize = maxNodeSize - nodeOverhead(shape.ida, shape.minimum, shape.maximum, shape.tail, shape.contents.size)

    if (newPairSize > maxSize)
      throw new NodeSizeExceeded

    val reqs = putRequirements(shape, key, requirement)

    // An overwrite replaces the existing pair rather than adding to it
    val replacedSize = shape.contents.get(key).map(vs => KVObjectState.idaEncodedPairSize(shape.ida, key, vs.value)).getOrElse(0)

    if (newPairSize + currentSize - replacedSize < maxSize)
      InPlace(WithinRange(key, shape.ordering) :: reqs, List(Insert(key, value.bytes)))
    else {
      val fullContent = shape.contents + (key -> pendingEntry(value))
      splitPlan(shape, reqs, fullContent, Set(key), maxNodeSize)(moved =>
        if (moved.contains(key)) Nil else List(Insert(key, value.bytes)))
    }
  }

  /** Plans a rename of `oldKey`, which must be in the node, to `newKey` */
  def planRename(shape: NodeShape,
                 oldKey: Key,
                 newKey: Key,
                 maxNodeSize: Int): ChangePlan = {
    assert(shape.contents.contains(oldKey))

    val currentSize = pairsSize(shape.ida, shape.contents)
    val value = shape.contents(oldKey).value
    val oldPairSize = KVObjectState.idaEncodedPairSize(shape.ida, oldKey, value)
    val newPairSize = KVObjectState.idaEncodedPairSize(shape.ida, newKey, value)
    val maxSize = maxNodeSize - nodeOverhead(shape.ida, shape.minimum, shape.maximum, shape.tail, shape.contents.size)

    if (newPairSize > maxSize)
      throw new NodeSizeExceeded

    // The old key as read, and the new key as read: its revision if held, otherwise that it does not exist
    val newKeyReqs = if newKey == oldKey then Nil else putRequirements(shape, newKey, PutRequirement.Checked)
    val reqs: List[KeyRequirement] = KeyRevision(oldKey, shape.contents(oldKey).revision) :: newKeyReqs

    // The old pair is removed, and a pair already stored under newKey is replaced
    val replacedSize = shape.contents.get(newKey).filter(_ => newKey != oldKey)
      .map(vs => KVObjectState.idaEncodedPairSize(shape.ida, newKey, vs.value)).getOrElse(0)

    if (newPairSize + currentSize - oldPairSize - replacedSize < maxSize)
      InPlace(WithinRange(newKey, shape.ordering) :: reqs, List(Delete(oldKey), Insert(newKey, value.bytes)))
    else {
      val fullContent = shape.contents - oldKey + (newKey -> pendingEntry(value))
      splitPlan(shape, reqs, fullContent, Set(newKey), maxNodeSize)(moved =>
        if (moved.contains(newKey)) List(Delete(oldKey)) else List(Delete(oldKey), Insert(newKey, value.bytes)))
    }
  }

  /** `written`: the keys of `fullContent` the change writes. Only the moved keys the node holds are deleted from it */
  private def split(shape: NodeShape,
                    reqs: List[KeyRequirement],
                    fullContent: Map[Key, ValueState],
                    written: Set[Key],
                    moveList: List[Key],
                    oldOps: List[KeyValueOperation]): Split =
    Split(reqs,
      newMinimum = moveList.head,
      newContent = moveList.map(k => k -> newEntry(shape, fullContent, written)(k)).toMap,
      newTail = shape.tail.map(p => Value(p.toArray)),
      leftOps = oldOps ++ moveList.filter(shape.contents.contains).map(Delete(_)))

  /** The keys an end split moves, ascending, when the change appends past the node: `written` is not empty and every
    * key of it is above every key of the node as read, and the node's largest key is its newest entry by
    * `ValueState.timestamp` (a tie counts: a split or join gives every entry it moves its own transaction's timestamp),
    * and the node's last update (`NodeShape.lastUpdate`, the object's timestamp as read) is that entry's: after an end
    * split the left node's update of its maximum and right pointer is newer than its keys, so keys arriving later in
    * the gap above it split it balanced, not one new node each. The written keys move, with the fewest of the node's
    * own largest keys (none, then one, two, ..., fewer than half its entries) that let both nodes fit: the left node
    * keeping the rest with the smallest moved key as its maximum and right pointer (sized as `planSplit` sizes it), the
    * right node the moved keys with the node's tail. The left node gains that maximum and pointer, which a tier's last
    * node did not store, so a node filled to the last pair often needs one or two of its keys moved too. The moved keys
    * the node held carry their revisions, as in any split. The change must leave the node at least one entry. None when
    * no such split fits.
    *
    * For rising keys (appends by one writer, or by several whose commits keep the order of their timestamps) this
    * leaves nearly full nodes behind instead of half-full ones. The rule is strict: a lower key whose attempt aborted
    * and retried commits with a newer timestamp after a higher one, and its node then splits balanced.
    */
  private def endSplit(shape: NodeShape,
                       fullContent: Map[Key, ValueState],
                       written: Set[Key],
                       maxNodeSize: Int): Option[List[Key]] =
    if written.isEmpty || shape.contents.isEmpty then
      None
    else
      val largest = shape.contents.keysIterator.max(using shape.ordering)
      val newest = shape.contents(largest).timestamp
      // What the left node can keep: the held keys the change neither removes nor writes (it writes none of them,
      // as every written key is above them), ascending
      val held = shape.contents.keysIterator.filter(fullContent.contains).toArray
      scala.util.Sorting.quickSort(held)(using shape.ordering)
      val writtenKeys = written.toArray
      scala.util.Sorting.quickSort(writtenKeys)(using shape.ordering)

      def appended: Boolean = shape.ordering.compare(writtenKeys.head, largest) > 0

      def largestIsNewest: Boolean = shape.contents.valuesIterator.forall(vs => vs.timestamp <= newest)

      // The node's last update wrote its largest key, or allocated the node with it (a split's new node): not the
      // update of an end split that left this node behind, which would otherwise split again for every key arriving
      // late into the gap above it
      def lastWroteLargest: Boolean = shape.lastUpdate.contains(newest)

      if !appended || !largestIsNewest || !lastWroteLargest then
        None
      else
        // prefix(i): the pairs of held(0 until i)
        val prefix = held.iterator.map(k => KVObjectState.idaEncodedPairSize(shape.ida, k, fullContent(k).value))
          .scanLeft(0)(_ + _).toArray
        val writtenPairs =
          writtenKeys.iterator.map(k => KVObjectState.idaEncodedPairSize(shape.ida, k, fullContent(k).value)).sum

        // The `extra` largest held keys move with the written ones
        def fits(extra: Int): Boolean =
          val kept = held.length - extra
          val newMinimum = if extra == 0 then writtenKeys.head else held(kept)
          // The new node's pointer is not known yet. This node's is the same size for a node of the same pool
          val rightPtr = KeyValueListPointer(newMinimum, shape.pointer)
          val leftOverhead = nodeOverhead(shape.ida, shape.minimum, Some(newMinimum), Some(rightPtr), kept)
          val rightOverhead = nodeOverhead(shape.ida, newMinimum, None, shape.tail, extra + writtenKeys.length)
          val rightPairs = prefix(held.length) - prefix(kept) + writtenPairs
          kept > 0 && prefix(kept) + leftOverhead <= maxNodeSize && rightPairs + rightOverhead <= maxNodeSize

        // Fewer than half the node's entries, and never more than it keeps
        val maxExtra = math.min((shape.contents.size + 1) / 2, held.length)
        (0 until maxExtra).find(fits).map(extra => held.iterator.drop(held.length - extra).toList ++ writtenKeys)

  /** Splits a node whose new content is `fullContent`: at its end when the change appends past it (`endSplit`),
    * otherwise in two when that fits (`planSplit`), and otherwise into as many nodes as it needs (`planMultiSplit`, a
    * `SplitMany`). A node as read can be over `maxNodeSize`, as concurrent inserts of disjoint keys leave it (each
    * checks only its own insert against the node it read), so a split in two may not fit even for a single insert.
    * `oldOps(moved)`: the node's own operations, given the keys that move to new nodes (whose `Delete`s are added
    * here). Each plan is counted in `SplitCounters`. Throws NodeSizeExceeded if no division fits.
    */
  private def splitPlan(shape: NodeShape,
                        reqs: List[KeyRequirement],
                        fullContent: Map[Key, ValueState],
                        written: Set[Key],
                        maxNodeSize: Int)(oldOps: Set[Key] => List[KeyValueOperation]): ChangePlan =
    endSplit(shape, fullContent, written, maxNodeSize) match
      case Some(moveList) =>
        SplitCounters.countEnd(shape.pointer.id)
        split(shape, reqs, fullContent, written, moveList, oldOps(moveList.toSet))
      case None =>
        try {
          val moveList = planSplit(shape, fullContent, maxNodeSize)
          SplitCounters.countBalanced(shape.pointer.id)
          split(shape, reqs, fullContent, written, moveList, oldOps(moveList.toSet))
        } catch {
          case _: NodeSizeExceeded =>
            val runs = planMultiSplit(shape, fullContent, maxNodeSize)
            val entry = newEntry(shape, fullContent, written)
            val newNodes = runs.tail.map(ks => NewNode(ks.head, ks.map(k => k -> entry(k)).toMap))
            val moved = runs.tail.flatten
            SplitCounters.countMany(shape.pointer.id)
            SplitMany(reqs, newNodes, shape.tail.map(p => Value(p.toArray)),
              oldOps(moved.toSet) ++ moved.map(Delete(_)))
        }

  /** A split into more than two nodes, for a batch that adds more than two nodes can hold. The keys of each of
    * `newNodes` move to a new node allocated with that minimum; every new node but the last links to the next and
    * stores its minimum as its maximum, and the last, like `Split`'s new node, stores no maximum and takes `newTail`.
    * The node is then updated with `SetMax` and `SetRight` for the first new node and `leftOps`.
    */
  final case class SplitMany(requirements: List[KeyRequirement],
                             newNodes: List[NewNode],
                             newTail: Option[Value],
                             leftOps: List[KeyValueOperation]) extends ChangePlan

  final case class NewNode(minimum: Key, content: Map[Key, NewEntry])

  /** The outcome of planning a batch of changes to one node */
  sealed abstract class BatchPlan

  /** Nothing in the batch changes or checks the node: it only deletes keys the node does not hold */
  case object Unchanged extends BatchPlan

  /** Nothing in the batch changes the node, but its requirement ops (`BatchOp.Require`) check keys of it: a
    * requirement-only update. Not a pin.
    */
  final case class RequirementsOnly(requirements: List[KeyRequirement]) extends BatchPlan

  /** The node keeps at least one entry */
  final case class Change(plan: ChangePlan) extends BatchPlan

  /** The batch deletes every entry of the node, `removed`, and puts nothing. The node may absorb its right neighbor,
    * see `planBatchJoin`, or is left empty.
    */
  final case class Empties(requirements: List[KeyRequirement], removed: List[Key]) extends BatchPlan

  /** Plans a batch of `ops`, ascending and at most one per key, all within the node's range. Generalizes
    * `planInsert` and `planDelete`: a batch of one op plans exactly what they do. Every put gets the `WithinRange` and requirement
    * `planInsert` would give it and every deleted key its `KeyRevision` as read, as `delete` does. A requirement op
    * adds `requireRequirements` to whatever the node's update is, or makes a `RequirementsOnly` update of a node the
    * batch does not otherwise change. Throws NodeSizeExceeded if a pair cannot fit in any node, KeyAlreadyExists if a
    * put demands its key be new and it is not, KeyNotAtRevision if a delete or requirement at a revision finds its key
    * absent or at another revision, and KeyNotAbsent if a requirement of absence finds its key held.
    */
  def planBatch(shape: NodeShape, ops: List[BatchOp], maxNodeSize: Int): BatchPlan = {
    val maxPairSize = maxNodeSize - nodeOverhead(shape.ida, shape.minimum, shape.maximum, shape.tail, shape.contents.size)

    def putRequirements(put: BatchOp.Put): List[KeyRequirement] = {
      if (KVObjectState.idaEncodedPairSize(shape.ida, put.key, put.value) > maxPairSize)
        throw new NodeSizeExceeded

      KeyValueListNode.putRequirements(shape, put.key, put.requirement)
    }

    ops.foreach {
      case BatchOp.Remove(k, Some(rev)) if !shape.contents.get(k).exists(_.revision == rev) =>
        throw KeyNotAtRevision(k, rev)
      case _ =>
    }

    val puts = ops.collect { case p: BatchOp.Put => p }
    val removed = ops.collect { case BatchOp.Remove(k, _) if shape.contents.contains(k) => k }
    val putReqs = puts.map(p => p -> putRequirements(p)).toMap
    val removeReqs: List[KeyRequirement] = removed.flatMap(deleteRequirements(shape, _))
    // Checked with the node's writes, whatever the node's update turns out to be
    val checkReqs: List[KeyRequirement] =
      ops.collect { case r: BatchOp.Require => r }.flatMap(requireRequirements(shape, _))

    val newContents = shape.contents -- removed ++ puts.map(p => p.key -> pendingEntry(p.value))

    // Applied in key order, as the ops are
    val nodeOps: List[KeyValueOperation] = ops.collect {
      case p: BatchOp.Put => Insert(p.key, p.value.bytes)
      case BatchOp.Remove(k, _) if shape.contents.contains(k) => Delete(k)
    }

    if (puts.isEmpty && removed.isEmpty)
      if (checkReqs.isEmpty) Unchanged else RequirementsOnly(checkReqs)
    else if (newContents.isEmpty)
      Empties(removeReqs ++ checkReqs, removed)
    else {
      // As planInsert: sized for one more entry than the node held before a single insert
      val maxSize = maxNodeSize - nodeOverhead(shape.ida, shape.minimum, shape.maximum, shape.tail,
        math.max(shape.contents.size, newContents.size - 1))

      if (puts.isEmpty || pairsSize(shape.ida, newContents) < maxSize)
        Change(InPlace(puts.flatMap(p => WithinRange(p.key, shape.ordering) :: putReqs(p)) ++ removeReqs ++ checkReqs,
          nodeOps))
      else {
        val reqs = puts.flatMap(putReqs) ++ removeReqs ++ checkReqs

        def unmoved(moved: Set[Key]): List[KeyValueOperation] = nodeOps.filter {
          case i: Insert => !moved.contains(i.key)
          case _ => true
        }

        val written = puts.iterator.map(_.key).toSet

        Change(splitPlan(shape, reqs, newContents, written, maxNodeSize)(unmoved))
      }
    }
  }

  /** The keys of `fullContent` divided into runs, ascending, each fitting a node: the first stays in the node and
    * each other moves to a new node, as `SplitMany` lays them out. Uses as few nodes as possible. Throws
    * NodeSizeExceeded if no division fits. As in `planSplit`, the node's own pointer stands in for the new ones.
    */
  def planMultiSplit(shape: NodeShape,
                     fullContent: Map[Key, ValueState],
                     maxNodeSize: Int): List[List[Key]] = {
    val keys = fullContent.keysIterator.toArray

    scala.util.Sorting.quickSort(keys)(using shape.ordering)

    val sizes = keys.toIndexedSeq.map(k => KVObjectState.idaEncodedPairSize(shape.ida, k, fullContent(k).value))
    val prefix = sizes.scanLeft(0)(_ + _)

    def fits(i: Int, j: Int): Boolean = {
      val minimum = if (i == 0) shape.minimum else keys(i)
      val overhead =
        if (j == keys.length)
          nodeOverhead(shape.ida, minimum, None, shape.tail, j - i)
        else
          nodeOverhead(shape.ida, minimum, Some(keys(j)), Some(KeyValueListPointer(keys(j), shape.pointer)), j - i)
      prefix(j) - prefix(i) + overhead <= maxNodeSize
    }

    val starts = SplitPlan.runs(sizes, maxNodeSize, fits).getOrElse(throw new NodeSizeExceeded)

    (starts :+ keys.length).sliding(2).map(b => keys.slice(b(0), b(1)).toList).toList
  }

  /** Plans a delete of `key`. A node whose last key is deleted may absorb its right neighbor, which the caller
    * reads before calling `planJoin`.
    */
  def planDelete(shape: NodeShape, key: Key): DeletePlan =
    if (!shape.contents.contains(key))
      NothingToDelete
    else if (shape.contents.size > 1)
      RemoveKey(key)
    else
      shape.tail match {
        case None => RemoveKey(key)
        case Some(rp) => ConsiderJoin(rp)
      }

  /** Plans pointing `shape`, the predecessor of a node being removed from the list, at `newLink`, the removed node's
    * link. Only the stored maximum and right pointer change. Fits unless `newLink`'s minimum is longer than the
    * removed node's, which is not the case for a node whose join was declined but can be if its right neighbor changed
    * since, or for a node over the limit. Then the node splits in the normal manner (into more than two nodes if no
    * split in two fits) so that every part, the last now pointing at `newLink`, fits. Throws NodeSizeExceeded if no
    * division fits.
    */
  def planRelink(shape: NodeShape, newLink: Option[KeyValueListPointer], maxNodeSize: Int): ChangePlan = {
    val relinked = shape.copy(maximum = newLink.map(_.minimum), tail = newLink)
    val size = pairsSize(shape.ida, shape.contents) +
      exactOverhead(shape.ida, shape.minimum, relinked.maximum, relinked.tail, shape.contents.size)

    if (size <= maxNodeSize)
      InPlace(Nil, newLink match {
        case None => List(DeleteRight(), DeleteMax())
        case Some(l) => List(SetMax(l.minimum), SetRight(l.toArray))
      })
    else {
      splitPlan(relinked, Nil, shape.contents, Set(), maxNodeSize)(_ => Nil)
    }
  }

  /** The split of a node read over `maxNodeSize`, or None when it fits. Concurrent inserts of disjoint keys leave a
    * node over its size: each checks only its own insert against the node it read. Any later write's planner splits
    * such a node, but a node that no later write reaches stays over, so `SplitFinalizationAction`, whose per-key
    * inserts into an upper tier overfill nodes whenever a tier grows quickly, settles the node it inserted into. The
    * split is balanced (nothing is written, so no end split), into as many nodes as the content needs.
    */
  def planSettle(shape: NodeShape, maxNodeSize: Int): Option[ChangePlan] =
    val size = pairsSize(shape.ida, shape.contents) +
      exactOverhead(shape.ida, shape.minimum, shape.maximum, shape.tail, shape.contents.size)
    if size <= maxNodeSize then None
    else Some(splitPlan(shape, Nil, shape.contents, Set(), maxNodeSize)(_ => Nil))

  /** Operations that delete `key` from the node and absorb the right node `source` into it, or None when the
    * joined node would be larger than `source` is, since only `source` is known to fit. That happens when the node's
    * minimum key is longer than the right node's. The node then simply loses the key.
    *
    * The node takes over the right node's right pointer and stored maximum so that later inserts into the joined
    * node pass the store's range check.
    */
  def planJoin(shape: NodeShape, key: Key, source: JoinSource): Option[List[KeyValueOperation]] =
    planBatchJoin(shape, List(key), source)

  /** As `planJoin`, for a batch that deletes every key of the node, `removed`. The absorbed entries keep their
    * revisions (carried `Insert`s, proven by the join's `FullContentLock` on `source`, built from the same read).
    */
  def planBatchJoin(shape: NodeShape, removed: List[Key], source: JoinSource): Option[List[KeyValueOperation]] = {
    val joinedOverhead = nodeOverhead(shape.ida, shape.minimum, source.maximum, source.right, source.contents.size)
    val sourceOverhead = nodeOverhead(shape.ida, source.pointer.minimum, source.maximum, source.right,
      source.contents.size)

    if (joinedOverhead > sourceOverhead)
      None
    else {
      val rightOp = source.right match {
        case None => DeleteRight()
        case Some(rp) => SetRight(rp.toArray)
      }
      val maxOp = source.maximum match {
        case None => DeleteMax()
        case Some(m) => SetMax(m)
      }
      val inserts = source.contents.iterator.map(t => Insert(t._1, t._2.value.bytes, Some(t._2.revision))).toList
      Some(maxOp :: rightOp :: removed.map(Delete(_)) ++ inserts)
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Executors. Apply a plan to a transaction. These only stage what the plan dictates (tx.update, allocation, reads
  // of the right neighbor, finalization callbacks); anything that decides what to do belongs in the planning section
  // above, where it can be tested without a Transaction.

  // Implemented as a non-class member to prevent accidental use of member variables instead of "node." attributes
  private[tkvl] def insert(node: KeyValueListNode,
                     ordering: KeyOrdering,
                     key: Key,
                     value: Value,
                     maxNodeSize: Int,
                     allocator: ObjectAllocator,
                     prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit,
                     requirement: PutRequirement = PutRequirement.Checked,
                     pinned: Boolean = false
                    )(using tx: Transaction, ec: ExecutionContext): Future[Unit] = {
    val plan =
      try planInsert(node.shape, key, value, maxNodeSize, requirement)
      catch case e: KeyAlreadyExists => tx.abortAndThrow(e)

    applyChange(node, plan, allocator, prepareForSplit, pinned)
  }

  // Implemented as a non-class member to prevent accidental use of member variables instead of "node." attributes
  private def rename(node: KeyValueListNode,
                     ordering: KeyOrdering,
                     oldKey: Key,
                     newKey: Key,
                     maxNodeSize: Int,
                     allocator: ObjectAllocator,
                     prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit,
                    )(using tx: Transaction, ec: ExecutionContext): Future[Unit] =
    applyChange(node, planRename(node.shape, oldKey, newKey, maxNodeSize), allocator, prepareForSplit)

  /** `pinned` makes an in-place change require the node's revision as read, as a split always does */
  private def applyChange(node: KeyValueListNode,
                          plan: ChangePlan,
                          allocator: ObjectAllocator,
                          prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit],
                          pinned: Boolean = false
                         )(using tx: Transaction, ec: ExecutionContext): Future[Unit] = plan match {
    case InPlace(reqs, ops) =>
      tx.update(node.pointer, if pinned then Some(node.revision) else None, None, reqs, ops)
      Future.unit

    case Split(reqs, newMinimum, newContent, newTail, leftOps) =>
      allocateNewNode(allocator, newContent, Some(newMinimum), None, newTail).flatMap { newObjectPointer =>
        val rightPtr = KeyValueListPointer(newMinimum, newObjectPointer)

        tx.update(node.pointer, Some(node.revision), Some(node.fullContentLock), reqs,
          SetMax(newMinimum) :: SetRight(rightPtr.toArray) :: leftOps)

        prepareForSplit(newMinimum, newObjectPointer)
      }

    case SplitMany(reqs, newNodes, newTail, leftOps) =>
      allocateNewNodes(newNodes, newTail, allocator, prepareForSplit).map { first =>
        tx.update(node.pointer, Some(node.revision), Some(node.fullContentLock), reqs,
          SetMax(first.minimum) :: SetRight(first.toArray) :: leftOps)
      }
  }

  /** Allocates a node holding `content`. Its carried entries keep their revisions, and the transaction is made to
    * start after each was written, so that their new timestamp, the transaction's, is later than the old one.
    */
  private def allocateNewNode(allocator: ObjectAllocator,
                              content: Map[Key, NewEntry],
                              minimum: Option[Key],
                              maximum: Option[Key],
                              right: Option[Value]
                             )(using tx: Transaction): Future[KeyValueObjectPointer] = {
    val carried = content.flatMap((k, e) => e.carried.map(k -> _))
    happenAfter(carried.values)
    allocator.allocateKeyValueObject(content.map((k, e) => k -> e.value), minimum, maximum, None, right,
      carried = carried.map((k, vs) => k -> vs.revision))
  }

  /** Makes the transaction start after every one of `entries`, which it carries, was written */
  private def happenAfter(entries: Iterable[ValueState])(using tx: Transaction): Unit =
    entries.foreach(vs => tx.ensureHappensAfter(vs.timestamp))

  /** Allocates `newNodes` as a list ending in `newTail` and calls `prepareForSplit` for each. Allocated right to left,
    * so that each node's right pointer is known. Returns the pointer to the first.
    */
  private def allocateNewNodes(newNodes: List[NewNode],
                               newTail: Option[Value],
                               allocator: ObjectAllocator,
                               prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit]
                              )(using tx: Transaction, ec: ExecutionContext): Future[KeyValueListPointer] = {
    def allocate(remaining: List[NewNode],
                 tail: Option[Value],
                 maximum: Option[Key],
                 allocated: List[KeyValueListPointer]): Future[List[KeyValueListPointer]] = remaining match {
      case Nil => Future.successful(allocated)
      case n :: rest =>
        allocateNewNode(allocator, n.content, Some(n.minimum), maximum, tail).flatMap { ptr =>
          val p = KeyValueListPointer(n.minimum, ptr)
          allocate(rest, Some(Value(p.toArray)), Some(n.minimum), p :: allocated)
        }
    }

    allocate(newNodes.reverse, newTail, None, Nil).flatMap { ptrs =>
      ptrs.foldLeft(Future.unit)((prev, p) => prev.flatMap(_ => prepareForSplit(p.minimum, p.pointer)))
        .map(_ => ptrs.head)
    }
  }

  /** Applies a batch of `ops`, ascending and within the node's range, to `node`; see `planBatch`. `joinSource` is the
    * node's right neighbor, as read, when the caller found that the batch empties the node and leaves the neighbor
    * alone: the node absorbs it if `planBatchJoin` allows. Reads nothing. The result is true if the node is left
    * empty.
    */
  private[tkvl] def applyBatch(node: KeyValueListNode,
                               ops: List[BatchOp],
                               maxNodeSize: Int,
                               allocator: ObjectAllocator,
                               joinSource: Option[KeyValueListNode],
                               prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit],
                               prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit]
                              )(using tx: Transaction, ec: ExecutionContext): Future[Boolean] = {
    val plan =
      try planBatch(node.shape, ops, maxNodeSize)
      catch
        case e: KeyAlreadyExists => tx.abortAndThrow(e)
        case e: KeyNotAtRevision => tx.abortAndThrow(e)
        case e: KeyNotAbsent => tx.abortAndThrow(e)

    plan match {
      case Unchanged => Future.successful(false)

      case RequirementsOnly(reqs) =>
        tx.update(node.pointer, None, None, reqs, Nil)
        Future.successful(false)

      case Change(change) => applyChange(node, change, allocator, prepareForSplit).map(_ => false)

      case Empties(reqs, removed) =>
        def remove(): Future[Boolean] = {
          tx.update(node.pointer, None, None, reqs, removed.map(Delete(_)))
          Future.successful(true)
        }

        joinSource match {
          case None => remove()
          case Some(r) =>
            val rp = KeyValueListPointer(r.minimum, r.pointer)
            planBatchJoin(node.shape, removed, JoinSource(rp, r.storedMaximum, r.tail, r.contents)) match {
              case None => remove()
              case Some(joinOps) =>
                stageJoin(node, reqs, joinOps, rp, r.revision, r.refcount, r.contents, prepareForJoin)
            }
        }
    }
  }

  /** Stages `node` absorbing its right neighbor `rp`, as planned by `planBatchJoin`. True if the joined node is empty */
  private def stageJoin(node: KeyValueListNode,
                        requirements: List[KeyValueUpdate.KeyRequirement],
                        ops: List[KeyValueOperation],
                        rp: KeyValueListPointer,
                        rightRevision: ObjectRevision,
                        rightRefcount: ObjectRefcount,
                        rightContents: Map[Key, ValueState],
                        prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit]
                       )(using tx: Transaction, ec: ExecutionContext): Future[Boolean] = {
    // The ops carry the absorbed entries (planBatchJoin)
    happenAfter(rightContents.values)
    tx.update(node.pointer, Some(node.revision), None, requirements, ops)

    val rightContentLock = FullContentLock(rightContents.iterator.map(t => KeyRevision(t._1, t._2.revision)).toList)
    tx.update(rp.pointer, Some(rightRevision), Some(rightContentLock), Nil, Nil)

    tx.setRefcount(rp.pointer, rightRefcount, rightRefcount.decrement())

    prepareForJoin(rp.minimum, rp.pointer).map(_ => rightContents.isEmpty)
  }

  /** Allocates the first node of a tree holding `entries` from `allocator`, in `tx`. Entries too many for one node
    * of `maxNodeSize` are divided among a list of nodes, as `planMultiSplit` divides a node, and `prepareForSplit` is
    * called for each node after the first. Returns the first node.
    */
  private[tkvl] def allocateChain(allocator: ObjectAllocator,
                                  ordering: KeyOrdering,
                                  entries: Map[Key, Value],
                                  maxNodeSize: Int,
                                  prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit]
                                 )(using tx: Transaction, ec: ExecutionContext): Future[KeyValueObjectPointer] =
    for {
      ptr <- allocator.createKeyValueObjectPointer()
      pool <- allocator.client.getStoragePool(ptr.poolId)
      contents = entries.map((k, v) => k -> pendingEntry(v))
      shape = NodeShape(ptr, pool.ida, ordering, Key.AbsoluteMinimum, None, None, Map())
      _ <-
        if (pairsSize(pool.ida, contents) + exactOverhead(pool.ida, Key.AbsoluteMinimum, None, None, contents.size) <= maxNodeSize) {
          allocator.stageKeyValueObjectAllocation(ptr, entries)
          Future.unit
        } else {
          val runs = planMultiSplit(shape, contents, maxNodeSize)
          val newNodes = runs.tail.map(ks => NewNode(ks.head, ks.map(k => k -> NewEntry(entries(k), None)).toMap))
          allocateNewNodes(newNodes, None, allocator, prepareForSplit).map { first =>
            allocator.stageKeyValueObjectAllocation(ptr, runs.head.map(k => k -> entries(k)).toMap, None,
              Some(first.minimum), None, Some(Value(first.toArray)))
          }
        }
    } yield ptr

  def delete(node: KeyValueListNode,
             key: Key,
             reader: ObjectReader,
             prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit] = (_,_) => Future.unit)(using tx: Transaction, ec: ExecutionContext): Future[Boolean] =
    delete(node, key, None, deleteRequirements(node.shape, key), reader, prepareForJoin)

  /** Deletes `key` from `node`. The result is true if the node is left empty: its last key was deleted and the
    * join with the right node was declined (see `planJoin`), or the right node was empty too. The caller removes
    * such a node from its list, see `TailRemovalFinalizationAction`.
    */
  def delete(node: KeyValueListNode,
             key: Key,
             requiredRevision: Option[ObjectRevision],
             requirements: List[KeyValueUpdate.KeyRequirement],
             reader: ObjectReader,
             prepareForJoin: (Key, KeyValueObjectPointer) => Future[Unit])(using tx: Transaction, ec: ExecutionContext): Future[Boolean] = {

    def remove(): Future[Boolean] = {
      tx.update(node.pointer, requiredRevision, None, requirements, List(Delete(key)))
      Future.successful(node.contents.size == 1)
    }

    planDelete(node.shape, key) match {
      case NothingToDelete => Future.successful(false)

      case RemoveKey(_) => remove()

      case ConsiderJoin(rp) =>
        reader.read(rp.pointer, s"Deleting key from KVListNode node ${rp.pointer.id}. Minimum: ${rp.minimum}. target: $key").flatMap { kvos =>
          val source = JoinSource(rp, kvos.maximum, kvos.right.map(v => KeyValueListPointer(v.bytes)), kvos.contents)

          planJoin(node.shape, key, source) match {
            case None => remove()

            case Some(ops) =>
              stageJoin(node, requirements, ops, rp, kvos.revision, kvos.refcount, kvos.contents, prepareForJoin)
          }
        }
    }
  }

  /** Splits `node` if it is over `maxNodeSize` (`planSettle`), calling `prepareForSplit` for each new node. True when
    * a split is staged; false, staging nothing, when the node fits
    */
  private[tkvl] def settle(node: KeyValueListNode,
                           maxNodeSize: Int,
                           allocator: ObjectAllocator,
                           prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit]
                          )(using tx: Transaction, ec: ExecutionContext): Future[Boolean] =
    planSettle(node.shape, maxNodeSize) match
      case None => Future.successful(false)
      case Some(plan) => applyChange(node, plan, allocator, prepareForSplit).map(_ => true)

  /** Points `node`, the predecessor of a node being removed from the list, at `newLink`, the removed node's link.
    * Splits `node` if the new link does not fit, calling `prepareForSplit` for each new node. See `planRelink`.
    */
  def relink(node: KeyValueListNode,
             newLink: Option[KeyValueListPointer],
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, KeyValueObjectPointer) => Future[Unit]
            )(using tx: Transaction, ec: ExecutionContext): Future[Unit] =
    planRelink(node.shape, newLink, maxNodeSize) match {
      case InPlace(reqs, ops) =>
        tx.update(node.pointer, Some(node.revision), None, reqs, ops)
        Future.unit

      case split =>
        applyChange(node, split, allocator, prepareForSplit)
    }

  /** How many entries of a node `deleteList` hands to its callback at a time */
  private[tkvl] val DeleteGroupSize: Int = 16

  /** Deletes the list from `nodePointer` on. With a callback, an entry is removed only once its callback has completed.
    * The callbacks of up to `DeleteGroupSize` entries run in parallel. Any may run again if the deletion is
    * interrupted or an attempt fails. A failed attempt is retried, with backoff, unless it fails `StopRetrying` (a
    * callback may fail so), which fails the deletion.
    *
    * The nodes right of the head are deleted one at a time, the head relinked past each. The node to delete is read
    * from the head's link each time, never remembered from the previous step, so a step whose commit outcome was lost
    * cannot end the walk early. Only a read that proves a node's deletion (`InvalidObject.provesDeletion`) takes the
    * node to be deleted: any other read failure is retried, since taking such a node to be gone would leak the nodes
    * past it. Nodes are read with `reader` (the client by default), writes go through `client`.
    *
    * A node may split while the list is deleted, so the transaction that deletes a node requires the revision its link
    * was read at: a node right of the head hands that link to the head, and the head is deleted only without one.
    */
  def deleteList(client: AspenClient,
                 nodePointer: KeyValueListPointer,
                 ordering: KeyOrdering,
                 odeleteKVPair: Option[(Key, ValueState) => Future[Unit]],
                 reader: Option[ObjectReader] = None)
                (implicit ec: ExecutionContext): Future[Unit] =

    val rd = reader.getOrElse(client)

    // Deletes the empty node `ptr`, linking the head past it. False if it is already deleted
    def deleteNode(ptr: KeyValueListPointer, head: KeyValueObjectState): Future[Boolean] =
      readProven(rd, ptr.pointer).flatMap:
        case None => Future.successful(false)
        case Some(kvos) =>
          val tx = client.newTransaction()

          if kvos.contents.nonEmpty then
            tx.abortAndThrow(new Exception("Node is not empty"))

          // The link of the state deleted, not one read before the node was emptied: it may have split since
          val op = KeyValueListNode(client, ptr, ordering, kvos).tail match
            case None => DeleteRight()
            case Some(next) => SetRight(next.toArray)

          // Lock full content to ensure nothing is inserted while we're trying to
          // delete the node
          tx.update(ptr.pointer, Some(kvos.revision), Some(FullContentLock(List())), Nil, Nil)
          tx.setRefcount(ptr.pointer, kvos.refcount, kvos.refcount.decrement())

          // Update the right pointer of the head to point to the next node in the chain
          tx.update(nodePointer.pointer, Some(head.revision), None, Nil, List(op))
          tx.commit().map(_ => true)

    // Deletes the node the head links to. False ends the walk: the head has no link left or is itself deleted (a
    // concurrent deletion of the list finished)
    def deleteRight(): Future[Boolean] =
      client.retryStrategy.retryUntilSuccessful:
        readProven(rd, nodePointer.pointer).flatMap:
          case None => Future.successful(false)
          case Some(head) =>
            KeyValueListNode(client, nodePointer, ordering, head).tail match
              case None => Future.successful(false)
              case Some(rptr) =>
                for
                  _ <- deleteContents(client, rptr, ordering, odeleteKVPair, reader)
                  deleted <- deleteNode(rptr, head)
                  _ <- if deleted then Future.unit else headMoved(head)
                yield
                  true

    // A node the head links to proven deleted: a concurrent deletion of the list deleted it and relinked the head,
    // unless the head is unchanged, which would loop without end
    def headMoved(head: KeyValueObjectState): Future[Unit] =
      readProven(rd, nodePointer.pointer).map:
        case Some(now) if now.revision == head.revision =>
          throw StopRetrying(new IllegalStateException(
            s"KeyValueListNode ${nodePointer.pointer.id} links to a deleted node"))
        case _ => ()

    def deleteRights(): Future[Unit] =
      deleteRight().flatMap: more =>
        if more then deleteRights() else Future.unit

    // Empties and deletes the head. False, leaving it in place, if it has a link: a split of it committed or was first
    // seen after `deleteRights`, and deleting it would leak the nodes past it
    def deleteRootNode(): Future[Boolean] =
      def tryDelete(kvos: KeyValueObjectState): Future[Boolean] =
        val tx = client.newTransaction()
        if kvos.contents.nonEmpty then
          tx.abortAndThrow(new Exception("Node is not empty"))
        tx.update(kvos.pointer, Some(kvos.revision), Some(FullContentLock(List())), Nil, Nil)
        tx.setRefcount(kvos.pointer, kvos.refcount, kvos.refcount.decrement())
        tx.commit().map(_ => true)

      client.retryStrategy.retryUntilSuccessful:
        for
          _ <- deleteContents(client, nodePointer, ordering, odeleteKVPair, reader)
          okvos <- readProven(rd, nodePointer.pointer)
          deleted <- okvos match
            case None => Future.successful(true)
            case Some(kvos) if kvos.right.isDefined => Future.successful(false)
            case Some(kvos) => tryDelete(kvos)
        yield
          deleted

    def deleteAll(): Future[Unit] =
      for
        _ <- deleteRights()
        deleted <- deleteRootNode()
        _ <- if deleted then Future.unit else deleteAll()
      yield
        ()

    client.retryStrategy.retryUntilSuccessful(readProven(rd, nodePointer.pointer)).flatMap:
      case None => Future.unit
      case Some(_) => deleteAll()

  /** Reads `pointer`, None only when the read proves the object deleted. Every other failure fails the read */
  private def readProven(reader: ObjectReader, pointer: KeyValueObjectPointer)
                        (using ExecutionContext): Future[Option[KeyValueObjectState]] =
    reader.read(pointer).map(Some(_)).recover:
      case e: InvalidObject if e.provesDeletion => None

  /** Empties the node at `nodePointer`, handing each entry to `odeleteKVPair` first if given (see `deleteList`), and
    * returns the node's link. A node proven deleted returns None; any other read failure fails the call.
    */
  def deleteContents(client: AspenClient,
                     nodePointer: KeyValueListPointer,
                     ordering: KeyOrdering,
                     odeleteKVPair: Option[(Key, ValueState) => Future[Unit]],
                     reader: Option[ObjectReader] = None)
                    (implicit ec: ExecutionContext): Future[Option[KeyValueListPointer]] =

    def deleteOneShot(node: KeyValueListNode): Future[Unit] =
      val deleteOps = node.contents.keysIterator.map(Delete(_)).toList

      if deleteOps.isEmpty then
        Future.unit
      else
        val fullContentLock = FullContentLock(node.contents.iterator.map(t => KeyRevision(t._1, t._2.revision)).toList)
        val dtx = client.newTransaction()

        dtx.update(node.pointer, Some(node.revision), Some(fullContentLock), Nil, deleteOps)

        dtx.commit().map(_ => ())

    def deleteInGroups(node: KeyValueListNode,
                       deleteKVPair: (Key, ValueState) => Future[Unit]): Future[Unit] =

      def deleteGroup(group: List[(Key, ValueState)]): Future[Unit] =
        for
          // Waits for every callback, also after a failure: the next attempt runs them again
          results <- Future.traverse(group)((key, vs) => Future.delegate(deleteKVPair(key, vs)).transform(Success(_)))
          _ = results.foreach(_.get)
          dtx = client.newTransaction()
          _ = dtx.update(node.pointer, None, None, group.map((key, vs) => KeyRevision(key, vs.revision)),
            group.map((key, _) => Delete(key)))
          _ <- dtx.commit()
        yield
          ()

      node.contents.toList.grouped(DeleteGroupSize).foldLeft(Future.unit): (fprevious, group) =>
        fprevious.flatMap(_ => deleteGroup(group))

    readProven(reader.getOrElse(client), nodePointer.pointer).flatMap {
      case None => Future.successful(None) // already deleted
      case Some(kvos) =>
        val node = KeyValueListNode(client, nodePointer, ordering, kvos)
        odeleteKVPair match
          case None => deleteOneShot(node).map(_ => node.tail)
          case Some(deleteKVPair) => deleteInGroups(node, deleteKVPair).map(_ => node.tail)
    } andThen:
      case Failure(err) =>
        logger.warn(s"Failed to delete KeyValueListNode content ${nodePointer.pointer.id}: $err")

  /**
   * Splits the list at the specified key. The original list node will have
   * its right pointer and maximum deleted, so the left list keeps accepting
   * keys at or above the split key, and the newly allocated node will have its
   * minimum set to Key.AbsoluteMinimum. The nodes to the right of it will
   * be preserved as-is.
   *
   * Note:
   * There is a potential edge case where a full node is split with all
   * of the contents going into the right node. In this case, there is no
   * room left to insert the optional down pointer. To avoid this we can
   * always allocate 2 nodes. The optional down pointer will be always be
   * inserted into the new left node. If no optional pointer is provided,
   * the new left node will be empty. Minor performance issue but this
   * implementation is aimed at partitioning trees for the purpose of
   * slow deletion so it should be a non-issue.
   */
  private[tkvl] def splitAt(node: KeyValueListNode,
                      ordering: KeyOrdering,
                      splitAtKey: Key,
                      inclusive: Boolean,
                      optionalDownPointer: Option[KeyValueObjectPointer],
                      allocator: ObjectAllocator,
                     )(using tx: Transaction, ec: ExecutionContext): Future[KeyValueListPointer] = 

    require(ordering.compare(splitAtKey, Key.AbsoluteMinimum) > 0)

    def cmp(k: Key, v: ValueState): Boolean =
      if inclusive then
        ordering.compare(k, splitAtKey) <= 0
      else
        ordering.compare(k, splitAtKey) < 0
    
    val (leftContents, rightContents) = node.contents.partition(cmp)

    // The new right node carries the moved entries, proven by the lock on the node
    happenAfter(rightContents.values)

    val newLeftContent = optionalDownPointer match
      case None => Map()
      case Some(dptr) => Map(Key.AbsoluteMinimum -> Value(dptr.toArray))

    tx.update(
      node.pointer,
      Some(node.revision),
      Some(node.fullContentLock),
      Nil,
      DeleteMax() :: DeleteRight() :: rightContents.map((k,v) => Delete(k)).toList)
    
    for 
      newRightPtr <- allocator.allocateKeyValueObject(
        rightContents.map((k,vs) => (k -> vs.value)),
        Some(splitAtKey),
        None,
        None,
        node.tail.map(p => Value(p.toArray)),
        carried = rightContents.map((k, vs) => k -> vs.revision))

      newLeftPtr <- allocator.allocateKeyValueObject(
        newLeftContent,
        None,
        Some(splitAtKey),
        None,
        Some(Value(KeyValueListPointer(splitAtKey,newRightPtr).toArray)))
    yield
      KeyValueListPointer(Key.AbsoluteMinimum, newLeftPtr)
  
}
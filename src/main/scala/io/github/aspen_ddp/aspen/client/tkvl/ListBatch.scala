package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AbortAfterCommit, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectPointer, ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Batch updates of one tier's list, shared by `TierEngine.prepareUpdates` and `KeyValueListNode.prepareUpdates`.
  *
  * A batch runs in three steps so that every read is done before anything is added to the transaction: `assign`
  * finds the node holding each op, `withJoinSources` reads the right neighbor of each node the batch empties, and
  * `stage` updates each node once. A read failing with `InvalidObject`, as when a racing join deleted a node, can
  * therefore be retried with nothing staged.
  *
  * A node the batch empties absorbs its right neighbor, as a single delete would, only when the batch leaves the
  * neighbor alone. Otherwise the two would both be updated in the transaction, so the node is left empty and the
  * caller removes it from the list (see `TailRemovalFinalizationAction`).
  */
private[tkvl] object ListBatch:

  /** A node holding some of a batch's ops, ascending */
  final case class Assigned(node: ListNode, ops: List[BatchOp])

  /** A node to update and, when the batch empties it, the right neighbor it may absorb */
  final case class Target(node: ListNode, ops: List[BatchOp], joinSource: Option[ListNode])

  /** Scans right from `start` and hands each of `ops`, ascending, to the node whose range holds it. Returns the nodes
    * holding ops, left to right, and every node read, `start` included. Fails with `BelowMinimumError` if the first
    * op is below `start`'s range. A conditional put takes the value its node's held one chooses, or is dropped where
    * the node declines it (`BatchOp.Put.resolve`).
    */
  def assign(reader: ObjectReader, start: ListNode, ops: List[BatchOp]): Future[(List[Assigned], List[ListNode])] =
    given ExecutionContext = reader.client.clientContext
    val ordering = start.ordering

    def scan(node: ListNode,
             ops: List[BatchOp],
             assigned: List[Assigned],
             read: List[ListNode]): Future[(List[Assigned], List[ListNode])] =
      val (inRange, rest) = node.link match
        case None => (ops, Nil)
        case Some(l) => ops.span(op => ordering.compare(op.key, l.minimum) < 0)
      val here = inRange.flatMap:
        case p: BatchOp.Put => p.resolve(node)
        case op => Some(op)
      val nowAssigned = if here.isEmpty then assigned else Assigned(node, here) :: assigned
      val nowRead = node :: read

      node.link match
        case Some(l) if rest.nonEmpty =>
          TierEngine.encodingFor(node).read(reader, l.pointer, l.minimum, ordering,
            s"Batch update scanning right TKVL node ${l.pointer.id}. Minimum: ${l.minimum}").flatMap: right =>
            scan(right, rest, nowAssigned, nowRead)
        case _ =>
          Future.successful((nowAssigned.reverse, nowRead.reverse))

    ops.headOption match
      case Some(op) if ordering.compare(op.key, start.minimum) < 0 =>
        Future.failed(new BelowMinimumError(start.minimum, op.key))
      case _ =>
        Future.delegate(scan(start, ops, Nil, Nil))

  /** What a batch does to a tree with no root node (`planEmptyTree`) */
  sealed abstract class EmptyTreePlan

  object EmptyTreePlan:
    /** The batch cannot hold on an empty tree: fail with `err`, staging nothing */
    final case class Fail(err: KeyValueError) extends EmptyTreePlan

    /** Create the initial node(s) holding `contents` (`RootManager.createInitialNode`). That write commits only if the
      * tree is still empty, which holds every put's requirement of absence and every `Require(_, None)` of the batch
      */
    final case class CreateInitialNode(contents: Map[Key, Value]) extends EmptyTreePlan

    /** Write nothing, but require at commit that the tree is still empty (`RootManager.prepareRequireEmpty`), which
      * holds every `Require(_, None)` of the batch
      */
    case object RequireEmpty extends EmptyTreePlan

    /** Nothing to stage: the batch only removes keys, which an empty tree does not hold */
    case object Unchanged extends EmptyTreePlan

  /** Plans `ops`, at most one per key, on an empty tree of `kind`, keeping every requirement. On a DataObjects tree a
    * requirement op, a remove at a revision and an `AtRevision` put fail with `UnsupportedRequirement`, as on a
    * non-empty one. Otherwise an op requiring a key at a revision (`AtRevision` put, `Remove(k, Some(rev))`,
    * `Require(k, Some(rev))`) fails with `KeyNotAtRevision`, as on a node that lacks the key. Puts create the initial
    * node; without puts, a requirement of absence requires the tree to stay empty; plain removes alone change nothing.
    */
  def planEmptyTree(kind: TreeKind, ops: List[BatchOp]): EmptyTreePlan =
    def requiredRevision(op: BatchOp): Option[ObjectRevision] = op match
      case BatchOp.Put(_, _, PutRequirement.AtRevision(rev), _) => Some(rev)
      case BatchOp.Remove(_, Some(rev)) => Some(rev)
      case BatchOp.Require(_, Some(rev)) => Some(rev)
      case _ => None

    val unsupported = kind == TreeKind.DataObjects &&
      ops.exists(op => op.isInstanceOf[BatchOp.Require] || requiredRevision(op).isDefined)
    val notAtRevision = ops.iterator.flatMap(op => requiredRevision(op).map(KeyNotAtRevision(op.key, _))).nextOption()
    val puts = ops.collect { case p: BatchOp.Put => p.key -> p.value }

    if unsupported then
      EmptyTreePlan.Fail(new UnsupportedRequirement(kind))
    else
      notAtRevision match
        case Some(err) => EmptyTreePlan.Fail(err)
        case None =>
          if puts.nonEmpty then
            EmptyTreePlan.CreateInitialNode(puts.toMap)
          else if ops.exists(_.isInstanceOf[BatchOp.Require]) then
            EmptyTreePlan.RequireEmpty
          else
            EmptyTreePlan.Unchanged

  /** True if `ops` delete every entry of `node`, which holds some, and put nothing. Requirements neither remove nor
    * put: a node whose removes empty it still empties.
    */
  def empties(node: ListNode, ops: List[BatchOp]): Boolean =
    node.size > 0 && !ops.exists(_.isInstanceOf[BatchOp.Put]) && {
      val removed = ops.iterator.collect { case r: BatchOp.Remove => r.key }.toSet
      node.entries.forall(e => removed.contains(e._1))
    }

  /** `assigned` as targets, each node the batch empties paired with its right neighbor if the batch leaves that
    * neighbor alone. Neighbors already in `read` are not read again.
    */
  def withJoinSources(reader: ObjectReader,
                      assigned: List[Assigned],
                      read: Map[ObjectId, ListNode]): Future[List[Target]] =
    given ExecutionContext = reader.client.clientContext
    val touched = assigned.iterator.map(_.node.pointer.id).toSet

    Future.traverse(assigned): a =>
      a.node.link match
        case Some(l) if empties(a.node, a.ops) && !touched.contains(l.pointer.id) =>
          val fright = read.get(l.pointer.id) match
            case Some(r) => Future.successful(r)
            case None =>
              TierEngine.encodingFor(a.node).read(reader, l.pointer, l.minimum, a.node.ordering,
                s"Batch update joining TKVL node ${l.pointer.id}. Minimum: ${l.minimum}")
          fright.map(r => Target(a.node, a.ops, Some(r)))
        case _ =>
          Future.successful(Target(a.node, a.ops, None))

  /** Updates every target once, in order, and returns the nodes left empty. Reads nothing. A failure once an
    * earlier target is staged aborts `tx`, which would otherwise commit only part of the batch.
    */
  def stage(targets: List[Target],
            maxNodeSize: Int,
            allocator: ObjectAllocator,
            prepareForSplit: (Key, ObjectPointer) => Future[Unit],
            prepareForJoin: (Key, ObjectPointer) => Future[Unit])
           (using tx: Transaction, ec: ExecutionContext): Future[List[ListNode]] =

    def abortStaged(err: Throwable): Unit =
      try tx.abort(err)
      catch case _: AbortAfterCommit => ()

    def loop(rest: List[Target], staged: Boolean, emptied: List[ListNode]): Future[List[ListNode]] = rest match
      case Nil => Future.successful(emptied.reverse)
      case t :: tail =>
        Future.delegate(TierEngine.encodingFor(t.node).applyBatch(t.node, t.ops, maxNodeSize, allocator, t.joinSource,
          prepareForSplit, prepareForJoin)).transformWith:
          case Success(empty) => loop(tail, true, if empty then t.node :: emptied else emptied)
          case Failure(err) =>
            if staged then
              abortStaged(err)
            Future.failed(err)

    loop(targets, false, Nil)

  /** `assign`, `withJoinSources` and `stage` for a list without upper tiers, starting from `start` */
  def update(reader: ObjectReader,
             start: ListNode,
             ops: List[BatchOp],
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, ObjectPointer) => Future[Unit],
             prepareForJoin: (Key, ObjectPointer) => Future[Unit])(using tx: Transaction): Future[List[ListNode]] =
    given ExecutionContext = reader.client.clientContext
    for
      (assigned, read) <- assign(reader, start, ops)
      targets <- withJoinSources(reader, assigned, read.iterator.map(n => n.pointer.id -> n).toMap)
      emptied <- stage(targets, maxNodeSize, allocator, prepareForSplit, prepareForJoin)
    yield
      emptied

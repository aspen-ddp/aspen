package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, ObjectPointer, ObjectRevision, Value}

import scala.concurrent.Future

/** How the nodes of a TKVL are stored. Each `TreeKind` has one encoding; the tree code above it works only with
  * `ListNode`, `ObjectPointer` and `NodeLink`. Handing an encoding a node or pointer of another kind is a
  * programmer error and fails with `IllegalArgumentException`.
  */
trait NodeEncoding:
  def kind: TreeKind

  /** Reads the node at `pointer`, whose minimum key is `minimum`. Also used to refresh a node. */
  def read(reader: ObjectReader, pointer: ObjectPointer, minimum: Key, ordering: KeyOrdering,
           comment: String): Future[ListNode]

  /** As `read`, for a lookup of `key` alone. An encoding that can read part of a node returns one holding at most
    * `key`, with its minimum, maximum and link intact, so `keyInRange` still holds. Such a partial node serves only
    * that lookup: it must never be cached, handed out as a containing node or written from. The default reads the
    * whole node.
    */
  def readForKey(reader: ObjectReader, pointer: ObjectPointer, minimum: Key, ordering: KeyOrdering, key: Key,
                 comment: String): Future[ListNode] =
    read(reader, pointer, minimum, ordering, comment)

  // `insert` and `delete` are how the finalization actions write upper tiers. `delete` requires the node's revision
  // as read and moves it, so the removals of one node are serialized: each decides from the node's size whether it
  // empties the node or leaves a needless root, which per-key requirements alone would let concurrent removals decide
  // from a state another is changing (a node emptied with no removal pending). `insert` is checked per key, as tier-0
  // writes are, so the split actions of one tier commit side by side: inserts only grow a node, and a node they grow
  // past its size is split by the next planner that reads it, into as many nodes as it needs. An in-place insert
  // moves no revision of a KeyValue node, so the removals' requirement does not order them against inserts: a
  // removal that read the node before an insert may still plan it empty. Its join keeps the inserted key beside the
  // absorbed content, and the tail removal it leaves for a node it empties reads the node fresh, finds the key and
  // removes nothing (and deletes only under a content lock, which the insert fails). On
  // DataObject trees every write requires the node's revision, inserts included. Tier 0 is written through
  // `applyBatch`.

  /** Splits `node` if it is over `maxNodeSize`, calling `prepareForSplit` for each new node: true when a split is
    * staged, false (staging nothing) when the node fits. Per-key inserts into a KeyValue node can together leave it
    * over its size, and one that no later write reaches stays so (`KeyValueListNode.planSettle`). Every DataObject
    * write requires the node's revision and checks the size it leaves, so the default stages nothing.
    */
  def settle(node: ListNode,
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, ObjectPointer) => Future[Unit])(using Transaction): Future[Boolean] =
    Future.successful(false)

  /** Inserts or replaces `key` in `node`, which must be the node whose range holds `key`. A node that would grow
    * past `maxNodeSize` is split: the new right node is allocated from `allocator` and `prepareForSplit` is called
    * with its minimum and pointer. `requirement` is a `PutRequirement` (`Checked` by default); encodings that cannot
    * enforce it throw `UnsupportedRequirement`. A key that must not exist (`MustNotExist`) but does aborts the
    * transaction with `KeyAlreadyExists`.
    */
  def insert(node: ListNode,
             key: Key,
             value: Value,
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, ObjectPointer) => Future[Unit],
             requirement: PutRequirement)(using Transaction): Future[Unit]

  /** Deletes `key` from `node`. Deleting the last key of a node with a right link joins the right node into it
    * and calls `prepareForJoin` with the right node's minimum and pointer. `maxNodeSize` is the node's tier's; an
    * encoding whose joined node can outgrow the right node uses it to decide whether the join fits. If it does not,
    * the node is left empty with its link.
    *
    * The result is true if the node is left empty. The caller then removes it from its list, see
    * `TierEngine.prepareEmptyNodeRemoval`.
    */
  def delete(node: ListNode, key: Key, maxNodeSize: Int, prepareForJoin: (Key, ObjectPointer) => Future[Unit])
            (using Transaction): Future[Boolean]

  /** Applies a batch of `ops` to `node`: ascending, at most one per key and all within the node's range. The node is
    * updated once, so it can take any number of changes in one transaction. A node that no longer fits splits, into
    * more than two nodes if one split is not enough, calling `prepareForSplit` for each new node. `joinSource` is the
    * node's right neighbor, as read, when the caller found that the batch removes every entry of the node and leaves
    * the neighbor alone: the node absorbs it if the join fits, calling `prepareForJoin`. Reads nothing.
    *
    * A put demanding its key be new (`PutRequirement.MustNotExist`) aborts the transaction with `KeyAlreadyExists` if the node holds
    * the key. The result is true if the node is left empty.
    */
  def applyBatch(node: ListNode,
                 ops: List[BatchOp],
                 maxNodeSize: Int,
                 allocator: ObjectAllocator,
                 joinSource: Option[ListNode],
                 prepareForSplit: (Key, ObjectPointer) => Future[Unit],
                 prepareForJoin: (Key, ObjectPointer) => Future[Unit])(using Transaction): Future[Boolean]

  /** Stages pointing `node`, the predecessor of an empty node being removed from the list, at `newLink`, the removed
    * node's link. `newLink` can be longer than the old link, in which case `node` splits if it no longer fits
    * within `maxNodeSize`: the new node is allocated from `allocator` and `prepareForSplit` is called as for an
    * insert. Throws `NodeSizeExceeded` before staging anything if no split point fits. The removed node is not
    * touched.
    */
  def relink(node: ListNode,
             newLink: Option[NodeLink],
             maxNodeSize: Int,
             allocator: ObjectAllocator,
             prepareForSplit: (Key, ObjectPointer) => Future[Unit])(using Transaction): Future[Unit]

  /** Splits the list at `splitAtKey`, keeping keys below it (and it too when `inclusive`) in `node`. Returns the
    * head of the new list holding the rest, whose minimum is `Key.AbsoluteMinimum` (see `KeyValueListNode.splitAt`).
    * `maxNodeSize` is the node's tier's. An encoding that cannot fit the rest of the list within it throws
    * `NodeSizeExceeded` before staging anything.
    */
  def splitAt(node: ListNode,
              splitAtKey: Key,
              inclusive: Boolean,
              maxNodeSize: Int,
              optionalDownPointer: Option[ObjectPointer],
              allocator: ObjectAllocator)(using Transaction): Future[NodeLink]

  /** Allocates the first node of a tree, or of a new tier, holding `entries`, whose order is given by `ordering` */
  def allocate(allocator: ObjectAllocator, ordering: KeyOrdering, entries: Map[Key, Value])
              (using Transaction): Future[ObjectPointer]

  /** As `allocate`, for the first node of a tree. Entries too many for one node of `maxNodeSize` are divided among a
    * list of nodes, calling `prepareForSplit` for each node after the first. Returns the first node.
    */
  def allocateChain(allocator: ObjectAllocator,
                    ordering: KeyOrdering,
                    entries: Map[Key, Value],
                    maxNodeSize: Int,
                    prepareForSplit: (Key, ObjectPointer) => Future[Unit])(using Transaction): Future[ObjectPointer]

  /** Deletes every node of the list starting at `head`, calling `odeleteEntry` for each entry first if given. Only a
    * read proving a node deleted skips it; other read failures are retried. Nodes are read with `reader` (the client
    * by default)
    */
  def deleteList(client: AspenClient,
                 head: NodeLink,
                 ordering: KeyOrdering,
                 odeleteEntry: Option[(Key, Value) => Future[Unit]],
                 reader: Option[ObjectReader] = None): Future[Unit]

  /** Largest `maxNodeSize` a node of this kind stored in a pool with this IDA and slice limit may use, or `None`
    * for no limit. See `NodeAllocator.nodeSizeLimit`.
    */
  def nodeSizeLimit(ida: IDA, maxSliceSize: Option[Int]): Option[Int]

  /** Stages the deletion of `node` (a removal or a root reduction) under the node as read: any write of it since,
    * an entry added or removed included, aborts the transaction. Its revision changes too, so that a racing removal
    * that read it as a predecessor cannot rewrite it once deleted. On a KeyValue node a key write moves no object
    * revision, so its content is locked (`FullContentLock`); every write of a DataObject node moves its revision.
    */
  def prepareDeleteAsRead(node: ListNode)(using tx: Transaction): Unit

  /** Stages a requirement that `node` is unchanged from its read at commit, writing nothing: the node a root
    * reduction makes the root, whose entries decide that the reduction stops there. Not a pin.
    */
  def prepareRequireUnchanged(node: ListNode)(using tx: Transaction): Unit

object NodeEncoding:
  def apply(kind: TreeKind): NodeEncoding = kind match
    case TreeKind.KeyValueObjects => KeyValueNodeEncoding
    case TreeKind.DataObjects => DataObjectNodeEncoding

object SplitPlan:

  /** Chooses the keys that move to the new right node when a full node splits.
   *
   *  `sizes` holds every key of the node, including the pending insert, with its encoded size, ascending by
   *  key ordering. Keys are taken from the top until the moved size reaches half the total. At least the last
   *  key always moves. The result is ascending, so its head is the new node's minimum.
   *  A one-key input returns that key. Empty input is not allowed and throws.
   */
  def keysToMove(sizes: List[(Key, Int)]): List[Key] =
    val halfSize = sizes.foldLeft(0)((sz, t) => sz + t._2) / 2

    def rmove(rsizes: List[(Key, Int)], moveList: List[Key], moveSize: Int): List[Key] =
      rsizes match
        case Nil => moveList
        case (k, sz) :: rest =>
          if moveSize + sz >= halfSize then
            moveList
          else
            rmove(rest, k :: moveList, moveSize + sz)

    val rsizes = sizes.reverse
    rmove(rsizes.tail, rsizes.head._1 :: Nil, rsizes.head._2) // Ensure at least 1 move

  /** Splits the entries of a node that is too large for one split into consecutive runs, each fitting a node. Used
   *  when a batch adds more to a node than two nodes can hold.
   *
   *  `sizes` holds the encoded size of each entry, ascending by key ordering. `fits(i, j)` says whether entries
   *  `i until j` fit in one node: the run starting at 0 is the original node, every other run a new node whose
   *  minimum is entry `i`, and every run but the last links to a node whose minimum is entry `j`. A run's entries
   *  alone exceeding `maxNodeSize` is taken as not fitting without asking `fits`.
   *
   *  Returns the start index of each run, the first being 0, using as few nodes as possible and, among those, runs as
   *  close to equal size as the greedy choice allows. There are always at least two runs. None if no division fits.
   */
  def runs(sizes: IndexedSeq[Int], maxNodeSize: Int, fits: (Int, Int) => Boolean): Option[List[Int]] =
    val n = sizes.size
    val prefix = sizes.scanLeft(0)(_ + _)

    def pairs(i: Int, j: Int): Int = prefix(j) - prefix(i)

    // The ends a run starting at i can have. The original node may not hold every entry.
    def ends(i: Int): Iterator[Int] =
      Iterator.range(i + 1, n + 1).takeWhile(j => pairs(i, j) <= maxNodeSize).filter(j => !(i == 0 && j == n))
        .filter(j => fits(i, j))

    // nodes(i): fewest nodes holding entries i until n, if any division fits. Only the counts are kept: the ends of
    // every start would take memory of entries times entries per node (a batch of tens of thousands of small
    // entries ran out of heap), and choose asks again for the ends of the starts it picks only.
    // `fits`, which sizes a node, is asked only of an end that would lower the count found so far. The farthest ends
    // come first: they tend to need the fewest nodes, so the counts alone settle most of the others, and `fits` is
    // asked of a few ends per start rather than of entries per node (100,000 small entries took ~30 s).
    val nodes = new Array[Int](n + 1)
    java.util.Arrays.fill(nodes, -1)
    nodes(n) = 0
    var farthest = n
    for i <- (n - 1) to 0 by -1 do
      while pairs(i, farthest) > maxNodeSize do farthest -= 1
      var fewest = -1
      var j = farthest
      while j > i do
        if !(i == 0 && j == n) && nodes(j) >= 0 && (fewest < 0 || nodes(j) + 1 < fewest) && fits(i, j) then
          fewest = nodes(j) + 1
        j -= 1
      nodes(i) = fewest

    if nodes(0) < 0 then
      None
    else
      def choose(i: Int): List[Int] =
        if i == n then
          Nil
        else
          val target = pairs(i, n) / nodes(i)
          val j = ends(i).filter(j => nodes(j) == nodes(i) - 1).minBy(j => math.abs(pairs(i, j) - target))
          i :: choose(j)
      Some(choose(0))

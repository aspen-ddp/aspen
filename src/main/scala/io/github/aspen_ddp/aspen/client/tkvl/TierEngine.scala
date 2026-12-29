package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, ObjectAllocator, ObjectReader, ReadTimeout, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, ObjectId, ObjectPointer, ObjectRevision, Value}

import scribe.Logging

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** The tree logic shared by every `TreeKind`: descent through the tiers and the tree-level operations built on it.
  * Works only with `ListNode` and `ObjectPointer`; everything that depends on how nodes are stored goes through
  * the `NodeEncoding` of the tree's kind. The kind comes from the root node's pointer (see `TreeKind.of`), which
  * `Root` guarantees matches `Root.kind`.
  *
  * The kind-specific facades (`TieredKeyValueList`, `DataObjectTKVL`) sit on top of this and convert nodes and
  * entries to the types their callers see.
  */
/** The result of `foreachNode`: how many nodes were handed to `fn`, and whether every tier was walked to its end.
  * An incomplete walk ran into a node that a join, tail removal or root reduction deleted while it ran; walking
  * again later covers what it missed.
  */
final case class NodeWalk(visited: Int, complete: Boolean)

private[tkvl] class TierEngine(val client: AspenClient, val rootManager: RootManager) extends Logging:

  given ExecutionContext = client.clientContext

  import TierEngine.*

  /** The root manager of the write paths (setPinned, prepareUpdates, deleteFromContainingNode, deleteTree, splitTree,
    * getContainingNodeForWrite), which read with the client whatever reader `rootManager` reads with
    * (`RootManager.forWrites`) */
  private val writeRoot: RootManager = rootManager.forWrites

  /** Runs `nav` with the instance's cache and root. A BrokenTree or InvalidObject clears the cache and runs `nav`
    * once more with NoCache and a fresh root. Only wrap code that stages nothing in a transaction.
    *
    * This is the safety net for cached state the targeted evictions cannot catch, such as a cached root naming
    * nodes another instance deleted with `deleteTree`. Whether the failed run used the cache is not tracked: a
    * retry of a run that read everything fresh only costs reads on a path that is failing anyway. A failure of the
    * retry is reported as is.
    *
    * The single retry composes with the MaxJoinRaceRestarts loops in `prepareUpdates` and `deleteFromContainingNode`,
    * so the worst case is bounded but multiplied, and only on paths that are already failing.
    *
    * A `write` starts from a fresh root when the cache holds any root (`TierCache.anyRoot`): such a root can lag
    * this writer's own commits, which a read tolerates but a write's staged node updates would not.
    */
  private def navigate[A](write: Boolean = false)
                         (nav: (TierCache, () => Future[(Int, KeyOrdering, Option[ListNode])]) => Future[A]): Future[A] =
    val mgr = if write then writeRoot else rootManager
    val root = () =>
      if write && mgr.cache.anyRoot then mgr.getFreshRootNode() else mgr.getRootNode()
    Future.delegate(nav(mgr.cache, root)).recoverWith:
      case _: BrokenTree | _: InvalidObject =>
        mgr.cache.clear()
        nav(NoCache, () => mgr.getFreshRootNode())

  /** The tier-0 node containing `key`, or None for an empty tree. The descent goes through the cached upper tiers,
    * within the safety net (see `navigate`). A read descends with the root node's reader, a write with the client.
    * With `lookupOnly` the tier-0 node is partial (see `NodeEncoding.readForKey`): only a lookup of `key` may use it.
    */
  private def containingNode(key: Key, write: Boolean = false, lookupOnly: Boolean = false): Future[Option[ListNode]] =
    navigate(write): (cache, getRoot) =>
      getRoot().flatMap: (tier, ordering, oroot) =>
        oroot match
          case None => Future.successful(None)
          case Some(root) =>
            val reader = if write then client else root.reader
            fetchContainingNode(reader, tier, 0, ordering, key, root, Set(), cache = cache,
              lookupOnly = lookupOnly).map:
              case Left(_) => throw new BrokenTree()
              case Right(node) => Some(node)

  /** Descends to the tier-0 node containing `key` and hands it to `f`. An empty tree yields `empty`. Only the
    * descent is retried by the safety net, not `f`.
    */
  private def withContainingNode[A](key: Key, empty: => A, write: Boolean = false)
                                   (f: ListNode => Future[A]): Future[A] =
    containingNode(key, write).flatMap:
      case None => Future.successful(empty)
      case Some(node) => f(node)

  /** The tier-0 node whose range holds `key`, or None for an empty tree */
  def getContainingNode(key: Key): Future[Option[ListNode]] = containingNode(key)

  /** getContainingNode for a write, which reads with the client (`writeRoot`) */
  def getContainingNodeForWrite(key: Key): Future[Option[ListNode]] = containingNode(key, write = true)

  /** The tier-0 node containing `key` for a lookup of `key` alone: its tier-0 reads are partial (see
    * `NodeEncoding.readForKey`), so the node may hold nothing but `key`. Never hand it to anything but that lookup.
    */
  private[tkvl] def lookupNode(key: Key): Future[Option[ListNode]] = containingNode(key, lookupOnly = true)

  /** The tier-0 node containing `key` for a write of `key` alone, read partially (see `NodeEncoding.readForKey`), even
    * when it is the root, which every other path reads whole. None if the tree has no root node or changed under the
    * read: the caller then takes the ordinary write path, which handles both
    */
  private[tkvl] def keyNodeForWrite(key: Key): Future[Option[ListNode]] =
    def descend(): Future[Option[ListNode]] = containingNode(key, write = true, lookupOnly = true)

    val found =
      if writeRoot.cache.root.isDefined then
        descend()
      else
        writeRoot.readStoredRoot().flatMap: root =>
          root.orootObject match
            case None => Future.successful(None)
            case Some(_) if root.tier > 0 => descend()
            case Some(pointer) =>
              val encoding = NodeEncoding(root.kind)
              for
                node <- encoding.readForKey(client, pointer, Key.AbsoluteMinimum, root.ordering, key,
                  s"TKVL root node ${pointer.id}, for one key")
                // A root that has split and not yet grown a tier has right neighbors
                containing <- scanToContainingNode(client, encoding, node, key, lookupOnly = true)
              yield
                Some(containing)

    found.recover:
      case _: InvalidObject | _: BrokenTree => None

  /** See `TieredKeyValueList.groupByNode` */
  private[tkvl] def groupByNode(keys: List[Key]): Future[Map[Option[ObjectId], List[Key]]] =

    /** Gives each of `ks`, ascending and all in `parent`'s range, the child of the greatest entry at or below it. A key
      * below every entry has no node to name
      */
    def children(parent: ListNode, ks: List[Key]): List[(Option[ObjectId], Key)] =
      val entries = parent.entries.toIndexedSeq
      var next = 0
      ks.map: k =>
        while next < entries.size && parent.ordering.compare(entries(next)._1, k) <= 0 do next += 1
        Option.when(next > 0)(ObjectPointer(entries(next - 1)._2.bytes).id) -> k

    /** Walks the tier-1 nodes holding `ks`, ascending, from `root` on `tier` */
    def walk(cache: TierCache, tier: Int, ordering: KeyOrdering, root: ListNode, ks: List[Key],
             done: List[(Option[ObjectId], Key)]): Future[List[(Option[ObjectId], Key)]] =
      ks match
        case Nil => Future.successful(done)
        case first :: rest =>
          fetchContainingNode(client, tier, 1, ordering, first, root, Set(), cache = cache).flatMap:
            case Left(_) => throw new BrokenTree()
            case Right(parent) =>
              // `first` always goes with the node found for it, so the walk ends
              val (here, beyond) = rest.span(parent.keyInRange)
              walk(cache, tier, ordering, root, beyond, children(parent, first :: here) ::: done)

    def viaUpperTiers(): Future[Map[Option[ObjectId], List[Key]]] =
      navigate(write = true): (cache, getRoot) =>
        getRoot().flatMap: (tier, ordering, oroot) =>
          oroot match
            case None => Future.successful(Map(None -> keys))
            // The tree was reduced to one node since its stored root was read
            case Some(root) if tier == 0 => Future.successful(Map(Some(root.pointer.id) -> keys))
            case Some(root) =>
              walk(cache, tier, ordering, root, keys.sortWith((a, b) => ordering.compare(a, b) < 0), Nil)
                .map(_.groupMap(_._1)(_._2))

    if keys.isEmpty then
      Future.successful(Map())
    else if writeRoot.cache.root.isDefined then
      viaUpperTiers()
    else
      writeRoot.readStoredRoot().flatMap: root =>
        if root.tier > 0 && root.orootObject.isDefined then
          viaUpperTiers()
        else
          Future.successful(Map(root.orootObject.map(_.id) -> keys))

  def get(key: Key): Future[Option[Value]] =
    lookupNode(key).map(_.flatMap(_.get(key)))

  /** Hands every tier-0 node to `fn`, left to right, starting from `z`. An empty tree yields `z`. A failing read
    * or a throwing `fn` fails the result. With `write`, the walk reads with the client from a fresh root (`writeRoot`).
    */
  def foldLeft[B](z: B, write: Boolean = false)(fn: (B, ListNode) => B): Future[B] =
    def fold(acc: B, node: ListNode): Future[B] =
      val next = fn(acc, node)
      node.link match
        case None => Future.successful(next)
        case Some(link) => readRight(node, link, "foldLeft").flatMap(fold(next, _))

    withContainingNode(Key.AbsoluteMinimum, z, write)(node => Future.delegate(fold(z, node)))

  /** Visits every entry in the tree, in ascending key order. Exactly `foreachFrom(Key.AbsoluteMinimum, fn)`:
    * every KeyOrdering compares every key as greater than or equal to the empty key.
    *
    * A failing `fn`, whether it returns a failed future or throws, is logged and the walk continues to the next
    * key. A failing read fails the returned future. `fn` is handed the node holding the key.
    *
    * `stopWhen` is checked before the first node is read, before each entry is handed to `fn` and before each node to
    * the right is read. Once it holds, the walk ends successfully without reading anything more, so a consumer that has given up (a cancelled
    * store rebuild) stops issuing reads at once rather than walking the rest of the tree as no-ops.
    */
  def foreach(fn: (ListNode, Key, Value) => Future[Unit], stopWhen: () => Boolean = () => false): Future[Unit] =
    walk(Key.AbsoluteMinimum, "foreach", (_, _) => true, (_, _) => false, fn, stopWhen)

  /** Visits every entry at or above `minKey`, in ascending key order. The bound is inclusive. See `foreach`. */
  def foreachFrom(minKey: Key,
                  fn: (ListNode, Key, Value) => Future[Unit],
                  stopWhen: () => Boolean = () => false): Future[Unit] =
    walk(minKey, "foreachFrom", (_, _) => true, (_, _) => false, fn, stopWhen)

  /** Visits every entry in `[minKey, maxKey)`, in ascending key order. A node whose minimum is at or above `maxKey`
    * holds nothing in range and neither does anything to its right, so the walk ends without reading it.
    * See `foreach`.
    */
  def foreachInRange(minKey: Key, maxKey: Key,
                     fn: (ListNode, Key, Value) => Future[Unit],
                     stopWhen: () => Boolean = () => false): Future[Unit] =
    walk(minKey, "foreachInRange", (k, o) => o.compare(k, maxKey) < 0, (m, o) => o.compare(maxKey, m) <= 0, fn,
      stopWhen)

  /** Shared body of the entry walks. Descends to the tier-0 node holding `minKey` and walks right from it, handing
    * `fn` each entry at or above `minKey` for which `below` holds. The walk ends at the end of the tier or before
    * reading a node whose minimum satisfies `past`. `label` names the walk the caller invoked, in read diagnostics
    * and the `fn`-failure log.
    *
    * Every node's entries are filtered by `minKey` and by the last key handed to `fn`, not just the first node's, so
    * the walk stays correct however it is started or resumed.
    *
    * A join deletes the right neighbour of a node the walk already read (often through `fn` itself, as when the
    * repairer deletes the entries it visits), so reading that neighbour fails with InvalidObject. The walk then
    * descends again to the node holding the last key it visited and continues after that key: the join moved the
    * neighbour's entries into that node, and navigation within a tier is consistent. At most `MaxJoinRaceRestarts`
    * restarts in a row without visiting a key, so a link to a node that is permanently deleted still fails the walk.
    */
  private def walk(minKey: Key,
                   label: String,
                   below: (Key, KeyOrdering) => Boolean,
                   past: (Key, KeyOrdering) => Boolean,
                   fn: (ListNode, Key, Value) => Future[Unit],
                   stopWhen: () => Boolean = () => false): Future[Unit] =

    // `after` is the last key handed to `fn`, if any
    def inRange(node: ListNode, after: Option[Key]): List[(Key, Value)] =
      node.entries.filter: (k, _) =>
        node.ordering.compare(k, minKey) >= 0 && below(k, node.ordering) &&
          after.forall(a => node.ordering.compare(k, a) > 0)

    // The only place a node is paired with a list of entries, so the walk has nowhere to pair a node with some
    // other node's entries.
    def advance(node: ListNode, after: Option[Key], restarts: Int): Future[Unit] =
      visit(node, inRange(node, after), after, restarts)

    def visit(node: ListNode, entries: List[(Key, Value)], after: Option[Key], restarts: Int): Future[Unit] =
      entries match
        case _ if stopWhen() => Future.unit

        case (key, value) :: rest =>
          Future.delegate(fn(node, key, value)).transformWith:
            case Failure(err) =>
              logger.error(s"Failure in TKVL $label: $err", err)
              visit(node, rest, Some(key), 0)
            case Success(_) =>
              visit(node, rest, Some(key), 0)

        case Nil =>
          node.link match
            case None => Future.unit
            case Some(link) =>
              if past(link.minimum, node.ordering) then
                Future.unit
              else
                readRight(node, link, label).transformWith:
                  case Success(right) => advance(right, after, restarts)
                  case Failure(_: InvalidObject) if restarts < MaxJoinRaceRestarts => resume(after, restarts + 1)
                  case Failure(err) => Future.failed(err)

    def resume(after: Option[Key], restarts: Int): Future[Unit] =
      if stopWhen() then
        Future.unit
      else
        withContainingNode(after.getOrElse(minKey), ())(node => advance(node, after, restarts))

    resume(None, 0)

  /** Hands every node of every tier to `fn` as `(tier, pointer)`, once each. Reads the stored root
    * (`readStoredRoot`, not `getFreshRootNode`, whose empty-tree fallback would report a root a reduction just
    * deleted as a complete walk of an empty tree) and its root node, finds each tier's
    * leftmost node by following `Key.AbsoluteMinimum` down from it, and walks each tier left to right through its
    * links, from the root's tier down to tier 0. Nothing is read from the cache. Reads with the tree's reader
    * (`RootManager.nodeReader`).
    *
    * A read failing with InvalidObject, the root node's included, means a join, tail removal or root reduction
    * deleted the node: that tier's
    * walk ends (and, on the descent, so do the walks of the tiers below it), and the result is `complete = false`.
    * The other tiers are still walked. A failing `fn` is logged and the walk continues, as in `foreach`. Any other
    * read failure fails the result.
    */
  def foreachNode(fn: (Int, ObjectPointer) => Future[Unit]): Future[NodeWalk] =
    val reader = rootManager.nodeReader.getOrElse(client)
    var visited = 0
    var complete = true

    def read(encoding: NodeEncoding, pointer: ObjectPointer, minimum: Key, ordering: KeyOrdering,
             label: String): Future[Option[ListNode]] =
      Future.delegate(encoding.read(reader, pointer, minimum, ordering, s"foreachNode() $label")).map(Some(_))
        .recover:
          case _: InvalidObject =>
            complete = false
            None

    // The leftmost node of every tier from `tier` down to the lowest one reached, highest tier first
    def leftmostNodes(encoding: NodeEncoding, tier: Int, node: ListNode): Future[List[(Int, ListNode)]] =
      if tier == 0 then
        Future.successful(List((tier, node)))
      else
        node.get(Key.AbsoluteMinimum) match
          case None =>
            logger.warn(s"TKVL foreachNode: tier $tier node ${node.pointer.id} has no minimum-key entry")
            complete = false
            Future.successful(List((tier, node)))
          case Some(v) =>
            read(encoding, ObjectPointer(v.bytes), Key.AbsoluteMinimum, node.ordering,
              s"leftmost child of tier $tier node ${node.pointer.id}").flatMap:
              case None => Future.successful(List((tier, node)))
              case Some(down) => leftmostNodes(encoding, tier - 1, down).map((tier, node) :: _)

    def walkTier(encoding: NodeEncoding, tier: Int, node: ListNode): Future[Unit] =
      visited += 1
      Future.delegate(fn(tier, node.pointer)).recover:
        case err => logger.error(s"Failure in TKVL foreachNode: $err", err)
      .flatMap: _ =>
        node.link match
          case None => Future.unit
          case Some(link) =>
            read(encoding, link.pointer, link.minimum, node.ordering,
              s"right of tier $tier node ${node.pointer.id}").flatMap:
              case None => Future.unit
              case Some(right) => walkTier(encoding, tier, right)

    def walkTiers(encoding: NodeEncoding, tiers: List[(Int, ListNode)]): Future[Unit] =
      tiers match
        case Nil => Future.unit
        case (tier, node) :: rest => walkTier(encoding, tier, node).flatMap(_ => walkTiers(encoding, rest))

    rootManager.readStoredRoot().flatMap: stored =>
      stored.orootObject match
        case None => Future.successful(NodeWalk(0, complete = true))
        case Some(rootPointer) =>
          val encoding = NodeEncoding(stored.kind)
          read(encoding, rootPointer, Key.AbsoluteMinimum, stored.ordering, s"root node ${rootPointer.id}").flatMap:
            case None => Future.successful(NodeWalk(visited, complete))
            case Some(root) =>
              for
                tiers <- leftmostNodes(encoding, stored.tier, root)
                _ <- walkTiers(encoding, tiers)
              yield
                NodeWalk(visited, complete)

  /** Reads the node `link` points to, the right neighbour of `node`, with the reader `node` was read with. `label`
    * names the walk, for diagnostics. */
  private def readRight(node: ListNode, link: NodeLink, label: String): Future[ListNode] =
    encodingFor(node).read(node.reader, link.pointer, link.minimum, node.ordering,
      s"$label() TKVL node ${node.pointer.id}. Minimum: ${node.minimum}.")

  def set(key: Key,
          value: Value,
          requirement: PutRequirement = PutRequirement.Checked)
         (using t: Transaction): Future[Unit] =
    prepareUpdates(List(BatchOp.Put(key, value, requirement)))

  def delete(key: Key)(using t: Transaction): Future[Unit] =
    prepareUpdates(List(BatchOp.Remove(key)))

  /** `set` on a KeyValue-object tree, with the update of the tier-0 node holding `key` also requiring that node's
    * revision as read. That pins the transaction (see `Pins`) where the key requirement alone would not, as for the
    * insert of an absent key, at the cost of serializing every writer of the node. An empty tree gets its initial
    * node, whose root update is a pin of its own.
    */
  def setPinned(key: Key, value: Value, requirement: PutRequirement)(using t: Transaction): Future[Unit] =
    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] =
      SplitFinalizationAction.addToTransaction(rootManager, 1, newMinimum, newNode, t)
      Future.unit

    containingNode(key, write = true).flatMap:
      case None => writeRoot.createInitialNode(Map(key -> value))
      case Some(node) =>
        for
          alloc <- writeRoot.getAllocatorForTier(0)
          maxNodeSize <- writeRoot.getMaxNodeSize(0)
          _ <- KeyValueListNode.insert(TieredKeyValueList.kvNode(node), node.ordering, key, value, maxNodeSize, alloc,
                 onSplit, requirement, pinned = true)
        yield ()

  /** Applies `ops`, at most one per key, to the tree in `t`. Each tier-0 node is updated once, so any number of keys
    * sharing a node can change together. The ops are split among the down pointers of each node on the way down and
    * the subtrees are descended in parallel, then each tier-0 node's ops are applied by `ListBatch`. A failure once an
    * earlier node is staged aborts `t`.
    *
    * An empty tree (no root node) is planned by `ListBatch.planEmptyTree`, keeping every requirement: a revision
    * requirement fails with `KeyNotAtRevision`; puts create the initial node, which commits only if the tree is still
    * empty and so holds every requirement of absence; a batch without puts that requires keys absent requires the tree
    * to stay empty (`RootManager.prepareRequireEmpty`). If the tree has a root node by then, the batch starts over,
    * at most `RootManager.MaxRootRereads` times.
    */
  private[tkvl] def prepareUpdates(ops: List[BatchOp])(using t: Transaction): Future[Unit] =
    prepareUpdatesHoldingEmpty(ops).map(_ => ())

  /** `prepareUpdates`, yielding true when the batch found the tree empty and staged a write that holds it empty at
    * commit: `createInitialNode` (puts) or `prepareRequireEmpty` (absence requirements without puts). Every key is
    * then held absent until the transaction resolves, so a caller need not stage another emptiness check (which, for
    * a root manager whose shared check falls back to `prepareRequireEmpty`, would update the host a second time)
    */
  private[tkvl] def prepareUpdatesHoldingEmpty(ops: List[BatchOp])(using t: Transaction): Future[Boolean] =
    prepareUpdatesReadingNodes(ops).map(_._1)

  /** `prepareUpdates`, yielding true when the batch held the tree empty (see `prepareUpdatesHoldingEmpty`) and the
    * tier-0 nodes it read: the nodes it updated, left to right, then every other tier-0 node read on the way, which
    * includes the node of a conditional put its node declined. None were read on a tree found empty
    */
  private[tkvl] def prepareUpdatesReadingNodes(ops: List[BatchOp])
                                              (using t: Transaction): Future[(Boolean, List[ListNode])] =

    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] =
      SplitFinalizationAction.addToTransaction(rootManager, 1, newMinimum, newNode, t)
      Future.unit

    def onJoin(delMinimum: Key, delNode: ObjectPointer): Future[Unit] =
      JoinFinalizationAction.addToTransaction(rootManager, 1, delMinimum, delNode, t)
      Future.unit

    def empty(rereads: Int): Future[(Boolean, List[ListNode])] =
      import ListBatch.EmptyTreePlan
      writeRoot.getRoot().flatMap: root =>
        ListBatch.planEmptyTree(root.kind, ops) match
          case EmptyTreePlan.Fail(err: KeyNotAtRevision) => t.abortAndThrow(err)
          case EmptyTreePlan.Fail(err) => Future.failed(err)
          case EmptyTreePlan.CreateInitialNode(contents) => writeRoot.createInitialNode(contents).map(_ => (true, Nil))
          case EmptyTreePlan.Unchanged => Future.successful((false, Nil))
          case EmptyTreePlan.RequireEmpty =>
            writeRoot.prepareRequireEmpty().flatMap:
              case true => Future.successful((true, Nil))
              case false =>
                if rereads < RootManager.MaxRootRereads then
                  run(rereads + 1)
                else
                  t.abortAndThrow(new Exception("TKVL tree kept gaining a root node while read as empty"))

    // Every read of the batch. A racing join can delete a node read along the way, which fails the read with
    // InvalidObject. Nothing is staged yet, so the batch restarts from the root. Nothing is staged by any attempt,
    // so all of them run within the safety net (see `navigate`).
    def locateTargets(cache: TierCache,
                      getRoot: () => Future[(Int, KeyOrdering, Option[ListNode])],
                      restarts: Int): Future[Option[(List[ListBatch.Target], List[ListNode])]] =
      getRoot().flatMap: (tier, ordering, oroot) =>
        oroot match
          case None => Future.successful(None)
          case Some(root) =>
            val fetched = for
              located <- locate(tier, root, BatchOp.sorted(ops, ordering), cache)
              _ = if located.unplaced.nonEmpty then throw new BrokenTree()
              targets <- ListBatch.withJoinSources(client, located.assigned(ordering), located.read)
            yield
              Some((targets, located.read.values.toList))
            fetched.recoverWith:
              case _: InvalidObject if restarts < MaxJoinRaceRestarts => locateTargets(cache, getRoot, restarts + 1)

    // `rereads`: how many times the tree was read as empty and then found to have a root node
    def run(rereads: Int): Future[(Boolean, List[ListNode])] =
      navigate(write = true)((cache, getRoot) => locateTargets(cache, getRoot, 0)).flatMap:
        case None => empty(rereads)
        case Some((targets, read)) =>
          for
            alloc <- writeRoot.getAllocatorForTier(0)
            maxNodeSize <- writeRoot.getMaxNodeSize(0)
            emptied <- ListBatch.stage(targets, maxNodeSize, alloc, onSplit, onJoin)
          yield
            emptied.foreach(node => prepareEmptyNodeRemoval(rootManager, 0, node))
            val updated = targets.map(_.node)
            val updatedIds = updated.iterator.map(_.pointer.id).toSet
            (false, updated ++ read.filterNot(n => updatedIds.contains(n.pointer.id)))

    if ops.isEmpty then
      Future.successful((false, Nil))
    else
      run(0)

  /** Finds the tier-0 node holding each of `ops`, ascending and all at or above `node`'s minimum, descending from
    * `node` on `tier`. On an upper tier, each op goes to the greatest entry at or below its key and each entry's ops
    * descend in parallel. A child that cannot be read, or below which some ops cannot be placed, hands those ops to
    * the entry to its left, as `descend` falls back to the next candidate; ops with no entry left to try are returned
    * unplaced. On tier 0, `ListBatch.assign` scans right from the node.
    *
    * Upper-tier nodes come from `cache` when present. `node` is evicted from it as `descend` evicts a stale parent:
    * when the child an entry names does not hold the greatest of the entry's ops, or cannot be read.
    */
  private def locate(tier: Int, node: ListNode, ops: List[BatchOp], cache: TierCache): Future[Located] =
    if tier == 0 then
      ListBatch.assign(client, node, ops).map: (assigned, read) =>
        Located(assigned, read.iterator.map(n => n.pointer.id -> n).toMap, Nil)
    else
      val encoding = encodingFor(node)
      val ordering = node.ordering
      val entries = node.entries.map((k, v) => k -> ObjectPointer(v.bytes)).toIndexedSeq

      // Candidates for one entry's ops: the entry, then every entry to its left, as `descend` tries them. Only the
      // first, the entry the ops belong to, is expected to hold them.
      def viaCandidates(candidates: List[(Key, ObjectPointer)],
                        ops: List[BatchOp],
                        blacklist: Set[ObjectId],
                        first: Boolean): Future[Located] = candidates match
        case Nil => Future.successful(Located(Nil, Map(), ops))
        case (minimum, pointer) :: rest =>
          fetchNode(client, encoding, ordering, tier - 1, minimum, pointer, blacklist, cache).flatMap:
            case Left(bl) =>
              if !blacklist.contains(pointer.id) then
                cache.stale(tier, node)
              viaCandidates(rest, ops, bl, false)
            case Right(child) =>
              if first && !child.keyInRange(ops.last.key) then
                cache.stale(tier, node)
              locate(tier - 1, child, ops, cache).flatMap: located =>
                if located.unplaced.isEmpty then
                  Future.successful(located)
                else
                  viaCandidates(rest, located.unplaced, blacklist + child.pointer.id, false)
                    .map(located.copy(unplaced = Nil).merge)

      // The index of the greatest entry at or below each op's key, or -1 for none
      def entryIndex(key: Key): Int = entries.lastIndexWhere(e => ordering.compare(e._1, key) <= 0)

      val groups = ops.groupBy(op => entryIndex(op.key)).toList
      val unplaced = groups.collect { case (-1, gops) => gops }.flatten

      Future.traverse(groups.filter(_._1 >= 0)): (index, gops) =>
        viaCandidates(entries.take(index + 1).reverse.toList, BatchOp.sorted(gops, ordering), Set(), true)
      .map(_.foldLeft(Located(Nil, Map(), unplaced))((a, b) => a.merge(b)))

  /** Descends to the tier-0 node containing `key` and hands it to `del`.
   *
   *  The descent goes through the cached upper tiers, within the safety net (see `navigate`). `del` is not retried
   *  by the safety net, since it stages the delete.
   *
   *  Deleting a node's last key joins it with its right neighbour, which `del` reads. If a racing
   *  join already absorbed that neighbour, the containing node was read before the join and the
   *  read fails with InvalidObject. `del` adds nothing to the transaction before that read, so
   *  the delete restarts from a fresh root.
   */
  def deleteFromContainingNode(key: Key, del: ListNode => Future[Unit]): Future[Unit] =

    def attempt(restarts: Int): Future[Unit] =
      containingNode(key, write = true).flatMap:
        case None => Future.unit
        case Some(node) =>
          del(node).recoverWith:
            case _: InvalidObject if restarts < MaxJoinRaceRestarts => attempt(restarts + 1)

    attempt(0)

  /** Deletes every node of the tree, then updates the root to an empty tree. `deleteDataList` deletes the tier-0
    * list starting at the leftmost tier-0 node it is handed, which lets a facade visit each entry in its own
    * terms. Upper tiers are deleted through the tree's encoding. Every node is read fresh, never from the cache.
    * The root update names the root the deletion started from; if the root changed meanwhile (a growth or reduction
    * committed), it fails with `RootChanged` and the deletion starts over from a fresh read of the root: nodes already
    * deleted read as proven deleted and are skipped. Only a `RootChanged` raised while staging restarts the deletion;
    * a root change committed between staging and commit fails the commit, and the caller may run `deleteTree` again.
    */
  def deleteTree(deleteDataList: ListNode => Future[Unit]): Future[Unit] =

    def readOptional(encoding: NodeEncoding, reader: ObjectReader, pointer: ObjectPointer,
                     ordering: KeyOrdering): Future[Option[ListNode]] =
      Future.delegate(encoding.read(reader, pointer, Key.AbsoluteMinimum, ordering, "")).map(Some(_)).recover:
        // Only a proven deletion: taking a node that failed to read otherwise as gone would leak the tiers below it
        case e: InvalidObject if e.provesDeletion => None

    def fetchRootNodes(encoding: NodeEncoding, path: List[(Int, ListNode)]): Future[List[(Int, ListNode)]] =
      val (tier, node) = path.head
      if tier == 0 then
        Future.successful(path)
      else
        node.get(Key.AbsoluteMinimum) match
          case None => Future.successful(path)
          case Some(v) =>
            readOptional(encoding, node.reader, ObjectPointer(v.bytes), node.ordering).flatMap:
              case None => Future.successful(path)
              case Some(downNode) =>
                val nextTierDown = tier - 1
                fetchRootNodes(encoding, (nextTierDown, downNode) :: path)

    def rdelete(encoding: NodeEncoding, path: List[(Int, ListNode)]): Future[Unit] =
      if path.isEmpty then
        Future.unit
      else
        val (tier, node) = path.head

        val fdelete =
          if tier == 0 then
            deleteDataList(node)
          else
            encoding.deleteList(client, NodeLink(Key.AbsoluteMinimum, node.pointer), node.ordering, None,
              Some(node.reader))

        for
          _ <- fdelete
          _ <- rdelete(encoding, path.tail)
        yield
          ()

    def clearRoot(from: RootId): Future[Unit] =
      val tx = client.newTransaction()
      for
        _ <- writeRoot.prepareRootUpdate(from, 0, None)(using tx)
        _ <- tx.commit()
        _ = rootManager.cache.clear()
      yield
        ()

    // The root node reads as deleted: a restart after a race with a reduction can find the stored root naming a node
    // the first pass deleted. A root still stored is cleared; none (a gone host) needs nothing.
    def clearStaleRoot(): Future[Unit] =
      writeRoot.readStoredRoot().flatMap: stored =>
        if stored.orootObject.isDefined then
          clearRoot(RootId(stored.tier, stored.orootObject)).recoverWith:
            case _: RootChanged => deleteFromRoot()
        else
          Future.unit

    def deleteFromRoot(): Future[Unit] =
      writeRoot.getFreshRootNode().flatMap:
        case (_, _, None) => clearStaleRoot()
        case (tier, _, Some(node)) =>
          val encoding = encodingFor(node)
          val deleted =
            for
              path <- fetchRootNodes(encoding, List((tier, node)))
              _ <- rdelete(encoding, path)
              // The cached root, and any upper-tier nodes cached during the deletion, name deleted nodes
              _ <- clearRoot(RootId(tier, Some(node.pointer)))
            yield
              ()
          deleted.recoverWith:
            case _: RootChanged => deleteFromRoot()

    deleteFromRoot()

  /** See `TieredKeyValueList.splitTree`. It writes the upper-tier nodes on its path, so it reads them fresh. Once the
    * split commits, this instance's cached upper tiers would route lookups of the moved keys into the new tree, so
    * the cache is suspended until `t` resolves, whatever its outcome, and is then cleared. A callback on `t.result`
    * cannot simply clear it: callbacks registered later, such as those of `t.commit()`, may run first, and this
    * method's own reads cache the pre-split root. Suspension also hides what was cached before the call, so no
    * separate clear on entry is needed.
    */
  def splitTree(splitAtKey: Key, inclusive: Boolean = false)
               (using t: Transaction): Future[Root] =

    rootManager.cache.suspendUntil(t.result)

    // Nodes above tier 0 on the descent path need not hold splitAtKey, since navigation between
    // tiers is not consistent, so each split first scans right to the node that does.
    def splitContaining(encoding: NodeEncoding,
                        node: ListNode,
                        odown: Option[ObjectPointer],
                        alloc: ObjectAllocator,
                        maxNodeSize: Int): Future[NodeLink] =
      scanToContainingNode(client, encoding, node, splitAtKey).flatMap: containing =>
        encoding.splitAt(containing, splitAtKey, inclusive, maxNodeSize, odown, alloc)

    def rinsert(encoding: NodeEncoding,
                tier: Int,
                rpath: List[ListNode],
                downPointer: ObjectPointer): Future[ObjectPointer] =
      if rpath.isEmpty then
        Future.successful(downPointer)
      else
        val odown = if tier > 0 then Some(downPointer) else None
        for
          alloc <- writeRoot.getAllocatorForTier(tier)
          maxNodeSize <- writeRoot.getMaxNodeSize(tier)
          down <- splitContaining(encoding, rpath.head, odown, alloc, maxNodeSize)
          kvp <- rinsert(encoding, tier + 1, rpath.tail, down.pointer)
        yield
          kvp

    // Returns the new tree's tier along with its root. The path has one node per tier, and it
    // can be a tier shorter than `tier` if a tier reduction raced the descent.
    def nonEmpty(encoding: NodeEncoding,
                 tier: Int,
                 ordering: KeyOrdering,
                 root: ListNode): Future[(Int, ObjectPointer)] =
      for
        e <- fetchContainingNodePath(client, tier, 0, ordering, splitAtKey, root, Set())

        rpath = e match
          case Left(_) => throw new BrokenTree()
          case Right(p) => p

        // There will always be a tier0 entry, split that then recurse through
        // the full path
        alloc <- writeRoot.getAllocatorForTier(0)
        maxNodeSize <- writeRoot.getMaxNodeSize(0)

        down <- splitContaining(encoding, rpath.head, None, alloc, maxNodeSize)

        kvp <- rinsert(encoding, 1, rpath.tail, down.pointer)
      yield
        (rpath.length - 1, kvp)

    for
      oldRoot <- writeRoot.getRoot()
      encoding = NodeEncoding(oldRoot.kind)
      (tier, ordering, oroot) <- writeRoot.getFreshRootNode()
      (newTier, ptr) <- oroot match
        case Some(root) => nonEmpty(encoding, tier, ordering, root)
        case None =>
          for
            _ <- writeRoot.createInitialNode(Map())
            alloc <- writeRoot.getAllocatorForTier(0)
            ptr <- encoding.allocate(alloc, ordering, Map[Key, Value]())
          yield
            (tier, ptr)
    yield
      Root(newTier, ordering, Some(ptr), oldRoot.nodeAllocator, oldRoot.kind)

object TierEngine:

  /** Where a batch's ops landed: the tier-0 nodes holding them, every tier-0 node read and the ops that could not be
    * placed. Stale upper tiers can lead two groups of ops to the same tier-0 node, so `assigned` merges them.
    */
  private final case class Located(found: List[ListBatch.Assigned],
                                   read: Map[ObjectId, ListNode],
                                   unplaced: List[BatchOp]):

    def merge(other: Located): Located =
      Located(found ++ other.found, read ++ other.read, unplaced ++ other.unplaced)

    /** One entry per node, left to right, the first read of a node kept */
    def assigned(ordering: KeyOrdering): List[ListBatch.Assigned] =
      found.groupBy(_.node.pointer.id).values.toList
        .map(as => ListBatch.Assigned(as.head.node, BatchOp.sorted(as.flatMap(_.ops), ordering)))
        .sortWith((a, b) => ordering.compare(a.node.minimum, b.node.minimum) < 0)

  /** Registers a `TailRemovalFinalizationAction` for an empty `node` that is not the head of its tier (a tier's head
    * has the absolute minimum and is never removed), to remove it from its list. `tier` is `node`'s own. Call after
    * the delete that emptied it is staged. The action does nothing if the node is no longer empty by then.
    */
  private[tkvl] def prepareEmptyNodeRemoval(rootManager: RootManager, tier: Int, node: ListNode)
                                           (using tx: Transaction): Unit =
    if node.ordering.compare(node.minimum, Key.AbsoluteMinimum) != 0 then
      TailRemovalFinalizationAction.addToTransaction(rootManager, tier + 1, node.minimum, node.pointer, tx)

  /** The encoding of the tree `node` belongs to */
  private[tkvl] def encodingFor(node: ListNode): NodeEncoding = NodeEncoding(TreeKind.of(node.pointer))

  /** How many times a traversal restarts after reading a node that a racing join deleted.
   *
   *  A restart only fails again if yet another join races it, so exhausting this means the
   *  tree really does point at a deleted node.
   */
  private[tkvl] val MaxJoinRaceRestarts = 10

  /*
   Returns Left if the tree is broken or Right with the node on targetTier whose range holds target.

   Upper-tier nodes below currentNode come from `cache` when present, and stale ones are evicted from it (see
   descend). The finalization actions pass no cache, and so read every node fresh.

   With linksTo, which names a node on targetTier whose minimum is target, this instead finds the node on
   targetTier immediately to its left. See fetchPredecessor.

   With lookupOnly (a lookup of target alone, targetTier 0) tier-0 nodes are read partially, holding at most target
   (NodeEncoding.readForKey). Root reads, upper-tier reads and restart refreshes stay full reads.
   */
  private[tkvl] def fetchContainingNode(reader: ObjectReader,
                                        currentTier: Int,
                                        targetTier: Int,
                                        ordering: KeyOrdering,
                                        target: Key,
                                        currentNode: ListNode,
                                        initialBlacklist: Set[ObjectId],
                                        reversePath: List[ListNode] = Nil,
                                        linksTo: Option[ObjectId] = None,
                                        cache: TierCache = NoCache,
                                        lookupOnly: Boolean = false): Future[Either[Set[ObjectId], ListNode]] =
    given ExecutionContext = reader.client.clientContext

    fetchContainingNodePath(reader, currentTier, targetTier, ordering, target,
      currentNode, initialBlacklist, reversePath, linksTo, cache, lookupOnly).map:
      case Left(l) => Left(l)
      case Right(rpath) => Right(rpath.head)

  /*
   Returns Left if the tree is broken or Right with a list of nodes for each
   tier in the path down to the requested node in reverse order. The top of
   the tree will be the last node in the list

   A join deletes the right-hand node in the same transaction that rewrites the left node's
   right pointer, so a right scan that read the left node just before the join reads a deleted
   node and fails with InvalidObject. Upper-tier reads are already tolerant of this (fetchNode
   blacklists them), so any InvalidObject here comes from the target-tier scan. currentNode is
   the leftmost node of its tier, which a join never deletes, so refreshing it and descending
   again sees the list as the join left it. See fetchContainingNode for `cache`.

   Tier reduction does delete the root, though, so the refresh fails if one ran after the caller
   read it. The deleted root held only its AbsoluteMinimum child, which became the new root, so
   the restart descends from that child one tier down instead. See fetchContainingNode for `lookupOnly`.
   */
  private[tkvl] def fetchContainingNodePath(reader: ObjectReader,
                                            currentTier: Int,
                                            targetTier: Int,
                                            ordering: KeyOrdering,
                                            target: Key,
                                            currentNode: ListNode,
                                            initialBlacklist: Set[ObjectId],
                                            reversePath: List[ListNode] = Nil,
                                            linksTo: Option[ObjectId] = None,
                                            cache: TierCache = NoCache,
                                            lookupOnly: Boolean = false): Future[Either[Set[ObjectId], List[ListNode]]] =

    given ExecutionContext = reader.client.clientContext

    def leftmostChild(encoding: NodeEncoding, stale: ListNode): Future[ListNode] =
      stale.get(Key.AbsoluteMinimum) match
        case None => Future.failed(new BrokenTree())
        case Some(v) =>
          encoding.read(reader, ObjectPointer(v.bytes), Key.AbsoluteMinimum, ordering,
            s"TKVL restart below deleted root ${stale.pointer.id}")

    def refresh(encoding: NodeEncoding, node: ListNode): Future[ListNode] =
      encoding.read(reader, node.pointer, node.minimum, ordering,
        s"Refresh TKVL node ${node.pointer.id}. Minimum: ${node.minimum}")

    def attempt(encoding: NodeEncoding,
                tier: Int,
                start: ListNode,
                restarts: Int): Future[Either[Set[ObjectId], List[ListNode]]] =
      descend(reader, encoding, tier, targetTier, ordering, target, start, initialBlacklist, reversePath, linksTo,
        cache, lookupOnly).recoverWith:
        case _: InvalidObject if restarts < MaxJoinRaceRestarts =>
          refresh(encoding, start).map(n => (tier, n)).recoverWith:
            case _: InvalidObject if tier > targetTier => leftmostChild(encoding, start).map(n => (tier - 1, n))
          .flatMap((t, n) => attempt(encoding, t, n, restarts + 1))

    Future.delegate(attempt(encodingFor(currentNode), currentTier, currentNode, 0))

  /** Scans right from `node` to the node of its tier whose range holds `target`, or the last node of the tier.
    * Fails with `BelowMinimumError` if `target` is below `node`'s range. With `lookupOnly` the nodes scanned are read
    * partially, for `target` alone (`NodeEncoding.readForKey`); only a tier-0 scan for a lookup may pass it.
    */
  private[tkvl] def scanToContainingNode(reader: ObjectReader,
                                         encoding: NodeEncoding,
                                         node: ListNode,
                                         target: Key,
                                         lookupOnly: Boolean = false): Future[ListNode] =
    given ExecutionContext = reader.client.clientContext

    def scan(n: ListNode): Future[ListNode] = n.link match
      case None => Future.successful(n)
      case Some(right) =>
        if n.keyInRange(target) then
          Future.successful(n)
        else
          val comment = s"Scanning right TKVL node ${right.pointer.id}. Minimum: ${right.minimum}. target: $target"
          val next =
            if lookupOnly then encoding.readForKey(reader, right.pointer, right.minimum, n.ordering, target, comment)
            else encoding.read(reader, right.pointer, right.minimum, n.ordering, comment)
          next.flatMap(scan)

    // exit immediately if the requested key is below the minimum range
    if node.ordering.compare(target, node.minimum) < 0 then
      Future.failed(new BelowMinimumError(node.minimum, target))
    else
      scan(node)

  /** Scans right from `node`, whose minimum must be below `target`, for the node whose link points at `linkedId`.
    * `target` is that linked node's minimum. Returns the node that links to it or, when nothing in the scanned range
    * does (it was already unlinked), the last node scanned.
    */
  private def scanToLinkingNode(reader: ObjectReader,
                                encoding: NodeEncoding,
                                node: ListNode,
                                target: Key,
                                linkedId: ObjectId): Future[ListNode] =
    given ExecutionContext = reader.client.clientContext

    def scan(n: ListNode): Future[ListNode] = n.link match
      case Some(right) if right.pointer.id != linkedId && n.ordering.compare(right.minimum, target) < 0 =>
        encoding.read(reader, right.pointer, right.minimum, n.ordering,
          s"Scanning right TKVL node ${right.pointer.id} for the node linking to $linkedId").flatMap(scan)
      case _ => Future.successful(n)

    scan(node)

  /** The node on `nodeTier` whose link points at `linkedNode`, whose minimum is `linkedMinimum`. None if no node links
    * to it, as when it is the head of its tier or was already unlinked. Left if the search ran out of candidates in the
    * tiers above, as when racing joins deleted the nodes it was following, and the caller has to look from the head of
    * `nodeTier` instead.
    *
    * Descends through the tiers above `nodeTier` like a lookup of `linkedMinimum`, except that it takes the entry
    * strictly below `linkedMinimum`, so the work is a descent plus a short scan right instead of a walk of the tier.
    */
  private[tkvl] def fetchPredecessor(reader: ObjectReader,
                                     rootTier: Int,
                                     nodeTier: Int,
                                     ordering: KeyOrdering,
                                     linkedMinimum: Key,
                                     linkedNode: ObjectId,
                                     rootNode: ListNode): Future[Either[Set[ObjectId], Option[ListNode]]] =
    given ExecutionContext = reader.client.clientContext

    fetchContainingNode(reader, rootTier, nodeTier, ordering, linkedMinimum, rootNode, Set(),
      linksTo = Some(linkedNode)).map:
      case Left(l) => Left(l)
      case Right(n) => Right(n.link.filter(_.pointer.id == linkedNode).map(_ => n))

  /** Descends from `currentNode` on `currentTier` to targetTier, trying the entries at or below `target` from the
    * greatest down (see fetchContainingNode). Each child on tier >= 1 comes from `cache` when present and is put in it
    * when read.
    *
    * Stepping from a parent P to the child its greatest such entry names, a child whose range does not hold `target`
    * means P is behind a split, and a child that cannot be read means P points at a node a join deleted. Either way P
    * is evicted from `cache` (dropping the cached root, if P is the root node) and the descent carries on as without
    * a cache: a scan right on targetTier, or the next candidate. A child of a later candidate is not expected to hold
    * `target`, so only a failed read of it evicts P. A read that times out fails the descent at once and evicts
    * nothing: only a reader with a limit sees one. A predecessor search (linksTo) skips the range check, since it
    * deliberately descends to the left of `target`.
    */
  private def descend(reader: ObjectReader,
                      encoding: NodeEncoding,
                      currentTier: Int,
                      targetTier: Int,
                      ordering: KeyOrdering,
                      target: Key,
                      currentNode: ListNode,
                      initialBlacklist: Set[ObjectId],
                      reversePath: List[ListNode],
                      linksTo: Option[ObjectId],
                      cache: TierCache,
                      lookupOnly: Boolean): Future[Either[Set[ObjectId], List[ListNode]]] = {

    given ExecutionContext = reader.client.clientContext

    if (currentTier == targetTier) {
      // Once we're on the right tier, we can rely on consistent right pointers to scan to the
      // containing node
      val fscan = linksTo match
        case None => scanToContainingNode(reader, encoding, currentNode, target, lookupOnly && targetTier == 0)
        case Some(id) => scanToLinkingNode(reader, encoding, currentNode, target, id)
      fscan.map(n => Right(n :: reversePath))
    } else {

      val p = Promise[Either[Set[ObjectId], List[ListNode]]]()

      def rtry(candidates: List[(Key, ObjectPointer)], blacklist: Set[ObjectId], first: Boolean): Unit = {
        if (candidates.isEmpty) {
          p.success(Left(blacklist + currentNode.pointer.id))
        } else {
          val (minimum, pointer) = candidates.head
          val forKey = if lookupOnly && currentTier - 1 == 0 then Some(target) else None
          fetchNode(reader, encoding, ordering, currentTier - 1, minimum, pointer, blacklist, cache, forKey) onComplete {
            // The other candidates' reads would most likely time out as well, one after another
            case Failure(err) => p.failure(err)
            case Success(Left(blklst)) =>
              if !blacklist.contains(pointer.id) then
                cache.stale(currentTier, currentNode)
              rtry(candidates.tail, blklst, false)
            case Success(Right(next)) =>
              if first && linksTo.isEmpty && !next.keyInRange(target) then
                cache.stale(currentTier, currentNode)
              descend(reader, encoding, currentTier-1, targetTier, ordering, target,
                next, blacklist, currentNode :: reversePath, linksTo, cache, lookupOnly).onComplete {
                case Failure(err) => p.failure(err)
                // `next` holds nothing to descend into, as when joins removed its first entries but left its
                // minimum. Fall back to the next candidate to the left: the scan right from below it reaches the
                // target, since navigation within a tier is consistent.
                case Success(Left(blklst)) => rtry(candidates.tail, blklst + next.pointer.id, false)
                case Success(Right(rpath)) => p.success(Right(rpath))
              }
          }
        }
      }

      // A predecessor search excludes target's own entry so the greatest candidate lies strictly to its left
      val initialCandidates = currentNode.entries.iterator.
        filter(t => if linksTo.isDefined then ordering.compare(t._1, target) < 0 else ordering.compare(t._1, target) <= 0).
        map(t => t._1 -> ObjectPointer(t._2.bytes)).
        filter(t => !initialBlacklist.contains(t._2.id)).
        toList.
        sortWith((l, r) => ordering.compare(l._1, r._1) < 0).
        reverse

      rtry(initialCandidates, initialBlacklist, true)

      p.future
    }

  }

  /** The node `pointer` names, on `tier`, or Left with it added to `blacklist` if it is blacklisted or cannot be read.
    * A read that times out fails the result instead: it says nothing about the node.
    * On tier >= 1 a node in `cache` is returned without a read, and a node read is put in it unless the cache was
    * cleared during the read. With `forKey` (tier 0 only) the node is read partially, for that key alone
    * (`NodeEncoding.readForKey`), and is not offered to `cache`.
    */
  private def fetchNode(reader: ObjectReader,
                        encoding: NodeEncoding,
                        ordering: KeyOrdering,
                        tier: Int,
                        minimum: Key,
                        pointer: ObjectPointer,
                        blacklist: Set[ObjectId],
                        cache: TierCache,
                        forKey: Option[Key] = None): Future[Either[Set[ObjectId], ListNode]] = {

    given ExecutionContext = reader.client.clientContext

    if (blacklist.contains(pointer.id)) {
      Future.successful(Left(blacklist))
    } else {
      val cached = if tier >= 1 then cache.node(tier, pointer.id) else None
      cached match
        case Some(node) => Future.successful(Right(node))
        case None =>
          val p = Promise[Either[Set[ObjectId], ListNode]]()
          // Captured before the read, so a node read across a clear() is not put back
          val generation = cache.generation

          val comment = s"TKVL read of tier $tier, key: $minimum"
          val read = forKey match
            case Some(key) => Future.delegate(encoding.readForKey(reader, pointer, minimum, ordering, key, comment))
            case None => Future.delegate(encoding.read(reader, pointer, minimum, ordering, comment))
          read onComplete {
            case Failure(err: ReadTimeout) => p.failure(err)
            case Failure(_) => p.success(Left(blacklist + pointer.id))
            case Success(node) =>
              if forKey.isEmpty then
                cache.put(tier, node, generation)
              p.success(Right(node))
          }

          p.future
    }
  }

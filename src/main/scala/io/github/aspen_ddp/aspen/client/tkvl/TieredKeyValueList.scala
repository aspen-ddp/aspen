package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{Delete, Key, KeyOrdering, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future}

class TieredKeyValueList(val client: AspenClient,
                         val rootManager: RootManager) extends Logging {

  given ExecutionContext = client.clientContext

  import TieredKeyValueList._

  private val engine = new TierEngine(client, rootManager)

  /** The `maxNodeSize` of the tree's leaf (tier 0) nodes */
  def leafNodeSize: Future[Int] =
    given ExecutionContext = client.clientContext
    rootManager.getRoot().map(_.nodeAllocator.maxNodeSize(0))

  /** Reads the tier-0 node for `key` alone (a partial read, see `NodeEncoding.readForKey`) */
  def get(key: Key): Future[Option[ValueState]] =
    engine.lookupNode(key).map(_.flatMap(node => kvNode(node).contents.get(key)))

  def getContainingNode(key: Key): Future[Option[TieredKeyValueListNode]] =
    engine.getContainingNode(key).map(_.map(node => new TieredKeyValueListNode(this, kvNode(node))))
  
  def deleteTree(odeleteKVPair: Option[(Key, ValueState) => Future[Unit]]): Future[Unit] =
    engine.deleteTree: node =>
      val kvlp = KeyValueListPointer(Key.AbsoluteMinimum, kvNode(node).pointer)
      KeyValueListNode.deleteList(client, kvlp, node.ordering, odeleteKVPair, Some(node.reader))

  /**
   * Splits the tree into two trees at the supplied key. All keys comparing
   * less than splitAtKey will remain in the original tree, the rest will be
   * moved to a new tree of the same depth as the original. The resulting
   * Root object will be the root of the new tree. If the inclusive parameter
   * is set to true, the key exactly matching splitAtKey will be kept in
   * the original tree. Otherwise it will wind up in the new tree. The
   * original tree keeps accepting keys at or above splitAtKey afterwards.
   *
   * The splitting operation is completed in a single transaction but note
   * that race conditions with outstanding split/join finalization actions
   * could cause errant content to appear in the original (left) tree.
   * Use with caution.
   *
   * WARNING: this instance's cache is cleared, but other long-lived
   * instances of this tree (in other clients, other processes, or other
   * instances in this process) may keep returning entries that moved to the
   * new tree until their caches are cleared (`rootManager.cache.clear()`).
   * Alternatively, trees that get split can be opened with `NoCache`.
   * Handling this is the caller's responsibility.
   */
  def splitTree(splitAtKey: Key, inclusive: Boolean = false)
               (using t: Transaction): Future[Root] =
    engine.splitTree(splitAtKey, inclusive)

  def set(key: Key,
          value: Value,
          requirement: PutRequirement = PutRequirement.Checked)
         (using t: Transaction): Future[Unit] =
    engine.set(key, value, requirement)

  def delete(key: Key)(using t: Transaction): Future[Unit] = engine.delete(key)

  /** `keys` by the tier-0 node each belongs to, reading no tier-0 node: for batching writes by the node they update. An
    * empty tree has one group, of no node. The answer comes from the upper tiers, cached where possible, so it can be
    * out of date: a key can be listed under a node that has since split or joined, never lost
    */
  private[aspen] def groupByNode(keys: List[Key]): Future[Map[Option[ObjectId], List[Key]]] = engine.groupByNode(keys)

  /** `delete`, reading only `key` of the node that holds it while the node is larger than `smallNode`. Such a node keeps
    * other entries, so the update is the one `delete` stages: the key's removal, requiring its revision as read. A
    * smaller node may be about to empty, which takes its entries and its neighbor's: `delete` reads it whole. The size
    * can be out of date, as can the node `delete` reads: removals that run together may leave a node empty with
    * nothing to unlink it, and only among small nodes. Stages nothing before the choice
    */
  private[aspen] def deleteByKeyRead(key: Key, smallNode: Int = SmallNode)(using t: Transaction): Future[Unit] =
    engine.keyNodeForWrite(key).map(_.map(kvNode)).flatMap:
      case Some(node) if node.reportedSize.exists(_.smallest > smallNode) =>
        node.contents.get(key).foreach: vs =>
          t.update(node.pointer, None, None, List(KeyValueUpdate.KeyRevision(key, vs.revision)), List(Delete(key)))
        Future.unit
      case _ => delete(key)

  /** `set`, with the update of the node holding `key` also requiring that node's revision as read. For transactions
    * that have no other pin (see `Pins`): the insert of an absent key carries only `DoesNotExist`, which a later
    * delete makes true again, while the node's revision changes with every write to it. Every writer of the node is
    * serialized, so this suits low-rate trees such as registries.
    */
  def prepareSetPinned(key: Key, value: Value, requirement: PutRequirement)(using t: Transaction): Future[Unit] =
    engine.setPinned(key, value, requirement)

  /** Inserts and deletes many keys in one transaction. Each node is updated once, so keys sharing a node can change
    * together, which `set` and `delete` on the same node in one transaction cannot. Deleting a key the tree does not
    * hold does nothing. Fails with `IllegalArgumentException`, before touching the transaction, if a key is inserted
    * twice or both inserted and deleted. A failure once part of the batch is staged aborts the transaction.
    *
    * Each key of `deletesAtRevision` is deleted only if the node read holds it at the given revision, under that
    * `KeyRevision`. Otherwise (a concurrent write changed or removed it since the caller read it) the transaction is
    * aborted with `KeyNotAtRevision`, so a caller that derived other writes from the key's value as it read it never
    * commits them against a different value.
    *
    * `requireAtRevision` and `requireAbsent` check keys without writing them: each requires, at commit, that its key
    * is still held at the given revision, or still absent. The requirement joins the update of the node holding the
    * key, alongside the batch's writes to that node, so unlike `prepareRequireRevisions` it may share nodes with the
    * batch's writes; a node holding only requirements gets a requirement-only update. A node read that already
    * contradicts one aborts the transaction with `KeyNotAtRevision` or `KeyNotAbsent`. A key may appear in only one of
    * the five lists. Requirements are no pin: a batch made only of them needs `replaySafe`. On an empty tree a key
    * required at a revision (an `AtRevision` insert, `deletesAtRevision`, `requireAtRevision`) fails with
    * `KeyNotAtRevision`, aborting the transaction; a key required absent is held by the creation of the initial node
    * from the batch's inserts, which commits only while the tree is still empty, or, with no inserts, by a
    * requirement-only check that the tree stays empty (`RootManager.prepareRequireEmpty`).
    *
    * `guardAtRevision` and `guardAbsent` are `prepareGuardKeys`, staged after the batch: shared, so concurrent
    * transactions guarding the same keys do not collide. A guard on a node the batch writes folds into that node's
    * update (`SharedKeyRevision` / `SharedDoesNotExist` with `WithinRange`, or checked against the `FullContentLock`
    * of a split and dropped); on a node it does not write, it is a `SharedKeyGuard`. A guarded key may not be
    * inserted, deleted or required by the batch (`IllegalArgumentException`, staging nothing). A guard on a node a
    * join of the batch deletes folds into that node's content lock. DataObject trees fail guards with
    * `UnsupportedRequirement` before staging anything. On an empty tree, a batch that creates the initial node (or,
    * without inserts, requires keys absent) holds the absent guards through that write, and stages no
    * `prepareGuardEmpty`; a batch that stages nothing there guards through `prepareGuardEmpty`.
    */
  def prepareUpdates(inserts: List[TKVLInsert],
                     deletes: List[Key],
                     deletesAtRevision: List[(Key, ObjectRevision)] = Nil,
                     requireAtRevision: List[(Key, ObjectRevision)] = Nil,
                     requireAbsent: List[Key] = Nil,
                     guardAtRevision: List[(Key, ObjectRevision)] = Nil,
                     guardAbsent: List[Key] = Nil)(using t: Transaction): Future[Unit] =
    Future.delegate:
      val guards = guardItems(guardAtRevision, guardAbsent)
      val ops = BatchOp.from(inserts, deletes, deletesAtRevision, requireAtRevision, requireAbsent,
        guards.map(_.key))
      if guards.isEmpty then
        engine.prepareUpdates(ops)
      else
        for
          _ <- requireKeyValueTree()
          heldEmpty <- engine.prepareUpdatesHoldingEmpty(ops)
          _ <- if heldEmpty then guardHeldEmpty(guards) else guard(guards, 0)
        yield ()

  /** `prepareUpdates(inserts, deletes)`, staging exactly what it stages, yielding one entry per insert's key: the
    * entry as the tier-0 node the batch read held it, or `None`. An insert whose `replaces` declines it is reported
    * too, from the node the batch read for its key. On a tree found empty every key is `None`. That a key was held
    * at the reported revision is required at commit only through the insert's own requirement (`Checked` by
    * default). KV trees only: a DataObject tree fails with `UnsupportedRequirement`, staging nothing.
    */
  def prepareUpdatesReporting(inserts: List[TKVLInsert], deletes: List[Key])
                             (using t: Transaction): Future[Map[Key, Option[ValueState]]] =
    Future.delegate:
      val ops = BatchOp.from(inserts, deletes)
      for
        _ <- requireKeyValueTree()
        (_, nodes) <- engine.prepareUpdatesReadingNodes(ops)
      yield
        inserts.iterator.map: ins =>
          ins.key -> nodes.find(_.keyInRange(ins.key)).flatMap(node => kvNode(node).contents.get(ins.key))
        .toMap

  /** Guards keys of the tree until the transaction resolves, writing nothing: each key held at its revision as given
    * (`atRevision`), or absent. Shared (`Transaction.guardKeys`): any number of transactions may guard the same keys
    * at once, and only a write of a guarded key, or of a node holding one, collides with them. Each containing node,
    * read fresh, gets one guard with `within` the tree's ordering, so a split or join that moves a key's range off
    * the node fails it. Fails with `KeyNotAtRevision` / `KeyNotAbsent`, aborting the transaction, if a node read
    * already contradicts a key. On an empty tree a key at a revision fails `KeyNotAtRevision`, and absent keys stage
    * `RootManager.prepareGuardEmpty`, which the first node's creation fails. The transaction may also update the
    * nodes (the guards fold into those updates when it is built), but must not insert or delete a guarded key. Not
    * a pin: a transaction made only of guards needs `replaySafe`. KV trees only: DataObject trees fail with
    * `UnsupportedRequirement`, staging nothing. A key named twice with different expectations throws
    * `IllegalArgumentException`.
    */
  def prepareGuardKeys(atRevision: List[(Key, ObjectRevision)], absent: List[Key])
                      (using t: Transaction): Future[Unit] =
    Future.delegate:
      val items = guardItems(atRevision, absent)
      if items.isEmpty then
        Future.unit
      else
        requireKeyValueTree().flatMap(_ => guard(items, 0))

  /** `t.guardKeys`, aborting the transaction if it refuses the guard (an item contradicting a guard the transaction
    * already staged on the object, or a lock of it): guards on other objects, or a batch, may be staged by then
    */
  private def stageGuard(pointer: KeyValueObjectPointer, within: Option[KeyOrdering], items: List[SharedKeyGuard.Item])
                        (using t: Transaction): Unit =
    try t.guardKeys(pointer, within, items)
    catch case err: ConflictingRequirements => t.abortAndThrow(err)

  private def requireKeyValueTree(): Future[Unit] =
    rootManager.getRoot().map: root =>
      if root.kind != TreeKind.KeyValueObjects then
        throw new UnsupportedRequirement(root.kind)

  /** Guards on a tree the batch found empty and holds empty until commit (its initial node's creation, or its
    * `prepareRequireEmpty`): every absent item is held already, and staging `prepareGuardEmpty` beside it would, for a
    * root manager keeping the default, update the host twice. A present item cannot hold on an empty tree.
    */
  private def guardHeldEmpty(items: List[SharedKeyGuard.Item])(using t: Transaction): Future[Unit] =
    items.collectFirst { case SharedKeyGuard.Item.Present(k, rev) => (k, rev) } match
      case Some((k, rev)) => t.abortAndThrow(KeyNotAtRevision(k, rev))
      case None => Future.unit

  /** Locates every item's tier-0 node and guards it there, or guards the empty tree. A tree read both empty and not
    * (a first node created between the descents) is read again, at most `MaxRootRereads` times
    */
  private def guard(items: List[SharedKeyGuard.Item], rereads: Int)(using t: Transaction): Future[Unit] =
    def again(): Future[Unit] =
      if rereads < RootManager.MaxRootRereads then
        guard(items, rereads + 1)
      else
        t.abortAndThrow(new Exception("TKVL tree kept gaining a root node while read as empty"))

    Future.sequence(items.map(i => engine.getContainingNodeForWrite(i.key))).flatMap: nodes =>
      if nodes.forall(_.isEmpty) then
        items.collectFirst { case SharedKeyGuard.Item.Present(k, rev) => (k, rev) } match
          case Some((k, rev)) => t.abortAndThrow(KeyNotAtRevision(k, rev))
          case None =>
            rootManager.forWrites.prepareGuardEmpty().flatMap: staged =>
              if staged then Future.unit else again()
      else if nodes.exists(_.isEmpty) then
        again()
      else
        val located = items.zip(nodes.map(on => kvNode(on.get)))
        located.foreach: (item, node) =>
          item match
            case SharedKeyGuard.Item.Present(k, rev) =>
              if !node.contents.get(k).exists(_.revision == rev) then
                t.abortAndThrow(KeyNotAtRevision(k, rev))
            case SharedKeyGuard.Item.Absent(k) =>
              if node.contents.contains(k) then
                t.abortAndThrow(KeyNotAbsent(k))
        located.groupBy(_._2.pointer.id).values.foreach: group =>
          val node = group.head._2
          stageGuard(node.pointer, Some(node.ordering), group.map(_._1))
        Future.unit

  /** Requires, at commit, that each key is still held at its revision as given, writing nothing: one
    * requirement-only update of each containing node. Fails with `KeyNotAtRevision`, aborting the transaction, if a
    * node read does not hold its key at the revision. The transaction must not otherwise update these nodes. Such a
    * check alone is no pin: a transaction made of it writes nothing, so replaying it is harmless (`replaySafe`).
    */
  def prepareRequireRevisions(keys: List[(Key, ObjectRevision)])(using t: Transaction): Future[Unit] =
    Future.sequence(keys.map((k, rev) => engine.getContainingNodeForWrite(k).map(on => (k, rev, on)))).map: found =>
      val located = found.map:
        case (k, rev, Some(node)) if kvNode(node).contents.get(k).exists(_.revision == rev) => (k, rev, kvNode(node))
        case (k, rev, _) => t.abortAndThrow(KeyNotAtRevision(k, rev))
      located.groupBy(_._3.pointer.id).values.foreach: group =>
        val reqs = group.map((k, rev, _) => KeyValueUpdate.KeyRevision(k, rev))
        t.update(group.head._3.pointer, None, None, reqs, Nil)

  /** KeyValue-object trees only. Requires, at commit, that the tree still holds no entries, writing nothing: every
    * tier-0 node, read fresh, gets a requirement-only update with an empty `FullContentLock`. An entry inserted after
    * the read fails it at commit (`ContentMismatch`), and an insert still in flight collides with it. Inserts writing
    * to a node not read here cannot occur: a new tier-0 node comes only from a split, which writes a node locked here,
    * and a node removed since the read fails every requirement on it. Yields false, staging nothing, if a node read
    * holds an entry.
    *
    * The root's host object is not guarded: an empty tree with no root node stages nothing, and the insert that
    * creates the first node, like any change of root, writes the host object. A caller that relies on the tree staying
    * empty must require that object's revision as read before this call. The transaction must not otherwise update
    * the tree's nodes. No pin.
    */
  def prepareRequireEmpty()(using t: Transaction): Future[Boolean] =
    engine.foldLeft(Option(List.empty[KeyValueListNode]), write = true): (acc, node) =>
      val kvn = kvNode(node)
      acc.flatMap(nodes => if kvn.contents.isEmpty then Some(kvn :: nodes) else None)
    .map:
      case None => false
      case Some(nodes) =>
        nodes.foreach(n => t.update(n.pointer, None, Some(KeyValueUpdate.FullContentLock(Nil)), Nil, Nil))
        true

  /** KeyValue-object trees only: the requirements are key-value requirements on the containing node */
  def delete(key: Key, 
             requiredRevision: Option[ObjectRevision],
             requirements: List[KeyValueUpdate.KeyRequirement])(using t: Transaction): Future[Unit] =
    deleteIfPresent(key, requiredRevision, requirements).map(_ => ())

  /** As `delete`, but the result says whether the key was deleted. False when the node the delete planned against
    * did not hold the key, as after a concurrent delete of it: nothing was added to the transaction, the
    * requirements included, so a caller relying on them for its pin must not commit
    */
  def deleteIfPresent(key: Key,
                      requiredRevision: Option[ObjectRevision],
                      requirements: List[KeyValueUpdate.KeyRequirement])(using t: Transaction): Future[Boolean] = {
    def onJoin(delMinimum: Key, delNode: KeyValueObjectPointer): Future[Unit] = {
      JoinFinalizationAction.addToTransaction(rootManager, 1, delMinimum, delNode, t)
      Future.unit
    }
    val deleted = new java.util.concurrent.atomic.AtomicBoolean(false)
    engine.deleteFromContainingNode(key, node =>
      kvNode(node).deleteIfPresent(key, requiredRevision, requirements, onJoin).map {
        case None => ()
        case Some(empty) =>
          deleted.set(true)
          if empty then
            TierEngine.prepareEmptyNodeRemoval(rootManager, 0, node)
      }).map(_ => deleted.get)
  }

  def foldLeft[B](z: B)(fn: (B, Map[Key, ValueState]) => B): Future[B] =
    engine.foldLeft(z)((acc, node) => fn(acc, kvNode(node).contents))

  /** Visit every entry in the tree, in ascending key order.
   *
   *  Exactly `foreachFrom(Key.AbsoluteMinimum, fn)`.
   *
   *  A failing `fn`, whether it returns a failed future or throws, is logged and the walk
   *  continues to the next key. A failing read fails the returned future.
   *
   *  The walk ends early, reading nothing more, once `stopWhen` holds; see TierEngine.foreach.
   */
  def foreach(fn: (KeyValueListNode, Key, ValueState) => Future[Unit],
              stopWhen: () => Boolean = () => false): Future[Unit] =
    engine.foreach(withValueState(fn), stopWhen)

  /** Visit every entry in `[minKey, maxKey)`, in ascending key order. `stopWhen` is as for `foreach`. */
  def foreachInRange(minKey: Key,
                     maxKey: Key,
                     fn: (KeyValueListNode, Key, ValueState) => Future[Unit],
                     stopWhen: () => Boolean = () => false): Future[Unit] =
    engine.foreachInRange(minKey, maxKey, withValueState(fn), stopWhen)

  /** Visit every entry at or above `minKey`, in ascending key order. The open-ended
   *  counterpart to foreachInRange, used to resume an interrupted walk from a checkpointed
   *  key.
   *
   *  The bound is inclusive: if `minKey` is still present it is visited again. A consumer that
   *  checkpoints the last key it finished therefore re-processes exactly that one key on
   *  resume, so whatever it does per key must be idempotent. That is the safe side of the
   *  trade - an exclusive bound would turn a crash between doing the work and recording the
   *  checkpoint into work that is permanently skipped.
   */
  def foreachFrom(minKey: Key,
                  fn: (KeyValueListNode, Key, ValueState) => Future[Unit],
                  stopWhen: () => Boolean = () => false): Future[Unit] =
    engine.foreachFrom(minKey, withValueState(fn), stopWhen)

  /** Hands every node of every tier to `fn` as `(tier, pointer)`, once each, tier by tier from the root's tier down,
   *  each left to right. `complete` is false when a join, tail removal or root reduction deleted a node the walk was
   *  about to read: that tier's walk ended there, so a caller wanting every node walks again later. A failing `fn`
   *  is logged and the walk continues; a read failing for any other reason fails the result. See
   *  TierEngine.foreachNode.
   */
  def foreachNode(fn: (Int, KeyValueObjectPointer) => Future[Unit]): Future[NodeWalk] =
    engine.foreachNode: (tier, pointer) =>
      pointer match
        case kvp: KeyValueObjectPointer => fn(tier, kvp)
        case other => Future.failed(new IllegalStateException(s"Expected a KeyValueObjectPointer but found $other"))

  /** `fn` as a TierEngine walk callback, handed the KeyValueListNode and the entry's ValueState */
  private def withValueState(fn: (KeyValueListNode, Key, ValueState) => Future[Unit])
                            : (ListNode, Key, Value) => Future[Unit] =
    (node, key, _) =>
      val kvn = kvNode(node)
      fn(kvn, key, kvn.contents(key))
}

object TieredKeyValueList {

  /** A node no larger than this is read whole by `deleteByKeyRead`: that is cheap, and it may be about to empty */
  private[aspen] val SmallNode: Int = 64 * 1024

  /** The guard items of `atRevision` and `absent`, each once. Throws `IllegalArgumentException` if a key is named
    * twice with different expectations (two revisions, or at a revision and absent)
    */
  private[tkvl] def guardItems(atRevision: List[(Key, ObjectRevision)], absent: List[Key]): List[SharedKeyGuard.Item] =
    val items = (atRevision.map((k, rev) => SharedKeyGuard.Item.Present(k, rev)) ++
      absent.map(SharedKeyGuard.Item.Absent(_))).distinct
    if items.map(_.key).distinct.size != items.size then
      throw new IllegalArgumentException("A key may be guarded only one way")
    items

  /** The KeyValueListNode view of a node of a KeyValue-object tree */
  private[tkvl] def kvNode(node: ListNode): KeyValueListNode = node match
    case kvn: KeyValueListNode => kvn
    case other => throw new IllegalStateException(s"Expected a KeyValueListNode but found ${other.getClass.getName}")

  /** TierEngine.fetchContainingNode for KeyValue-object trees */
  private[tkvl] def fetchContainingNode(client: AspenClient,
                                        currentTier: Int,
                                        targetTier: Int,
                                        ordering: KeyOrdering,
                                        target: Key,
                                        currentNode: KeyValueListNode,
                                        initialBlacklist: Set[ObjectId],
                                        reversePath: List[KeyValueListNode] = Nil): Future[Either[Set[ObjectId], KeyValueListNode]] =
    given ExecutionContext = client.clientContext
    TierEngine.fetchContainingNode(client, currentTier, targetTier, ordering, target, currentNode,
      initialBlacklist, reversePath).map(_.map(kvNode))
}

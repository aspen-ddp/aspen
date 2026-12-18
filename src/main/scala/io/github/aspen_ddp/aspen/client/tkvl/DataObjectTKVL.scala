package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import scala.concurrent.{ExecutionContext, Future}

/** A tiered key-value list whose nodes, at every tier, are DataObjects. Meant for single-writer and low-contention
  * use: every node update is a whole-node rewrite under the node's revision.
  *
  * Differs from `TieredKeyValueList` where the node kind shows through:
  *  - Entries are plain values. There are no per-key revisions or timestamps and no key-level requirements.
  *  - Inserts can require that the key not exist, but there are no revision requirements.
  *  - A transaction can modify each node only once. A `set` or `delete` reaching a node the same transaction already
  *    modifies fails with `NodeAlreadyModified`, so to change two keys that may share a node in one transaction, use
  *    `prepareUpdates`. Two `set`s on an empty tree in one transaction would both create the initial node; the
  *    second fails with `RootAlreadyModified` and aborts the transaction.
  *
  * The root's kind can only be read asynchronously, so the constructor cannot check it. Every operation checks it
  * first and fails with `WrongTreeKind` for a root that is not a `DataObjects` root, before touching the
  * transaction. `DataObjectTKVL.open` (and `KVObjectRootManager.getDataObjectTree`) check it up front.
  */
class DataObjectTKVL(val client: AspenClient, val rootManager: RootManager):

  given ExecutionContext = client.clientContext

  private val engine = new TierEngine(client, rootManager)

  // The kind of a tree never changes, so one successful check covers every later operation
  @volatile private var kindChecked = false

  /** Runs `f` once the root is known to be a DataObjects root */
  private def checked[A](f: => Future[A]): Future[A] =
    if kindChecked then
      f
    else
      DataObjectTKVL.checkKind(rootManager).flatMap: _ =>
        kindChecked = true
        f

  def get(key: Key): Future[Option[Value]] = checked(engine.get(key))

  /** The tier-0 node whose range holds `key`, or None for an empty tree. Its entries need not include one at or
    * below `key`: the node's minimum entry may have been deleted.
    */
  def getContainingNode(key: Key): Future[Option[ListNode]] = checked(engine.getContainingNode(key))

  /** With `requireDoesNotExist`, the transaction fails with `KeyAlreadyExists` if the tree holds `key` */
  def set(key: Key, value: Value, requireDoesNotExist: Boolean = false)(using Transaction): Future[Unit] =
    checked(engine.set(key, value, if requireDoesNotExist then PutRequirement.MustNotExist else PutRequirement.Checked))

  def delete(key: Key)(using Transaction): Future[Unit] = checked(engine.delete(key))

  /** As `TieredKeyValueList.prepareUpdates` */
  def prepareUpdates(inserts: List[TKVLInsert], deletes: List[Key])(using Transaction): Future[Unit] =
    checked(Future.delegate(engine.prepareUpdates(BatchOp.from(inserts, deletes))))

  /** Folds `fn` over the entries of every tier-0 node, left to right */
  def foldLeft[B](z: B)(fn: (B, Map[Key, Value]) => B): Future[B] =
    checked(engine.foldLeft(z)((acc, node) => fn(acc, node.entries.toMap)))

  /** Visit every entry in the tree, in ascending key order.
    *
    * A failing `fn`, whether it returns a failed future or throws, is logged and the walk continues to the next key.
    * A failing read fails the returned future.
    */
  def foreach(fn: (Key, Value) => Future[Unit]): Future[Unit] =
    checked(engine.foreach((_, k, v) => fn(k, v)))

  /** As `foreach`, ending early, reading nothing more, once `stopWhen` holds; see TierEngine.foreach */
  def foreach(fn: (Key, Value) => Future[Unit], stopWhen: () => Boolean): Future[Unit] =
    checked(engine.foreach((_, k, v) => fn(k, v), stopWhen))

  /** Visit every entry at or above `minKey`, in ascending key order. The bound is inclusive, as for
    * `TieredKeyValueList.foreachFrom`. Ends early, reading nothing more, once `stopWhen` holds; see
    * TierEngine.foreach.
    */
  def foreachFrom(minKey: Key, fn: (Key, Value) => Future[Unit], stopWhen: () => Boolean = () => false)
  : Future[Unit] =
    checked(engine.foreachFrom(minKey, (_, k, v) => fn(k, v), stopWhen))

  /** Visit every entry in `[minKey, maxKey)`, in ascending key order. */
  def foreachInRange(minKey: Key, maxKey: Key, fn: (Key, Value) => Future[Unit]): Future[Unit] =
    checked(engine.foreachInRange(minKey, maxKey, (_, k, v) => fn(k, v)))

  /** As `TieredKeyValueList.splitTree`. The left tree's last node has no maximum afterwards, so it keeps accepting
    * keys at or above `splitAtKey` (see `DataObjectNodeEncoding.splitAt`).
    *
    * The same-node guard applies per tier: each tier's split fails with `NodeAlreadyModified` if its node is already
    * modified in the transaction, but splits of the tiers below it are already staged by then. Upper-tier nodes are
    * normally written only by finalization actions, in transactions of their own.
    *
    * WARNING: this instance's cache is cleared, but other long-lived instances of this tree (in other clients, other
    * processes, or other instances in this process) may keep returning entries that moved to the new tree until their
    * caches are cleared (`rootManager.cache.clear()`). Alternatively, trees that get split can be opened with
    * `NoCache`. Handling this is the caller's responsibility.
    */
  def splitTree(splitAtKey: Key, inclusive: Boolean = false)(using Transaction): Future[Root] =
    checked(engine.splitTree(splitAtKey, inclusive))

  /** Deletes every node of the tree, handing each entry to `odeleteEntry` first if given */
  def deleteTree(odeleteEntry: Option[(Key, Value) => Future[Unit]]): Future[Unit] =
    checked:
      engine.deleteTree: node =>
        DataObjectNodeEncoding.deleteList(client, NodeLink(Key.AbsoluteMinimum, node.pointer), node.ordering,
          odeleteEntry, Some(node.reader))

object DataObjectTKVL:

  /** The tree managed by `rootManager`. Fails with `WrongTreeKind` if its root is not a `DataObjects` root. */
  def open(client: AspenClient, rootManager: RootManager): Future[DataObjectTKVL] =
    given ExecutionContext = client.clientContext
    checkKind(rootManager).map(_ => new DataObjectTKVL(client, rootManager))

  private def checkKind(rootManager: RootManager)(using ExecutionContext): Future[Unit] =
    rootManager.getRoot().map: root =>
      if root.kind != TreeKind.DataObjects then
        throw WrongTreeKind(TreeKind.DataObjects, root.kind)

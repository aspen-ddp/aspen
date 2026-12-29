package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, InvalidObject, MultipleDataUpdatesToObject, ObjectAllocator, ObjectReader, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

trait RootManager {

  /** Holds the root and, for trees of tier >= 1, the root node. Consulted by `getRoot`, `getRootNode`,
   *  `getAllocatorForTier` and `getMaxNodeSize`, never by root writes.
   */
  def cache: TierCache

  def getRoot(): Future[Root]

  /** The root manager the tree's write paths use (`TierEngine`): one that reads with the client, on a view of this
   *  one's cache that invalidates but never serves or fills (`TierCache.invalidateOnly`). A write never needs a
   *  special reader such as a settled one: its requirements catch stale reads. This manager itself when it already
   *  reads with the client
   */
  def forWrites: RootManager = this

  /** The reader the tree's nodes are read with when a walk reads them itself (`TierEngine.foreachNode`), rather than
   *  with the reader of the node it came from. The client when None
   */
  def nodeReader: Option[ObjectReader] = None
  
  /** Returns (numTiers, keyOrdering, rootNode) */
  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])]

  /** getRootNode, bypassing the cache. The result refreshes the cache. */
  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])]

  /** The root as stored in its host object, read fresh and never cached. Unlike `getFreshRootNode` it does not read
   *  the root node, so it cannot mistake an unreadable root node (one a root reduction just deleted) for an empty
   *  tree. A host read failure fails the result (except where a manager reads a proven-deleted host as a gone tree,
   *  as `KVObjectRootManager` does); an unparseable root fails it with InvalidRoot.
   */
  def readStoredRoot(): Future[Root]

  /** getRootNode for trees whose nodes are KeyValueObjects. */
  final def getKeyValueRootNode(): Future[(Int, KeyOrdering, Option[KeyValueListNode])] =
    given ExecutionContext = ExecutionContext.parasitic
    getRootNode().map: (tier, ordering, onode) =>
      val kvNode = onode.map:
        case kvn: KeyValueListNode => kvn
        case other => throw new IllegalStateException(s"Expected a KeyValueListNode but found ${other.getClass.getName}")
      (tier, ordering, kvNode)

  /** Implementations must only commit if the tree is still empty at commit time. Contents too large for one tier-0
   *  node are divided among a list of nodes (see `NodeEncoding.allocateChain`), each after the first added to tier 1
   *  by a `SplitFinalizationAction`.
   *  TieredKeyValueList.set relies on this in place of key requirements. Fails with RootAlreadyModified, aborting
   *  the transaction, if the transaction already updates the root. Fails with InitialNodeAlreadyExists, aborting the
   *  transaction and staging nothing, if a fresh read of the root finds a root node: a concurrent creator won, and a
   *  retry in a new transaction finds the node.
   */
  def createInitialNode(contents: Map[Key,Value])(using tx: Transaction): Future[Unit]

  /** Requires, at commit, that the tree still has no root node, writing nothing: a requirement-only check of the
   *  root's host object at the root as read fresh, so that any transaction creating the first node (or otherwise
   *  changing the root) commits only after this one or aborts it. Yields false, staging nothing, if the fresh read
   *  finds a root node. Fails with RootAlreadyModified, aborting the transaction, if the transaction already updates
   *  the host object. Not a pin.
   *
   *  `TierEngine.prepareUpdates` relies on it for a batch on an empty tree that requires keys absent but puts
   *  nothing. A root manager that cannot express it keeps this default, which fails with `RequireEmptyUnsupported`
   *  rather than leave the requirement unchecked.
   */
  def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] =
    Future.failed(RequireEmptyUnsupported(typeId))

  /** As `prepareRequireEmpty`, but shared: a guard (`Transaction.guardKeys`) rather than a requirement-only update,
   *  so any number of transactions may guard one empty tree at once, and only a change of the root (the first node's
   *  creation) collides with them. Yields false, staging nothing, if the fresh read finds a root node. Not a pin.
   *
   *  `TieredKeyValueList.prepareGuardKeys` relies on it for keys guarded absent on an empty tree. This default falls
   *  back to `prepareRequireEmpty`, which is exclusive but just as safe.
   */
  def prepareGuardEmpty()(using tx: Transaction): Future[Boolean] = prepareRequireEmpty()

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator]

  def getMaxNodeSize(tier: Int): Future[Int]

  /** Stages the replacement of the root by `onewRoot` at `newTier`, provided the stored root is still `from`, the
   *  root its caller decided from: every root write names the root it replaces. Reads the root fresh; if that read
   *  does not match `from`, aborts the transaction with `RootChanged`, staging nothing. Otherwise the update requires
   *  that same read's revision, so a root change committed after the read aborts it too.
   */
  def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                       (using tx: Transaction): Future[Unit]

  def encode(): Array[Byte]

  def typeId: RootManagerTypeId
}

/** A root as a caller read it, to name the root it replaces in `RootManager.prepareRootUpdate`: the tier and the root
  * node's pointer (`None` for an empty tree)
  */
final case class RootId(tier: Int, root: Option[ObjectPointer]):
  /** True if `tier` and `root` name this root (pointers compared by object id) */
  def matches(tier: Int, root: Option[ObjectPointer]): Boolean =
    this.tier == tier && this.root.map(_.id) == root.map(_.id)

object RootManager:

  /** How many times `readRootState` starts over after finding the host names a different root node */
  val MaxRootRereads: Int = 3

  /** Reads the root from its host (`first`, or `readHost()` when None), then its root node.
    *
    * The tree reads as empty only when the root node read fails with `InvalidObject.provesDeletion` and a fresh read
    * of the host still names that node: the state a `deleteTree` leaves between deleting the nodes and clearing the
    * root. That empty state is not cacheable. If the fresh host names a different root (a root reduction deleted
    * the node and moved the root between the two reads), the read starts over from the fresh host, at most
    * `MaxRootRereads` times. Every other failure (a timeout, an InvalidObject without proof of deletion) fails the
    * result: treating it as an empty tree would let callers act on a tree that is not empty.
    *
    * `readHost` should decode on `ExecutionContext.parasitic` so that the read adds no scheduling step.
    */
  def readRootState(readHost: () => Future[(Root, ObjectRevision)],
                    readNode: (Root, ObjectPointer) => Future[ListNode],
                    first: Option[Future[(Root, ObjectRevision)]] = None)
                   (using ExecutionContext): Future[RootState] =

    // Callbacks on a promise rather than flatMap / Future.delegate chains: this is on every root read, and each extra
    // scheduling step delays the read behind other queued work (lockstep-threaded host tests depend on the order).
    val p = Promise[RootState]()

    def guarded[A](f: => Future[A]): Future[A] =
      try f catch case err: Throwable => Future.failed(err)

    def fromHost(host: Future[(Root, ObjectRevision)], rereads: Int): Unit =
      host.onComplete:
        case Failure(err) => p.failure(err)
        case Success((root, revision)) =>
          root.orootObject match
            case None => p.success(RootState(root, revision, None))
            case Some(rootObject) =>
              guarded(readNode(root, rootObject)).onComplete:
                case Success(node) => p.success(RootState(root, revision, Some(node)))
                case Failure(err: InvalidObject) if err.provesDeletion =>
                  guarded(readHost()).onComplete:
                    case Failure(hostErr) => p.failure(hostErr)
                    case Success((freshRoot, freshRevision)) =>
                      if freshRoot.orootObject.contains(rootObject) then
                        p.success(RootState(freshRoot.copy(tier = 0, orootObject = None), freshRevision, None,
                          cacheable = false))
                      else if rereads < MaxRootRereads then
                        fromHost(Future.successful((freshRoot, freshRevision)), rereads + 1)
                      else
                        p.failure(err)
                case Failure(err) => p.failure(err)

    fromHost(first.getOrElse(guarded(readHost())), 0)
    p.future

  /** The cached root unless `fresh` or nothing is cached. Otherwise runs `read` and caches its result, unless the
    * cache was cleared while it ran.
    */
  def cachedRead(cache: TierCache, fresh: Boolean)(read: => Future[RootState])
                (using ExecutionContext): Future[RootState] =
    val cached = if fresh then None else cache.root
    cached match
      case Some(rs) => Future.successful(rs)
      case None =>
        def fill(): Future[RootState] =
          val generation = cache.generation
          read.map: rs =>
            cache.putRoot(rs, generation)
            rs
        if fresh then fill() else cache.missRead(() => fill())

  /** Runs `update`, a `createInitialNode` write (or a `prepareRequireEmpty` requirement) of `host`, the object
    * holding the tree's root. The transaction rejects it if it already updates `host`, as when an earlier update of
    * the same transaction already created the initial node. A new node is staged by then, so this aborts the
    * transaction with `RootAlreadyModified` rather than leave the node unreferenced.
    */
  def updateInitialRoot(host: ObjectPointer, tx: Transaction)(update: => Unit): Unit =
    try
      update
    catch
      case _: MultipleDataUpdatesToObject | _: ConflictingRequirements =>
        tx.abortAndThrow(RootAlreadyModified(host))

package io.github.aspen_ddp.aspen.client.tkvl

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID

import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, InvalidObject, KeyValueObjectState, ObjectAllocator, ObjectReader, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** `readWith` reads the root's host object and the root node (and so, through the nodes, every read of a walk from
  * the root); the client when None. A reader with settled reads (AspenClient.settledReader) makes the tree's reads
  * settled. Writes always read with the client (`forWrites`). Not encoded: a decoded root manager reads with its
  * client
  *
  * A host object proven deleted (`InvalidObject.provesDeletion`) makes the tree gone for good, as object ids are never
  * reused: it reads as an empty tree, never cached, whose node allocator allocates nothing, so the split, join and tail
  * removal actions of a tree deleted with its host finish without effect. Writes fail with `TreeHostDeleted`, aborting.
  * A host read failing otherwise (an InvalidObject without proof, as while its allocation is pending) fails the read.
  */
class KVObjectRootManager(val client: AspenClient,
                          val treeKey: Key,
                          val pointer: KeyValueObjectPointer,
                          val cache: TierCache = TierCache.default(),
                          readWith: Option[ObjectReader] = None) extends RootManager {

  import KVObjectRootManager._

  private val reader: ObjectReader = readWith.getOrElse(client)

  override def nodeReader: Option[ObjectReader] = readWith

  given ExecutionContext = client.clientContext

  def typeId: RootManagerTypeId = RootManagerTypeId(typeUUID)

  def getRoot(): Future[Root] = getRData().map(_.root)

  override lazy val forWrites: RootManager = readWith match
    case None => this
    case Some(_) => new KVObjectRootManager(client, treeKey, pointer, TierCache.invalidateOnly(cache))
  
  private def getRData(fresh: Boolean = false): Future[RootState] =
    RootManager.cachedRead(cache, fresh)(readRData())

  private def readRData(): Future[RootState] =
    RootManager.readRootState(
      readHost = () => readHostRoot(),
      readNode = (root, rootObject) => NodeEncoding(root.kind).read(reader, rootObject, Key.AbsoluteMinimum,
        root.ordering, s"Root node for TKVL tree $treeKey")
    ).map(rs => if isGone(rs) then rs.copy(cacheable = false) else rs)(using ExecutionContext.parasitic)

  /** What the tree reads as once its host is deleted: tier 0, no root node, and a node allocator that allocates
    * nothing
    */
  private lazy val goneRoot = Root(0, ByteArrayKeyOrdering, None, new GoneNodeAllocator(client, pointer))

  private def isGone(rs: RootState): Boolean = rs.root.nodeAllocator.isInstanceOf[GoneNodeAllocator]

  /** The root as stored in the host and the revision of its tree key; `goneRoot` if the host is proven deleted. The
    * decode runs on the completing thread, adding no scheduling step to every root read.
    */
  private def readHostRoot(): Future[(Root, ObjectRevision)] =
    reader.read(pointer, s"Object hosting TKVL Root for tree $treeKey").transform(hostRoot)(using ExecutionContext.parasitic)

  private def hostRoot(read: Try[KeyValueObjectState]): Try[(Root, ObjectRevision)] =
    read match
      case Success(container) => Try(decodeRoot(container))
      case Failure(err: InvalidObject) if err.provesDeletion => Success((goneRoot, GoneRevision))
      case Failure(err) => Failure(err)

  /** `rd`, failing with `TreeHostDeleted` and aborting the transaction if the tree is gone. Staging nothing instead
    * would let a write commit without the root's requirement (or leave a root update's transaction unpinned)
    */
  private def requireHost(rd: RootState)(using tx: Transaction): RootState =
    if isGone(rd) then
      tx.abortAndThrow(TreeHostDeleted(pointer))
    rd

  private def decodeRoot(container: KeyValueObjectState): (Root, ObjectRevision) =
    container.contents.get(treeKey) match
      case None => throw new InvalidRoot
      case Some(v) =>
        try
          (Root(client, v.value.bytes), v.revision)
        catch
          case cause: Throwable => throw new InvalidRoot(cause)

  def readStoredRoot(): Future[Root] = readHostRoot().map(_._1)

  def getTree(): Future[TieredKeyValueList] = getRData().map { rd =>
    new TieredKeyValueList(client, this)
  }

  /** The tree as a DataObjectTKVL. Fails with `WrongTreeKind` if it is not a DataObjects tree. */
  def getDataObjectTree(): Future[DataObjectTKVL] = DataObjectTKVL.open(client, this)

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = getRData().flatMap { rd =>
    rd.root.nodeAllocator.getAllocatorForTier(tier, rd.root.kind)
  }

  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getRData().map { rd =>
    (rd.root.tier, rd.root.ordering, rd.node)
  }

  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = getRData(fresh = true).map { rd =>
    (rd.root.tier, rd.root.ordering, rd.node)
  }

  def getMaxNodeSize(tier: Int): Future[Int] = getRData().map { rd =>
    rd.root.nodeAllocator.getMaxNodeSize(tier)
  }

  def encode(): Array[Byte] = {
    val arr = new Array[Byte]( 4 + treeKey.bytes.length + pointer.encodedSize )
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.putInt(treeKey.bytes.length)
    bb.put(treeKey.bytes)
    pointer.encodeInto(bb)
    arr
  }

  /** Compares `from` with the root as stored in the host, read fresh, not as `getFreshRootNode` reports it: a root
    * node already deleted but still named (what `deleteTree` leaves before clearing the root) reads there as an empty
    * tree. The update requires the tree key's revision from that same read, so a root changed before the read fails
    * the comparison and one changed after it fails the commit.
    */
  def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                       (using tx: Transaction): Future[Unit] = {
    readHostRoot().map((root, revision) => requireHost(RootState(root, revision, None))).map { rd =>
      if !from.matches(rd.root.tier, rd.root.orootObject) then
        tx.abortAndThrow(RootChanged(from, RootId(rd.root.tier, rd.root.orootObject)))
      val data = rd.root.copy(tier=newTier, orootObject=onewRoot).encode()
      val reqs = KeyValueUpdate.KeyRevision(treeKey, rd.revision) :: Nil
      val ops = Insert(treeKey, data) :: Nil
      
      tx.update(pointer, None, None, reqs, ops)
    }
  }

  /** A requirement-only update of the host requiring the tree key's revision as read: the first node's creation, like
    * every root change, rewrites the key
    */
  override def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] =
    getRData(fresh = true).map(requireHost).map: rd =>
      if rd.node.isDefined then
        false
      else
        RootManager.updateInitialRoot(pointer, tx):
          tx.update(pointer, None, None, KeyValueUpdate.KeyRevision(treeKey, rd.revision) :: Nil, Nil)
        true

  /** A guard on the host's tree key at its revision as read fresh (`Absent` if the host does not hold the key, so the
    * tree does not exist): the first node's creation, like every root change, rewrites the key. `within` is None: the
    * host is no tree node
    */
  override def prepareGuardEmpty()(using tx: Transaction): Future[Boolean] =
    // Aborts if refused (another guard of the host by this transaction contradicts it), as the leaf guards do
    def guard(item: SharedKeyGuard.Item): Boolean =
      try tx.guardKeys(pointer, None, List(item))
      catch case err: ConflictingRequirements => tx.abortAndThrow(err)
      true
    getRData(fresh = true).transformWith:
      case Success(rd) if isGone(rd) => tx.abortAndThrow(TreeHostDeleted(pointer))
      case Success(rd) =>
        Future.successful(rd.node.isEmpty && guard(SharedKeyGuard.Item.Present(treeKey, rd.revision)))
      case Failure(err: InvalidRoot) =>
        reader.read(pointer, s"Object hosting TKVL Root for tree $treeKey").map: host =>
          if host.contents.contains(treeKey) then
            throw err
          guard(SharedKeyGuard.Item.Absent(treeKey))
      case Failure(err) => Future.failed(err)

  def createInitialNode(contents: Map[Key,Value])(using tx: Transaction): Future[Unit] = {
    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] = {
      SplitFinalizationAction.addToTransaction(this, 1, newMinimum, newNode, tx)
      Future.unit
    }

    for {
      RootState(root, rootRevision, onode, _) <- getRData(fresh = true).map(requireHost)

      // Check for a race condition where multiple concurrent attempts to
      // create the initial node might clash with each other. Done before the
      // allocation below so a loser stages nothing.
      _ = if onode.isDefined then
            tx.abortAndThrow(InitialNodeAlreadyExists())

      alloc <- root.nodeAllocator.getAllocatorForTier(0, root.kind)
      rptr <- NodeEncoding(root.kind).allocateChain(alloc, root.ordering, contents,
        root.nodeAllocator.getMaxNodeSize(0), onSplit)
    } yield {
      val newRoot = Root(0, root.ordering, Some(rptr), root.nodeAllocator, root.kind)
      // Pin the revision at which the tree was observed to be empty. Callers
      // such as TieredKeyValueList.set rely on this to make key requirements
      // unnecessary for the initial node's contents.
      val kreqs = KeyValueUpdate.KeyRevision(treeKey, rootRevision) :: Nil
      RootManager.updateInitialRoot(pointer, tx):
        tx.update(pointer, None, None, kreqs, Insert(treeKey, newRoot.encode()) :: Nil)
      tx.result.map { _ =>
        new KVObjectRootManager(client, treeKey, pointer)
      }
    }
  }
}

object KVObjectRootManager extends RootManagerFactory {

  val typeUUID: UUID = UUID.fromString("CE36789D-42F1-43F9-9464-E9B44419D8C4")

  /** The revision a gone tree reads with. Nothing writes at it: every write fails `TreeHostDeleted` first */
  private val GoneRevision = new ObjectRevision(new UUID(0, 0))

  /** Stores `root` under `rootKey` of `hostingObject`, which must not hold the key (`DoesNotExist`)
   * @return future to a new KVObjectManager. Future completes after the
   *         transaction commits
   */
  def setNewRoot(client: AspenClient,
                 hostingObject: KeyValueObjectPointer,
                 rootKey: Key,
                 root: Root)(using tx:Transaction): Future[KVObjectRootManager] =

    given ExecutionContext = client.clientContext

    tx.update(hostingObject, None, None, KeyValueUpdate.DoesNotExist(rootKey) :: Nil,
      Insert(rootKey, root.encode()) :: Nil)
    tx.result.map:  _ =>
      new KVObjectRootManager(client, rootKey, hostingObject)


  def createRootManager(client: AspenClient, data: Array[Byte]): KVObjectRootManager = {
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    val klen = bb.getInt()
    val karr = new Array[Byte](klen)
    bb.get(karr)
    val ptr = KeyValueObjectPointer(bb)
    new KVObjectRootManager(client, Key(karr), ptr, NoCache)
  }

  /** Outter future is for ready to commit transaction. Inner future is to the root manager after successful
    * transaction completion.
    *
    * Note that the key must not already exist within the object. The root is hosted in `pointer` under `key` for
    * either `kind`; the nodes, including the initial one holding `initialContent`, are objects of that kind.
    */
  def createNewTree(client: AspenClient,
                    pointer: KeyValueObjectPointer,
                    key: Key,
                    ordering: KeyOrdering,
                    nodeAllocator: NodeAllocator,
                    initialContent: Map[Key,Value],
                    kind: TreeKind = TreeKind.KeyValueObjects)(using tx: Transaction): Future[Future[KVObjectRootManager]] =

    given ExecutionContext = client.clientContext

    // The root entry must always be written: it is what makes the tree exist, and its DoesNotExist
    // requirement is what guards against clobbering an existing tree. An empty tree needs no root node
    // object, so Root.orootObject is None until the first insert.
    Root.create(client, ordering, nodeAllocator, initialContent, kind).map: root =>
      setNewRoot(client, pointer, key, root)
}
/** A gone tree's node allocator: allocates nothing, and has no node size */
private final class GoneNodeAllocator(client: AspenClient, host: ObjectPointer) extends NodeAllocator(client, Nil):
  override def maxNodeSize(tier: Int): Int = throw TreeHostDeleted(host)
  override def getMaxNodeSize(tier: Int): Int = throw TreeHostDeleted(host)
  override def validate(kind: TreeKind): Future[Unit] = Future.failed(TreeHostDeleted(host))
  override def getAllocatorForTier(tier: Int, kind: TreeKind): Future[ObjectAllocator] =
    Future.failed(TreeHostDeleted(host))

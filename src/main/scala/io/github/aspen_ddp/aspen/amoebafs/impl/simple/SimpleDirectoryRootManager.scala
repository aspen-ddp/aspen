package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import scala.language.implicitConversions
import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import io.github.aspen_ddp.aspen.client.tkvl.*
import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState, ObjectAllocator, ObjectReader, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.amoebafs.{DirectoryInode, Inode, Timespec}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** `readWith` reads the inode and the root node for the tree's read paths (the client when None), as in
  * KVObjectRootManager. Writes always read with the client (`forWrites`). Not encoded.
  */
class SimpleDirectoryRootManager(client: AspenClient,
                                 inodePointer: DataObjectPointer,
                                 val cache: TierCache = TierCache.default(),
                                 readWith: Option[ObjectReader] = None) extends RootManager {

  import SimpleDirectoryRootManager._

  given ExecutionContext = client.clientContext

  override def typeId: RootManagerTypeId = RootManagerTypeId(typeUUID)

  private val reader: ObjectReader = readWith.getOrElse(client)

  override lazy val forWrites: RootManager = readWith match
    case None => this
    case Some(_) => new SimpleDirectoryRootManager(client, inodePointer, TierCache.invalidateOnly(cache))

  def getRoot(): Future[Root] = getRData().map(_.root)
  
  private def getRData(fresh: Boolean = false, oInodeDos: Option[DataObjectState] = None): Future[RootState] =
    RootManager.cachedRead(cache, fresh || oInodeDos.isDefined)(readRData(oInodeDos))

  private def readRData(oInodeDos: Option[DataObjectState]): Future[RootState] =
    RootManager.readRootState(
      readHost = () => reader.read(inodePointer).map(decodeRoot)(using ExecutionContext.parasitic),
      readNode = (root, rootObject) => NodeEncoding(root.kind).read(reader, rootObject, Key.AbsoluteMinimum,
        root.ordering, s"Root node of inode ${inodePointer.id}"),
      first = oInodeDos.map(dos => Future.fromTry(Try(decodeRoot(dos)))))

  /** The inode's content tree root and the inode's revision. A malformed inode fails with InvalidRoot carrying the
    * decode failure as its cause.
    */
  private def decodeRoot(inodeDos: DataObjectState): (Root, ObjectRevision) =
    try
      (DirectoryInode(client, inodeDos.data).contents, inodeDos.revision)
    catch
      case cause: Throwable => throw new InvalidRoot(cause)

  def readStoredRoot(): Future[Root] = reader.read(inodePointer).map(dos => decodeRoot(dos)._1)

  def getTree(): Future[TieredKeyValueList] = getRData().map { rd =>
    new TieredKeyValueList(client, this)
  }

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = getRData().flatMap { rd =>
    rd.root.nodeAllocator.getAllocatorForTier(tier)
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

  override def encode(): Array[Byte] = {
    val arr = new Array[Byte]( inodePointer.encodedSize )
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    inodePointer.encodeInto(bb)
    arr
  }

  /** A malformed inode fails the update with InvalidRoot carrying the decode failure as its cause. */
  override def prepareRootUpdate(newTier: Int,
                                 onewRoot: Option[ObjectPointer])(using tx: Transaction): Future[Unit] =
    client.read(inodePointer).map: inodeDos =>
      val inode =
        try DirectoryInode(client, inodeDos.data)
        catch case cause: Throwable => throw new InvalidRoot(cause)

      val nextRoot = inode.contents.copy(tier = newTier, orootObject = onewRoot)
      tx.overwrite(inodePointer, inodeDos.revision, touched(inode.setContentTree(nextRoot)).toArray)

  override def createInitialNode(contents: Map[Key,Value])(using tx: Transaction): Future[Unit] = {
    for {
      dos <- client.read(inodePointer)
      RootState(root, _, onode, _) <- getRData(fresh = true, Some(dos))

      // Check for a race condition where multiple concurrent attempts to
      // create the initial node might clash with each other. Done before the
      // allocation below so a loser stages nothing.
      _ = if onode.isDefined then
            tx.abortAndThrow(new Exception("Initial TKVL node already exists."))

      alloc <- root.nodeAllocator.getAllocatorForTier(0)
      rptr <- alloc.allocateKeyValueObject(contents)
    } yield {
      val dinode = DirectoryInode(client, dos.data)
      val newRoot = Root(0, root.ordering, Some(rptr), root.nodeAllocator)
      val newInode = touched(dinode.setContentTree(newRoot))

      RootManager.updateInitialRoot(inodePointer, tx):
        tx.overwrite(inodePointer, dos.revision, newInode.toArray)
    }
  }
}

object SimpleDirectoryRootManager extends RootManagerFactory {
  /** A root change is a change of the directory's content: its write of the inode carries the mtime and ctime update
    * that `SimpleDirectory.prepareTouch` would otherwise stage, since a transaction writes the inode only once.
    */
  private def touched(inode: DirectoryInode): Inode =
    val now = Timespec.now
    inode.update(mtime = Some(now), ctime = Some(now))

  val typeUUID: UUID = UUID.fromString("52887CBE-0D2B-43C8-80FA-999DA177392D")

  def apply(client: AspenClient, bb: ByteBuffer): SimpleDirectoryRootManager = {
    new SimpleDirectoryRootManager(client, DataObjectPointer(bb), NoCache)
  }

  override def createRootManager(client: AspenClient, data: Array[Byte]): SimpleDirectoryRootManager = {
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    SimpleDirectoryRootManager(client, bb)
  }
}

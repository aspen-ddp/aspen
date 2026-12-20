package io.github.aspen_ddp.aspen.client.tkvl

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import io.github.aspen_ddp.aspen.client.{AspenClient, FinalizationAction, FinalizationActionFactory, ObjectAllocator, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, ObjectId, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{FinalizationActionId, TransactionDescription}

import scala.concurrent.{ExecutionContext, Future, Promise}

class JoinFinalizationAction(val client: AspenClient,
                             val txd: TransactionDescription,
                             val rootManager: RootManager,
                             val tier: Int,
                             val deleteMinimum: Key,
                             val deleteNode: ObjectPointer) extends FinalizationAction {

  given ExecutionContext = client.clientContext

  private val completionPromise: Promise[Unit] = Promise()

  def complete: Future[Unit] = completionPromise.future

  /** True if `node` holds `deleteMinimum` with `deleteNode`'s pointer as its value. The delete that follows is checked
    * against the revision as read (the key's `KeyRevision`, or the DataObject node's revision), so an entry replaced
    * after this read aborts it and the retry reads again.
    */
  private def namesDeleteNode(node: ListNode): Boolean =
    node.get(deleteMinimum).exists(v => java.util.Arrays.equals(v.bytes, deleteNode.toArray))

  /** An upper-tier node with a single entry and no right neighbor: as the root, a tier that holds nothing */
  private def isNeedless(node: ListNode): Boolean = node.size == 1 && node.link.isEmpty

  def execute(): Unit = {

    val fcomplete = client.retryStrategy.retryUntilSuccessful {

      def setNewRoot(rootTier: Int, ordering: KeyOrdering, rootNode: ListNode): Future[Unit] = {
        given tx: Transaction = client.newTransaction()

        // Root node always has a pointer to the AbsoluteMinimum node
        def firstChild(node: ListNode): ObjectPointer = ObjectPointer(node.get(Key.AbsoluteMinimum).get.bytes)

        // The new root may itself be an upper-tier node left with a single entry and no right neighbor. It is then a
        // needless tier, so keep descending past it. Every node read here is held as read: each one deleted, and the
        // one that becomes the root, whose entries decided that the reduction stops there. An entry added to or
        // removed from any of them since (a split finalization inserting into the root, a join finalization leaving
        // the new root a single entry) aborts the collapse, and the retry rereads the root.
        def reduce(nodeTier: Int, node: ListNode): Future[(Int, ObjectPointer)] = {
          val encoding = TierEngine.encodingFor(node)
          encoding.prepareDeleteAsRead(node)
          val child = firstChild(node)
          val childTier = nodeTier - 1

          if (childTier == 0)
            Future.successful((childTier, child))
          else
            encoding.read(client, child, Key.AbsoluteMinimum, ordering, s"Reducing tier $nodeTier root").flatMap {
              childNode =>
                if (isNeedless(childNode))
                  reduce(childTier, childNode)
                else {
                  encoding.prepareRequireUnchanged(childNode)
                  Future.successful((childTier, child))
                }
            }
        }

        for {
          (newTier, newRoot) <- reduce(rootTier, rootNode)
          _ <- rootManager.prepareRootUpdate(RootId(rootTier, Some(rootNode.pointer)), newTier, Some(newRoot))
          _ <- tx.commit()
        } yield ()
      }

      def deleteFromExistingTier(rootTier: Int, ordering: KeyOrdering, rootNode: ListNode): Future[Unit] = {

        val fe = TierEngine.fetchContainingNode(client, rootTier, tier, ordering, deleteMinimum, rootNode, Set())

        def delete(e: Either[Set[ObjectId], ListNode]): Future[Unit] = {
          e match {
            case Left(_) => Future.failed(new BrokenTree)
            case Right(node) =>

              // Only the deleted node's own entry: a later split at the same minimum indexes its new node under this
              // key, and a repeat or late run must not remove that entry
              if (!namesDeleteNode(node))
                Future.unit
              else {
                // Left with a single entry and no right neighbor, the node is a needless tier if it is the root.
                // A reduction that made it the root after this action read the root holds no entry of it, so this
                // commit leaves the root needless: collapse it once committed
                val mayLeaveNeedlessRoot = node.size == 2 && node.link.isEmpty

                given tx: Transaction = client.newTransaction()

                def onJoin(min: Key, ptr: ObjectPointer): Future[Unit] = {
                  JoinFinalizationAction.addToTransaction(rootManager, tier + 1, min, ptr, tx)
                  Future.unit
                }

                // A join reads the right node before staging its updates, so commit only once the delete is staged
                for {
                  maxNodeSize <- rootManager.getMaxNodeSize(tier)
                  empty <- TierEngine.encodingFor(node).delete(node, deleteMinimum, maxNodeSize, onJoin)
                  _ = if empty then TierEngine.prepareEmptyNodeRemoval(rootManager, tier, node)
                  _ <- tx.commit()
                  _ <- if mayLeaveNeedlessRoot then collapseNeedlessRoot() else Future.unit
                } yield ()
              }
          }
        }

        for {
          e <- fe
          _ <- delete(e)
        } yield ()
      }

      // A root of tier 1 or more with a single entry, left by a removal that raced the reduction making its node the
      // root
      def collapseNeedlessRoot(): Future[Unit] =
        rootManager.getFreshRootNode().flatMap { (rootTier, ordering, orootNode) =>
          orootNode match {
            case Some(rootNode) if rootTier >= 1 && isNeedless(rootNode) => setNewRoot(rootTier, ordering, rootNode)
            case _ => Future.unit
          }
        }

      // Fresh, never cached: a retry after a collision, or a repeat run, must see what the last attempt changed
      def attempt(): Future[Unit] = rootManager.getFreshRootNode().flatMap { t =>
        val (rootTier, ordering, orootNode) = t
        orootNode match {
          case None =>  Future.unit// Nothing to do
          // The tree shrank past this tier: a reduction deletes only nodes holding nothing but their AbsoluteMinimum
          // entry, and a joined or removed node is never the leftmost of its tier, so no node holds the entry any more
          case Some(_) if tier > rootTier => Future.unit
          // A needless root, left by a race between a removal and a reduction, is collapsed first. The collapse
          // removes no entry of this action's, so the action then starts over against the reduced tree
          case Some(rootNode) if rootTier >= 1 && isNeedless(rootNode) =>
            setNewRoot(rootTier, ordering, rootNode).flatMap(_ => attempt())
          case Some(rootNode) =>
            // The root must still hold the deleted node's entry: this action runs at least once, and a repeat run
            // after the tree grew back to this tier would otherwise collapse a new two-entry root
            // A root with a right link has split and its growth has not committed: reducing it would orphan its
            // sibling, and the growth would then build a root over two tiers
            if (tier == rootTier && rootNode.size == 2 && rootNode.link.isEmpty && namesDeleteNode(rootNode))
              setNewRoot(rootTier, ordering, rootNode)
            else
              deleteFromExistingTier(rootTier, ordering, rootNode)
        }
      }

      attempt()
    }

    completionPromise.completeWith(fcomplete)
  }
}

object JoinFinalizationAction extends RegisteredTypeFactory with FinalizationActionFactory {
  val typeUUID: UUID = UUID.fromString("C9EA4384-74A9-4044-8C64-7641D328F529")

  def createFinalizationAction(client: AspenClient,
                               txd: TransactionDescription,
                               data: Array[Byte]): FinalizationAction = {
    val (rootManager, tier, minimum, ptr) = decode(client, data)
    new JoinFinalizationAction(client, txd, rootManager, tier, minimum, ptr)
  }

  /** Reads the payload written by `encode`. Also used by `TailRemovalFinalizationAction`, which shares the format. */
  private[tkvl] def decode(client: AspenClient, data: Array[Byte]): (RootManager, Int, Key, ObjectPointer) = {
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    val msb = bb.getLong()
    val lsb = bb.getLong()
    val tier = bb.getInt()
    val kind = TreeKind.fromCode(bb.get())
    val elen = bb.getInt()
    val klen = bb.getInt()
    val emgr = new Array[Byte](elen)
    val karr = new Array[Byte](klen)
    bb.get(emgr)
    bb.get(karr)
    val ptr = ObjectPointer.fromByteBuffer(bb)
    if !Root.pointerMatchesKind(kind, ptr) then
      throw new IllegalArgumentException(s"Node pointer $ptr does not match tree kind $kind")

    val rootManagerTypeUUID = new UUID(msb, lsb)

    val factory = client.typeRegistry.getType[RootManagerFactory](rootManagerTypeUUID).get

    (factory.createRootManager(client, emgr), tier, Key(karr), ptr)
  }

  def addToTransaction(mgr: RootManager,
                       tier: Int,
                       deleteMinimum: Key,
                       deleteNode: ObjectPointer,
                       tx: Transaction): Unit =
    tx.addFinalizationAction(FinalizationActionId(typeUUID), Some(encode(mgr, tier, deleteMinimum, deleteNode)))

  /** The finalization action's payload. The tree kind is written so the node pointer can be checked against it. */
  private[tkvl] def encode(mgr: RootManager, tier: Int, deleteMinimum: Key, deleteNode: ObjectPointer): Array[Byte] = {
    val emgr = mgr.encode()
    val arr = new Array[Byte](8 + 8 + 4 + 1 + 4 + 4 + emgr.length + deleteMinimum.bytes.length + deleteNode.encodedSize)
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    bb.putLong(mgr.typeId.uuid.getMostSignificantBits)
    bb.putLong(mgr.typeId.uuid.getLeastSignificantBits)
    bb.putInt(tier)
    bb.put(TreeKind.of(deleteNode).code)
    bb.putInt(emgr.length)
    bb.putInt(deleteMinimum.bytes.length)
    bb.put(emgr)
    bb.put(deleteMinimum.bytes)
    deleteNode.encodeInto(bb)
    arr
  }

}

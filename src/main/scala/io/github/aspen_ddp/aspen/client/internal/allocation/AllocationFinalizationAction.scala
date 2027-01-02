package io.github.aspen_ddp.aspen.client.internal.allocation

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, FinalizationAction,
                                         FinalizationActionFactory, InvalidObject, RegisteredTypeFactory, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.TransactionDescription

/** Records a new object in its pool's allocation tree, in a batch with the other inserts that wait for the same pool
  * (`StoragePool.allocationTreeInserts`). At least once, and possibly long after the allocating transaction was
  * finalized. It completes once the transaction that holds the entry has committed, or if there is nothing to record
  * (`AllocationFinalizationAction.record`). A failure fails the action, and the driver starts the finalizer again
  * (FinalizerRunner.start)
  */
class AllocationFinalizationAction(val client: AspenClient,
                                   val txd: TransactionDescription,
                                   val newObject: ObjectPointer) extends FinalizationAction {

  private val entry = new AllocationTreeEntry[ObjectPointer](client, newObject.poolId, Key(newObject.id.toBytes),
    newObject, _.allocationTreeInserts)

  logger.debug(s"Created AllocationFinalizationAction for Tx ${txd.transactionId}, object ${newObject.id}")

  def complete: Future[Unit] = entry.complete

  def execute(): Unit = entry.record()

  /** Takes the insert out of the queue and fails the action, unless it is in a batch already */
  override def cancel(): Unit = entry.cancel()
}

object AllocationFinalizationAction extends RegisteredTypeFactory with FinalizationActionFactory {
  val typeUUID: UUID = UUID.fromString("821049AD-D2A8-4D17-8080-E01A4678C8B2")

  /** How long a batch waits for its objects' metadata. A read does not fail while its object's stores are silent or
    * have yet to apply the allocation, and the other entries of the batch, and the node's next ones, must not wait for
    * as long. Far longer than a read takes on a busy host: one that is given up is made again from the start
    */
  private val MetadataReadTimeout: FiniteDuration = 5.seconds

  /** The batcher of the inserts into a pool's allocation tree */
  private[aspen] def batcher(client: AspenClient,
                             poolId: PoolId,
                             allocationTree: TieredKeyValueList,
                             readTimeout: FiniteDuration = MetadataReadTimeout): AllocationTreeBatcher[ObjectPointer] =
    AllocationTreeEntry.batcher(client, allocationTree, s"Allocation tree inserts of pool ${poolId.uuid}"):
      record(client, allocationTree, _, readTimeout)

  /** Records objects, each under its key, in one transaction, whichever nodes of `tree` hold the keys. Yields the keys
    * it did not record, each with the reason. For each object:
    *  - its entry is already present with this pointer: an earlier run recorded it, and nothing is staged for it
    *  - the object reads: a checked insert, with a shared lock on the object's revision as just read
    *  - the read proves it deleted (`InvalidObject.provesDeletion`): there is nothing to record
    *  - any other read failure, a timeout included: it is not recorded, unless its entry is present
    *
    * Makes no transaction if nothing is left to insert. The tree is searched for the unread objects' entries before
    * the insert: that read is untimed, so nothing waits for it once the insert has committed.
    *
    * A read straight after resolution can precede the stores applying the allocation. Its commit voters then answer
    * `AllocationPending`, not `ObjectNotFound`, and the read waits for them to apply it (BaseReadDriver re-reads such
    * a store, which parks the re-read): a live object is never taken to be gone (skipping its entry would lose it on
    * repair and rebuild). Residual: an object already below
    * writeThreshold live copies reads as deleted and gets no entry; it was unreadable already.
    *
    * Neither the insert of an absent key (`DoesNotExist`) nor the lock is a pin, so the transaction is marked
    * replay-safe: once an object is deleted its revision lock fails, so a replay or a later run never leaves an
    * orphan entry (transaction-requirements 9.4). The lock is shared: it fails on a deleted or changed object
    * just as an exclusive one does, and two runs of an action (a leader's and a recovery driver's finalizer) do not
    * collide on it. A concurrent writer of the object, such as a deletion straight after the allocation, waits at each
    * store for the lock's release rather than colliding with it (Tx.awaitableHolders); this transaction still collides
    * with a writer that voted first, and fails whole. The retry finds the object changed or proven deleted.
    */
  private[allocation] def record(client: AspenClient,
                                 tree: TieredKeyValueList,
                                 entries: List[(Key, ObjectPointer)],
                                 readTimeout: FiniteDuration): Future[Map[Key, Throwable]] =
    given ExecutionContext = client.clientContext
    val reader = client.withReadTimeout(readTimeout)
    for
      read <- Future.traverse(entries): (key, pointer) =>
                reader.readMetadata(pointer).transform(result => Success((key, pointer, result)))
      live = read.collect { case (key, pointer, Success(state)) => (key, pointer, state.revision) }
      unread = read.collect:
        case (key, pointer, Failure(cause)) if !provesDeletion(cause) => (key, pointer, cause)
      present <- presentAmong(tree, unread.map((key, pointer, _) => key -> pointer))
      _ <- if live.isEmpty then Future.unit else insert(client, tree, live)
    yield
      unread.collect { case (key, _, cause) if !present.contains(key) => key -> cause }.toMap

  private def provesDeletion(cause: Throwable): Boolean = cause match
    case e: InvalidObject => e.provesDeletion
    case _ => false

  private def insert(client: AspenClient,
                     tree: TieredKeyValueList,
                     live: List[(Key, ObjectPointer, ObjectRevision)]): Future[Unit] =
    given ExecutionContext = client.clientContext
    client.transact: tx =>
      given Transaction = tx
      tx.replaySafe("cannot add the entry once the object is deleted: its revision lock fails")
      val inserts = live.map: (key, pointer, _) =>
        val value = Value(pointer.toArray)
        TKVLInsert(key, value, replaces = Some(held => Option.unless(isFor(held, pointer))(value)))
      tree.prepareUpdatesReporting(inserts, Nil).map: held =>
        live.foreach: (key, pointer, revision) =>
          if !held(key).exists(vs => isFor(vs.value, pointer)) then
            // An object can be a node of this very tree, and one that the batch updates: the node's update then
            // requires it to exist, and a lock on it would conflict. The locks come last, once all updates are staged
            try tx.sharedLockRevision(pointer, revision)
            catch case _: ConflictingRequirements => ()

  /** The keys of `entries` that the tree holds with their pointer, none if it cannot be read. Reads each node once */
  private def presentAmong(tree: TieredKeyValueList, entries: List[(Key, ObjectPointer)]): Future[Set[Key]] =
    given ExecutionContext = tree.client.clientContext

    def scan(rest: List[(Key, ObjectPointer)], found: Set[Key]): Future[Set[Key]] = rest match
      case Nil => Future.successful(found)
      case (first, _) :: _ =>
        tree.getContainingNode(first).flatMap:
          case None => Future.successful(found)
          case Some(node) =>
            val (here, elsewhere) = rest.partition((key, _) => key == first || node.keyInRange(key))
            val held = here.collect:
              case (key, pointer) if node.get(key).exists(vs => isFor(vs.value, pointer)) => key
            scan(elsewhere, found ++ held)

    scan(entries, Set()).recover(_ => Set())

  private def isFor(held: Value, pointer: ObjectPointer): Boolean =
    java.util.Arrays.equals(held.bytes, pointer.toArray)

  def createFinalizationAction(client: AspenClient,
                               txd: TransactionDescription,
                               data: Array[Byte]): FinalizationAction = {
    val bb = ByteBuffer.wrap(data)
    bb.order(ByteOrder.BIG_ENDIAN)
    val newObject = ObjectPointer.fromByteBuffer(bb)

    new AllocationFinalizationAction(client, txd, newObject)
  }

  // Added by TransactionBuilder.addAllocatingObject for every allocated object

}

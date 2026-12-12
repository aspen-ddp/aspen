package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectState, ReadLocks, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{DoesNotExist, KeyRevision}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** The transaction ids a held-object proof runs under: one for all the keys' proof, one for the object level */
final case class HeldProofIds(keys: TransactionId, objectLevel: TransactionId):
  def all: Set[TransactionId] = Set(keys, objectLevel)

object HeldProofIds:
  def fresh(): HeldProofIds = HeldProofIds(TransactionId(java.util.UUID.randomUUID()),
                                           TransactionId(java.util.UUID.randomUUID()))

/** Proof transactions: the repair scan's fallback for parts of an object that stay locked across
  * `RepairPolicy.proofAfterDeferrals` passes.
  *
  * Each is an ordinary transaction from the repairing host's client that requires what a read saw and changes nothing
  * else. Its requirements take the same locks a real write of those parts does, so it commits only if a write
  * threshold of stores agreed with the read on them at that moment: the read is then current on those parts, and the
  * scan reconciles them from it (still under the snapshot check). An abort means they were changing; a later pass
  * tries again.
  *
  * The key and object-level proofs change no content (only the object's timestamp moves, for the object-level proof's
  * refcount update). So all of them disable missed-update tracking (`AspenClient.newRepairTransaction`) and cannot
  * create repair entries. Each completes with true when the proof committed, false otherwise.
  *
  * None carries a pin (the object-level proof sets the refcount it requires), and none needs one: a replay changes
  * nothing either, so every proof is marked `replaySafe`.
  */
object RepairProofs extends Logging:

  /** `KeyRevision(key, revision)`, or `DoesNotExist(key)` when the read saw the key absent, on an update with no
    * operations
    */
  def proveKey(client: AspenClient, ptr: KeyValueObjectPointer, key: Key,
               readRevision: Option[ObjectRevision]): Future[Boolean] =
    val requirement = readRevision match
      case Some(revision) => KeyRevision(key, revision)
      case None => DoesNotExist(key)
    prove(client, s"key of ${ptr.id}")(_.update(ptr, None, None, List(requirement), Nil))

  /** The proofs of a held object (the write-hold path), under preset transaction ids so the holding stores can
    * recognise them and exempt them from the hold.
    *
    * All of `keys` are proven in one transaction under `ids.keys`: a KeyValue update with no operations holding a
    * `KeyRevision` (or `DoesNotExist`, for a key the read lacked) per key, as `proveKey` does. Then, if `objectLevel`,
    * the object-level proof of `proveObjectLevel` runs under `ids.objectLevel`. They run in sequence, never in
    * parallel (parallel proofs of one object would collide). Each proof stands alone: the result holds the keys only
    * if the key proof committed, and `objectLevel` only if the object-level proof committed.
    *
    * `keys` must be empty unless `read` is a KeyValueObjectState (the key proof is a KeyValue update);
    * otherwise this throws IllegalArgumentException.
    */
  def proveHeld(client: AspenClient, read: ObjectState, keys: Set[Key], objectLevel: Boolean,
                ids: HeldProofIds): Future[ReadLocks] =
    given ExecutionContext = client.clientContext
    val keysProof: Future[Boolean] =
      if keys.isEmpty then Future.successful(false)
      else
        read match
          case kvos: KeyValueObjectState =>
            val reqs = keys.toList.map: key =>
              kvos.contents.get(key) match
                case Some(v) => KeyRevision(key, v.revision)
                case None => DoesNotExist(key)
            prove(client, s"keys of ${read.pointer.id}", Some(ids.keys))(
              _.update(kvos.pointer, None, None, reqs, Nil))
          case _ =>
            throw new IllegalArgumentException(s"Key proofs need a KeyValue read, not ${read.pointer.id}")
    keysProof.flatMap: keysCommitted =>
      val levelProof =
        if objectLevel then proveObjectLevelAs(client, read, Some(ids.objectLevel)) else Future.successful(false)
      levelProof.map: levelCommitted =>
        ReadLocks(if keysCommitted then keys else Set(), levelCommitted)

  /** The object level of either object type: its refcount and its revision (a DataObject's data, a KeyValue object's
    * min, max, left and right), proven together in one transaction, as of one moment. Neither part covers the other:
    * a refcount change moves no revision, and a write moving the revision leaves the refcount as it was.
    *
    *  - A `RefcountUpdate` requiring the read's refcount and setting that same refcount. Its exclusive object lock is
    *    the one every refcount change takes. It is a real write: a backend commit that raises the object timestamp.
    *  - A `SharedRevisionLock` of the read's revision. Its check fails at every store that applied a later write moving
    *    the revision (a DataObject's data write; a KeyValue object's min, max, left or right change, each of which
    *    requires a revision, Q8). The refcount update's exclusive lock already collides with every write lock, so a
    *    shared lock suffices: it adds the revision check and, beside the transaction's own exclusive lock, excludes
    *    nothing more an exclusive one would.
    *
    * A lock beside an update of one object is refused, but a refcount update is not an update in that sense
    * (`TransactionBuilder`, `DescriptionValidator`), so both fit in one transaction. Keys have proofs of their own
    */
  def proveObjectLevel(client: AspenClient, read: ObjectState): Future[Boolean] =
    proveObjectLevelAs(client, read, None)

  private def proveObjectLevelAs(client: AspenClient, read: ObjectState, id: Option[TransactionId]): Future[Boolean] =
    prove(client, s"object level of ${read.pointer.id}", id): tx =>
      tx.setRefcount(read.pointer, read.refcount, read.refcount)
      tx.sharedLockRevision(read.pointer, read.revision)

  /** The transaction a proof is built on: missed-update tracking disabled */
  private[repair] def newProofTransaction(client: AspenClient): Transaction = client.newRepairTransaction()

  /** `id`: the transaction id to commit under, or a fresh one */
  private def prove(client: AspenClient, what: String, id: Option[TransactionId] = None)(
      build: Transaction => Unit): Future[Boolean] =
    given ExecutionContext = client.clientContext
    Future.unit
      .flatMap: _ =>
        val tx = id match
          case Some(txid) => client.newRepairTransaction(txid)
          case None => newProofTransaction(client)
        tx.replaySafe("repair proof changes nothing")
        build(tx)
        tx.commit()
      .map: _ =>
        logger.info(s"Repair proof of the $what committed")
        true
      .recover:
        case _: TransactionAborted =>
          logger.debug(s"Repair proof of the $what aborted")
          false
        case NonFatal(err) =>
          logger.info(s"Repair proof of the $what failed: $err")
          false

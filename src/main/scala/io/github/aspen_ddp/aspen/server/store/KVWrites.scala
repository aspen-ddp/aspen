package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueOperation, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionId, TransactionRequirement}
import scribe.Logging

/** What a KeyValueUpdate's operations change on one object. A store locks these like requirements: a transaction's
  * operations are applied in each store's own commit order, so two committed transactions writing the same key, or
  * the same object-level field, could otherwise leave the stores with different contents and nothing to repair.
  *
  * @param keys        Keys named by an Insert or Delete
  * @param objectLevel Whether any operation changes the object's minimum, maximum, left or right
  * @param carries     Whether any Insert carries a key's revision (CarriedRevisions): noted in this pass so the
  *                    carried-revision rule costs an update that carries nothing no pass of its own
  */
final case class KVWrites(keys: Set[Key], objectLevel: Boolean, carries: Boolean = false)

object KVWrites extends Logging {

  /** Only the operations' kinds and keys are used, so the revision and timestamp they are decoded with don't matter */
  private val decodeRevision = ObjectRevision(TransactionId(new java.util.UUID(0, 0)))

  def of(ops: List[KeyValueOperation]): KVWrites =
    var keys = Set[Key]()
    var objectLevel = false
    var carries = false
    ops.foreach {
      case o: Insert =>
        keys += o.key
        if o.revision.nonEmpty then carries = true
      case o: Delete => keys += o.key
      case _ => objectLevel = true
    }
    KVWrites(keys, objectLevel, carries)

  def decode(data: DataBuffer): KVWrites = of(KeyValueOperation.decode(data.asReadOnlyBuffer(), decodeRevision, HLCTimestamp(0)))

  /** The writes of each KeyValueUpdate whose object data is present. An undecodable update is skipped: its check
    * fails, so its transaction never votes commit or takes locks
    */
  def from(requirements: List[TransactionRequirement],
           objectUpdates: Map[ObjectId, DataBuffer]): Map[ObjectId, KVWrites] =
    requirements.iterator.collect { case r: KeyValueUpdate => r.objectPointer.id }.flatMap { oid =>
      objectUpdates.get(oid).flatMap { data =>
        try Some(oid -> decode(data))
        catch
          case e: Throwable =>
            logger.error(s"Undecodable KeyValue operations for object $oid: $e")
            None
      }
    }.toMap
}

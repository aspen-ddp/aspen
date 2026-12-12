package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import java.util.UUID

/** Per-store write-hold state. Single-threaded: owned by the store's executor.
  *
  * A hold on an object delays the vote of every transaction that neither the hold admits nor
  * exempts. A proof exempt in any hold on the object passes all holds on it.
  */
final class WriteHolds:

  private case class Hold(oid: ObjectId,
                          exempt: Set[TransactionId],
                          admitted: Set[TransactionId],
                          expiresAtNanos: Long)

  private var byId: Map[UUID, Hold] = Map()
  private var byObject: Map[ObjectId, Set[UUID]] = Map()

  def isEmpty: Boolean = byId.isEmpty

  def heldObjects: Set[ObjectId] = byObject.keySet

  /** The expiry of the open hold `holdId`, if it is open */
  def expiresAt(holdId: UUID): Option[Long] = byId.get(holdId).map(_.expiresAtNanos)

  /** Idempotent: reopening a known id changes nothing. */
  def open(holdId: UUID, oid: ObjectId, exempt: Set[TransactionId], expiresAtNanos: Long): Unit =
    if !byId.contains(holdId) then
      byId += holdId -> Hold(oid, exempt, Set(), expiresAtNanos)
      byObject += oid -> (byObject.getOrElse(oid, Set()) + holdId)

  def admit(holdId: UUID, txids: Set[TransactionId]): Option[ObjectId] =
    byId.get(holdId).map: h =>
      byId += holdId -> h.copy(admitted = h.admitted ++ txids)
      h.oid

  def release(holdId: UUID): Option[ObjectId] =
    byId.get(holdId).map: h =>
      remove(holdId, h)
      h.oid

  def expire(nowNanos: Long): Set[ObjectId] =
    val expired = byId.filter((_, h) => h.expiresAtNanos <= nowNanos)
    expired.foreach((id, h) => remove(id, h))
    expired.values.map(_.oid).toSet

  def clear(): Set[ObjectId] =
    val objects = byObject.keySet
    byId = Map()
    byObject = Map()
    objects

  /** True when some hold on oid does not admit txid, and txid is exempt in no hold on oid. */
  def holds(oid: ObjectId, txid: TransactionId): Boolean =
    byObject.get(oid) match
      case None => false
      case Some(ids) =>
        val hs = ids.iterator.map(byId)
        val all = hs.toList
        !all.exists(_.exempt.contains(txid)) && all.exists(h => !h.admitted.contains(txid))

  private def remove(holdId: UUID, h: Hold): Unit =
    byId -= holdId
    val rest = byObject.getOrElse(h.oid, Set()) - holdId
    if rest.isEmpty then byObject -= h.oid else byObject += h.oid -> rest

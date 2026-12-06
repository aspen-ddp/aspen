package io.github.aspen_ddp.aspen.common.transaction

import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueOperation, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{FullContentLock, KeyRequirement, KeyRevision}

/** The carried-revision rule for KeyValue updates, shared by TransactionBuilder (which refuses a violation with
  * UnprovenCarriedRevision) and the stores' RequirementsChecker (which refuses it with CarriedRevisionRefused, at the
  * vote and at the apply re-check, so a client that bypasses the builder cannot issue one).
  *
  * An Insert that carries a key's revision (a TKVL split or join moving the key) is accepted only when both hold:
  *  - the update has a required revision or the transaction allocates the object, so the object-revision test of
  *    RequirementsApplyer.appliedBy decides for every update that carries revisions;
  *  - a requirement on a different object of the same transaction states KeyRevision(key, revision), in its key
  *    requirements or its FullContentLock. The source's stores enforce it when they vote, so a committed carried
  *    revision was the key's revision at commit. The carrying object never proves its own carry.
  */
object CarriedRevisions:
  enum Violation:
    case NotRevisionMoving(key: Key)
    case Unproven(key: Key, revision: ObjectRevision)

  /** A transaction's proofs, built at most once and only when asked. A store's Tx supplies them from its whole
    * description (`txd.requirements`): the requirements a store checks are only those on objects it hosts, which
    * need not include a move's source (it may be in another pool)
    */
  trait Proofs:
    def carryProofs: Map[(Key, ObjectRevision), Set[ObjectId]]

  object Proofs:
    def of(requirements: List[TransactionRequirement]): Proofs = new Proofs:
      lazy val carryProofs = CarriedRevisions.proofs(requirements)

  /** The proofs that `requirements` (a whole transaction description) state */
  def proofs(requirements: List[TransactionRequirement]): Map[(Key, ObjectRevision), Set[ObjectId]] =
    proofs(requirements.collect { case kv: KeyValueUpdate => (kv.objectPointer.id, kv.contentLock, kv.requirements) })

  /** Each (key, revision) a KeyRevision or FullContentLock entry states, with the objects stating it */
  def proofs(updates: Iterable[(ObjectId, Option[FullContentLock], List[KeyRequirement])])
      : Map[(Key, ObjectRevision), Set[ObjectId]] =
    updates.foldLeft(Map.empty[(Key, ObjectRevision), Set[ObjectId]]) { case (m, (oid, lock, reqs)) =>
      val stated = lock.iterator.flatMap(_.fullContents) ++ reqs.iterator.collect { case kr: KeyRevision => kr }
      stated.foldLeft(m) { (m, kr) =>
        val k = (kr.key, kr.revision)
        m.updated(k, m.getOrElse(k, Set.empty) + oid)
      }
    }

  /** True if some Insert of `ops` carries a revision: the only updates the rule concerns */
  def carries(ops: List[KeyValueOperation]): Boolean =
    ops.exists:
      case i: Insert => i.revision.nonEmpty
      case _ => false

  /** The first carried Insert of `ops` (an update of `objectId`) the rule refuses. `proofs` is evaluated only when
    * `ops` hold a carried Insert (only an Insert carries a revision), and then once
    */
  def violation(objectId: ObjectId, requiredRevision: Option[ObjectRevision], allocated: Boolean,
                ops: List[KeyValueOperation],
                proofs: => Map[(Key, ObjectRevision), Set[ObjectId]]): Option[Violation] =
    if !carries(ops) then
      None
    else
      val stated = proofs
      ops.iterator.flatMap {
        case i: Insert if i.revision.nonEmpty =>
          val r = i.revision.get
          if requiredRevision.isEmpty && !allocated then
            Some(Violation.NotRevisionMoving(i.key))
          else if !stated.get((i.key, r)).exists(_.exists(_ != objectId)) then
            Some(Violation.Unproven(i.key, r))
          else
            None
        case _ => None
      }.nextOption()

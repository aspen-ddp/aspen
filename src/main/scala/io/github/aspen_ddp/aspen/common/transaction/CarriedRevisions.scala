package io.github.aspen_ddp.aspen.common.transaction

import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueOperation, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{FullContentLock, KeyRequirement, KeyRevision}

/** The carried-revision rule for KeyValue updates, shared by TransactionBuilder (which refuses a violation with
  * UnprovenCarriedRevision) and the stores' RequirementsChecker (which refuses it with CarriedRevisionRefused, at the
  * vote and at the apply re-check, so a client that bypasses the builder cannot issue one).
  *
  * An Insert that carries a key's revision (a TKVL split or join moving the key) is accepted only when both hold:
  *  - the update has a required revision or the transaction allocates the object, as 2.5's blind-write rule needs.
  *    With a required revision the update moves the object's revision, which RequirementsApplyer.appliedBy tests and
  *    repair compares. A KeyValue allocation does not move it (the object keeps ObjectRevision.Allocating, and a store
  *    that missed the allocation lacks the object), so an allocated node whose entries are all carried shows appliedBy
  *    no trace of the transaction. That is tolerated: every move also updates its source at a required revision, which
  *    does show it, and a proof of commit is best-effort (paxos-transactions P15; UnackedCommits covers the rest);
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

  /** True if `op` is an Insert that carries a revision: the only operations the rule concerns. Callers test it in a
    * pass over the operations they already make (KVWrites.of, TransactionBuilder's operation scan), so an update that
    * carries nothing pays for no extra pass
    */
  def carried(op: KeyValueOperation): Boolean = op match
    case i: Insert => i.revision.nonEmpty
    case _ => false

  /** The first carried Insert of `ops` (an update of `objectId`) the rule refuses. Callers ask only for updates that
    * carry a revision (see `carried`). `proofs` is evaluated at the first carried Insert, and then once
    */
  def violation(objectId: ObjectId, requiredRevision: Option[ObjectRevision], allocated: Boolean,
                ops: List[KeyValueOperation],
                proofs: => Map[(Key, ObjectRevision), Set[ObjectId]]): Option[Violation] =
    lazy val stated = proofs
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

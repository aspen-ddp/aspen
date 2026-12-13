package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRefcount, ObjectRevision, ReadError, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.Varint

/** FROZEN REFERENCE COPY of KeyValueObjectReader.restoreObject and KeyValueObjectReader.resolve (plus the
  * matching-store selection and refcount/timestamp choice of BaseObjectReader.attemptRestore) as they were at the base
  * commit of the kv-read-path-performance work. KeyValueRestoreEquivalenceSuite compares the production reader against
  * it. It is self-contained: it has its own store-state record and its own copy of the reply decoder
  * (KeyValueObjectStoreState.StoreKeyValueObjectContent.apply), so changes to those production classes cannot move it.
  * It is deliberately unoptimised and must NOT be "fixed" or edited to follow the production code: if the
  * production reader's behaviour changes, the suite is meant to fail and the change must be justified on its own.
  */
object KeyValueRestoreOracle {

  /** Stands for BaseObjectReader.NotRestorable */
  final case class NotRestorable(reason: String) extends Throwable

  private case class Segment(revision: ObjectRevision, timestamp: HLCTimestamp, storeID: StoreId, data: Value)

  private case class Restorable(revision: ObjectRevision, timestamp: HLCTimestamp, slices: List[(Byte, Value)])

  final case class OValue(value: Value, revision: ObjectRevision, timestamp: HLCTimestamp)

  final case class Restored(min: Option[Key], max: Option[Key], left: Option[Value], right: Option[Value],
                            contents: Map[Key, OValue])

  /** Stands for ObjectEncodingError */
  final case class OracleEncodingError() extends Throwable

  final class Content(val minimum: Option[Key], val maximum: Option[Key], val left: Option[Value],
                      val right: Option[Value], val contents: Map[Key, OValue])

  /** Frozen stand-in for KeyValueObjectStoreState: what one store's Right reply says */
  final class OracleStoreState(val storeId: StoreId, val revision: ObjectRevision, val refcount: ObjectRefcount,
                               val timestamp: HLCTimestamp, val lockedWriteTransactions: Set[TransactionId],
                               val readLockKeys: Set[Key], val readLockObjectLevel: Boolean, val kvoss: Content)

  /** Decodes one reply. Left(true): ObjectNotFound/ObjectMismatch, Left(false): CorruptedObject, which is also what an
    * undecodable body becomes (BaseObjectReader.receiveReadResponse)
    */
  def decodeReply(response: ReadResponse): Either[Boolean, OracleStoreState] = response.result match
    case Left(ReadError.ObjectNotFound | ReadError.ObjectMismatch) => Left(true)
    case Left(ReadError.CorruptedObject) => Left(false)
    case Left(e) => throw new IllegalArgumentException(s"oracle does not model $e")
    case Right(cs) =>
      try Right(new OracleStoreState(response.fromStore, cs.revision, cs.refcount, cs.timestamp,
        cs.lockedWriteTransactions, cs.lockedKeys, cs.objectLocked, decodeContent(cs.objectData)))
      catch case _: OracleEncodingError => Left(false)

  // Frozen copy of KeyValueObjectStoreState.StoreKeyValueObjectContent.apply (and of the empty-body case)
  private def decodeContent(objectData: Option[io.github.aspen_ddp.aspen.common.DataBuffer]): Content = objectData match {
    case None => new Content(None, None, None, None, Map())
    case Some(db) =>
      val bb = db.asReadOnlyBuffer()

      if (bb.limit() == 0) {
        return new Content(None, None, None, None, Map())
      }

      if (bb.limit() < 2)
        throw OracleEncodingError()

      def getBytes: Array[Byte] = {
        if (bb.limit() == 0)
          throw OracleEncodingError()
        val len = Varint.getUnsignedInt(bb)
        val arr = new Array[Byte](len)
        if (bb.limit() < arr.length)
          throw OracleEncodingError()
        bb.get(arr)
        arr
      }

      def getKey: Key = Key(getBytes)
      def getValue: Value = Value(getBytes)

      def getContent: (Key, OValue) = {
        if (bb.limit() < 16 + 8)
          throw OracleEncodingError()
        val msb = bb.getLong
        val lsb = bb.getLong
        val revision = ObjectRevision(TransactionId(new UUID(msb, lsb)))
        val timestamp = HLCTimestamp(bb.getLong)
        val key = getKey
        val value = getValue
        key -> OValue(value, revision, timestamp)
      }
      val mask = bb.get()

      val min   = if ((mask & 1 << 0) != 0) Some(getKey) else None
      val max   = if ((mask & 1 << 1) != 0) Some(getKey) else None
      val left  = if ((mask & 1 << 2) != 0) Some(getValue) else None
      val right = if ((mask & 1 << 3) != 0) Some(getValue) else None

      val ncontents = Varint.getUnsignedInt(bb)

      var content: Map[Key, OValue] = Map()

      for (_ <- 0 until ncontents) {
        content += getContent
      }

      new Content(min, max, left, right, content)
  }

  /** Left means NotRestorable */
  def restore(ida: IDA, threshold: Int, width: Int,
              matching: List[OracleStoreState],
              all: List[OracleStoreState]): Either[String, Restored] =
    try Right(restoreObject(ida, threshold, width, matching, all))
    catch case NotRestorable(reason) => Left(reason)

  private def restoreObject(ida: IDA, threshold: Int, width: Int,
                            matchingStoreStates: List[OracleStoreState],
                            allStoreStates: List[OracleStoreState]): Restored = {
    val storeStates = allStoreStates

    val min = if (matchingStoreStates.count(_.kvoss.minimum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.kvoss.minimum.nonEmpty).flatMap(_.kvoss.minimum)
    else
      None

    val max = if (matchingStoreStates.count(_.kvoss.maximum.nonEmpty) >= threshold)
      matchingStoreStates.find(_.kvoss.maximum.nonEmpty).flatMap(_.kvoss.maximum)
    else
      None

    val left = if (matchingStoreStates.head.kvoss.left.nonEmpty) {
      val lleft = matchingStoreStates.flatMap { ss => ss.kvoss.left.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lleft.size < threshold)
        throw NotRestorable(s"KVObject left object attribute is below threshold")
      else
        Some(Value(ida.restoreArray(lleft)))
    } else {
      None
    }

    val right = if (matchingStoreStates.head.kvoss.right.nonEmpty) {
      val lright = matchingStoreStates.flatMap { ss => ss.kvoss.right.map(v => ss.storeId.poolIndex -> v.bytes) }

      if (lright.size < threshold)
        throw NotRestorable(s"KVObject right object attribute is below threshold")
      else {
        Some(Value(ida.restoreArray(lright)))
      }
    } else {
      None
    }

    val kvrestores = storeStates.foldLeft(Map[Key, List[Segment]]()) { (m, ss) =>
      ss.kvoss.contents.iterator.foldLeft(m) { (subm, v) =>
        val x = subm.get(v._1) match {
          case None => Segment(v._2.revision, v._2.timestamp, ss.storeId, v._2.value) :: Nil
          case Some(l) => Segment(v._2.revision, v._2.timestamp, ss.storeId, v._2.value) :: l
        }
        subm + (v._1 -> x)
      }
    }.map(t => t._1 -> resolve(t._1, threshold, width, storeStates, t._2))

    val contents = kvrestores.foldLeft(Map[Key,OValue]()) { (m, t) => t._2 match {
      case None => m
      case Some(r) =>
        val v = Value(ida.restoreArray(r.slices.map(t => t._1 -> t._2.bytes)))
        m + (t._1 -> OValue(v, r.revision, r.timestamp))
    }}

    Restored(min, max, left, right, contents)
  }

  private def anyStoreHasLocked(rev: ObjectRevision, storeStates: List[OracleStoreState]): Boolean = {
    storeStates.exists(_.lockedWriteTransactions.contains(TransactionId(rev.lastUpdateTxUUID)))
  }

  private def resolve(key: Key, threshold: Int, width: Int,
                      storeStates: List[OracleStoreState],
                      segments: List[Segment]): Option[Restorable] = if (segments.isEmpty) None else {

    val byRevision = segments.groupBy(_.revision)

    byRevision.valuesIterator.find(_.size >= threshold) match
      case Some(matches) =>
        Some(Restorable(matches.head.revision, matches.head.timestamp, matches.map(s => s.storeID.poolIndex -> s.data)))

      case None =>
        // Deliberate change (2026-12-12): the frozen rule declared the key deleted once no revision could still reach
        // the threshold, which reported a key rewritten between replies taken at different times (three revisions,
        // no lock held) as deleted. Absence now needs a threshold of replies lacking the key, as a revision does
        val lacking = storeStates.size - segments.size

        if lacking < threshold || byRevision.keysIterator.exists(anyStoreHasLocked(_, storeStates)) then
          throw NotRestorable(s"KVObject $key is below threshold")
        else
          None // Item deleted
  }

  /** The outcome BaseObjectReader.restore/attemptRestore reaches over the replies received so far (readTime, which is
    * wall-clock, is not modelled).
    */
  sealed trait Outcome
  case object Waiting extends Outcome
  case class Invalid(provesDeletion: Boolean) extends Outcome
  case object Corrupted extends Outcome
  case class Done(revision: ObjectRevision, refcount: ObjectRefcount, timestamp: HLCTimestamp, state: Restored,
                  readLockKeys: Set[Key], readLockObjectLevel: Boolean) extends Outcome

  /** `responses`: Left(true) is ObjectNotFound/ObjectMismatch, Left(false) is CorruptedObject */
  def outcome(ida: IDA, responses: Iterable[Either[Boolean, OracleStoreState]]): Outcome = {
    val width = ida.width
    val threshold = ida.consistentRestoreThreshold
    if responses.size < threshold then
      Waiting
    else
      val numErrors = responses.count(_.isLeft)
      if numErrors > width - threshold then
        val invalid = responses.count(r => r == Left(true))
        val corrupt = responses.count(r => r == Left(false))
        if invalid >= corrupt then Invalid(invalid > width - ida.writeThreshold) else Corrupted
      else
        val all = responses.collect { case Right(ss) => ss }.toList
        val matching = all.groupBy(_.revision).valuesIterator.find(_.size >= threshold).getOrElse(Nil)
        if matching.size < threshold then
          Waiting
        else
          val refcount = matching.foldLeft(ObjectRefcount(-1, 0))((ref, ss) =>
            if ss.refcount.updateSerial > ref.updateSerial then ss.refcount else ref)
          val timestamp = matching.map(_.timestamp).max
          restore(ida, threshold, width, matching, all) match
            case Left(_) => Waiting
            case Right(state) =>
              if refcount.count > 0 then
                Done(matching.head.revision, refcount, timestamp, state,
                  all.flatMap(_.readLockKeys).toSet, all.exists(_.readLockObjectLevel))
              else
                Invalid(true)
  }
}

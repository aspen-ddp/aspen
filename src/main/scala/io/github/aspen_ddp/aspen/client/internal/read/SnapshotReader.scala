package io.github.aspen_ddp.aspen.client.internal.read

import io.github.aspen_ddp.aspen.client.{ObjectReader, ObjectState, SnapshotNotStable, SnapshotRead, SnapshotResult}

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Deadline

/** Snapshot reads (AspenClient.readSnapshot): every requested object's committed state at one moment.
  *
  * Pass 1 reads every object with `plain`. Every later pass starts once every read of the one before has completed,
  * and covers every object: a DataObject flagged for a data re-read is read again with `plain` (a fresh candidate),
  * and every other object is validated with `settled` (metadata for Data and Metadata requests, the request's own
  * read for KeyValue ones). A validation that does not match its candidate (SnapshotMatch) changes the object: a
  * KeyValue or Metadata validation becomes its candidate, a DataObject is flagged for a data re-read. The read ends
  * at the first pass with no re-read and no change.
  *
  * Sound because every candidate reflects only transactions committed before the final pass began (stores serve
  * applied state only, and every candidate's reply arrived before it), and a settled read reflects every transaction
  * committed before it began. So a candidate its settled validation matches is its object's committed state at the
  * final pass's start (client/internal/CLAUDE.md, Snapshot reads)
  */
object SnapshotReader:

  private val Comment = "snapshot read"

  def run(reads: Seq[SnapshotRead[?]], plain: ObjectReader, settled: ObjectReader,
          deadline: Option[Deadline])(using ExecutionContext): Future[SnapshotResult] =
    val requests = reads.toVector
    val ids = requests.map(_.pointer.id)
    if ids.distinct.size != ids.size then
      Future.failed(new IllegalArgumentException(s"A snapshot read names an object more than once: $requests"))
    else if requests.isEmpty then
      Future.successful(new SnapshotResult(Vector(), 0, Vector()))
    else
      Future.sequence(requests.map(read(plain, _))).flatMap: candidates =>
        validate(requests, plain, settled, deadline, candidates, reread = Set(), changed = Nil, pass = 2)

  /** One pass after the first. `reread`: DataObjects to read again with data; `changed`: the objects the previous
    * pass found changed or re-read (one of them names a SnapshotNotStable) */
  private def validate(requests: Vector[SnapshotRead[?]], plain: ObjectReader, settled: ObjectReader,
                       deadline: Option[Deadline], candidates: Vector[ObjectState], reread: Set[Int],
                       changed: List[Int], pass: Int)(using ExecutionContext): Future[SnapshotResult] =
    if changed.nonEmpty && deadline.exists(_.isOverdue()) then
      Future.failed(new SnapshotNotStable(requests(changed.head).pointer))
    else
      val outcomes = requests.indices.map: i =>
        val request = requests(i)
        if reread.contains(i) then
          read(plain, request).map(s => Outcome(s, changed = false, needsData = false, fresh = true))
        else
          check(settled, request).map: v =>
            if SnapshotMatch.matches(candidates(i), v) then
              Outcome(candidates(i), changed = false, needsData = false, fresh = false)
            else
              request match
                case _: SnapshotRead.Data => Outcome(candidates(i), changed = true, needsData = true, fresh = false)
                case _ => Outcome(v, changed = true, needsData = false, fresh = false)
      Future.sequence(outcomes).flatMap: results =>
        val unsettled = results.indices.filter(i => results(i).changed || results(i).fresh).toList
        if unsettled.isEmpty then
          Future.successful(new SnapshotResult(results.map(_.state).toVector, pass, requests))
        else
          val next = results.indices.filter(i => results(i).needsData).toSet
          validate(requests, plain, settled, deadline, results.map(_.state).toVector, next, unsettled, pass + 1)

  private final case class Outcome(state: ObjectState, changed: Boolean, needsData: Boolean, fresh: Boolean)

  /** The request's own read */
  private def read(reader: ObjectReader, request: SnapshotRead[?]): Future[ObjectState] = request match
    case SnapshotRead.Data(p) => reader.read(p, Comment)
    case SnapshotRead.KeyValue(p) => reader.read(p, Comment)
    case SnapshotRead.Keys(p, keys) => reader.readKeys(p, keys, Comment)
    case SnapshotRead.KeyRange(p, start, end, ordering) => reader.readKeyRange(p, start, end, ordering, Comment)
    case SnapshotRead.Metadata(p) => reader.readMetadata(p, Comment)

  /** The request's validation: metadata suffices for a DataObject */
  private def check(reader: ObjectReader, request: SnapshotRead[?]): Future[ObjectState] = request match
    case SnapshotRead.Data(p) => reader.readMetadata(p, Comment)
    case other => read(reader, other)

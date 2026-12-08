package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.*
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.concurrent.Future
import scala.concurrent.duration.*

object SnapshotReaderSuite:

  /** The objects' current states, shared by a test's readers. `onCall(reader, method, id)` runs before each read
    * answers, so a test can change an object between passes; `failures` answers a (reader, method, id) with a failure
    */
  final class World:
    val states: mutable.Map[ObjectId, ObjectState] = mutable.Map()
    val calls: mutable.ArrayBuffer[(String, String, ObjectId)] = mutable.ArrayBuffer()
    var onCall: (String, String, ObjectId) => Unit = (_, _, _) => ()
    val failures: mutable.Map[(String, String, ObjectId), Throwable] = mutable.Map()
    /** (reader, method, id, the read's arguments) for reads that take any */
    val details: mutable.ArrayBuffer[(String, String, ObjectId, String)] = mutable.ArrayBuffer()

    def detail(reader: String, method: String, id: ObjectId, args: String): Unit =
      synchronized { details += ((reader, method, id, args)) }

    def count(reader: String, method: String, id: ObjectId): Int =
      synchronized { calls.count(_ == (reader, method, id)) }

    def answer[S](reader: String, method: String, id: ObjectId)(f: ObjectState => S): Future[S] =
      synchronized {
        calls += ((reader, method, id))
        onCall(reader, method, id)
        failures.get((reader, method, id)) match
          case Some(e) => Future.failed(e)
          case None => Future.successful(f(states(id)))
      }

  /** Answers from `world`; reads a snapshot read never makes throw */
  final class ScriptedReader(name: String, world: World) extends ObjectReader:
    def client: AspenClient = throw new UnsupportedOperationException

    def read(pointer: DataObjectPointer, comment: String): Future[DataObjectState] =
      world.answer(name, "read", pointer.id)(_.asInstanceOf[DataObjectState])

    def read(pointer: KeyValueObjectPointer, comment: String): Future[KeyValueObjectState] =
      world.answer(name, "read", pointer.id)(_.asInstanceOf[KeyValueObjectState])

    def readKeys(pointer: KeyValueObjectPointer, keys: List[Key], comment: String): Future[KeyValueObjectState] =
      world.detail(name, "readKeys", pointer.id, keys.toString)
      world.answer(name, "readKeys", pointer.id)(_.asInstanceOf[KeyValueObjectState])

    def readKeyRange(pointer: KeyValueObjectPointer, startKey: Key, endKey: Key, ordering: KeyOrdering,
                     comment: String): Future[KeyValueObjectState] =
      world.detail(name, "readKeyRange", pointer.id, s"$startKey..$endKey/$ordering")
      world.answer(name, "readKeyRange", pointer.id)(_.asInstanceOf[KeyValueObjectState])

    def readMetadata(pointer: ObjectPointer, comment: String): Future[MetadataObjectState] =
      world.answer(name, "readMetadata", pointer.id): s =>
        MetadataObjectState(s.pointer, s.revision, s.refcount, s.timestamp, s.readTimestamp)

    def readRange(pointer: DataObjectPointer, offset: Int, length: Option[Int],
                  comment: String): Future[DataObjectRangeState] = throw new UnsupportedOperationException
    def readRanges(pointer: DataObjectPointer, ranges: List[(Int, Int)],
                   comment: String): Future[List[DataObjectRangeState]] = throw new UnsupportedOperationException
    def readRangedWriteState(pointer: DataObjectPointer, writes: List[RangedWrite],
                             comment: String): Future[RangedWriteState] = throw new UnsupportedOperationException
    def readAppendPosition(pointer: DataObjectPointer, comment: String): Future[AppendPosition] =
      throw new UnsupportedOperationException

  def rev(n: Int): ObjectRevision = ObjectRevision(TransactionId(new UUID(5, n)))

class SnapshotReaderSuite extends AsyncFunSuite with Matchers:
  import ObjectStateEqualitySuite.{data, ptr}
  import SnapshotMatchSuite.{kv, kvPtr, t1, t2, vs}
  import SnapshotReaderSuite.*

  private val kk = Key("k")

  private def setup(): (World, ScriptedReader, ScriptedReader) =
    val w = new World
    (w, new ScriptedReader("plain", w), new ScriptedReader("settled", w))

  private def run(reads: Seq[SnapshotRead[?]], plain: ObjectReader, settled: ObjectReader,
                  deadline: Option[Deadline] = None): Future[SnapshotResult] =
    SnapshotReader.run(reads, plain, settled, deadline)

  private val pa = ptr(1)
  private val pc = ptr(3)
  private val aState = data(pointer = pa, revision = rev(1))
  private val cState = data(pointer = pc, revision = rev(3))
  private val bState = kv(Map(kk -> vs(rev(2), t1)), revision = rev(2))

  test("quiet objects take two passes") {
    val (w, plain, settled) = setup()
    w.states ++= List(pa.id -> aState, kvPtr.id -> bState)
    run(List(SnapshotRead.Data(pa), SnapshotRead.KeyValue(kvPtr)), plain, settled).map: r =>
      r.passes shouldBe 2
      w.count("plain", "read", pa.id) shouldBe 1
      w.count("plain", "read", kvPtr.id) shouldBe 1
      w.count("settled", "readMetadata", pa.id) shouldBe 1
      w.count("settled", "read", kvPtr.id) shouldBe 1
      r(SnapshotRead.Data(pa)) shouldBe aState
  }

  test("a data object changed between passes is re-read and validated") {
    val (w, plain, settled) = setup()
    w.states ++= List(pa.id -> aState, kvPtr.id -> bState)
    w.onCall = (reader, _, id) =>
      if reader == "settled" && id == pa.id && w.count("settled", "readMetadata", pa.id) == 1 then
        w.states(pa.id) = data(pointer = pa, revision = rev(9))
    run(List(SnapshotRead.Data(pa), SnapshotRead.KeyValue(kvPtr)), plain, settled).map: r =>
      r.passes shouldBe 4
      r(SnapshotRead.Data(pa)).revision shouldBe rev(9)
      w.count("plain", "read", pa.id) shouldBe 2
  }

  test("a kv object changed between passes takes its validation as the candidate") {
    val (w, plain, settled) = setup()
    w.states ++= List(pa.id -> aState, kvPtr.id -> bState)
    w.onCall = (reader, _, id) =>
      if reader == "settled" && id == kvPtr.id && w.count("settled", "read", kvPtr.id) == 1 then
        w.states(kvPtr.id) = kv(Map(kk -> vs(rev(2), t2)), revision = rev(2))
    run(List(SnapshotRead.Data(pa), SnapshotRead.KeyValue(kvPtr)), plain, settled).map: r =>
      r.passes shouldBe 3
      w.count("plain", "read", kvPtr.id) shouldBe 1
      r(SnapshotRead.KeyValue(kvPtr)).contents(kk).timestamp shouldBe t2
  }

  test("every object is validated again after any change") {
    val (w, plain, settled) = setup()
    w.states ++= List(pa.id -> aState, kvPtr.id -> bState, pc.id -> cState)
    w.onCall = (reader, _, id) =>
      if reader == "settled" && id == pa.id && w.count("settled", "readMetadata", pa.id) == 1 then
        w.states(pa.id) = data(pointer = pa, revision = rev(9))
    run(List(SnapshotRead.Data(pa), SnapshotRead.KeyValue(kvPtr), SnapshotRead.Data(pc)), plain, settled).map: r =>
      r.passes shouldBe 4
      w.count("settled", "read", kvPtr.id) shouldBe 3
      w.count("settled", "readMetadata", pc.id) shouldBe 3
  }

  test("a single object is validated") {
    val (w, plain, settled) = setup()
    w.states += pa.id -> aState
    run(List(SnapshotRead.Data(pa)), plain, settled).map: r =>
      r.passes shouldBe 2
      w.count("settled", "readMetadata", pa.id) shouldBe 1
  }

  test("empty request reads nothing") {
    val (w, plain, settled) = setup()
    run(Nil, plain, settled).map: r =>
      r.passes shouldBe 0
      r.states shouldBe empty
      w.calls shouldBe empty
  }

  test("duplicate pointers are refused") {
    val (w, plain, settled) = setup()
    w.states += pa.id -> aState
    recoverToSucceededIf[IllegalArgumentException](
      run(List(SnapshotRead.Data(pa), SnapshotRead.Metadata(pa)), plain, settled)
    ).map: r =>
      w.calls shouldBe empty
      r
  }

  test("a validation failure fails the snapshot read") {
    val (w, plain, settled) = setup()
    w.states += pa.id -> aState
    val missing = new InvalidObject(pa, provesDeletion = true)
    w.failures += ("settled", "readMetadata", pa.id) -> missing
    run(List(SnapshotRead.Data(pa)), plain, settled).failed.map: e =>
      e shouldBe theSameInstanceAs (missing)
  }

  test("never-stable objects fail with SnapshotNotStable at the deadline") {
    val (w, plain, settled) = setup()
    w.states += pa.id -> aState
    var n = 100
    w.onCall = (reader, _, id) =>
      if reader == "settled" then
        n += 1
        w.states(pa.id) = data(pointer = pa, revision = rev(n))
    val started = Deadline.now
    run(List(SnapshotRead.Data(pa)), plain, settled, Some(50.millis.fromNow)).failed.map: e =>
      e shouldBe a [SnapshotNotStable]
      e.asInstanceOf[SnapshotNotStable].pointer shouldBe pa
      (Deadline.now - started) should be < 5.seconds
  }

  test("keys, key range and metadata requests are read and validated with their own reads") {
    val (w, plain, settled) = setup()
    val rangePtr = KeyValueObjectPointer(ObjectId(new UUID(2, 2)), kvPtr.poolId)
    val rangeState = new KeyValueObjectState(rangePtr, rev(4), ObjectRefcount(0, 1), t1, t1,
      bState.ida, None, None, None, None, Map(kk -> vs(rev(4), t1)), partial = true)
    w.states ++= List(pa.id -> aState, kvPtr.id -> bState, rangePtr.id -> rangeState)
    val keys = SnapshotRead.Keys(kvPtr, List(kk))
    val range = SnapshotRead.KeyRange(rangePtr, Key("a"), Key("z"), ByteArrayKeyOrdering)
    val meta = SnapshotRead.Metadata(pa)
    run(List(keys, range, meta), plain, settled).map: r =>
      r.passes shouldBe 2
      for reader <- List("plain", "settled") do
        w.count(reader, "readKeys", kvPtr.id) shouldBe 1
        w.count(reader, "readKeyRange", rangePtr.id) shouldBe 1
        w.count(reader, "readMetadata", pa.id) shouldBe 1
      w.details.filter(_._2 == "readKeys").map(_._4).toSet shouldBe Set(List(kk).toString)
      w.details.filter(_._2 == "readKeyRange").map(_._4).toSet shouldBe Set(s"${Key("a")}..${Key("z")}/$ByteArrayKeyOrdering")
      w.calls.count(_._2 == "read") shouldBe 0
      r(meta).revision shouldBe rev(1)
      r(range).contents.keySet shouldBe Set(kk)
  }

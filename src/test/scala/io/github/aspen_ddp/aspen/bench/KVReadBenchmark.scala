package io.github.aspen_ddp.aspen.bench

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectReader}
import io.github.aspen_ddp.aspen.client.internal.read.{KeyValueObjectReader, KeyValueObjectStoreState}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, KeyValueListPointer}
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.ida.IDABenchmark.{fmt, sink}
import io.github.aspen_ddp.aspen.common.network.{ClientId, Codec, ReadResponse}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectId, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState as StoreValueState}

import scala.util.Random

/** Per-stage timing of one KeyValue object read (one TKVL node) on captured per-store replies. Every row is ns per
  * node read, with the spread (max - min) of the trials. Later tasks of the KV read-path plan compare these rows
  * before and after a change.
  *
  * Stages:
  *  - reply-decode: KeyValueObjectStoreState for the replies a read needs (the threshold's worth)
  *  - ida-restore: ida.restoreArray over every key's slices
  *  - restore-total: createObjectState for each reply plus receiveReadResponse, until the reader returns a result
  *  - merge-resolve: restore-total minus reply-decode minus ida-restore. Computed, not measured separately
  *  - node-build: KeyValueListNode(...) from the restored KeyValueObjectState
  *  - codec: Codec encode, protobuf serialize, parse and Codec decode of one ReadResponse
  *
  * Run with: sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVReadBenchmark'
  * Argument `quick` runs 1 warmup and 3 trials of 20 ms, for smoke checks.
  */
object KVReadBenchmark:

  private val pool = PoolId(new UUID(0, 1))
  private val objectId = ObjectId(new UUID(1, 3))
  private val client = ClientId(new UUID(0, 4))
  private val readUUID = new UUID(1, 2)
  private val revision = ObjectRevision(TransactionId(new UUID(5, 6)))
  private val timestamp = HLCTimestamp(1000)
  private val NodeSize = 64 * 1024

  private val idas: List[(String, IDA)] = List(
    "Replication(3,2)" -> Replication(3, 2),
    "RS(5,3,4)" -> ReedSolomon(5, 3, 4),
    "RARS(5,3,4)" -> RandomAccessReedSolomon(5, 3, 4))

  private val shapes: List[(String, Int)] = List("small" -> 40, "large" -> 1000)

  private case class Fixture(ida: IDA,
                             pointer: KeyValueObjectPointer,
                             replies: List[ReadResponse],
                             keySlices: List[List[(Byte, Array[Byte])]],
                             entries: Int)

  private def fixture(ida: IDA, valueLen: Int): Fixture =
    val rnd = new Random(42)
    def rbytes(n: Int) =
      val a = new Array[Byte](n)
      rnd.nextBytes(a)
      a
    var contents = Map[Key, StoreValueState]()
    def size = KVObjectState.encodedSize(None, None, None, None, contents)
    while size < NodeSize do
      contents += Key(rbytes(16)) -> new StoreValueState(Value(rbytes(valueLen)), revision, timestamp, None)

    val encoded: Array[DataBuffer] = ida match
      case _: Replication => Array.fill(ida.width)(KVObjectState.encode(None, None, None, None, contents))
      case _ => KVObjectState.encodeIDA(ida, None, None, None, None, contents)

    val replies = (0 until ida.width).toList.map: i =>
      val data = encoded(i)
      val cs = ReadResponse.CurrentState(revision, ObjectRefcount(0, 1), timestamp, data.size, Some(data), Set(), Set(), false)
      ReadResponse(client, StoreId(pool, i.toByte), readUUID, HLCTimestamp.Zero, Right(cs))

    val pointer = KeyValueObjectPointer(objectId, pool, Array[Byte]())
    val used = replies.take(ida.consistentRestoreThreshold)
    val states = used.map(r => new KeyValueObjectStoreState(r.fromStore, revision, ObjectRefcount(0, 1), timestamp,
      HLCTimestamp.Zero, r.result.toOption.get.objectData, Set()))
    val keySlices = contents.keys.toList.map: k =>
      states.map(s => s.storeId.poolIndex -> s.kvoss.contents(k).value.bytes)
    Fixture(ida, pointer, replies, keySlices, contents.size)

  private def newReader(f: Fixture) = new KeyValueObjectReader(false, f.pointer, f.ida, readUUID)

  /** Feeds replies in store order until the reader returns a result */
  private def readAll(f: Fixture): KeyValueObjectState =
    val reader = newReader(f)
    val it = f.replies.iterator
    var result: Option[?] = None
    while result.isEmpty && it.hasNext do
      result = reader.receiveReadResponse(it.next())
    result.get.asInstanceOf[Right[?, KeyValueObjectState]].value

  /** Sorted ns/op of each trial, after a warmup. Full runs: a warmup of `warmupNanos`, then 7 trials of `trialNanos`.
    * `quick` runs 1 warmup and 3 trials of 20 ms. KVGetBenchmark passes longer trials for its millisecond operations
    */
  private[bench] def trials(quick: Boolean,
                            warmupNanos: Long = 400_000_000L,
                            trialNanos: Long = 120_000_000L)(f: () => Any): Array[Double] =
    def trial(minNanos: Long): Double =
      var ops = 0L
      val start = System.nanoTime()
      var now = start
      while now - start < minNanos do
        var i = 0
        while i < 4 do
          f() match
            case a: Array[?] => sink += a.length
            case _ => sink += 1
          i += 1
        ops += 4
        now = System.nanoTime()
      (now - start).toDouble / ops
    if quick then
      trial(20_000_000L)
      Array.fill(3)(trial(20_000_000L)).sorted
    else
      trial(warmupNanos)
      Array.fill(7)(trial(trialNanos)).sorted

  private def row(ida: String, shape: String, stage: String, median: Double, spread: Double, note: String = ""): Unit =
    println(f"$ida%-17s $shape%-6s $stage%-14s ${fmt(median)}%12s   spread ${fmt(spread)}%12s$note")

  def main(args: Array[String]): Unit =
    val quick = args.contains("quick")
    // JVM warmup: without it the first stage measured (Replication/small reply-decode) ran before the decode and
    // restore paths were compiled, and its spread was about its median. Full restores of every IDA's small node
    // compile both paths; the per-stage warmup in `trials` then only has to settle its own loop
    if !quick then
      idas.foreach: (_, ida) =>
        val f = fixture(ida, shapes.head._2)
        val end = System.nanoTime() + 2_000_000_000L
        while System.nanoTime() < end do
          sink += readAll(f).contents.size
    println(f"${"ida"}%-17s ${"shape"}%-6s ${"stage"}%-14s ${"median/op"}%12s   spread (max-min)")
    for (idaName, ida) <- idas; (shapeName, valueLen) <- shapes do
      val f = fixture(ida, valueLen)
      val kvos = readAll(f)
      assert(kvos.contents.size == f.entries, s"restored ${kvos.contents.size} of ${f.entries} entries")
      val used = f.replies.take(ida.consistentRestoreThreshold)
      val node = KeyValueListPointer(Key.AbsoluteMinimum, f.pointer)
      val stubReader: ObjectReader = null // KeyValueListNode's constructor does not touch it
      val wire = Codec.encode(f.replies.head).toByteArray

      def decodeReplies() = used.map: r =>
        val cs = r.result.toOption.get
        new KeyValueObjectStoreState(r.fromStore, cs.revision, cs.refcount, cs.timestamp, r.readTime, cs.objectData,
          cs.lockedWriteTransactions)

      def stat(name: String)(op: () => Any): (Double, Double) =
        val t = trials(quick)(op)
        (t(t.length / 2), t.last - t.head)

      val decode = stat("reply-decode"): () =>
        sink += decodeReplies().map(_.kvoss.contents.size).sum
        1
      val ida_ = stat("ida-restore"): () =>
        f.keySlices.foreach(s => sink += ida.restoreArray(s).length)
        1
      val total = stat("restore-total")(() => readAll(f))
      val build = stat("node-build"): () =>
        sink += KeyValueListNode(stubReader, node, ByteArrayKeyOrdering, kvos).contents.size
        1
      val cod = stat("codec"): () =>
        val m = codec.ReadResponse.parseFrom(Codec.encode(f.replies.head).toByteArray)
        Codec.decode(m)
      val merge = total._1 - decode._1 - ida_._1

      row(idaName, shapeName, "reply-decode", decode._1, decode._2)
      row(idaName, shapeName, "merge-resolve", merge, total._2 + decode._2 + ida_._2, "  (computed: restore-total - reply-decode - ida-restore)")
      row(idaName, shapeName, "ida-restore", ida_._1, ida_._2)
      row(idaName, shapeName, "restore-total", total._1, total._2)
      row(idaName, shapeName, "node-build", build._1, build._2)
      row(idaName, shapeName, "codec", cod._1, cod._2, s"  (${wire.length} bytes on the wire)")
    println(s"sink $sink")

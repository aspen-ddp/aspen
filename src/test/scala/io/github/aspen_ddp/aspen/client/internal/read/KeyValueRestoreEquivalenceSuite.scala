package io.github.aspen_ddp.aspen.client.internal.read

import java.nio.ByteBuffer
import java.util.UUID

import io.github.aspen_ddp.aspen.client.{CorruptedObject, InvalidObject, KeyValueObjectState, ObjectState}
import io.github.aspen_ddp.aspen.client.internal.read.KeyValueObjectReaderSuite.*
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRefcount, ObjectRevision, ReadError, Value}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState as StoreValueState}
import org.scalatest.funsuite.AnyFunSuite

import scala.language.implicitConversions
import scala.util.Random

/** Compares the production KeyValueObjectReader, after every reply, with the frozen KeyValueRestoreOracle over
  * randomised, adversarial replies. See the oracle's header: it must not be edited to follow the reader.
  */
class KeyValueRestoreEquivalenceSuite extends AnyFunSuite {
  import KeyValueRestoreOracle.*

  private val nSeeds = 500

  /** Everything a result exposes, in a form with value equality */
  private type Obs = (Option[List[Byte]], Option[List[Byte]], Option[List[Byte]], Option[List[Byte]],
    Map[List[Byte], (List[Byte], UUID, Long)])

  private def obs(r: Restored): Obs =
    (r.min.map(_.bytes.toList), r.max.map(_.bytes.toList), r.left.map(_.bytes.toList), r.right.map(_.bytes.toList),
      r.contents.map((k, v) => k.bytes.toList -> (v.value.bytes.toList, v.revision.lastUpdateTxUUID, v.timestamp.asLong)))

  private def obs(s: KeyValueObjectState): Obs =
    (s.minimum.map(_.bytes.toList), s.maximum.map(_.bytes.toList), s.left.map(_.bytes.toList),
      s.right.map(_.bytes.toList),
      s.contents.map((k, v) => k.bytes.toList -> (v.value.bytes.toList, v.revision.lastUpdateTxUUID, v.timestamp.asLong)))

  private type Summary = (String, Any)

  private def summarize(o: Outcome): Summary = o match
    case Waiting => ("waiting", ())
    case Invalid(p) => ("invalid", p)
    case Corrupted => ("corrupt", ())
    case d: Done =>
      ("done", (d.revision.lastUpdateTxUUID, d.refcount, d.timestamp.asLong, obs(d.state),
        d.readLockKeys.map(_.bytes.toList), d.readLockObjectLevel))

  private def summarize(r: Option[Either[io.github.aspen_ddp.aspen.client.ReadError, ObjectState]]): Summary = r match
    case None => ("waiting", ())
    case Some(Left(e: InvalidObject)) => ("invalid", e.provesDeletion)
    case Some(Left(_: CorruptedObject)) => ("corrupt", ())
    case Some(Left(e)) => ("other:" + e, ())
    case Some(Right(s: KeyValueObjectState)) =>
      ("done", (s.revision.lastUpdateTxUUID, s.refcount, s.timestamp.asLong, obs(s),
        s.readLocks.keys.map(_.bytes.toList), s.readLocks.objectLevel))
    case Some(Right(s)) => ("other:" + s, ())

  /** One store's reply as sent, plus what the oracle sees: Left(true) invalid, Left(false) corrupt */
  private case class Reply(store: Int, response: ReadResponse, error: Option[Boolean])

  private class Tally {
    var done = 0; var doneEmpty = 0; var doneKeys = 0; var waitingAtThreshold = 0; var invalid = 0; var corrupt = 0
    var deletedKey = 0; var keyWaiting = 0; var threw = 0
  }

  // ---- generator -----------------------------------------------------------------------------------------------

  private case class Knobs(pDrop: Double, pOld: Double, pExtra: Double, pNone: Double, pLock: Double,
                           pErr: Double, pCorrupt: Double, pObjOld: Double, pAttr: Double, pRefcount: Double)

  private val moderate = Knobs(0.15, 0.15, 0.1, 0.05, 0.15, 0.0, 0.0, 0.15, 0.1, 0.0)
  private val heavy = Knobs(0.35, 0.35, 0.25, 0.15, 0.3, 0.12, 0.05, 0.3, 0.3, 0.1)

  private def bytesFor(seed: Long, tag: String, ver: Int, ida: IDA): Array[Byte] =
    val r = new Random(seed * 31 + tag.hashCode * 7 + ver)
    val len = r.nextInt(5) match
      case 0 => 1 + r.nextInt(3)
      case 1 => 1 + r.nextInt(60)
      case _ => 1 + r.nextInt(20)
    r.nextBytes(new Array[Byte](len)) match
      case _ => val a = new Array[Byte](len); r.nextBytes(a); a

  private def objRev(v: Int) = ObjectRevision(TransactionId(new UUID(7, v)))

  private def generate(ida: IDA, seed: Long, k: Knobs): List[Reply] =
    val r = new Random(seed)
    val width = ida.width
    val nKeys = if r.nextInt(6) == 0 then r.nextInt(3) else r.nextInt(21)
    val keys = (0 until nKeys).map(i => Key(("key" + i * 3 + r.nextInt(3)).getBytes))
    // Versions of a key: 1 older, 2 current, 3 newer-than-current (an applied insert on a store the rest lag)
    val shared = keys.map(_ => r.nextBoolean())
    def keyRev(i: Int, ver: Int) = ObjectRevision(TransactionId(new UUID(if shared(i) then 0 else i + 1, ver)))
    def keyTs(i: Int, ver: Int) = HLCTimestamp(1000L * ver + (if shared(i) then 0 else i))
    def keyVal(i: Int, ver: Int) = Value(bytesFor(seed, "k" + i, ver, ida))

    // Reachable states only: stores at one object revision agree on min/max/left/right (those change only with the
    // revision), so the attributes are a function of the object revision, and a refcount count is a function of its
    // updateSerial. Only the key contents (blind writes) and lock/None/error state vary within a revision.
    val baseMin = if r.nextBoolean() && nKeys > 0 then Some(keys(0)) else None
    val baseMax = if r.nextBoolean() && nKeys > 0 then Some(keys.last) else None
    val baseLeft = if r.nextBoolean() then Some(Value(bytesFor(seed, "left", 0, ida))) else None
    val baseRight = if r.nextBoolean() then Some(Value(bytesFor(seed, "right", 0, ida))) else None
    val extraKey = Key("extra".getBytes)
    val oldNone = r.nextBoolean()
    val oldMin = if oldNone then None else Some(Key("oldmin".getBytes))
    val oldMax = if oldNone then None else Some(Key("oldmax".getBytes))
    val oldLeft = if oldNone then None else Some(Value(bytesFor(seed, "left", 1, ida)))
    val oldRight = if oldNone || r.nextBoolean() then None else Some(Value(bytesFor(seed, "right", 1, ida)))
    val countOf = Array(1, if r.nextBoolean() then 1 else 0, if r.nextBoolean() then 1 else 0)

    val order = r.shuffle((0 until width).toList).take(1 + r.nextInt(width))
    // Locks name a revision of some key (or the object): a lock on a revision that is not present anywhere is also tried
    def lockCandidate(): TransactionId =
      if nKeys > 0 && r.nextInt(4) != 0 then
        val i = r.nextInt(nKeys); TransactionId(keyRev(i, 1 + r.nextInt(3)).lastUpdateTxUUID)
      else TransactionId(objRev(1 + r.nextInt(3)).lastUpdateTxUUID)

    order.map { store =>
      val st = StoreId(pool, store.toByte)
      if r.nextDouble() < k.pErr then
        val inv = r.nextBoolean()
        Reply(store, ReadResponse(client, st, readUUID, HLCTimestamp.Zero,
          Left(if inv then (if r.nextBoolean() then ReadError.ObjectNotFound else ReadError.ObjectMismatch)
               else ReadError.CorruptedObject)), Some(inv))
      else
        var content = Map[Key, StoreValueState]()
        keys.zipWithIndex.foreach { (key, i) =>
          var ver = 2
          if r.nextDouble() < k.pOld then ver = 1
          if ver == 2 && r.nextDouble() < k.pExtra / 2 then ver = 3
          if r.nextDouble() >= k.pDrop then
            content += key -> new StoreValueState(keyVal(i, ver), keyRev(i, ver), keyTs(i, ver))
        }
        if r.nextDouble() < k.pExtra then
          content += extraKey -> new StoreValueState(Value(bytesFor(seed, "x", 1, ida)), objRev(3), HLCTimestamp(5))

        val objVer = if r.nextDouble() < k.pObjOld then 1 else 2
        val (min, max, left, right) =
          if objVer == 2 then (baseMin, baseMax, baseLeft, baseRight) else (oldMin, oldMax, oldLeft, oldRight)
        val attrsEmpty = min.isEmpty && max.isEmpty && left.isEmpty && right.isEmpty
        val serial = if r.nextDouble() < k.pRefcount then r.nextInt(3) else 0
        val refcount = ObjectRefcount(serial, countOf(serial))
        val locks: Set[TransactionId] =
          if r.nextDouble() < k.pLock then (0 to r.nextInt(2)).map(_ => lockCandidate()).toSet else Set()
        val lockedKeys: Set[Key] = if nKeys > 0 && r.nextInt(5) == 0 then Set(keys(r.nextInt(nKeys))) else Set()
        val objectLocked = r.nextInt(8) == 0

        val data: Option[DataBuffer] =
          // A store with no data holds no attributes either, so at a revision that has attributes it cannot be there
          if attrsEmpty && r.nextDouble() < k.pNone then None
          else if r.nextDouble() < k.pCorrupt then Some(DataBuffer(Array[Byte](1)))
          else Some(KVObjectState.encodeIDA(ida, min, max, left, right, content)(store))
        val cs = ReadResponse.CurrentState(objRev(objVer), refcount, HLCTimestamp(100L * objVer + r.nextInt(3)),
          data.map(_.limit()).getOrElse(0), data, locks, lockedKeys, objectLocked)
        Reply(store, ReadResponse(client, st, readUUID, HLCTimestamp.Zero, Right(cs)),
          if data.exists(_.limit() == 1) then Some(false) else None)
    }

  // ---- comparison ----------------------------------------------------------------------------------------------

  private def threw[T](f: => T): Either[String, T] =
    try Right(f) catch case e: Throwable => Left(e.getClass.getName)

  /** Feeds the replies to a fresh production reader and to the oracle one at a time and compares after each */
  private def compare(ida: IDA, replies: List[Reply], label: String, tally: Tally): Unit =
    val reader = TestReader(ida)
    var oracleResponses = List[Either[Boolean, OracleStoreState]]()
    var finished = false
    replies.foreach { rep =>
      if !finished then
        val got = threw(summarize(reader.receiveReadResponse(rep.response)))
        oracleResponses = oracleResponses :+ decodeReply(rep.response)
        val expected = threw(summarize(outcome(ida, oracleResponses)))
        // The oracle must not depend on the order it is fed: states the generator reaches are order independent
        val shuffler = new Random(label.hashCode + oracleResponses.size)
        (0 until 3).foreach { _ =>
          assert(threw(summarize(outcome(ida, shuffler.shuffle(oracleResponses)))) == expected,
            s"$label oracle is order dependent after ${oracleResponses.size} replies")
        }
        assert(got == expected, s"$label after ${oracleResponses.size} replies (stores ${oracleResponses.map(_.toOption.map(_.storeId.poolIndex))})")
        val states = oracleResponses.collect { case Right(ss) => ss }
        val matchingExists = states.groupBy(_.revision).valuesIterator.exists(_.size >= ida.consistentRestoreThreshold)
        if got.exists(_._1 == "waiting") && matchingExists then tally.keyWaiting += 1
        got.foreach { s =>
          if s._1 == "done" then
            val restoredKeys = s._2.asInstanceOf[Product].productElement(3).asInstanceOf[Obs]._5.keySet
            if states.exists(_.kvoss.contents.keysIterator.exists(k => !restoredKeys.contains(k.bytes.toList))) then
              tally.deletedKey += 1
        }
        got match
          case Left(_) => tally.threw += 1; finished = true
          case Right(s) =>
            if s._1 == "done" then
              tally.done += 1
              val st = s._2.asInstanceOf[Product]
              val o = st.productElement(3).asInstanceOf[Obs]
              if o._5.isEmpty then tally.doneEmpty += 1 else tally.doneKeys += 1
              finished = true
            else if s._1 == "invalid" then { tally.invalid += 1; finished = true }
            else if s._1 == "corrupt" then { tally.corrupt += 1; finished = true }
            else if oracleResponses.size >= ida.consistentRestoreThreshold then tally.waitingAtThreshold += 1
    }

  private def runSeeds(ida: IDA, knobs: Knobs, base: Long): Tally =
    val tally = new Tally
    (0 until nSeeds).foreach { i =>
      val seed = base + i
      // Per-seed intensity: wide IDAs rarely finish under full perturbation, so spread across mild to full
      val q = List(0.1, 0.3, 0.6, 1.0)(i % 4)
      val kn = knobs.copy(pDrop = knobs.pDrop * q, pOld = knobs.pOld * q, pExtra = knobs.pExtra * q,
        pNone = knobs.pNone * q, pLock = knobs.pLock * q, pObjOld = knobs.pObjOld * q, pAttr = knobs.pAttr * q)
      compare(ida, generate(ida, seed, kn), s"$ida seed $seed", tally)
    }
    tally

  private val idas: List[(String, IDA)] =
    List("Replication(3,2)" -> Replication(3, 2), "Replication(5,3)" -> Replication(5, 3),
      "ReedSolomon(5,3,4)" -> ReedSolomon(5, 3, 4), "RandomAccessReedSolomon(5,3,4)" -> RandomAccessReedSolomon(5, 3, 4))

  for (name, ida) <- idas do
    test(s"$name: moderate perturbations match the oracle") {
      val t = runSeeds(ida, moderate, 1000)
      assert(t.done > nSeeds / 5, s"generator too weak: ${t.done} restores")
      assert(t.doneKeys > nSeeds / 10, "generator too weak: few restores with keys")
      assert(t.waitingAtThreshold > 0, "never saw a read wait at threshold")
      assert(t.keyWaiting > 0, "never saw a read wait on a key below threshold")
      assert(t.deletedKey > 0, "never saw a key resolved as deleted")
    }

    test(s"$name: heavy perturbations, error and corrupt replies match the oracle") {
      val t = runSeeds(ida, heavy, 50000)
      assert(t.done > nSeeds / 10, s"generator too weak: ${t.done} restores")
      assert(t.waitingAtThreshold > 0, "never saw a read wait at threshold")
      assert(t.keyWaiting > 0, "never saw a read wait on a key below threshold")
      assert(t.deletedKey > 0, "never saw a key resolved as deleted")
      assert(t.invalid + t.corrupt > 0, "never saw an error outcome")
    }

    test(s"$name: every reply identical (no perturbation) restores the base node") {
      val none = Knobs(0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
      val t = runSeeds(ida, none, 90000)
      assert(t.done > nSeeds / 2)
    }

  // ---- explicit scenarios --------------------------------------------------------------------------------------

  private def keyValues(r: TestReader): Map[String, String] =
    r.result.get.toOption.get.asInstanceOf[KeyValueObjectState].contents
      .map((k, v) => new String(k.bytes) -> new String(v.value.bytes))

  test("Review focus 2: a key lagging on one Replication store is restored at the current revision") {
    // Two stores hold foo at r1; the third (replied first) holds the older r0. The count picks r1 whatever the order
    val orders = List(List(0, 1, 2), List(2, 0, 1), List(0, 2, 1), List(1, 2, 0))
    orders.foreach { order =>
      val r = TestReader(ida3)
      order.foreach { s =>
        if s == 2 then r.ok(s, v1, Set(), a0) else r.ok(s, v1, Set(), a1)
      }
      assert(keyValues(r) == Map("foo" -> "bar"), s"order $order")
      val st = r.result.get.toOption.get.asInstanceOf[KeyValueObjectState]
      assert(st.contents(ka).revision == r1 && st.contents(ka).timestamp == t1)
    }
  }

  test("Review focus 2: Replication(5,3), one store lagging on a key, waits then restores the current revision") {
    List(List(3, 0, 1, 2, 4), List(0, 1, 2, 3, 4), List(0, 3, 4, 1, 2)).foreach { order =>
      val r = TestReader(ida5)
      order.foreach { s =>
        if r.result.isEmpty then
          if s == 3 then r.ok(s, v1, Set(), a0) else r.ok(s, v1, Set(), a1)
          // the key cannot be decided until three stores hold r1: the lagging one never counts
          val n = order.indexOf(s) + 1
          if n < 3 || (n == 3 && order.take(3).contains(3)) then assert(r.result.isEmpty, s"order $order n=$n")
      }
      assert(keyValues(r) == Map("foo" -> "bar"), s"order $order")
    }
  }

  test("Review focus 2: a lagging key does not wait or fail while a third store has not replied") {
    val r = TestReader(ida3)
    r.ok(0, v1, Set(), a1)
    r.ok(1, v1, Set(), a1)
    // two matching replies: the key is at threshold already
    assert(keyValues(r) == Map("foo" -> "bar"))
  }

  test("Review focus 2: no key revision reaches the threshold while another store may still agree") {
    val r = TestReader(ida3)
    r.ok(0, v1, Set(), a1)
    r.ok(1, v1, Set(), a0)
    assert(r.result.isEmpty)
    r.ok(2, v1, Set(), a1)
    assert(keyValues(r) == Map("foo" -> "bar"))
  }

  test("Review focus 3: a None-data reply among data replies counts as missing every key") {
    // Replication(3,2): store 1 has no data (ops empty -> objectData None), stores 0 and 2 hold foo at r1
    val r = TestReader(ida3)
    r.ok(1, v1, Set())
    assert(r.result.isEmpty)
    r.ok(0, v1, Set(), a1)
    // 2 matching object replies, foo on 1 of them: below threshold, 1 store still to answer, so not deleted
    assert(r.result.isEmpty)
    r.ok(2, v1, Set(), a1)
    assert(keyValues(r) == Map("foo" -> "bar"))
  }

  test("Review focus 3: a None-data reply with every store answered deletes a key nobody can complete") {
    val r = TestReader(ida3)
    r.ok(1, v1, Set())
    r.ok(0, v1, Set(), a1)
    r.ok(2, v1, Set())
    assert(keyValues(r).isEmpty)
  }

  test("Review focus 3: a held lock keeps an under-threshold key from being deleted") {
    val r = TestReader(ida3)
    r.ok(0, v1, Set(r2), a1)
    r.ok(1, v1, Set())
    r.ok(2, v1, Set(r1))
    assert(r.result.isEmpty)
  }

  test("a reader is never deleted-by-default on a restore with one reply from an unanswered store") {
    // The same explicit scenarios run through the oracle for parity
    val ida = ida3
    val rep = (0 until 3).map { s =>
      val content = if s == 0 then Map(ka -> new StoreValueState(bar, r1, t1)) else Map[Key, StoreValueState]()
      val cs = ReadResponse.CurrentState(r1, ObjectRefcount(0, 1), t1, 0,
        Some(KVObjectState.encodeIDA(ida, None, None, None, None, content)(s)), Set(), Set(), false)
      Reply(s, ReadResponse(client, StoreId(pool, s.toByte), readUUID, HLCTimestamp.Zero, Right(cs)), None)
    }.toList
    compare(ida, rep, "explicit", new Tally)
  }
}

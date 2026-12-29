package io.github.aspen_ddp.aspen.client.internal.read

import java.nio.charset.StandardCharsets
import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ReadLocks}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.network.{ClientId, ReadResponse}
import io.github.aspen_ddp.aspen.common.objects._
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState => StoreValueState}
import org.scalatest.Assertion
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.language.implicitConversions

object KeyValueObjectReaderSuite {
  val pool = PoolId(new UUID(0,1))
  val readUUID = new UUID(1,2)
  val objUUID = new UUID(1,3)
  val cliUUID = new UUID(0,4)
  val client = ClientId(cliUUID)

  val s0 = StoreId(pool, 0)
  val s1 = StoreId(pool, 1)
  val s2 = StoreId(pool, 2)
  val s3 = StoreId(pool, 3)
  val s4 = StoreId(pool, 4)

  val ida3 = Replication(3,2)
  val ida5 = Replication(5,3)

  val r0 = ObjectRevision(TransactionId(new UUID(0,0)))
  val r1 = ObjectRevision(TransactionId(new UUID(0,1)))
  val r2 = ObjectRevision(TransactionId(new UUID(0,2)))

  val t0 = HLCTimestamp(1)
  val t1 = HLCTimestamp(2)
  val t2 = HLCTimestamp(3)

  val v0: (ObjectRevision, HLCTimestamp) = (r0, t0)
  val v1: (ObjectRevision, HLCTimestamp) = (r1, t1)
  val v2: (ObjectRevision, HLCTimestamp) = (r2, t2)

  val foo: Value = Value("foo".getBytes(StandardCharsets.UTF_8))
  val bar: Value = Value("bar".getBytes(StandardCharsets.UTF_8))
  val baz: Value = Value("baz".getBytes(StandardCharsets.UTF_8))

  val kfoo = Key("foo")
  val kbar = Key("bar")
  val kbaz = Key("baz")

  sealed abstract class KVOp
  case class Insert(key: Key, value:Array[Byte], timestamp:Option[HLCTimestamp], revision:Option[ObjectRevision]) extends KVOp
  case class SetMin(value: Key, timestamp:Option[HLCTimestamp], revision:Option[ObjectRevision]) extends KVOp
  case class SetMax(value: Key, timestamp:Option[HLCTimestamp], revision:Option[ObjectRevision]) extends KVOp
  case class SetLeft(value: Array[Byte], timestamp:Option[HLCTimestamp], revision:Option[ObjectRevision]) extends KVOp
  case class SetRight(value: Array[Byte], timestamp:Option[HLCTimestamp], revision:Option[ObjectRevision]) extends KVOp

  val ka = Key("foo")
  val a0 = Insert(ka, foo.bytes, Some(t0), Some(r0))
  val a1 = Insert(ka, bar.bytes, Some(t1), Some(r1))
  val a2 = Insert(ka, baz.bytes, Some(t2), Some(r2))

  val kb = Key("bar")
  val b0 = Insert(kb, foo.bytes, Some(t0), Some(r0))
  val b1 = Insert(kb, bar.bytes, Some(t1), Some(r1))
  val b2 = Insert(kb, baz.bytes, Some(t2), Some(r2))

  val kc = Key("baz")
  val c0 = Insert(kc, foo.bytes, Some(t0), Some(r0))
  val c1 = Insert(kc, bar.bytes, Some(t1), Some(r1))
  val c2 = Insert(kc, baz.bytes, Some(t2), Some(r2))

  val min0 = SetMin(kfoo, Some(t0), Some(r0))
  val min1 = SetMin(kbar, Some(t1), Some(r1))
  val min2 = SetMin(kbaz, Some(t2), Some(r2))

  val max0 = SetMax(kfoo, Some(t0), Some(r0))
  val max1 = SetMax(kbar, Some(t1), Some(r1))
  val max2 = SetMax(kbaz, Some(t2), Some(r2))

  val left0 = SetLeft(foo.bytes, Some(t0), Some(r0))
  val left1 = SetLeft(bar.bytes, Some(t1), Some(r1))
  val left2 = SetLeft(baz.bytes, Some(t2), Some(r2))

  val right0 = SetRight(foo.bytes, Some(t0), Some(r0))
  val right1 = SetRight(bar.bytes, Some(t1), Some(r1))
  val right2 = SetRight(baz.bytes, Some(t2), Some(r2))

  class TestReader(override val ida: IDA) extends KeyValueObjectReader(
    false, KeyValueObjectPointer(ObjectId(objUUID), pool, Array[Byte]()), ida, new UUID(0,0)) {

    /** Every response handed to the reader, in order, for replaying through the frozen oracle */
    var sent: List[ReadResponse] = Nil

    override def receiveReadResponse(response: ReadResponse): Option[Either[io.github.aspen_ddp.aspen.client.ReadError, io.github.aspen_ddp.aspen.client.ObjectState]] = {
      sent = sent :+ response
      super.receiveReadResponse(response)
    }

    def storeState(store: Int): KeyValueObjectStoreState = responses(StoreId(pool, store.toByte)).toOption.get

    def storeError(store: Int): ReadError.Value = responses(StoreId(pool, store.toByte)).left.toOption.get

    /** A reply whose body is exactly `body` */
    def rawBody(store: Int, oversion: (ObjectRevision, HLCTimestamp), body: Array[Byte]): Unit = {
      val data = Some(DataBuffer(body))
      val cs = ReadResponse.CurrentState(oversion._1, ObjectRefcount(0, 1), oversion._2, body.length, data,
        Set(), Set(), false)
      receiveReadResponse(ReadResponse(client, StoreId(pool, store.toByte), this.readUUID, HLCTimestamp.Zero, Right(cs)))
    }

    def err(store: Int, e: ReadError.Value): Unit = {
      receiveReadResponse(ReadResponse(client, StoreId(pool, store.toByte), this.readUUID, HLCTimestamp.Zero, Left(e)))
    }

    def ok(store: Int,
           oversion: (ObjectRevision, HLCTimestamp),
           locks: Set[ObjectRevision],
           ops: KVOp*): Unit = okLocked(store, oversion, locks, Set(), false, ops*)

    def okLocked(store: Int,
                 oversion: (ObjectRevision, HLCTimestamp),
                 locks: Set[ObjectRevision],
                 lockedKeys: Set[Key],
                 objectLocked: Boolean,
                 ops: KVOp*): Unit = {

      var min: Option[Key] = None
      var max: Option[Key] = None
      var left: Option[Value] = None
      var right: Option[Value] = None
      var contents: Map[Key, StoreValueState] = Map()

      ops.foreach {
        case o: SetMin => min = Some(o.value)
        case o: SetMax => max = Some(o.value)
        case o: SetLeft => left = Some(Value(o.value))
        case o: SetRight => right = Some(Value(o.value))
        case o: Insert => contents += o.key -> new StoreValueState(Value(o.value), o.revision.get, o.timestamp.get)
      }

      val odata = if (ops.isEmpty) None else {
        Some(KVObjectState.encode(min, max, left, right, contents))
      }

      val cs = ReadResponse.CurrentState(
        oversion._1,
        ObjectRefcount(0, 1),
        oversion._2,
        odata.map(_.size).getOrElse(0),
        odata,
        locks.map(r => TransactionId(r.lastUpdateTxUUID)),
        lockedKeys, objectLocked)

      receiveReadResponse(ReadResponse(client, StoreId(pool, store.toByte), this.readUUID, HLCTimestamp.Zero, Right(cs)))
    }
  }

  object TestReader {
    def apply(ida: IDA): TestReader = new TestReader(ida)
  }
}

class KeyValueObjectReaderSuite extends AnyFunSuite with Matchers {
  import KeyValueObjectReaderSuite._

  test("a restored object's readLocks is the union of every responder's locks") {
    val r = TestReader(ida3)
    r.okLocked(0, v0, Set(), Set(kfoo), false, a0)
    r.okLocked(1, v0, Set(), Set(kbar), true, a0)
    r.okLocked(2, v0, Set(), Set(), false, a0)
    val state = r.result.get.toOption.get
    state.readLocks should be (ReadLocks(Set(kfoo, kbar), objectLevel = true))
  }

  test("Resolve empty object") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set())
    r.result should be (None)
    r.ok(1, v0, Set())
    r.result should not be (None)
  }

  test("Resolve single kv pair, simple") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0)
    r.result should be (None)
    r.ok(1, v0, Set(), a0)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) => os.asInstanceOf[KeyValueObjectState].contents.head._2 should be (ValueState(foo, r0, t0))
    }
  }

  test("Resolve single kv pair, upreved") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0)
    r.result should be (None)
    r.ok(1, v1, Set(), a1)
    r.result should be (None)
    r.ok(2, v1, Set(), a1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) => os.asInstanceOf[KeyValueObjectState].contents.head._2 should be (ValueState(bar, r1, t1))
    }
  }

  test("A store behind on revision but sharing the newest timestamp loses the tie") {
    // s0 missed r1 but applied a later revision-less update, so it reports t2 like the others
    val r = TestReader(ida3)
    r.ok(0, (r0, t2), Set(), a0)
    r.result should be (None)
    r.ok(1, (r1, t2), Set(), a1)
    r.result should be (None)
    r.ok(2, (r1, t2), Set(), a1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        os.revision should be (r1)
        os.asInstanceOf[KeyValueObjectState].contents.head._2 should be (ValueState(bar, r1, t1))
    }
  }

  test("A majority revision wins over a stale store whose timestamp a later revision-less update raised") {
    // s0 missed r1 but applied a later revision-less update the others have not applied yet
    val r = TestReader(ida3)
    r.ok(0, (r0, t2), Set(), a0)
    r.ok(1, (r1, t1), Set(), a1)
    r.result should be (None)
    r.ok(2, (r1, t1), Set(), a1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        os.revision should be (r1)
        os.timestamp should be (t1)
    }
  }

  test("A key held at one revision by a majority is restored though a minority holds it at a later timestamp") {
    // Blind writes of a key need not commit in timestamp order: s0 still holds the key at r2/t2, s1 and s2 at r1/t1
    val r = TestReader(ida3)
    r.ok(0, v1, Set(), a2)
    r.ok(1, v1, Set(), a1)
    r.result should be (None)
    r.ok(2, v1, Set(), a1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) => os.asInstanceOf[KeyValueObjectState].contents.get(ka) should be (Some(ValueState(bar, r1, t1)))
    }
  }

  test("The restored timestamp is the newest among stores holding the revision") {
    val r = TestReader(ida3)
    r.ok(0, (r1, t1), Set(), a1)
    r.ok(1, (r1, t2), Set(), a1)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) => os.timestamp should be (t2)
    }
  }

  test("A key's restored timestamp is the newest among stores holding its revision, in either reply order") {
    // A TKVL move keeps a key's revision at the mover's timestamp: s0 missed the move, so it holds r1 at t1, s1 at t2.
    // Repair compares entry timestamps, so the read must report the move's, whichever store answers first
    for order <- List(List(0, 1), List(1, 0)) do
      val r = TestReader(ida3)
      order.foreach { s =>
        r.ok(s, v1, Set(), Insert(kfoo, bar.bytes, Some(if s == 0 then t1 else t2), Some(r1)))
      }
      r.result.get match {
        case Left(_) => fail()
        case Right(os) => os.asInstanceOf[KeyValueObjectState].contents(kfoo) should be (ValueState(bar, r1, t2))
      }
  }

  test("Resolve multiple kv pair, simple") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0, b0)
    r.result should be (None)
    r.ok(1, v0, Set(), b0, a0)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c(ka) should be (ValueState(foo, r0, t0))
        c(kb) should be (ValueState(foo, r0, t0))
    }
  }

  test("Resolve three kv pair, simple") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0, b0, c1)
    r.result should be (None)
    r.ok(1, v0, Set(), c1, b0, a0)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c(ka) should be (ValueState(foo, r0, t0))
        c(kb) should be (ValueState(foo, r0, t0))
        c(kc) should be (ValueState(bar, r1, t1))
    }
  }

  test("Resolve three kv pair, intermixed and partial") {
    val r = TestReader(ida3)
    r.ok(0, v1, Set(), a0, b0)
    r.result should be (None)
    r.ok(1, v0, Set(), c0, b0)
    r.result should be (None)
    r.ok(2, v1, Set(), a0, b0, c0)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c(ka) should be (ValueState(foo, r0, t0))
        c(kb) should be (ValueState(foo, r0, t0))
        c(kc) should be (ValueState(foo, r0, t0))
    }
  }

  test("Resolve multiple kv pair, upreved intermixed") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0, b1)
    r.result should be (None)
    r.ok(1, v0, Set(), a1, b0)
    r.result should be (None)
    r.ok(2, v0, Set(), a1, b1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c(ka) should be (ValueState(bar, r1, t1))
        c(kb) should be (ValueState(bar, r1, t1))
    }
  }

  test("Resolve multiple kv pair, upreved intermixed 5-way") {
    val r = TestReader(ida5)
    r.ok(0, v0, Set(), a0, b1, c0)
    r.result should be (None)
    r.ok(1, v0, Set(), a1, b0, c1)
    r.result should be (None)
    r.ok(2, v0, Set(), a1, b1, c2)
    r.result should be (None)
    r.ok(3, v0, Set(), a1, b0, c2)
    r.result should be (None)
    r.ok(4, v0, Set(), b1, c2)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c(ka) should be (ValueState(bar, r1, t1))
        c(kb) should be (ValueState(bar, r1, t1))
        c(kc) should be (ValueState(baz, r2, t2))
    }
  }

  test("Resolve multiple kv pair, upreved intermixed 5-way with deletion") {
    val r = TestReader(ida5)
    r.ok(0, v0, Set(), a0, c0)
    r.result should be (None)
    r.ok(1, v0, Set(), a1, c1)
    r.result should be (None)
    r.ok(2, v0, Set(), a1, b1, c2)
    r.result should be (None)
    r.ok(3, v0, Set(), a1, b0, c2)
    r.result should be (None)
    r.ok(4, v0, Set(), c2)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val c = os.asInstanceOf[KeyValueObjectState].contents
        c.size should be (2)
        c(ka) should be (ValueState(bar, r1, t1))
        c(kc) should be (ValueState(baz, r2, t2))
    }
  }

  test("Resolve multiple kv pair, upreved intermixed 5-way with deletion and min/max") {
    val r = TestReader(ida5)
    r.ok(0, v0, Set(), a0, c0, max1)
    r.result should be (None)
    r.ok(1, v0, Set(), a1, c1, min0, max1)
    r.result should be (None)
    r.ok(2, v0, Set(), a1, b1, c2, min0, max0)
    r.result should be (None)
    r.ok(3, v0, Set(), a1, b0, c2, min0)
    r.result should be (None)
    r.ok(4, v0, Set(), c2, max1)
    r.result should not be (None)
    r.result.get match {
      case Left(_) => fail()
      case Right(os) =>
        val kvoss = os.asInstanceOf[KeyValueObjectState]
        val c = kvoss.contents
        c.size should be (2)
        c(ka) should be (ValueState(bar, r1, t1))
        c(kc) should be (ValueState(baz, r2, t2))
        kvoss.minimum should be (Some(kfoo))
        kvoss.maximum should be (Some(kbar))

    }
  }

  def tdeleted(op0: KVOp): Assertion = {
    val r = TestReader(ida5)
    r.ok(0, v0, Set())
    r.result should be (None)
    r.ok(1, v0, Set(), op0)
    r.result should be (None)
    r.ok(2, v0, Set())
    r.result should be (None)
    r.ok(3, v0, Set())
    r.result should not be (None)
  }

  test("Resolve deleted/non-restorable kv pair") {
    tdeleted(a0)
  }

  def tdeletedWithLock(op0: KVOp): Assertion = {
    val r = TestReader(ida5)
    r.ok(0, v0, Set(r0))
    r.result should be (None)
    r.ok(1, v0, Set(), op0)
    r.result should be (None)
    r.ok(2, v0, Set())
    r.result should be (None)
    r.ok(3, v0, Set())
    r.result should be (None)
    r.ok(0, v0, Set()) // discard lock
    r.result should not be (None)
  }

  test("Resolve deleted/non-restorabler kv pair with lock") {
    tdeletedWithLock(a0)
  }

  // Replies taken at different times of a key rewritten in quick succession (each rewrite an Insert under a
  // KeyRevision requirement): the first store answered before either rewrite, the second between them, the third
  // after both, and each had applied what it voted, so none holds a lock. The key was never deleted: no store lacks it
  test("a key every store holds, at a different revision each and unlocked, is not reported deleted") {
    val r = TestReader(ida3)
    r.ok(0, v0, Set(), a0)
    r.ok(1, v0, Set(), a1)
    r.ok(2, v0, Set(), a2)
    r.result should be (None)
    r.ok(0, v0, Set(), a2) // a re-read of the stale store
    r.result.get match
      case Left(_) => fail()
      case Right(os) => os.asInstanceOf[KeyValueObjectState].contents(ka) should be (ValueState(baz, r2, t2))
  }

  test("a key is deleted only when a read threshold of the replies lack it") {
    val r = TestReader(ida5)
    r.ok(0, v0, Set(), b0)
    r.ok(1, v0, Set(), a0, b1)
    r.ok(2, v0, Set(), b2)
    r.ok(3, v0, Set(), a1)
    r.ok(4, v0, Set(), a2)
    r.result should be (None) // ka: two lack it, three revisions; kb likewise
    r.ok(3, v0, Set()) // ka lacked by 0, 2, 3; kb still by only 3 and 4
    r.result should be (None)
    r.ok(4, v0, Set(), b2) // kb now at r2 on 2 and 4 only, lacked by 3; ka lacked by 0, 2, 3
    r.result should be (None)
    r.ok(0, v0, Set(), b2)
    r.result.get match
      case Left(_) => fail()
      case Right(os) => os.asInstanceOf[KeyValueObjectState].contents should be (Map(kb -> ValueState(baz, r2, t2)))
  }

  // ---- Task 5: identical replies are decoded once ----------------------------------------------------------------

  test("identical Replication replies decode once and restore the same contents") {
    val r = TestReader(ida5)
    r.ok(0, v1, Set(), a1, b1)
    r.ok(1, v1, Set(), a1, b1)
    r.storeState(1).kvoss should be theSameInstanceAs r.storeState(0).kvoss
    r.result should be (None)
    r.ok(2, v1, Set(), a1, b1)
    r.storeState(2).kvoss should be theSameInstanceAs r.storeState(0).kvoss
    val st = r.result.get.toOption.get.asInstanceOf[KeyValueObjectState]
    st.contents should be (Map(ka -> ValueState(bar, r1, t1), kb -> ValueState(bar, r1, t1)))
    oracleDone(ida5, r.sent).state.contents.map((k, v) => k -> ValueState(v.value, v.revision, v.timestamp)) should be (st.contents)
  }

  test("differing replies are not shared") {
    val r = TestReader(ida3)
    r.ok(0, v1, Set(), a1)
    r.ok(1, v1, Set(), a2)
    r.storeState(1).kvoss should not be theSameInstanceAs (r.storeState(0).kvoss)
  }

  test("a corrupt reply after an identical pair is still CorruptedObject for that store") {
    val r = TestReader(ida5)
    r.ok(0, v1, Set(), a1)
    r.ok(1, v1, Set(), a1)
    r.rawBody(2, v1, Array[Byte](1))
    r.storeError(2) should be (ReadError.CorruptedObject)
    r.storeState(1).kvoss should be theSameInstanceAs r.storeState(0).kvoss
  }

  test("a Replication store lagging on one key does not take the fast path") {
    // the laggard replies first, so all three replies are in play and they do not share one decoding
    val r2 = TestReader(ida3)
    r2.ok(2, v1, Set(), a0, b1)
    r2.ok(0, v1, Set(), a1, b1)
    r2.ok(1, v1, Set(), a1, b1)
    val st = r2.result.get.toOption.get.asInstanceOf[KeyValueObjectState]
    st.contents should be (Map(ka -> ValueState(bar, r1, t1), kb -> ValueState(bar, r1, t1)))
    compareToOracle(ida3, r2.sent, r2.result)
  }

  /** The oracle's Done outcome over all of the responses */
  private def oracleDone(ida: IDA, sent: List[ReadResponse]): KeyValueRestoreOracle.Done =
    KeyValueRestoreOracle.outcome(ida, sent.map(KeyValueRestoreOracle.decodeReply)) match
      case d: KeyValueRestoreOracle.Done => d
      case other => fail(s"oracle did not finish: $other")

  private def compareToOracle(ida: IDA, sent: List[ReadResponse],
                              got: Option[Either[io.github.aspen_ddp.aspen.client.ReadError, io.github.aspen_ddp.aspen.client.ObjectState]]): Unit = {
    val d = oracleDone(ida, sent)
    val st = got.get.toOption.get.asInstanceOf[KeyValueObjectState]
    st.revision should be (d.revision)
    st.timestamp should be (d.timestamp)
    st.contents.map((k, v) => k -> (v.value.bytes.toList, v.revision, v.timestamp)) should be (
      d.state.contents.map((k, v) => k -> (v.value.bytes.toList, v.revision, v.timestamp)))
  }

  private def identicalBodiesDifferentRevisions(ida: IDA, replies: List[(Int, (ObjectRevision, HLCTimestamp), KVOp)]): Unit = {
    val r = TestReader(ida)
    var oracleSeen = List[ReadResponse]()
    replies.foreach { (store, v, op) =>
      r.ok(store, v, Set(), op)
      val expected = KeyValueRestoreOracle.outcome(ida, r.sent.map(KeyValueRestoreOracle.decodeReply))
      (expected, r.result) match
        case (KeyValueRestoreOracle.Waiting, None) =>
        case (_: KeyValueRestoreOracle.Done, Some(Right(_))) => compareToOracle(ida, r.sent, r.result)
        case other => fail(s"reader and oracle disagree after store $store: $other")
    }
  }

  test("identical bodies at different object revisions, plus a third store, Replication(3,2)") {
    // stores 0 and 1 share a body but are at r0 and r1; store 2 joins r1 with a different body
    identicalBodiesDifferentRevisions(ida3, List((0, v0, a1), (1, v1, a1), (2, v1, a2)))
    identicalBodiesDifferentRevisions(ida3, List((0, v0, a1), (1, v1, a1), (2, v0, a1)))
    identicalBodiesDifferentRevisions(ida3, List((1, v1, a1), (0, v0, a1), (2, v1, a1)))
    identicalBodiesDifferentRevisions(ida3, List((0, v1, a1), (1, v0, a1), (2, v1, a0)))
  }

  test("identical bodies at different object revisions, plus a third store, Replication(5,3)") {
    identicalBodiesDifferentRevisions(ida5, List((0, v0, a1), (1, v1, a1), (2, v1, a2), (3, v1, a2), (4, v0, a1)))
    identicalBodiesDifferentRevisions(ida5, List((0, v0, a1), (1, v1, a1), (2, v0, a1), (3, v1, a1), (4, v1, a1)))
    identicalBodiesDifferentRevisions(ida5, List((2, v1, a2), (0, v0, a1), (1, v1, a1), (3, v1, a1), (4, v1, a1)))
  }

  test("a None-data reply among identical replies is handled as the oracle does") {
    val r = TestReader(ida5)
    r.ok(0, v1, Set(), a1)
    r.ok(1, v1, Set())
    r.ok(2, v1, Set(), a1)
    r.ok(3, v1, Set(), a1)
    compareToOracle(ida5, r.sent, r.result)
  }

  /** A reply to a read of no keys from a store that holds `size` bytes of the object */
  private def sized(r: TestReader, store: Int, oversion: (ObjectRevision, HLCTimestamp), size: Int): Unit =
    val data = Some(KVObjectState.encode(None, None, None, None, Map()))
    val cs = ReadResponse.CurrentState(oversion._1, ObjectRefcount(0, 1), oversion._2, size, data, Set(), Set(), false)
    r.receiveReadResponse(ReadResponse(client, StoreId(pool, store.toByte), r.readUUID, HLCTimestamp.Zero, Right(cs)))

  for ida <- List(Replication(3, 2), ReedSolomon(3, 2, 2)) do
    test(s"a restored object reports the smallest and largest size of the replies at its revision, $ida") {
      val r = TestReader(ida)
      sized(r, 0, v0, 10)
      sized(r, 1, v1, 5000)
      sized(r, 2, v1, 4000)
      val state = r.result.get.toOption.get.asInstanceOf[KeyValueObjectState]
      state.revision should be (r1)
      state.reportedSize should be (Some(KeyValueObjectState.ReportedSize(4000, 5000)))
    }

}

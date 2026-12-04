package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID
import io.github.aspen_ddp.aspen.client.{CorruptedObject, DataObjectState, InvalidObject, ObjectState}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.network.{ClientId, ReadResponse}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRefcount, ObjectRevision, ReadError}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

object DataObjectReaderSuite {
  
  class TestReader(pointer: DataObjectPointer, ida: IDA)
    extends BaseObjectReader[DataObjectPointer, DataObjectStoreState](false, pointer, ida, new UUID(0,0)) {

    var rstates: Option[List[StoreState]] = None

    override protected def createObjectState(storeId:StoreId, readTime: HLCTimestamp, cs: ReadResponse.CurrentState): DataObjectStoreState = {
      new DataObjectStoreState(storeId, cs.revision, cs.refcount, cs.timestamp, readTime, cs.sizeOnStore, cs.objectData)
    }

    override protected def restoreObject(revision:ObjectRevision, refcount: ObjectRefcount, timestamp:HLCTimestamp,
                                         readTime: HLCTimestamp, matchingStoreStates: List[DataObjectStoreState],
                                         allStoreStates: List[DataObjectStoreState], debug: Boolean): ObjectState = {
      rstates = Some(matchingStoreStates)
      val s = matchingStoreStates.head
      DataObjectState(pointer, revision, refcount, timestamp, readTime, ida, 0, DataBuffer.Empty)
    }
  }

  object TestReader {
    def apply(width: Int, threshold: Int): TestReader = {

      val ida = Replication(width, threshold)

      new TestReader(DataObjectPointer(ObjectId(objUUID), pool, Array[Byte]()), ida)
    }
  }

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

  val r0 = ObjectRevision(TransactionId(new UUID(0,0)))
  val r1 = ObjectRevision(TransactionId(new UUID(0,1)))
  val r2 = ObjectRevision(TransactionId(new UUID(0,2)))

  val t0 = HLCTimestamp(1)
  val t1 = HLCTimestamp(2)
  val t3 = HLCTimestamp(3)

  def err(store: Int, e: ReadError.Value): ReadResponse = {
    ReadResponse(client, StoreId(pool, store.toByte), readUUID, HLCTimestamp.Zero, Left(e))
  }

  def ok(store: Int, rev: ObjectRevision, ts: HLCTimestamp): ReadResponse = {
    val cs = ReadResponse.CurrentState(rev, ObjectRefcount(0,0), ts, 0, None, Set())
    ReadResponse(client, StoreId(pool, store.toByte), readUUID, HLCTimestamp.Zero, Right(cs))
  }


}

class DataObjectReaderSuite extends AnyFunSuite with Matchers {
  import DataObjectReaderSuite._
  /*
  final case class ReadResponse(
      fromStore: StoreId,
      readUUID: UUID,
      readTime: HLCTimestamp,
      result: Either[ReadError.Value, ReadResponse.CurrentState]) extends Message

  object ReadError extends Enumeration {
    val InvalidLocalPointer = Value("InvalidLocalPointer")
    val ObjectMismatch = Value("ObjectMismatch")
    val CorruptedObject = Value("CorruptedObject")

  object ReadResponse {
    case class CurrentState(
        revision: ObjectRevision,
        refcount: ObjectRefcount,
        timestamp: HLCTimestamp,
        sizeOnStore: Int,
        objectData: Option[DataBuffer],
        lockedWriteTransactions: Set[UUID])

        */
  test("Simple Success") {
    val r = TestReader(3,2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(ok(0, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(ok(1, r0, t0))
    r.rstates.nonEmpty should be (true)
  }

  test("Simple InvalidLocalPointer Failure") {
    val r = TestReader(3,2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.result should be (None)
    r.receiveReadResponse(err(1, ReadError.ObjectNotFound))
    r.result should be (None)
    r.receiveReadResponse(err(2, ReadError.ObjectNotFound))

    r.result match {
      case Some(Left(err: InvalidObject)) => err.pointer should be (r.pointer)
      case _ => fail("bah")
    }
  }

  test("Simple Mismatch Failure") {
    val r = TestReader(3,2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.result should be (None)
    r.receiveReadResponse(err(1, ReadError.ObjectMismatch))
    r.result should be (None)
    r.receiveReadResponse(err(2, ReadError.ObjectMismatch))

    r.result match {
      case Some(Left(err: InvalidObject)) => err.pointer should be (r.pointer)
      case _ => fail("bah")
    }
  }

  test("InvalidObject proves a deletion only when more than width - writeThreshold stores say they lack the object") {
    // repair-process 8.3: StoreRepairer acts on an object absent from the allocation tree only with this proof. A
    // committed live object is on at least writeThreshold stores, so more absence replies than the rest cannot come
    // from one
    def invalid(r: TestReader): InvalidObject = r.result match
      case Some(Left(e: InvalidObject)) => e
      case other => fail(s"expected InvalidObject, got $other")

    val absent = TestReader(3, 2)
    absent.receiveReadResponse(ok(0, r0, t0))
    absent.receiveReadResponse(err(1, ReadError.ObjectNotFound))
    absent.receiveReadResponse(err(2, ReadError.ObjectMismatch))
    invalid(absent).provesDeletion should be (true)

    // Replication(3, 2): two errors end the read, but a StoreNotFound says nothing of the object
    val unhosted = TestReader(3, 2)
    unhosted.receiveReadResponse(ok(0, r0, t0))
    unhosted.receiveReadResponse(err(1, ReadError.ObjectNotFound))
    unhosted.receiveReadResponse(err(2, ReadError.StoreNotFound))
    invalid(unhosted).provesDeletion should be (false)

    val noneFound = TestReader(3, 2)
    noneFound.receiveReadResponse(err(0, ReadError.StoreNotFound))
    noneFound.receiveReadResponse(err(1, ReadError.StoreNotFound))
    invalid(noneFound).provesDeletion should be (false)

    // Replication(5, 4): the read ends at three errors (more than width - consistent threshold 3), and two absence
    // replies already exceed width - writeThreshold = 1
    val wide = new TestReader(DataObjectPointer(ObjectId(objUUID), pool, Array[Byte]()), Replication(5, 4))
    wide.receiveReadResponse(err(0, ReadError.ObjectNotFound))
    wide.receiveReadResponse(err(1, ReadError.ObjectNotFound))
    wide.receiveReadResponse(err(2, ReadError.StoreNotFound))
    invalid(wide).provesDeletion should be (true)

    // transaction-requirements 9.4: a commit voter that has not applied the allocation yet answers AllocationPending,
    // which is no absence. Read straight after the allocation commits, the object is not proven deleted
    val pending = TestReader(3, 2)
    pending.receiveReadResponse(err(0, ReadError.AllocationPending))
    pending.receiveReadResponse(err(1, ReadError.ObjectNotFound))
    pending.receiveReadResponse(err(2, ReadError.AllocationPending))
    invalid(pending).provesDeletion should be (false)
  }

  test("A consistent majority at refcount 0 proves the deletion") {
    // ok() replies carry refcount 0
    val r = TestReader(3, 2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.receiveReadResponse(ok(1, r0, t0))
    r.result match
      case Some(Left(e: InvalidObject)) => e.provesDeletion should be (true)
      case other => fail(s"expected InvalidObject, got $other")
  }

  test("Simple Corruption Failure") {
    val r = TestReader(3,2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.result should be (None)
    r.receiveReadResponse(err(1, ReadError.CorruptedObject))
    r.result should be (None)
    r.receiveReadResponse(err(2, ReadError.CorruptedObject))

    r.result match {
      case Some(Left(err: CorruptedObject)) => err.pointer should be (r.pointer)
      case _ => fail("bah")
    }
  }

  test("Mixed error response failure") {
    val r = TestReader(3,2)
    r.receiveReadResponse(ok(0, r0, t0))
    r.result should be (None)
    r.receiveReadResponse(err(1, ReadError.ObjectMismatch))
    r.result should be (None)
    r.receiveReadResponse(err(2, ReadError.ObjectNotFound))

    r.result match {
      case Some(Left(err: InvalidObject)) => err.pointer should be (r.pointer)
      case _ => fail("bah")
    }
  }

  test("Resolve with errors") {
    val r = TestReader(5,3)
    r.receiveReadResponse(err(0, ReadError.CorruptedObject))
    r.rstates should be (None)
    r.receiveReadResponse(ok(1, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(ok(2, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(err(3, ReadError.CorruptedObject))
    r.rstates should be (None)
    r.receiveReadResponse(ok(4, r0, t0))
    r.rstates.nonEmpty should be (true)
  }

  test("A majority revision wins over a stale store whose timestamp a later refcount update raised") {
    // s0 missed r1 but applied a later refcount update that s1-s3 have not applied yet. s4 never answers
    val r = TestReader(5,3)
    r.receiveReadResponse(ok(0, r0, t3))
    r.receiveReadResponse(ok(1, r1, t1))
    r.receiveReadResponse(ok(2, r1, t1))
    r.rstates should be (None)
    r.receiveReadResponse(ok(3, r1, t1))
    r.rstates.map(_.map(_.storeId).toSet) should be (Some(Set(s1, s2, s3)))
  }

  test("No revision is chosen while none is held by a majority") {
    val r = TestReader(5,3)
    r.receiveReadResponse(ok(0, r0, t3))
    r.receiveReadResponse(ok(1, r0, t3))
    r.receiveReadResponse(ok(2, r1, t1))
    r.receiveReadResponse(ok(3, r1, t1))
    r.receiveReadResponse(err(4, ReadError.CorruptedObject))
    r.rstates should be (None)
    r.result should be (None)
  }

  test("Rereads override previous state") {
    val r = TestReader(5,3)
    r.receiveReadResponse(ok(0, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(ok(1, r0, t0))
    r.rstates should be (None)
    r.receiveReadResponse(ok(2, r1, t1))
    r.rstates should be (None)
    //rereads should be (Set(0,1))
    r.receiveReadResponse(ok(0, r1, t1))
    r.rstates should be (None)
    r.receiveReadResponse(ok(1, r1, t1))
    r.rstates.nonEmpty should be (true)
  }
}

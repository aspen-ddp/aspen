package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID
import io.github.aspen_ddp.aspen.client.{CorruptedObject, DataObjectState, InvalidObject, ReadDriverClient}
import io.github.aspen_ddp.aspen.common.network.{ClientId, ReadResponse}
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, MetadataObjectState, ObjectState, TransactionStatusCache}
import io.github.aspen_ddp.aspen.client.internal.network.Messenger
import io.github.aspen_ddp.aspen.common.network.{ClientRequest, HostMessage, Read, TxMessage}
import io.github.aspen_ddp.aspen.common.objects.{ByteRanges, DataObjectPointer, FullObject, Key, KeySet, KeyValueObjectPointer, MetadataOnly, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, ReadError, ReadType, Value}
import io.github.aspen_ddp.aspen.server.store.{KVObjectState, ValueState => StoreValueState}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}
import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowOpPolicy}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.language.implicitConversions

object BaseReadDriverSuite {
  val awaitDuration = Duration(100, MILLISECONDS)

  val objId = ObjectId(new UUID(0,1))
  val poolId = PoolId(new UUID(0,2))
  val readUUID = new UUID(0,3)
  val cliUUID = new UUID(0,4)

  val ida = Replication(3,2)

  val ds0 = StoreId(poolId, 0)
  val ds1 = StoreId(poolId, 1)
  val ds2 = StoreId(poolId, 2)

  val ptr = DataObjectPointer(objId, poolId)
  val kvptr = KeyValueObjectPointer(objId, poolId)
  val rev = ObjectRevision.Null
  val ref = ObjectRefcount(1,1)

  val odata = DataBuffer(List[Byte](1,2,3,4).toArray)

  val noLocks = Some(Map[StoreId, List[TransactionDescription]]())

  val client = ClientId(cliUUID)

}

class BaseReadDriverSuite  extends AsyncFunSuite with Matchers {
  import BaseReadDriverSuite._


  def mkReader(client: ReadDriverClient,
               objectPointer: ObjectPointer = ptr,
               readUUID:UUID = readUUID,
               comment: String = "",
               readType: ReadType = FullObject()) = {
    new BaseReadDriver(client, objectPointer, ida, readUUID, comment, readType) {
      given ec: ExecutionContext = this.client.clientContext
    }
  }

  test("Fail with invalid object") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val nrev = ObjectRevision(TransactionId(new UUID(0,1)))
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))

    val ts = HLCTimestamp.now
    val readTime = HLCTimestamp(ts.asLong - 100)

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, readTime, Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, readTime, Left(ReadError.ObjectNotFound)))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, readTime, Left(ReadError.ObjectMismatch)))

    r.readResult.isCompleted should be (true)

    recoverToSucceededIf[InvalidObject] {
      r.readResult
    }
  }

  test("Fail with corrupted object") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val nrev = ObjectRevision(TransactionId(new UUID(0,1)))
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))

    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Left(ReadError.CorruptedObject)))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, Left(ReadError.CorruptedObject)))

    r.readResult.isCompleted should be (true)

    recoverToSucceededIf[CorruptedObject] {
      r.readResult
    }
  }

  test("Succeed with errors") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val nrev = ObjectRevision(TransactionId(new UUID(0,1)))
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))
    val ts = HLCTimestamp.now
    val readTime = HLCTimestamp(ts.asLong - 100)

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, readTime, Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, readTime, Left(ReadError.ObjectNotFound)))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, readTime, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, readTime, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (true)
    val o = Await.result(r.readResult, awaitDuration)

    //    o match {
    //      case Left(_) =>
    //      case Right((ds:DataObjectState, o)) =>
    //        println(s"ptr(${ds.pointer}), rev(${ds.revision}), ref(${ds.refcount}), ts(${ds.timestamp}), data(${com.ibm.aspen.util.db2string(ds.data)})")
    //        println(s"ptr(${ptr}), rev(${nrev2}), ref(${ref}), ts(${ts}), data(${com.ibm.aspen.util.db2string(odata)})")
    //    }

    o should be (DataObjectState(ptr, nrev2, ref, ts, readTime, ida, 5, odata))
  }

  test("Ignore old revisions") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val nrev = ObjectRevision(TransactionId(new UUID(0,1)))
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(rev,   ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Right(ReadResponse.CurrentState(nrev,  ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (true)
    val o = Await.result(r.readResult, awaitDuration)

    o should be (DataObjectState(ptr, nrev2, ref, ts, ts, ida, 5, odata))
  }

  test("Use minimum readTime") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val nrev = ObjectRevision(TransactionId(new UUID(0,1)))
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))
    val ts = HLCTimestamp.now

    val minTs = HLCTimestamp(ts.asLong-100)

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(rev,   ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Right(ReadResponse.CurrentState(nrev,  ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, minTs, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(nrev2, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (true)
    val o = Await.result(r.readResult, awaitDuration)

    o should be (DataObjectState(ptr, nrev2, ref, ts, minTs, ida, 5, odata))
  }


  test("Successful read with data and locks") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (false)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set()))))
    r.readResult.isCompleted should be (true)
    val o = Await.result(r.readResult, awaitDuration)

    o should be (DataObjectState(ptr, rev, ref, ts, ts, ida, 5, odata))
  }


  /** Records the client requests a read driver makes */
  class RecordingClient extends ReadDriverClient.NoOp(client):
    var requests: List[ClientRequest] = Nil

    override private[client] val messenger: Messenger = new Messenger:
      def sendClientRequest(msg: ClientRequest): Unit = requests = msg :: requests
      def sendTransactionMessage(msg: TxMessage): Unit = ()
      def sendTransactionMessages(msg: List[TxMessage]): Unit = ()
      def sendHostMessage(msg: HostMessage): Unit = ()
      def dropCacheForStore(storeId: StoreId): Unit = ()

  val kvKey = Key(Array[Byte](5))

  def kvData(rev: ObjectRevision, ts: HLCTimestamp): Option[DataBuffer] =
    Some(KVObjectState.encode(None, None, None, None,
      Map(kvKey -> new StoreValueState(Value(Array[Byte](1)), rev, ts))))

  /** ds1 replies stale first; ds0 and ds2 then complete the read; ds1 replies stale again.
    * Stores send no object data for metadata-only reads */
  def runStaleStoreReadOf(readType: ReadType, pointer: ObjectPointer,
                          refcount: ObjectRefcount = ref): (RecordingClient, Future[ObjectState]) =
    val m = new RecordingClient
    val r = mkReader(m, objectPointer = pointer, readType = readType)
    val nrev2 = ObjectRevision(TransactionId(new UUID(0,2)))
    val ts = HLCTimestamp.now
    val oldTs = HLCTimestamp(ts.asLong - 1000)

    def data(rv: ObjectRevision, t: HLCTimestamp): Option[DataBuffer] = (readType, pointer) match
      case (_: MetadataOnly, _) => None
      case (_, _: KeyValueObjectPointer) => kvData(rv, t)
      case _ => Some(odata)

    def cs(rv: ObjectRevision, t: HLCTimestamp) = Right(ReadResponse.CurrentState(rv, refcount, t, 5, data(rv, t), Set()))

    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, cs(rev, oldTs)))
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, cs(nrev2, ts)))
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, cs(nrev2, ts)))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, cs(rev, oldTs)))

    (m, r.readResult)

  def runStaleStoreRead(readType: ReadType): (RecordingClient, KeyValueObjectState) =
    val (m, result) = runStaleStoreReadOf(readType, kvptr)
    (m, Await.result(result, awaitDuration).asInstanceOf[KeyValueObjectState])

  test("full KV read sends no rebuild to a stale store") {
    val (m, kvos) = runStaleStoreRead(FullObject())
    kvos.partial should be (false)
    m.requests should be (Nil)
  }

  test("partial KV read completes with partial state") {
    val (m, kvos) = runStaleStoreRead(KeySet(List(kvKey)))
    kvos.partial should be (true)
    kvos.contents.contains(kvKey) should be (true)
    kvos.getRebuildDataForStore(ds1) should be (None)
  }

  test("partial Data ByteRanges read completes") {
    val (m, result) = runStaleStoreReadOf(ByteRanges(List((0, 4)), 0), ptr)
    val dos = Await.result(result, awaitDuration)
    dos.getRebuildDataForStore(ds1) should be (None)
  }

  test("partial KV read sends its read type") {
    val m = new RecordingClient
    val r = mkReader(m, objectPointer = kvptr, readType = KeySet(List(kvKey)))
    r.begin()
    val reads = m.requests.collect { case rd: Read => rd }
    reads.size should be (3)
    reads.foreach(_.readType should be (KeySet(List(kvKey))))
    succeed
  }

  def checkMetadataOnlyRead(pointer: ObjectPointer) =
    val (m, result) = runStaleStoreReadOf(MetadataOnly(), pointer)
    Await.result(result, awaitDuration) match
      case mos: MetadataObjectState =>
        mos.revision should be (ObjectRevision(TransactionId(new UUID(0,2))))
        mos.refcount should be (ref)
      case other => fail(s"Expected a MetadataObjectState, got $other")

  test("metadata-only KV read returns metadata") {
    checkMetadataOnlyRead(kvptr)
  }

  test("metadata-only Data read returns metadata") {
    checkMetadataOnlyRead(ptr)
  }

  test("metadata-only read of a deleted object fails with invalid object") {
    val (m, result) = runStaleStoreReadOf(MetadataOnly(), ptr, refcount = ObjectRefcount(2, 0))
    recoverToSucceededIf[InvalidObject](result)
  }

  test("retrying a read prints nothing and restores nothing while trace logging is off") {
    val m = ReadDriverClient.NoOp(client)
    val r = mkReader(m)
    val cs = ReadResponse.CurrentState(rev, ref, HLCTimestamp.now, 4, Some(odata), Set())
    r.receiveReadResponse(ReadResponse(BaseReadDriverSuite.client, ds0, readUUID, HLCTimestamp.now, Right(cs)))
    r.receiveReadResponse(ReadResponse(BaseReadDriverSuite.client, ds1, readUUID, HLCTimestamp.now, Right(cs)))

    val out = new java.io.ByteArrayOutputStream()
    Console.withOut(out):
      (0 until 6).foreach(_ => r.begin())

    out.toString shouldBe ""
    Future.successful(succeed)
  }

  // A read racing a commit: a store replies with the old revision and a lock of a transaction not yet known to have
  // committed. Without an immediate re-read the read waits for the next full resend (2 s for amoeba-disk serve)
  val lockTx = TransactionId(new UUID(0, 9))
  val lockTxRev = ObjectRevision(lockTx)

  def reads(m: RecordingClient, store: StoreId): Int =
    m.requests.count { case rd: Read => rd.toStore == store; case _ => false }

  def stale(ts: HLCTimestamp) = Right(ReadResponse.CurrentState(rev, ref, ts, 5, Some(odata), Set(lockTx)))
  def current(ts: HLCTimestamp) = Right(ReadResponse.CurrentState(lockTxRev, ref, ts, 5, Some(odata), Set()))

  test("a store holding the lock of the revision another store returned is re-read at once") {
    val m = new RecordingClient
    val r = mkReader(m)
    val ts = HLCTimestamp.now
    val oldTs = HLCTimestamp(ts.asLong - 1000)

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, stale(oldTs)))
    reads(m, ds0) shouldBe 0
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, current(ts)))
    // Stores only apply committed transactions, so ds1's revision shows the lock holder committed
    reads(m, ds0) shouldBe 1
    r.readResult.isCompleted shouldBe false

    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, Left(ReadError.ObjectNotFound)))
    reads(m, ds0) shouldBe 1 // One re-read per stale reply

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, current(ts)))
    Await.result(r.readResult, awaitDuration).revision shouldBe lockTxRev
  }

  test("a store holding a lock is re-read at the next reply once its transaction is known to have committed") {
    val m = new RecordingClient:
      override val txStatusCache: TransactionStatusCache = new TransactionStatusCache()
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, stale(ts)))
    m.txStatusCache.transactionCommitted(lockTx)
    reads(m, ds0) shouldBe 0
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Left(ReadError.ObjectNotFound)))
    reads(m, ds0) shouldBe 1
  }

  def lastRead(m: RecordingClient, store: StoreId): Read =
    m.requests.collect { case rd: Read if rd.toStore == store => rd }.head

  test("a re-read for a known-committed lock names that transaction") {
    val m = new RecordingClient:
      override val txStatusCache: TransactionStatusCache = new TransactionStatusCache()
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.begin()
    m.requests.collect { case rd: Read => rd }.foreach(_.awaitCommit shouldBe Set())

    m.txStatusCache.transactionCommitted(lockTx)
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, stale(ts)))
    lastRead(m, ds0).awaitCommit shouldBe Set(lockTx)
    lastRead(m, ds1).awaitCommit shouldBe Set()
  }

  test("a re-read of a lock that became known committed after the reply names that transaction") {
    val m = new RecordingClient:
      override val txStatusCache: TransactionStatusCache = new TransactionStatusCache()
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, stale(ts)))
    m.txStatusCache.transactionCommitted(lockTx)
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Left(ReadError.ObjectNotFound)))
    lastRead(m, ds0).awaitCommit shouldBe Set(lockTx)
  }

  // A commit voter that has not applied the object's allocation answers AllocationPending (transaction-requirements
  // 9.4): the allocation will apply, or abort and the store then answers ObjectNotFound. Neither the reply nor a
  // threshold of them ends the read, which would fail a read of an object the client was just told it allocated
  test("an AllocationPending reply re-reads that store at once and never ends the read") {
    val m = new RecordingClient
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, Left(ReadError.AllocationPending)))
    reads(m, ds0) shouldBe 1
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Left(ReadError.AllocationPending)))
    reads(m, ds1) shouldBe 1
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, Left(ReadError.AllocationPending)))
    reads(m, ds2) shouldBe 1
    r.readResult.isCompleted shouldBe false

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, current(ts)))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, current(ts)))
    Await.result(r.readResult, awaitDuration).revision shouldBe lockTxRev
  }

  test("a store holding the lock of an undecided transaction is not re-read") {
    val m = new RecordingClient
    val r = mkReader(m)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, stale(ts)))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, Left(ReadError.ObjectNotFound)))
    m.requests shouldBe Nil
  }

  // A blind KV insert leaves the object's revision unchanged: only the key's revision on a store that applied it shows
  // that the insert committed. A store still holding its lock must be re-read at once, not at the next full resend
  val insertTx = TransactionId(new UUID(0, 7))

  def kvReply(withKey: Boolean, locks: Set[TransactionId] = Set()) =
    val ts = HLCTimestamp.now
    Right(ReadResponse.CurrentState(rev, ref, ts, 5,
      if withKey then kvData(ObjectRevision(insertTx), ts) else Some(KVObjectState.encode(None, None, None, None, Map())),
      locks))

  def hasKey(r: BaseReadDriver): Boolean =
    Await.result(r.readResult, awaitDuration).asInstanceOf[KeyValueObjectState].contents.contains(kvKey)

  test("a store holding the lock of a KV insert another store has applied is re-read at once") {
    val m = new RecordingClient
    val r = mkReader(m, objectPointer = kvptr)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, kvReply(withKey = true)))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvReply(withKey = false, locks = Set(insertTx))))
    reads(m, ds1) shouldBe 1
    r.readResult.isCompleted shouldBe false

    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvReply(withKey = true)))
    hasKey(r) shouldBe true
  }

  test("a store holding the lock of a KV insert is re-read once another store's reply shows the insert applied") {
    val m = new RecordingClient
    val r = mkReader(m, objectPointer = kvptr)
    val ts = HLCTimestamp.now

    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvReply(withKey = false, locks = Set(insertTx))))
    reads(m, ds1) shouldBe 0
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, kvReply(withKey = true)))
    reads(m, ds1) shouldBe 1

    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvReply(withKey = true)))
    hasKey(r) shouldBe true
  }

  test("a lock summary reports every lock's count but only a few of their ids") {
    val few = Set.fill(BaseReadDriver.MaxLocksReported)(TransactionId(UUID.randomUUID()))
    val many = Set.fill(5000)(TransactionId(UUID.randomUUID()))

    BaseReadDriver.lockSummary(Set()) shouldBe "0[]"
    few.foreach(id => BaseReadDriver.lockSummary(few) should include(id.uuid.toString))

    val summary = BaseReadDriver.lockSummary(many)
    summary should startWith("5000[")
    summary should endWith(",...]")
    summary.length should be < 200
    Future.successful(succeed)
  }

  test("the test harness's read driver re-sends a read whose replies cannot be restored yet") {
    // A KV insert leaves the object's revision unchanged. A read racing it can find the key on one store of three
    // while another store holds the insert's lock, its commit queued behind an earlier one: the key can be neither
    // restored nor taken as deleted, and only a re-read gets replies that can be
    val readsSent = new java.util.concurrent.atomic.AtomicInteger()
    val m = new RecordingClient:
      override private[client] val messenger: Messenger = new Messenger:
        def sendClientRequest(msg: ClientRequest): Unit = msg match
          case _: Read => readsSent.incrementAndGet()
          case _ => ()
        def sendTransactionMessage(msg: TxMessage): Unit = ()
        def sendTransactionMessages(msg: List[TxMessage]): Unit = ()
        def sendHostMessage(msg: HostMessage): Unit = ()
        def dropCacheForStore(storeId: StoreId): Unit = ()
    val r = BaseReadDriver.noErrorRecoveryReadDriver(m, kvptr, ida, readUUID, "",
      FullObject())
    val insertTx = TransactionId(new UUID(0, 7))
    val ts = HLCTimestamp.now
    def kvs(withKey: Boolean, locks: Set[TransactionId] = Set()) = Right(ReadResponse.CurrentState(rev, ref, ts, 5,
      if withKey then kvData(ObjectRevision(insertTx), ts) else Some(KVObjectState.encode(None, None, None, None, Map())),
      locks))

    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts, kvs(withKey = true)))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvs(withKey = false, locks = Set(insertTx))))
    r.receiveReadResponse(ReadResponse(client, ds2, readUUID, ts, kvs(withKey = false)))
    r.readResult.isCompleted shouldBe false

    val deadline = System.nanoTime() + 5.seconds.toNanos
    while readsSent.get < ida.width && System.nanoTime() < deadline do
      Thread.sleep(5)
    readsSent.get should be >= ida.width

    // By the re-read the stores have applied the insert
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts, kvs(withKey = true)))
    Await.result(r.readResult, 1.second).asInstanceOf[KeyValueObjectState].contents.contains(kvKey) shouldBe true
  }

  // Settled reads (BaseReadDriver.settle)

  private def settledReader(m: ReadDriverClient) =
    val r = mkReader(m)
    r.settle()
    r

  private val t = TransactionId(new UUID(0, 7))
  private val later = TransactionId(new UUID(0, 8))
  private val tRev = ObjectRevision(t)

  private def reply(r: BaseReadDriver, store: StoreId, revision: ObjectRevision, locks: Set[TransactionId]): Unit =
    val ts = HLCTimestamp.now
    r.receiveReadResponse(ReadResponse(client, store, readUUID, ts,
      Right(ReadResponse.CurrentState(revision, ref, ts, 4, Some(odata), locks))))

  private def awaitedBy(m: RecordingClient): List[(StoreId, Set[TransactionId])] =
    m.requests.collect { case rd: Read => rd.toStore -> rd.awaitCommit }

  test("a settled read withholds a reply holding locks and re-reads it awaiting them") {
    // T committed (two of three stores voted commit) but nothing applied it, and this client does not know it
    // committed: an ordinary read would return the revision T replaces, from these three replies
    val m = new RecordingClient
    val r = settledReader(m)
    reply(r, ds0, rev, Set(t))
    reply(r, ds1, rev, Set(t))
    reply(r, ds2, rev, Set())
    r.readResult.isCompleted should be (false)
    awaitedBy(m).toSet should be (Set(ds0 -> Set(t), ds1 -> Set(t)))

    // Once the stores apply T, their parked re-reads are answered with it
    reply(r, ds0, tRev, Set())
    r.readResult.isCompleted should be (false)
    reply(r, ds1, tRev, Set())
    r.readResult.value.get.get.revision should be (tRev)
  }

  test("an ordinary read returns the replaced revision from the same replies") {
    val r = mkReader(ReadDriverClient.NoOp(client))
    reply(r, ds0, rev, Set(t))
    reply(r, ds1, rev, Set(t))
    r.readResult.value.get.get.revision should be (rev)
  }

  test("a settled read does not wait for locks a store takes after its first reply") {
    val m = new RecordingClient
    val r = settledReader(m)
    reply(r, ds0, rev, Set(t))
    reply(r, ds1, tRev, Set())
    // ds0 has released t but meanwhile locked `later`, which its first reply did not hold: settled
    reply(r, ds0, tRev, Set(later))
    r.readResult.value.get.get.revision should be (tRev)
    awaitedBy(m) should be (List(ds0 -> Set(t)))
  }

  // Settled re-read backoff (BaseReadDriver.rereadSettling)

  /** Holds scheduled tasks until the test runs them, recording their delays */
  class ManualScheduler extends BackgroundTaskManager(ExecutionContext.parasitic):
    var pending: List[(Duration, () => Unit)] = Nil

    override def schedule(delay: Duration)(fn: => Unit): BackgroundTaskManager.ScheduledTask =
      pending = pending :+ (delay -> (() => fn))
      BackgroundTaskManager.ShutdownTask

    def runNext(): Duration =
      val (delay, fn) = pending.head
      pending = pending.tail
      fn()
      delay

  class SchedulingClient extends RecordingClient:
    val scheduler = new ManualScheduler
    override def backgroundTaskManager: BackgroundTaskManager = scheduler

  /** A settled read whose clock the test sets */
  private def clockedSettledReader(m: ReadDriverClient): (BaseReadDriver, Long => Unit) =
    var now = 0L
    val r = new BaseReadDriver(m, ptr, ida, readUUID, "", FullObject()):
      given ec: ExecutionContext = this.client.clientContext
      override protected def nanoTime(): Long = now
    r.settle()
    (r, (d: Long) => now += d)

  test("a settled re-read the store answers without parking is re-sent with growing delays") {
    val m = new SchedulingClient
    val (r, _) = clockedSettledReader(m)
    // The first reply holding t is re-read at once: the store can park that re-read
    reply(r, ds0, rev, Set(t))
    awaitedBy(m) should be (List(ds0 -> Set(t)))
    m.scheduler.pending shouldBe empty

    // The store is at its parked-read cap and answers at once, still locked: re-read after 10, 20, 40 ms
    val delays = (1 to 3).map: _ =>
      val sentBefore = awaitedBy(m).size
      reply(r, ds0, rev, Set(t))
      awaitedBy(m).size shouldBe sentBefore // nothing sent at once
      m.scheduler.pending.size shouldBe 1
      val d = m.scheduler.runNext()
      awaitedBy(m).size shouldBe sentBefore + 1
      awaitedBy(m).head should be (ds0 -> Set(t))
      d
    delays.toList shouldBe List(10.millis, 20.millis, 40.millis)

    // A reply in the meantime from another full read adds no second re-read while one is scheduled
    reply(r, ds0, rev, Set(t))
    reply(r, ds0, rev, Set(t))
    m.scheduler.pending.size shouldBe 1
    val sent = awaitedBy(m).size
    m.scheduler.runNext() shouldBe 80.millis
    awaitedBy(m).size shouldBe sent + 1

    r.readResult.isCompleted shouldBe false
    // Once the lock is gone the read completes
    reply(r, ds0, tRev, Set())
    reply(r, ds1, tRev, Set())
    r.readResult.value.get.get.revision should be (tRev)
  }

  test("the settled backoff is capped at the parked-read wait, and a reply slower than it is re-read at once") {
    val m = new SchedulingClient
    val (r, advance) = clockedSettledReader(m)
    reply(r, ds0, rev, Set(t))
    val delays = (1 to 9).map: _ =>
      reply(r, ds0, rev, Set(t))
      m.scheduler.runNext()
    delays.last shouldBe BaseReadDriver.SettleBackoffMax
    delays.max shouldBe BaseReadDriver.SettleBackoffMax

    // A parked read answered at its expiry: as slow as the backoff, so no delay is added
    val sent = awaitedBy(m).size
    advance(BaseReadDriver.SettleBackoffMax.toNanos)
    reply(r, ds0, rev, Set(t))
    m.scheduler.pending shouldBe empty
    awaitedBy(m).size shouldBe sent + 1
  }

  test("the settled backoff engages and grows when the unparked replies take longer than it") {
    val m = new SchedulingClient
    val (r, advance) = clockedSettledReader(m)
    reply(r, ds0, rev, Set(t))
    // Each reply comes 15 ms after its re-read, longer than the first backoff, but far sooner than a parked read's
    // expiry: the store did not park it
    val delays = (1 to 4).map: _ =>
      advance(15.millis.toNanos)
      val sentBefore = awaitedBy(m).size
      reply(r, ds0, rev, Set(t))
      awaitedBy(m).size shouldBe sentBefore
      m.scheduler.pending.size shouldBe 1
      m.scheduler.runNext()
    delays.toList shouldBe List(10.millis, 20.millis, 40.millis, 80.millis)
  }

  test("a delayed settled re-read is not sent once the read has completed") {
    val m = new SchedulingClient
    val (r, _) = clockedSettledReader(m)
    reply(r, ds0, rev, Set(t))
    reply(r, ds0, rev, Set(t))
    m.scheduler.pending.size shouldBe 1
    reply(r, ds1, tRev, Set())
    reply(r, ds2, tRev, Set())
    r.readResult.value.get.get.revision should be (tRev)
    val sent = m.requests.size
    m.scheduler.runNext()
    m.requests.size shouldBe sent
  }

  test("an ordinary read re-reads a store holding a known-committed lock at once, however fast it answers") {
    val m = new SchedulingClient:
      override val txStatusCache: TransactionStatusCache = new TransactionStatusCache()
    val r = mkReader(m)
    m.txStatusCache.transactionCommitted(t)
    (1 to 3).foreach(_ => reply(r, ds0, rev, Set(t)))
    m.scheduler.pending shouldBe empty
    awaitedBy(m) should be (List.fill(3)(ds0 -> Set(t)))
  }

  // Re-reads of disagreeing replies (BaseReadDriver.rereadIfStalled)

  private val u = TransactionId(new UUID(0, 8))
  private val uRev = ObjectRevision(u)

  test("replies that reach the threshold but disagree are re-read after a short delay, lock holders awaiting their locks") {
    val m = new SchedulingClient
    val r = mkReader(m)
    // Three revisions, one store each: commits are mid-flight, and this client knows none of them committed
    reply(r, ds0, rev, Set())
    m.scheduler.pending shouldBe empty // below the threshold: the other stores' replies are still to come
    reply(r, ds1, tRev, Set(u))
    m.requests shouldBe Nil
    m.scheduler.pending.size shouldBe 1
    reply(r, ds2, uRev, Set())
    m.scheduler.pending.size shouldBe 1 // one re-read at a time

    m.scheduler.runNext() shouldBe BaseReadDriver.StallRereadStart
    awaitedBy(m).toSet shouldBe Set(ds0 -> Set(), ds1 -> Set(u), ds2 -> Set())

    // The re-read's replies still disagree: the next waits twice as long
    reply(r, ds0, rev, Set())
    m.scheduler.pending shouldBe empty // a threshold of fresh replies is needed again
    reply(r, ds2, uRev, Set())
    m.scheduler.pending.size shouldBe 1
    m.scheduler.runNext() shouldBe BaseReadDriver.StallRereadStart * 2

    // Settled: the read completes and schedules nothing more
    reply(r, ds1, uRev, Set())
    r.readResult.value.get.get.revision should be (uRev)
    m.scheduler.pending shouldBe empty
  }

  test("the delay between re-reads of disagreeing replies is capped below the full resend") {
    val m = new SchedulingClient
    val r = mkReader(m)
    val delays = (1 to 10).map: _ =>
      reply(r, ds0, rev, Set())
      reply(r, ds1, tRev, Set())
      m.scheduler.runNext()
    delays.max shouldBe BaseReadDriver.StallRereadMax
    BaseReadDriver.StallRereadMax should be < 2.seconds
  }

  test("replies being re-read for a known-committed lock do not count toward a re-read of disagreeing replies") {
    val m = new SchedulingClient:
      override val txStatusCache: TransactionStatusCache = new TransactionStatusCache()
    val r = mkReader(m)
    m.txStatusCache.transactionCommitted(t)
    reply(r, ds0, rev, Set(t))
    reply(r, ds1, rev, Set(t))
    reply(r, ds2, tRev, Set())
    m.scheduler.pending shouldBe empty
  }

  test("a scheduled re-read of disagreeing replies is not sent once the read has completed") {
    val m = new SchedulingClient
    val r = mkReader(m)
    reply(r, ds0, rev, Set())
    reply(r, ds1, tRev, Set())
    m.scheduler.pending.size shouldBe 1
    reply(r, ds2, tRev, Set())
    r.readResult.value.get.get.revision should be (tRev)
    m.scheduler.runNext()
    m.requests shouldBe Nil
  }

  // Slow-read diagnostics

  private def slowClient(policy: SlowOpPolicy = SlowOpPolicy.Default): RecordingClient =
    new RecordingClient:
      override def slowOps: SlowOpPolicy = policy

  /** A read whose clock the test sets. The clock starts at 1_000_000_000 */
  private def clockedReader(m: ReadDriverClient, pointer: ObjectPointer = ptr): (BaseReadDriver, Long => Unit) =
    var now = 1_000_000_000L
    val r = new BaseReadDriver(m, pointer, ida, readUUID, "why", FullObject()):
      given ec: ExecutionContext = this.client.clientContext
      override protected def nanoTime(): Long = now
    (r, (to: Long) => now = to)

  private val Start = 1_000_000_000L
  private val Sec = 1_000_000_000L

  test("slow snapshot lists each store's last reply or silence") {
    val (r, setNow) = clockedReader(slowClient())
    r.begin()
    reply(r, ds0, rev, Set(t))
    setNow(Start + 500_000_000L)
    reply(r, ds2, tRev, Set()) // disagree: the read stays open
    val text = r.slowSnapshot(Start + 1_500_000_000L).get
    text should (include(readUUID.toString) and include("no reply: 1") and include("locks=") and include("resends") and
      include("age 1500ms") and include("SLOW READ"))
    // How long ago each store's last reply arrived
    text should (include regex ("0: [^;]*, 1500ms ago") and include regex ("2: [^;]*, 1000ms ago"))
    r.ageNanos(Start + Sec) should be (Sec)
  }

  test("snapshot of a large KV object is bounded") {
    val (r, _) = clockedReader(slowClient(), kvptr)
    val ts = HLCTimestamp.now
    val big = Some(KVObjectState.encode(None, None, None, None,
      (0 until 10_000).map(i => Key(java.nio.ByteBuffer.allocate(4).putInt(i).array()) ->
        new StoreValueState(Value(Array[Byte](1)), ObjectRevision(TransactionId(new UUID(1, i))), ts)).toMap))
    r.receiveReadResponse(ReadResponse(client, ds0, readUUID, ts,
      Right(ReadResponse.CurrentState(rev, ref, ts, 5, big, Set(t)))))
    r.receiveReadResponse(ReadResponse(client, ds1, readUUID, ts,
      Right(ReadResponse.CurrentState(tRev, ref, ts, 5, big, Set(t, later)))))
    r.readResult.isCompleted should be (false)
    r.slowSnapshot(Start + 1_500_000_000L).get.length should be < 2000
  }

  test("snapshot is throttled, and none once completed") {
    val (r, _) = clockedReader(slowClient())
    r.slowSnapshot(Start + 500_000_000L) should be (None)
    r.slowSnapshot(Start + 1_100_000_000L).isDefined should be (true)
    r.slowSnapshot(Start + 1_200_000_000L) should be (None)
    reply(r, ds0, rev, Set())
    reply(r, ds1, rev, Set())
    r.readResult.isCompleted should be (true)
    r.slowSnapshot(Start + 60 * Sec) should be (None)
  }

  test("a disabled policy gives no snapshot") {
    val (r, _) = clockedReader(slowClient(SlowOpPolicy.Disabled))
    r.slowSnapshot(Start + 60 * Sec) should be (None)
  }

  test("completed-slowly line uses the policy threshold and phases") {
    val lines = new java.util.concurrent.ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Warn): rec =>
      val text = rec.messages.map(_.logOutput.plainText).mkString
      if text.contains(readUUID.toString) then lines.add(text)
    val (r, setNow) = clockedReader(slowClient(SlowOpPolicy(threshold = 500.millis)))
    LogCapture.during(LogCapture.Aspen, handler):
      r.begin()
      setNow(Start + 100_000_000L)
      reply(r, ds0, rev, Set())
      setNow(Start + 600_000_000L)
      reply(r, ds1, rev, Set())
    r.readResult.isCompleted should be (true)
    val slow = lines.toArray.map(_.toString).filter(_.contains("SLOW READ"))
    slow.length should be (1)
    slow.head should (include("first response") and include("600ms"))
  }

  test("a read faster than the policy threshold logs nothing") {
    val lines = new java.util.concurrent.ConcurrentLinkedQueue[String]
    val handler = scribe.handler.LogHandler(scribe.Level.Warn): rec =>
      val text = rec.messages.map(_.logOutput.plainText).mkString
      if text.contains(readUUID.toString) then lines.add(text)
    val (r, setNow) = clockedReader(slowClient(SlowOpPolicy(threshold = 500.millis)))
    LogCapture.during(LogCapture.Aspen, handler):
      r.begin()
      setNow(Start + 400_000_000L)
      reply(r, ds0, rev, Set())
      reply(r, ds1, rev, Set())
    r.readResult.isCompleted should be (true)
    lines.size should be (0)
  }
}

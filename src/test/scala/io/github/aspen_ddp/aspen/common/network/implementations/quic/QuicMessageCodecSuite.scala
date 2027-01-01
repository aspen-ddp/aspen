package io.github.aspen_ddp.aspen.common.network.implementations.quic

import io.netty.buffer.{ByteBuf, ByteBufAllocator, CompositeByteBuf, PooledByteBufAllocator, Unpooled}
import io.netty.util.ResourceLeakDetector
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{IDA, Replication}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceId}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.paxos.ProposalId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.*
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class QuicMessageCodecSuite extends AnyFunSuite with Matchers with BeforeAndAfterAll:

  private val alloc: ByteBufAllocator = PooledByteBufAllocator.DEFAULT
  private var previousLevel: ResourceLeakDetector.Level = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    previousLevel = ResourceLeakDetector.getLevel
    ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID)

  override def afterAll(): Unit =
    ResourceLeakDetector.setLevel(previousLevel)

  private def uuid(n: Int): UUID = new UUID(n.toLong << 32 | n.toLong, n.toLong)
  private def storeId(n: Int): StoreId = StoreId(PoolId(uuid(n)), n.toByte)
  private def dataPtr(n: Int): DataObjectPointer = DataObjectPointer(ObjectId(uuid(n)), PoolId(uuid(n + 100)), Array[Byte](n.toByte))
  private def rev(n: Int): ObjectRevision = ObjectRevision(TransactionId(uuid(n)))
  private def bytes(n: Int, seed: Int = 0): Array[Byte] = Array.tabulate[Byte](n)(i => (i * 7 + seed).toByte)

  private val ida: IDA = Replication(3, 2)
  private def txd = TransactionDescription(
    TransactionId(uuid(1)), HLCTimestamp(1000L), dataPtr(2), 1.toByte,
    List(DataUpdate(dataPtr(4), rev(5), DataUpdateOperation.Overwrite)), Nil, None, Nil, Nil, ida,
    Map(dataPtr(2).poolId -> ida))

  private def prepare(updates: List[ObjectUpdate]) =
    TxPrepare(storeId(10), storeId(11), txd, ProposalId(1, 1.toByte), updates, fromClient = false)

  private def readResponse(data: Option[DataBuffer]) =
    ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
      Right(ReadResponse.CurrentState(rev(4), ObjectRefcount(1, 5), HLCTimestamp(2000L), 1024, data,
        Set(TransactionId(uuid(5)), TransactionId(uuid(6))))))

  /** A single-section message (the payload is its only out-of-band data section) */
  private def dataPrepare(data: DataBuffer): TxPrepare =
    prepare(List(ObjectUpdate(ObjectId(uuid(7)), data)))

  private def fixtures: List[Message] = List(
    HostHeartbeat(HostId(uuid(1))),
    Read(storeId(10), ClientId(uuid(20)), uuid(30), dataPtr(1), FullObject()),
    TransactionCompletionQuery(storeId(1), ClientId(uuid(2)), uuid(3), TransactionId(uuid(4))),
    ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L), Left(ReadError.ObjectNotFound)),
    readResponse(Some(DataBuffer(bytes(50)))),
    readResponse(None),
    TransactionCompletionResponse(ClientId(uuid(1)), storeId(2), uuid(3), isComplete = true),
    CurrentAllocationsRequest(storeId(1), ClientId(uuid(2)), uuid(3)),
    CurrentAllocationsReply(ClientId(uuid(1)), storeId(2), uuid(3),
      List(PendingAllocation(TransactionId(uuid(4)), committed = true, List(dataPtr(5))))),
    OpenWriteHold(storeId(1), ClientId(uuid(2)), uuid(3), ObjectId(uuid(4)),
      Set(TransactionId(uuid(5)), TransactionId(uuid(6))), 1500L),
    WriteHoldOpened(ClientId(uuid(1)), storeId(2), uuid(3), Set(TransactionId(uuid(4)), TransactionId(uuid(5)))),
    AdmitWrites(storeId(1), ClientId(uuid(2)), uuid(3), Set(TransactionId(uuid(4)), TransactionId(uuid(5)))),
    WritesDrained(ClientId(uuid(1)), storeId(2), uuid(3)),
    ReleaseWriteHold(storeId(1), ClientId(uuid(2)), uuid(3)),
    TransactionResolved(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), committed = true),
    TransactionFinalized(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), committed = false),
    TransactionVote(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), TransactionDisposition.VoteCommit),
    TransactionVote(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), TransactionDisposition.VoteAbort),
    TransactionVote(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), TransactionDisposition.Undetermined),
    prepare(Nil),
    prepare(List(ObjectUpdate(ObjectId(uuid(7)), DataBuffer(bytes(30))),
      ObjectUpdate(ObjectId(uuid(8)), DataBuffer(bytes(40))))),
    TxPrepareResponse(storeId(1), storeId(2), TransactionId(uuid(3)),
      Right(TxPrepareResponse.Promise(Some(ProposalId(4, 1.toByte)))),
      ProposalId(3, 1.toByte), TransactionDisposition.VoteCommit, Nil),
    TxAccept(storeId(1), storeId(2), TransactionId(uuid(3)), ProposalId(4, 1.toByte)),
    TxAcceptResponse(storeId(1), storeId(2), TransactionId(uuid(3)), ProposalId(4, 1.toByte),
      Right(TxAcceptResponse.Accepted)),
    TxResolved(storeId(1), storeId(2), TransactionId(uuid(3)), committed = true, late = false, proof = false),
    TxCommitted(storeId(1), storeId(2), TransactionId(uuid(3)), List(ObjectId(uuid(4))), keptForReplay = true),
    TxFinalized(storeId(1), storeId(2), TransactionId(uuid(3)), committed = true, late = false, owed = Set(),
      startTimestamp = HLCTimestamp(0x123456789abcL)),
    TxHeartbeat(storeId(1), storeId(2), TransactionId(uuid(3)), finalizing = true),
    TxStatusRequest(storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4), HLCTimestamp(123456789L)),
    TxStatusResponse(storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4),
      Some(TxStatusResponse.TxStatus(TransactionStatus.Committed, finalized = true, late = false, holdsAcceptorState = true))),
    TxUnknownStore(storeId(1), storeId(2), TransactionId(uuid(3))),
    StartStoreTransfer(HostId(uuid(1)), ClientId(uuid(2)), StorageDeviceId(uuid(3)), storeId(4),
      HLCTimestamp(1000L), uuid(5)),
    dataPrepare(DataBuffer(bytes(100))),
    CheckStorageDevice(HostId(uuid(1)), ClientId(uuid(2)), StorageDeviceId(uuid(3))),
    ServiceMessage(HostId(uuid(1)), ClientId(uuid(2)), uuid(3), bytes(5)),
    ExecuteSystemTask(HostId(uuid(1)), ClientId(uuid(2)), uuid(3),
      KeyValueObjectPointer(ObjectId(uuid(9)), PoolId(uuid(109)), Array[Byte](9))),
    DeliverSystemTaskMessage(HostId(uuid(1)), ClientId(uuid(2)), uuid(3), bytes(5)),
    StoreSweptQuery(HostId(uuid(1)), ClientId(uuid(2)), uuid(3), storeId(4)),
    ArrivedStoreStatusRequest(HostId(uuid(1)), ClientId(uuid(2)),
      TxStatusRequest(storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4), HLCTimestamp(123456789L))),
    StoreArrived(storeId(1), HostId(uuid(2)), HLCTimestamp(1234L)),
    StoreSweptReply(ClientId(uuid(2)), HostId(uuid(1)), uuid(3), storeId(4), swept = true),
    StoreSweptReply(ClientId(uuid(2)), HostId(uuid(1)), uuid(3), storeId(4), swept = false)
  )

  /** ServiceMessage holds an Array, so case-class equality does not apply to it */
  private def assertSame(actual: Message, expected: Message): Unit =
    (actual, expected) match
      case (a: ServiceMessage, e: ServiceMessage) =>
        a.toHost shouldBe e.toHost
        a.fromClient shouldBe e.fromClient
        a.serviceUUID shouldBe e.serviceUUID
        a.encodedContent.toList shouldBe e.encodedContent.toList
      case _ => actual shouldBe expected

  /** Reads a stream frame the way a receiver would: strip frameLen, parse the prefix, slice the sections */
  private def decodeFrame(frame: ByteBuf): Either[String, QuicMessageCodec.Received] =
    val frameLen = frame.readLong()
    frameLen shouldBe frame.readableBytes().toLong
    val prefixLen = frame.readInt()
    val prefixBuf = frame.readSlice(prefixLen)
    QuicMessageCodec.parsePrefix(prefixBuf).flatMap: p =>
      val sections = p.sectionSizes.map: n =>
        val arr = new Array[Byte](n)
        frame.readBytes(arr)
        DataBuffer(arr)
      QuicMessageCodec.assemble(p, sections)

  /** Encodes as a stream frame and decodes it the way a receiver would, releasing the frame */
  private def streamRoundTrip(enc: QuicMessageCodec.Encoded): Either[String, QuicMessageCodec.Received] =
    val frame = enc.toStreamFrame(alloc)
    try decodeFrame(frame)
    finally frame.release()

  test("every message type round-trips through a stream frame"):
    fixtures.foreach: m =>
      val enc = QuicMessageCodec.encode(m, alloc)
      val prefix = enc.prefix
      val frame = enc.toStreamFrame(alloc)
      val view = frame.retainedDuplicate()
      val result = decodeFrame(view)
      view.release()
      frame.release()
      frame.refCnt() shouldBe 0
      prefix.refCnt() shouldBe 0
      assertSame(result.toOption.getOrElse(fail(s"$m: $result")).msg, m)

  test("TxPrepare with 5 updates keeps order"):
    val updates = (1 to 5).toList.map(i => ObjectUpdate(ObjectId(uuid(i)), DataBuffer(bytes(10 * i, i))))
    val m = prepare(updates)
    val enc = QuicMessageCodec.encode(m, alloc)
    val decoded = streamRoundTrip(enc).toOption.get.msg.asInstanceOf[TxPrepare]
    decoded shouldBe m
    decoded.objectUpdates.map(_.objectId) shouldBe updates.map(_.objectId)

  test("payload slices with non-zero position encode only their visible bytes"):
    val arr = bytes(40)
    val slice = DataBuffer(arr).slice(5, 10)
    val m = dataPrepare(slice)
    val enc = QuicMessageCodec.encode(m, alloc)
    enc.size shouldBe 4 + enc.prefix.readableBytes() + 10
    val decoded = streamRoundTrip(enc).toOption.get.msg.asInstanceOf[TxPrepare]
    decoded.objectUpdates.head.data.getByteArray.toList shouldBe arr.slice(5, 15).toList

    val enc2 = QuicMessageCodec.encode(m, alloc)
    val frame = enc2.toStreamFrame(alloc)
    val view = frame.retainedDuplicate()
    val decoded2 = decodeFrame(view).toOption.get.msg.asInstanceOf[TxPrepare]
    view.release()
    frame.release()
    decoded2.objectUpdates.head.data.getByteArray.toList shouldBe arr.slice(5, 15).toList

  private def roundTrip(m: Message): Message =
    val enc = QuicMessageCodec.encode(m, alloc)
    val frame = enc.toStreamFrame(alloc)
    val result = decodeFrame(frame)
    frame.release()
    result.toOption.getOrElse(fail(s"$m: $result")).msg

  test("ClusterTransportMessage round trips"):
    val m = ClusterTransportMessage(HostId(UUID.randomUUID()), UUID.randomUUID(), HostId(UUID.randomUUID()),
                                    Array.tabulate[Byte](3000)(_.toByte))
    roundTrip(m) shouldBe m   // 3000 bytes forces the stream path

  test("StoreMoved round trips through the QUIC codec"):
    val m = StoreMoved(StoreId(PoolId(UUID.randomUUID()), 1), HostId(UUID.randomUUID()), HLCTimestamp(12345), HLCTimestamp(23456))
    roundTrip(m) shouldBe m

  test("HostEndpointChanged round trips through the QUIC codec"):
    val m = HostEndpointChanged(HostId(UUID.randomUUID()), "10.1.2.3", 4000, 4001, 4002, HLCTimestamp(12345))
    roundTrip(m) shouldBe m

  test("GossipSubscribe round trips through the QUIC codec"):
    val m = GossipSubscribe(ClientId(UUID.randomUUID()))
    roundTrip(m) shouldBe m

  test("HostOnlineStatus round trips through the QUIC codec"):
    val m = HostOnlineStatus(List(HostId(UUID.randomUUID()), HostId(UUID.randomUUID())), List(HostId(UUID.randomUUID())))
    roundTrip(m) shouldBe m
    roundTrip(HostOnlineStatus(Nil, Nil)) shouldBe HostOnlineStatus(Nil, Nil)
    roundTrip(HostOnlineStatus(m.online, Nil, snapshot = true)) shouldBe HostOnlineStatus(m.online, Nil, snapshot = true)

  test("HostOnlineStatus carrying store availability round trips through the QUIC codec"):
    val poolId = PoolId(UUID.randomUUID())
    val m = HostOnlineStatus(List(HostId(UUID.randomUUID())), Nil, Map(
      StoreId(poolId, 0) -> StoreAvailability(offline = true, HLCTimestamp(100)),
      StoreId(poolId, 1) -> StoreAvailability(offline = false, HLCTimestamp(200))))
    roundTrip(m) shouldBe m

  test("StoreOffline round trips through the QUIC codec"):
    val m = StoreOffline(StoreId(PoolId(UUID.randomUUID()), 1), HLCTimestamp(12345))
    roundTrip(m) shouldBe m

  test("ClientGossip round trips through the QUIC codec"):
    for size <- List(0, 1, ClientGossip.MaxDataSize) do
      val m = ClientGossip(UUID.randomUUID(), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))
      roundTrip(m) shouldBe m

  test("ClientMessage round trips through the QUIC codec"):
    for size <- List(0, 1, ClientMessage.MaxDataSize) do
      val m = ClientMessage(ClientId(UUID.randomUUID()), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))
      roundTrip(m) shouldBe m

  test("empty payloads round-trip"):
    val msgs: List[Message] = List(
      prepare(List(ObjectUpdate(ObjectId(uuid(1)), DataBuffer.Empty))),
      readResponse(None),
      dataPrepare(DataBuffer.Empty))
    msgs.foreach: m =>
      val enc = QuicMessageCodec.encode(m, alloc)
      val result = streamRoundTrip(enc)
      result.map(_.msg) shouldBe Right(m)

  test("ReadResponse with Some(empty) data stays distinct from None"):
    // A ByteRanges read wholly past a slice's end returns empty data. Read as None it would count as a store
    // without data, and the read could never be restored
    val enc = QuicMessageCodec.encode(readResponse(Some(DataBuffer.Empty)), alloc)
    val result = streamRoundTrip(enc)
    result.map(_.msg) shouldBe Right(readResponse(Some(DataBuffer.Empty)))

  test("send path does not copy payloads"):
    val arr = bytes(2000)
    val m = dataPrepare(DataBuffer(arr))
    val enc = QuicMessageCodec.encode(m, alloc)
    val frame = enc.toStreamFrame(alloc)
    frame shouldBe a[CompositeByteBuf]
    val comp = frame.asInstanceOf[CompositeByteBuf]
    val last = comp.componentAtOffset(comp.readableBytes() - 1)
    last.readableBytes() shouldBe 2000
    arr(0) = 99.toByte
    arr(1999) = 77.toByte
    val nio = last.nioBuffer()
    nio.get(0) shouldBe 99.toByte
    nio.get(1999) shouldBe 77.toByte
    frame.release()


  test("a one-update TxPrepare carries its data as its one section, outside the protobuf header"):
    val m = dataPrepare(DataBuffer(bytes(5000)))
    val enc = QuicMessageCodec.encode(m, alloc)
    enc.sections.length shouldBe 1
    enc.sections(0).size shouldBe 5000
    val p = QuicMessageCodec.parsePrefix(enc.prefix).toOption.get
    p.sectionSizes.toList shouldBe List(5000)
    val frame = enc.toStreamFrame(alloc)
    val result = decodeFrame(frame)
    frame.release()
    result.map(_.msg) shouldBe Right(m)

  test("a one-update TxPrepare with empty data round-trips"):
    val m = dataPrepare(DataBuffer.Empty)
    val enc = QuicMessageCodec.encode(m, alloc)
    val result = streamRoundTrip(enc)
    result.map(_.msg) shouldBe Right(m)

  test("a one-update TxPrepare send path does not copy its data"):
    val arr = bytes(2000)
    val enc = QuicMessageCodec.encode(dataPrepare(DataBuffer(arr)), alloc)
    val frame = enc.toStreamFrame(alloc).asInstanceOf[CompositeByteBuf]
    val last = frame.componentAtOffset(frame.readableBytes() - 1)
    last.readableBytes() shouldBe 2000
    arr(0) = 99.toByte
    arr(1999) = 77.toByte
    val nio = last.nioBuffer()
    nio.get(0) shouldBe 99.toByte
    nio.get(1999) shouldBe 77.toByte
    frame.release()

  test("a one-update TxPrepare requires exactly one section"):
    val enc = QuicMessageCodec.encode(dataPrepare(DataBuffer(bytes(8))), alloc)
    val p = QuicMessageCodec.parsePrefix(enc.prefix).toOption.get
    enc.release()
    val none = p.copy(sectionSizes = Array.empty[Int])
    QuicMessageCodec.assemble(none, Array.empty[DataBuffer]).isLeft shouldBe true
    val two = p.copy(sectionSizes = Array(8, 8))
    QuicMessageCodec.assemble(two, Array(DataBuffer(bytes(8)), DataBuffer(bytes(8)))).isLeft shouldBe true

  test("a message is small up to SmallMessageBytes"):
    def sized(target: Int): QuicMessageCodec.Encoded =
      val base = QuicMessageCodec.encode(
        dataPrepare(DataBuffer.Empty), alloc)
      // an empty payload still adds a section length entry, so measure with one byte
      base.release()
      val one = QuicMessageCodec.encode(
        dataPrepare(DataBuffer(bytes(1))), alloc)
      val overhead = one.size - 1
      one.release()
      QuicMessageCodec.encode(
        dataPrepare(DataBuffer(bytes((target - overhead).toInt))),
        alloc)
    List((1023, true), (1024, true), (1025, false)).foreach: (target, expectSmall) =>
      val enc = sized(target)
      enc.size shouldBe target.toLong
      enc.isSmall shouldBe expectSmall
      enc.release()

  private def validPrefixBytes(m: Message): Array[Byte] =
    val enc = QuicMessageCodec.encode(m, alloc)
    val arr = new Array[Byte](enc.prefix.readableBytes())
    enc.prefix.getBytes(enc.prefix.readerIndex(), arr)
    enc.release()
    arr

  private def parse(arr: Array[Byte]): Either[String, QuicMessageCodec.Prefix] =
    val buf = Unpooled.wrappedBuffer(arr)
    try QuicMessageCodec.parsePrefix(buf)
    finally buf.release()

  test("malformed input returns Left"):
    val good = validPrefixBytes(dataPrepare(DataBuffer(bytes(8))))
    parse(good).isRight shouldBe true

    // truncated at several points
    List(0, 2, 5, good.length - 1).foreach(n => parse(good.take(n)).isLeft shouldBe true)

    // headerLen beyond the buffer
    val tooBig = good.clone()
    tooBig(0) = 0x7f.toByte
    parse(tooBig).isLeft shouldBe true

    // negative headerLen
    val neg = good.clone()
    neg(0) = 0xff.toByte
    parse(neg).isLeft shouldBe true

    // unparseable protobuf header
    val headerLen = java.nio.ByteBuffer.wrap(good).getInt()
    val garbage = good.clone()
    (4 until 4 + headerLen).foreach(i => garbage(i) = 0xff.toByte)
    parse(garbage).isLeft shouldBe true

    // negative section length (the last 4 bytes are the only section length)
    val negSection = good.clone()
    negSection(good.length - 4) = 0x80.toByte
    parse(negSection).isLeft shouldBe true

    // trailing bytes after the prefix
    parse(good ++ Array[Byte](0)).isLeft shouldBe true

    // TxPrepare whose aux disagrees with the section count
    val prep = prepare(List(ObjectUpdate(ObjectId(uuid(1)), DataBuffer(bytes(4)))))
    val enc = QuicMessageCodec.encode(prep, alloc)
    val p = QuicMessageCodec.parsePrefix(enc.prefix).toOption.get
    p.sectionSizes.length shouldBe 1
    enc.release()
    QuicMessageCodec.assemble(p, Array.empty[DataBuffer]).isLeft shouldBe true
    QuicMessageCodec.assemble(p, Array(DataBuffer(bytes(4)), DataBuffer(bytes(4)))).isLeft shouldBe true
    val badSections = p.copy(sectionSizes = Array(4, 4))
    QuicMessageCodec.assemble(badSections, Array(DataBuffer(bytes(4)), DataBuffer(bytes(4)))).isLeft shouldBe true

  test("nothing leaks"):
    val enc = QuicMessageCodec.encode(readResponse(Some(DataBuffer(bytes(10)))), alloc)
    val prefix = enc.prefix
    enc.release()
    prefix.refCnt() shouldBe 0
    enc.release() // idempotent

    val enc3 = QuicMessageCodec.encode(readResponse(Some(DataBuffer(bytes(10)))), alloc)
    val prefix3 = enc3.prefix
    val frame = enc3.toStreamFrame(alloc)
    enc3.release() // must not double release
    frame.refCnt() shouldBe 1
    frame.release()
    prefix3.refCnt() shouldBe 0
    System.gc()

  private val toHostId = HostId(uuid(77))

  private def frameOf(m: Message, toHost: Option[HostId]) =
    val frame = QuicMessageCodec.encode(m, alloc, toHost = toHost).toStreamFrame(alloc)
    try decodeFrame(frame)
    finally frame.release()

  test("toHost round-trips in stream frames"):
    val msgs = List[Message](
      prepare(List(ObjectUpdate(ObjectId(uuid(7)), DataBuffer(bytes(30))))),
      Read(storeId(10), ClientId(uuid(20)), uuid(30), dataPtr(1), FullObject()))
    msgs.foreach: m =>
      val f = frameOf(m, Some(toHostId)).toOption.get
      f.toHost shouldBe Some(toHostId)
      f.msg shouldBe m

  test("absent toHost decodes as None"):
    val m = HostHeartbeat(HostId(uuid(1)))
    frameOf(m, None).toOption.get.toHost shouldBe None

  test("peer-query and wrong-host messages are small"):
    val ep = HostEndpointChanged(HostId(uuid(2)), "a" * 255, 4000, 4001, 4002, HLCTimestamp(5L))
    List[Message](
      HostEndpointQuery(HostId(uuid(2))),
      HostEndpointAnswer(HostId(uuid(2)), Some(ep)),
      HostEndpointAnswer(HostId(uuid(2)), None),
      WrongHost(HostId(uuid(2)), HostId(uuid(3)))
    ).foreach: m =>
      val enc = QuicMessageCodec.encode(m, alloc, toHost = Some(toHostId))
      enc.isSmall shouldBe true
      val r = streamRoundTrip(enc)
      r.toOption.get.msg shouldBe m

package io.github.aspen_ddp.aspen.common.network

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, HostId, IDAPolicy, HostState, StorageDeviceId, StorageDeviceSetId, StorageDeviceState, StoragePoolGroupId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.paxos.{PersistentState, ProposalId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.*
import io.github.aspen_ddp.aspen.server.crl.TransactionRecoveryState
import io.github.aspen_ddp.aspen.server.store.backend.{FsifConfig, RocksDBConfig}

import java.util.UUID

class CodecRoundTripSuite extends AnyFunSuite with Matchers:

  private def uuid(n: Int): UUID = new UUID(n.toLong << 32 | n.toLong, n.toLong)
  private def storeId(n: Int): StoreId = StoreId(PoolId(uuid(n)), n.toByte)
  private def dataPtr(n: Int): DataObjectPointer = DataObjectPointer(ObjectId(uuid(n)), PoolId(uuid(n + 100)), Array[Byte](n.toByte))
  private def kvPtr(n: Int): KeyValueObjectPointer = KeyValueObjectPointer(ObjectId(uuid(n)), PoolId(uuid(n + 100)), Array[Byte](n.toByte))
  private def rev(n: Int): ObjectRevision = ObjectRevision(TransactionId(uuid(n)))

  test("UUID round-trip"):
    val original = uuid(42)
    val decoded = Codec.decodeUUID(Codec.encodeUUID(original))
    decoded shouldBe original

    val zero = new UUID(0, 0)
    Codec.decodeUUID(Codec.encodeUUID(zero)) shouldBe zero

    val max = new UUID(Long.MaxValue, Long.MinValue)
    Codec.decodeUUID(Codec.encodeUUID(max)) shouldBe max

  test("Replication round-trip"):
    val original = Replication(3, 2)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("ReedSolomon round-trip"):
    val original = ReedSolomon(5, 3, 4)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("RandomAccessReedSolomon round-trip"):
    val original = RandomAccessReedSolomon(5, 3, 4)
    Codec.decode(Codec.encode(original)) shouldBe original
    val big: IDA = RandomAccessReedSolomon(5, 3, 4, cellSize = 4096)
    Codec.decode(Codec.encode(big)) shouldBe big

  test("IDA round-trip"):
    val rep: IDA = Replication(3, 2)
    Codec.decode(Codec.encode(rep)) shouldBe rep

    val rs: IDA = ReedSolomon(5, 3, 4)
    Codec.decode(Codec.encode(rs)) shouldBe rs

  test("ObjectRevision round-trip"):
    val original = rev(42)
    val decoded = Codec.decode(Codec.encode(original))
    decoded.lastUpdateTxUUID shouldBe original.lastUpdateTxUUID

  test("ObjectRefcount round-trip"):
    val original = ObjectRefcount(5, 10)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("ObjectPointer round-trip"):
    val dp = dataPtr(1)
    val decodedDp = Codec.decode(Codec.encode(dp))
    decodedDp shouldBe a[DataObjectPointer]
    decodedDp.id shouldBe dp.id
    decodedDp.poolId shouldBe dp.poolId
    decodedDp.storePointer shouldBe dp.storePointer

    val kp = kvPtr(2)
    val decodedKp = Codec.decode(Codec.encode(kp))
    decodedKp shouldBe a[KeyValueObjectPointer]
    decodedKp.id shouldBe kp.id
    decodedKp.poolId shouldBe kp.poolId
    decodedKp.storePointer shouldBe kp.storePointer

  test("ProposalId round-trip"):
    val original = ProposalId(42, 5.toByte)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("StoreId round-trip"):
    val original = storeId(10)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("DataUpdate round-trip"):
    val original = DataUpdate(dataPtr(1), rev(2), DataUpdateOperation.Overwrite)
    val decoded = Codec.decode(Codec.encode(original))
    decoded.objectPointer.id shouldBe original.objectPointer.id
    decoded.requiredRevision.lastUpdateTxUUID shouldBe original.requiredRevision.lastUpdateTxUUID
    decoded.operation shouldBe original.operation

    val appendCase = DataUpdate(dataPtr(3), rev(4), DataUpdateOperation.Append)
    val decodedAppend = Codec.decode(Codec.encode(appendCase))
    decodedAppend.operation shouldBe DataUpdateOperation.Append

    val writeRangeCase = DataUpdate(dataPtr(3), rev(4), DataUpdateOperation.WriteRange)
    val decodedWriteRange = Codec.decode(Codec.encode(writeRangeCase))
    decodedWriteRange.operation shouldBe DataUpdateOperation.WriteRange

  test("RefcountUpdate round-trip"):
    val original = RefcountUpdate(dataPtr(1), ObjectRefcount(1, 5), ObjectRefcount(2, 6))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.objectPointer.id shouldBe original.objectPointer.id
    decoded.requiredRefcount shouldBe original.requiredRefcount
    decoded.newRefcount shouldBe original.newRefcount

  test("VersionBump round-trip"):
    val original = VersionBump(dataPtr(1), rev(2))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.objectPointer.id shouldBe original.objectPointer.id
    decoded.requiredRevision.lastUpdateTxUUID shouldBe original.requiredRevision.lastUpdateTxUUID

  test("ExclusiveRevisionLock round-trip"):
    val original = ExclusiveRevisionLock(dataPtr(1), rev(2))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.objectPointer.id shouldBe original.objectPointer.id
    decoded.requiredRevision.lastUpdateTxUUID shouldBe original.requiredRevision.lastUpdateTxUUID

  test("SharedRevisionLock round-trip"):
    val original: TransactionRequirement = SharedRevisionLock(dataPtr(1), rev(2))
    Codec.decode(Codec.encode(original)) match
      case d: SharedRevisionLock =>
        d.objectPointer.id shouldBe dataPtr(1).id
        d.requiredRevision shouldBe rev(2)
      case other => fail(s"decoded as $other")

  test("SharedKeyGuard round-trips with and without within"):
    val items = List(SharedKeyGuard.Item.Present(Key(Array[Byte](1)), rev(2)), SharedKeyGuard.Item.Absent(Key(Array[Byte](3))))
    for within <- List(Some(ByteArrayKeyOrdering), None) do
      val original: TransactionRequirement = SharedKeyGuard(kvPtr(1), within, items)
      Codec.decode(Codec.encode(original)) shouldBe original

  test("SharedKeyRevision and SharedDoesNotExist round-trip in a KeyValueUpdate"):
    val original: TransactionRequirement = KeyValueUpdate(kvPtr(1), None, None,
      List(KeyValueUpdate.SharedKeyRevision(Key(Array[Byte](1)), rev(2)),
           KeyValueUpdate.SharedDoesNotExist(Key(Array[Byte](3)))))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("KeyRequirement round-trip"):
    val key = Key(Array[Byte](1, 2, 3))
    val ts = HLCTimestamp(1000L)

    val exists = KeyValueUpdate.Exists(key)
    Codec.decode(Codec.encode(exists)).asInstanceOf[KeyValueUpdate.Exists].key.bytes shouldBe key.bytes

    val mayExist = KeyValueUpdate.MayExist(key)
    Codec.decode(Codec.encode(mayExist)) shouldBe a[KeyValueUpdate.MayExist]

    val doesNotExist = KeyValueUpdate.DoesNotExist(key)
    Codec.decode(Codec.encode(doesNotExist)) shouldBe a[KeyValueUpdate.DoesNotExist]

    val tsEquals = KeyValueUpdate.TimestampEquals(key, ts)
    val decodedTsEq = Codec.decode(Codec.encode(tsEquals)).asInstanceOf[KeyValueUpdate.TimestampEquals]
    decodedTsEq.timestamp shouldBe ts

    val tsLt = KeyValueUpdate.TimestampLessThan(key, ts)
    Codec.decode(Codec.encode(tsLt)) shouldBe a[KeyValueUpdate.TimestampLessThan]

    val tsGt = KeyValueUpdate.TimestampGreaterThan(key, ts)
    Codec.decode(Codec.encode(tsGt)) shouldBe a[KeyValueUpdate.TimestampGreaterThan]

    val keyRev = KeyValueUpdate.KeyRevision(key, rev(5))
    val decodedKeyRev = Codec.decode(Codec.encode(keyRev)).asInstanceOf[KeyValueUpdate.KeyRevision]
    decodedKeyRev.revision.lastUpdateTxUUID shouldBe rev(5).lastUpdateTxUUID

    val keyObjRev = KeyValueUpdate.KeyObjectRevision(key, rev(6))
    Codec.decode(Codec.encode(keyObjRev)) shouldBe a[KeyValueUpdate.KeyObjectRevision]

    val withinRange = KeyValueUpdate.WithinRange(key, LexicalKeyOrdering)
    val decodedRange = Codec.decode(Codec.encode(withinRange)).asInstanceOf[KeyValueUpdate.WithinRange]
    decodedRange.ordering shouldBe LexicalKeyOrdering

  test("KeyRevision round-trip"):
    val original = KeyValueUpdate.KeyRevision(Key(Array[Byte](4, 5, 6)), rev(7))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.key.bytes shouldBe original.key.bytes
    decoded.revision.lastUpdateTxUUID shouldBe original.revision.lastUpdateTxUUID

  test("KeyValueUpdate round-trip"):
    val full = KeyValueUpdate(
      kvPtr(1),
      Some(rev(2)),
      Some(KeyValueUpdate.FullContentLock(List(
        KeyValueUpdate.KeyRevision(Key(Array[Byte](1, 2)), rev(3))
      ))),
      List(KeyValueUpdate.Exists(Key(Array[Byte](4, 5))))
    )
    val decodedFull = Codec.decode(Codec.encode(full))
    decodedFull.requiredRevision.isDefined shouldBe true
    decodedFull.contentLock.isDefined shouldBe true
    decodedFull.requirements.size shouldBe 1

    val minimal = KeyValueUpdate(kvPtr(10), None, None, Nil)
    val decodedMin = Codec.decode(Codec.encode(minimal))
    decodedMin.requiredRevision shouldBe None
    decodedMin.contentLock shouldBe None
    decodedMin.requirements shouldBe empty

  test("KeyValueUpdate round-trips deletesKeys"):
    val r = KeyValueUpdate(kvPtr(11), None, None, Nil, deletesKeys = true)
    Codec.decode(Codec.encode(r)) shouldBe r
    Codec.decode(Codec.encode(r.copy(deletesKeys = false))).deletesKeys shouldBe false

  test("LocalTimeRequirement round-trip"):
    val lt = LocalTimeRequirement(HLCTimestamp(1000L), LocalTimeRequirement.Requirement.LessThan)
    Codec.decode(Codec.encode(lt)).tsRequirement shouldBe LocalTimeRequirement.Requirement.LessThan

    val gt = LocalTimeRequirement(HLCTimestamp(2000L), LocalTimeRequirement.Requirement.GreaterThan)
    Codec.decode(Codec.encode(gt)).tsRequirement shouldBe LocalTimeRequirement.Requirement.GreaterThan

    val eq = LocalTimeRequirement(HLCTimestamp(3000L), LocalTimeRequirement.Requirement.Equals)
    val decodedEq = Codec.decode(Codec.encode(eq))
    decodedEq.timestamp shouldBe HLCTimestamp(3000L)
    decodedEq.tsRequirement shouldBe LocalTimeRequirement.Requirement.Equals

  test("TransactionRequirement round-trip"):
    val du: TransactionRequirement = DataUpdate(dataPtr(1), rev(2), DataUpdateOperation.Append)
    Codec.decode(Codec.encode(du)) shouldBe a[DataUpdate]

    val ru: TransactionRequirement = RefcountUpdate(dataPtr(3), ObjectRefcount(1, 5), ObjectRefcount(2, 6))
    Codec.decode(Codec.encode(ru)) shouldBe a[RefcountUpdate]

    val vb: TransactionRequirement = VersionBump(dataPtr(4), rev(5))
    Codec.decode(Codec.encode(vb)) shouldBe a[VersionBump]

    val rl: TransactionRequirement = ExclusiveRevisionLock(dataPtr(6), rev(7))
    Codec.decode(Codec.encode(rl)) shouldBe a[ExclusiveRevisionLock]

    val kvu: TransactionRequirement = KeyValueUpdate(kvPtr(8), None, None, Nil)
    Codec.decode(Codec.encode(kvu)) shouldBe a[KeyValueUpdate]

    val ltr: TransactionRequirement = LocalTimeRequirement(HLCTimestamp(1000L), LocalTimeRequirement.Requirement.Equals)
    Codec.decode(Codec.encode(ltr)) shouldBe a[LocalTimeRequirement]

  test("SerializedFinalizationAction round-trip"):
    val original = SerializedFinalizationAction(FinalizationActionId(uuid(1)), Array[Byte](10, 20, 30))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.typeId shouldBe original.typeId
    decoded.data shouldBe original.data

  test("TransactionDescription round-trip"):
    val poolId = PoolId(uuid(3))
    val ida: IDA = Replication(3, 2)
    val full = TransactionDescription(
      transactionId = TransactionId(uuid(1)),
      startTimestamp = HLCTimestamp(1000L),
      primaryObject = dataPtr(2),
      designatedLeaderUID = 5.toByte,
      requirements = List(DataUpdate(dataPtr(4), rev(5), DataUpdateOperation.Overwrite)),
      finalizationActions = List(SerializedFinalizationAction(FinalizationActionId(uuid(6)), Array[Byte](1, 2))),
      originatingClient = Some(ClientId(uuid(7))),
      notifyOnResolution = List(storeId(8)),
      notes = List("test note"),
      primaryObjectIDA = ida,
      poolIDAMap = Map(dataPtr(2).poolId -> ida),
      allocatingObjects = Set(ObjectId(uuid(9)))
    )
    val decoded = Codec.decode(Codec.encode(full))
    decoded.transactionId shouldBe full.transactionId
    decoded.startTimestamp shouldBe full.startTimestamp
    decoded.designatedLeaderUID shouldBe full.designatedLeaderUID
    decoded.requirements.size shouldBe 1
    decoded.finalizationActions.size shouldBe 1
    decoded.originatingClient shouldBe full.originatingClient
    decoded.notifyOnResolution.size shouldBe 1
    decoded.notes shouldBe List("test note")
    decoded.allocatingObjects.size shouldBe 1

    val minimal = TransactionDescription(
      TransactionId(uuid(20)), HLCTimestamp(2000L), dataPtr(21), 1.toByte,
      Nil, Nil, None, Nil, Nil, ida, Map(dataPtr(21).poolId -> ida), Set.empty
    )
    val decodedMin = Codec.decode(Codec.encode(minimal))
    decodedMin.originatingClient shouldBe None
    decodedMin.requirements shouldBe empty
    decodedMin.allocatingObjects shouldBe empty

  test("TxPrepare round-trip"):
    val ida: IDA = Replication(3, 2)
    val txd = TransactionDescription(
      TransactionId(uuid(1)), HLCTimestamp(1000L), dataPtr(2), 1.toByte,
      Nil, Nil, None, Nil, Nil, ida, Map(dataPtr(2).poolId -> ida)
    )
    val original = TxPrepare(storeId(10), storeId(11), txd, ProposalId(1, 1.toByte), Nil, fromClient = true)
    val decoded = Codec.decode(Codec.encode(original), Nil)
    decoded.to shouldBe original.to
    decoded.from shouldBe original.from
    decoded.proposalId shouldBe original.proposalId
    decoded.fromClient shouldBe true

  test("TxPrepareResponse round-trip"):
    val nack = TxPrepareResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      Left(TxPrepareResponse.Nack(ProposalId(5, 2.toByte))),
      ProposalId(3, 1.toByte), TransactionDisposition.VoteAbort,
      List(TransactionId(uuid(10)), TransactionId(uuid(11)))
    )
    val decodedNack = Codec.decode(Codec.encode(nack))
    decodedNack.response.isLeft shouldBe true
    decodedNack.response.left.toOption.get.promisedId shouldBe ProposalId(5, 2.toByte)
    decodedNack.collisions.size shouldBe 2
    decodedNack.disposition shouldBe TransactionDisposition.VoteAbort

    val promise = TxPrepareResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      Right(TxPrepareResponse.Promise(Some(ProposalId(4, 1.toByte)))),
      ProposalId(3, 1.toByte), TransactionDisposition.VoteCommit, Nil
    )
    val decodedPromise = Codec.decode(Codec.encode(promise))
    decodedPromise.response.isRight shouldBe true
    val promiseValue = decodedPromise.response.toOption.get
    promiseValue.lastAccepted shouldBe Some(ProposalId(4, 1.toByte))

    val promiseNoLast = TxPrepareResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      Right(TxPrepareResponse.Promise(None)),
      ProposalId(3, 1.toByte), TransactionDisposition.Undetermined, Nil
    )
    val decodedNoLast = Codec.decode(Codec.encode(promiseNoLast))
    decodedNoLast.response.toOption.get.lastAccepted shouldBe None

  test("TxPrepareResponse round-trips its incarnation, and none decodes as none"):
    val base = TxPrepareResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      Right(TxPrepareResponse.Promise(None)),
      ProposalId(3, 1.toByte), TransactionDisposition.VoteCommit, Nil
    )
    val inc = StoreIncarnation(uuid(42))
    Codec.decode(Codec.encode(base.copy(incarnation = Some(inc)))).incarnation shouldBe Some(inc)
    Codec.decode(Codec.encode(base)).incarnation shouldBe None
    Codec.decode(Codec.encode(base.copy(incarnation = Some(StoreIncarnation(new UUID(0, 0)))))).incarnation shouldBe None

  test("TxAccept round-trip"):
    val original = TxAccept(storeId(1), storeId(2), TransactionId(uuid(3)), ProposalId(4, 1.toByte))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("TxAcceptResponse round-trip"):
    val nack = TxAcceptResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      ProposalId(4, 1.toByte), Left(TxAcceptResponse.Nack(ProposalId(5, 2.toByte)))
    )
    val decodedNack = Codec.decode(Codec.encode(nack))
    decodedNack.response.isLeft shouldBe true

    val accepted = TxAcceptResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)),
      ProposalId(4, 1.toByte), Right(TxAcceptResponse.Accepted)
    )
    Codec.decode(Codec.encode(accepted)) shouldBe accepted

  test("TxResolved round-trip"):
    for
      late <- List(true, false)
      proof <- List(true, false)
    do
      val original = TxResolved(storeId(1), storeId(2), TransactionId(uuid(3)), committed = true, late = late, proof = proof)
      Codec.decode(Codec.encode(original)) shouldBe original

  test("TxCommitted round-trip"):
    val original = TxCommitted(storeId(1), storeId(2), TransactionId(uuid(3)),
      List(ObjectId(uuid(4)), ObjectId(uuid(5))), keptForReplay = true)
    val decoded = Codec.decode(Codec.encode(original))
    decoded.to shouldBe original.to
    decoded.keptForReplay shouldBe true
    decoded.objectCommitErrors.size shouldBe 2
    decoded.objectCommitErrors.map(_.uuid).toSet shouldBe original.objectCommitErrors.map(_.uuid).toSet

    val noErrors = TxCommitted(storeId(1), storeId(2), TransactionId(uuid(3)), Nil, keptForReplay = false)
    Codec.decode(Codec.encode(noErrors)).objectCommitErrors shouldBe empty
    Codec.decode(Codec.encode(noErrors)).keptForReplay shouldBe false

  test("TxFinalized round-trip"):
    for late <- List(true, false) do
      val original = TxFinalized(storeId(1), storeId(2), TransactionId(uuid(3)), committed = true, late = late,
        owed = Set(), startTimestamp = HLCTimestamp(0x123456789abcL))
      Codec.decode(Codec.encode(original)) shouldBe original

  test("TxFinalized owed round-trips through the codec"):
    val original = TxFinalized(storeId(1), storeId(2), TransactionId(uuid(3)), committed = true, late = false,
      owed = Set(storeId(2), storeId(3)), startTimestamp = HLCTimestamp(0x123456789abcL))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("TxHeartbeat round-trip"):
    for finalizing <- List(true, false) do
      val original = TxHeartbeat(storeId(1), storeId(2), TransactionId(uuid(3)), finalizing)
      Codec.decode(Codec.encode(original)) shouldBe original

  test("TxStatusRequest round-trip"):
    val original = TxStatusRequest(storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4),
      HLCTimestamp(123456789L))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("TxStatusResponse round-trip"):
    val withStatus = TxStatusResponse(
      storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4),
      Some(TxStatusResponse.TxStatus(TransactionStatus.Committed, finalized = true, late = false, holdsAcceptorState = true))
    )
    val decoded = Codec.decode(Codec.encode(withStatus))
    decoded.status.isDefined shouldBe true
    decoded.status.get.status shouldBe TransactionStatus.Committed
    decoded.status.get.finalized shouldBe true
    decoded.status.get.late shouldBe false
    decoded.status.get.holdsAcceptorState shouldBe true
    Codec.decode(Codec.encode(withStatus.copy(status = Some(withStatus.status.get.copy(holdsAcceptorState = false))))).status.get.holdsAcceptorState shouldBe false

    val lateStatus = withStatus.copy(status = Some(TxStatusResponse.TxStatus(TransactionStatus.Committed, finalized = true, late = true, holdsAcceptorState = false)))
    Codec.decode(Codec.encode(lateStatus)) shouldBe lateStatus

    // The expiry tally's fields: an accepted abort, the vote, and amnesia
    for acceptedAbort <- List(false, true); voted <- List(false, true); amnesiac <- List(false, true) do
      val expiry = withStatus.copy(status = Some(TxStatusResponse.TxStatus(TransactionStatus.Unresolved,
        finalized = false, late = false, holdsAcceptorState = true, acceptedAbort = acceptedAbort, votedCommit = voted,
        amnesiac = amnesiac)))
      Codec.decode(Codec.encode(expiry)) shouldBe expiry

    val noStatus = TxStatusResponse(storeId(1), storeId(2), TransactionId(uuid(3)), uuid(4), None)
    Codec.decode(Codec.encode(noStatus)).status shouldBe None

  test("TxUnknownStore round-trip"):
    val original = TxUnknownStore(storeId(1), storeId(2), TransactionId(uuid(3)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("Read with awaitCommit round-trip"):
    val ptr = dataPtr(1)
    val none = Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, FullObject())
    Codec.decode(Codec.encode(none)).awaitCommit shouldBe Set()

    val two = Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, FullObject(),
      awaitCommit = Set(TransactionId(uuid(41)), TransactionId(uuid(42))))
    Codec.decode(Codec.encode(two)).awaitCommit shouldBe Set(TransactionId(uuid(41)), TransactionId(uuid(42)))

  test("Read round-trip"):
    val ptr = dataPtr(1)

    val metaOnly = Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, MetadataOnly())
    val decodedMeta = Codec.decode(Codec.encode(metaOnly))
    decodedMeta.readType shouldBe a[MetadataOnly]
    decodedMeta.toStore shouldBe storeId(10)

    val fullObj = Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, FullObject())
    Codec.decode(Codec.encode(fullObj)).readType shouldBe a[FullObject]

    for br <- List(ByteRanges(List((0, 8), (40, 16)), 8), ByteRanges(Nil, 0), ByteRanges(Nil, 64),
        ByteRanges(List((100, 200)), 0), ByteRanges(List((64, Int.MaxValue)), 0)) do
      val r = Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, br)
      Codec.decode(Codec.encode(r)).readType shouldBe br

    val mismatched = Codec.encode(Read(storeId(10), ClientId(uuid(20)), uuid(30), ptr, ByteRanges(List((1, 2), (3, 4)), 0)))
      .copy(rangeLengths = Seq(2))
    an [EncodingError] should be thrownBy Codec.decode(mismatched)

    val singleKey = Read(storeId(10), ClientId(uuid(20)), uuid(30), kvPtr(1), SingleKey(Key(Array[Byte](1, 2)), LexicalKeyOrdering))
    val decodedSK = Codec.decode(Codec.encode(singleKey)).readType.asInstanceOf[SingleKey]
    decodedSK.key.bytes shouldBe Array[Byte](1, 2)
    decodedSK.ordering shouldBe LexicalKeyOrdering

    val keyRange = Read(storeId(10), ClientId(uuid(20)), uuid(30), kvPtr(1),
      KeyRange(Key(Array[Byte](1)), Key(Array[Byte](9)), IntegerKeyOrdering))
    val decodedKR = Codec.decode(Codec.encode(keyRange)).readType.asInstanceOf[KeyRange]
    decodedKR.minimum.bytes shouldBe Array[Byte](1)
    decodedKR.maximum.bytes shouldBe Array[Byte](9)
    decodedKR.ordering shouldBe IntegerKeyOrdering

    val keySet = Read(storeId(10), ClientId(uuid(20)), uuid(30), kvPtr(1),
      KeySet(List(Key(Array[Byte](1)), Key(Array[Byte](2, 3)))))
    val decodedKS = Codec.decode(Codec.encode(keySet)).readType.asInstanceOf[KeySet]
    decodedKS.keys.map(_.bytes.toList) shouldBe List(List[Byte](1), List[Byte](2, 3))

    val emptyKeySet = Read(storeId(10), ClientId(uuid(20)), uuid(30), kvPtr(1), KeySet(Nil))
    Codec.decode(Codec.encode(emptyKeySet)).readType.asInstanceOf[KeySet].keys shouldBe Nil

  test("ReadResponse round-trip"):
    val errorResp = ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
      Left(ReadError.ObjectNotFound))
    val decodedErr = Codec.decode(Codec.encode(errorResp))
    decodedErr.result.isLeft shouldBe true
    decodedErr.result.left.toOption.get shouldBe ReadError.ObjectNotFound

    ReadError.values.foreach: err =>
      val resp = ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L), Left(err))
      Codec.decode(Codec.encode(resp)).result shouldBe Left(err)

    val successResp = ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
      Right(ReadResponse.CurrentState(
        rev(4), ObjectRefcount(1, 5), HLCTimestamp(2000L), 1024,
        Some(DataBuffer(Array[Byte](10, 20, 30))),
        Set(TransactionId(uuid(5)), TransactionId(uuid(6)))
      )))
    val decodedSuccess = Codec.decode(Codec.encode(successResp))
    decodedSuccess.result.isRight shouldBe true
    val state = decodedSuccess.result.toOption.get
    state.sizeOnStore shouldBe 1024
    state.objectData.isDefined shouldBe true
    state.lockedWriteTransactions.size shouldBe 2

    val noDataResp = ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
      Right(ReadResponse.CurrentState(rev(4), ObjectRefcount(1, 5), HLCTimestamp(2000L), 0, None, Set.empty)))
    val decodedNoData = Codec.decode(Codec.encode(noDataResp))
    decodedNoData.result.toOption.get.objectData shouldBe None
    decodedNoData.result.toOption.get.lockedWriteTransactions shouldBe empty

    val emptyDataResp = ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
      Right(ReadResponse.CurrentState(rev(4), ObjectRefcount(1, 5), HLCTimestamp(2000L), 0, Some(DataBuffer()), Set.empty)))
    Codec.decode(Codec.encode(emptyDataResp)).result.toOption.get.objectData.map(_.size) shouldBe Some(0)

  test("ReadResponse round-trips lockedKeys and objectLocked"):
    def rr(lockedKeys: Set[Key], objectLocked: Boolean) =
      ReadResponse(ClientId(uuid(1)), storeId(2), uuid(3), HLCTimestamp(1000L),
        Right(ReadResponse.CurrentState(rev(4), ObjectRefcount(1, 5), HLCTimestamp(2000L), 0, None, Set.empty,
          lockedKeys, objectLocked)))
    val k1 = Key(Array[Byte](1))
    val k2 = Key(Array[Byte](2, 3))
    val sent = rr(Set(k1, k2), true)
    Codec.decode(Codec.encode(sent)) shouldBe sent
    val back = Codec.decode(Codec.encode(sent)).result.toOption.get
    back.lockedKeys shouldBe Set(k1, k2)
    back.objectLocked shouldBe true

  test("TransactionCompletionQuery round-trip"):
    val original = TransactionCompletionQuery(storeId(1), ClientId(uuid(2)), uuid(3), TransactionId(uuid(4)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("TransactionCompletionResponse round-trip"):
    val original = TransactionCompletionResponse(ClientId(uuid(1)), storeId(2), uuid(3), isComplete = true)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("CurrentAllocationsRequest round-trip"):
    val original = CurrentAllocationsRequest(storeId(1), ClientId(uuid(2)), uuid(3))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("CurrentAllocationsReply round-trip"):
    val original = CurrentAllocationsReply(ClientId(uuid(1)), storeId(2), uuid(3), List(
      PendingAllocation(TransactionId(uuid(4)), committed = true, List(dataPtr(5), kvPtr(6))),
      PendingAllocation(TransactionId(uuid(7)), committed = false, Nil)),
      List(HeldVote(TransactionId(uuid(8)), HLCTimestamp(123456789L), Set(ObjectId(uuid(9)), ObjectId(uuid(10)))),
        HeldVote(TransactionId(uuid(11)), HLCTimestamp(1L), Set())))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("OpenWriteHold round-trip"):
    val original = OpenWriteHold(storeId(1), ClientId(uuid(2)), uuid(3), ObjectId(uuid(4)),
      Set(TransactionId(uuid(5)), TransactionId(uuid(6))), 1500L)
    Codec.decode(Codec.encode(original)) shouldBe original

  test("WriteHoldOpened round-trip"):
    val original = WriteHoldOpened(ClientId(uuid(1)), storeId(2), uuid(3),
      Set(TransactionId(uuid(4)), TransactionId(uuid(5))))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("AdmitWrites round-trip"):
    val original = AdmitWrites(storeId(1), ClientId(uuid(2)), uuid(3),
      Set(TransactionId(uuid(4)), TransactionId(uuid(5))))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("WritesDrained round-trip"):
    val original = WritesDrained(ClientId(uuid(1)), storeId(2), uuid(3))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("ReleaseWriteHold round-trip"):
    val original = ReleaseWriteHold(storeId(1), ClientId(uuid(2)), uuid(3))
    Codec.decode(Codec.encode(original)) shouldBe original

  test("TransactionResolved round-trip"):
    val original = TransactionResolved(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), committed = true)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("TransactionFinalized round-trip"):
    val original = TransactionFinalized(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), committed = false)
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("TransactionVote round-trip"):
    for d <- List(TransactionDisposition.VoteCommit, TransactionDisposition.VoteAbort, TransactionDisposition.Undetermined) do
      val original = TransactionVote(ClientId(uuid(1)), storeId(2), TransactionId(uuid(3)), d)
      Codec.decode(Codec.encode(original)) shouldBe original

  test("HostHeartbeat round-trip"):
    val original = HostHeartbeat(HostId(uuid(1)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("StartStoreTransfer round-trip"):
    val original = StartStoreTransfer(
      HostId(uuid(1)), ClientId(uuid(2)), StorageDeviceId(uuid(3)),
      storeId(4), HLCTimestamp(1000L), uuid(5)
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.toHost shouldBe original.toHost
    decoded.fromClient shouldBe original.fromClient
    decoded.fromDevice shouldBe original.fromDevice
    decoded.storeId shouldBe original.storeId
    decoded.timestamp shouldBe original.timestamp
    decoded.transferUUID shouldBe original.transferUUID

  test("CheckStorageDevice round-trip"):
    val original = CheckStorageDevice(HostId(uuid(1)), ClientId(uuid(2)), StorageDeviceId(uuid(3)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("ObjectUpdate round-trip"):
    val original = ObjectUpdate(ObjectId(uuid(1)), DataBuffer(Array[Byte](10, 20, 30)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.objectId shouldBe original.objectId

  test("PersistentState round-trip"):
    val full = PersistentState(Some(ProposalId(1, 2.toByte)), Some(ProposalId(3, 4.toByte)))
    val decodedFull = Codec.decode(Codec.encode(full))
    decodedFull.promised.get shouldBe ProposalId(1, 2.toByte)
    decodedFull.accepted shouldBe Some(ProposalId(3, 4.toByte))

    val empty = PersistentState(None, None)
    val decodedEmpty = Codec.decode(Codec.encode(empty))
    decodedEmpty.promised shouldBe None
    decodedEmpty.accepted shouldBe None

  test("TransactionRecoveryState round-trip"):
    val ida: IDA = Replication(3, 2)
    val txd = TransactionDescription(
      TransactionId(uuid(1)), HLCTimestamp(1000L), dataPtr(2), 1.toByte,
      Nil, Nil, None, Nil, Nil, ida, Map(dataPtr(2).poolId -> ida)
    )
    val serializedTxd = DataBuffer(Codec.encode(txd).toByteArray)
    val ou = ObjectUpdate(ObjectId(uuid(3)), DataBuffer(Array[Byte](1, 2, 3)))
    val pax = PersistentState(Some(ProposalId(1, 1.toByte)), None)
    val original = TransactionRecoveryState(
      storeId(10), serializedTxd, List(ou),
      TransactionDisposition.VoteCommit, TransactionStatus.Committed, pax
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.storeId shouldBe original.storeId
    decoded.objectUpdates.size shouldBe 1
    decoded.disposition shouldBe TransactionDisposition.VoteCommit
    decoded.status shouldBe TransactionStatus.Committed
    decoded.paxosAcceptorState.promised.get shouldBe ProposalId(1, 1.toByte)

  test("StoragePoolState.StoreEntry round-trip"):
    val original = StoragePoolState.StoreEntry(HostId(uuid(1)), StorageDeviceId(uuid(2)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("StoragePoolState round-trip keeps the backend max slice size"):
    def pool(limit: Option[Int]) = StoragePoolState(
      PoolId(uuid(1)), "p", Replication(3, 2), Some(4096), Array.empty, RocksDBConfig(limit),
      storageDeviceSet = StorageDeviceSetId(uuid(8)), poolGroup = StoragePoolGroupId(uuid(9)))
    Codec.decode(Codec.encode(pool(Some(2048)))).backendConfig shouldBe RocksDBConfig(Some(2048))
    Codec.decode(Codec.encode(pool(None))).backendConfig shouldBe RocksDBConfig(None)

  test("StoragePoolState round-trip keeps an FSIF backend config"):
    val original = StoragePoolState(
      PoolId(uuid(1)), "p", Replication(3, 2), Some(8192), Array.empty, FsifConfig(4097, 1000),
      storageDeviceSet = StorageDeviceSetId(uuid(8)), poolGroup = StoragePoolGroupId(uuid(9)))
    val decoded = Codec.decode(Codec.encode(original))
    decoded.backendConfig shouldBe FsifConfig(4097, 1000)
    decoded shouldBe original
    decoded.effectiveMaxSliceSize shouldBe Some(4097)

  test("an FSIF backend config without a segment payload size or count does not decode"):
    val encoded = Codec.encode(StoragePoolState(
      PoolId(uuid(1)), "p", Replication(3, 2), None, Array.empty, FsifConfig(4097, 1000),
      storageDeviceSet = StorageDeviceSetId(uuid(8)), poolGroup = StoragePoolGroupId(uuid(9))))
    an[EncodingError] should be thrownBy Codec.decode(encoded.withBackendMaxSliceSize(0))
    an[EncodingError] should be thrownBy Codec.decode(encoded.withFsifSegmentCount(0))

  test("StoragePoolState round-trip"):
    val original = StoragePoolState(
      PoolId(uuid(1)), "test-pool", Replication(3, 2), Some(1024 * 1024),
      Array(
        StoragePoolState.StoreEntry(HostId(uuid(2)), StorageDeviceId(uuid(3))),
        StoragePoolState.StoreEntry(HostId(uuid(4)), StorageDeviceId(uuid(5)))
      ),
      RocksDBConfig(),
      storageDeviceSet = StorageDeviceSetId(uuid(8)), poolGroup = StoragePoolGroupId(uuid(9)),
      currentUsage = 500L,
      maximumStoreSize = 10000L,
      allocationGroups = List(uuid(6), uuid(7))
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.poolId shouldBe original.poolId
    decoded.name shouldBe "test-pool"
    decoded.ida shouldBe Replication(3, 2)
    decoded.maxSliceSize shouldBe Some(1024 * 1024)
    decoded.stores.length shouldBe 2
    decoded.currentUsage shouldBe 500L
    decoded.maximumStoreSize shouldBe 10000L
    decoded.allocationGroups.size shouldBe 2
    decoded.storageDeviceSet shouldBe original.storageDeviceSet
    decoded.poolGroup shouldBe StoragePoolGroupId(uuid(9))

    val noMaxSize = StoragePoolState(
      PoolId(uuid(10)), "pool2", ReedSolomon(5, 3, 4), None,
      Array.empty, RocksDBConfig(), StorageDeviceSetId(uuid(11)), StoragePoolGroupId(uuid(9))
    )
    val decodedNoMax = Codec.decode(Codec.encode(noMaxSize))
    decodedNoMax.maxSliceSize shouldBe None

  test("StoragePoolState round-trips isMetadataPool"):
    val s = StoragePoolState(
      PoolId(uuid(30)), "meta", Replication(3, 2), None,
      Array.empty, RocksDBConfig(), StorageDeviceSetId(uuid(31)), StoragePoolGroupId(uuid(9)), isMetadataPool = true)
    StoragePoolState(s.encode()).isMetadataPool shouldBe true
    val d = StoragePoolState(
      PoolId(uuid(32)), "plain", Replication(3, 2), None,
      Array.empty, RocksDBConfig(), StorageDeviceSetId(uuid(31)), StoragePoolGroupId(uuid(9)))
    StoragePoolState(d.encode()).isMetadataPool shouldBe false

  test("AllocationGroupState round-trips isMetadataGroup"):
    val g = AllocationGroupState(AllocationGroupId(uuid(40)), level = 0, name = "meta", members = Nil,
      parentGroups = Nil, isMetadataGroup = true)
    AllocationGroupState(g.toBytes).isMetadataGroup shouldBe true
    val d = AllocationGroupState(AllocationGroupId(uuid(41)), level = 0, name = "plain", members = Nil,
      parentGroups = Nil)
    AllocationGroupState(d.toBytes).isMetadataGroup shouldBe false

  test("StoragePoolState migration field round-trip"):
    val withMigration = StoragePoolState(
      PoolId(uuid(20)), "migrating-pool", Replication(3, 2), None,
      Array.empty, RocksDBConfig(), StorageDeviceSetId(uuid(21)), StoragePoolGroupId(uuid(9)),
      migration = Some(StoragePoolState.Migration(
        StorageDeviceSetId(uuid(22)), StoragePoolState.MigrationStatus.InProgress, uuid(23)))
    )
    val decoded = Codec.decode(Codec.encode(withMigration))
    decoded.migration shouldBe Some(StoragePoolState.Migration(
      StorageDeviceSetId(uuid(22)), StoragePoolState.MigrationStatus.InProgress, uuid(23)))

    val completed = withMigration.copy(migration = Some(StoragePoolState.Migration(
      StorageDeviceSetId(uuid(22)), StoragePoolState.MigrationStatus.Complete, uuid(23))))
    Codec.decode(Codec.encode(completed)).migration.get.status shouldBe
      StoragePoolState.MigrationStatus.Complete

    // Absent is the common case: every pool that has never been migrated.
    val noMigration = StoragePoolState(
      PoolId(uuid(23)), "plain-pool", Replication(3, 2), None,
      Array.empty, RocksDBConfig(), StorageDeviceSetId(uuid(24)), StoragePoolGroupId(uuid(9))
    )
    Codec.decode(Codec.encode(noMigration)).migration shouldBe None

  test("AllocationGroupState round-trip"):
    val original = AllocationGroupState(
      AllocationGroupId(uuid(1)),
      level = 2,
      name = "test-group",
      members = List(
        AllocationGroupState.Member(AllocationGroupState.MemberType.Pool, uuid(2), 500L, 10000L),
        AllocationGroupState.Member(AllocationGroupState.MemberType.Group, uuid(3), 200L, 5000L)
      ),
      parentGroups = List(AllocationGroupId(uuid(4)), AllocationGroupId(uuid(5))),
      maxSliceSize = Some(4096),
      idaPolicy = IDAPolicy.ExactMatch,
      ida = Some(Replication(3, 2))
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.maxSliceSize shouldBe Some(4096)
    decoded.groupId shouldBe original.groupId
    decoded.level shouldBe 2
    decoded.name shouldBe "test-group"
    decoded.members.size shouldBe 2
    decoded.members.head.memberType shouldBe AllocationGroupState.MemberType.Pool
    decoded.members.head.uuid shouldBe uuid(2)
    decoded.members.head.currentUsage shouldBe 500L
    decoded.members.head.maximumSize shouldBe 10000L
    decoded.members(1).memberType shouldBe AllocationGroupState.MemberType.Group
    decoded.members(1).currentUsage shouldBe 200L
    decoded.members(1).maximumSize shouldBe 5000L
    decoded.parentGroups shouldBe List(AllocationGroupId(uuid(4)), AllocationGroupId(uuid(5)))

    val bytes = original.toBytes
    val fromBytes = AllocationGroupState(bytes)
    fromBytes.groupId shouldBe original.groupId
    fromBytes.level shouldBe original.level
    fromBytes.name shouldBe original.name
    fromBytes.members.size shouldBe original.members.size

    val empty = AllocationGroupState(AllocationGroupId(uuid(10)), level = 0, name = "empty", members = Nil, parentGroups = Nil)
    val decodedEmpty = Codec.decode(Codec.encode(empty))
    decodedEmpty.members shouldBe Nil
    decodedEmpty.parentGroups shouldBe Nil
    decodedEmpty.maxSliceSize shouldBe None
    decodedEmpty.idaPolicy shouldBe IDAPolicy.AllowAll
    decodedEmpty.ida shouldBe None

    val ida = RandomAccessReedSolomon(5, 3, 4, 4096)
    val exact = AllocationGroupState(AllocationGroupId(uuid(11)), level = 0, name = "exact", members = Nil,
      parentGroups = Nil, idaPolicy = IDAPolicy.ExactMatch, ida = Some(ida))
    val decodedExact = Codec.decode(Codec.encode(exact))
    decodedExact.idaPolicy shouldBe IDAPolicy.ExactMatch
    decodedExact.ida shouldBe Some(ida)
    AllocationGroupState(exact.toBytes).ida shouldBe Some(ida)

  test("HostState round-trip"):
    val original = HostState(
      HostId(uuid(1)), "host-1", "192.168.1.1", 5000, 5001, 5002,
      Set(StorageDeviceId(uuid(2)), StorageDeviceId(uuid(3)))
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.hostId shouldBe original.hostId
    decoded.name shouldBe "host-1"
    decoded.address shouldBe "192.168.1.1"
    decoded.dataPort shouldBe 5000
    decoded.httpPort shouldBe 5001
    decoded.storeTransferPort shouldBe 5002
    decoded.storageDevices.size shouldBe 2

  test("StorageDeviceId round-trip"):
    val original = StorageDeviceId(uuid(42))
    val decoded = Codec.decode(Codec.encode(original))
    decoded shouldBe original

  test("StorageDeviceState.StoreEntry round-trip"):
    val withTransfer = StorageDeviceState.StoreEntry(
      StorageDeviceState.StoreStatus.TransferringOut,
      Some(StorageDeviceId(uuid(5)))
    )
    val decodedWithTransfer = Codec.decode(Codec.encode(withTransfer))
    decodedWithTransfer.status shouldBe StorageDeviceState.StoreStatus.TransferringOut
    decodedWithTransfer.transferDevice.get shouldBe StorageDeviceId(uuid(5))

    val noTransfer = StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None)
    val decodedNoTransfer = Codec.decode(Codec.encode(noTransfer))
    decodedNoTransfer.status shouldBe StorageDeviceState.StoreStatus.Active
    decodedNoTransfer.transferDevice shouldBe None

  test("StorageDeviceState round-trip"):
    val original = new StorageDeviceState(
      StorageDeviceId(uuid(1)),
      HostId(uuid(2)),
      1024L * 1024L * 500L,
      1024L * 1024L * 1024L * 10L,
      Map(
        storeId(3) -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None),
        storeId(4) -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Initializing, Some(StorageDeviceId(uuid(5))))
      ),
      StorageDeviceSetId(uuid(6))
    )
    val decoded = Codec.decode(Codec.encode(original))
    decoded.storageDeviceId shouldBe original.storageDeviceId
    decoded.hostId shouldBe original.hostId
    decoded.currentUsage shouldBe original.currentUsage
    decoded.totalSize shouldBe original.totalSize
    decoded.stores.size shouldBe 2
    decoded.storageDeviceSet shouldBe original.storageDeviceSet

  test("StorageDeviceState health round-trip"):
    val plain = StorageDeviceState(StorageDeviceId(uuid(1)), HostId(uuid(2)), 10L, 20L, Map.empty,
      StorageDeviceSetId(uuid(6)))
    val hung = plain.copy(health = StorageDeviceState.HealthStatus.Hung,
      healthSince = HLCTimestamp(123456L << 16),
      healthEvidence = "probe in flight 3m12s")
    Codec.decode(Codec.encode(hung)) shouldBe hung
    val decodedPlain = Codec.decode(Codec.encode(plain))
    decodedPlain.health shouldBe StorageDeviceState.HealthStatus.Healthy
    decodedPlain.healthSince shouldBe HLCTimestamp.Zero
    decodedPlain.healthEvidence shouldBe ""

  test("StorageDeviceState round-trips every DeviceStatus and the Offline store status"):
    StorageDeviceState.DeviceStatus.values.foreach: status =>
      val original = StorageDeviceState(
        StorageDeviceId(uuid(1)),
        HostId(uuid(2)),
        10L,
        20L,
        Map(storeId(3) -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Offline, None)),
        StorageDeviceSetId(uuid(6)),
        status)
      Codec.decode(Codec.encode(original)) shouldBe original

  test("SteppedDurableTaskState round-trip"):
    val step = 3
    val state = Map("key1" -> Array[Byte](1, 2, 3), "key2" -> Array[Byte](4, 5))
    val encoded = Codec.encodeSteppedDurableTaskState(step, state)
    val (decodedStep, decodedState) = Codec.decodeSteppedDurableTaskState(encoded)
    decodedStep shouldBe 3
    decodedState.size shouldBe 2
    decodedState("key1") shouldBe Array[Byte](1, 2, 3)
    decodedState("key2") shouldBe Array[Byte](4, 5)

    val emptyState = Map.empty[String, Array[Byte]]
    val (decodedEmptyStep, decodedEmptyState) = Codec.decodeSteppedDurableTaskState(
      Codec.encodeSteppedDurableTaskState(0, emptyState))
    decodedEmptyStep shouldBe 0
    decodedEmptyState shouldBe empty

  test("StoreArrived gossip round-trip"):
    val m = StoreArrived(storeId(1), HostId(uuid(2)), HLCTimestamp(1234L))
    Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)

  test("StoreMoved round trips"):
    val m = StoreMoved(StoreId(PoolId(UUID.randomUUID()), 3), HostId(UUID.randomUUID()), HLCTimestamp(12345), HLCTimestamp(23456))
    Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)

  test("StoreMoved from before onlineTimestamp existed decodes it as its timestamp"):
    val m = StoreMoved(StoreId(PoolId(UUID.randomUUID()), 3), HostId(UUID.randomUUID()), HLCTimestamp(12345), HLCTimestamp(23456))
    val legacy = io.github.aspen_ddp.aspen.codec.Message(
      msg = io.github.aspen_ddp.aspen.codec.Message.Msg.StoreMoved(Codec.encode(m).withOnlineTimestamp(0))).toByteArray
    Codec.decodeGossip(legacy) shouldBe Right(m.copy(onlineTimestamp = m.timestamp))

  test("StoreOffline round trips"):
    val m = StoreOffline(StoreId(PoolId(UUID.randomUUID()), 2), HLCTimestamp(34567))
    Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)

  test("ClientGossip round trips"):
    for size <- List(0, 1, ClientGossip.MaxDataSize) do
      val m = ClientGossip(UUID.randomUUID(), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))
      Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)

  test("ClientMessage round trips"):
    for size <- List(0, 1, ClientMessage.MaxDataSize) do
      val m = ClientMessage(ClientId(UUID.randomUUID()), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))
      Codec.decode(Codec.encode(m)) shouldBe m

  test("HostEndpointChanged round trips"):
    val m = HostEndpointChanged(HostId(UUID.randomUUID()), "10.1.2.3", 4000, 4001, 4002, HLCTimestamp(12345))
    Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)

  test("HostEndpointQuery, HostEndpointAnswer and WrongHost round trip"):
    val h = HostId(UUID.randomUUID())
    val ep = HostEndpointChanged(h, "10.1.2.3", 4000, 4001, 4002, HLCTimestamp(12345))
    val q = HostEndpointQuery(h)
    Codec.decode(Codec.encode(q)) shouldBe q
    val a = HostEndpointAnswer(h, Some(ep))
    Codec.decode(Codec.encode(a)) shouldBe a
    val none = HostEndpointAnswer(h, None)
    Codec.decode(Codec.encode(none)) shouldBe none
    val w = WrongHost(h, HostId(UUID.randomUUID()))
    Codec.decode(Codec.encode(w)) shouldBe w

  test("decodeGossip rejects garbage"):
    Codec.decodeGossip(Array[Byte](1, 2, 3)).isLeft shouldBe true

  test("the pinned and replaySafe flags round trip (DescriptionValidator)"):
    val ida = Replication(3, 2)
    val pinned = KeyValueUpdate(kvPtr(1), None, None, List(KeyValueUpdate.KeyRevision(Key(Array[Byte](1)), rev(2))),
      pinned = true)
    Codec.decode(Codec.encode(pinned)).asInstanceOf[KeyValueUpdate].pinned shouldBe true
    Codec.decode(Codec.encode(pinned.copy(pinned = false))).asInstanceOf[KeyValueUpdate].pinned shouldBe false
    val txd = TransactionDescription(TransactionId(uuid(3)), HLCTimestamp(1), kvPtr(1), 0, List(pinned), Nil, None,
      Nil, Nil, ida, Map(kvPtr(1).poolId -> ida), replaySafe = true)
    val decoded = Codec.decode(Codec.encode(txd))
    decoded.replaySafe shouldBe true
    decoded.requirements.collectFirst { case u: KeyValueUpdate => u.pinned } shouldBe Some(true)
    Codec.decode(Codec.encode(txd.copy(replaySafe = false))).replaySafe shouldBe false

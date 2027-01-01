package io.github.aspen_ddp.aspen.common.network

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.client.{ClientEndpoint, StoragePool}
import scribe.Logging
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.metadata.{AllocationGroupState, HostId, IDAPolicy, HostState, StorageDeviceId, StorageDeviceSetId, StorageDeviceSetState, StorageDeviceState, StoragePoolGroupId, StoragePoolGroupState, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, ByteRanges, DataObjectPointer, FullObject, IntegerKeyOrdering, Key, KeyOrdering, KeyRange, KeyValueObjectPointer, LargestKeyLessThan, LargestKeyLessThanOrEqualTo, KeySet, LexicalKeyOrdering, MetadataOnly, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, ObjectType, ReadError, SingleKey}
import io.github.aspen_ddp.aspen.common.paxos.{PersistentState, ProposalId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, FinalizationActionId, KeyValueUpdate, LocalTimeRequirement, ObjectUpdate, RefcountUpdate, ExclusiveRevisionLock, SerializedFinalizationAction, SharedKeyGuard, SharedRevisionLock, TransactionDescription, TransactionDisposition, TransactionId, TransactionRequirement, TransactionStatus, VersionBump}
import io.github.aspen_ddp.aspen.server.crl.TransactionRecoveryState
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, FsifConfig, RocksDBConfig}

import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID

object Codec extends Logging:

  def encodeUUID(o: UUID): codec.UUID =
    codec.UUID(
      mostSigBits = o.getMostSignificantBits,
      leastSigBits = o.getLeastSignificantBits
    )

  def decodeUUID(m: codec.UUID): UUID =
    new UUID(m.mostSigBits, m.leastSigBits)


  def encodeKeyComparison(o: KeyOrdering): codec.KeyComparison = o match
    case ByteArrayKeyOrdering => codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY
    case IntegerKeyOrdering => codec.KeyComparison.KEY_COMPARISON_INTEGER
    case LexicalKeyOrdering => codec.KeyComparison.KEY_COMPARISON_LEXICAL

  def decodeKeyComparison(m: codec.KeyComparison): KeyOrdering = m match
    case codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY => ByteArrayKeyOrdering
    case codec.KeyComparison.KEY_COMPARISON_INTEGER => IntegerKeyOrdering
    case codec.KeyComparison.KEY_COMPARISON_LEXICAL => LexicalKeyOrdering
    case codec.KeyComparison.Unrecognized(v) => throw new EncodingError(f"Invalid key comparison: $v")


  def encode(o: Replication): codec.Replication =
    codec.Replication(
      width = o.width,
      writeThreshold = o.writeThreshold
    )

  def decode(m: codec.Replication): Replication =
    Replication(m.width, m.writeThreshold)


  def encode(o: ReedSolomon): codec.ReedSolomon =
    codec.ReedSolomon(
      width = o.width,
      restoreThreshold = o.restoreThreshold,
      writeThreshold = o.writeThreshold
    )

  def decode(m: codec.ReedSolomon): ReedSolomon =
    ReedSolomon(m.width, m.restoreThreshold, m.writeThreshold)


  def encode(o: RandomAccessReedSolomon): codec.RandomAccessReedSolomon =
    codec.RandomAccessReedSolomon(
      width = o.width,
      restoreThreshold = o.restoreThreshold,
      writeThreshold = o.writeThreshold,
      cellSize = o.cellSize
    )

  def decode(m: codec.RandomAccessReedSolomon): RandomAccessReedSolomon =
    RandomAccessReedSolomon(m.width, m.restoreThreshold, m.writeThreshold, m.cellSize)


  def encode(o: IDA): codec.IDA =
    val ida = o match
      case r: Replication => codec.IDA.Ida.Replication(encode(r))
      case r: ReedSolomon => codec.IDA.Ida.ReedSolomon(encode(r))
      case r: RandomAccessReedSolomon => codec.IDA.Ida.RandomAccessReedSolomon(encode(r))
    codec.IDA(ida = ida)

  def decode(m: codec.IDA): IDA =
    m.ida match
      case codec.IDA.Ida.Replication(r) => decode(r)
      case codec.IDA.Ida.ReedSolomon(r) => decode(r)
      case codec.IDA.Ida.RandomAccessReedSolomon(r) => decode(r)
      case codec.IDA.Ida.Empty => throw new EncodingError("Unknown IDA")


  def encode(o: ObjectRevision): codec.ObjectRevision =
    codec.ObjectRevision(uuid = Some(encodeUUID(o.lastUpdateTxUUID)))

  def decode(m: codec.ObjectRevision): ObjectRevision =
    ObjectRevision(TransactionId(decodeUUID(m.uuid.get)))


  def encode(o: ObjectRefcount): codec.ObjectRefcount =
    codec.ObjectRefcount(
      updateSerial = o.updateSerial,
      refcount = o.count
    )

  def decode(m: codec.ObjectRefcount): ObjectRefcount =
    ObjectRefcount(m.updateSerial.toInt, m.refcount)


  def encodeObjectType(o: ObjectType.Value): codec.ObjectType = o match
    case ObjectType.Data => codec.ObjectType.OBJECT_TYPE_DATA
    case ObjectType.KeyValue => codec.ObjectType.OBJECT_TYPE_KEYVALUE

  def decodeObjectType(m: codec.ObjectType): ObjectType.Value = m match
    case codec.ObjectType.OBJECT_TYPE_DATA => ObjectType.Data
    case codec.ObjectType.OBJECT_TYPE_KEYVALUE => ObjectType.KeyValue
    case codec.ObjectType.Unrecognized(v) => throw new EncodingError(f"Invalid ObjectType: $v")


  def encode(o: ObjectPointer): codec.ObjectPointer =
    codec.ObjectPointer(
      uuid = Some(encodeUUID(o.id.uuid)),
      poolUuid = Some(encodeUUID(o.poolId.uuid)),
      objectType = encodeObjectType(o.objectType),
      storePointer = ByteString.copyFrom(o.storePointer)
    )

  def decode(m: codec.ObjectPointer): ObjectPointer =
    val uuid = decodeUUID(m.uuid.get)
    val poolUuid = decodeUUID(m.poolUuid.get)
    val objectType = decodeObjectType(m.objectType)
    val storePointer = m.storePointer.toByteArray

    objectType match
      case ObjectType.Data => DataObjectPointer(ObjectId(uuid), PoolId(poolUuid), storePointer)
      case ObjectType.KeyValue => KeyValueObjectPointer(ObjectId(uuid), PoolId(poolUuid), storePointer)


  def encodeTransactionStatus(o: TransactionStatus.Value): codec.TransactionStatus = o match
    case TransactionStatus.Unresolved => codec.TransactionStatus.TRANSACTION_STATUS_UNRESOLVED
    case TransactionStatus.Committed => codec.TransactionStatus.TRANSACTION_STATUS_COMMITTED
    case TransactionStatus.Aborted => codec.TransactionStatus.TRANSACTION_STATUS_ABORT

  def decodeTransactionStatus(m: codec.TransactionStatus): TransactionStatus.Value = m match
    case codec.TransactionStatus.TRANSACTION_STATUS_UNRESOLVED => TransactionStatus.Unresolved
    case codec.TransactionStatus.TRANSACTION_STATUS_COMMITTED => TransactionStatus.Committed
    case codec.TransactionStatus.TRANSACTION_STATUS_ABORT => TransactionStatus.Aborted
    case codec.TransactionStatus.Unrecognized(v) => throw new EncodingError(f"Invalid Transaction Status: $v")


  def encodeTransactionDisposition(o: TransactionDisposition.Value): codec.TransactionDisposition = o match
    case TransactionDisposition.Undetermined => codec.TransactionDisposition.TRANSACTION_DISPOSITION_UNDETERMINED
    case TransactionDisposition.VoteCommit => codec.TransactionDisposition.TRANSACTION_DISPOSITION_VOTE_COMMIT
    case TransactionDisposition.VoteAbort => codec.TransactionDisposition.TRANSACTION_DISPOSITION_VOTE_ABORT

  def decodeTransactionDisposition(m: codec.TransactionDisposition): TransactionDisposition.Value = m match
    case codec.TransactionDisposition.TRANSACTION_DISPOSITION_UNDETERMINED => TransactionDisposition.Undetermined
    case codec.TransactionDisposition.TRANSACTION_DISPOSITION_VOTE_COMMIT => TransactionDisposition.VoteCommit
    case codec.TransactionDisposition.TRANSACTION_DISPOSITION_VOTE_ABORT => TransactionDisposition.VoteAbort
    case codec.TransactionDisposition.Unrecognized(v) => throw new EncodingError(f"Invalid Transaction Disposition: $v")


  def encodeDataUpdateOperation(o: DataUpdateOperation.Value): codec.DataUpdateOperation = o match
    case DataUpdateOperation.Append => codec.DataUpdateOperation.DATA_UPDATE_OPERATION_APPEND
    case DataUpdateOperation.Overwrite => codec.DataUpdateOperation.DATA_UPDATE_OPERATION_OVERWRITE
    case DataUpdateOperation.WriteRange => codec.DataUpdateOperation.DATA_UPDATE_OPERATION_WRITE_RANGE

  def decodeDataUpdateOperation(m: codec.DataUpdateOperation): DataUpdateOperation.Value = m match
    case codec.DataUpdateOperation.DATA_UPDATE_OPERATION_APPEND => DataUpdateOperation.Append
    case codec.DataUpdateOperation.DATA_UPDATE_OPERATION_OVERWRITE => DataUpdateOperation.Overwrite
    case codec.DataUpdateOperation.DATA_UPDATE_OPERATION_WRITE_RANGE => DataUpdateOperation.WriteRange
    case codec.DataUpdateOperation.Unrecognized(v) => throw new EncodingError(f"Invalid DataUpdateOperation: $v")


  def encode(o: DataUpdate): codec.DataUpdate =
    codec.DataUpdate(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRevision = Some(encode(o.requiredRevision)),
      operation = encodeDataUpdateOperation(o.operation)
    )

  def decode(m: codec.DataUpdate): DataUpdate =
    DataUpdate(decode(m.objectPointer.get),
      decode(m.requiredRevision.get),
      decodeDataUpdateOperation(m.operation))


  def encode(o: RefcountUpdate): codec.RefcountUpdate =
    codec.RefcountUpdate(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRefcount = Some(encode(o.requiredRefcount)),
      newRefcount = Some(encode(o.newRefcount))
    )

  def decode(m: codec.RefcountUpdate): RefcountUpdate =
    RefcountUpdate(decode(m.objectPointer.get),
      decode(m.requiredRefcount.get),
      decode(m.newRefcount.get))


  def encode(o: VersionBump): codec.VersionBump =
    codec.VersionBump(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRevision = Some(encode(o.requiredRevision))
    )

  def decode(m: codec.VersionBump): VersionBump =
    VersionBump(decode(m.objectPointer.get),
      decode(m.requiredRevision.get))


  def encode(o: ExclusiveRevisionLock): codec.ExclusiveRevisionLock =
    codec.ExclusiveRevisionLock(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRevision = Some(encode(o.requiredRevision))
    )

  def decode(m: codec.ExclusiveRevisionLock): ExclusiveRevisionLock =
    ExclusiveRevisionLock(decode(m.objectPointer.get),
      decode(m.requiredRevision.get))


  def encode(o: SharedRevisionLock): codec.SharedRevisionLock =
    codec.SharedRevisionLock(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRevision = Some(encode(o.requiredRevision))
    )

  def decode(m: codec.SharedRevisionLock): SharedRevisionLock =
    SharedRevisionLock(decode(m.objectPointer.get), decode(m.requiredRevision.get))


  def encode(o: KeyValueUpdate.KeyRequirement): codec.KVReq =
    val key = ByteString.copyFrom(o.key.bytes)

    o match
      case r: KeyValueUpdate.KeyRevision =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_KEY_REVISION,
          key = key,
          revision = Some(encode(r.revision))
        )

      case r: KeyValueUpdate.KeyObjectRevision =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_KEY_OBJECT_REVISION,
          key = key,
          revision = Some(encode(r.revision))
        )

      case r: KeyValueUpdate.SharedKeyRevision =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_SHARED_KEY_REVISION,
          key = key,
          revision = Some(encode(r.revision))
        )

      case r: KeyValueUpdate.SharedDoesNotExist =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_SHARED_DOES_NOT_EXIST,
          key = key
        )

      case r: KeyValueUpdate.WithinRange =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_WITHIN_RANGE,
          key = key,
          comparison = encodeKeyComparison(r.ordering)
        )

      case _: KeyValueUpdate.Exists =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_EXISTS,
          key = key
        )

      case _: KeyValueUpdate.MayExist =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_MAY_EXIST,
          key = key
        )

      case _: KeyValueUpdate.DoesNotExist =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_DOES_NOT_EXIST,
          key = key
        )

      case r: KeyValueUpdate.TimestampEquals =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_EQUALS,
          key = key,
          timestamp = r.timestamp.asLong
        )

      case r: KeyValueUpdate.TimestampLessThan =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_LESS_THAN,
          key = key,
          timestamp = r.timestamp.asLong
        )

      case r: KeyValueUpdate.TimestampGreaterThan =>
        codec.KVReq(
          requirement = codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_GREATER_THAN,
          key = key,
          timestamp = r.timestamp.asLong
        )

  def decode(m: codec.KVReq): KeyValueUpdate.KeyRequirement =
    val key = Key(m.key.toByteArray)
    val timestamp = HLCTimestamp(m.timestamp)

    m.requirement match
      case codec.KeyRequirement.KEY_REQUIREMENT_EXISTS => KeyValueUpdate.Exists(key)
      case codec.KeyRequirement.KEY_REQUIREMENT_MAY_EXIST => KeyValueUpdate.MayExist(key)
      case codec.KeyRequirement.KEY_REQUIREMENT_DOES_NOT_EXIST => KeyValueUpdate.DoesNotExist(key)
      case codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_EQUALS => KeyValueUpdate.TimestampEquals(key, timestamp)
      case codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_LESS_THAN => KeyValueUpdate.TimestampLessThan(key, timestamp)
      case codec.KeyRequirement.KEY_REQUIREMENT_TIMESTAMP_GREATER_THAN => KeyValueUpdate.TimestampGreaterThan(key, timestamp)
      case codec.KeyRequirement.KEY_REQUIREMENT_KEY_REVISION =>
        val rev = decode(m.revision.get)
        KeyValueUpdate.KeyRevision(key, rev)
      case codec.KeyRequirement.KEY_REQUIREMENT_KEY_OBJECT_REVISION =>
        val rev = decode(m.revision.get)
        KeyValueUpdate.KeyObjectRevision(key, rev)
      case codec.KeyRequirement.KEY_REQUIREMENT_SHARED_KEY_REVISION =>
        KeyValueUpdate.SharedKeyRevision(key, decode(m.revision.get))
      case codec.KeyRequirement.KEY_REQUIREMENT_SHARED_DOES_NOT_EXIST => KeyValueUpdate.SharedDoesNotExist(key)
      case codec.KeyRequirement.KEY_REQUIREMENT_WITHIN_RANGE =>
        val ord = decodeKeyComparison(m.comparison)
        KeyValueUpdate.WithinRange(key, ord)
      case codec.KeyRequirement.Unrecognized(v) => throw new EncodingError(f"Invalid KeyRequirement: $v")


  def encode(o: KeyRevision): codec.KeyRevision =
    codec.KeyRevision(
      key = ByteString.copyFrom(o.key.bytes),
      revision = Some(encode(o.revision))
    )

  def decode(m: codec.KeyRevision): KeyRevision =
    KeyRevision(Key(m.key.toByteArray), decode(m.revision.get))


  def encode(o: SharedKeyGuard): codec.SharedKeyGuard =
    codec.SharedKeyGuard(
      objectPointer = Some(encode(o.objectPointer)),
      hasWithin = o.within.isDefined,
      within = o.within.map(encodeKeyComparison).getOrElse(codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY),
      items = o.items.map:
        case SharedKeyGuard.Item.Present(key, revision) =>
          codec.KeyRevision(key = ByteString.copyFrom(key.bytes), revision = Some(encode(revision)))
        case SharedKeyGuard.Item.Absent(key) =>
          codec.KeyRevision(key = ByteString.copyFrom(key.bytes), revision = None)
    )

  def decode(m: codec.SharedKeyGuard): SharedKeyGuard =
    SharedKeyGuard(
      decode(m.objectPointer.get).asInstanceOf[KeyValueObjectPointer],
      if m.hasWithin then Some(decodeKeyComparison(m.within)) else None,
      m.items.map: i =>
        val key = Key(i.key.toByteArray)
        i.revision match
          case Some(r) => SharedKeyGuard.Item.Present(key, decode(r))
          case None => SharedKeyGuard.Item.Absent(key)
      .toList
    )


  def encode(o: KeyValueUpdate): codec.KeyValueUpdate =
    codec.KeyValueUpdate(
      objectPointer = Some(encode(o.objectPointer)),
      requiredRevision = o.requiredRevision.map(encode),
      contentLock = o.contentLock.map(lck => lck.fullContents.map(encode)).getOrElse(Seq.empty),
      requirements = o.requirements.map(encode),
      deletesKeys = o.deletesKeys,
      pinned = o.pinned
    )

  def decode(m: codec.KeyValueUpdate): KeyValueUpdate =
    val objectPointer = decode(m.objectPointer.get).asInstanceOf[KeyValueObjectPointer]

    val requiredRevision = m.requiredRevision.map(decode)

    val contentLock = if m.contentLock.isEmpty then
      None
    else
      Some(KeyValueUpdate.FullContentLock(m.contentLock.map(decode).toList))

    val requirements = m.requirements.map(decode).toList

    KeyValueUpdate(objectPointer, requiredRevision, contentLock, requirements, m.deletesKeys, m.pinned)


  def encodeLocalTimeRequirementEnum(o: LocalTimeRequirement.Requirement.Value): codec.LocalTimeRequirementEnum = o match
    case LocalTimeRequirement.Requirement.LessThan => codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_LESS_THAN
    case LocalTimeRequirement.Requirement.GreaterThan => codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_GREATER_THAN
    case LocalTimeRequirement.Requirement.Equals => codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_EQUALS

  def decodeLocalTimeRequirementEnum(m: codec.LocalTimeRequirementEnum): LocalTimeRequirement.Requirement.Value = m match
    case codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_LESS_THAN => LocalTimeRequirement.Requirement.LessThan
    case codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_GREATER_THAN => LocalTimeRequirement.Requirement.GreaterThan
    case codec.LocalTimeRequirementEnum.LOCAL_TIME_REQUIREMENT_ENUM_EQUALS => LocalTimeRequirement.Requirement.Equals
    case codec.LocalTimeRequirementEnum.Unrecognized(v) => throw new EncodingError(f"Invalid LocalTimeRequirementEnum: $v")


  def encode(o: LocalTimeRequirement): codec.LocalTimeRequirement =
    codec.LocalTimeRequirement(
      timestamp = o.timestamp.asLong,
      requirement = encodeLocalTimeRequirementEnum(o.tsRequirement)
    )

  def decode(m: codec.LocalTimeRequirement): LocalTimeRequirement =
    LocalTimeRequirement(HLCTimestamp(m.timestamp), decodeLocalTimeRequirementEnum(m.requirement))


  def encode(o: TransactionRequirement): codec.TransactionRequirement =
    o match
      case tr: DataUpdate => codec.TransactionRequirement(dataUpdate = Some(encode(tr)))
      case tr: RefcountUpdate => codec.TransactionRequirement(refcountUpdate = Some(encode(tr)))
      case tr: VersionBump => codec.TransactionRequirement(versionBump = Some(encode(tr)))
      case tr: ExclusiveRevisionLock => codec.TransactionRequirement(exclusiveRevisionLock = Some(encode(tr)))
      case tr: SharedRevisionLock => codec.TransactionRequirement(sharedRevisionLock = Some(encode(tr)))
      case tr: SharedKeyGuard => codec.TransactionRequirement(sharedKeyGuard = Some(encode(tr)))
      case tr: KeyValueUpdate => codec.TransactionRequirement(kvUpdate = Some(encode(tr)))
      case tr: LocalTimeRequirement => codec.TransactionRequirement(localtime = Some(encode(tr)))

  def decode(m: codec.TransactionRequirement): TransactionRequirement =
    m.dataUpdate.map(decode)
      .orElse(m.refcountUpdate.map(decode))
      .orElse(m.versionBump.map(decode))
      .orElse(m.exclusiveRevisionLock.map(decode))
      .orElse(m.sharedRevisionLock.map(decode))
      .orElse(m.sharedKeyGuard.map(decode))
      .orElse(m.kvUpdate.map(decode))
      .orElse(m.localtime.map(decode))
      .getOrElse(throw new EncodingError("Unknown Transaction Requirement"))


  def encode(o: SerializedFinalizationAction): codec.SerializedFinalizationAction =
    codec.SerializedFinalizationAction(
      typeUuid = Some(encodeUUID(o.typeId.uuid)),
      data = ByteString.copyFrom(o.data)
    )

  def decode(m: codec.SerializedFinalizationAction): SerializedFinalizationAction =
    SerializedFinalizationAction(FinalizationActionId(decodeUUID(m.typeUuid.get)), m.data.toByteArray)


  def encode(o: StoreId): codec.StoreId =
    codec.StoreId(
      storagePoolUuid = Some(encodeUUID(o.poolId.uuid)),
      storagePoolIndex = o.poolIndex
    )

  def decode(m: codec.StoreId): StoreId =
    StoreId(PoolId(decodeUUID(m.storagePoolUuid.get)), m.storagePoolIndex.toByte)


  def encode(o: TransactionDescription): codec.TransactionDescription =
    codec.TransactionDescription(
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      startTimestamp = o.startTimestamp.asLong,
      primaryObject = Some(encode(o.primaryObject)),
      designatedLeaderUid = o.designatedLeaderUID,
      requirements = o.requirements.map(encode),
      finalizationActions = o.finalizationActions.map(encode),
      originatingClient = o.originatingClient.map(c => encodeUUID(c.uuid)),
      notifyOnResolution = o.notifyOnResolution.map(encode),
      notes = o.notes,
      poolIdas = o.poolIDAMap.map { (poolId, ida) =>
        codec.PoolIDA(
          poolId = Some(encodeUUID(poolId.uuid)),
          ida = Some(encode(ida))
        )
      }.toSeq,
      allocatingObjects = o.allocatingObjects.map(oid => encodeUUID(oid.uuid)).toSeq,
      replaySafe = o.replaySafe
    )

  def decode(m: codec.TransactionDescription): TransactionDescription =
    val txuuid = TransactionId(decodeUUID(m.transactionUuid.get))
    val startTs = HLCTimestamp(m.startTimestamp)
    val primaryObj = decode(m.primaryObject.get)
    val designatedLeader = m.designatedLeaderUid.toByte
    val requirements = m.requirements.map(decode).toList
    val serializedFas = m.finalizationActions.map(decode).toList
    val origClient = m.originatingClient.map(c => ClientId(decodeUUID(c)))
    val notifyOnRes = m.notifyOnResolution.map(decode).toList
    val notes = m.notes.toList
    val poolIDAMap = m.poolIdas.map { pida =>
      PoolId(decodeUUID(pida.poolId.get)) -> decode(pida.ida.get)
    }.toMap
    val primaryObjectIDA = poolIDAMap(primaryObj.poolId)
    val allocatingObjects = m.allocatingObjects.map(u => ObjectId(decodeUUID(u))).toSet

    TransactionDescription(txuuid, startTs, primaryObj, designatedLeader, requirements,
      serializedFas, origClient, notifyOnRes, notes, primaryObjectIDA, poolIDAMap, allocatingObjects, m.replaySafe)


  def encode(o: ProposalId): codec.ProposalId =
    codec.ProposalId(
      number = o.number,
      uid = o.peer
    )

  def decode(m: codec.ProposalId): ProposalId =
    ProposalId(m.number, m.uid.toByte)


  def encode(o: TxPrepare): codec.TxPrepare =
    codec.TxPrepare(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      txd = Some(encode(o.txd)),
      proposalId = Some(encode(o.proposalId)),
      fromClient = o.fromClient
    )

  def decode(m: codec.TxPrepare,
             objectUpdates: List[ObjectUpdate]): TxPrepare =
    TxPrepare(decode(m.to.get), decode(m.from.get), decode(m.txd.get), decode(m.proposalId.get),
      objectUpdates, m.fromClient)


  def encode(o: TxPrepareResponse): codec.TxPrepareResponse =
    val (responseType, promisedId, lastAcceptedId) = o.response match
      case Left(nack) =>
        (codec.TxPrepareResponseType.TX_PREPARE_RESPONSE_TYPE_NACK, Some(encode(nack.promisedId)), None)
      case Right(promise) =>
        (codec.TxPrepareResponseType.TX_PREPARE_RESPONSE_TYPE_PROMISE, None, promise.lastAccepted.map(encode))

    val arr = new Array[Byte](o.collisions.size * 16)
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    o.collisions.foreach: id =>
      bb.putLong(id.uuid.getMostSignificantBits)
      bb.putLong(id.uuid.getLeastSignificantBits)

    codec.TxPrepareResponse(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      responseType = responseType,
      proposalId = Some(encode(o.proposalId)),
      promisedId = promisedId,
      lastAcceptedId = lastAcceptedId,
      disposition = encodeTransactionDisposition(o.disposition),
      transactionCollisions = ByteString.copyFrom(arr),
      incarnation = o.incarnation.map(i => encodeUUID(i.uuid))
    )

  def decode(m: codec.TxPrepareResponse): TxPrepareResponse =
    val to = decode(m.to.get)
    val from = decode(m.from.get)
    val txid = TransactionId(decodeUUID(m.transactionUuid.get))
    val response = m.responseType match
      case codec.TxPrepareResponseType.TX_PREPARE_RESPONSE_TYPE_NACK =>
        Left(TxPrepareResponse.Nack(decode(m.promisedId.get)))
      case codec.TxPrepareResponseType.TX_PREPARE_RESPONSE_TYPE_PROMISE =>
        Right(TxPrepareResponse.Promise(m.lastAcceptedId.map(decode)))
      case codec.TxPrepareResponseType.Unrecognized(_) =>
        throw new EncodingError("Unknown Prepare Response Type")
    val proposalId = decode(m.proposalId.get)
    val disposition = decodeTransactionDisposition(m.disposition)
    var collisions = List[TransactionId]()

    val bb = m.transactionCollisions.asReadOnlyByteBuffer()
    bb.order(ByteOrder.BIG_ENDIAN)
    while (bb.remaining() != 0) {
      val msb = bb.getLong()
      val lsb = bb.getLong()
      collisions = TransactionId(new UUID(msb, lsb)) :: collisions
    }

    val incarnation = m.incarnation.map(decodeUUID)
      .filter(u => u.getMostSignificantBits != 0L || u.getLeastSignificantBits != 0L)
      .map(StoreIncarnation(_))

    TxPrepareResponse(to, from, txid, response, proposalId, disposition, collisions, incarnation)


  def encode(o: TxAccept): codec.TxAccept =
    codec.TxAccept(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      proposalId = Some(encode(o.proposalId))
    )

  def decode(m: codec.TxAccept): TxAccept =
    TxAccept(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      decode(m.proposalId.get))


  def encode(o: TxAcceptResponse): codec.TxAcceptResponse =
    val (isNack, promisedId) = o.response match
      case Left(nack) => (true, Some(encode(nack.promisedId)))
      case Right(_) => (false, None)

    codec.TxAcceptResponse(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      proposalId = Some(encode(o.proposalId)),
      isNack = isNack,
      promisedId = promisedId
    )

  def decode(m: codec.TxAcceptResponse): TxAcceptResponse =
    val response = if m.isNack then
      Left(TxAcceptResponse.Nack(decode(m.promisedId.get)))
    else
      Right(TxAcceptResponse.Accepted)

    TxAcceptResponse(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      decode(m.proposalId.get), response)


  def encode(o: TxResolved): codec.TxResolved =
    codec.TxResolved(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      committed = o.committed,
      late = o.late,
      proof = o.proof
    )

  def decode(m: codec.TxResolved): TxResolved =
    TxResolved(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      m.committed, m.late, m.proof)


  def encode(o: TxUnknownStore): codec.TxUnknownStore =
    codec.TxUnknownStore(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid))
    )

  def decode(m: codec.TxUnknownStore): TxUnknownStore =
    TxUnknownStore(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)))


  def encode(o: TxCommitted): codec.TxCommitted =
    val arr = new Array[Byte](o.objectCommitErrors.size * 16)
    val bb = ByteBuffer.wrap(arr)
    bb.order(ByteOrder.BIG_ENDIAN)
    o.objectCommitErrors.foreach: id =>
      bb.putLong(id.uuid.getMostSignificantBits)
      bb.putLong(id.uuid.getLeastSignificantBits)

    codec.TxCommitted(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      objectCommitErrors = ByteString.copyFrom(arr),
      keptForReplay = o.keptForReplay
    )

  def decode(m: codec.TxCommitted): TxCommitted =
    var commitErrors = List[ObjectId]()

    val bb = m.objectCommitErrors.asReadOnlyByteBuffer()
    bb.order(ByteOrder.BIG_ENDIAN)
    while (bb.remaining() != 0) {
      val msb = bb.getLong()
      val lsb = bb.getLong()
      commitErrors = ObjectId(new UUID(msb, lsb)) :: commitErrors
    }

    TxCommitted(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      commitErrors, m.keptForReplay)


  def encode(o: TxFinalized): codec.TxFinalized =
    codec.TxFinalized(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      committed = o.committed,
      late = o.late,
      owed = o.owed.toList.map(encode),
      startTimestamp = o.startTimestamp.asLong
    )

  def decode(m: codec.TxFinalized): TxFinalized =
    TxFinalized(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      m.committed, m.late, m.owed.map(decode).toSet, HLCTimestamp(m.startTimestamp))


  def encode(o: TxHeartbeat): codec.TxHeartbeat =
    codec.TxHeartbeat(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      finalizing = o.finalizing
    )

  def decode(m: codec.TxHeartbeat): TxHeartbeat =
    TxHeartbeat(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)), m.finalizing)


  def encode(o: TxStatusRequest): codec.TxStatusRequest =
    codec.TxStatusRequest(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      requestUuid = Some(encodeUUID(o.requestUUID)),
      startTimestamp = o.startTimestamp.asLong
    )

  def decode(m: codec.TxStatusRequest): TxStatusRequest =
    TxStatusRequest(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      decodeUUID(m.requestUuid.get), HLCTimestamp(m.startTimestamp))


  def encode(o: TxStatusResponse): codec.TxStatusResponse =
    val (haveStatus, isFinalized, late, holds, status) = o.status match
      case None => (false, false, false, false, codec.TransactionStatus.TRANSACTION_STATUS_UNRESOLVED)
      case Some(stat) => (true, stat.finalized, stat.late, stat.holdsAcceptorState, encodeTransactionStatus(stat.status))
    val stat = o.status

    codec.TxStatusResponse(
      to = Some(encode(o.to)),
      from = Some(encode(o.from)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      requestUuid = Some(encodeUUID(o.requestUUID)),
      haveStatus = haveStatus,
      isFinalized = isFinalized,
      late = late,
      holdsAcceptorState = holds,
      status = status,
      acceptedAbort = stat.exists(_.acceptedAbort),
      votedCommit = stat.exists(_.votedCommit),
      amnesiac = stat.exists(_.amnesiac)
    )

  def decode(m: codec.TxStatusResponse): TxStatusResponse =
    val status = if m.haveStatus then
      Some(TxStatusResponse.TxStatus(decodeTransactionStatus(m.status), m.isFinalized, m.late, m.holdsAcceptorState,
        acceptedAbort = m.acceptedAbort, votedCommit = m.votedCommit,
        amnesiac = m.amnesiac))
    else
      None

    TxStatusResponse(decode(m.to.get), decode(m.from.get), TransactionId(decodeUUID(m.transactionUuid.get)),
      decodeUUID(m.requestUuid.get), status)


  def encodeReadError(o: ReadError.Value): codec.ObjectReadError = o match
    case ReadError.ObjectMismatch => codec.ObjectReadError.OBJECT_READ_ERROR_OBJECT_MISMATCH
    case ReadError.ObjectNotFound => codec.ObjectReadError.OBJECT_READ_ERROR_OBJECT_NOT_FOUND
    case ReadError.StoreNotFound => codec.ObjectReadError.OBJECT_READ_ERROR_STORE_NOT_FOUND
    case ReadError.CorruptedObject => codec.ObjectReadError.OBJECT_READ_ERROR_CORRUPTED_OBJECT
    case ReadError.AllocationPending => codec.ObjectReadError.OBJECT_READ_ERROR_ALLOCATION_PENDING

  def decodeReadError(m: codec.ObjectReadError): ReadError.Value = m match
    case codec.ObjectReadError.OBJECT_READ_ERROR_OBJECT_MISMATCH => ReadError.ObjectMismatch
    case codec.ObjectReadError.OBJECT_READ_ERROR_OBJECT_NOT_FOUND => ReadError.ObjectNotFound
    case codec.ObjectReadError.OBJECT_READ_ERROR_STORE_NOT_FOUND => ReadError.StoreNotFound
    case codec.ObjectReadError.OBJECT_READ_ERROR_CORRUPTED_OBJECT => ReadError.CorruptedObject
    case codec.ObjectReadError.OBJECT_READ_ERROR_ALLOCATION_PENDING => ReadError.AllocationPending
    case codec.ObjectReadError.Unrecognized(v) => throw new EncodingError(f"Invalid ObjectReadError: $v")


  def encode(o: Read): codec.Read =
    val (readType, key, min, max, comparison, offset, length) = o.readType match
      case _: MetadataOnly =>
        (codec.ReadType.READ_TYPE_METADATA_ONLY, ByteString.EMPTY, ByteString.EMPTY, ByteString.EMPTY,
          codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY, 0, 0)
      case _: FullObject =>
        (codec.ReadType.READ_TYPE_FULL_OBJECT, ByteString.EMPTY, ByteString.EMPTY, ByteString.EMPTY,
          codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY, 0, 0)
      case rt: ByteRanges =>
        (codec.ReadType.READ_TYPE_BYTE_RANGES, ByteString.EMPTY, ByteString.EMPTY, ByteString.EMPTY,
          codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY, 0, rt.tail)
      case rt: SingleKey =>
        (codec.ReadType.READ_TYPE_SINGLE_KEY, ByteString.copyFrom(rt.key.bytes), ByteString.EMPTY, ByteString.EMPTY,
          encodeKeyComparison(rt.ordering), 0, 0)
      case rt: LargestKeyLessThan =>
        (codec.ReadType.READ_TYPE_LARGEST_KEY_LESS_THAN, ByteString.copyFrom(rt.key.bytes), ByteString.EMPTY, ByteString.EMPTY,
          encodeKeyComparison(rt.ordering), 0, 0)
      case rt: LargestKeyLessThanOrEqualTo =>
        (codec.ReadType.READ_TYPE_LARGEST_KEY_LESS_THAN_OR_EQUAL_TO, ByteString.copyFrom(rt.key.bytes), ByteString.EMPTY, ByteString.EMPTY,
          encodeKeyComparison(rt.ordering), 0, 0)
      case rt: KeyRange =>
        (codec.ReadType.READ_TYPE_KEY_RANGE, ByteString.EMPTY, ByteString.copyFrom(rt.minimum.bytes), ByteString.copyFrom(rt.maximum.bytes),
          encodeKeyComparison(rt.ordering), 0, 0)
      case _: KeySet =>
        (codec.ReadType.READ_TYPE_KEY_SET, ByteString.EMPTY, ByteString.EMPTY, ByteString.EMPTY,
          codec.KeyComparison.KEY_COMPARISON_BYTE_ARRAY, 0, 0)

    val keys = o.readType match
      case rt: KeySet => rt.keys.map(k => ByteString.copyFrom(k.bytes))
      case _ => Nil

    val ranges = o.readType match
      case rt: ByteRanges => rt.ranges
      case _ => Nil

    codec.Read(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      readUuid = Some(encodeUUID(o.readUUID)),
      objectPointer = Some(encode(o.objectPointer)),
      readType = readType,
      key = key,
      min = min,
      max = max,
      comparison = comparison,
      offset = offset,
      length = length,
      keys = keys,
      rangeOffsets = ranges.map(_._1),
      rangeLengths = ranges.map(_._2),
      awaitCommit = o.awaitCommit.toList.map(t => encodeUUID(t.uuid))
    )

  def decode(m: codec.Read): Read =
    val toStore = decode(m.toStore.get)
    val from = ClientId(decodeUUID(m.fromClient.get))
    val readUuid = decodeUUID(m.readUuid.get)
    val objPtr = decode(m.objectPointer.get)
    val readType = m.readType match
      case codec.ReadType.READ_TYPE_METADATA_ONLY => MetadataOnly()
      case codec.ReadType.READ_TYPE_FULL_OBJECT => FullObject()
      case codec.ReadType.READ_TYPE_BYTE_RANGES =>
        if m.rangeOffsets.size != m.rangeLengths.size then
          throw new EncodingError(f"ByteRanges offsets (${m.rangeOffsets.size}) and lengths (${m.rangeLengths.size}) differ in size")
        ByteRanges(m.rangeOffsets.zip(m.rangeLengths).toList, m.length)
      case codec.ReadType.READ_TYPE_SINGLE_KEY => SingleKey(Key(m.key.toByteArray), decodeKeyComparison(m.comparison))
      case codec.ReadType.READ_TYPE_LARGEST_KEY_LESS_THAN => LargestKeyLessThan(Key(m.key.toByteArray), decodeKeyComparison(m.comparison))
      case codec.ReadType.READ_TYPE_LARGEST_KEY_LESS_THAN_OR_EQUAL_TO => LargestKeyLessThanOrEqualTo(Key(m.key.toByteArray), decodeKeyComparison(m.comparison))
      case codec.ReadType.READ_TYPE_KEY_RANGE => KeyRange(Key(m.min.toByteArray), Key(m.max.toByteArray), decodeKeyComparison(m.comparison))
      case codec.ReadType.READ_TYPE_KEY_SET => KeySet(m.keys.map(b => Key(b.toByteArray)).toList)
      case codec.ReadType.Unrecognized(v) => throw new EncodingError(f"Invalid Read Type: $v")

    Read(toStore, from, readUuid, objPtr, readType, m.awaitCommit.map(u => TransactionId(decodeUUID(u))).toSet)


  def encode(o: ReadResponse): codec.ReadResponse =
    o.result match
      case Left(err) =>
        codec.ReadResponse(
          fromStore = Some(encode(o.fromStore)),
          toClient = Some(encodeUUID(o.toClient.uuid)),
          readUuid = Some(encodeUUID(o.readUUID)),
          readTime = o.readTime.asLong,
          haveData = false,
          readError = encodeReadError(err)
        )

      case Right(r) =>
        val arr = new Array[Byte](r.lockedWriteTransactions.size * 16)
        val bb = ByteBuffer.wrap(arr)
        bb.order(ByteOrder.BIG_ENDIAN)
        r.lockedWriteTransactions.foreach: id =>
          bb.putLong(id.uuid.getMostSignificantBits)
          bb.putLong(id.uuid.getLeastSignificantBits)

        codec.ReadResponse(
          fromStore = Some(encode(o.fromStore)),
          toClient = Some(encodeUUID(o.toClient.uuid)),
          readUuid = Some(encodeUUID(o.readUUID)),
          readTime = o.readTime.asLong,
          haveData = true,
          revision = Some(encode(r.revision)),
          refcount = Some(encode(r.refcount)),
          sizeOnStore = r.sizeOnStore,
          timestamp = r.timestamp.asLong,
          hasObjectData = r.objectData.isDefined,
          objectData = r.objectData.map(data => ByteString.copyFrom(data.asReadOnlyBuffer())).getOrElse(ByteString.EMPTY),
          lockedWriteTransactions = ByteString.copyFrom(arr),
          lockedKeys = r.lockedKeys.toSeq.map(k => ByteString.copyFrom(k.bytes)),
          objectLocked = r.objectLocked
        )

  def decode(m: codec.ReadResponse): ReadResponse =
    val fromStore = decode(m.fromStore.get)
    val toClient = ClientId(decodeUUID(m.toClient.get))
    val readUuid = decodeUUID(m.readUuid.get)
    val readTime = HLCTimestamp(m.readTime)
    val result = if ! m.haveData then
      Left(decodeReadError(m.readError))
    else
      val revision = decode(m.revision.get)
      val refcount = decode(m.refcount.get)
      val timestamp = HLCTimestamp(m.timestamp)
      val sizeOnStore = m.sizeOnStore
      // Empty data is not missing data: a ByteRanges read wholly past the end of a slice returns empty data
      val data = if m.hasObjectData then Some(DataBuffer(m.objectData.toByteArray)) else None

      var lockedTx = List[TransactionId]()

      val bb = m.lockedWriteTransactions.asReadOnlyByteBuffer()
      bb.order(ByteOrder.BIG_ENDIAN)
      while (bb.remaining() != 0) {
        val msb = bb.getLong()
        val lsb = bb.getLong()
        lockedTx = TransactionId(new UUID(msb, lsb)) :: lockedTx
      }

      Right(ReadResponse.CurrentState(revision, refcount, timestamp, sizeOnStore, data, lockedTx.toSet,
        m.lockedKeys.iterator.map(b => Key(b.toByteArray)).toSet, m.objectLocked))

    ReadResponse(toClient, fromStore, readUuid, readTime, result)


  def encode(o: TransactionCompletionQuery): codec.TransactionCompletionQuery =
    codec.TransactionCompletionQuery(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      queryUuid = Some(encodeUUID(o.queryUUID)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid))
    )

  def decode(m: codec.TransactionCompletionQuery): TransactionCompletionQuery =
    val toStore = decode(m.toStore.get)
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    val queryUuid = decodeUUID(m.queryUuid.get)
    val txid = TransactionId(decodeUUID(m.transactionUuid.get))
    TransactionCompletionQuery(toStore, fromClient, queryUuid, txid)


  def encode(o: CurrentAllocationsRequest): codec.CurrentAllocationsRequest =
    codec.CurrentAllocationsRequest(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      queryUuid = Some(encodeUUID(o.queryUUID))
    )

  def decode(m: codec.CurrentAllocationsRequest): CurrentAllocationsRequest =
    CurrentAllocationsRequest(decode(m.toStore.get), ClientId(decodeUUID(m.fromClient.get)), decodeUUID(m.queryUuid.get))

  def encode(o: CurrentAllocationsReply): codec.CurrentAllocationsReply =
    codec.CurrentAllocationsReply(
      fromStore = Some(encode(o.fromStore)),
      toClient = Some(encodeUUID(o.toClient.uuid)),
      queryUuid = Some(encodeUUID(o.queryUUID)),
      allocations = o.allocations.map: a =>
        codec.PendingAllocation(
          transactionUuid = Some(encodeUUID(a.transactionId.uuid)),
          committed = a.committed,
          pointers = a.pointers.map(p => encode(p))),
      heldVotes = o.heldVotes.map: v =>
        codec.HeldVote(
          transactionUuid = Some(encodeUUID(v.transactionId.uuid)),
          startTimestamp = v.startTimestamp.asLong,
          objectIds = v.objectIds.toList.map(id => encodeUUID(id.uuid)),
          committed = v.committed)
    )

  def decode(m: codec.CurrentAllocationsReply): CurrentAllocationsReply =
    CurrentAllocationsReply(
      ClientId(decodeUUID(m.toClient.get)),
      decode(m.fromStore.get),
      decodeUUID(m.queryUuid.get),
      m.allocations.toList.map: a =>
        PendingAllocation(TransactionId(decodeUUID(a.transactionUuid.get)), a.committed,
          a.pointers.toList.map(p => decode(p))),
      m.heldVotes.toList.map: v =>
        HeldVote(TransactionId(decodeUUID(v.transactionUuid.get)), HLCTimestamp(v.startTimestamp),
          v.objectIds.map(u => ObjectId(decodeUUID(u))).toSet, v.committed))

  private def encodeTxIds(s: Set[TransactionId]): Seq[codec.UUID] =
    s.toList.map(t => encodeUUID(t.uuid))

  private def decodeTxIds(s: Seq[codec.UUID]): Set[TransactionId] =
    s.map(u => TransactionId(decodeUUID(u))).toSet

  def encode(o: OpenWriteHold): codec.OpenWriteHold =
    codec.OpenWriteHold(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      holdId = Some(encodeUUID(o.holdId)),
      objectId = Some(encodeUUID(o.objectId.uuid)),
      exempt = encodeTxIds(o.exempt),
      limitMillis = o.limitMillis
    )

  def decode(m: codec.OpenWriteHold): OpenWriteHold =
    OpenWriteHold(decode(m.toStore.get), ClientId(decodeUUID(m.fromClient.get)), decodeUUID(m.holdId.get),
      ObjectId(decodeUUID(m.objectId.get)), decodeTxIds(m.exempt), m.limitMillis)

  def encode(o: WriteHoldOpened): codec.WriteHoldOpened =
    codec.WriteHoldOpened(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      holdId = Some(encodeUUID(o.holdId)),
      inFlight = encodeTxIds(o.inFlight)
    )

  def decode(m: codec.WriteHoldOpened): WriteHoldOpened =
    WriteHoldOpened(ClientId(decodeUUID(m.toClient.get)), decode(m.fromStore.get), decodeUUID(m.holdId.get),
      decodeTxIds(m.inFlight))

  def encode(o: AdmitWrites): codec.AdmitWrites =
    codec.AdmitWrites(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      holdId = Some(encodeUUID(o.holdId)),
      admitted = encodeTxIds(o.admitted)
    )

  def decode(m: codec.AdmitWrites): AdmitWrites =
    AdmitWrites(decode(m.toStore.get), ClientId(decodeUUID(m.fromClient.get)), decodeUUID(m.holdId.get),
      decodeTxIds(m.admitted))

  def encode(o: WritesDrained): codec.WritesDrained =
    codec.WritesDrained(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      holdId = Some(encodeUUID(o.holdId))
    )

  def decode(m: codec.WritesDrained): WritesDrained =
    WritesDrained(ClientId(decodeUUID(m.toClient.get)), decode(m.fromStore.get), decodeUUID(m.holdId.get))

  def encode(o: ReleaseWriteHold): codec.ReleaseWriteHold =
    codec.ReleaseWriteHold(
      toStore = Some(encode(o.toStore)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      holdId = Some(encodeUUID(o.holdId))
    )

  def decode(m: codec.ReleaseWriteHold): ReleaseWriteHold =
    ReleaseWriteHold(decode(m.toStore.get), ClientId(decodeUUID(m.fromClient.get)), decodeUUID(m.holdId.get))

  def encode(o: TransactionCompletionResponse): codec.TransactionCompletionResponse =
    codec.TransactionCompletionResponse(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      queryUuid = Some(encodeUUID(o.queryUUID)),
      isComplete = o.isComplete
    )

  def decode(m: codec.TransactionCompletionResponse): TransactionCompletionResponse =
    val fromStore = decode(m.fromStore.get)
    val toClient = ClientId(decodeUUID(m.toClient.get))
    val queryUuid = decodeUUID(m.queryUuid.get)
    val isComplete = m.isComplete
    TransactionCompletionResponse(toClient, fromStore, queryUuid, isComplete)


  def encode(o: TransactionResolved): codec.TransactionResolved =
    codec.TransactionResolved(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      committed = o.committed
    )

  def decode(m: codec.TransactionResolved): TransactionResolved =
    val fromStore = decode(m.fromStore.get)
    val toClient = ClientId(decodeUUID(m.toClient.get))
    val transactionId = TransactionId(decodeUUID(m.transactionUuid.get))
    val committed = m.committed
    TransactionResolved(toClient, fromStore, transactionId, committed)


  def encode(o: TransactionVote): codec.TransactionVote =
    codec.TransactionVote(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      transactionId = Some(encodeUUID(o.transactionId.uuid)),
      disposition = encodeTransactionDisposition(o.disposition),
      stale = o.stale
    )

  def decode(m: codec.TransactionVote): TransactionVote =
    TransactionVote(ClientId(decodeUUID(m.toClient.get)), decode(m.fromStore.get),
      TransactionId(decodeUUID(m.transactionId.get)), decodeTransactionDisposition(m.disposition), m.stale)

  def encode(o: TransactionFinalized): codec.TransactionFinalized =
    codec.TransactionFinalized(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromStore = Some(encode(o.fromStore)),
      transactionUuid = Some(encodeUUID(o.transactionId.uuid)),
      committed = o.committed
    )

  def decode(m: codec.TransactionFinalized): TransactionFinalized =
    val fromStore = decode(m.fromStore.get)
    val toClient = ClientId(decodeUUID(m.toClient.get))
    val transactionId = TransactionId(decodeUUID(m.transactionUuid.get))
    val committed = m.committed
    TransactionFinalized(toClient, fromStore, transactionId, committed)


  def encode(o: HostHeartbeat): codec.HostHeartbeat =
    codec.HostHeartbeat(fromHostId = Some(encodeUUID(o.hostId.uuid)))

  def decode(m: codec.HostHeartbeat): HostHeartbeat =
    HostHeartbeat(HostId(decodeUUID(m.fromHostId.get)))


  def encode(o: StartStoreTransfer): codec.StartStoreTransfer =
    codec.StartStoreTransfer(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      fromDevice = Some(encode(o.fromDevice)),
      storeId = Some(encode(o.storeId)),
      timestamp = o.timestamp.asLong,
      transferUUID = Some(encodeUUID(o.transferUUID))
    )

  def decode(m: codec.StartStoreTransfer): StartStoreTransfer =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    val fromDevice = decode(m.fromDevice.get)
    val storeId = decode(m.storeId.get)
    val timestamp = HLCTimestamp(m.timestamp)
    val transferUUID = decodeUUID(m.transferUUID.get)
    StartStoreTransfer(toHost, fromClient, fromDevice, storeId, timestamp, transferUUID)


  def encode(o: StoreSweptQuery): codec.StoreSweptQuery =
    codec.StoreSweptQuery(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      queryId = Some(encodeUUID(o.queryId)),
      storeId = Some(encode(o.storeId))
    )

  def decode(m: codec.StoreSweptQuery): StoreSweptQuery =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    StoreSweptQuery(toHost, fromClient, decodeUUID(m.queryId.get), decode(m.storeId.get))

  def encode(o: StoreSweptReply): codec.StoreSweptReply =
    codec.StoreSweptReply(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      fromHost = Some(encodeUUID(o.fromHost.uuid)),
      queryId = Some(encodeUUID(o.queryId)),
      storeId = Some(encode(o.storeId)),
      swept = o.swept
    )

  def decode(m: codec.StoreSweptReply): StoreSweptReply =
    val toClient = ClientId(decodeUUID(m.toClient.get))
    val fromHost = HostId(decodeUUID(m.fromHost.get))
    StoreSweptReply(toClient, fromHost, decodeUUID(m.queryId.get), decode(m.storeId.get), m.swept)

  def encode(o: StoreMoved): codec.StoreMoved =
    codec.StoreMoved(
      storeId = Some(encode(o.storeId)),
      hostId = Some(encodeUUID(o.hostId.uuid)),
      timestamp = o.timestamp.asLong,
      onlineTimestamp = o.onlineTimestamp.asLong
    )

  def decode(m: codec.StoreMoved): StoreMoved =
    val onlineTimestamp = if m.onlineTimestamp == 0 then m.timestamp else m.onlineTimestamp
    StoreMoved(decode(m.storeId.get), HostId(decodeUUID(m.hostId.get)), HLCTimestamp(m.timestamp),
      HLCTimestamp(onlineTimestamp))


  def encode(o: StoreOffline): codec.StoreOffline =
    codec.StoreOffline(storeId = Some(encode(o.storeId)), timestamp = o.timestamp.asLong)

  def decode(m: codec.StoreOffline): StoreOffline =
    StoreOffline(decode(m.storeId.get), HLCTimestamp(m.timestamp))


  def encode(o: StoreArrived): codec.StoreArrived =
    codec.StoreArrived(storeId = Some(encode(o.storeId)), hostId = Some(encodeUUID(o.hostId.uuid)),
      timestamp = o.timestamp.asLong)

  def decode(m: codec.StoreArrived): StoreArrived =
    StoreArrived(decode(m.storeId.get), HostId(decodeUUID(m.hostId.get)), HLCTimestamp(m.timestamp))


  def encode(o: ArrivedStoreStatusRequest): codec.ArrivedStoreStatusRequest =
    codec.ArrivedStoreStatusRequest(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      request = Some(encode(o.request))
    )

  def decode(m: codec.ArrivedStoreStatusRequest): ArrivedStoreStatusRequest =
    ArrivedStoreStatusRequest(HostId(decodeUUID(m.toHost.get)), ClientId(decodeUUID(m.fromClient.get)),
      decode(m.request.get))


  def encode(o: ClientGossip): codec.ClientGossip =
    codec.ClientGossip(
      messageId = Some(encodeUUID(o.messageId)),
      messageType = Some(encodeUUID(o.messageType)),
      data = com.google.protobuf.ByteString.copyFrom(o.data)
    )

  def decode(m: codec.ClientGossip): ClientGossip =
    ClientGossip(decodeUUID(m.messageId.get), decodeUUID(m.messageType.get), m.data.toByteArray)


  def encode(o: ClientMessage): codec.ClientMessage =
    codec.ClientMessage(
      toClient = Some(encodeUUID(o.toClient.uuid)),
      messageType = Some(encodeUUID(o.messageType)),
      data = com.google.protobuf.ByteString.copyFrom(o.data)
    )

  def decode(m: codec.ClientMessage): ClientMessage =
    ClientMessage(ClientId(decodeUUID(m.toClient.get)), decodeUUID(m.messageType.get), m.data.toByteArray)


  def encode(o: ClientEndpoint): codec.ClientEndpoint =
    codec.ClientEndpoint(
      clientId = Some(encodeUUID(o.clientId.uuid)),
      certificateId = Some(encodeUUID(o.certificateId)),
      address = o.address,
      port = o.port
    )

  def decode(m: codec.ClientEndpoint): ClientEndpoint =
    ClientEndpoint(ClientId(decodeUUID(m.clientId.get)), decodeUUID(m.certificateId.get), m.address, m.port)


  def encode(o: HostEndpointChanged): codec.HostEndpointChanged =
    codec.HostEndpointChanged(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      address = o.address,
      dataPort = o.dataPort,
      httpPort = o.httpPort,
      storeTransferPort = o.storeTransferPort,
      timestamp = o.timestamp.asLong
    )

  def decode(m: codec.HostEndpointChanged): HostEndpointChanged =
    HostEndpointChanged(
      HostId(decodeUUID(m.hostId.get)),
      m.address,
      m.dataPort,
      m.httpPort,
      m.storeTransferPort,
      HLCTimestamp(m.timestamp)
    )


  def encode(o: HostEndpointQuery): codec.HostEndpointQuery =
    codec.HostEndpointQuery(hostId = Some(encodeUUID(o.hostId.uuid)))

  def decode(m: codec.HostEndpointQuery): HostEndpointQuery =
    HostEndpointQuery(HostId(decodeUUID(m.hostId.get)))


  def encode(o: HostEndpointAnswer): codec.HostEndpointAnswer =
    codec.HostEndpointAnswer(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      endpoint = o.endpoint.map(encode)
    )

  def decode(m: codec.HostEndpointAnswer): HostEndpointAnswer =
    HostEndpointAnswer(HostId(decodeUUID(m.hostId.get)), m.endpoint.map(decode))


  def encode(o: WrongHost): codec.WrongHost =
    codec.WrongHost(
      intendedHostId = Some(encodeUUID(o.intendedHostId.uuid)),
      actualHostId = Some(encodeUUID(o.actualHostId.uuid))
    )

  def decode(m: codec.WrongHost): WrongHost =
    WrongHost(HostId(decodeUUID(m.intendedHostId.get)), HostId(decodeUUID(m.actualHostId.get)))


  def encode(o: ClusterTransportMessage): codec.ClusterTransportMessage =
    codec.ClusterTransportMessage(
      fromHost = Some(encodeUUID(o.fromHost.uuid)),
      fromBootId = Some(encodeUUID(o.fromBootId)),
      toHost = Some(encodeUUID(o.toHost.uuid)),
      payload = com.google.protobuf.ByteString.copyFrom(o.payload)
    )

  def decode(m: codec.ClusterTransportMessage): ClusterTransportMessage =
    ClusterTransportMessage(
      HostId(decodeUUID(m.fromHost.get)),
      decodeUUID(m.fromBootId.get),
      HostId(decodeUUID(m.toHost.get)),
      m.payload.toByteArray
    )


  def encode(o: GossipSubscribe): codec.GossipSubscribe =
    codec.GossipSubscribe(fromClient = Some(encodeUUID(o.fromClient.uuid)))

  def decode(m: codec.GossipSubscribe): GossipSubscribe =
    GossipSubscribe(ClientId(decodeUUID(m.fromClient.get)))


  def encode(o: HostOnlineStatus): codec.HostOnlineStatus =
    codec.HostOnlineStatus(
      online = o.online.map(h => encodeUUID(h.uuid)),
      offline = o.offline.map(h => encodeUUID(h.uuid)),
      stores = o.stores.toList.map: (storeId, a) =>
        codec.StoreAvailability(storeId = Some(encode(storeId)), offline = a.offline, timestamp = a.timestamp.asLong),
      snapshot = o.snapshot
    )

  def decode(m: codec.HostOnlineStatus): HostOnlineStatus =
    HostOnlineStatus(
      m.online.map(u => HostId(decodeUUID(u))).toList,
      m.offline.map(u => HostId(decodeUUID(u))).toList,
      m.stores.map(a => decode(a.storeId.get) -> StoreAvailability(a.offline, HLCTimestamp(a.timestamp))).toMap,
      m.snapshot
    )


  /** Encodes a gossip message as a codec.Message. Used as the scalecube gossip payload. */
  def encodeGossip(g: Gossip): Array[Byte] =
    val msg = g match
      case m: StoreMoved => codec.Message.Msg.StoreMoved(encode(m))
      case m: HostEndpointChanged => codec.Message.Msg.HostEndpointChanged(encode(m))
      case m: StoreOffline => codec.Message.Msg.StoreOffline(encode(m))
      case m: StoreArrived => codec.Message.Msg.StoreArrived(encode(m))
      case m: ClientGossip => codec.Message.Msg.ClientGossip(encode(m))
    codec.Message(msg = msg).toByteArray

  def decodeGossip(bytes: Array[Byte]): Either[String, Gossip] =
    try
      codec.Message.parseFrom(bytes).msg match
        case codec.Message.Msg.StoreMoved(r) => Right(decode(r))
        case codec.Message.Msg.HostEndpointChanged(r) => Right(decode(r))
        case codec.Message.Msg.StoreOffline(r) => Right(decode(r))
        case codec.Message.Msg.StoreArrived(r) => Right(decode(r))
        case codec.Message.Msg.ClientGossip(r) => Right(decode(r))
        case other => Left(s"Not a gossip message: $other")
    catch
      case t: Throwable => Left(s"Failed to decode gossip: $t")


  def encode(o: CheckStorageDevice): codec.CheckStorageDevice =
    codec.CheckStorageDevice(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      deviceId = Some(encode(o.deviceId))
    )

  def decode(m: codec.CheckStorageDevice): CheckStorageDevice =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    val deviceId = decode(m.deviceId.get)
    CheckStorageDevice(toHost, fromClient, deviceId)

  def encode(o: ServiceMessage): codec.ServiceMessage =
    codec.ServiceMessage(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      serviceUUID = Some(encodeUUID(o.serviceUUID)),
      encodedContent = ByteString.copyFrom(o.encodedContent)
    )

  def decode(m: codec.ServiceMessage): ServiceMessage =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    val serviceUUID = decodeUUID(m.serviceUUID.get)
    ServiceMessage(toHost, fromClient, serviceUUID, m.encodedContent.toByteArray)

  def encode(o: ExecuteSystemTask): codec.ExecuteSystemTask =
    codec.ExecuteSystemTask(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      taskId = Some(encodeUUID(o.taskId)),
      taskStatePointer = ByteString.copyFrom(o.taskStatePointer.toArray)
    )

  def decode(m: codec.ExecuteSystemTask): ExecuteSystemTask =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    val taskId = decodeUUID(m.taskId.get)
    val taskStatePointer = KeyValueObjectPointer(m.taskStatePointer.toByteArray)
    ExecuteSystemTask(toHost, fromClient, taskId, taskStatePointer)

  def encode(o: DeliverSystemTaskMessage): codec.DeliverSystemTaskMessage =
    codec.DeliverSystemTaskMessage(
      toHost = Some(encodeUUID(o.toHost.uuid)),
      fromClient = Some(encodeUUID(o.fromClient.uuid)),
      taskId = Some(encodeUUID(o.taskId)),
      content = ByteString.copyFrom(o.content)
    )

  def decode(m: codec.DeliverSystemTaskMessage): DeliverSystemTaskMessage =
    val toHost = HostId(decodeUUID(m.toHost.get))
    val fromClient = ClientId(decodeUUID(m.fromClient.get))
    DeliverSystemTaskMessage(toHost, fromClient, decodeUUID(m.taskId.get), m.content.toByteArray)


  // ----------------------- Non Network Messages -----------------------

  def encode(o: ObjectUpdate): codec.ObjectUpdate =
    codec.ObjectUpdate(
      objectId = Some(encodeUUID(o.objectId.uuid)),
      data = ByteString.copyFrom(o.data.asReadOnlyBuffer())
    )

  def decode(m: codec.ObjectUpdate): ObjectUpdate =
    val oid = ObjectId(decodeUUID(m.objectId.get))
    val objectData = DataBuffer(m.data.toByteArray)
    ObjectUpdate(oid, objectData)


  def encode(o: PersistentState): codec.PersistentState =
    codec.PersistentState(
      promised = o.promised.map(encode),
      acceptedProposalId = o.accepted.map(encode)
    )

  def decode(m: codec.PersistentState): PersistentState =
    val promised = m.promised.map(decode)
    PersistentState(promised, m.acceptedProposalId.map(decode))


  def encode(o: TransactionRecoveryState): codec.TransactionRecoveryState =
    codec.TransactionRecoveryState(
      storeId = Some(encode(o.storeId)),
      serializedTxd = ByteString.copyFrom(o.serializedTxd.asReadOnlyBuffer()),
      objectUpdates = o.objectUpdates.map(encode),
      disposition = encodeTransactionDisposition(o.disposition),
      status = encodeTransactionStatus(o.status),
      paxosAcceptorState = Some(encode(o.paxosAcceptorState))
    )

  def decode(m: codec.TransactionRecoveryState): TransactionRecoveryState =
    val storeId = decode(m.storeId.get)
    val serializedTxd = DataBuffer(m.serializedTxd.toByteArray)
    val objectUpdates = m.objectUpdates.map(decode).toList
    val disposition = decodeTransactionDisposition(m.disposition)
    val status = decodeTransactionStatus(m.status)
    val paxosAcceptorState = decode(m.paxosAcceptorState.get)
    TransactionRecoveryState(storeId, serializedTxd, objectUpdates, disposition, status, paxosAcceptorState)


  def encode(o: StoragePoolState.StoreEntry): codec.PoolStoreEntry =
    codec.PoolStoreEntry(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      storageDeviceId = Some(encode(o.storageDeviceId))
    )

  def decode(m: codec.PoolStoreEntry): StoragePoolState.StoreEntry =
    val hostId = HostId(decodeUUID(m.hostId.get))
    val storageDeviceId = decode(m.storageDeviceId.get)
    StoragePoolState.StoreEntry(hostId, storageDeviceId)


  def encodeBackendConfig(o: BackendConfig): codec.BackendConfig = o match
    case _: RocksDBConfig => codec.BackendConfig.BACKEND_CONFIG_ROCKS_DB
    case _: FsifConfig => codec.BackendConfig.BACKEND_CONFIG_FSIF

  private def encodeFsifSegmentCount(o: BackendConfig): Int = o match
    case FsifConfig(_, segmentCount) => segmentCount
    case _: RocksDBConfig => 0

  /** @param maxSliceSize     StoragePoolState.backendMaxSliceSize, None when 0. An FSIF config's segmentPayloadSize.
    * @param fsifSegmentCount StoragePoolState.fsifSegmentCount: an FSIF config's segmentCount, 0 for other backends
    */
  def decodeBackendConfig(m: codec.BackendConfig, maxSliceSize: Option[Int], fsifSegmentCount: Int): BackendConfig =
    m match
      case codec.BackendConfig.BACKEND_CONFIG_ROCKS_DB => RocksDBConfig(maxSliceSize)
      case codec.BackendConfig.BACKEND_CONFIG_FSIF =>
        // uint32 fields: values above Int.MaxValue arrive negative
        val payload = maxSliceSize.getOrElse(0)
        if payload <= 0 || fsifSegmentCount <= 0 then
          throw new EncodingError(s"Invalid FSIF Backend Config: segmentPayloadSize $payload, " +
                                  s"segmentCount $fsifSegmentCount")
        FsifConfig(payload, fsifSegmentCount)
      case codec.BackendConfig.Unrecognized(v) => throw new EncodingError(f"Invalid Backend Config: $v")

  def encodePoolMigrationStatus(o: StoragePoolState.MigrationStatus): codec.PoolMigrationStatus = o match
    case StoragePoolState.MigrationStatus.InProgress => codec.PoolMigrationStatus.POOL_MIGRATION_STATUS_IN_PROGRESS
    case StoragePoolState.MigrationStatus.Complete   => codec.PoolMigrationStatus.POOL_MIGRATION_STATUS_COMPLETE

  def decodePoolMigrationStatus(m: codec.PoolMigrationStatus): StoragePoolState.MigrationStatus = m match
    case codec.PoolMigrationStatus.POOL_MIGRATION_STATUS_IN_PROGRESS => StoragePoolState.MigrationStatus.InProgress
    case codec.PoolMigrationStatus.POOL_MIGRATION_STATUS_COMPLETE => StoragePoolState.MigrationStatus.Complete
    case codec.PoolMigrationStatus.Unrecognized(v) => throw new EncodingError(f"Invalid PoolMigrationStatus: $v")

  def encode(o: StoragePoolState.Migration): codec.PoolMigration =
    codec.PoolMigration(
      targetSet = Some(encodeUUID(o.targetSet.uuid)),
      status = encodePoolMigrationStatus(o.status),
      taskId = Some(encodeUUID(o.taskId))
    )

  def decode(m: codec.PoolMigration): StoragePoolState.Migration =
    StoragePoolState.Migration(
      StorageDeviceSetId(decodeUUID(m.targetSet.get)),
      decodePoolMigrationStatus(m.status),
      decodeUUID(m.taskId.get))


  def encode(o: StoragePoolState): codec.StoragePoolState =
    codec.StoragePoolState(
      poolId = Some(encodeUUID(o.poolId.uuid)),
      name = o.name,
      ida = Some(encode(o.ida)),
      maxSliceSize = o.maxSliceSize.getOrElse(0),
      stores = o.stores.map(encode).toSeq,
      backendConfig = encodeBackendConfig(o.backendConfig),
      currentUsage = o.currentUsage,
      maximumStoreSize = o.maximumStoreSize,
      allocationGroups = o.allocationGroups.map(encodeUUID),
      storageDeviceSet = Some(encodeUUID(o.storageDeviceSet.uuid)),
      migration = o.migration.map(encode),
      backendMaxSliceSize = o.backendConfig.maxSliceSize.getOrElse(0),
      fsifSegmentCount = encodeFsifSegmentCount(o.backendConfig),
      isMetadataPool = o.isMetadataPool,
      poolGroup = Some(encodeUUID(o.poolGroup.uuid))
    )

  def decode(m: codec.StoragePoolState): StoragePoolState =
    val poolId = PoolId(decodeUUID(m.poolId.get))
    val name = m.name
    val ida = decode(m.ida.get)
    val maxSliceSize = if m.maxSliceSize == 0 then None else Some(m.maxSliceSize)
    val stores = m.stores.map(decode).toArray
    val backendConfig = decodeBackendConfig(m.backendConfig,
      if m.backendMaxSliceSize == 0 then None else Some(m.backendMaxSliceSize), m.fsifSegmentCount)
    val currentUsage = m.currentUsage
    val maximumStoreSize = m.maximumStoreSize
    val allocationGroups = m.allocationGroups.map(decodeUUID).toList
    val storageDeviceSet = StorageDeviceSetId(decodeUUID(m.storageDeviceSet.get))
    val poolGroup = StoragePoolGroupId(decodeUUID(m.poolGroup.get))
    val migration = m.migration.map(decode)

    StoragePoolState(poolId, name, ida, maxSliceSize, stores, backendConfig,
      storageDeviceSet, poolGroup, currentUsage, maximumStoreSize, allocationGroups, migration, m.isMetadataPool)

  def encode(o: StoragePoolGroupState): codec.StoragePoolGroupState =
    codec.StoragePoolGroupState(
      groupId = Some(encodeUUID(o.groupId.uuid)),
      name = o.name,
      purpose = o.purpose,
      ida = Some(encode(o.ida)),
      maxSliceSize = o.maxSliceSize.getOrElse(0),
      backendConfig = encodeBackendConfig(o.backendConfig),
      backendMaxSliceSize = o.backendConfig.maxSliceSize.getOrElse(0),
      fsifSegmentCount = encodeFsifSegmentCount(o.backendConfig),
      maximumStoreSize = o.maximumStoreSize,
      isMetadataPool = o.isMetadataPool,
      metadataGroup = o.metadataGroup.map(g => encodeUUID(g.uuid)),
      allocationBitmaps = o.allocationBitmaps,
      storageDeviceSet = Some(encodeUUID(o.storageDeviceSet.uuid)),
      allocationGroups = o.allocationGroups.map(g => encodeUUID(g.uuid)),
      pools = o.pools.map(p => encodeUUID(p.uuid)),
      nextSequence = o.nextSequence,
      updateTask = o.updateTask.map(encodeUUID)
    )

  def decode(m: codec.StoragePoolGroupState): StoragePoolGroupState =
    StoragePoolGroupState(
      groupId = StoragePoolGroupId(decodeUUID(m.groupId.get)),
      name = m.name,
      purpose = m.purpose,
      ida = decode(m.ida.get),
      maxSliceSize = if m.maxSliceSize == 0 then None else Some(m.maxSliceSize),
      backendConfig = decodeBackendConfig(m.backendConfig,
        if m.backendMaxSliceSize == 0 then None else Some(m.backendMaxSliceSize), m.fsifSegmentCount),
      maximumStoreSize = m.maximumStoreSize,
      isMetadataPool = m.isMetadataPool,
      metadataGroup = m.metadataGroup.map(u => AllocationGroupId(decodeUUID(u))),
      allocationBitmaps = m.allocationBitmaps,
      storageDeviceSet = StorageDeviceSetId(decodeUUID(m.storageDeviceSet.get)),
      allocationGroups = m.allocationGroups.map(u => AllocationGroupId(decodeUUID(u))).toList,
      pools = m.pools.map(u => PoolId(decodeUUID(u))).toList,
      nextSequence = m.nextSequence,
      updateTask = m.updateTask.map(decodeUUID))


  def encodeAllocationGroupMemberType(o: AllocationGroupState.MemberType): codec.AllocationGroupMemberType = o match
    case AllocationGroupState.MemberType.Pool => codec.AllocationGroupMemberType.ALLOCATION_GROUP_MEMBER_TYPE_POOL
    case AllocationGroupState.MemberType.Group => codec.AllocationGroupMemberType.ALLOCATION_GROUP_MEMBER_TYPE_GROUP

  def decodeAllocationGroupMemberType(m: codec.AllocationGroupMemberType): AllocationGroupState.MemberType = m match
    case codec.AllocationGroupMemberType.ALLOCATION_GROUP_MEMBER_TYPE_POOL => AllocationGroupState.MemberType.Pool
    case codec.AllocationGroupMemberType.ALLOCATION_GROUP_MEMBER_TYPE_GROUP => AllocationGroupState.MemberType.Group
    case codec.AllocationGroupMemberType.Unrecognized(v) => throw new EncodingError(f"Invalid AllocationGroup MemberType: $v")

  def encode(o: AllocationGroupState.Member): codec.AllocationGroupMember =
    codec.AllocationGroupMember(
      memberType = encodeAllocationGroupMemberType(o.memberType),
      uuid = Some(encodeUUID(o.uuid)),
      currentUsage = o.currentUsage,
      maximumSize = o.maximumSize
    )

  def decode(m: codec.AllocationGroupMember): AllocationGroupState.Member =
    val memberType = decodeAllocationGroupMemberType(m.memberType)
    val uuid = decodeUUID(m.uuid.get)
    AllocationGroupState.Member(memberType, uuid, m.currentUsage, m.maximumSize)

  def encodeIDAPolicy(o: IDAPolicy): codec.AllocationGroupIDAPolicy = o match
    case IDAPolicy.ExactMatch => codec.AllocationGroupIDAPolicy.ALLOCATION_GROUP_IDA_POLICY_EXACT_MATCH
    case IDAPolicy.AllowAll => codec.AllocationGroupIDAPolicy.ALLOCATION_GROUP_IDA_POLICY_ALLOW_ALL

  def decodeIDAPolicy(m: codec.AllocationGroupIDAPolicy): IDAPolicy = m match
    case codec.AllocationGroupIDAPolicy.ALLOCATION_GROUP_IDA_POLICY_EXACT_MATCH => IDAPolicy.ExactMatch
    case codec.AllocationGroupIDAPolicy.ALLOCATION_GROUP_IDA_POLICY_ALLOW_ALL => IDAPolicy.AllowAll
    case codec.AllocationGroupIDAPolicy.Unrecognized(v) => throw new EncodingError(f"Invalid AllocationGroup IDAPolicy: $v")

  def encode(o: AllocationGroupState): codec.AllocationGroupState =
    codec.AllocationGroupState(
      groupId = Some(encodeUUID(o.groupId.uuid)),
      level = o.level,
      name = o.name,
      members = o.members.map(encode),
      parentGroups = o.parentGroups.map(g => encodeUUID(g.uuid)),
      maxSliceSize = o.maxSliceSize.getOrElse(0),
      idaPolicy = encodeIDAPolicy(o.idaPolicy),
      ida = o.ida.map(encode),
      isMetadataGroup = o.isMetadataGroup,
      poolGroups = o.poolGroups.map(g => encodeUUID(g.uuid))
    )

  def decode(m: codec.AllocationGroupState): AllocationGroupState =
    val groupId = AllocationGroupId(decodeUUID(m.groupId.get))
    val level = m.level
    val name = m.name
    val members = m.members.map(decode).toList
    val parentGroups = m.parentGroups.map(u => AllocationGroupId(decodeUUID(u))).toList
    val maxSliceSize = if m.maxSliceSize == 0 then None else Some(m.maxSliceSize)
    val idaPolicy = decodeIDAPolicy(m.idaPolicy)
    new AllocationGroupState(groupId, level, name, members, parentGroups, maxSliceSize, idaPolicy, m.ida.map(decode),
      m.isMetadataGroup, m.poolGroups.map(u => StoragePoolGroupId(decodeUUID(u))).toList)

  def encode(o: StorageDeviceSetState): codec.StorageDeviceSetState =
    codec.StorageDeviceSetState(
      setId = Some(encodeUUID(o.setId.uuid)),
      level = o.level,
      name = o.name,
      parent = o.parent.map(p => encodeUUID(p.uuid)),
      memberDevices = o.memberDevices.map(d => encodeUUID(d.uuid)),
      memberSets = o.memberSets.map(s => encodeUUID(s.uuid)),
      assignedPools = o.assignedPools.map(p => encodeUUID(p.uuid)),
      pendingTransfers = o.pendingTransfers.map: (storeId, from, to) =>
        codec.PendingTransfer(
          storeId = Some(encode(storeId)),
          fromDevice = Some(encode(from)),
          toDevice = Some(encode(to))
        ),
      poolGroups = o.poolGroups.map(g => encodeUUID(g.uuid))
    )

  def decode(m: codec.StorageDeviceSetState): StorageDeviceSetState =
    val setId = StorageDeviceSetId(decodeUUID(m.setId.get))
    val parent = m.parent.map(u => StorageDeviceSetId(decodeUUID(u)))
    val memberDevices = m.memberDevices.map(u => StorageDeviceId(decodeUUID(u))).toList
    val memberSets = m.memberSets.map(u => StorageDeviceSetId(decodeUUID(u))).toList
    val assignedPools = m.assignedPools.map(u => PoolId(decodeUUID(u))).toList
    val pendingTransfers = m.pendingTransfers.map: pt =>
      (decode(pt.storeId.get), decode(pt.fromDevice.get), decode(pt.toDevice.get))
    .toList
    new StorageDeviceSetState(setId, m.name, m.level, parent, memberDevices, memberSets,
      assignedPools, pendingTransfers, m.poolGroups.map(u => StoragePoolGroupId(decodeUUID(u))).toList)

  def encode(o: (StorageDeviceSetId, KeyValueObjectPointer)): codec.ActiveRebalancingTask =
    codec.ActiveRebalancingTask(
      setId = Some(encodeUUID(o._1.uuid)),
      taskState = Some(encode(o._2: ObjectPointer))
    )

  def decodeActiveRebalancingTask(m: codec.ActiveRebalancingTask):
      (StorageDeviceSetId, KeyValueObjectPointer) =
    val setId = StorageDeviceSetId(decodeUUID(m.setId.get))
    decode(m.taskState.get) match
      case p: KeyValueObjectPointer => (setId, p)
      case other =>
        throw new IllegalArgumentException(
          s"ActiveRebalancingTask.taskState must be a KeyValueObjectPointer, got ${other.objectType}")


  def encode(o: HostState): codec.HostState =
    codec.HostState(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      name = o.name,
      address = o.address,
      dataPort = o.dataPort,
      httpPort = o.httpPort,
      storeTransferPort = o.storeTransferPort,
      storageDevices = o.storageDevices.map(encode).toSeq
    )

  def decode(m: codec.HostState): HostState =
    val hostId = HostId(decodeUUID(m.hostId.get))
    val name = m.name
    val address = m.address
    val dataPort = m.dataPort
    val httpPort = m.httpPort
    val storeTransferPort = m.storeTransferPort
    val storageDevices = m.storageDevices.map(decode).toSet

    HostState(hostId, name, address, dataPort, httpPort, storeTransferPort, storageDevices)

  // Storage Device Messages -----------------------------------------------------------------

  def encode(o: StorageDeviceId): codec.StorageDeviceId =
    codec.StorageDeviceId(deviceUuid = Some(encodeUUID(o.uuid)))

  def decode(m: codec.StorageDeviceId): StorageDeviceId =
    StorageDeviceId(decodeUUID(m.deviceUuid.get))


  def encodeStorageDeviceStatus(o: StorageDeviceState.DeviceStatus): codec.StorageDeviceStatus = o match
    case StorageDeviceState.DeviceStatus.Operational => codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_OPERATIONAL
    case StorageDeviceState.DeviceStatus.ShuttingDown => codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_SHUTTING_DOWN
    case StorageDeviceState.DeviceStatus.Shutdown => codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_SHUTDOWN
    case StorageDeviceState.DeviceStatus.Failed => codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_FAILED

  def decodeStorageDeviceStatus(m: codec.StorageDeviceStatus): StorageDeviceState.DeviceStatus = m match
    case codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_OPERATIONAL => StorageDeviceState.DeviceStatus.Operational
    case codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_SHUTTING_DOWN => StorageDeviceState.DeviceStatus.ShuttingDown
    case codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_SHUTDOWN => StorageDeviceState.DeviceStatus.Shutdown
    case codec.StorageDeviceStatus.STORAGE_DEVICE_STATUS_FAILED => StorageDeviceState.DeviceStatus.Failed
    case codec.StorageDeviceStatus.Unrecognized(v) => throw new EncodingError(f"Invalid StorageDeviceStatus: $v")

  def encodeStorageDeviceHealth(o: StorageDeviceState.HealthStatus): codec.StorageDeviceHealth = o match
    case StorageDeviceState.HealthStatus.Healthy => codec.StorageDeviceHealth.STORAGE_DEVICE_HEALTH_HEALTHY
    case StorageDeviceState.HealthStatus.Hung => codec.StorageDeviceHealth.STORAGE_DEVICE_HEALTH_HUNG

  def decodeStorageDeviceHealth(m: codec.StorageDeviceHealth): StorageDeviceState.HealthStatus = m match
    case codec.StorageDeviceHealth.STORAGE_DEVICE_HEALTH_HEALTHY => StorageDeviceState.HealthStatus.Healthy
    case codec.StorageDeviceHealth.STORAGE_DEVICE_HEALTH_HUNG => StorageDeviceState.HealthStatus.Hung
    case codec.StorageDeviceHealth.Unrecognized(v) => throw new EncodingError(f"Invalid StorageDeviceHealth: $v")

  def encodeStorageDeviceStoreStatus(o: StorageDeviceState.StoreStatus): codec.StorageDeviceStoreStatus = o match
    case StorageDeviceState.StoreStatus.Initializing => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_INITIALIZING
    case StorageDeviceState.StoreStatus.Active => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_ACTIVE
    case StorageDeviceState.StoreStatus.TransferringIn => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_TRANSFERRING_IN
    case StorageDeviceState.StoreStatus.TransferringOut => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_TRANSFERRING_OUT
    case StorageDeviceState.StoreStatus.Rebuilding => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_REBUILDING
    case StorageDeviceState.StoreStatus.Offline => codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_OFFLINE

  def decodeStorageDeviceStoreStatus(m: codec.StorageDeviceStoreStatus): StorageDeviceState.StoreStatus = m match
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_INITIALIZING => StorageDeviceState.StoreStatus.Initializing
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_ACTIVE => StorageDeviceState.StoreStatus.Active
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_TRANSFERRING_IN => StorageDeviceState.StoreStatus.TransferringIn
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_TRANSFERRING_OUT => StorageDeviceState.StoreStatus.TransferringOut
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_REBUILDING => StorageDeviceState.StoreStatus.Rebuilding
    case codec.StorageDeviceStoreStatus.STORAGE_DEVICE_STORE_STATUS_OFFLINE => StorageDeviceState.StoreStatus.Offline
    case codec.StorageDeviceStoreStatus.Unrecognized(v) => throw new EncodingError(f"Invalid StorageDeviceStoreStatus: $v")


  def encode(o: StorageDeviceState.StoreEntry): codec.StorageDeviceStoreEntry =
    codec.StorageDeviceStoreEntry(
      status = encodeStorageDeviceStoreStatus(o.status),
      transferDevice = o.transferDevice.map(encode),
      transferId = o.transferId.map(encodeUUID),
      acceptLoss = o.acceptLoss
    )

  def decode(m: codec.StorageDeviceStoreEntry): StorageDeviceState.StoreEntry =
    val status = decodeStorageDeviceStoreStatus(m.status)
    val transferDevice = m.transferDevice.map(decode)
    val transferId = m.transferId.map(decodeUUID)
    StorageDeviceState.StoreEntry(status, transferDevice, transferId, m.acceptLoss)


  def encode(o: StorageDeviceState): codec.StorageDeviceState =
    codec.StorageDeviceState(
      storageDeviceId = Some(encode(o.storageDeviceId)),
      hostId = Some(encodeUUID(o.hostId.uuid)),
      stores = o.stores.map { (storeId, storeEntry) =>
        codec.StorageDeviceStoreKeyValue(
          storeId = ByteString.copyFrom(storeId.toBytes),
          entry = Some(encode(storeEntry))
        )
      }.toSeq,
      currentUsage = o.currentUsage,
      totalSize = o.totalSize,
      storageDeviceSet = Some(encodeUUID(o.storageDeviceSet.uuid)),
      status = encodeStorageDeviceStatus(o.status),
      health = encodeStorageDeviceHealth(o.health),
      healthSince = o.healthSince.asLong,
      healthEvidence = o.healthEvidence
    )

  def decode(m: codec.StorageDeviceState): StorageDeviceState =
    val storageDeviceId = decode(m.storageDeviceId.get)
    val hostId = HostId(decodeUUID(m.hostId.get))
    val stores = m.stores.map { keyValue =>
      val storeId = StoreId(keyValue.storeId.toByteArray)
      val entry = decode(keyValue.entry.get)
      storeId -> entry
    }.toMap

    val storageDeviceSet = StorageDeviceSetId(decodeUUID(m.storageDeviceSet.get))

    new StorageDeviceState(storageDeviceId, hostId, m.currentUsage, m.totalSize, stores, storageDeviceSet,
      decodeStorageDeviceStatus(m.status), decodeStorageDeviceHealth(m.health),
      HLCTimestamp(m.healthSince), m.healthEvidence)

  def encodeSteppedDurableTaskState(step: Int, state: Map[String, Array[Byte]]): Array[Byte] =
    codec.SteppedDurableTaskState(
      step = step,
      entries = state.map { (key, value) =>
        codec.SteppedDurableTaskEntry(
          key = key,
          value = ByteString.copyFrom(value)
        )
      }.toSeq
    ).toByteArray

  def decodeSteppedDurableTaskState(data: Array[Byte]): (Int, Map[String, Array[Byte]]) =
    val m = codec.SteppedDurableTaskState.parseFrom(data)
    val step = m.step
    val state = m.entries.map { entry =>
      entry.key -> entry.value.toByteArray
    }.toMap
    (step, state)

  def encode(o: CachedStore): Array[Byte] =
    codec.NetworkCacheStore(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      timestamp = o.timestamp.asLong
    ).toByteArray

  /** The store id is carried by the cache key rather than the record */
  def decodeCachedStore(storeId: StoreId, data: Array[Byte]): CachedStore =
    val m = codec.NetworkCacheStore.parseFrom(data)
    CachedStore(storeId, HostId(decodeUUID(m.hostId.get)), HLCTimestamp(m.timestamp))

  def encode(o: CachedHost): Array[Byte] =
    codec.NetworkCacheHost(
      hostId = Some(encodeUUID(o.hostId.uuid)),
      name = o.name,
      address = o.address,
      dataPort = o.dataPort,
      httpPort = o.httpPort,
      storeTransferPort = o.storeTransferPort,
      timestamp = o.timestamp.asLong
    ).toByteArray

  def decodeCachedHost(data: Array[Byte]): CachedHost =
    val m = codec.NetworkCacheHost.parseFrom(data)
    CachedHost(HostId(decodeUUID(m.hostId.get)), m.name, m.address, m.dataPort, m.httpPort,
      m.storeTransferPort, HLCTimestamp(m.timestamp))

  def encodeHostSnapshot(hosts: List[CachedHost], scanStart: HLCTimestamp): Array[Byte] =
    codec.NetworkHostSnapshot(
      scanStart = scanStart.asLong,
      hosts = hosts.map(h => codec.NetworkCacheHost.parseFrom(encode(h)))
    ).toByteArray

  def decodeHostSnapshot(data: Array[Byte]): (List[CachedHost], HLCTimestamp) =
    val m = codec.NetworkHostSnapshot.parseFrom(data)
    (m.hosts.map(h => decodeCachedHost(h.toByteArray)).toList, HLCTimestamp(m.scanStart))

  def encodeStoreSnapshot(stores: List[CachedStore], scanStart: HLCTimestamp): Array[Byte] =
    codec.NetworkStoreSnapshot(
      scanStart = scanStart.asLong,
      stores = stores.map: s =>
        codec.NetworkSnapshotStore(
          poolId = Some(encodeUUID(s.storeId.poolId.uuid)),
          poolIndex = s.storeId.poolIndex,
          hostId = Some(encodeUUID(s.hostId.uuid)),
          timestamp = s.timestamp.asLong
        )
    ).toByteArray

  def decodeStoreSnapshot(data: Array[Byte]): (List[CachedStore], HLCTimestamp) =
    val m = codec.NetworkStoreSnapshot.parseFrom(data)
    val stores = m.stores.map: s =>
      CachedStore(StoreId(PoolId(decodeUUID(s.poolId.get)), s.poolIndex.toByte),
        HostId(decodeUUID(s.hostId.get)), HLCTimestamp(s.timestamp))
    (stores.toList, HLCTimestamp(m.scanStart))

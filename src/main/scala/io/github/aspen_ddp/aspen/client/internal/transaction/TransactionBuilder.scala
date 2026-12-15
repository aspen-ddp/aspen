package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.client.internal.allocation.{AllocationFinalizationAction, DeletionFinalizationAction}
import io.github.aspen_ddp.aspen.client.{BlindKeyValueWrite, UnprovenCarriedRevision, RefcountSerialNotAdvanced, UnpinnedTransaction, AppendNotSupported, AppendPosition, ConflictingRequirements, MultipleDataUpdatesToObject, MultipleRefcountUpdatesToObject, ObjectSizeLimitExceeded, RangeWriteBeyondEnd, RangeWriteNotSupported, RangedWrite, RangedWriteState, TransactionSizeLimitExceeded}
import io.github.aspen_ddp.aspen.common.network.ClientId
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.FullContentLock
import io.github.aspen_ddp.aspen.common.transaction.*
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp, SizeLimits}
import io.github.aspen_ddp.aspen.common.ida.{AppendableIDA, IDA, RangeEdit}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.server.store.KVObjectState

object TransactionBuilder {
  /** A transaction as built, before the pin check. Tests see it through `AspenClient.testingOnlyOnBuilt` */
  final case class Built(description: TransactionDescription,
                         kvOps: Map[ObjectId, List[KeyValueOperation]],
                         replaySafe: Boolean):
    def hasPin: Boolean = Pins.hasPin(description.requirements, kvOps)

  case class KVUpdate(
                       pointer: KeyValueObjectPointer,
                       requiredRevision: Option[ObjectRevision],
                       contentLock: Option[FullContentLock],
                       requirements: List[KeyValueUpdate.KeyRequirement],
                       operations: List[KeyValueOperation])

  /** Ranged writes to one object. `edits` carry the old bytes taken from the state when they were added */
  case class RangedUpdate(currentLength: Int, edits: List[RangeEdit], zeroFill: Boolean)

  case class TransactionData(localUpdates: List[ObjectUpdate])

  /** The guards staged on one object (TransactionBuilder.guardKeys) */
  private case class StagedGuard(pointer: KeyValueObjectPointer, within: Option[KeyOrdering],
                                 items: Map[Key, SharedKeyGuard.Item])
}

class TransactionBuilder(
                          val transactionId: TransactionId,
                          val chooseDesignatedLeader: (ObjectPointer, IDA) => Byte, // Uses peer online/offline knowledge to select designated leaders for transactions
                          val clientId: ClientId) {

  import TransactionBuilder._

  private  var requirements = List[TransactionRequirement]()

  private  var refcountUpdates = Set[ObjectPointer]()
  private  var deletingObjects = List[ObjectPointer]() // Objects whose refcount is being set to zero
  private  var updatingObjects = Set[ObjectPointer]() // Tracks UUIDs of all objects being modified
  private  var exclusiveRevisionLocks = Set[ObjectPointer]() // UUIDs of all revision-locked objects, shared or not
  private  var sharedRevisionLocks = Set[ObjectPointer]() // UUIDs of all shared-revision-locked objects
  private  var dataObjectUpdates = Map[ObjectPointer, DataBuffer]()
  private  var appendUpdates = Map[ObjectPointer, (AppendPosition, DataBuffer)]()
  private  var rangedUpdates = Map[ObjectPointer, RangedUpdate]()
  private  var keyValueUpdates = Map[KeyValueObjectPointer, KVUpdate]()
  /** Staged SharedKeyGuards, merged per object: the first pointer staged, the ordering and the items by key. Keyed by
    * object id, as every guard check matches objects: another pointer to the object (a DataObjectPointer, or one with
    * another store pointer) is the same object. Folded at build (foldKeyGuards)
    */
  private  var keyGuards = Map[ObjectId, StagedGuard]()

  private  var finalizationActions = List[SerializedFinalizationAction]()
  private  var notifyOnResolution = Set[StoreId]()
  private  var allocatingObjects = Set[ObjectPointer]()
  private  var notes = List[String]()
  private  var replaySafeFlag = false
  /** Tests use this to see every transaction this builder builds, pinned or not */
  private[aspen] var onBuilt: Option[Built => Unit] = None
  private  var addMissedUpdateTrackingFA = true
  private  val minimumTimestamp = HLCTimestamp.now

  /** Marks `pointer` as updated by this transaction. An object is updated at most once and cannot also be
    * exclusively revision-locked.
    */
  private def claimForUpdate(pointer: ObjectPointer): Unit =
    checkUpdatable(pointer)
    updatingObjects += pointer

  private def checkUpdatable(pointer: ObjectPointer): Unit =
    if updatingObjects.contains(pointer) then
      throw MultipleDataUpdatesToObject(pointer)
    if exclusiveRevisionLocks.contains(pointer) then
      throw ConflictingRequirements(pointer)

  def isEmpty: Boolean =
    requirements.isEmpty &&
      refcountUpdates.isEmpty &&
      updatingObjects.isEmpty &&
      dataObjectUpdates.isEmpty &&
      appendUpdates.isEmpty &&
      rangedUpdates.isEmpty &&
      keyValueUpdates.isEmpty &&
      keyGuards.isEmpty &&
      finalizationActions.isEmpty &&
      allocatingObjects.isEmpty

  /** `poolMaxObjectSizeMap` holds each referenced pool's derived maxObjectSize (`StoragePool.maxObjectSize`). It is
    * enforced for data object overwrites, appends, ranged writes and allocations with initial content.
    *
    * `poolMaxSliceSizeMap` holds each referenced pool's effective slice limit (`StoragePool.maxSliceSize`). It is
    * enforced, lowered to `IDA.maxKVSliceSize` as the stores lower it, for the initial content of allocated key-value
    * objects, measured exactly as the stores measure it (`KVObjectState.allocationSliceSize`), since a key-value
    * object's slice is not a simple function of its logical size. Other key-value updates are checked by the stores, since the client does not know the object's
    * current content.
    *
    * A pool missing from either map is treated as unlimited by that map.
    */
  def buildTransaction(poolIDAMap: Map[PoolId, IDA],
                      poolMaxObjectSizeMap: Map[PoolId, Option[Int]],
                      poolMaxSliceSizeMap: Map[PoolId, Option[Int]]): (TransactionDescription,
    Map[StoreId, TransactionData], HLCTimestamp) = synchronized {

    HLCTimestamp.update(minimumTimestamp)

    val startTimestamp = HLCTimestamp.now

    // Add "empty" content for any allocating objects that weren't given explicit content.
    // This is required as completely missing content is what we use to attempt to drive transactions
    // to failure during transaction recovery
    allocatingObjects.filter(!updatingObjects.contains(_)).foreach: ptr =>
      updatingObjects += ptr
      requirements  = RefcountUpdate(ptr, ObjectRefcount.Allocating, ObjectRefcount.Default) :: requirements
      ptr match
        case dptr: DataObjectPointer =>
          // The DataUpdate is what causes stores to apply the encoded content. Slicing IDAs encode
          // even empty content to non-empty slices, so without it stores would keep 0-byte slices
          dataObjectUpdates += (dptr -> DataBuffer.Empty)
          requirements = DataUpdate(dptr, ObjectRevision.Allocating, DataUpdateOperation.Overwrite) :: requirements
        case kvptr: KeyValueObjectPointer =>
          keyValueUpdates += (kvptr -> KVUpdate(kvptr, None, None, Nil, Nil))

    if keyGuards.nonEmpty then
      foldKeyGuards()

    keyValueUpdates.valuesIterator.foreach(refuseBlindWrites)
    // One pass over each update's operations: whether it deletes a key (its deletesKeys flag) and whether it carries a
    // key's revision (only those are checked against the carried-revision rule)
    val scanned = keyValueUpdates.valuesIterator.map(kvu => (kvu, scanOperations(kvu.operations))).toList
    refuseUnprovenCarries(scanned.collect { case (kvu, (_, true)) => kvu })

    // Checked here, not in setRefcount, since the object may be marked allocating after its refcount is set
    requirements.foreach:
      case ru: RefcountUpdate if !RefcountUpdate.advancesSerial(ru, allocatingObjects.map(_.id)) =>
        throw RefcountSerialNotAdvanced(ru.objectPointer, ru.requiredRefcount, ru.newRefcount)
      case _ =>

    scanned.foreach: (kvu, scan) =>
      val kv = KeyValueUpdate(kvu.pointer, kvu.requiredRevision, kvu.contentLock, kvu.requirements,
        deletesKeys = scan._1)
      requirements = kv.copy(pinned = Pins.writesCheckedKey(kv, kvu.operations)) :: requirements

    // Ensure the transaction has at least one requirement
    require(requirements.nonEmpty)

    val primaryObject = requirements.flatMap {
      case tor: TransactionObjectRequirement => Some(tor)
      case _ => None
    }.map(_.objectPointer).maxBy(ptr => poolIDAMap(ptr.poolId))

    val primaryObjectIDA = poolIDAMap(primaryObject.poolId)
    val designatedLeaderUID = chooseDesignatedLeader(primaryObject, primaryObjectIDA)
    val originatingClient = Some(clientId)

    if (addMissedUpdateTrackingFA)
      finalizationActions = MissedUpdateFinalizationAction.createSerializedFA() :: finalizationActions

    val txd = TransactionDescription(transactionId, startTimestamp, primaryObject, designatedLeaderUID,
      requirements, finalizationActions, originatingClient, notifyOnResolution.toList,
      notes, primaryObjectIDA, poolIDAMap, allocatingObjects.map(_.id), replaySafeFlag)

    val kvOps = keyValueUpdates.map((p, kvu) => p.id -> kvu.operations)
    onBuilt.foreach(_(Built(txd, kvOps, replaySafeFlag)))
    if !replaySafeFlag && !Pins.declared(requirements) then
      throw UnpinnedTransaction(transactionId, Pins.whyUnpinned(requirements, kvOps, allocatingObjects.map(_.id)))

    var updates = Map[StoreId, TransactionData]()

    def addUpdate(pointer: ObjectPointer, encoded: Array[DataBuffer]): Unit = {
      val objIDA = poolIDAMap(pointer.poolId)

      (0 until objIDA.width).foreach { poolIndex =>
        val storeId = StoreId(pointer.poolId, poolIndex.toByte)
        val lu = ObjectUpdate(pointer.id, encoded(poolIndex))

        updates.get(storeId) match {
          case None =>
            updates += (storeId -> TransactionData(List(lu)))

          case Some(td) =>
            updates += (storeId -> TransactionData(lu :: td.localUpdates))
        }
      }
    }

    /** Throws ObjectSizeLimitExceeded if `newLength` exceeds the pool's maxObjectSize, the largest length the
      * pool's IDA can represent, or the global cap (SizeLimits.MaxObjectBytes), whichever is smallest
      */
    def checkObjectSize(pointer: ObjectPointer, newLength: Long): Unit =
      val idaLimit: Long = math.min(poolIDAMap(pointer.poolId).maxObjectSize(Long.MaxValue), SizeLimits.MaxObjectBytes)
      val limit: Long = poolMaxObjectSizeMap.get(pointer.poolId).flatten match
        case Some(max) => math.min(max.toLong, idaLimit)
        case None => idaLimit
      if newLength > limit then
        throw ObjectSizeLimitExceeded(pointer, newLength, limit)

    dataObjectUpdates foreach { t =>
      val (objectPointer, buf) = t

      checkObjectSize(objectPointer, buf.size)

      addUpdate(objectPointer, poolIDAMap(objectPointer.poolId).encode(buf))
    }

    appendUpdates foreach { t =>
      val (objectPointer, (position, buf)) = t

      poolIDAMap(objectPointer.poolId) match
        case ida: (IDA & AppendableIDA) =>
          checkObjectSize(objectPointer, position.length.toLong + buf.size)
          addUpdate(objectPointer, ida.appendDeltas(position.length, buf.getByteArray).map(_.encode))
        case ida =>
          throw AppendNotSupported(objectPointer, ida)
    }

    rangedUpdates foreach { t =>
      val (objectPointer, ru) = t

      poolIDAMap(objectPointer.poolId) match
        case ida: (IDA & AppendableIDA) =>
          val sorted = ru.edits.sortBy(_.offset)
          // A write leaves a gap when it starts beyond both the current end and the end of the previous write
          val newLength = sorted.foldLeft(ru.currentLength.toLong): (end, e) =>
            if !ru.zeroFill && e.offset > end then
              throw RangeWriteBeyondEnd(objectPointer, ru.currentLength, e.offset)
            math.max(end, e.end)
          checkObjectSize(objectPointer, newLength)
          addUpdate(objectPointer, ida.rangedWriteDeltas(ru.currentLength, sorted).map(_.encode))
        case ida =>
          throw RangeWriteNotSupported(objectPointer, ida)
    }

    keyValueUpdates.valuesIterator.foreach { kvu =>
      if allocatingObjects.contains(kvu.pointer) then
        // Only the initial content of a new object is known here. Later updates are checked by the stores
        val ida = poolIDAMap(kvu.pointer.poolId)
        val maxSlice = SizeLimits.clampSliceSize(ida, poolMaxSliceSizeMap.get(kvu.pointer.poolId).flatten)
        val limit = ida.maxKVSliceSize(maxSlice)
        val sliceSize = KVObjectState.allocationSliceSize(ida, kvu.operations)
        // Same rule as the stores' RequirementsChecker.checkKVSliceSize, against the empty state of a new object
        if sliceSize > limit && sliceSize > KVObjectState.EmptyEncodedSize then
          throw ObjectSizeLimitExceeded(kvu.pointer, sliceSize, limit)
      addUpdate(kvu.pointer, KeyValueOperation.encode(kvu.operations, poolIDAMap(kvu.pointer.poolId)))
    }

    checkStoreTransactionSizes(txd, updates)

    (txd, updates, startTimestamp)
  }

  /** Throws TransactionSizeLimitExceeded for the store with the most bytes over `MaxStoreTransactionBytes` (lowest
    * StoreId on a tie), counting what the store would receive exactly as StoreAdmission does. Every store of every
    * referenced object receives the description, so a store with no object data still counts its record and the
    * description
    */
  private def checkStoreTransactionSizes(txd: TransactionDescription, updates: Map[StoreId, TransactionData]): Unit =
    val txdSize = txd.serialize().size.toLong
    val over = (txd.allDataStores ++ updates.keySet).iterator
      .map: storeId =>
        val dataSizes = updates.get(storeId).iterator.flatMap(_.localUpdates.iterator.map(_.data.size.toLong))
        storeId -> SizeLimits.storeTransactionBytes(txdSize, dataSizes)
      .filter(_._2 > SizeLimits.MaxStoreTransactionBytes)
      .toList
    if over.nonEmpty then
      val (storeId, bytes) = over.minBy((id, b) => (-b, id.poolId.uuid, id.poolIndex))
      throw TransactionSizeLimitExceeded(storeId, bytes, SizeLimits.MaxStoreTransactionBytes)

  def allReferencedPoolIds: Set[PoolId] = synchronized {
    val objectPointers = requirements.flatMap {
      case tor: TransactionObjectRequirement => Some(tor.objectPointer)
      case _ => None
    } ++ keyValueUpdates.values.map(_.pointer) ++ keyGuards.values.map(_.pointer) ++ allocatingObjects
    objectPointers.map(_.poolId).toSet
  }

  def missedUpdateTrackingEnabled: Boolean = synchronized {
    addMissedUpdateTrackingFA
  }

  def disableMissedUpdateTracking(): Unit = synchronized {
    addMissedUpdateTrackingFA = false
  }

  /** Appends data at the given position. Whether the pool's IDA supports appends is checked when the
    * transaction is built, since the IDA is not known here.
    */
  def append(position: AppendPosition, data: DataBuffer): Unit = synchronized {
    val objectPointer = position.pointer
    claimForUpdate(objectPointer)
    appendUpdates += (objectPointer -> (position, data))
    requirements  = DataUpdate(objectPointer, position.revision, DataUpdateOperation.Append) :: requirements
  }

  /** Overwrites byte ranges of the object described by `state`. The writes are validated here and the old bytes
    * under them are taken from `state`, throwing IllegalArgumentException for empty or negative writes, overlaps,
    * or a state that lacks the needed bytes. Support by the pool's IDA, the zero fill rule and the size limits
    * are checked when the transaction is built, since the pool is not known here.
    */
  def rangedWrites(state: RangedWriteState, writes: List[RangedWrite], zeroFill: Boolean): Unit = synchronized {
    val objectPointer = state.pointer
    require(writes.nonEmpty, "Ranged write requires at least one write")
    writes.foreach: w =>
      require(w.offset >= 0, s"Invalid ranged write offset ${w.offset}")
      require(w.data.length > 0, s"Empty ranged write at offset ${w.offset}")

    val sorted = writes.sortBy(_.offset)
    sorted.zip(sorted.tail).foreach: (prev, next) =>
      require(prev.end <= next.offset, s"Ranged write at ${next.offset} overlaps the write at ${prev.offset}")

    checkUpdatable(objectPointer)

    val edits = sorted.map(w => RangeEdit(w.offset, w.data, state.oldBytes(w.offset, w.data.length)))

    claimForUpdate(objectPointer)
    rangedUpdates += (objectPointer -> RangedUpdate(state.length, edits, zeroFill))
    requirements  = DataUpdate(objectPointer, state.revision, DataUpdateOperation.WriteRange) :: requirements
  }

  def overwrite(objectPointer: ObjectPointer, requiredRevision: ObjectRevision, data: DataBuffer): Unit = synchronized {
    claimForUpdate(objectPointer)
    dataObjectUpdates += (objectPointer -> data)
    requirements  = DataUpdate(objectPointer, requiredRevision, DataUpdateOperation.Overwrite) :: requirements
  }

  /** Whether `ops` delete a key, and whether they carry a key's revision (CarriedRevisions.carried) */
  private def scanOperations(ops: List[KeyValueOperation]): (Boolean, Boolean) =
    var deletes = false
    var carries = false
    ops.foreach: op =>
      if op.isInstanceOf[Delete] then deletes = true
      else if CarriedRevisions.carried(op) then carries = true
    (deletes, carries)

  /** A Delete leaves no tombstone and object-level parts carry no timestamp, so neither can be ordered against other
    * writes by the stores. Unless it is the initial content of an object this transaction allocates
    * (transaction-requirements 2.5), an update must not delete a key without a KeyRevision on it or a content lock,
    * must not change an object-level part without a required revision (only that moves the revision a repair proof
    * locks; repair-process 1.2, Q8), and must not Insert a key without a check on it: a required revision, a content
    * lock, or a key requirement that tests the key's state (`KeyValueUpdate.checkedKeys`; not `MayExist`). A required
    * revision does not cover a Delete: an Insert moves no revision, so a store that applied an Insert of the key first
    * would pass the Delete's re-check. An unconditioned Insert passes at a store that applied a later Delete of its key
    * first, and is superseded (a no-op) at one that applied a later write of it, so the two orders diverge unreported
    * (transaction-requirements R15, 9.3). Stores refuse the same writes (RequirementsChecker, BlindWrite).
    */
  private def refuseBlindWrites(kvu: KVUpdate): Unit =
    if !allocatingObjects.exists(_.id == kvu.pointer.id) then
      BlindWrites.violation(kvu.requiredRevision, kvu.contentLock, kvu.requirements, kvu.operations).foreach:
        case BlindWrites.Violation.UncheckedInsert(key) =>
          throw BlindKeyValueWrite(kvu.pointer, s"Insert of $key has no requirement that checks the key. Add " +
            s"KeyRevision, Exists or DoesNotExist on $key, a required revision or a content lock " +
            "(MayExist, WithinRange and KeyObjectRevision do not check it, nor does a requirement on another key)")
        case BlindWrites.Violation.UncheckedDelete(key) =>
          throw BlindKeyValueWrite(kvu.pointer, s"Delete of $key has neither a KeyRevision on the key nor a " +
            s"content lock. Add KeyRevision($key, <revision read>) or a content lock (a required revision, " +
            "Exists or a KeyRevision on another key is not enough)")
        case BlindWrites.Violation.UnrevisionedObjectChange(op) =>
          throw BlindKeyValueWrite(kvu.pointer, s"${op.getClass.getSimpleName} changes an object-level field " +
            "(min, max, left or right) without a required revision. Add the object's revision as read (a content " +
            "lock is not enough)")

  /** The carried-revision rule (common.transaction.CarriedRevisions), mirroring the stores (RequirementsChecker,
    * CarriedRevisionRefused): an Insert carrying a key's revision needs an update that requires a revision or
    * allocates the object, and a KeyRevision or content-lock entry stating the carried (key, revision) on another
    * object. `carrying` are the updates whose operations carry a revision; the proofs are gathered only if there are any
    */
  private def refuseUnprovenCarries(carrying: List[KVUpdate]): Unit =
    if carrying.nonEmpty then
      val proofs = CarriedRevisions.proofs(
        keyValueUpdates.values.map(kvu => (kvu.pointer.id, kvu.contentLock, kvu.requirements)))
      carrying.foreach: kvu =>
        val allocated = allocatingObjects.exists(_.id == kvu.pointer.id)
        CarriedRevisions.violation(kvu.pointer.id, kvu.requiredRevision, allocated, kvu.operations, proofs).foreach:
          case CarriedRevisions.Violation.NotRevisionMoving(key) =>
            throw UnprovenCarriedRevision(kvu.pointer, s"Insert of $key carries a revision in an update with neither " +
              "a required revision nor an allocation of the object. Add the object's revision as read")
          case CarriedRevisions.Violation.Unproven(key, revision) =>
            throw UnprovenCarriedRevision(kvu.pointer, s"Insert of $key carries revision $revision, which no " +
              s"requirement on another object states. Add KeyRevision($key, $revision) or a content lock holding it " +
              "to the update of the object the key is moved from")

  def update(
              pointer: KeyValueObjectPointer,
              requiredRevision: Option[ObjectRevision],
              contentLock: Option[FullContentLock],
              requirements: List[KeyValueUpdate.KeyRequirement],
              operations: List[KeyValueOperation]): Unit = synchronized {
    if requirements.exists(isShared) then
      refuseMisplacedSharedItems(pointer, requirements, operations)
    claimForUpdate(pointer)
    keyValueUpdates += (pointer -> KVUpdate(pointer, requiredRevision, contentLock, requirements, operations))
  }

  private def isShared(r: KeyValueUpdate.KeyRequirement): Boolean = r match
    case _: KeyValueUpdate.SharedKeyRevision | _: KeyValueUpdate.SharedDoesNotExist => true
    case _ => false

  /** The keys an Insert or Delete of `operations` writes */
  private def writtenKeys(operations: List[KeyValueOperation]): Set[Key] =
    operations.iterator.collect {
      case i: Insert => i.key
      case d: Delete => d.key
    }.toSet

  /** A shared item passed directly in `update` must name a key the operations do not write and that no other
    * requirement of the update names (WithinRange excepted), once (DescriptionValidator, GuardedKeyWritten)
    */
  private def refuseMisplacedSharedItems(pointer: KeyValueObjectPointer,
                                         requirements: List[KeyValueUpdate.KeyRequirement],
                                         operations: List[KeyValueOperation]): Unit =
    val (shared, others) = requirements.partition(isShared)
    val sharedKeys = shared.map(_.key)
    val otherKeys = others.iterator.filterNot(_.isInstanceOf[KeyValueUpdate.WithinRange]).map(_.key).toSet
    val written = writtenKeys(operations)
    if sharedKeys.distinct.size != sharedKeys.size ||
      sharedKeys.exists(k => otherKeys.contains(k) || written.contains(k)) then
      throw ConflictingRequirements(pointer)

  /** Holds `items` on keys of `pointer` without locking the object or the keys' slots (SharedKeyGuard). Merged with
    * the object's other guards, and folded into its KeyValue update if it has one, when the transaction is built.
    * Throws ConflictingRequirements at once if the object is locked, has its version changed, or is allocated by this
    * transaction, or if `within` or an item contradicts what is already staged for the object. A refcount change of
    * the object is checked at build (foldKeyGuards).
    * An empty `items` stages nothing.
    */
  def guardKeys(pointer: KeyValueObjectPointer, within: Option[KeyOrdering],
                items: List[SharedKeyGuard.Item]): Unit = synchronized {
    if items.nonEmpty then
      val id = pointer.id
      if exclusiveRevisionLocks.exists(_.id == id) || allocatingObjects.exists(_.id == id) ||
        (updatingObjects.exists(_.id == id) && !keyValueUpdates.keysIterator.exists(_.id == id)) then
        throw ConflictingRequirements(pointer)
      val staged = keyGuards.get(id) match
        case Some(g) =>
          if g.within != within then throw ConflictingRequirements(pointer)
          g
        case None => StagedGuard(pointer, within, Map())
      val all = items.foldLeft(staged.items): (m, item) =>
        m.get(item.key) match
          case Some(existing) if existing != item => throw ConflictingRequirements(pointer)
          case _ => m + (item.key -> item)
      keyGuards += (id -> staged.copy(items = all))
  }

  /** Throws ConflictingRequirements if `pointer` is guarded: a guard sits beside no other lock or change of its
    * object but a KeyValue update, into which it folds (a refcount change is checked at build, foldKeyGuards)
    */
  private def refuseGuarded(pointer: ObjectPointer): Unit =
    if keyGuards.contains(pointer.id) then
      throw ConflictingRequirements(pointer)

  /** Folds the staged guards (design 2026-12-11-shared-key-guard, Client API). A guard on an object the transaction
    * updates becomes part of that update, so refuseBlindWrites and the pin flag see the result:
    *  - under a content lock, each item must agree with the lock's list (present at its revision, or absent from
    *    it), and is then dropped: the lock checks the exact content;
    *  - otherwise an item on a key the update checks must agree with that requirement: `KeyRevision(k, r)` covers
    *    `Present(k, r)` and `DoesNotExist(k)` covers `Absent(k)` (identical shared items too); `Exists`/`MayExist`
    *    are upgraded to `KeyRevision(k, r)` (present) or `DoesNotExist(k)` (absent); any other pairing conflicts;
    *  - an item on a key the update does not check becomes `SharedKeyRevision`/`SharedDoesNotExist`, refused if the
    *    operations write the key;
    *  - with `within`, every item not under a content lock adds `WithinRange(k, ordering)` unless the update has it.
    * Every other guarded object gets one SharedKeyGuard.
    *
    * A guard beside a refcount change of its object (a TKVL join deleting a node) is allowed only when it folds away
    * entirely into a content-locked update of the object, as the join's update of the absorbed node is: the lock then
    * checks every item, and nothing of the guard remains beside the refcount change. Checked here, not in
    * `setRefcount`/`guardKeys`, since the update may be staged after either.
    */
  private def foldKeyGuards(): Unit =
    // Objects are matched by id (keyGuards)
    val kvUpdates = keyValueUpdates.valuesIterator.map(kvu => kvu.pointer.id -> kvu).toMap
    val allocating = allocatingObjects.map(_.id)
    val refcounted = refcountUpdates.map(_.id)
    val updated = updatingObjects.map(_.id)
    keyGuards.foreach: (id, guard) =>
      val StagedGuard(pointer, within, items) = guard
      val kvUpdate = kvUpdates.get(id)
      if allocating.contains(id) then
        throw ConflictingRequirements(pointer)
      if refcounted.contains(id) && !kvUpdate.exists(_.contentLock.isDefined) then
        throw ConflictingRequirements(pointer)
      // Updated otherwise than by a KeyValue update (a DataObject write through another pointer to the object)
      if updated.contains(id) && kvUpdate.isEmpty then
        throw ConflictingRequirements(pointer)
      kvUpdate match
        case None =>
          requirements = SharedKeyGuard(pointer, within, items.valuesIterator.toList) :: requirements
        case Some(kvu) =>
          kvu.contentLock match
            case Some(lock) =>
              val locked = lock.fullContents.iterator.map(kr => kr.key -> kr.revision).toMap
              items.valuesIterator.foreach:
                case SharedKeyGuard.Item.Present(k, r) if locked.get(k).contains(r) =>
                case SharedKeyGuard.Item.Absent(k) if !locked.contains(k) =>
                case _ => throw ConflictingRequirements(pointer)
            case None =>
              keyValueUpdates += (kvu.pointer -> kvu.copy(requirements = foldInto(kvu, within, items.values)))

  /** The update's requirements with `items` folded in (foldKeyGuards). The update's requirements are indexed by key
    * once, so the fold is linear in items plus requirements
    */
  private def foldInto(kvu: KVUpdate, within: Option[KeyOrdering],
                       items: Iterable[SharedKeyGuard.Item]): List[KeyValueUpdate.KeyRequirement] =
    import KeyValueUpdate.*
    def upgradable(r: KeyRequirement): Boolean = r.isInstanceOf[Exists] || r.isInstanceOf[MayExist]
    val written = writtenKeys(kvu.operations)
    val onKeys = kvu.requirements.filterNot(_.isInstanceOf[WithinRange]).groupBy(_.key)
    val ranges = kvu.requirements.iterator.collect { case w: WithinRange => w }.toSet
    // Keys whose Exists/MayExist are upgraded: to the item's requirement, or dropped beside a covering requirement
    var upgrades = Map[Key, Option[KeyRequirement]]()
    val added = List.newBuilder[KeyRequirement]
    items.foreach: item =>
      val k = item.key
      val stated: KeyRequirement = item match
        case SharedKeyGuard.Item.Present(_, r) => KeyRevision(k, r)
        case SharedKeyGuard.Item.Absent(_) => DoesNotExist(k)
      onKeys.get(k) match
        case None =>
          if written.contains(k) then
            throw ConflictingRequirements(kvu.pointer)
          added += (item match
            case SharedKeyGuard.Item.Present(_, r) => SharedKeyRevision(k, r)
            case SharedKeyGuard.Item.Absent(_) => SharedDoesNotExist(k))
        case Some(onKey) =>
          val agrees = onKey.forall: r =>
            (r, item) match
              case (_, _) if r == stated => true
              case (SharedKeyRevision(_, rr), SharedKeyGuard.Item.Present(_, ir)) => rr == ir
              case (SharedDoesNotExist(_), SharedKeyGuard.Item.Absent(_)) => true
              case (Exists(_), SharedKeyGuard.Item.Present(_, _)) => true
              case (MayExist(_), _) => true
              case _ => false
          if !agrees then
            throw ConflictingRequirements(kvu.pointer)
          // A covering requirement stays as it is
          if onKey.exists(upgradable) then
            upgrades += k -> (if onKey.forall(upgradable) then Some(stated) else None)
      within.foreach: ordering =>
        val wr = WithinRange(k, ordering)
        if !ranges.contains(wr) then
          added += wr
    // Upgrade Exists/MayExist in place, once per key
    val base =
      if upgrades.isEmpty then kvu.requirements
      else
        var emitted = Set[Key]()
        kvu.requirements.flatMap: r =>
          upgrades.get(r.key) match
            case Some(replacement) if upgradable(r) =>
              if emitted.contains(r.key) then None
              else
                emitted += r.key
                replacement
            case _ => Some(r)
    base ++ added.result()

  def setRefcount(objectPointer: ObjectPointer, requiredRefcount: ObjectRefcount, refcount: ObjectRefcount): Unit = synchronized {
    // A guard of the object is checked at build (foldKeyGuards): it may fold away into a content-locked update
    if (refcountUpdates.contains(objectPointer))
      throw MultipleRefcountUpdatesToObject(objectPointer)

    refcountUpdates += objectPointer
    requirements  = RefcountUpdate(objectPointer, requiredRefcount, refcount) :: requirements

    if (refcount.count == 0) {
      deletingObjects = objectPointer :: deletingObjects
      finalizationActions = DeletionFinalizationAction.createSerializedFA(objectPointer) :: finalizationActions
    }
  }

  /** Objects whose refcount this transaction sets to zero, in the order they were added */
  def deletedObjects: List[ObjectPointer] = synchronized { deletingObjects.reverse }

  def updates(pointer: ObjectPointer): Boolean = synchronized { updatingObjects.contains(pointer) }

  def bumpVersion(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit = synchronized {
    refuseGuarded(objectPointer)
    claimForUpdate(objectPointer)
    requirements = VersionBump(objectPointer, requiredRevision) :: requirements
  }

  def exclusiveLockRevision(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit = synchronized {
    refuseGuarded(objectPointer)
    if (updatingObjects.contains(objectPointer) || sharedRevisionLocks.contains(objectPointer))
      throw ConflictingRequirements(objectPointer)

    exclusiveRevisionLocks += objectPointer
    requirements = ExclusiveRevisionLock(objectPointer, requiredRevision) :: requirements
  }

  def sharedLockRevision(objectPointer: ObjectPointer, requiredRevision: ObjectRevision): Unit = synchronized {
    refuseGuarded(objectPointer)
    if updatingObjects.contains(objectPointer) || exclusiveRevisionLocks.contains(objectPointer) then
      throw ConflictingRequirements(objectPointer)

    exclusiveRevisionLocks += objectPointer
    sharedRevisionLocks += objectPointer
    requirements = SharedRevisionLock(objectPointer, requiredRevision) :: requirements
  }

  def ensureHappensAfter(timestamp: HLCTimestamp): Unit = HLCTimestamp.update(timestamp)

  def timestamp(): HLCTimestamp = synchronized { minimumTimestamp }

  def addFinalizationAction(finalizationActionId: FinalizationActionId, serializedContent: Array[Byte]): Unit = synchronized {
    finalizationActions = SerializedFinalizationAction(finalizationActionId, serializedContent) :: finalizationActions
  }

  def addFinalizationAction(finalizationActionId: FinalizationActionId): Unit = synchronized {
    finalizationActions = SerializedFinalizationAction(finalizationActionId, new Array[Byte](0)) :: finalizationActions
  }

  /** Also adds the object's AllocationFinalizationAction, so no allocation is built without the action that records
    * it in its pool's AllocationTree: the tree is what repair and rebuild find objects by (rebuild-process 7)
    */
  def addAllocatingObject(objectPtr: ObjectPointer): Unit = synchronized {
    if !allocatingObjects.contains(objectPtr) then
      allocatingObjects += objectPtr
      addFinalizationAction(FinalizationActionId(AllocationFinalizationAction.typeUUID), objectPtr.toArray)
  }

  /** Objects this transaction allocates */
  def allocatedObjects: Set[ObjectPointer] = synchronized { allocatingObjects }

  def addNotifyOnResolution(storesToNotify: Set[StoreId]): Unit = synchronized {
    notifyOnResolution = notifyOnResolution ++ storesToNotify
  }

  def note(note: String): Unit = synchronized {
    notes = note :: notes
  }

  def replaySafe(reason: String): Unit = synchronized {
    replaySafeFlag = true
    note(s"replay-safe: $reason")
  }
}
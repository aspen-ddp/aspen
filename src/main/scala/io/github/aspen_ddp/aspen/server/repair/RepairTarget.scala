package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.ObjectState as ClientObjectState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.StorageDeviceId
import io.github.aspen_ddp.aspen.common.objects.{ObjectId, ObjectPointer}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.{ReconcileResult, RepairSnapshot}

import scala.concurrent.{Future, Promise}

/** Completes a repair operation aimed at a store this host no longer holds.
  *
  * Failing rather than succeeding is deliberate: the store still exists, it just belongs to
  * another host now, so the errorTree entry must survive for that host's sweep to find.
  */
case class StoreNotHosted(storeId: StoreId)
  extends Exception(s"Store $storeId is not hosted here")

/** The operations the repair service needs from a Host.
  *
  * Host is a large class with an event loop and a device-discovery constructor. Depending on
  * this trait instead lets StoreRepairer and RepairService be tested against a recording fake.
  */
trait RepairTarget:

  /** Stores this host currently owns and can write to. Excludes offline stores, stores being
    * rebuilt (already having everything read) and stores transferring out (about to stop being
    * ours).
    */
  def repairableStoreIds: List[StoreId]

  /** O(1) per-entry counterpart to `repairableStoreIds`: whether the given store is currently
    * repairable on this host. Must agree with `repairableStoreIds.contains(storeId)` exactly.
    */
  def isRepairable(storeId: StoreId): Boolean

  /** Whether the store holds transaction `txid` live (recovered or active), or may once the CRL state it is loading
    * is recovered. A UnackedCommits entry for such a transaction is skipped: the store's Tx applies it, and a
    * recovered commit vote may have yet to look the entry up. True for a store not loaded at that instant: it may be
    * served again, and hold the transaction, before the scan acts on the entry. Callable from any thread: it reads
    * `@volatile` snapshots, as `Host.hasTransactions` does
    */
  def holdsTransaction(storeId: StoreId, txid: TransactionId): Boolean

  /** Whether the store, as loaded now or after any later load, may still join a transaction started at `start`: it
    * started within the transaction horizon, so a replayed prepare may yet create a Tx for it there. The UnackedCommits
    * or ErrorTree entry of such a transaction stays for a later pass: a Tx created after the scan's `holdsTransaction`
    * check could apply the transaction late, after the entry's reconcile, and nothing would record it once the entry
    * was deleted (repair-process 5.4). Once false it stays false, and no new Tx for the transaction can appear. That
    * the store refuses the transaction now, or is not loaded, is not enough: a later load may have a lower floor
    * (Frontend.loadFloorMillis). Callable from any thread. False by default (test targets)
    */
  def mayJoinTransaction(storeId: StoreId, start: HLCTimestamp): Boolean = false

  /** The storage device the store is loaded from on this host, None when it is not loaded here (and by default, for
    * test targets). The repair fence: a scan runs only while the pool's entry names both this host and this device,
    * so a copy left on another device of the same host never consumes the current copy's entries. Callable from any
    * thread
    */
  def localDevice(storeId: StoreId): Option[StorageDeviceId] = None

  /** The store as it is loaded now, None if it is not. Another object each time the store is loaded, to be compared by
    * reference: what was found out about an earlier one no longer holds, as the store may have been away since.
    * Callable from any thread. One constant object by default (test targets)
    */
  def loadedInstance(storeId: StoreId): Option[AnyRef] = Some(RepairTarget.OnlyInstance)

  /** Whether the store was rebuilt and its inherited-growth scan (StoreRepairer.inheritedGrowthScan) has yet to
    * succeed. Until then marks of what the store may lack can be missing. Callable from any thread
    */
  def awaitsGrowthScan(storeId: StoreId): Boolean = false

  /** Records the store's copy of the object, the first step of a repair (`Reconcile`). Completes `p` with
    * Failure(StoreNotHosted) if the store has left this host.
    */
  def snapshot(storeId: StoreId, pointer: ObjectPointer, p: Promise[RepairSnapshot]): Unit

  /** Makes the store's copy agree with `read`, a full read taken after `snapshot`, deferring what `read.readLocks`
    * reports locked and leaving alone anything changed since `snapshot`. Completes `p` with what was left undone, or
    * with Failure(StoreNotHosted) if the store has left this host.
    */
  def reconcile(storeId: StoreId, snapshot: RepairSnapshot, read: ClientObjectState, p: Promise[ReconcileResult]): Unit

  /** Deletes the store's copy of an object that is gone from the rest of the system. An empty
    * `storePointer` means "delete by ObjectId alone". Completes `completion` with
    * Failure(StoreNotHosted) if the store has left this host.
    */
  def repairDelete(storeId: StoreId, objectId: ObjectId,
                   storePointer: Array[Byte], completion: Promise[Unit]): Unit

object RepairTarget:
  /** What a target whose stores are never loaded again gives for each */
  private val OnlyInstance: AnyRef = new Object

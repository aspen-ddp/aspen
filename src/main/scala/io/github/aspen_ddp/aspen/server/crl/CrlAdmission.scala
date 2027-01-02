package io.github.aspen_ddp.aspen.server.crl

import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.common.metadata.fixed_ids
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.annotation.tailrec

/** Backpressure for one device's CRL, shared by the device's stores (each on its own executor, so it is thread-safe).
  *
  * A store admits a prepare for a transaction it has not seen only while the bytes admitted on the device are below
  * `limitBytes` (`CrashRecoveryLog.admissionLimitBytes`), and drops it otherwise: the client retransmits, and that
  * stall is the slowdown. Admitted bytes are released when the transaction's CRL entry is deleted, or when the store
  * forgets a transaction that never reached the CRL. A store that closes, or is replaced by a reload, leaves its
  * entries live in the CRL unless its closer takes them out, so its bytes stay counted, retained for it (`retain`)
  * until they leave the CRL with all of the store's entries (`releaseRetained`: a transfer out's extraction, a
  * dropStore; a leftover drop releases only the charge it saw when issued, if unchanged) or the store loads again and, having counted its recovered transactions afresh, releases them (a swap,
  * never a gap: crash-recovery-log 6.1, A2). The check is against the total before the admission, so one transaction
  * may cross the limit: the limit leaves headroom for that.
  *
  * A transaction is counted for its description, its object data (each object once; data arriving after the
  * transaction was admitted is checked against the lane as a new transaction is, A1) and the CRL's static record of
  * it (`TxOverheadBytes`, `ObjectUpdateOverheadBytes`). Transactions recovered at store load are counted the same
  * way, charged without a limit check (the CRL already holds them), so repeated restarts under load cannot stack
  * uncounted live bytes. A crl_save.log state is charged before it is saved, checked against the limit plus one
  * transaction (`tryChargeLoaded`, A3). An accepted gap: a retransmitted prepare arriving past the mark while the
  * store awaits its crl_save.log state is dropped until recovery recreates the transaction.
  *
  * Lanes (cross-document-review 3, CRL admission lanes): a new transaction is admitted only below its receiving store's
  * tier's ceiling (`AdmissionTier`): 3/4 of the limit for data pools, 7/8 for metadata pools, the whole limit for the
  * bootstrap pool. Marker batches and allocation tree removals depend only upward: a data transaction's write trees in
  * a metadata pool, a metadata transaction's in the bootstrap pool, and a bootstrap transaction's marker about the
  * bootstrap pool tracks no missed updates (MissedUpdateFinalizationAction.limitTracking). So lower-tier load on a
  * shared device never takes the headroom a higher tier's finalization needs. The tier is the receiving store's own
  * pool's, so nothing in the description is trusted for it.
  *
  * Allocation tree inserts depend on their own tier too: they lock the new objects in their own pool, whose lane the
  * allocations waiting for them may have filled. So a transaction that only locks objects at a store (`lockOnly`) is
  * admitted there up to a higher ceiling, halfway to the next tier's: 13/16 of the limit for data pools, 15/16 for
  * metadata pools. What an insert writes, the tree, is a tier up.
  *
  * Residual: finalizers that need their own tier can stall if that tier's traffic fills its lane on more devices than
  * the pool's write threshold leaves spare. They are the TKVL split, join and tail removal. The bootstrap pool has no
  * tier above and holds its own allocation tree, so there it is all of them. An allocation tree insert can still stall
  * if lock-only transactions fill the room above the lane while they wait for such finalizers themselves, as ones that
  * lock in one pool and allocate in another of the same tier on the same device do. If committed transactions that wait
  * for such finalizers fill the lane by themselves and the CRL is at its growth cap, nothing drains the lane, and a
  * restart counts them again. Only a higher cap (`crl-max-streams`) helps.
  */
final class CrlAdmission(initialLimitBytes: Long):
  private val total = new AtomicLong(0)
  // Raised by the CRL thread when the CRL grows, read by every store executor: an AtomicLong that only increases
  private val limit = new AtomicLong(initialLimitBytes)

  /** The current admission limit */
  def limitBytes: Long = limit.get

  /** Raises the limit to `bytes`; a lower value is ignored, so a late or repeated notification cannot shrink it */
  def raiseLimit(bytes: Long): Unit =
    limit.accumulateAndGet(bytes, math.max(_, _))

  /** The total below which a new transaction of `tier` is admitted
    *
    * @param lockOnly the transaction only locks objects at the store */
  def ceiling(tier: AdmissionTier, lockOnly: Boolean = false): Long =
    val l = limitBytes
    val reserved = if lockOnly then tier.lockOnlyReserve else tier.reserve
    l - reserved * (l / AdmissionTier.Parts)

  /** Admits `bytes` if the total admitted is below the ceiling of `tier` */
  @tailrec
  def tryAdmit(bytes: Long, tier: AdmissionTier = AdmissionTier.Bootstrap, lockOnly: Boolean = false): Boolean =
    val current = total.get
    if current >= ceiling(tier, lockOnly) then
      false
    else if total.compareAndSet(current, current + bytes) then
      true
    else
      tryAdmit(bytes, tier, lockOnly)

  /** Adds `bytes` whatever the total: for what the CRL already holds (recovered state) and applied stubs, which
    * must not be dropped */
  def charge(bytes: Long): Unit = total.addAndGet(bytes)

  /** Whether the total is at or past the ceiling of `tier`, so no new transaction of that tier is admitted */
  def full(tier: AdmissionTier = AdmissionTier.Bootstrap, lockOnly: Boolean = false): Boolean =
    total.get >= ceiling(tier, lockOnly)

  def release(bytes: Long): Unit = total.addAndGet(-bytes)

  // What closed stores' live entries are counted for, by store. Every change replaces the value with a new
  // CrlAdmission.Retained, so a value read earlier identifies the charge as it was then (releaseRetained(storeId, charge))
  private val retained = new ConcurrentHashMap[StoreId, CrlAdmission.Retained]()

  /** Keeps `bytes`, which a closing store of the device was admitted for, counted until releaseRetained */
  def retain(storeId: StoreId, bytes: Long): Unit =
    if bytes > 0 then
      retained.merge(storeId, new CrlAdmission.Retained(bytes), (a, b) => new CrlAdmission.Retained(a.bytes + b.bytes))

  /** Releases what `storeId` was retained for: its entries have left the CRL, or it is loaded again. Idempotent */
  def releaseRetained(storeId: StoreId): Unit =
    val charge = retained.remove(storeId)
    if charge != null then
      total.addAndGet(-charge.bytes)

  /** What is retained for `storeId` now, to release later only if it is still that (releaseRetained(storeId, charge)) */
  def retainedCharge(storeId: StoreId): Option[CrlAdmission.Retained] = Option(retained.get(storeId))

  /** Releases `charge`, read from retainedCharge, only if it is still what `storeId` is retained for: nothing was
    * retained or released for the store since. For a release that covers only the records counted when `charge` was
    * read (DeviceReconciler.dropLeftoverCrlState: a store landing during the drop charges records the drop does not
    * remove). Whatever changed the charge since releases all of it in turn: a load's recovery, a failed load's drop, an
    * extraction or a copy's release */
  def releaseRetained(storeId: StoreId, charge: CrlAdmission.Retained): Unit =
    if retained.remove(storeId, charge) then
      total.addAndGet(-charge.bytes)

  /** Charges `bytes`, which `storeId`'s entries hold in the CRL, without a check and retained for it: the device's
    * CRL is opened holding them, whether or not the store loads (crash-recovery-log 6, admission) */
  def chargeRetained(storeId: StoreId, bytes: Long): Unit =
    if bytes > 0 then
      charge(bytes)
      retain(storeId, bytes)

  /** Charges `bytes`, the state of `storeId`'s crl_save.log about to be saved in the CRL, retained for the store, if
    * the total with them stays at most `limitBytes + slack` (crash-recovery-log 6.1, A3; the caller passes the CRL's
    * per-transaction bound). What is already retained for the store is left out of that total: the CRL can hold for a
    * store with a save file records of that file (an extraction or a load interrupted by a crash), which the load
    * saves again in place, so the two charges count the same records until the store's recovery releases what
    * is retained (A2). It can also hold entries an earlier tenancy of the store on this device left
    * (StoreLoader.awaitCrlLoad); the load drops them durably before it saves the file, so leaving them out is sound
    * too. Those are read once, on the control thread. For a load replacing a loaded store they may
    * include that store's live admissions (StoreRouter.install's retainAdmissions, if it ran before the read), which
    * are left out of the check too; a retain landing after the read only makes it stricter. One compare-and-set, as
    * tryAdmit: no admission between the check and the charge */
  def tryChargeLoaded(storeId: StoreId, bytes: Long, slack: Long): Boolean =
    val l = limitBytes
    val max = if l > Long.MaxValue - slack then Long.MaxValue else l + slack
    val own = retainedBytes(storeId)
    @tailrec
    def attempt(): Boolean =
      val current = total.get
      if current - own > max - bytes then
        false
      else if total.compareAndSet(current, current + bytes) then
        true
      else
        attempt()
    val charged = attempt()
    if charged then
      retain(storeId, bytes)
    charged

  /** What `storeId` is retained for */
  def retainedBytes(storeId: StoreId): Long = Option(retained.get(storeId)).map(_.bytes).getOrElse(0L)

  def admittedBytes: Long = total.get

/** Which admission lane a store's new transactions use, by the store's pool (CrlAdmission). The ceiling is
  * `limit - reserve * (limit / Parts)`, computed without overflow for any limit.
  *
  * @param reserve         the sixteenths of the limit kept from the tier's transactions
  * @param lockOnlyReserve those kept from its transactions that only lock objects at the store
  */
enum AdmissionTier(val reserve: Long, val lockOnlyReserve: Long):
  /** Ordinary pools: 3/4 of the limit, 13/16 for lock-only transactions */
  case Data extends AdmissionTier(4, 3)
  /** Metadata pools (their trees hold data pools' ErrorTree, UnackedCommits and AllocationTree): 7/8 of the limit,
    * 15/16 for lock-only transactions */
  case Metadata extends AdmissionTier(2, 1)
  /** The bootstrap pool: the whole limit */
  case Bootstrap extends AdmissionTier(0, 0)

object AdmissionTier:
  /** What the reserves are counted in: parts of the limit */
  val Parts: Long = 16

  /** The tier of a pool's stores */
  def forPool(poolId: PoolId, isMetadataPool: Boolean): AdmissionTier =
    if poolId == fixed_ids.BootstrapPoolId then
      Bootstrap
    else if isMetadataPool then
      Metadata
    else
      Data

object CrlAdmission:
  /** A store's retained charge at one moment. Compared by identity, never by value: each retain or release replaces it */
  final class Retained private[CrlAdmission] (val bytes: Long)

  /** See `SizeLimits.TxOverheadBytes` */
  val TxOverheadBytes: Long = SizeLimits.TxOverheadBytes

  /** SimpleCRL's record of an applied stub (Stub.StaticSize): its TxId 33 and start timestamp 8. Charged without
    * a check, so stubs are never dropped or held back, but count toward the evacuation budget new prepares are
    * admitted against */
  val AppliedStubBytes: Long = 41

  /** See `SizeLimits.ObjectUpdateOverheadBytes` */
  val ObjectUpdateOverheadBytes: Long = SizeLimits.ObjectUpdateOverheadBytes

  /** What an object update's data costs the CRL */
  def objectUpdateBytes(dataSize: Long): Long = SizeLimits.objectUpdateBytes(dataSize)

  /** What a transaction state the CRL holds is counted for: its record, description and object data */
  def recoveredBytes(trs: TransactionRecoveryState): Long =
    SizeLimits.storeTransactionBytes(trs.serializedTxd.size, trs.objectUpdates.iterator.map(_.data.size.toLong))

  /** What a store's state in the CRL is counted for: its transaction states and its applied stubs */
  def recoveredBytes(state: StoreRecoveryState): Long =
    state.transactions.iterator.map(recoveredBytes).sum + state.appliedStubs.size * AppliedStubBytes

  /** Admits everything: for tests and stores with no device */
  def Unlimited: CrlAdmission = new CrlAdmission(Long.MaxValue)

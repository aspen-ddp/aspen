package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.metadata.StoragePoolState
import io.github.aspen_ddp.aspen.common.pool.PoolId

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Duration, MINUTES, SECONDS}

/** Pool-scoped repair timing.
  *
  * Timing belongs to the pool rather than the host because staleness risk is a property of the
  * pool's IDA: how many slices it can lose before data is unrecoverable. The host-scoped
  * companion to this record is HostRepairLimits, which bounds load instead.
  *
  * @param scanIntervalFloor            fastest a single store is scanned
  * @param scanIntervalCap              slowest a single store is scanned, reached by repeated
  *                                     doubling after clean scans
  * @param minErrorEntryAgeForDeletion  how long an errorTree or UnackedCommits entry must sit before its
  *                                     object's absence from the allocationTree leads to a read
  *                                     of the object (StoreRepairer.repairAbsent). Absence alone
  *                                     never deletes: only a read failing
  *                                     InvalidObject.provesDeletion drops the slice
  * @param proofAfterDeferrals          passes since its last complete pass (stale passes neither count nor reset
  *                                     it) a repair entry's object may have parts deferred by a lock before the
  *                                     scan proves them with a transaction instead of waiting for the
  *                                     lock to clear (RepairProofs)
  * @param bootstrapSweepInterval       how often a store of the bootstrap pool sweeps its copies of the bootstrap
  *                                     pool's own tree nodes (StoreRepairer.sweepBootstrapTrees), independent of
  *                                     its scan back-off. Writes to those nodes run untracked, so the sweep is the
  *                                     only thing that heals a missed one, and this bounds how long it stays
  *                                     unhealed. Read only from the bootstrap pool's policy; like the floor, a value
  *                                     below RepairService.TickPeriod acts as the tick
  */
case class RepairPolicy(scanIntervalFloor: Duration,
                        scanIntervalCap: Duration,
                        minErrorEntryAgeForDeletion: Duration,
                        proofAfterDeferrals: Int = RepairPolicy.DefaultProofAfterDeferrals,
                        bootstrapSweepInterval: Duration = RepairPolicy.DefaultBootstrapSweepInterval):

  def encode(): Array[Byte] = codec.RepairPolicy(
    scanIntervalFloorSeconds = scanIntervalFloor.toSeconds.toInt,
    scanIntervalCapSeconds = scanIntervalCap.toSeconds.toInt,
    minErrorEntryAgeForDeletionSeconds = minErrorEntryAgeForDeletion.toSeconds.toInt,
    proofAfterDeferrals = proofAfterDeferrals,
    bootstrapSweepIntervalSeconds = bootstrapSweepInterval.toSeconds.toInt
  ).toByteArray

object RepairPolicy:

  /** About 5 minutes of deferral at the 30 s scan floor, while the store's entries fit in one scan: a scan passes over
    * an entry once a lap (Lap)
    */
  val DefaultProofAfterDeferrals: Int = 10

  /** One walk of the bootstrap pool's small trees per minute per bootstrap store bounds a missed untracked write's
    * staleness window (repair-process 10.1)
    */
  val DefaultBootstrapSweepInterval: Duration = Duration(60, SECONDS)

  val Default: RepairPolicy = RepairPolicy(
    scanIntervalFloor = Duration(30, SECONDS),
    scanIntervalCap = Duration(15, MINUTES),
    minErrorEntryAgeForDeletion = Duration(60, SECONDS))

  /** proto3 scalars read as zero when the field was never written, which is also how a record
    * written by an older version looks after a field is added. Zero therefore means "unset" and
    * yields the default rather than an interval of zero, which would busy-loop the sweep.
    */
  def decode(bytes: Array[Byte]): RepairPolicy =
    val m = codec.RepairPolicy.parseFrom(bytes)

    def seconds(value: Int, dflt: Duration): Duration =
      if value <= 0 then dflt else Duration(value, SECONDS)

    RepairPolicy(
      seconds(m.scanIntervalFloorSeconds, Default.scanIntervalFloor),
      seconds(m.scanIntervalCapSeconds, Default.scanIntervalCap),
      seconds(m.minErrorEntryAgeForDeletionSeconds, Default.minErrorEntryAgeForDeletion),
      if m.proofAfterDeferrals <= 0 then Default.proofAfterDeferrals else m.proofAfterDeferrals,
      seconds(m.bootstrapSweepIntervalSeconds, Default.bootstrapSweepInterval))

  /** Reads the pool's policy. An absent key yields Default -- no pool has this key today and
    * nothing is required to write one, so repair works with zero administration. A failed read
    * fails this future; RepairService is what decides to fall back, since only it knows the
    * last-known-good value.
    */
  def read(client: AspenClient, poolId: PoolId)(using ec: ExecutionContext): Future[RepairPolicy] =
    for
      ptr <- client.getStoragePoolPointer(poolId)
      kvos <- client.read(ptr, "repair policy")
    yield
      kvos.contents.get(StoragePoolState.RepairPolicyKey) match
        case Some(vs) => decode(vs.value.bytes)
        case None => Default

/** How a repair uses a write hold (repair-process 8.4) when its first reconcile of an object is deferred by a lock:
  * it holds new writers of the object, lets the ones in flight drain, reads again and proves what is still locked,
  * all in the same pass (StoreRepairer.repairUpdate). A failed attempt falls back to counting lock-deferred passes
  * toward `RepairPolicy.proofAfterDeferrals`.
  *
  * @param enabled   whether a lock-deferred pass escalates to a held attempt
  * @param limit     how long each store keeps the hold at most (its expiry, the fallback for a lost release)
  * @param openWait  how long the attempt waits for every store to open the hold; past it, a write threshold of them
  *                  suffices, and fewer fail the attempt
  * @param drainWait how long the attempt waits for the admitted in-flight writers to drain
  */
final case class WriteHoldPolicy(enabled: Boolean, limit: scala.concurrent.duration.FiniteDuration,
                                 openWait: scala.concurrent.duration.FiniteDuration,
                                 drainWait: scala.concurrent.duration.FiniteDuration):

  /** How long after the open an attempt may still start its proof: `limit` less `WriteHoldPolicy.ProofMargin`. Past
    * it the attempt gives up rather than hold writers to the end of the limit for a proof that may not fit */
  def proofDeadline: scala.concurrent.duration.FiniteDuration = limit - WriteHoldPolicy.ProofMargin

object WriteHoldPolicy:
  import scala.concurrent.duration.DurationInt

  /** The part of `limit` kept for the proofs and their install (StoreRepairer.heldAttempt) */
  val ProofMargin: scala.concurrent.duration.FiniteDuration = 500.millis

  val Default: WriteHoldPolicy = WriteHoldPolicy(true, 2.seconds, 300.millis, 1.second)

  val Disabled: WriteHoldPolicy = Default.copy(enabled = false)

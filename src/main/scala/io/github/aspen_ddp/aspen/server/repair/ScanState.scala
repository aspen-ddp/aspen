package io.github.aspen_ddp.aspen.server.repair

import scala.concurrent.duration.Duration
import scala.util.Random

/** Per-store pacing state.
  *
  * @param nextDue         monotonic-clock milliseconds; the store is scanned once the sweep's
  *                        clock reaches this
  * @param currentInterval the un-jittered interval that produced nextDue
  */
case class ScanState(nextDue: Long, currentInterval: Duration)

object ScanState:

  private val JitterFraction = 0.25

  /** Spreads a due time by up to plus or minus 25%, so a host that restarts with a thousand
    * stores does not make them all due on the same instant forever after.
    */
  private[repair] def jitter(millis: Long, rand: Random): Long =
    val span = (millis * JitterFraction).toLong
    if span <= 0 then millis
    else millis - span + rand.nextLong(2 * span + 1)

  /** A newly admitted store starts at the floor, due at a random offset inside the first floor
    * interval -- eager, because a store that just came online is the likeliest to have missed
    * updates, but spread, so admission of many stores at once does not stampede.
    */
  def admit(now: Long, policy: RepairPolicy, rand: Random): ScanState =
    val floorMs = math.max(1L, policy.scanIntervalFloor.toMillis)
    ScanState(now + rand.nextLong(floorMs), policy.scanIntervalFloor)

  /** Advances after a completed scan. A scan that found entries snaps back to the floor; a clean
    * scan doubles toward the cap. A failed scan passes foundEntries = false: a failed read says
    * nothing about whether the store is damaged, and retrying hard against a pool that cannot be
    * read is exactly the load this service exists to bound. A scan cut off by its deadline, or
    * ended by a read that timed out, passes whether it had seen an entry (RepairService.scanEntries,
    * repair-process 4.2).
    *
    * A scan that found entries and was `cutOff` before it reached the last of a tree is due at once, so at the next
    * tick, to go on where it stopped. One held up by entries of earlier scans (ScanResult.heldUp) is not: those may
    * hang for long, and it is due after the floor, as any scan that found entries.
    */
  def advance(prev: ScanState, now: Long, foundEntries: Boolean, cutOff: Boolean,
              policy: RepairPolicy, rand: Random): ScanState =
    if foundEntries && cutOff then
      ScanState(now, policy.scanIntervalFloor)
    else
      val next = nextInterval(prev, foundEntries, policy)
      ScanState(now + jitter(next.toMillis, rand), next)

  private def nextInterval(prev: ScanState, foundEntries: Boolean, policy: RepairPolicy): Duration =
    if foundEntries then
      policy.scanIntervalFloor
    else
      val doubled = prev.currentInterval * 2
      if doubled < policy.scanIntervalFloor then policy.scanIntervalFloor
      else if doubled > policy.scanIntervalCap then policy.scanIntervalCap
      else doubled

  /** The sweep's retry interval: the shorter of the scan floor and the sweep interval */
  private def sweepRetry(policy: RepairPolicy): Duration =
    if policy.scanIntervalFloor < policy.bootstrapSweepInterval then policy.scanIntervalFloor
    else policy.bootstrapSweepInterval

  /** A newly admitted bootstrap store's first bootstrap tree sweep, at a random offset inside the retry interval: a
    * store that just loaded or was promoted from a rebuild is the likeliest to hold stale nodes (rebuild F8).
    */
  def admitSweep(now: Long, policy: RepairPolicy, rand: Random): Long =
    now + rand.nextLong(math.max(1L, sweepRetry(policy).toMillis))

  /** The next sweep's due time after one settled. The sweep keeps its own fixed interval, independent of the scan
    * back-off; a sweep that needs another pass (reconciled something, left something incomplete, failed or timed out)
    * retries at the shorter of the floor and that interval, so the store's trees converge promptly.
    */
  def nextSweep(now: Long, needsAnotherPass: Boolean, policy: RepairPolicy, rand: Random): Long =
    val interval = if needsAnotherPass then sweepRetry(policy) else policy.bootstrapSweepInterval
    now + jitter(interval.toMillis, rand)

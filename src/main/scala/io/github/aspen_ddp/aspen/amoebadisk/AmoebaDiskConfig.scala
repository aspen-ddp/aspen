package io.github.aspen_ddp.aspen.amoebadisk

import scala.concurrent.duration.*

/** Tuning of a served virtual disk.
  *
  * @param dirtyHardLimit bytes of uncommitted write data at which writers are throttled
  * @param dirtySoftLimit bytes of write data waiting out the coalescing window above which the blocks with the most
  *                       are written back at once
  * @param coalesceWindow how long a block's dirty data waits for more writes before it is written back, from its first
  *                        write, or from the end of its map lookup or of a commit in flight. A transaction costs the
  *                        hosts about the same however little it carries. FLUSH, FUA and a block dirty from end to end
  *                        bypass it
  * @param maxInFlightDataTx most data transactions in flight at once
  * @param maxMapTxBytes initial content bytes a single map transaction allocates, beyond its first block
  * @param cleanCacheBytes bound on cached committed data
  * @param maxReadahead largest readahead past a sequential read
  * @param leaseDuration how long an owner may serve reads after a settled read of the fence that showed it still holds
  *                      the disk began. A new owner waits it out, so every host must use the same value
  * @param leaseRenewInterval time from the start of one such read to the start of the next. Every host must use the
  *                           same value
  * @param leaseMargin what a new owner waits beyond `leaseDuration`, for clocks that run at slightly different rates.
  *                    Every host must use the same value
  * @param stepDownAfter how long after its last successful renewal began the owner of an alua disk gives it up. Every
  *                      host must use the same value
  * @param nanoTime the monotonic clock of the lease, in nanoseconds. Tests replace it
  */
final case class AmoebaDiskConfig(dirtyHardLimit: Long = 256L * 1024 * 1024,
                             dirtySoftLimit: Long = 64L * 1024 * 1024,
                             coalesceWindow: FiniteDuration = 1.second,
                             maxInFlightDataTx: Int = 64,
                             maxMapTxBytes: Long = 32L * 1024 * 1024,
                             cleanCacheBytes: Long = 512L * 1024 * 1024,
                             maxReadahead: Int = 1024 * 1024,
                             leaseDuration: FiniteDuration = 5.seconds,
                             leaseRenewInterval: FiniteDuration = 1.second,
                             leaseMargin: FiniteDuration = 500.millis,
                             stepDownAfter: FiniteDuration = 15.seconds,
                             nanoTime: () => Long = () => System.nanoTime()):
  require(dirtySoftLimit <= dirtyHardLimit,
    s"dirtySoftLimit ($dirtySoftLimit) may not exceed dirtyHardLimit ($dirtyHardLimit)")
  require(maxInFlightDataTx >= 1, s"maxInFlightDataTx ($maxInFlightDataTx) must be at least 1")
  require(leaseRenewInterval < leaseDuration,
    s"leaseRenewInterval ($leaseRenewInterval) must be less than leaseDuration ($leaseDuration)")

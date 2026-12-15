package io.github.aspen_ddp.aspen.server.crl

import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.server.StorageDeviceConfig
import io.github.aspen_ddp.aspen.server.crl.simple.SimpleCRL
import scribe.Logging

/** The sizing a device's CRL is created with, and the bounds on its growth. */
case class CrlSizing(numStreams: Int, streamBytes: Long, maxStreams: Int, minFreePercent: Int)

object CrlSizingDefaults extends Logging:

  val MinStreams = 4
  val DefaultMaxStreams = 20
  /** The most streams a CRL may grow to. A StreamLocation records its stream number in 2 bytes; this stays far
   *  below that, and a ring this large is already a misconfiguration */
  val MaxMaxStreams = 1024
  val DefaultMinFreePercent = 5

  /** A stream is capacity / 2048 by default, so the default growth cap of 20 streams is about 1% of the device */
  val CapacityDivisor = 2048L
  val StreamAlignment = 4096L
  /** The smallest stream a production CRL accepts: one whose half, less SimpleCRL.EntryOverheadReserve, holds a
   *  transaction of the per-store cap (SizeLimits.MaxStoreTransactionBytes), rounded up to StreamAlignment. 64 MiB +
   *  16 KiB. A CRL smaller than this could be handed a transaction its client already accepted. Tests lower it
   *  through DeviceFactory */
  val MinStreamBytes: Long =
    val unaligned = 2 * (SizeLimits.MaxStoreTransactionBytes + SimpleCRL.EntryOverheadReserve)
    (unaligned + StreamAlignment - 1) / StreamAlignment * StreamAlignment

  private def defaultStreamBytes(capacityBytes: Long, minStreamBytes: Long): Long =
    math.max(minStreamBytes, capacityBytes / CapacityDivisor / StreamAlignment * StreamAlignment)

  /** The sizing for a CRL created on a device of `capacityBytes`: each key the config leaves out takes its default.
   *  @param minStreamBytes the smallest stream accepted, explicit or default: tests lower it
   *  @throws IllegalArgumentException for a value that cannot size a CRL */
  def resolve(config: StorageDeviceConfig, capacityBytes: Long, minStreamBytes: Long = MinStreamBytes): CrlSizing =
    val numStreams = config.crlNumStreams.getOrElse(MinStreams)
    require(numStreams >= MinStreams, s"crl-num-streams must be at least $MinStreams, not $numStreams")

    val streamBytes = config.crlFileSizeMb match
      case Some(mb) =>
        require(mb > 0, s"crl-max-file-size-mb must be positive, not $mb")
        require(mb.toLong << 20 >= minStreamBytes,
          s"crl-max-file-size-mb must be at least ${(minStreamBytes + (1L << 20) - 1) >> 20} (a stream holds a " +
          s"transaction of the ${SizeLimits.MaxStoreTransactionBytes >> 20} MiB per-store cap in half), not $mb")
        mb.toLong << 20
      case None =>
        defaultStreamBytes(capacityBytes, minStreamBytes)

    val maxStreams = config.crlMaxStreams.getOrElse(DefaultMaxStreams)
    require(maxStreams >= numStreams,
      s"crl-max-streams must be at least crl-num-streams ($numStreams), not $maxStreams")
    require(maxStreams <= MaxMaxStreams, s"crl-max-streams must be at most $MaxMaxStreams, not $maxStreams")

    val minFreePercent = config.crlMinFreePercent.getOrElse(DefaultMinFreePercent)
    require(minFreePercent >= 0 && minFreePercent <= 100,
      s"crl-min-free-percent must be within 0 to 100, not $minFreePercent")

    CrlSizing(numStreams, streamBytes, maxStreams, minFreePercent)

  /** The sizing for opening a CRL that already exists. It never throws: the CRL opens with the sizing it recorded
   *  whatever the config says, so `numStreams` and `streamBytes` are only what SimpleCRL.apply compares the record
   *  with (an unusable value falls back to the default). A growth bound that would be refused at creation is warned
   *  about and disables growth for this open instead: `maxStreams` 0 allows no stream beyond the ring, and
   *  `minFreePercent` 100 leaves no free space to grow into. */
  def resolveExisting(config: StorageDeviceConfig, capacityBytes: Long,
                      minStreamBytes: Long = MinStreamBytes): CrlSizing =
    val numStreams = config.crlNumStreams.filter(_ >= 3).getOrElse(MinStreams)
    val streamBytes = config.crlFileSizeMb.filter(_ > 0).fold(defaultStreamBytes(capacityBytes, minStreamBytes))(_.toLong << 20)
    val maxStreams = config.crlMaxStreams.getOrElse(DefaultMaxStreams)
    val minFreePercent = config.crlMinFreePercent.getOrElse(DefaultMinFreePercent)
    val badMax = maxStreams < MinStreams || maxStreams > MaxMaxStreams
    val badFree = minFreePercent < 0 || minFreePercent > 100
    if badMax || badFree then
      logger.warn(s"Invalid CRL growth bounds in the device config (crl-max-streams $maxStreams, " +
        s"crl-min-free-percent $minFreePercent): the existing CRL opens as recorded, with growth disabled")
    CrlSizing(numStreams, streamBytes, if badMax then 0 else maxStreams, if badFree then 100 else minFreePercent)

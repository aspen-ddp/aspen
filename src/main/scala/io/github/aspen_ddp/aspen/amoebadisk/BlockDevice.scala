package io.github.aspen_ddp.aspen.amoebadisk

import java.util.UUID

import scala.concurrent.Future
import scala.concurrent.duration.FiniteDuration

/** The block-device interface a frontend (the native TCMU frontend in `amoebadisk.tcmu`) serves.
  * Requests may be outstanding together and may complete in any order. Failures are reported as [[AmoebaDiskError]]s,
  * which the frontend translates to SCSI status.
  *
  * On a write-through disk (`DiskSettings.writeCache`) `write` and `unmap` complete only once everything they changed
  * is committed. On a write-back one they complete once the change is held in memory, and only `flush`, and writes
  * with `fua`, wait for the covered data to be committed. A read always returns the bytes of every write that
  * completed before it was issued.
  */
trait BlockDevice:

  def geometry: DiskGeometry

  def read(offset: Long, length: Int): Future[Array[Byte]]

  def write(offset: Long, data: Array[Byte], fua: Boolean): Future[Unit]

  /** Completes once every write that completed before the call is committed */
  def flush(): Future[Unit]

  /** Each range is (offset, length). Unmapped bytes read back as zero. */
  def unmap(ranges: List[(Long, Long)]): Future[Unit]

  /** Grows the disk to `newSize`, or does nothing if it has that size already */
  def grow(newSize: Long): Future[Unit]

  /** Crash-only: discards dirty data without flushing it and fails pending requests with `Fenced` */
  def close(): Unit

enum LockState:
  /** `Acquiring` from the start of an `acquire` until it has completed, while nothing is served */
  case Unlocked, Acquiring, Locked, Fenced
  case Failed(reason: String)

/** A block device whose ownership of the underlying disk can be taken and given up, so a frontend can map its
  * own lock operations onto it
  */
trait LockableBlockDevice extends BlockDevice:

  /** Needs no ownership, and takes none */
  def grow(newSize: Long): Future[Unit]

  /** The disk's settings as of when this device was opened, which it keeps however they are changed later */
  def settings: DiskSettings

  /** The disk's id, the same on every host */
  def diskId: UUID

  /** Takes ownership (fencing any other owner) for the host with the ALUA target port group `portGroup`, 0 if the disk
    * is single. Completes once the disk is served, after any lease of the previous owner has ended. Idempotent while
    * Locked; concurrent calls share one takeover
    */
  def acquire(portGroup: Int = 0): Future[Unit]

  /** Also cancels an `acquire` in progress, which fails and cannot fence an owner that takes the disk after this
    * returns. The device can be acquired again
    */
  def close(): Unit

  /** Waits for an `acquire` in progress, without cancelling it. Then Locked: flush, close, and spare the next owner the
    * wait. Any other state: close. Ends Unlocked
    */
  def release(): Future[Unit]

  /** Who owns the disk, on whichever host, with every takeover and release that completed before the call. Fails if it
    * cannot be read within `within`
    */
  def fenceState(within: FiniteDuration): Future[FenceState]

  def lockState: LockState

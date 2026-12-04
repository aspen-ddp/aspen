package io.github.aspen_ddp.aspen.amoebadisk

import java.nio.ByteBuffer
import java.util.UUID

/** Contents of a disk's fence object. Each owner takeover increments the epoch; an owner that has been fenced is
  * detected by the abort of any transaction that shared-locks the fence revision it observed.
  *
  * @param portGroup the ALUA target port group of the owner's host. 0 for the owner of a single disk and for a deletion
  * @param released the owner gave the disk up cleanly: neither it nor any owner before it serves reads any more, so the
  *                 next owner need not wait out a lease
  */
final case class FenceState(epoch: Long, owner: UUID, portGroup: Int, released: Boolean):

  /** Whether an owner whose lease may still run could be behind this fence, for a new owner of a disk with `access`. A
    * single disk has one path, which no initiator can use through the old owner any more. Only a disk that was alua
    * until just now had others
    */
  def mayBeLeased(access: DiskAccess): Boolean =
    !released && (access == DiskAccess.Alua || portGroup != 0)

  def toArray: Array[Byte] =
    val bb = ByteBuffer.allocate(FenceState.EncodedSize)
    bb.putLong(epoch)
    bb.putLong(owner.getMostSignificantBits)
    bb.putLong(owner.getLeastSignificantBits)
    bb.putInt(portGroup)
    bb.put((if released then 1 else 0).toByte)
    bb.array()

object FenceState:
  val EncodedSize: Int = 29

  /** Released, so that a first takeover waits for nobody */
  val Initial: FenceState = FenceState(0L, new UUID(0L, 0L), 0, released = true)

  def fromArray(arr: Array[Byte]): FenceState =
    require(arr.length == EncodedSize, s"fence state must be $EncodedSize bytes, not ${arr.length}")
    val bb = ByteBuffer.wrap(arr)
    val epoch = bb.getLong()
    val msb = bb.getLong()
    val lsb = bb.getLong()
    val portGroup = bb.getInt()
    FenceState(epoch, new UUID(msb, lsb), portGroup, released = bb.get() != 0)

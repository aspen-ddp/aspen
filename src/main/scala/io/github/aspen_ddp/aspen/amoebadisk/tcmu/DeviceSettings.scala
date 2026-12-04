package io.github.aspen_ddp.aspen.amoebadisk.tcmu

/** What SCSI emulation needs to know about one TCMU device.
  *
  * @param size            device size in bytes
  * @param blockSize       logical block size in bytes
  * @param maxSectors      configfs `hw_max_sectors`: the maximum transfer length in logical blocks
  * @param blockObjectSize size in bytes of the disk's block objects, a multiple of `blockSize`
  * @param deviceName      the configfs device name
  * @param wwn             the disk's Aspen id, as text: the unit serial and the NAA and T10 designators
  * @param writeBack       whether a WRITE completes from memory, reported as WCE
  */
final case class DeviceSettings(
  size: Long,
  blockSize: Int,
  maxSectors: Int,
  blockObjectSize: Int,
  deviceName: String,
  wwn: String,
  writeBack: Boolean):

  def lbaCount: Long = size / blockSize

  /** Logical blocks in one block object, which UNMAP releases as a whole */
  def unmapGranularity: Int = blockObjectSize / blockSize

  /** The most logical blocks one UNMAP or WRITE SAME may cover, a whole number of block objects. On a write-through
    * disk an unmap waits for a map transaction per 256 objects it deletes, one after another, and the kernel fails the
    * command after `cmd_time_out`
    */
  def maxUnmapBlocks: Int =
    math.min(DeviceSettings.MaxUnmapObjects, DeviceSettings.MaxUnmapLbaCount / unmapGranularity) * unmapGranularity

object DeviceSettings:
  private val MaxUnmapObjects = 1024
  private val MaxUnmapLbaCount = 32 * 1024 * 1024 // tcmu-runner's VPD_MAX_UNMAP_LBA_COUNT

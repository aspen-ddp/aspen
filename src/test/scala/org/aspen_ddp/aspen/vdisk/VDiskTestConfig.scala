package org.aspen_ddp.aspen.vdisk

import scala.concurrent.duration.*

object VDiskTestConfig:

  /** For suites whose owners must learn that they were fenced only through a commit or a stale fetch, and whose reads
    * must not depend on how fast the machine is: no test lasts until the first renewal or the end of the lease
    */
  val NoRenewals: VDiskConfig = VDiskConfig(leaseDuration = 1.hour, leaseRenewInterval = 30.minutes)

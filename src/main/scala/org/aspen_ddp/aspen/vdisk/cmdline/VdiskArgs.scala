package org.aspen_ddp.aspen.vdisk.cmdline

import org.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

/** The options of every `vdisk` command */
case class VdiskArgs(mode: String = "",
                     client: ClientArgs = ClientArgs(),
                     diskName: String = "",
                     diskSize: Long = 0L,
                     diskBlockSize: Int = 4096,
                     diskGroupName: String = "") extends ProgramArgs[VdiskArgs]:
  def withMode(mode: String): VdiskArgs = copy(mode = mode)
  def withClient(client: ClientArgs): VdiskArgs = copy(client = client)

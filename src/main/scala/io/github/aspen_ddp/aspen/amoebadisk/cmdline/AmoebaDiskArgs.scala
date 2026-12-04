package io.github.aspen_ddp.aspen.amoebadisk.cmdline

import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}
import io.github.aspen_ddp.aspen.amoebadisk.{DiskAccess, WriteCache}

/** The options of every `amoeba-disk` command */
case class AmoebaDiskArgs(mode: String = "",
                     client: ClientArgs = ClientArgs(),
                     diskName: String = "",
                     diskSize: Long = 0L,
                     diskBlockSize: Int = 4096,
                     diskGroupName: String = "",
                     writeCache: WriteCache = WriteCache.WriteThrough,
                     access: DiskAccess = DiskAccess.Single) extends ProgramArgs[AmoebaDiskArgs]:
  def withMode(mode: String): AmoebaDiskArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebaDiskArgs = copy(client = client)

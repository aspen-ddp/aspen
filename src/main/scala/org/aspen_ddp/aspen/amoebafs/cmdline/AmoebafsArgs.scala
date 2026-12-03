package org.aspen_ddp.aspen.amoebafs.cmdline

import org.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

/** The options of every `amoebafs` command */
case class AmoebafsArgs(mode: String = "",
                        client: ClientArgs = ClientArgs(),
                        fsName: String = "",
                        poolName: String = "",
                        exportsFile: Option[os.Path] = None) extends ProgramArgs[AmoebafsArgs]:
  def withMode(mode: String): AmoebafsArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebafsArgs = copy(client = client)

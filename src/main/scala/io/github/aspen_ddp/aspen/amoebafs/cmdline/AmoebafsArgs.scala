package io.github.aspen_ddp.aspen.amoebafs.cmdline

import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

/** The options of every `amoebafs` command */
case class AmoebafsArgs(mode: String = "",
                        client: ClientArgs = ClientArgs(),
                        fsName: String = "",
                        allocator: String = "",
                        exportsFile: Option[os.Path] = None,
                        path: String = "",
                        inodeAllocator: Option[String] = None,
                        directoryAllocator: Option[String] = None,
                        dataAllocator: Option[String] = None,
                        fileImplementation: Option[String] = None,
                        directoryImplementation: Option[String] = None) extends ProgramArgs[AmoebafsArgs]:
  def withMode(mode: String): AmoebafsArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebafsArgs = copy(client = client)

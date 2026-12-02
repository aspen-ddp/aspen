package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.{Directory, FilePointer}
import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.aspen_ddp.aspen.client.Transaction
import org.aspen_ddp.aspen.common.DataBuffer

import scala.concurrent.Future

class AmoebaNFSChangeSuite extends FilesSystemTestSuite:

  private def createFile(dir: Directory, name: String): Future[FilePointer] =
    client.transact { tx =>
      given Transaction = tx
      dir.prepareCreateFile(name, mode=0, uid=1, gid=2)
    }.flatMap(identity)

  atest("The change attribute changes with every update of a file or a directory's entries"):
    for
      fs <- bootstrap()
      root0 <- fs.loadRoot()
      rootChange0 = AmoebaNFS.nfsStat(root0).getGeneration
      fptr <- createFile(root0, "f")
      root1 <- fs.loadRoot()
      f0 <- fs.loadFile(fptr)
      change0 = AmoebaNFS.nfsStat(f0).getGeneration
      _ <- f0.setMode(0x1ff)
      f1 <- fs.loadFile(fptr)
      change1 = AmoebaNFS.nfsStat(f1).getGeneration
      handle = f1.open()
      _ <- handle.write(0, DataBuffer(Array[Byte](1, 2, 3)))
      _ <- handle.flush()
      f2 <- fs.loadFile(fptr)
      change2 = AmoebaNFS.nfsStat(f2).getGeneration
      f3 <- fs.loadFile(fptr)
    yield
      AmoebaNFS.nfsStat(root1).getGeneration should not be (rootChange0)
      change1 should not be (change0)
      change2 should not be (change1)
      AmoebaNFS.nfsStat(f3).getGeneration should be (change2)

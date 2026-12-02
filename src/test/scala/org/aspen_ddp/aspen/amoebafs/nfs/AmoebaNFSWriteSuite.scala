package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.status.InvalException
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.Stat
import org.dcache.nfs.vfs.VirtualFileSystem.StabilityLevel

import scala.concurrent.{ExecutionContext, Future, blocking}

/** WRITE stores exactly the `count` bytes the request names, whatever the length of the data array it is given. */
class AmoebaNFSWriteSuite extends FilesSystemTestSuite:

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  private val subject = UnixSubjects.toSubject(1, 2)

  atest("a WRITE whose data array is longer than count writes only count bytes"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      result <- nfs { vfs.write(file, Array[Byte](1, 2, 3, 4, 5), 0, 3, StabilityLevel.FILE_SYNC) }
      after <- nfs { vfs.getattr(file) }
      buf = new Array[Byte](10)
      n <- nfs { vfs.read(file, buf, 0, 10) }
    yield
      result.getBytesWritten should be (3)
      after.getSize should be (3)
      n should be (3)
      buf.take(3).toList should be (List[Byte](1, 2, 3))

  atest("a WRITE whose count exceeds its data is rejected and changes nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      err <- nfs { vfs.write(file, Array[Byte](1, 2), 0, 3, StabilityLevel.FILE_SYNC) }.failed
      after <- nfs { vfs.getattr(file) }
    yield
      err shouldBe an [InvalException]
      after.getSize should be (0)

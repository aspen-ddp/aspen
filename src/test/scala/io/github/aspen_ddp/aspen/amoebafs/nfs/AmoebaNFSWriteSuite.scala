package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.status.{FBigException, InvalException}
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.Stat
import org.dcache.nfs.vfs.VirtualFileSystem.StabilityLevel

import scala.concurrent.{ExecutionContext, Future, blocking}

/** WRITE stores exactly the `count` bytes the request names, whatever the length of the data array it is given.
  * Offsets and sizes are uint64 on the wire, so one of 2^63 or more arrives as a negative Long: none reaches the file.
  */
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

  atest("a WRITE at a negative offset or ending past MaxFileSize fails with FBIG and changes nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      negative <- nfs { vfs.write(file, Array[Byte](1, 2), -2, 2, StabilityLevel.FILE_SYNC) }.failed
      past <- nfs { vfs.write(file, Array[Byte](1, 2), AmoebaNFS.MaxFileSize - 1, 2, StabilityLevel.FILE_SYNC) }.failed
      after <- nfs { vfs.getattr(file) }
    yield
      negative shouldBe an [FBigException]
      past shouldBe an [FBigException]
      after.getSize should be (0)

  atest("a READ at a negative offset fails with INVAL; one at or past MaxFileSize reads nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      _ <- nfs { vfs.write(file, Array[Byte](1, 2, 3), 0, 3, StabilityLevel.FILE_SYNC) }
      buf = new Array[Byte](4)
      // Fills the handle's read cache at offset 0, which a wrapped offset + count must not hit
      _ <- nfs { vfs.read(file, buf, 0, 4) }
      negative <- nfs { vfs.read(file, buf, -1, 4) }.failed
      atMax <- nfs { vfs.read(file, buf, AmoebaNFS.MaxFileSize, 4) }
      nearLongMax <- nfs { vfs.read(file, buf, Long.MaxValue - 1, 4) }
    yield
      negative shouldBe an [InvalException]
      atMax should be (0)
      nearLongMax should be (0)

  atest("a SETATTR size that is negative or past MaxFileSize fails with FBIG and changes nothing"):
    def sizeStat(size: Long): Stat =
      val s = new Stat()
      s.setSize(size)
      s
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      _ <- nfs { vfs.write(file, Array[Byte](1, 2, 3), 0, 3, StabilityLevel.FILE_SYNC) }
      negative <- nfs { vfs.setattr(file, sizeStat(-1)) }.failed
      past <- nfs { vfs.setattr(file, sizeStat(AmoebaNFS.MaxFileSize + 1)) }.failed
      after <- nfs { vfs.getattr(file) }
    yield
      negative shouldBe an [FBigException]
      past shouldBe an [FBigException]
      after.getSize should be (3)

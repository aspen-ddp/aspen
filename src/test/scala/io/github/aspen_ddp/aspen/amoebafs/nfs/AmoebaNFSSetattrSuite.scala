package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.status.{InvalException, IsDirException}
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.Stat

import scala.concurrent.{ExecutionContext, Future, blocking}

/** A SETATTR changes all of its attributes in one transaction, the size excepted, or none of them. */
class AmoebaNFSSetattrSuite extends FilesSystemTestSuite:

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  private val subject = UnixSubjects.toSubject(1, 2)

  atest("every attribute of one SETATTR is applied, and given times win over the stamped ctime"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      stat = new Stat
      _ = stat.setUid(10)
      _ = stat.setGid(20)
      _ = stat.setMode(0x81c0)
      _ = stat.setATime(1_000_000L)
      _ = stat.setMTime(2_000_000L)
      _ = stat.setCTime(3_000_000L)
      _ <- nfs { vfs.setattr(file, stat) }
      after <- nfs { vfs.getattr(file) }
    yield
      after.getUid should be (10)
      after.getGid should be (20)
      after.getMode should be (0x81c0)
      after.getATime should be (1_000_000L)
      after.getMTime should be (2_000_000L)
      after.getCTime should be (3_000_000L)

  atest("a SETATTR with an invalid attribute changes nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      before <- nfs { vfs.getattr(file) }
      stat = new Stat
      _ = stat.setUid(10)
      _ = stat.setMode(0x81c0)
      _ = stat.setRdev(7)
      err <- nfs { vfs.setattr(file, stat) }.failed
      after <- nfs { vfs.getattr(file) }
    yield
      err shouldBe an [InvalException]
      after.getUid should be (before.getUid)
      after.getMode should be (before.getMode)
      after.getCTime should be (before.getCTime)

  atest("a SETATTR of the size fails with ISDIR on a directory and INVAL on any other non-regular file"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      dir <- nfs { vfs.mkdir(vfs.getRootInode, "d", subject, 0x1ed) }
      dev <- nfs { vfs.create(vfs.getRootInode, Stat.Type.CHAR, "c", subject, 0x21a4) }
      stat = new Stat
      _ = stat.setSize(0)
      dirErr <- nfs { vfs.setattr(dir, stat) }.failed
      devErr <- nfs { vfs.setattr(dev, stat) }.failed
    yield
      dirErr shouldBe an [IsDirException]
      devErr shouldBe an [InvalException]

  atest("a size changed with an mtime leaves the given mtime"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      file <- nfs { vfs.create(vfs.getRootInode, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      stat = new Stat
      _ = stat.setSize(100)
      _ = stat.setMTime(2_000_000L)
      _ <- nfs { vfs.setattr(file, stat) }
      after <- nfs { vfs.getattr(file) }
    yield
      after.getSize should be (100)
      after.getMTime should be (2_000_000L)

  atest("a device's rdev changes with its other attributes"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      dev <- nfs { vfs.create(vfs.getRootInode, Stat.Type.CHAR, "c", subject, 0x21a4) }
      stat = new Stat
      _ = stat.setRdev(7)
      _ = stat.setMode(0x2180)
      _ <- nfs { vfs.setattr(dev, stat) }
      after <- nfs { vfs.getattr(dev) }
    yield
      after.getRdev should be (7)
      (after.getMode & 0xfff) should be (0x180)
      (after.getMode & 0xf000) should be (0x2000)

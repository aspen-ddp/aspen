package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.status.{ExistException, InvalException}
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.Stat

import scala.concurrent.{ExecutionContext, Future, blocking}

/** "." and ".." name a directory and its parent, never entries: LOOKUP resolves them, and every call that would name
  * an entry with one fails. nfs4j's v3 server passes them through to the VFS (v4 rejects them itself).
  */
class AmoebaNFSDotNameSuite extends FilesSystemTestSuite:

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  private val subject = UnixSubjects.toSubject(1, 2)

  atest("LOOKUP of \".\" and \"..\" yields the directory and its parent; the root is its own parent"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      root = vfs.getRootInode
      sub <- nfs { vfs.mkdir(root, "sub", subject, 0x1ed) }
      subDot <- nfs { vfs.lookup(sub, ".") }
      subDotDot <- nfs { vfs.lookup(sub, "..") }
      rootDot <- nfs { vfs.lookup(root, ".") }
      rootDotDot <- nfs { vfs.lookup(root, "..") }
    yield
      AmoebaNFS.inode2long(subDot) should be (AmoebaNFS.inode2long(sub))
      AmoebaNFS.inode2long(subDotDot) should be (AmoebaNFS.inode2long(root))
      AmoebaNFS.inode2long(rootDot) should be (AmoebaNFS.inode2long(root))
      AmoebaNFS.inode2long(rootDotDot) should be (AmoebaNFS.inode2long(root))

  atest("CREATE, MKDIR, SYMLINK and LINK of \".\" or \"..\" fail with EXIST and create nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      root = vfs.getRootInode
      file <- nfs { vfs.create(root, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      errs <- Future.sequence(List(".", "..").flatMap { name =>
        List(
          nfs { vfs.create(root, Stat.Type.REGULAR, name, subject, 0x1a4) }.failed,
          nfs { vfs.mkdir(root, name, subject, 0x1ed) }.failed,
          nfs { vfs.symlink(root, name, "target", subject, 0x1ff) }.failed,
          nfs { vfs.link(root, file, name, subject) }.failed)
      })
      rootDir <- f.loadRoot()
      contents <- rootDir.getContents()
    yield
      all (errs) shouldBe an [ExistException]
      contents.map(_.name) should be (List("f"))

  atest("RENAME from or to \".\" or \"..\", and REMOVE of either, fail with INVAL and change nothing"):
    for
      f <- bootstrap()
      _ = fs = f
      vfs = new AmoebaNFS(f, f.executionContext)
      root = vfs.getRootInode
      sub <- nfs { vfs.mkdir(root, "sub", subject, 0x1ed) }
      _ <- nfs { vfs.create(sub, Stat.Type.REGULAR, "f", subject, 0x1a4) }
      errs <- Future.sequence(List(".", "..").flatMap { name =>
        List(
          nfs { vfs.move(sub, "f", sub, name) }.failed,
          nfs { vfs.move(sub, "f", root, name) }.failed,
          nfs { vfs.move(sub, name, root, "moved") }.failed,
          nfs { vfs.remove(sub, name) }.failed)
      })
      rootDir <- f.loadRoot()
      rootContents <- rootDir.getContents()
      subContents <- nfs { vfs.lookup(sub, "f") }
    yield
      all (errs) shouldBe an [InvalException]
      rootContents.map(_.name) should be (List("sub"))
      subContents should not be (null)

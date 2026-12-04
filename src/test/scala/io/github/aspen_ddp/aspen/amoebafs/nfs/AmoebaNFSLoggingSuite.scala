package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.LogCapture
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.vfs.Stat
import org.dcache.nfs.vfs.VirtualFileSystem.StabilityLevel

import java.nio.ByteBuffer
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.{ExecutionContext, Future, blocking}

class AmoebaNFSLoggingSuite extends FilesSystemTestSuite:

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  private val subject = UnixSubjects.toSubject(1, 2)

  // Info is what a running server outputs, so a line per operation there costs every READ, WRITE and GETATTR
  atest("successful operations log nothing at info"):
    val lines = new ConcurrentLinkedQueue[String]()
    // Not errors: the capture also sees the AmoebaNFS of suites running in parallel, some of which make operations fail
    val handler = scribe.handler.LogHandler(scribe.Level.Info): r =>
      if r.level.value < scribe.Level.Error.value then
        lines.add(r.logOutput.plainText)
    val loggerName = classOf[AmoebaNFS].getName
    LogCapture.add(loggerName, handler)
    val ops =
      for
        f <- bootstrap()
        _ = fs = f
        vfs = new AmoebaNFS(f, f.executionContext)
        _ <- nfs:
          val root = vfs.getRootInode
          val file = vfs.create(root, Stat.Type.REGULAR, "f", subject, 0x1a4)
          val dir = vfs.mkdir(root, "d", subject, 0x1ed)
          vfs.symlink(root, "s", "f", subject, 0x1ff)
          vfs.link(root, file, "l", subject)
          vfs.lookup(root, "f")
          vfs.write(file, ByteBuffer.wrap(Array[Byte](1, 2, 3)), 0, StabilityLevel.FILE_SYNC)
          vfs.read(file, ByteBuffer.allocate(3), 0)
          vfs.getattr(file)
          vfs.list(root, null, 0)
          vfs.move(root, "f", dir, "g")
      yield
        lines.toArray(Array.empty[String]).toList should be (Nil)
    ops.andThen(_ => LogCapture.remove(loggerName, handler))

package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}
import org.aspen_ddp.aspen.amoebafs.nfs.AmoebaNFS
import org.aspen_ddp.aspen.amoebafs.{FileInode, FilePointer, FileSystem}
import org.aspen_ddp.aspen.common.DataBuffer

import org.aspen_ddp.aspen.client.ReadTimeout

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Future, Promise}

/** Loads of one inode share a single live object, which is refreshed by every load and by reads that reach its cached
  * end of file, so changes made through another object (another client or server) become visible.
  */
class SharedFileSuite extends FilesSystemTestSuite:
  import FilesSystemTestSuite.GatedFile

  private def bytes(s: String): DataBuffer = DataBuffer(s.getBytes("UTF-8"))

  private def str(odb: Option[DataBuffer]): String = new String(odb.get.getByteArray, "UTF-8")

  private def newFile(): Future[(FileSystem, FilePointer)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
    yield
      (f, fptr)

  /** A file whose content writes all wait for `gate` */
  private def gatedFile(gate: Promise[Unit]): Future[GatedFile] =
    for
      (f, fptr) <- newFile()
      (inode, _, revision) <- f.readInode(fptr)
    yield
      new GatedFile(fptr, revision, inode.asInstanceOf[FileInode], f, gate)

  atest("Every open of a file shares one handle, so writes through different opens keep their order"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h1 = file.open()
      h2 = file.open()
      _ <- h1.write(0, List(bytes("aaa")))
      _ <- h2.write(0, List(bytes("bbb")))
      _ = gate.success(())
      _ <- h1.flush()
      _ <- h2.flush()
      content <- file.read(0, 3)
    yield
      h2 should be theSameInstanceAs h1
      str(content) should be ("bbb")

  atest("A failed handle is replaced by the next open"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h1 = file.open()
      _ <- h1.write(0, List(bytes("aaa")))
      queuedOpen = file.open()
      _ = gate.failure(new RuntimeException("injected write failure"))
      err <- recoverToExceptionIf[WriteFailed](h1.flush())
      h2 = file.open()
    yield
      queuedOpen should be theSameInstanceAs h1
      h1.failed should be (true)
      h2 should not be theSameInstanceAs (h1)
      h2.failed should be (false)

  atest("A transient read error refreshing the inode after a collision is retried, not a failed write"):
    val armed = new AtomicBoolean(false)
    for
      f <- faultyInodeReads(iptr => if armed.getAndSet(false) then Some(new ReadTimeout(iptr.pointer)) else None)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      local <- f.loadFile(fptr)
      h = local.open()
      // Creates the content tree, so the only inode read of the next write is the refresh after its collision
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      // Leaves the local object's cached inode stale, so its next write collides and refreshes it
      _ <- foreignWrite(f, fptr, 0, "def")
      _ = armed.set(true)
      _ <- h.write(0, List(bytes("xyz")))
      _ <- h.flush()
      content <- h.read(0, 3)
    yield
      armed.get should be (false) // the refresh consumed the fault
      h.failed should be (false)
      str(content) should be ("xyz")

  atest("Loads, lookups and handles of one inode share one object"):
    for
      (f, fptr) <- newFile()
      f1 <- f.loadFile(fptr)
      f2 <- f.loadFile(fptr)
      byNumber <- f.lookup(fptr.number)
      byPointer <- f.lookup(fptr)
      root1 <- f.loadRoot()
      root2 <- f.loadRoot()
    yield
      f2 should be theSameInstanceAs f1
      byNumber.get should be theSameInstanceAs f1
      byPointer should be theSameInstanceAs f1
      f1.open().file should be theSameInstanceAs f1
      root2 should be theSameInstanceAs root1

  atest("A load refreshes the shared object"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      _ <- foreignWrite(f, fptr, 0, "abc")
      reloaded <- f.loadFile(fptr)
    yield
      reloaded should be theSameInstanceAs local
      local.size should be (3)

  atest("A read past the cached end of file sees data another writer appended"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      first <- h.read(0, 3)
      _ <- foreignWrite(f, fptr, 3, "def")
      appended <- h.read(3, 3)
      buf = new Array[Byte](3)
      nfsRead <- AmoebaNFS.readHandle(h, buf, 3, 3)
      pastEnd <- AmoebaNFS.readHandle(h, new Array[Byte](3), 10, 3)
    yield
      str(first) should be ("abc")
      str(appended) should be ("def")
      nfsRead should be (3)
      new String(buf, "UTF-8") should be ("def")
      pastEnd should be (-1)

  atest("After a refresh, cached content another writer overwrote is not served"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      cached <- h.read(0, 3)
      _ <- foreignWrite(f, fptr, 0, "xyz")
      _ <- f.loadFile(fptr) // what NFS getattr does on open
      overwritten <- h.read(0, 3)
    yield
      str(cached) should be ("abc")
      str(overwritten) should be ("xyz")

  atest("A refresh that finds another writer's change clears the content tree's cache"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      sfile = local.asInstanceOf[SimpleFile]
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      _ <- f.loadFile(fptr) // no foreign change: the cache is kept
      before = sfile.sfc.contentTreeCacheGeneration
      _ <- foreignWrite(f, fptr, 0, "xyz")
      _ <- f.loadFile(fptr)
    yield
      sfile.sfc.contentTreeCacheGeneration should not be (before)

  atest("Attribute changes and handle writes go through one object without losing either"):
    for
      (f, fptr) <- newFile()
      file <- f.loadFile(fptr)
      h = file.open()
      fwrite = h.write(0, List(bytes("abc"))).flatMap(_ => h.flush())
      other <- f.loadFile(fptr)
      fmode = other.setMode(0x1a4)
      _ <- fwrite
      _ <- fmode
      (inode, _, revision) <- f.readInode(fptr)
      content <- h.read(0, 3)
    yield
      other should be theSameInstanceAs file
      inode.mode & 0xfff should be (0x1a4)
      inode.asInstanceOf[FileInode].size should be (3)
      file.revision should be (revision)
      str(content) should be ("abc")

  atest("Refreshes racing writes never leave the cached inode behind the stored one"):
    for
      (f, fptr) <- newFile()
      file <- f.loadFile(fptr)
      h = file.open()
      ops = (0 until 10).toList.map: i =>
        val fw = h.write(i, List(bytes("x"))).flatMap(_ => h.flush())
        val fr = file.refresh()
        fw.flatMap(_ => fr)
      _ <- Future.sequence(ops)
      _ <- h.flush()
      (inode, _, revision) <- f.readInode(fptr)
    yield
      file.revision should be (revision)
      file.size should be (inode.asInstanceOf[FileInode].size)

  atest("A deleted file fails to load, and keeps failing"):
    for
      (f, fptr) <- newFile()
      _ <- f.loadFile(fptr)
      root <- f.loadRoot()
      fdel <- root.delete("f")
      _ <- fdel
      err1 <- f.loadFile(fptr).failed
      err2 <- f.loadFile(fptr).failed
    yield
      err1 shouldBe an [InvalidInode]
      err2 shouldBe an [InvalidInode]

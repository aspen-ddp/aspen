package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.amoebafs.{FileMode, FilePointer, FileSystem}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import io.github.aspen_ddp.aspen.client.CorruptedObject
import org.dcache.nfs.{ExportFile, nfsstat}
import org.dcache.nfs.v4.{CompoundContextBuilder, Stateids}
import org.dcache.nfs.v4.xdr.*
import org.dcache.nfs.vfs.{Inode, PseudoFs}

import java.io.StringReader
import java.nio.ByteBuffer
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, blocking}

/** NFSv4 operations run through the server's operation executor and PseudoFs, as a COMPOUND runs them */
class AmoebaNFSOperationSuite extends FilesSystemTestSuite:

  /** Runs blocking operations off the filesystem's threads. Those of one `fn` share a thread */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  /** Serves the file "f" of the root directory. Blocks, so it is created and used within `nfs` */
  private class Server(f: FileSystem, inodeReads: AtomicInteger):
    /** Runs within each READ, after its getattrs and before it reads the file */
    @volatile var beforeRead: () => Unit = () => ()

    private val vfs = new AmoebaNFS(f, f.executionContext):
      override def read(inode: Inode, data: Array[Byte], offset: Long, count: Int): Int =
        beforeRead()
        super.read(inode, data, offset, count)

    private val executor = new AmoebaNFSOperationExecutor(vfs)
    private val exports = new ExportFile(new StringReader("/ *(rw,no_root_squash)\n"))

    private val call = TestRpcCall(0, 0)

    // The client's handle, which names the export as well
    private val (root, file) =
      val pseudoFs = new PseudoFs(vfs, call, exports)
      (pseudoFs.getRootInode, pseudoFs.lookup(pseudoFs.getRootInode, "f"))

    private def execute(args: nfs_argop4, current: Inode = file): nfs_resop4 =
      val context = new CompoundContextBuilder().
        withMinorversion(1).
        withFs(new PseudoFs(vfs, call, exports)).
        withCall(call).
        withExportTable(exports).
        build()
      context.currentInode(current)
      executor.execute(context, args)

    private def args(op: Int): nfs_argop4 =
      val a = new nfs_argop4
      a.argop = op
      a

    def read(offset: Long, count: Int): String =
      readToEof(offset, count)._1

    /** The bytes read and whether the reply says that the file ends with them */
    def readToEof(offset: Long, count: Int): (String, Boolean) =
      val a = args(nfs_opnum4.OP_READ)
      a.opread = new READ4args
      a.opread.stateid = Stateids.ZeroStateId
      a.opread.offset = new offset4(offset)
      a.opread.count = new count4(count)
      val res = execute(a).opread
      res.status should be (nfsstat.NFS_OK)
      val data = new Array[Byte](res.resok4.data.remaining)
      res.resok4.data.get(data)
      (new String(data, "UTF-8"), res.resok4.eof)

    def write(offset: Long, data: String): Unit =
      val a = args(nfs_opnum4.OP_WRITE)
      a.opwrite = new WRITE4args
      a.opwrite.stateid = Stateids.ZeroStateId
      a.opwrite.offset = new offset4(offset)
      a.opwrite.stable = stable_how4.FILE_SYNC4
      a.opwrite.data = ByteBuffer.wrap(data.getBytes("UTF-8"))
      execute(a).opwrite.status should be (nfsstat.NFS_OK)

    def setMode(mode: Int): Int =
      val a = args(nfs_opnum4.OP_SETATTR)
      a.opsetattr = new SETATTR4args
      a.opsetattr.stateid = Stateids.ZeroStateId
      a.opsetattr.obj_attributes = new fattr4
      a.opsetattr.obj_attributes.attrmask = bitmap4.of(nfs4_prot.FATTR4_MODE)
      a.opsetattr.obj_attributes.attr_vals = new attrlist4(ByteBuffer.allocate(4).putInt(mode).array())
      execute(a).opsetattr.status

    private def component(name: String): component4 = new component4(name)

    def lookup(name: String): Unit =
      val a = args(nfs_opnum4.OP_LOOKUP)
      a.oplookup = new LOOKUP4args
      a.oplookup.objname = component(name)
      execute(a, root).oplookup.status should be (nfsstat.NFS_OK)

    /** The root directory's change attribute before and after, as reported */
    def remove(name: String): (Long, Long) =
      val a = args(nfs_opnum4.OP_REMOVE)
      a.opremove = new REMOVE4args
      a.opremove.target = component(name)
      val res = execute(a, root).opremove
      res.status should be (nfsstat.NFS_OK)
      (res.resok4.cinfo.before.value, res.resok4.cinfo.after.value)

    def getattr(): Unit =
      getattrStatus() should be (nfsstat.NFS_OK)

    def getattrStatus(): Int =
      val a = args(nfs_opnum4.OP_GETATTR)
      a.opgetattr = new GETATTR4args
      a.opgetattr.attr_request = bitmap4.of(nfs4_prot.FATTR4_SIZE)
      execute(a).opgetattr.status

    /** The inode reads `op` made */
    def readsOf(op: => Unit): Int =
      val before = inodeReads.get
      op
      inodeReads.get - before

  /** A server for a file holding "abcdef" */
  private def newServer(): Future[(Server, FileSystem, FilePointer)] =
    val inodeReads = new AtomicInteger(0)
    for
      f <- faultyInodeReads: _ =>
        inodeReads.incrementAndGet()
        None
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0x1a4, uid = 0, gid = 0)
      _ <- foreignWrite(f, fptr, 0, "abcdef")
      server <- nfs(new Server(f, inodeReads))
    yield
      (server, f, fptr)

  atest("READ, WRITE and GETATTR each read the inode once"):
    for
      (server, _, _) <- newServer()
      counts <- nfs:
        List(
          "first READ, opening the handle" -> server.readsOf(server.read(0, 3)),
          "READ" -> server.readsOf(server.read(3, 3)),
          "READ past the end of the file" -> server.readsOf(server.read(3, 4096)),
          "READ at the end of the file" -> server.readsOf(server.read(6, 4096)),
          "WRITE" -> server.readsOf(server.write(0, "xyz")),
          "GETATTR" -> server.readsOf(server.getattr()))
      content <- nfs(server.read(0, 6))
    yield
      counts.filter(_._2 != 1) should be (Nil)
      content should be ("xyzdef")

  atest("LOOKUP and REMOVE read each inode once, and again what they changed"):
    for
      (server, f, _) <- newServer()
      root <- f.loadRoot()
      before = AmoebaNFS.changeId(root.revision)
      lookups <- nfs(server.readsOf(server.lookup("f")))
      (removes, reported) <- nfs:
        var reported = (0L, 0L)
        val n = server.readsOf { reported = server.remove("f") }
        (n, reported)
      _ <- root.refresh()
      after = AmoebaNFS.changeId(root.revision)
    yield
      lookups should be (1)
      // The directory for the operation, the file and the directory for the transaction, the directory's new state
      removes should be (4)
      reported should be ((before, after))
      before should not be after

  atest("An operation sees what another writer changed since the last one on its thread"):
    for
      (server, f, fptr) <- newServer()
      (before, after) <- nfs:
        val before = server.read(0, 6)
        Await.result(foreignWrite(f, fptr, 0, "xyz"), 10.seconds)
        (before, server.read(0, 6))
    yield
      before should be ("abcdef")
      after should be ("xyzdef")

  atest("a READ that passes the end of the file returns what the file held when the operation began"):
    for
      (server, f, fptr) <- newServer()
      // Between nfs4j's getattr, which decides EOF, and the read itself
      _ = server.beforeRead = () => Await.result(foreignWrite(f, fptr, 6, "ghi"), 10.seconds)
      first <- nfs(server.readToEof(0, 4096))
      _ = server.beforeRead = () => ()
      second <- nfs(server.readToEof(0, 4096))
    yield
      first should be (("abcdef", true))
      second should be (("abcdefghi", true))

  atest("a SETATTR of the mode changes it"):
    for
      (server, f, fptr) <- newServer()
      status <- nfs(server.setMode(0x1c0))
      (inode, _, _) <- f.readInode(fptr)
    yield
      status should be (nfsstat.NFS_OK)
      inode.mode should be (FileMode.S_IFREG | 0x1c0)

  // nfs4j fails the whole COMPOUND for an exception that is not a ChimeraNFSException
  atest("an unreadable inode is the operation's NFS4ERR_IO"):
    val armed = new AtomicBoolean(false)
    for
      f <- faultyInodeReads(iptr => if armed.get then Some(new CorruptedObject(iptr.pointer)) else None)
      root <- f.loadRoot()
      _ <- root.createFile("f", mode = 0x1a4, uid = 0, gid = 0)
      server <- nfs(new Server(f, new AtomicInteger))
      _ = armed.set(true)
      status <- nfs(server.getattrStatus())
    yield
      status should be (nfsstat.NFSERR_IO)

package org.aspen_ddp.aspen.amoebafs.nfs

import org.aspen_ddp.aspen.amoebafs.FileSystem
import org.aspen_ddp.aspen.amoebafs.impl.simple.FilesSystemTestSuite
import org.dcache.nfs.ExportFile
import org.dcache.nfs.status.AccessException
import org.dcache.nfs.v4.xdr.nfs4_prot
import org.dcache.nfs.vfs.{PseudoFs, Stat, VirtualFileSystem}
import org.dcache.oncrpc4j.rpc.{ReplyQueue, RpcAuthTypeUnix, RpcCall, RpcTransport}
import org.dcache.oncrpc4j.xdr.Xdr

import java.io.StringReader
import java.net.InetSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.CompletionHandler
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters.*

/** Permissions are enforced by nfs4j's PseudoFs over AmoebaNFS, as the NFSv3 and NFSv4 servers layer them, from the
  * modes and owners AmoebaNFS reports. The root directory is 0755 root:root and, by default, root is not squashed.
  */
class AmoebaNFSPermissionSuite extends FilesSystemTestSuite:

  private val DefaultExports = "/ *(rw,no_root_squash)\n"

  /** A transport that only knows its peer's address, which is all PseudoFs asks of it */
  private object StubTransport extends RpcTransport:
    private val remote = new InetSocketAddress("127.0.0.1", 700)
    override def send[A](xdr: Xdr, attachment: A, handler: CompletionHandler[Integer, ? >: A]): Unit = ???
    override def getReplyQueue: ReplyQueue = ???
    override def isOpen: Boolean = true
    override def getLocalSocketAddress: InetSocketAddress = remote
    override def getRemoteSocketAddress: InetSocketAddress = remote
    override def getPeerTransport: RpcTransport = ???
    override def startTLS(): Unit = ???
    override def isTLS: Boolean = false

  /** The VFS an NFSv4 call from `uid`/`gid` (and `gids`) sees */
  private def vfsAs(f: FileSystem, uid: Int, gid: Int, gids: Array[Int] = Array.empty,
                    exports: String = DefaultExports): VirtualFileSystem =
    val cred = new RpcAuthTypeUnix(uid, gid, gids, 0, "test")
    val call = new RpcCall(nfs4_prot.NFS4_PROGRAM, nfs4_prot.NFS_V4, cred, StubTransport)
    new PseudoFs(new AmoebaNFS(f, f.executionContext), call, new ExportFile(new StringReader(exports)))

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  private def denied[T](fn: => T): Future[Unit] =
    nfs(fn).failed.map(err => err shouldBe an [AccessException])

  private def modeStat(mode: Int): Stat =
    val s = new Stat
    s.setMode(mode)
    s

  atest("the root directory is 0755 root:root and reported as stored"):
    for
      f <- bootstrap()
      _ = fs = f
      stat <- nfs { val v = vfsAs(f, 0, 0); v.getattr(v.getRootInode) }
    yield
      (stat.getMode & 0xfff) should be (0x1ed)
      stat.getUid should be (0)
      stat.getGid should be (0)

  atest("only root may create in the root directory"):
    for
      f <- bootstrap()
      _ = fs = f
      root = vfsAs(f, 0, 0)
      user = vfsAs(f, 1000, 1000)
      dir <- nfs { root.mkdir(root.getRootInode, "home", null, 0x1ed) }
      _ <- denied { user.create(user.getRootInode, Stat.Type.REGULAR, "f", null, 0x1a4) }
      _ <- denied { user.mkdir(user.getRootInode, "d", null, 0x1ed) }
      _ <- denied { user.remove(user.getRootInode, "home") }
      names <- nfs { root.list(root.getRootInode, null, 0L).iterator().asScala.map(_.getName).toList }
    yield
      names should be (List("home"))

  atest("a squashed root is the anonymous user"):
    for
      f <- bootstrap()
      _ = fs = f
      squashed = vfsAs(f, 0, 0, exports = "/ *(rw)\n")
      _ <- denied { squashed.mkdir(squashed.getRootInode, "d", null, 0x1ed) }
    yield
      succeed

  atest("files are owned by their creator and checked against owner, group and other bits"):
    for
      f <- bootstrap()
      _ = fs = f
      root = vfsAs(f, 0, 0)
      owner = vfsAs(f, 1000, 1000)
      groupMember = vfsAs(f, 1002, 1002, Array(1000))
      other = vfsAs(f, 1001, 1001)
      shared <- nfs { root.mkdir(root.getRootInode, "shared", null, 0x1ff) }
      file <- nfs { owner.create(owner.lookup(owner.getRootInode, "shared"), Stat.Type.REGULAR, "f", null, 0x1a0) }
      stat <- nfs { owner.getattr(file) }
      _ <- nfs { owner.write(file, ByteBuffer.wrap(Array[Byte](1, 2, 3)), 0, VirtualFileSystem.StabilityLevel.FILE_SYNC) }
      // 0640: the group may read but not write, others may do neither
      n <- nfs { groupMember.read(file, ByteBuffer.allocate(3), 0) }
      _ <- denied { groupMember.write(file, ByteBuffer.wrap(Array[Byte](4)), 0, VirtualFileSystem.StabilityLevel.FILE_SYNC) }
      _ <- denied { other.read(file, ByteBuffer.allocate(3), 0) }
      // only the owner may chmod
      _ <- denied { other.setattr(file, modeStat(0x81b6)) }
      _ <- denied { groupMember.setattr(file, modeStat(0x81b6)) }
      _ <- nfs { owner.setattr(file, modeStat(0x81a4)) }
      n2 <- nfs { other.read(file, ByteBuffer.allocate(3), 0) }
      after <- nfs { owner.getattr(file) }
    yield
      stat.getUid should be (1000)
      stat.getGid should be (1000)
      n should be (3)
      n2 should be (3)
      (after.getMode & 0xfff) should be (0x1a4)

  atest("ACCESS grants a non-owner only what the mode allows"):
    for
      f <- bootstrap()
      _ = fs = f
      root = vfsAs(f, 0, 0)
      user = vfsAs(f, 1000, 1000)
      all = nfs4_prot.ACCESS4_READ | nfs4_prot.ACCESS4_LOOKUP | nfs4_prot.ACCESS4_MODIFY |
            nfs4_prot.ACCESS4_EXTEND | nfs4_prot.ACCESS4_DELETE
      rootAccess <- nfs { root.access(null, root.getRootInode, all) }
      userAccess <- nfs { user.access(null, user.getRootInode, all) }
    yield
      rootAccess should be (all)
      userAccess should be (nfs4_prot.ACCESS4_READ | nfs4_prot.ACCESS4_LOOKUP)

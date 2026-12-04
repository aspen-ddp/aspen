package io.github.aspen_ddp.aspen.amoebafs.nfs

import org.dcache.nfs.v4.xdr.nfs4_prot
import org.dcache.oncrpc4j.rpc.{ReplyQueue, RpcAuthTypeUnix, RpcCall, RpcTransport}
import org.dcache.oncrpc4j.xdr.Xdr

import java.net.InetSocketAddress
import java.nio.channels.CompletionHandler

object TestRpcCall:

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

  /** An NFSv4 call from `uid`/`gid` (and `gids`) */
  def apply(uid: Int, gid: Int, gids: Array[Int] = Array.empty): RpcCall =
    val cred = new RpcAuthTypeUnix(uid, gid, gids, 0, "test")
    new RpcCall(nfs4_prot.NFS4_PROGRAM, nfs4_prot.NFS_V4, cred, StubTransport)

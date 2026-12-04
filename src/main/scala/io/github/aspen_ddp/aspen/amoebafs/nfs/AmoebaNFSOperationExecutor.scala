package io.github.aspen_ddp.aspen.amoebafs.nfs

import org.dcache.nfs.v4.{CompoundContext, MDSOperationExecutor}
import org.dcache.nfs.v4.xdr.{nfs_argop4, nfs_resop4}

/** Runs each operation with one load of each inode it uses (`AmoebaNFS.sharingLoads`). nfs4j asks for an inode's
  * attributes several times per operation: for the operation's own checks, for PseudoFs's access checks, and for the
  * change itself.
  *
  * Per operation, not per COMPOUND: a GETATTR after a WRITE must see the write, and each operation what other servers
  * committed before it.
  */
class AmoebaNFSOperationExecutor(vfs: AmoebaNFS) extends MDSOperationExecutor:

  override def execute(context: CompoundContext, args: nfs_argop4): nfs_resop4 =
    vfs.sharingLoads(super.execute(context, args))

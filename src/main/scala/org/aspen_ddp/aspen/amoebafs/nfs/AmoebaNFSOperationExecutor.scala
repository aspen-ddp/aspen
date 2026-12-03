package org.aspen_ddp.aspen.amoebafs.nfs

import org.dcache.nfs.v4.{CompoundContext, MDSOperationExecutor}
import org.dcache.nfs.v4.xdr.{nfs_argop4, nfs_opnum4, nfs_resop4}

/** Runs each READ, WRITE and GETATTR with one load of its inode (`AmoebaNFS.sharingLoads`). nfs4j asks for the
  * attributes up to three times per operation: for the operation's own checks and for PseudoFs's access checks.
  *
  * Only these operations: they ask for attributes before they change anything, so no shared load can miss the
  * operation's own change. Per operation, not per COMPOUND: a GETATTR after a WRITE must see the write, and each
  * operation what other servers committed before it.
  */
class AmoebaNFSOperationExecutor(vfs: AmoebaNFS) extends MDSOperationExecutor:

  override def execute(context: CompoundContext, args: nfs_argop4): nfs_resop4 = args.argop match
    case nfs_opnum4.OP_READ | nfs_opnum4.OP_WRITE | nfs_opnum4.OP_GETATTR =>
      vfs.sharingLoads(super.execute(context, args))
    case _ => super.execute(context, args)

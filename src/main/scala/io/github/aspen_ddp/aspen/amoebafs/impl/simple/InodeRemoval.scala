package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.amoebafs.{FileSystem, Inode, InodePointer, Timespec}
import io.github.aspen_ddp.aspen.amoebafs.error.InvalidInode

import scala.concurrent.{ExecutionContext, Future}

/** Removes links to inodes and, with the last one, the inode */
object InodeRemoval:

  /** Stages in `tx` the removal of one link to `iptr`, along with the caller's change of the entry that held it: the
    * link count decrement or, for the last link, the deletion of the inode (`prepareDeleteInode`). So the count is
    * right once the entry is gone (POSIX unlink). The outer future completes once staged, the inner one when the
    * inode's resources are freed in this process.
    *
    * An inode already gone has no link to remove, and nothing is staged: either a concurrent unlink took the entry and
    * the inode after the caller read the entry, and the caller's requirement on the entry aborts `tx`, or the entry
    * dangles, and its removal is all there is to do.
    */
  def prepareRemoveLink(fs: FileSystem, iptr: InodePointer)(using tx: Transaction): Future[Future[Unit]] =
    given ExecutionContext = fs.executionContext
    SimpleBaseFile.stageInodeChange(fs, iptr): (inode, revision) =>
      if inode.links <= 1 then
        prepareDeleteInode(fs, iptr, inode, revision).map(ffreed => (None, ffreed))
      else
        val updated = inode.update(links = Some(inode.links - 1), ctime = Some(Timespec.now))
        tx.overwrite(iptr.pointer, revision, updated.toArray)
        Future.successful((Some(updated), Future.unit))
    .recover:
      case _: InvalidInode => Future.unit

  /** Stages in `tx` the deletion of `iptr`'s inode, which must still be `inode`, at `revision`, when `tx` commits:
    * removes it from the inode table, deletes the inode object and has its implementation stage the deletion of the
    * content it owns, which is thus that of the deleted inode. The inner future completes when the content is freed in
    * this process. Fails with UnknownFileImplementation, staging nothing, if that implementation is not registered:
    * the content would be leaked.
    */
  def prepareDeleteInode(fs: FileSystem, iptr: InodePointer, inode: Inode, revision: ObjectRevision)
                        (using tx: Transaction): Future[Future[Unit]] =
    given ExecutionContext = fs.executionContext
    for
      implementation <- Future.fromTry(fs.implementationOf(inode))
      fcontentFreed <- implementation.prepareContentDeletion(fs, inode)
      _ <- fs.inodeTable.delete(iptr)
    yield
      tx.bumpVersion(iptr.pointer, revision)
      tx.setRefcount(iptr.pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 0))
      fcontentFreed

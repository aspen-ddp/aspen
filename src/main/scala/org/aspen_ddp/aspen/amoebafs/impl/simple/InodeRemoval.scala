package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.Transaction
import org.aspen_ddp.aspen.common.objects.{ObjectRefcount, ObjectRevision}
import org.aspen_ddp.aspen.amoebafs.{DirectoryInode, FileInode, FileSystem, Inode, InodePointer, Timespec}
import org.aspen_ddp.aspen.amoebafs.error.InvalidInode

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
    * removes it from the inode table, deletes the inode object and enrolls the deletion of the content it owns. The
    * content root enrolled is thus the one the deleted inode held. The inner future completes when the content
    * is freed in this process.
    */
  def prepareDeleteInode(fs: FileSystem, iptr: InodePointer, inode: Inode, revision: ObjectRevision)
                        (using tx: Transaction): Future[Future[Unit]] =
    given ExecutionContext = fs.executionContext
    for
      fcontentFreed <- prepareContentDeletion(fs, inode)
      _ <- fs.inodeTable.delete(iptr)
    yield
      tx.bumpVersion(iptr.pointer, revision)
      tx.setRefcount(iptr.pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 0))
      fcontentFreed

  /** Stages in `tx` the enrollment of the task that deletes the content `inode` owns. The outer future completes once
    * staged, the inner one when the deletion finishes in this process.
    */
  private def prepareContentDeletion(fs: FileSystem, inode: Inode)(using tx: Transaction): Future[Future[Unit]] =
    given ExecutionContext = fs.executionContext
    inode match
      case f: FileInode if f.contents.orootObject.isDefined =>
        SimpleFileContent.DeleteFileContentTask.prepareTask(fs, f.contents)
      case d: DirectoryInode if d.contents.orootObject.isDefined =>
        SimpleDirectory.DeleteDirectoryContentTask.prepareTask(fs, d.contents)
      case _ => Future.successful(Future.unit)

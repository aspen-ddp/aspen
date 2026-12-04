package io.github.aspen_ddp.aspen.amoebafs

import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import scala.concurrent.{ExecutionContext, Future}

object InodeTable {
  val NullInode = 0L
  val RootInode = 1L
}

trait InodeTable {

  val fs: FileSystem

  /** Allocates `inode` from the inode allocator for what is created in `directory`. Future completes when the
    * transaction is ready for commit
    */
  def prepareInodeAllocation(inode: Inode, directory: DirectoryPointer)(using tx: Transaction): Future[InodePointer]

  /** Removes the Inode from the table. This method does NOT decrement the reference count on the Inode object. */
  def delete(pointer: InodePointer)(using tx: Transaction): Future[Unit]

  /** The inode's pointer. Can be None for a moment for an inode another server has just created */
  def lookup(inodeNumber: Long): Future[Option[InodePointer]]

  def lookupRoot(): Future[DirectoryPointer] = {
    given ExecutionContext = fs.executionContext

    lookup(InodeTable.RootInode).map(_.get.asInstanceOf[DirectoryPointer])
  }
}

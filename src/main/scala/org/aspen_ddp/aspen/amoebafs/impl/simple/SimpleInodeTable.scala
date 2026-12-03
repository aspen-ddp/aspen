package org.aspen_ddp.aspen.amoebafs.impl.simple

import scala.language.implicitConversions
import org.aspen_ddp.aspen.client.Transaction
import org.aspen_ddp.aspen.client.tkvl.{PutRequirement, RootManager, TieredKeyValueList}
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, Value}
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate.DoesNotExist
import org.aspen_ddp.aspen.amoebafs.{DirectoryPointer, FileSystem, Inode, InodePointer, InodeTable}

import scala.concurrent.{ExecutionContext, Future}

/** `settledRoot` is the root of the same tree as `root`, for lookups. It makes settled reads, so that they find every inode
  * whose creation was acknowledged, by any server
  */
class SimpleInodeTable(
                      val fs: FileSystem,
                      val root: RootManager,
                      settledRoot: RootManager
                      ) extends InodeTable {

  given ExecutionContext = fs.executionContext

  protected val rnd = new java.util.Random

  protected val table = new TieredKeyValueList(fs.client, root)

  // Not used for writes as well: those would read every tier from the stores (RootManager.forWrites)
  private val settledTable = new TieredKeyValueList(fs.client, settledRoot)

  protected var nextInodeNumber: Long = rnd.nextLong()

  protected def allocateInode(): Long = synchronized {
    val t = nextInodeNumber
    nextInodeNumber += 1
    t
  }

  protected def selectNewInodeAllocationPosition(): Unit = synchronized {
    nextInodeNumber = rnd.nextLong()

    while (nextInodeNumber == InodeTable.NullInode)
      nextInodeNumber = rnd.nextLong()
  }

  override def prepareInodeAllocation(inode: Inode, directory: DirectoryPointer)
                                     (using tx: Transaction): Future[InodePointer] = {

    // Jump to new location if the transaction fails for any reason
    tx.result.failed.foreach( _ => selectNewInodeAllocationPosition() )

    val inodeNumber = allocateInode()
    val updatedInode = inode.update(inodeNumber=Some(inodeNumber))
    val key = Key(inodeNumber)

    for {
      settings <- fs.effectiveSettings(directory)
      allocator <- fs.allocator(settings.inodeAllocator.value)
      ptr <- allocator.allocateDataObject(updatedInode.toArray)
      iptr = InodePointer(inode.fileType, inodeNumber, ptr)
      _ <- table.set(key, Value(iptr.toArray), requirement = PutRequirement.MustNotExist)
    } yield {
      iptr
    }
  }

  /** Removes the Inode from the table. This method does NOT decrement the reference count on the Inode object. */
  override def delete(pointer: InodePointer)(using tx: Transaction): Future[Unit] = {
    table.delete(Key(pointer.number))
  }

  override def lookup(inodeNumber: Long): Future[Option[InodePointer]] = {
    for {
      ovs <- settledTable.get(Key(inodeNumber))
    } yield {
      ovs match {
        case None => None
        case Some(vs) => Some(InodePointer(vs.value.bytes))
      }
    }
  }
}

package org.aspen_ddp.aspen.amoebafs

import java.util.UUID

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import org.aspen_ddp.aspen.client.{AspenClient, CorruptedObject, InvalidObject, ObjectAllocator, ObjectAllocatorId,
  RegisteredTypeFactory, RetryStrategy}
import org.aspen_ddp.aspen.client.internal.allocation.{GroupObjectAllocator, PoolObjectAllocator}
import org.aspen_ddp.aspen.common.ida.IDA
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.common.transaction.TransactionId
import org.aspen_ddp.aspen.compute.TaskExecutor
import org.aspen_ddp.aspen.amoebafs.error.{CorruptedInode, InvalidInode, UnknownAllocator, UnknownFileImplementation,
  UnsuitableDataAllocator, UnusableImplementation}
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

trait FileSystem extends Logging {
  val uuid: UUID

  def readInode(inodeNumber: Long): Future[(Inode, InodePointer, ObjectRevision)] = {
    given ExecutionContext = executionContext
    inodeTable.lookup(inodeNumber).flatMap {
      case None => Future.failed(InvalidInode(inodeNumber))
      case Some(iptr) => readInode(iptr)
    }
  }
  def readInode(iptr: InodePointer): Future[(Inode, InodePointer, ObjectRevision)] = readInode(iptr, settled = false)

  /** With `settled`, the result includes every change acknowledged before the read, by any server. An ordinary read can
    * miss one that the stores have not applied yet. A settled read waits for the transactions changing the inode, so it
    * is for reads that show other servers' changes. Reads for a transaction need not be: its requirements catch a stale one.
    *
    * The inode's revision proves that its transaction committed, as stores apply no other. The client is told so.
    * Every change of a directory's entries or a file's content writes the inode too, so ordinary reads of those
    * objects that follow, in any pool, wait for that transaction to be applied and show it. They can miss one before it
    * that the stores of those objects have not applied either. That is rare, and accepted.
    *
    * What an inode leads to needs no settled reads to be as new as the inode if it is in the inode's pool, as a store
    * applies a transaction's objects together. Content trees (see ContentTrees) and a file's segments can be in other
    * pools.
    */
  def readInode(iptr: InodePointer, settled: Boolean): Future[(Inode, InodePointer, ObjectRevision)] = {
    given ExecutionContext = executionContext

    val reader = if settled then client.settledReader else client
    reader.read(iptr.pointer).transform {
      case Success(dos) =>
        client.txStatusCache.transactionCommitted(TransactionId(dos.revision.lastUpdateTxUUID))
        Try(Inode(client, dos.data)) match
          case Success(inode) => Success((inode, iptr, dos.revision))
          case Failure(cause) =>
            logger.error(s"Undecodable Inode: $iptr, $cause")
            Failure(CorruptedInode(iptr.number, cause))

      case Failure(e: InvalidObject) if e.provesDeletion =>
        Failure(InvalidInode(iptr.number))

      case Failure(e: CorruptedObject) =>
        // ObjectPointers encode logical location and stores migrate transparently, so a corrupted read
        // is not evidence of a stale pointer. Nothing to re-resolve through the inode table.
        logger.error(s"Corrupted Inode: $iptr")
        Failure(e)

      case Failure(cause) =>
        logger.error(s"Unexpected error encountered during load of inode $iptr, $cause")
        Failure(cause)
    }
  }

  def loadRoot()(using ec: ExecutionContext): Future[Directory] = {
    inodeTable.lookupRoot() flatMap { pointer => loadDirectory(pointer) }
  }

  /** The file with inode number `inodeNumber`, or None when there is none: the inode table holds no such number or the
    * inode it points to was deleted (InvalidInode). Every other failure, transient ones included, fails the future so
    * callers can tell a missing inode from one that could not be read.
    *
    * A live object, or a pointer seen before, saves reading the inode table: an inode leaves
    * the table in the transaction that deletes it, so one that can still be read is still the table's. If it was
    * deleted, the table is read, since another inode may have reused the number.
    */
  def lookup(inodeNumber: Long): Future[Option[BaseFile]] = {
    given ExecutionContext = executionContext

    def load(iptr: InodePointer): Future[Option[BaseFile]] =
      lookup(iptr).map(Some(_)).recover { case _: InvalidInode => None }

    def loadFromTable(): Future[Option[BaseFile]] = inodeTable.lookup(inodeNumber).flatMap {
      case None => Future.successful(None)
      case Some(iptr) => load(iptr)
    }

    files.getIfPresent(inodeNumber).map(_.pointer).orElse(seenPointers.getIfPresent(inodeNumber)) match {
      case None => loadFromTable()
      case Some(iptr) => load(iptr).flatMap {
        case None => loadFromTable()
        case found => Future.successful(found)
      }
    }
  }

  def lookup(iptr: InodePointer)(using ec: ExecutionContext): Future[BaseFile] = iptr match {
    case ptr: DirectoryPointer => loadDirectory(ptr)
    case ptr: FilePointer => loadFile(ptr)
    case ptr: SymlinkPointer => loadSymlink(ptr)
    case ptr: UnixSocketPointer => loadUnixSocket(ptr)
    case ptr: FIFOPointer => loadFIFO(ptr)
    case ptr: CharacterDevicePointer => loadCharacterDevice(ptr)
    case ptr: BlockDevicePointer => loadBlockDevice(ptr)
  }

  /** The registered implementation `inode` names. Fails with UnknownFileImplementation if its UUID is not registered,
    * or not for an implementation of its file type
    */
  private[amoebafs] def implementationOf(inode: Inode): Try[FileImplementation[InodePointer, Inode, BaseFile]] =
    implementation(inode.typeUUID, inode.fileType) match
      case Success(i) =>
        // Its file type determines its type parameters
        Success(i.asInstanceOf[FileImplementation[InodePointer, Inode, BaseFile]])
      case Failure(_) =>
        val err = UnknownFileImplementation(inode.inodeNumber, inode.typeUUID)
        logger.error(err.getMessage)
        Failure(err)

  /** The implementation of `fileType` registered under `typeUUID`, else fails with UnusableImplementation */
  private[amoebafs] def implementation(typeUUID: UUID, fileType: FileType.Value): Try[FileImplementation[?, ?, ?]] =
    client.typeRegistry.getType[RegisteredTypeFactory](typeUUID) match
      case Some(i: FileImplementation[?, ?, ?]) if i.fileType == fileType => Success(i)
      case _ => Failure(UnusableImplementation(typeUUID, fileType))

  /** The live object of `pointer`'s inode, shared by every caller that loads it while it is reachable, so that its
    * operations are serialised by one op queue (SimpleBaseFile). A cached object is refreshed before it is returned,
    * which costs the same single inode read as a fresh load, so callers always see the inode's current state.
    * Fails with InvalidInode, dropping the cached object, if the inode was deleted.
    */
  private def doLoad[FileType <: BaseFile](pointer: InodePointer)(using ec: ExecutionContext): Future[FileType] = {
    sawPointer(pointer)
    val cachedOrLoading = synchronized {
      getCachedFile(pointer) match {
        case Some(f) => Left(f)
        case None =>
          loading.get(pointer.number) match {
            case Some(f) => Right(f)
            case None =>
              val f = readInode(pointer, settled = true).flatMap { (inode, _, revision) =>
                Future.fromTry(implementationOf(inode)).flatMap(_.load(this, pointer, inode, revision))
              }.map { file =>
                // Cached before it leaves `loading`, so no concurrent load creates a second object
                synchronized { cacheFile(file) }
                file
              }
              loading += (pointer.number -> f)
              // Successful or not: a failed load left here would fail every later load of this inode
              f.onComplete { _ =>
                synchronized {
                  if loading.get(pointer.number).contains(f) then
                    loading -= pointer.number
                }
              }
              Right(f)
          }
      }
    }
    cachedOrLoading match {
      case Right(f) => f.map(_.asInstanceOf[FileType])
      case Left(cached) =>
        cached.refresh().transform {
          case Success(_) => Success(cached.asInstanceOf[FileType])
          case Failure(e: InvalidInode) =>
            synchronized {
              if getCachedFile(pointer).exists(_ eq cached) then
                files.invalidate(pointer.number)
            }
            Failure(e)
          case Failure(e) => Failure(e)
        }
    }
  }

  def loadDirectory(pointer: DirectoryPointer)(using ec: ExecutionContext): Future[Directory] = {
    doLoad[Directory](pointer)
  }

  def loadFile(pointer: FilePointer)(using ec: ExecutionContext): Future[File] = {
    doLoad[File](pointer)
  }

  def loadSymlink(pointer: SymlinkPointer)(using ec: ExecutionContext): Future[Symlink] = {
    doLoad[Symlink](pointer)
  }

  def loadUnixSocket(pointer: UnixSocketPointer)(using ec: ExecutionContext): Future[UnixSocket] = {
    doLoad[UnixSocket](pointer)
  }

  def loadFIFO(pointer: FIFOPointer)(using ec: ExecutionContext): Future[FIFO] = {
    doLoad[FIFO](pointer)
  }

  def loadCharacterDevice(pointer: CharacterDevicePointer)(using ec: ExecutionContext): Future[CharacterDevice] = {
    doLoad[CharacterDevice](pointer)
  }

  def loadBlockDevice(pointer: BlockDevicePointer)(using ec: ExecutionContext): Future[BlockDevice] = {
    doLoad[BlockDevice](pointer)
  }

  /** Live file objects by inode number. Weak values keep an object exactly as long as something (a file handle, an
    * in-flight operation) still uses it. Guarded by this, together with `loading`.
    */
  private val files: Cache[Long, BaseFile] = Scaffeine().weakValues().build[Long, BaseFile]()
  private var loading: Map[Long, Future[BaseFile]] = Map()

  /** Pointers by inode number, for lookups by number. NFS clients name a file by its number from the LOOKUP, CREATE or
    * READDIR on, and each of those has its pointer. One may be of an inode deleted since
    */
  private val seenPointers: Cache[Long, InodePointer] = Scaffeine().maximumSize(64 * 1024).build[Long, InodePointer]()

  private[amoebafs] def sawPointer(pointer: InodePointer): Unit = seenPointers.put(pointer.number, pointer)

  /** The cached object for `pointer`'s inode. Inode numbers can be reused after a deletion, so an object cached under
    * the same number for a different inode object does not count.
    */
  private def getCachedFile(pointer: InodePointer): Option[BaseFile] =
    files.getIfPresent(pointer.number).filter(_.pointer.pointer.id == pointer.pointer.id)

  /** The live object of `pointer`'s inode, if this process uses it. Not refreshed */
  private[amoebafs] def liveFile(pointer: InodePointer): Option[BaseFile] = getCachedFile(pointer)

  private def cacheFile(file: BaseFile): Unit = files.put(file.pointer.number, file)

  /** The implementation for a new inode of `fileType` in `directory`. Nothing else decides it. Must be of that type.
    * Fails with UnusableImplementation if the directory's settings name one this process lacks
    */
  private[amoebafs] def newInodeImplementation(directory: Directory,
                                               fileType: FileType.Value): Future[FileImplementation[?, ?, ?]]

  /** The settings for what is created in `directory`: its own, or else those of its nearest ancestor with one.
    * Includes every change this server has reported as made. Any other is included once its gossip arrives, or within a
    * minute (DirectorySettingsCache): those of other servers, and one reported as failed that did commit.
    *
    * Fails with InvalidInode if it finds the directory deleted, with CircularAncestors if its ancestors form a
    * circle, and with CorruptedInode if the root lacks an allocator. While their entries are cached, it does not look
    */
  def effectiveSettings(directory: DirectoryPointer): Future[EffectiveSettings] =
    given ExecutionContext = executionContext
    settingsCache.chain(directory): ancestor =>
      readInode(ancestor, settled = true).map: (inode, _, _) =>
        val dir = inode.asInstanceOf[DirectoryInode]
        (dir.settings, dir.oparent)
    .map(EffectiveSettings(_))

  /** Whatever changes a directory's settings or parent must invalidate its entry once that has committed, before
    * reporting success
    */
  private[amoebafs] def settingsCache: DirectorySettingsCache

  /** Fails with UnknownAllocator if there is no such pool or group */
  private[amoebafs] def allocator(id: ObjectAllocatorId): Future[ObjectAllocator] = FileSystem.allocator(client, id)

  /** The IDA of every segment allocated from `id`. Fails with UnsuitableDataAllocator if it is a group without a fixed
    * one
    */
  private[amoebafs] def dataIDA(id: ObjectAllocatorId): Future[IDA] =
    given ExecutionContext = executionContext
    allocator(id).map(FileSystem.fixedIDA)

  /** The segment size of new files with the data allocator `id`. Must be at or below its maxObjectSize, or writes that
    * fill a segment fail.
    */
  private[amoebafs] def segmentSizeFor(id: ObjectAllocatorId): Future[Int]

  def shutdown(): Unit

  private[amoebafs] def retryStrategy: RetryStrategy
  private[amoebafs] def taskExecutor: TaskExecutor
  private[amoebafs] def client: AspenClient
  private[amoebafs] def executionContext: ExecutionContext
  private[amoebafs] def inodeTable: InodeTable
}

object FileSystem {

  /** Namespace under which filesystem *names* are registered in the client's namespaced UUID
   *  registry. The registered id then maps, in the object registry, to that filesystem's root
   *  object -- the same two-hop path storage pools, hosts, and device sets use.
   */
  val RegistryNamespace: String = "filesystem"

  /** The node size of directory trees and the inode table. Every lookup, create and delete reads whole nodes, and only
    * the upper tiers are cached, so larger nodes make each of them slower as the tree fills. A node this size
    * holds over 100 entries.
    */
  val NamespaceNodeSize: Int = 16 * 1024

  /** Fails with UnknownAllocator if there is no such pool or group */
  private[amoebafs] def allocator(client: AspenClient, id: ObjectAllocatorId): Future[ObjectAllocator] =
    given ExecutionContext = client.clientContext
    client.getAllocator(id).recover:
      case _: NoSuchElementException => throw UnknownAllocator(id)

  /** The IDA of every object from `allocator`. Throws UnsuitableDataAllocator if it is a group without a fixed one */
  private[amoebafs] def fixedIDA(allocator: ObjectAllocator): IDA =
    val oida = allocator match
      case p: PoolObjectAllocator => Some(p.pool.ida)
      case g: GroupObjectAllocator => g.state.ida
      case _ => None
    oida.getOrElse(throw UnsuitableDataAllocator(allocator.allocatorId))
}

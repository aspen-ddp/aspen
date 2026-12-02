package org.aspen_ddp.aspen.amoebafs

import java.util.UUID

import org.aspen_ddp.aspen.client.{AspenClient, CorruptedObject, InvalidObject, ObjectAllocator, ObjectAllocatorId, RetryStrategy}
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.compute.TaskExecutor
import org.aspen_ddp.aspen.amoebafs.error.{CorruptedInode, InvalidInode}
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

trait FileSystem extends Logging {
  val uuid: UUID

  private var openFiles: Map[Long, File] = Map()

  def readInode(inodeNumber: Long): Future[(Inode, InodePointer, ObjectRevision)] = {
    given ExecutionContext = executionContext
    inodeTable.lookup(inodeNumber).flatMap {
      case None => Future.failed(InvalidInode(inodeNumber))
      case Some(iptr) => readInode(iptr)
    }
  }
  def readInode(iptr: InodePointer): Future[(Inode, InodePointer, ObjectRevision)] = {
    given ExecutionContext = executionContext

    client.read(iptr.pointer).transform {
      case Success(dos) =>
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
    */
  def lookup(inodeNumber: Long): Future[Option[BaseFile]] = {
    given ExecutionContext = executionContext
    inodeTable.lookup(inodeNumber).flatMap {
      case None => Future.successful(None)
      case Some(iptr) => lookup(iptr).map(Some(_)).recover { case _: InvalidInode => None }
    }
  }

  def lookup(iptr: InodePointer)(using ec: ExecutionContext): Future[BaseFile] =  {
    getCachedFile(iptr.number) match {
      case Some(f) => Future.successful(f)
      case None =>
        iptr match {
          case ptr: DirectoryPointer => loadDirectory(ptr)
          case ptr: FilePointer =>
            synchronized { openFiles.get(iptr.number) } match {
              case Some(file) => Future.successful(file)
              case None => loadFile(ptr)
            }
          case ptr: SymlinkPointer => loadSymlink(ptr)
          case ptr: UnixSocketPointer => loadUnixSocket(ptr)
          case ptr: FIFOPointer => loadFIFO(ptr)
          case ptr: CharacterDevicePointer => loadCharacterDevice(ptr)
          case ptr: BlockDevicePointer => loadBlockDevice(ptr)
        }
    }
  }

  private def doLoad[
    PointerType <: InodePointer,
    InodeType <: Inode,
    FileType <: BaseFile](pointer: PointerType,
                          createFn: (FileSystem, PointerType, InodeType, ObjectRevision) => Future[FileType])(using ec: ExecutionContext): Future[FileType] = {
    getCachedFile(pointer.number) match {
      case Some(f) => Future.successful(f.asInstanceOf[FileType])
      case None => synchronized {
        loading.get(pointer.number) match {
          case Some(f) => f.map(base => base.asInstanceOf[FileType])
          case None =>
            val f = readInode(pointer).flatMap { t =>
              val (inode, _, revision) = t
              createFn(this, pointer, inode.asInstanceOf[InodeType], revision)
            }
            loading += (pointer.number -> f)
            // Successful or not: a failed load left here would fail every later load of this inode
            f.onComplete { _ =>
              synchronized {
                if loading.get(pointer.number).contains(f) then
                  loading -= pointer.number
              }
            }
            f
        }
      }
    }
  }

  def loadDirectory(pointer: DirectoryPointer)(using ec: ExecutionContext): Future[Directory] = {
    doLoad[DirectoryPointer, DirectoryInode, Directory](pointer, fileFactory.createDirectory)
  }

  def loadFile(pointer: FilePointer)(using ec: ExecutionContext): Future[File] = {
    doLoad[FilePointer, FileInode, File](pointer, fileFactory.createFile)
  }

  def loadSymlink(pointer: SymlinkPointer)(using ec: ExecutionContext): Future[Symlink] = {
    doLoad[SymlinkPointer, SymlinkInode, Symlink](pointer, fileFactory.createSymlink)
  }

  def loadUnixSocket(pointer: UnixSocketPointer)(using ec: ExecutionContext): Future[UnixSocket] = {
    doLoad[UnixSocketPointer, UnixSocketInode, UnixSocket](pointer, fileFactory.createUnixSocket)
  }

  def loadFIFO(pointer: FIFOPointer)(using ec: ExecutionContext): Future[FIFO] = {
    doLoad[FIFOPointer, FIFOInode, FIFO](pointer, fileFactory.createFIFO)
  }

  def loadCharacterDevice(pointer: CharacterDevicePointer)(using ec: ExecutionContext): Future[CharacterDevice] = {
    doLoad[CharacterDevicePointer, CharacterDeviceInode, CharacterDevice](pointer, fileFactory.createCharacterDevice)
  }

  def loadBlockDevice(pointer: BlockDevicePointer)(using ec: ExecutionContext): Future[BlockDevice] = {
    doLoad[BlockDevicePointer, BlockDeviceInode, BlockDevice](pointer, fileFactory.createBlockDevice)
  }

  protected def getCachedFile(inodeNumber: Long): Option[BaseFile] = None
  protected def cacheFile(file: BaseFile): Unit = ()
  private var loading: Map[Long, Future[BaseFile]] = Map()

  protected val fileFactory: FileFactory

  def openFileHandle(file: File): FileHandle
  def closeFileHandle(fh: FileHandle): Unit

  /** Size of the data objects holding a file's content when the file does not choose its own. Implementations must
    * keep it at or below the segment allocator's maxObjectSize, or writes that fill a segment fail.
    */
  def defaultSegmentSize: Int
  def defaultFileIndexNodeSize(iter: Int): Int

  def shutdown(): Unit

  private[amoebafs] def retryStrategy: RetryStrategy
  private[amoebafs] def taskExecutor: TaskExecutor
  private[amoebafs] def defaultInodeAllocator: ObjectAllocator
  private[amoebafs] def defaultSegmentAllocator(): Future[ObjectAllocator]
  private[amoebafs] def defaultFileContentTierAllocator(tier: Int): Future[ObjectAllocator]
  private[amoebafs] def client: AspenClient
  private[amoebafs] def executionContext: ExecutionContext
  private[amoebafs] def getObjectAllocator(id: ObjectAllocatorId): Future[ObjectAllocator]
  private[amoebafs] def inodeTable: InodeTable
}

object FileSystem {

  /** Namespace under which filesystem *names* are registered in the client's namespaced UUID
   *  registry. The registered id then maps, in the object registry, to that filesystem's root
   *  object -- the same two-hop path storage pools, hosts, and device sets use.
   *
   *  Distinct from `register` / `getRegisteredFileSystem` below, which are an in-memory map of
   *  the filesystems this process has loaded.
   */
  val RegistryNamespace: String = "filesystem"

  private var loadedFileSystems = Map[UUID, FileSystem]()

  def register(fs: FileSystem): Unit = synchronized {
    loadedFileSystems += (fs.uuid -> fs)
  }

  def getRegisteredFileSystem(uuid: UUID): Option[FileSystem] = synchronized {
    loadedFileSystems.get(uuid)
  }
}

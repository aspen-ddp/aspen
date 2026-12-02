package org.aspen_ddp.aspen.amoebafs.impl.simple

import java.nio.charset.StandardCharsets
import java.util.UUID
import org.aspen_ddp.aspen.client.tkvl.{NodeSizeExceeded, PutRequirement, TieredKeyValueList}
import org.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, Transaction}
import org.aspen_ddp.aspen.common.objects.{Key, ObjectRefcount, ObjectRevision, Value}
import org.aspen_ddp.aspen.compute.{DurableTask, DurableTaskPointer, DurableTaskFactory, SteppedDurableTask, TaskExecutor}
import org.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import org.aspen_ddp.aspen.amoebafs.{DirectoryKey, DirectoryPointer, FileSystem, Inode, InodePointer}
import org.aspen_ddp.aspen.amoebafs.error.{DirectoryEntryExists, InvalidInode, NameTooLong}

import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions
import scala.util.{Failure, Success}

object CreateFileTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("48A4F255-7B78-4D7F-B8AB-D9301B8CDA40")

  private[simple] val FileSystemUUIDKey  = Key(1)
  private[simple] val DirectoryInodeKey  = Key(2)
  private[simple] val InodeKey           = Key(3)
  private[simple] val FileNameKey        = Key(4)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val fsUUID = byte2uuid(state(FileSystemUUIDKey).value.bytes)
    val ptr = InodePointer(state(DirectoryInodeKey).value.bytes).asInstanceOf[DirectoryPointer]
    val inode = Inode(client, state(InodeKey).value.bytes)
    val fileName = new String(state(FileNameKey).value.bytes, StandardCharsets.UTF_8)
    val fs = FileSystem.getRegisteredFileSystem(fsUUID).get

    new CreateFileTask(pointer, fs, ptr, fileName, inode)

  /** Stages in `tx` the enrollment of the task. The outer future completes once staged, the inner one with the new
    * inode's pointer, or fails with DirectoryEntryExists if `fileName` exists by the time the task inserts it, or
    * with NameTooLong if no directory node can hold it. Callers bound the name first (`Directory.requireNameFits`).
    */
  def prepareTask(fileSystem: FileSystem,
                  directoryPointer: DirectoryPointer,
                  fileName: String,
                  inode: Inode)(using tx: Transaction): Future[Future[InodePointer]] =
    given ExecutionContext = fileSystem.executionContext
    val (stepKey, stepValue) = SteppedDurableTask.getInitialContent(Map.empty)
    val istate = List(
      stepKey -> stepValue.bytes,
      FileSystemUUIDKey -> uuid2byte(fileSystem.uuid),
      DirectoryInodeKey -> directoryPointer.toArray,
      InodeKey -> inode.toArray,
      FileNameKey -> fileName.getBytes(StandardCharsets.UTF_8))
    fileSystem.taskExecutor.prepareTask(this, istate).map: fresult =>
      fresult.map:
        case Some(iptr: InodePointer) => iptr
        case Some(e: InvalidInode) => throw e
        case Some(e: NameTooLong) => throw e
        case _ => throw DirectoryEntryExists(directoryPointer, fileName)


/** Allocates the inode, then inserts it into the directory under `fileName`. The insert never replaces an entry: if
  * the name exists by then (a concurrent create of it won), the step frees the inode instead and the task's result
  * is None, which `prepareTask` reports as DirectoryEntryExists. An insert that can never fit (NodeSizeExceeded, which
  * `Directory.requireNameFits` keeps names short enough to avoid) frees it too, rather than being retried forever.
  */
class CreateFileTask(
  taskPointer: DurableTaskPointer,
  val fs: FileSystem,
  val directoryPointer: DirectoryPointer,
  val fileName: String,
  val inode: Inode
) extends SteppedDurableTask(taskPointer, fs.client):

  override def resultFromState(state: Map[String, Array[Byte]]): Option[AnyRef] =
    if state.contains("exists") then
      None
    else if state.contains("directoryGone") then
      Some(InvalidInode(directoryPointer.number))
    else if state.contains("tooLong") then
      Some(NameTooLong(fileName))
    else
      Some(InodePointer(state("newFilePointer")))

  def allocateInode(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    fs.inodeTable.prepareInodeAllocation(inode).map: iptr =>
      state.updated("newFilePointer", iptr.toArray)

  def addToDirectory(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    val newFile = InodePointer(state("newFilePointer"))
    val rootMgr = new SimpleDirectoryRootManager(fs.client, directoryPointer.pointer)
    val tkvl = new TieredKeyValueList(fs.client, rootMgr)
    val fkey = DirectoryKey.entryKey(fileName)

    // The name exists, cannot fit, or the directory is gone: free the step-1 inode instead of inserting it. Only the
    // task state and the inode table know the inode, and its content tree has no root object yet, so nothing else
    // needs freeing
    def rollback(outcome: String): Future[Map[String, Array[Byte]]] =
      for
        (_, _, revision) <- fs.readInode(newFile)
        _ <- fs.inodeTable.delete(newFile)
      yield
        tx.bumpVersion(newFile.pointer, revision)
        tx.setRefcount(newFile.pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 0))
        state.updated(outcome, Array[Byte](1))

    // After the insert, which may write the inode itself (the directory's first entry)
    def touch(): Future[Map[String, Array[Byte]]] =
      SimpleDirectory.prepareTouch(fs, directoryPointer).map(_ => state)

    // An insert that loses a race aborts on MustNotExist; the step's retry then reads the entry and rolls back.
    // NodeSizeExceeded is thrown before anything is staged, and would fail every retry
    def insert(f: => Future[Unit]): Future[Map[String, Array[Byte]]] =
      Future.delegate(f).transformWith:
        case Failure(_: NodeSizeExceeded) => rollback("tooLong")
        case Failure(e) => Future.failed(e)
        case Success(_) => touch()

    val value = Value(newFile.toArray)
    tkvl.getContainingNode(fkey).transformWith:
      // Only proof of deletion: any other failure of the directory read is retried
      case Failure(e: InvalidObject) if e.provesDeletion && e.pointer.id == directoryPointer.pointer.id =>
        rollback("directoryGone")
      case Failure(e) => Future.failed(e)
      case Success(None) => insert(tkvl.set(fkey, value, requirement = PutRequirement.MustNotExist))
      case Success(Some(node)) => node.get(fkey) match
        case None => insert(node.set(fkey, value, requirement = PutRequirement.MustNotExist))
        case Some(_) => rollback("exists")

  val steps: Array[(Transaction, Map[String, Array[Byte]], ObjectRevision) => Future[Map[String, Array[Byte]]]] =
    Array(allocateInode, addToDirectory)

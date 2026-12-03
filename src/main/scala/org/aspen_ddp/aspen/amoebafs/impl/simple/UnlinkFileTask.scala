package org.aspen_ddp.aspen.amoebafs.impl.simple

import java.util.UUID
import org.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, Transaction}
import org.aspen_ddp.aspen.common.objects.{Key, ObjectRefcount, ObjectRevision}
import org.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, SteppedDurableTask, TaskExecutor}
import org.aspen_ddp.aspen.common.util.{byte2int, byte2uuid, int2byte, uuid2byte}
import org.aspen_ddp.aspen.amoebafs.{DirectoryInode, FileInode, FileSystem, Inode, InodePointer, Timespec}
import org.aspen_ddp.aspen.amoebafs.error.InvalidInode

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}
import scala.language.implicitConversions

object UnlinkFileTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("B02539DC-3AE1-4E50-B52B-A5EFA6B5B330")

  private[simple] val FileSystemUUIDKey = Key(1)
  private[simple] val InodePointerKey   = Key(2)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val fsUUID = byte2uuid(state(FileSystemUUIDKey).value.bytes)
    val ptr = InodePointer(state(InodePointerKey).value.bytes)
    val fs = FileSystem.getRegisteredFileSystem(fsUUID).get

    new UnlinkFileTask(pointer, fs, ptr)

  def prepareTask(fileSystem: FileSystem,
                  inodePointer: InodePointer)(using tx: Transaction): Future[Future[Option[AnyRef]]] =
    val (stepKey, stepValue) = SteppedDurableTask.getInitialContent(Map.empty)
    val istate = List(
      stepKey -> stepValue.bytes,
      FileSystemUUIDKey -> uuid2byte(fileSystem.uuid),
      InodePointerKey -> inodePointer.toArray
    )
    fileSystem.taskExecutor.prepareTask(this, istate)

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
    fs.readInode(iptr).transformWith:
      case Success((inode, _, revision)) if inode.links <= 1 => prepareDeleteInode(fs, iptr, inode, revision)
      case Success((inode, _, revision)) =>
        val updated = inode.update(links = Some(inode.links - 1), ctime = Some(Timespec.now))
        tx.overwrite(iptr.pointer, revision, updated.toArray)
        Future.successful(Future.unit)
      case Failure(_: InvalidInode) => Future.successful(Future.unit)
      case Failure(err) => Future.failed(err)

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


/** Removes one link to an inode, for entries that go with their whole directory (DeleteDirectoryContentTask); any other
  * entry's removal removes the link itself (`UnlinkFileTask.prepareRemoveLink`).
  * The task owns the link count decrement and frees the inode's
  * resources once the count reaches zero, so callers must not decrement the link count themselves.
  */
class UnlinkFileTask(
  taskPointer: DurableTaskPointer,
  val fs: FileSystem,
  val iptr: InodePointer
) extends SteppedDurableTask(taskPointer, fs.client):

  /** An inode already gone has no link to remove: the step records that and step 2 skips the deletion */
  def decrementLinkCount(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    fs.readInode(iptr).map: (inode, _, revision) =>
      val newLinks = inode.links - 1
      tx.overwrite(iptr.pointer, revision, inode.update(links = Some(newLinks), ctime = Some(Timespec.now)).toArray)
      state.updated("updatedLink", int2byte(newLinks))
    .recover:
      case _: InvalidInode => state.updated("updatedLink", int2byte(-1))

  /** Once the last link is gone: removes the inode from the inode table, deletes the inode object and enrolls the
    * deletion of the content the inode owns, all in the step's transaction, so the content task is enrolled exactly
    * once and only with the inode's removal. The inode is read fresh and its revision is required, so the content
    * root enrolled is the one the deleted inode held: an open handle growing the file aborts the step.
    *
    * The decision rests on that fresh read, not on step 1's count: a hard link committed between the steps brings
    * the count back above zero, and the inode stays. A step 1 that left links behind skips the read, since the
    * unlink that takes the count to zero deletes the inode. Two unlinks can each take it to zero (a hard link
    * between them), so the inode may already be gone: the other one deleted it.
    */
  def checkForDeletion(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    if byte2int(state("updatedLink")) != 0 then
      Future.successful(state)
    else
      fs.readInode(iptr).flatMap: (inode, _, revision) =>
        if inode.links != 0 then
          Future.successful(state)
        else
          UnlinkFileTask.prepareDeleteInode(fs, iptr, inode, revision).map: ffreed =>
            // Each attempt of this step replaces the last, so the attempt that commits sets it last
            contentFreed.set(ffreed)
            state
      .recover:
        case _: InvalidInode => state

  /** Completes once the content deletion this task enrolled has finished in this process as well. A task resumed
    * after the step committed elsewhere has nothing to wait for. Lazy, so it is ready for steps run before this
    * class's constructor completes
    */
  private lazy val contentFreed = new AtomicReference[Future[Unit]](Future.unit)

  override def completed: Future[Option[AnyRef]] =
    super.completed.flatMap: result =>
      contentFreed.get.transform(_ => Success(result))

  val steps: Array[(Transaction, Map[String, Array[Byte]], ObjectRevision) => Future[Map[String, Array[Byte]]]] =
    Array(decrementLinkCount, checkForDeletion)

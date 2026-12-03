package org.aspen_ddp.aspen.amoebafs

import org.aspen_ddp.aspen.client.tkvl.{Root, SinglePoolNodeAllocator}
import org.aspen_ddp.aspen.client.{FatalReadError, StopRetrying, Transaction, TransactionCreationError}
import org.aspen_ddp.aspen.common.objects.{IntegerKeyOrdering, ObjectRevision}
import org.aspen_ddp.aspen.amoebafs.error.{DirectoryEntryDoesNotExist, DirectoryEntryExists, DirectoryNotEmpty, InvalidInode, HardLinkToDirectory, IsADirectory, MoveIntoOwnSubtree, NameTooLong, NotADirectory}
import org.aspen_ddp.aspen.amoebafs.impl.simple.CreateFileTask
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future, Promise}

trait Directory extends BaseFile with Logging {
  val pointer: DirectoryPointer
  val fs: FileSystem

  private given ExecutionContext = fs.executionContext

  def getInode(): Future[(DirectoryInode, ObjectRevision)] =
    fs.readInode(pointer).map(t => (t._1.asInstanceOf[DirectoryInode], t._3))

  /** The entry `name`, or this directory for "." and its parent for "..". The root is its own parent, as in POSIX */
  def lookup(name: String): Future[Option[InodePointer]] = name match
    case "." => Future.successful(Some(pointer))
    case ".." => getInode().map( _._1.oparent.orElse(Some(pointer)) )
    case _ => getEntry(name)

  def isEmpty(): Future[Boolean]

  /** Stages a requirement, writing nothing, that the directory still has no entries when `tx` commits, so an entry
    * inserted concurrently aborts it. Yields false, staging nothing, if it has entries now. Guards the content tree's
    * nodes only: the caller must also require the inode's revision as read before this call (a first entry, or any
    * change of the tree's root, writes the inode).
    */
  def prepareRequireEmpty()(using tx: Transaction): Future[Boolean]

  /** Every entry, in READDIR cookie order (see DirectoryKey) */
  def getContents(): Future[List[DirectoryEntry]]

  /** Up to `max` entries whose READDIR cookies (see DirectoryKey) are above `cookie`, as (cookie, name, pointer) in
    * cookie order. Reads only the tree nodes holding them, and those on the way down to the first.
    */
  def listAfter(cookie: Long, max: Int): Future[List[(Long, String, InodePointer)]]

  def getEntry(name: String): Future[Option[InodePointer]]

  /** The entry `name` and its revision, as `prepareRequireEntries` checks it */
  def getEntryRevision(name: String): Future[Option[(InodePointer, ObjectRevision)]]

  /** Requires, at commit, that each entry is still at its revision as given, writing nothing. Fails, aborting the
    * transaction, if an entry read is not at its revision. The transaction must not otherwise change these entries.
    */
  def prepareRequireEntries(entries: List[(String, ObjectRevision)])(using tx: Transaction): Future[Unit]

  /** Stages a new entry `name` linking `pointer`, adding a link to its inode with `incref`. Never replaces: fails with
    * DirectoryEntryExists if `name` exists, and the insert requires the name still absent at commit (POSIX link).
    * Every staging of a new name (this, `prepareMoveIn`, `prepareRename` and the creates) fails with NameTooLong for
    * a name over `Directory.MaxNameLength`, staging nothing.
    */
  def prepareInsert(name: String, pointer: InodePointer, incref: Boolean=true)(using tx: Transaction): Future[Unit]

  def prepareDelete(name: String, decref: Boolean=true)(using tx: Transaction): Future[Future[Unit]]

  /** Stages the removal of entry `name` by a move: the inode keeps its links. The entry is deleted under its
    * KeyRevision as read, the pin, and the result is the pointer it held, so the move re-inserts exactly the inode the
    * commit removes. Fails with DirectoryEntryDoesNotExist if there is no such entry.
    */
  def prepareMoveOut(name: String)(using tx: Transaction): Future[InodePointer]

  /** Stages the insert of `pointer` as entry `name` by a move: the inode keeps its links. An existing entry is
    * replaced and unlinked, but only as POSIX rename allows: a directory replaces only an empty
    * directory and a non-directory only a non-directory, else NotADirectory, IsADirectory or DirectoryNotEmpty.
    */
  def prepareMoveIn(name: String, pointer: InodePointer)(using tx: Transaction): Future[Unit]

  /** Renames entry `oldName` to `newName`, replacing an existing `newName` as POSIX rename does (see `prepareMoveIn`).
    * Renaming an entry to its own name changes nothing, but still fails with DirectoryEntryDoesNotExist if it is missing.
    * The renamed inode is not written, so its ctime does not change. POSIX leaves that to the implementation, and
    * stamping it would cost every rename an inode write that can collide with writes to the file.
    */
  def prepareRename(oldName: String, newName: String)(using tx: Transaction): Future[Unit]

  /** Stages a new entry `name` linking `file`. Fails with DirectoryEntryExists if `name` exists, and with
    * HardLinkToDirectory if `file` is a directory.
    */
  def prepareHardLink(name: String, file: BaseFile)(using tx: Transaction): Future[Unit]

  private def retryUntilSuccessfulOr[T](prepare: Transaction => Future[T])
                                       (checkForErrors: => Future[Unit]): Future[T] = {
    def onFail(err: Throwable): Future[Unit] =

      err match
        case e: InvalidInode => throw StopRetrying(e)
        case e: FatalReadError => throw StopRetrying(e)
        case e: NameTooLong => throw StopRetrying(e)
        case e: TransactionCreationError => throw StopRetrying(e)
        case e: DirectoryNotEmpty => throw StopRetrying(e)
        case e: HardLinkToDirectory => throw StopRetrying(e)
        case _ =>
          logger.info(s"retryUntilSuccessOr error $err")
          refresh().recover {
            case e: InvalidInode => throw StopRetrying(e)
            case other => throw other
          }.flatMap(_ => checkForErrors)
    fs.client.transactUntilSuccessfulWithRecovery(onFail) { tx =>
      prepare(tx)
    }
  }

  private def retryCreation[T](prepare: Transaction => Future[Future[T]]): Future[T] =
    val p = Promise[T]()

    def onFail(err: Throwable): Future[Unit] =
      err match
        case e: InvalidInode => throw StopRetrying(e)
        case e: FatalReadError => throw StopRetrying(e)
        case e: NameTooLong => throw StopRetrying(e)
        case e: TransactionCreationError => throw StopRetrying(e)
        case e: DirectoryEntryExists => throw StopRetrying(e)
        case _ => refresh().recover:
          case e: InvalidInode => throw StopRetrying(e)
          case other => throw other

    val fcreate = fs.client.transactUntilSuccessfulWithRecovery(onFail): tx =>
      prepare(tx)

    fcreate.foreach: ft =>
      ft.foreach(p.success)
      ft.failed.foreach(p.failure)

    fcreate.failed.foreach(p.failure)

    p.future

  def insert(name: String, fpointer: InodePointer, incref: Boolean=true): Future[Unit] =
    def onFail(err: Throwable): Future[Unit] =
      err match
        case e: InvalidInode => throw StopRetrying(e)
        case e: FatalReadError => throw StopRetrying(e)
        case e: NameTooLong => throw StopRetrying(e)
        case e: TransactionCreationError => throw StopRetrying(e)
        case e: DirectoryNotEmpty => throw StopRetrying(e)
        case e: DirectoryEntryExists => throw StopRetrying(e)
        case _ =>
          logger.info(s"insert error $err")
          refresh().recover:
            case e: InvalidInode => throw StopRetrying(e)
            case other => throw other

    fs.client.transactUntilSuccessfulWithRecovery(onFail): tx =>
      prepareInsert(name, fpointer, incref)(using tx)

  def delete(name: String, decref: Boolean=true): Future[Future[Unit]] = {
    retryUntilSuccessfulOr { tx =>
      given Transaction = tx
      prepareDelete(name, decref)
    }{
      getEntry(name).map {
        case None =>  throw StopRetrying(DirectoryEntryDoesNotExist(pointer, name))
        case Some(_) =>
      }
    }
  }

  def rename(oldName: String, newName: String): Future[Unit] = {
    def onFail(err: Throwable): Future[Unit] =
      err match
        case e: InvalidInode => throw StopRetrying(e)
        case e: FatalReadError => throw StopRetrying(e)
        case e: NameTooLong => throw StopRetrying(e)
        case e: TransactionCreationError => throw StopRetrying(e)
        case e: DirectoryNotEmpty => throw StopRetrying(e)
        case e: DirectoryEntryExists => throw StopRetrying(e)
        case e: DirectoryEntryDoesNotExist => throw StopRetrying(e)
        case e: IsADirectory => throw StopRetrying(e)
        case e: NotADirectory => throw StopRetrying(e)
        case _ =>
          logger.info(s"rename error $err")
          refresh().recover:
            case e: InvalidInode => throw StopRetrying(e)
            case other => throw other

    fs.client.transactUntilSuccessfulWithRecovery(onFail) { tx =>
      given Transaction = tx
      prepareRename(oldName, newName)
    }
  }

  def hardLink(name: String, f: BaseFile): Future[Unit] = {
    retryUntilSuccessfulOr { tx =>
      given Transaction = tx
      prepareHardLink(name, f)
    }{
      getEntry(name).map {
        case None =>
        case Some(_) => throw StopRetrying(DirectoryEntryExists(pointer, name))
      }
    }
  }

  def createDirectory(name: String, mode: Int, uid: Int, gid: Int): Future[DirectoryPointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateDirectory(name, mode, uid, gid)

  def createFile(name: String, mode: Int, uid: Int, gid: Int): Future[FilePointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateFile(name, mode, uid, gid)

  def createSymlink(name: String, mode: Int, uid: Int, gid: Int, link: String): Future[SymlinkPointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateSymlink(name, mode, uid, gid, link)

  def createUnixSocket(name: String, mode: Int, uid: Int, gid: Int): Future[UnixSocketPointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateUnixSocket(name, mode, uid, gid)

  def createFIFO(name: String, mode: Int, uid: Int, gid: Int): Future[FIFOPointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateFIFO(name, mode, uid, gid)

  def createCharacterDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int): Future[CharacterDevicePointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateCharacterDevice(name, mode, uid, gid, rdev)

  def createBlockDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int): Future[BlockDevicePointer] =
    retryCreation: tx =>
      given Transaction = tx
      prepareCreateBlockDevice(name, mode, uid, gid, rdev)

  def prepareSetParentDirectory(parent: Directory)(using tx: Transaction, ec: ExecutionContext): Unit =
    // One read of the cached state: an inode paired with a later revision would pass the overwrite's revision check and
    // discard the change that revision made
    val (inode, revision) = inodeState
    val updatedInode = inode.asInstanceOf[DirectoryInode].setParentDirectory(Some(parent.pointer)).update(ctime = Some(Timespec.now))

    tx.overwrite(pointer.pointer, revision, updatedInode.toDataBuffer)

    tx.result.foreach: _ =>
      setCachedInode(updatedInode, tx.revision)

  /** Stages the creation of `newInode` as entry `name`. Fails with DirectoryEntryExists if the name exists now; the
    * inner future, with the new pointer, fails with it too if the name exists by the time the task inserts it. Fails
    * with NameTooLong before enrolling the task if `name` is too long (`Directory.requireNameFits`).
    */
  private def prepareCreateInode(name: String, newInode: Inode)(using tx: Transaction): Future[Future[InodePointer]] =
    Directory.requireNameFits(name).flatMap(_ => getEntry(name)).flatMap:
      case Some(_) => Future.failed(DirectoryEntryExists(this.pointer, name))
      case None => CreateFileTask.prepareTask(fs, pointer, name, newInode)

  def prepareCreateDirectory(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[Future[DirectoryPointer]] =
    for
      // The new tree's nodes live in this directory's pool, so its node size must fit that pool's limit
      pool <- fs.client.getStoragePool(pointer.pointer.poolId)
      root = Root(0, DirectoryKey.ordering, None, SinglePoolNodeAllocator.forPool(fs.client, pool))
      fptr <- prepareCreateInode(name, DirectoryInode.init(mode, uid, gid, Some(pointer), None, root))
    yield
      fptr.map(_.asInstanceOf[DirectoryPointer])

  def prepareCreateFile(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[Future[FilePointer]] =
    for
      // The new tree's nodes live in this directory's pool, so its node size must fit that pool's limit
      pool <- fs.client.getStoragePool(pointer.pointer.poolId)
      root = Root(0, IntegerKeyOrdering, None, SinglePoolNodeAllocator.forPool(fs.client, pool))
      fptr <- prepareCreateInode(name, FileInode.init(mode, uid, gid, root))
    yield
      fptr.map(_.asInstanceOf[FilePointer])

  def prepareCreateSymlink(name: String, mode: Int, uid: Int, gid: Int, link: String)(using tx: Transaction): Future[Future[SymlinkPointer]] =
    prepareCreateInode(name, SymlinkInode.init(mode, uid, gid, link)).map(_.map(_.asInstanceOf[SymlinkPointer]))

  def prepareCreateUnixSocket(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[Future[UnixSocketPointer]] =
    prepareCreateInode(name, UnixSocketInode.init(mode, uid, gid)).map(_.map(_.asInstanceOf[UnixSocketPointer]))

  def prepareCreateFIFO(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[Future[FIFOPointer]] =
    prepareCreateInode(name, FIFOInode.init(mode, uid, gid)).map(_.map(_.asInstanceOf[FIFOPointer]))

  def prepareCreateCharacterDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int)(using tx: Transaction): Future[Future[CharacterDevicePointer]] =
    prepareCreateInode(name, CharacterDeviceInode.init(mode, uid, gid, rdev)).map(_.map(_.asInstanceOf[CharacterDevicePointer]))

  def prepareCreateBlockDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int)(using tx: Transaction): Future[Future[BlockDevicePointer]] =
    prepareCreateInode(name, BlockDeviceInode.init(mode, uid, gid, rdev)).map(_.map(_.asInstanceOf[BlockDevicePointer]))
}

object Directory:
  /** The longest entry name, in UTF-8 bytes (POSIX NAME_MAX, ENAMETOOLONG). An unbounded name could fit no node of
    * the directory's tree, and its insert would fail on every retry. A node of about 2 KiB holds an entry of this
    * length along with the keys bounding it, so names of this length fit even a 4 KiB-slice pool's directories. A
    * create whose name still fits no node fails with NameTooLong rather than retrying (`CreateFileTask`).
    */
  val MaxNameLength: Int = 255

  /** Fails with NameTooLong if `name` is longer than `MaxNameLength` UTF-8 bytes. Every insert of an entry checks it
    * before reading or staging anything.
    */
  def requireNameFits(name: String): Future[Unit] =
    if name.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MaxNameLength then
      Future.failed(NameTooLong(name))
    else
      Future.unit

  /** Moves entry `oldName` of `src` to `newName` in `dst`, a different directory, retrying until it commits. Each
    * attempt reads both entries afresh (see `prepareMove`). As POSIX rename, and as `rename` within one directory,
    * an existing `newName` is replaced and unlinked on every attempt. Fails with DirectoryEntryDoesNotExist if
    * `oldName` is gone, and with DirectoryNotEmpty, NotADirectory or IsADirectory if POSIX rename refuses to replace
    * `newName` (see `prepareMoveIn`).
    */
  def move(src: Directory, oldName: String, dst: Directory, newName: String): Future[Unit] =
    given ExecutionContext = src.fs.executionContext

    def onFail(err: Throwable): Future[Unit] = err match
      case e: InvalidInode => throw StopRetrying(e)
      case e: DirectoryEntryExists => throw StopRetrying(e)
      case e: DirectoryEntryDoesNotExist => throw StopRetrying(e)
      case e: DirectoryNotEmpty => throw StopRetrying(e)
      case e: IsADirectory => throw StopRetrying(e)
      case e: NotADirectory => throw StopRetrying(e)
      case e: MoveIntoOwnSubtree => throw StopRetrying(e)
      case e: FatalReadError => throw StopRetrying(e)
      case e: NameTooLong => throw StopRetrying(e)
      case e: TransactionCreationError => throw StopRetrying(e)
      case _ =>
        val checked = for
          _ <- Future.sequence(List(src.refresh(), dst.refresh()))
          oldf <- src.getEntry(oldName)
        yield
          if oldf.isEmpty then
            throw StopRetrying(DirectoryEntryDoesNotExist(src.pointer, oldName))
        // A removed directory stops the retry, as in the other onFail handlers: no later attempt can commit
        checked.recover:
          case e: InvalidInode => throw StopRetrying(e)

    src.fs.client.transactUntilSuccessfulWithRecovery(onFail): tx =>
      prepareMove(src, oldName, dst, newName)(using tx)

  /** Stages the move of the entry `oldName` of `src` to `newName` in `dst`, a different directory. The returned
    * future completes once everything is staged, so the caller commits only then.
    *
    * The source entry is read and deleted under its KeyRevision (`prepareMoveOut`), which pins the transaction, and
    * the pointer it held is the one moved: a concurrent replacement of the entry aborts the attempt rather than
    * moving an inode no longer under the name. A moved directory has its parent pointer rewritten at its inode's
    * revision as read here; any other moved inode is not written, nor its ctime changed (see `prepareRename`). The
    * destination entry is inserted under `DoesNotExist`, or under the KeyRevision of an
    * entry it replaces, which is unlinked. When both names link the same file, nothing changes (POSIX), and the
    * transaction only requires that both entries are still as read.
    */
  def prepareMove(src: Directory,
                  oldName: String,
                  dst: Directory,
                  newName: String)(using tx: Transaction): Future[Unit] =
    given ExecutionContext = src.fs.executionContext
    for
      osrc <- src.getEntryRevision(oldName)
      odst <- dst.getEntryRevision(newName)
      _ <- (osrc, odst) match
        // Both names link the same file: POSIX rename does nothing. Committed only if both entries are still as
        // read, so the no-op is decided on one state of the two directories
        case (Some((sp, srev)), Some((dp, drev))) if sp.number == dp.number =>
          for
            _ <- src.prepareRequireEntries(List(oldName -> srev))
            _ <- dst.prepareRequireEntries(List(newName -> drev))
          yield
            tx.replaySafe("move between two links of one file only checks both entries")
        case _ => prepareMoveEntry(src, oldName, dst, newName)
    yield
      ()

  private def prepareMoveEntry(src: Directory,
                               oldName: String,
                               dst: Directory,
                               newName: String)(using tx: Transaction): Future[Unit] =
    given ExecutionContext = src.fs.executionContext
    for
      iptr <- src.prepareMoveOut(oldName)
      _ <- iptr match
        // Fails before staging any write of the moved inode: moving into itself would also overwrite it in
        // prepareMoveIn (an empty tree's first node), and that collision would retry forever
        case dptr: DirectoryPointer if dptr.number == dst.pointer.number =>
          Future.failed(MoveIntoOwnSubtree(dptr))
        case dptr: DirectoryPointer =>
          for
            moved <- src.fs.loadDirectory(dptr)
            _ <- moved.refresh()
          yield
            moved.prepareSetParentDirectory(dst)
        case _ => Future.unit
      _ <- dst.prepareMoveIn(newName, iptr)
      _ <- iptr match
        case dptr: DirectoryPointer => prepareRequireNotAncestor(dptr, dst)
        case _ => Future.unit
    yield
      ()

  /** Fails with MoveIntoOwnSubtree if `moved` is `dst` or one of its ancestors. Each directory on the chain from `dst`
    * to the root is required at its revision as read here, so a concurrent move that changes the chain (e.g. moving
    * `dst` under `moved` while `moved` moves under `dst`) aborts one of the two. A chain inode this transaction already
    * overwrites is already required at its revision. Called after everything else is staged, so a later write of a
    * chain inode cannot conflict with its lock, and an inode this transaction overwrites was read before the walk.
    */
  private def prepareRequireNotAncestor(moved: DirectoryPointer, dst: Directory)(using tx: Transaction): Future[Unit] =
    given ExecutionContext = dst.fs.executionContext
    def walk(dptr: DirectoryPointer): Future[Unit] =
      if dptr.number == moved.number then
        Future.failed(MoveIntoOwnSubtree(moved))
      else
        dst.fs.readInode(dptr).flatMap: (inode, _, revision) =>
          if !tx.updates(dptr.pointer) then
            tx.sharedLockRevision(dptr.pointer, revision)
          inode.asInstanceOf[DirectoryInode].oparent match
            case None => Future.unit
            case Some(parent) => walk(parent)
    walk(dst.pointer)

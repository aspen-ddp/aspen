package org.aspen_ddp.aspen.amoebafs

import org.aspen_ddp.aspen.client.tkvl.NodeSizeExceeded
import org.aspen_ddp.aspen.client.{AllocationError, StopRetrying, Transaction, TransactionCreationError,
  TransactionOutcomeUnknown}
import org.aspen_ddp.aspen.common.objects.ObjectRevision
import org.aspen_ddp.aspen.amoebafs.error.{FSError, InvalidInode, MoveIntoOwnSubtree, NameTooLong}
import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleBaseFile

import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

trait Directory extends BaseFile {
  val pointer: DirectoryPointer
  val fs: FileSystem

  private given ExecutionContext = fs.executionContext

  // Completes when the latest attempt to change this directory's entries has finished, successfully or not
  private var entryChanges: Future[Unit] = Future.unit

  /** Runs `attempt` once the attempts to change this directory that came before it have finished. Each writes
    * the inode (a change of the entries, its mtime), so attempts made together would abort each other.
    */
  protected def inTurn[T](attempt: () => Future[T]): Future[T] = synchronized:
    val result = entryChanges.flatMap(_ => attempt())
    entryChanges = result.transform(_ => Success(()))
    result

  protected def changingEntries: Boolean = synchronized(!entryChanges.isCompleted)

  def getInode(): Future[(DirectoryInode, ObjectRevision)] =
    fs.readInode(pointer).map(t => (t._1.asInstanceOf[DirectoryInode], t._3))

  /** Whether the latest refresh of this directory shows every change acknowledged before it. If not, its entries can
    * lack one that another server has created
    */
  protected def refreshSettled: Boolean

  /** The entry `name`, or this directory for "." and its parent for "..". The root is its own parent, as in POSIX.
    * An entry created before this directory was last refreshed is found, whichever server created it
    */
  def lookup(name: String): Future[Option[InodePointer]] = name match
    case "." => Future.successful(Some(pointer))
    case ".." => getInode().map( _._1.oparent.orElse(Some(pointer)) )
    case _ =>
      // Before the entry is read: a settled refresh that ends later does not make that read see more
      val settled = refreshSettled
      val fentry = getEntry(name).flatMap:
        case None if !settled => fs.readInode(pointer, settled = true).flatMap(_ => getEntry(name))
        case oentry => Future.successful(oentry)
      fentry.map: oentry =>
        oentry.foreach(fs.sawPointer)
        oentry

  /** Changes the settings for what is created in and below this directory from now on. Nothing that exists changes.
    * Creations by this server follow once this completes, those by others usually soon after, and within a minute.
    *
    * Fails, changing nothing, if a setting given cannot be used: with UnknownAllocator, UnsuitableDataAllocator or
    * UnusableImplementation. Also fails, with RootNeedsAllocator, if it would remove an allocator from the root
    */
  def changeSettings(change: SettingsChange): Future[Unit]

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

  /** Stages the removal of entry `name` and, with `decref`, of its link to its inode. A move keeps the link. The entry is
    * deleted under its KeyRevision as read, the pin, and the result is the pointer it held, so a move re-inserts exactly
    * the inode the commit removes, and the completion of `delete`'s inner future. Fails with DirectoryEntryDoesNotExist
    * if there is no such entry.
    */
  def prepareDelete(name: String, decref: Boolean=true)(using tx: Transaction): Future[(InodePointer, Future[Unit])]

  /** Stages the insert of `pointer` as entry `name` by a move: the inode keeps its links. An existing entry is
    * replaced and unlinked, but only as POSIX rename allows: a directory replaces only an empty
    * directory and a non-directory only a non-directory, else NotADirectory, IsADirectory or DirectoryNotEmpty.
    */
  def prepareMoveIn(name: String, pointer: InodePointer)(using tx: Transaction): Future[Unit]

  /** Renames entry `oldName` to `newName`, replacing an existing `newName` as POSIX rename does (see `prepareMoveIn`).
    * Renaming an entry to its own name changes nothing, but still fails with DirectoryEntryDoesNotExist if it is missing.
    * The renamed inode is not written, so its ctime does not change. POSIX leaves that to the implementation, and
    * stamping it would cost every rename an inode write that can collide with writes to the file. The result is the
    * pointer of the renamed inode.
    */
  def prepareRename(oldName: String, newName: String)(using tx: Transaction): Future[InodePointer]

  /** Stages a new entry `name` linking `file`. Fails with DirectoryEntryExists if `name` exists, and with
    * HardLinkToDirectory if `file` is a directory.
    */
  def prepareHardLink(name: String, file: BaseFile)(using tx: Transaction): Future[Unit]

  /** Whether entry `name` exists and links `inode` */
  private def links(name: String, inode: InodePointer): Future[Boolean] =
    getEntry(name).map(_.exists(_.number == inode.number))

  private def retryCreation[T <: InodePointer](name: String)(prepare: Transaction => Future[T]): Future[T] =
    Directory.retrying(this)(prepare)(links(name, _)).map: created =>
      fs.sawPointer(created)
      created

  def insert(name: String, fpointer: InodePointer, incref: Boolean=true): Future[Unit] =
    Directory.retrying(this)(tx => prepareInsert(name, fpointer, incref)(using tx))(_ => links(name, fpointer))

  /** Deletes entry `name` and, with `decref`, removes its link to its inode. Fails with DirectoryEntryDoesNotExist if
    * there is no such entry. The outer future completes once both are done, the inner one when the resources of an
    * inode that lost its last link are freed, or fails if this process could not find out whether the delete committed.
    */
  def delete(name: String, decref: Boolean=true): Future[Future[Unit]] =
    Directory.retrying(this)(tx => prepareDelete(name, decref)(using tx)):
      (removed, _) => links(name, removed).map(!_)
    .map(_._2)

  def rename(oldName: String, newName: String): Future[Unit] =
    Directory.retrying(this)(tx => prepareRename(oldName, newName)(using tx))(links(oldName, _).map(!_)).map(_ => ())

  def hardLink(name: String, f: BaseFile): Future[Unit] =
    Directory.retrying(this)(tx => prepareHardLink(name, f)(using tx))(_ => links(name, f.pointer))

  def createDirectory(name: String, mode: Int, uid: Int, gid: Int): Future[DirectoryPointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateDirectory(name, mode, uid, gid)

  def createFile(name: String, mode: Int, uid: Int, gid: Int): Future[FilePointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateFile(name, mode, uid, gid)

  def createSymlink(name: String, mode: Int, uid: Int, gid: Int, link: String): Future[SymlinkPointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateSymlink(name, mode, uid, gid, link)

  def createUnixSocket(name: String, mode: Int, uid: Int, gid: Int): Future[UnixSocketPointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateUnixSocket(name, mode, uid, gid)

  def createFIFO(name: String, mode: Int, uid: Int, gid: Int): Future[FIFOPointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateFIFO(name, mode, uid, gid)

  def createCharacterDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int): Future[CharacterDevicePointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateCharacterDevice(name, mode, uid, gid, rdev)

  def createBlockDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int): Future[BlockDevicePointer] =
    retryCreation(name): tx =>
      given Transaction = tx
      prepareCreateBlockDevice(name, mode, uid, gid, rdev)

  def prepareSetParentDirectory(parent: Directory)(using tx: Transaction, ec: ExecutionContext): Unit =
    // One read of the cached state: an inode paired with a later revision would pass the overwrite's revision check and
    // discard the change that revision made
    val (inode, revision) = inodeState
    val updatedInode = inode.asInstanceOf[DirectoryInode].setParentDirectory(Some(parent.pointer)).update(ctime = Some(Timespec.now))

    tx.overwrite(pointer.pointer, revision, updatedInode.toDataBuffer)

    tx.result.foreach: _ =>
      installCommitted(revision, updatedInode, tx.revision)

  /** Stages the creation of `newInode` as entry `name`: the inode's allocation, its inode table entry and the directory
    * entry, so all of them exist once `tx` commits, or none. The result is the new inode's pointer, valid once it does.
    * Fails as `prepareInsert` does, before allocating anything if `name` exists.
    */
  def prepareCreateInode(name: String, newInode: Inode)(using tx: Transaction): Future[InodePointer]

  // Looks the settings up more than once, so one racing with a change can mix old and new ones. They are independent
  private def createInode[T <: FileImplementation[?, ?, ?]](name: String, fileType: FileType.Value)
                                                           (initialInode: T => Future[Inode])
                                                           (using tx: Transaction): Future[InodePointer] =
    for
      implementation <- fs.newInodeImplementation(this, fileType)
      inode <- initialInode(implementation.asInstanceOf[T])
      iptr <- prepareCreateInode(name, inode)
    yield
      iptr

  def prepareCreateDirectory(name: String, mode: Int, uid: Int, gid: Int)
                            (using tx: Transaction): Future[DirectoryPointer] =
    createInode[DirectoryImplementation](name, FileType.Directory)(_.createInode(fs, pointer, mode, uid, gid))
      .map(_.asInstanceOf[DirectoryPointer])

  def prepareCreateFile(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[FilePointer] =
    createInode[RegularFileImplementation](name, FileType.File)(_.createInode(fs, pointer, mode, uid, gid))
      .map(_.asInstanceOf[FilePointer])

  def prepareCreateSymlink(name: String, mode: Int, uid: Int, gid: Int, link: String)
                          (using tx: Transaction): Future[SymlinkPointer] =
    Directory.requireLinkTargetFits(link).flatMap: _ =>
      createInode[SymlinkImplementation](name, FileType.Symlink)(_.createInode(fs, pointer, mode, uid, gid, link))
    .map(_.asInstanceOf[SymlinkPointer])

  def prepareCreateUnixSocket(name: String, mode: Int, uid: Int, gid: Int)
                             (using tx: Transaction): Future[UnixSocketPointer] =
    createInode[UnixSocketImplementation](name, FileType.UnixSocket)(_.createInode(fs, pointer, mode, uid, gid))
      .map(_.asInstanceOf[UnixSocketPointer])

  def prepareCreateFIFO(name: String, mode: Int, uid: Int, gid: Int)(using tx: Transaction): Future[FIFOPointer] =
    createInode[FIFOImplementation](name, FileType.FIFO)(_.createInode(fs, pointer, mode, uid, gid))
      .map(_.asInstanceOf[FIFOPointer])

  def prepareCreateCharacterDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int)
                                  (using tx: Transaction): Future[CharacterDevicePointer] =
    createInode[CharacterDeviceImplementation](name, FileType.CharacterDevice):
      _.createInode(fs, pointer, mode, uid, gid, rdev)
    .map(_.asInstanceOf[CharacterDevicePointer])

  def prepareCreateBlockDevice(name: String, mode: Int, uid: Int, gid: Int, rdev: Int)
                              (using tx: Transaction): Future[BlockDevicePointer] =
    createInode[BlockDeviceImplementation](name, FileType.BlockDevice):
      _.createInode(fs, pointer, mode, uid, gid, rdev)
    .map(_.asInstanceOf[BlockDevicePointer])
}

object Directory:
  /** The longest entry name, in UTF-8 bytes (POSIX NAME_MAX, ENAMETOOLONG). An unbounded name could fit no node of
    * the directory's tree, and its insert would fail on every retry. A node of about 2 KiB holds an entry of this
    * length along with the keys bounding it, so names of this length fit even a 4 KiB-slice pool's directories. A
    * new entry whose name still fits no node fails with NameTooLong as well.
    */
  val MaxNameLength: Int = 255

  /** The longest symbolic link target, in UTF-8 bytes: PATH_MAX without its terminating NUL */
  val MaxLinkTargetLength: Int = 4095

  /** Fails with NameTooLong (ENAMETOOLONG) if `target` is longer than `MaxLinkTargetLength` UTF-8 bytes */
  def requireLinkTargetFits(target: String): Future[Unit] =
    if target.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MaxLinkTargetLength then
      Future.failed(NameTooLong(target))
    else
      Future.unit

  /** True if `err`, from an attempt to change a directory, would fail every attempt: the state of the entries or inodes
    * forbids the change (FSError), an object it needs is missing or broken, or its transaction can never be created. An
    * allocation group without pools needs an administrator, and waiting for one would never end
    */
  private def isPermanent(err: Throwable): Boolean = err match
    case _: FSError | _: TransactionCreationError | _: NodeSizeExceeded | _: AllocationError => true
    case _ => SimpleBaseFile.isUnreadableObject(err)

  /** Runs `prepare`, which changes entries of `dirs`, in new transactions until one commits or an attempt fails
    * permanently. Every attempt reads afresh, so a race lost to another change (the entry is gone, the name is taken)
    * shows as the next attempt's own error. Attempts on one directory take turns in this process. A turn ends with its
    * attempt, so a change that keeps failing does not hold up the others while it backs off.
    *
    * An attempt whose outcome stayed unknown may have committed. `made`, given what such an attempt staged, tells from the
    * entries whether it did: the change is then done, and must be neither made again (its name may hold another entry
    * by now) nor fail on its own result.
    *
    * @param alsoWritten directories whose inode the change writes, but not their entries: it takes its turn there too
    */
  private def retrying[T](dirs: Directory*)
                         (prepare: Transaction => Future[T])
                         (made: T => Future[Boolean], alsoWritten: List[Directory] = Nil): Future[T] =
    given ExecutionContext = dirs.head.fs.executionContext

    // What the attempts of unknown outcome staged. Attempts run one at a time
    @volatile var unknown: List[T] = Nil

    def findMade(staged: List[T]): Future[Option[T]] = staged match
      case Nil => Future.successful(None)
      case s :: rest => made(s).flatMap(m => if m then Future.successful(Some(s)) else findMade(rest))

    def change(): Future[T] = findMade(unknown).flatMap:
      case Some(staged) => Future.successful(staged)
      case None =>
        @volatile var ostaged: Option[T] = None
        dirs.head.fs.client.transact: tx =>
          prepare(tx).map: staged =>
            ostaged = Some(staged)
            staged
        .andThen:
          case Failure(_: TransactionOutcomeUnknown) => unknown = unknown ++ ostaged

    def onFail(err: Throwable): Future[Unit] =
      if isPermanent(err) then
        throw StopRetrying(err)
      Future.traverse(dirs)(_.refresh()).map(_ => ()).recover:
        case e if isPermanent(e) => throw StopRetrying(e)

    // In one order, so that two moves between the same directories cannot each wait for the other's turn
    val ordered = (dirs ++ alsoWritten).distinctBy(_.pointer.number).sortBy(_.pointer.number)
    dirs.head.fs.client.retryStrategy.retryUntilSuccessful(onFail):
      ordered.foldRight(() => change())((dir, attempt) => () => dir.inTurn(attempt))()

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
    // A directory moved now, whose parent pointer the move writes. Read before any turn is taken, as turns are taken in
    // order. Each attempt reads the entry again, and reports what is wrong with it
    val fmoved = src.getEntry(oldName).flatMap:
      case Some(dptr: DirectoryPointer) => src.fs.loadDirectory(dptr).map(List(_))
      case _ => Future.successful(Nil)
    .recover { case _ => Nil }

    fmoved.flatMap: moved =>
      retrying(src, dst)(tx => prepareMove(src, oldName, dst, newName)(using tx))(src.links(oldName, _).map(!_), moved)
    .map:
      // Its parent has changed, and so may have the settings it inherits. Other servers are not told: moves are too
      // common for gossip
      case dptr: DirectoryPointer => src.fs.settingsCache.invalidate(dptr.pointer.id)
      case _ => ()

  /** Stages the move of the entry `oldName` of `src` to `newName` in `dst`, a different directory. The returned
    * future completes once everything is staged, so the caller commits only then.
    *
    * The source entry is read and deleted under its KeyRevision (`prepareDelete`), which pins the transaction, and
    * the pointer it held is the one moved: a concurrent replacement of the entry aborts the attempt rather than
    * moving an inode no longer under the name. A moved directory has its parent pointer rewritten at its inode's
    * revision as read here; any other moved inode is not written, nor its ctime changed (see `prepareRename`). The
    * destination entry is inserted under `DoesNotExist`, or under the KeyRevision of an
    * entry it replaces, which is unlinked. When both names link the same file, nothing changes (POSIX), and the
    * transaction only requires that both entries are still as read. The result is the moved pointer.
    */
  def prepareMove(src: Directory,
                  oldName: String,
                  dst: Directory,
                  newName: String)(using tx: Transaction): Future[InodePointer] =
    given ExecutionContext = src.fs.executionContext
    for
      osrc <- src.getEntryRevision(oldName)
      odst <- dst.getEntryRevision(newName)
      moved <- (osrc, odst) match
        // Both names link the same file: POSIX rename does nothing. Committed only if both entries are still as
        // read, so the no-op is decided on one state of the two directories
        case (Some((sp, srev)), Some((dp, drev))) if sp.number == dp.number =>
          for
            _ <- src.prepareRequireEntries(List(oldName -> srev))
            _ <- dst.prepareRequireEntries(List(newName -> drev))
          yield
            tx.replaySafe("move between two links of one file only checks both entries")
            sp
        case _ => prepareMoveEntry(src, oldName, dst, newName)
    yield
      moved

  private def prepareMoveEntry(src: Directory,
                               oldName: String,
                               dst: Directory,
                               newName: String)(using tx: Transaction): Future[InodePointer] =
    given ExecutionContext = src.fs.executionContext
    for
      (iptr, _) <- src.prepareDelete(oldName, decref = false)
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
      iptr

  /** Fails with MoveIntoOwnSubtree if `moved` is `dst` or one of its ancestors. Each directory on the chain from `dst`
    * to the root is required at its revision as read here, so a concurrent move that changes the chain (e.g. moving
    * `dst` under `moved` while `moved` moves under `dst`) aborts one of the two. A chain inode this transaction already
    * overwrites is already required at its revision. Called after everything else is staged, so a later write of a
    * chain inode cannot conflict with its lock, and an inode this transaction overwrites was read before the walk.
    *
    * The failure is final, so only settled reads decide it: another server may just have moved `dst` out of `moved`.
    * The same goes for InvalidInode: it may since have deleted the directory it moved `dst` out of.
    */
  private def prepareRequireNotAncestor(moved: DirectoryPointer, dst: Directory)(using tx: Transaction): Future[Unit] =
    given ExecutionContext = dst.fs.executionContext
    def ancestors(dptr: DirectoryPointer, settled: Boolean): Future[List[(DirectoryPointer, ObjectRevision)]] =
      if dptr.number == moved.number then
        Future.failed(MoveIntoOwnSubtree(moved))
      else
        dst.fs.readInode(dptr, settled).flatMap: (inode, _, revision) =>
          val fabove = inode.asInstanceOf[DirectoryInode].oparent match
            case None => Future.successful(Nil)
            case Some(parent) => ancestors(parent, settled)
          fabove.map((dptr, revision) :: _)

    ancestors(dst.pointer, settled = false).recoverWith:
      case _: MoveIntoOwnSubtree | _: InvalidInode => ancestors(dst.pointer, settled = true)
    .map: chain =>
      for (dptr, revision) <- chain if !tx.updates(dptr.pointer) do
        tx.sharedLockRevision(dptr.pointer, revision)

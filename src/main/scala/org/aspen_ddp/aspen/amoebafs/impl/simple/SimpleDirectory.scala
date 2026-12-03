package org.aspen_ddp.aspen.amoebafs.impl.simple

import scala.language.implicitConversions
import org.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import org.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, StopRetrying, Transaction}
import org.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, KeyValueListNode, NodeSizeExceeded, PutRequirement, Root, TKVLInsert, TieredKeyValueList}
import org.aspen_ddp.aspen.common.objects.{Key, ObjectRevision, Value}
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import org.aspen_ddp.aspen.amoebafs.error.{DirectoryEntryDoesNotExist, DirectoryEntryExists, DirectoryNotEmpty, HardLinkToDirectory,
  InvalidInode, IsADirectory, NameTooLong, NotADirectory, RootNeedsAllocator}
import org.aspen_ddp.aspen.amoebafs.{BaseFile, Directory, DirectoryEntry, DirectoryKey, DirectoryInode,
  DirectoryPointer, FileSystem, FileType, Inode, InodePointer, SettingsChange, SettingsGossip, Timespec}
import scribe.Logging
import org.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskEnrollment, TaskExecutor, TaskSuperseded}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

class SimpleDirectory(override val pointer: DirectoryPointer,
                      cachedInodeRevision: ObjectRevision,
                      initialInode: DirectoryInode,
                      fs: FileSystem) extends SimpleBaseFile(pointer, cachedInodeRevision, initialInode, fs) with Directory with Logging {

  import SimpleDirectory.*
  import DirectoryKey.{entryKey, entryName}

  override def inode: DirectoryInode = super.inode.asInstanceOf[DirectoryInode]

  /** One for this object's life, with its caches. Directory trees are never split by `splitTree`, so upper tiers left
    * stale by another client's changes cost only reads
    */
  private[simple] val trees = new ContentTrees(fs.client, pointer.pointer, initialInode.contents,
    (cache, readWith) => new SimpleDirectoryRootManager(fs.client, pointer.pointer, cache, readWith))

  /** For staging changes */
  def tree: TieredKeyValueList = trees.writes

  private def separateLookups: Boolean = trees.lookups ne trees.writes

  /** For everything shown to a caller or deciding an error (see ContentTrees) */
  protected def lookupTree: TieredKeyValueList = if separateLookups then trees.lookups else tree

  override protected def changing: Boolean = super.changing || changingEntries

  /** Takes its turn with the changes of the entries, which write the inode too. They leave the cached inode behind, so it
    * is read again first. If that fails, the operation finds out itself
    */
  override protected def enqueueOp(op: SimpleBaseFile.FileOperation): Future[Unit] =
    inTurn(() => refresh().transformWith(_ => super.enqueueOp(op)))

  override def changeSettings(change: SettingsChange): Future[Unit] =
    if change.isEmpty then
      Future.unit
    else if change.removesAllocator && inode.oparent.isEmpty then
      // Only the root has no parent
      Future.failed(RootNeedsAllocator())
    else
      for
        _ <- requireUsable(change)
        _ <- enqueueOp(SimpleBaseFile.SetSettings(change))
      yield
        // Only now: whoever hears of the change reads the inode again, and must find it there
        fs.settingsCache.invalidate(pointer.pointer.id)
        fs.client.sendGossip(SettingsGossip.MessageType, SettingsGossip.encode(fs.uuid, pointer.pointer.id))

  /** Fails if a creation could not use one of the settings `change` makes */
  private def requireUsable(change: SettingsChange): Future[Unit] =
    for
      _ <- Future.traverse(List(change.inodeAllocator, change.directoryAllocator).flatMap(_.flatten))(fs.allocator)
      _ <- Future.traverse(change.dataAllocator.flatten.toList)(fs.dataIDA)
      _ <- Future.traverse(change.fileImplementation.flatten.toList): typeUUID =>
        Future.fromTry(fs.implementation(typeUUID, FileType.File))
      _ <- Future.traverse(change.directoryImplementation.flatten.toList): typeUUID =>
        Future.fromTry(fs.implementation(typeUUID, FileType.Directory))
    yield
      ()

  /** Fails `f`'s proof that an object it read is deleted with InvalidInode when this directory is gone, as every
    * operation on a deleted inode fails (NFS STALE). The tree's reads see the removal as a deleted inode (the
    * object holding the root) or a deleted node, reached through a cached root. Checked on that failure only, by
    * reading the inode: a deleted node of a directory still present keeps its own error. That read is settled, as the
    * inode can be in another pool than the node.
    */
  private def goneAsInvalidInode[T](f: Future[T]): Future[T] =
    f.recoverWith:
      case e: InvalidObject if e.provesDeletion =>
        fs.readInode(pointer, settled = true).transform:
          case Failure(gone: InvalidInode) => Failure(gone)
          case _ => Failure(e)

  override def isEmpty(): Future[Boolean] = goneAsInvalidInode:
    lookupTree.foldLeft(true)( (s, t) => s && t.isEmpty)

  /** Nodes as `tree` reads them can still hold entries another server has deleted, or link to nodes it has deleted with
    * them. So only `isEmpty` decides that this directory is not empty, after which no caller tries again
    */
  override def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] = goneAsInvalidInode:
    tree.prepareRequireEmpty().transformWith:
      case Success(false) if separateLookups => requireNotEmpty()
      case Failure(err) if separateLookups && SimpleBaseFile.isUnreadableObject(err) => requireNotEmpty()
      case staged => Future.fromTry(staged)

  /** False, or StaleRead if the directory is empty */
  private def requireNotEmpty(): Future[Boolean] =
    isEmpty().map: empty =>
      if empty then
        throw new StaleRead
      false

  override def getContents(): Future[List[DirectoryEntry]] =
    listAfter(0, Int.MaxValue).map(_.map((_, name, iptr) => DirectoryEntry(name, iptr)))

  override def listAfter(cookie: Long, max: Int): Future[List[(Long, String, InodePointer)]] = goneAsInvalidInode:
    val cookieOf = DirectoryKey.CookieAssigner(cookie)
    val listed = scala.collection.mutable.ListBuffer[(Long, String, InodePointer)]()
    def visit(node: KeyValueListNode, key: Key, vs: ValueState): Future[Unit] =
      cookieOf(key).foreach(c => listed += ((c, entryName(key), InodePointer(vs.value.bytes))))
      Future.unit
    lookupTree.foreachFrom(DirectoryKey.groupKey(cookie), visit, () => listed.size >= max).map(_ => listed.toList)

  override def getEntry(name: String): Future[Option[InodePointer]] = goneAsInvalidInode:
    lookupTree.get(entryKey(name)).map(_.map(vs => InodePointer(vs.value.bytes)))

  override def getEntryRevision(name: String): Future[Option[(InodePointer, ObjectRevision)]] = goneAsInvalidInode:
    lookupTree.get(entryKey(name)).map(_.map(vs => (InodePointer(vs.value.bytes), vs.revision)))

  override def prepareRequireEntries(entries: List[(String, ObjectRevision)])(using tx: Transaction): Future[Unit] =
    goneAsInvalidInode(tree.prepareRequireRevisions(entries.map((name, rev) => entryKey(name) -> rev)))

  override def prepareInsert(name: String,
                             pointer: InodePointer,
                             incref: Boolean)(using tx: Transaction): Future[Unit] =
    prepareNewEntry(name):
      (if incref then prepareIncref(pointer) else Future.unit).map(_ => pointer)
    .map(_ => ())

  override def prepareCreateInode(name: String, newInode: Inode)(using tx: Transaction): Future[InodePointer] =
    prepareNewEntry(name)(fs.inodeTable.prepareInodeAllocation(newInode, pointer))

  /** Stages the insert of an entry `name` for the inode whose link `prepareLink` stages, once `name` is seen absent.
    * Never replaces: the name must still be absent at commit (MustNotExist), so an entry created concurrently (a
    * create, or a rename onto the name) aborts the insert rather than being overwritten. For the pin, see prepareTouch
    * and the incref's inode overwrite
    */
  private def prepareNewEntry(name: String)
                             (prepareLink: => Future[InodePointer])
                             (using tx: Transaction): Future[InodePointer] = goneAsInvalidInode:
    val key = entryKey(name)
    Directory.requireNameFits(name).flatMap(_ => lookupTree.get(key)).flatMap:
      case Some(_) => Future.failed(DirectoryEntryExists(this.pointer, name))
      case None =>
        for
          ptr <- prepareLink
          _ <- Future.delegate(tree.set(key, Value(ptr.toArray), PutRequirement.MustNotExist)).recover:
            case _: NodeSizeExceeded => throw NameTooLong(name)
          _ <- prepareTouch(fs, this.pointer)
        yield
          ptr

  private def prepareIncref(ptr: InodePointer)(using tx: Transaction): Future[Unit] =
    SimpleBaseFile.stageInodeChange(fs, ptr): (inode, revision) =>
      val updated = inode.update(links = Some(inode.links + 1), ctime = Some(Timespec.now))
      tx.overwrite(ptr.pointer, revision, updated.toArray)
      Future.successful((Some(updated), ()))

  /** An entry replaced must be of a type POSIX rename lets `pointer` replace (`checkReplaceable`) */
  override def prepareMoveIn(name: String, pointer: InodePointer)(using tx: Transaction): Future[Unit] =
    goneAsInvalidInode:
      val key = entryKey(name)

      val fcleanupOldEntry = Directory.requireNameFits(name).flatMap(_ => lookupTree.get(key)).flatMap:
        case None => Future.successful(None)
        case Some(vs) =>
          checkReplaceable(name, pointer, InodePointer(vs.value.bytes))
          prepareUnlink(InodePointer(vs.value.bytes)).map(_ => Some(vs.revision))

      // The entry's requirement follows the read above: a name seen absent must still be absent, so a concurrent
      // create of it is never overwritten (its inode would leak), and a replaced entry must be the one unlinked.
      // AtRevision is a pin (KeyRevision with the Insert); for an absent name the pin comes from prepareTouch or the
      // caller's other writes.
      for
        oOldRevision <- fcleanupOldEntry
        requirement = oOldRevision.fold(PutRequirement.MustNotExist)(rev => PutRequirement.AtRevision(rev))
        _ <- tree.set(key, Value(pointer.toArray), requirement)
        _ <- prepareTouch(fs, this.pointer)
      yield ()

  /** POSIX rename's rule for `incoming` replacing `replaced`, the entry `name`: a directory replaces only a directory
    * (else NotADirectory, ENOTDIR) and a non-directory only a non-directory (else IsADirectory, EISDIR). Checked
    * against the same read of the entry that the replacement's requirement binds to.
    */
  private def checkReplaceable(name: String, incoming: InodePointer, replaced: InodePointer): Unit =
    (incoming, replaced) match
      case (_: DirectoryPointer, _: DirectoryPointer) =>
      case (_: DirectoryPointer, _) => throw NotADirectory(this.pointer, name)
      case (_, _: DirectoryPointer) => throw IsADirectory(this.pointer, name)
      case _ =>

  /** Stages the removal of the link to `ptr` that the caller's entry change takes away. The outer future completes
    * once staged, the inner one when the inode's resources are freed in this process.
    *
    * `tx` itself decrements the link count or, with the last link, deletes the inode (`prepareRemoveLink`), so a
    * GETATTR of another link sees the new count once the entry is gone. A directory has exactly one link (see
    * DirectoryInode.init), so it is always deleted, and must be empty. Deleted with the entry, the directory
    * is unusable from the commit on: every insert into it stages `prepareTouch`, whose read of the inode then fails with InvalidInode, and one
    * staged earlier fails on the inode's revision. A directory left in place until a task deleted it would accept
    * inserts (a create, a move into it) whose entries the content deletion then unlinks.
    */
  private def prepareUnlink(ptr: InodePointer)(using tx: Transaction): Future[Future[Unit]] =
    ptr match
      case dptr: DirectoryPointer =>
        // Emptiness is bound to the commit: the inode's revision, read first, covers a change of the tree's root
        // (the first entry of an empty tree writes the inode), and the tier-0 nodes' empty content locks cover an
        // entry inserted into an existing node. An insert writes tree nodes, not the inode, so the inode's revision
        // alone would let a create commit after the emptiness read and be unlinked with the directory's content.
        val fread =
          for
            d <- fs.loadDirectory(dptr)
            (inode, revision) <- d.getInode()
            isEmpty <- d.prepareRequireEmpty()
          yield
            if !isEmpty then throw DirectoryNotEmpty(dptr)
            Some((inode, revision))

        // Already gone: as in prepareRemoveLink, the caller's requirement on the entry decides
        fread.recover { case _: InvalidInode => None }.flatMap:
          case None => Future.successful(Future.unit)
          case Some((inode, revision)) => InodeRemoval.prepareDeleteInode(fs, dptr, inode, revision)

      case _ => InodeRemoval.prepareRemoveLink(fs, ptr)

  override def prepareDelete(name: String,
                             decref: Boolean)(using tx: Transaction): Future[(InodePointer, Future[Unit])] = goneAsInvalidInode {
    val key = entryKey(name)

    def onptr(ovs: Option[ValueState]): Future[(InodePointer, Future[Unit])] = ovs match
      case None => Future.failed(DirectoryEntryDoesNotExist(pointer, name))
      case Some(vs) =>
        val fptr = InodePointer(vs.value.bytes)
        // Only a decref removes the link. Without it (a move) the inode lives on under another entry, so a
        // non-empty directory may go and its inode is left for the move to update.
        for
          // KeyRevision of the entry as read: the pin, and a concurrent change of the entry aborts, so fptr is what
          // the commit deletes. Gone by the time the delete reads its node (a concurrent unlink), nothing is deleted
          // and the pin is missing: fail as if the entry had been absent from the start
          deleted <- tree.deleteIfPresent(key, None, List(KeyValueUpdate.KeyRevision(key, vs.revision)))
          _ <- if deleted then Future.unit else requireAbsent(name)
          ftaskComplete <- if decref then prepareUnlink(fptr) else Future.successful(Future.unit)
          _ <- prepareTouch(fs, pointer)

        yield
          (fptr, ftaskComplete)

    for
      ovs <- lookupTree.get(key)
      result <- onptr(ovs)
    yield
      result
  }

  /** Fails with DirectoryEntryDoesNotExist for an entry looked up, but not found by its delete, or with StaleRead if
    * the delete read nodes from before the entry's creation. It can come to other nodes than the lookup did
    */
  private def requireAbsent(name: String): Future[Unit] =
    val fpresent = if separateLookups then lookupTree.get(entryKey(name)).map(_.isDefined) else Future.successful(false)
    fpresent.map: present =>
      throw (if present then new StaleRead else DirectoryEntryDoesNotExist(pointer, name))

  override def prepareRename(oldName: String, newName: String)(using tx: Transaction): Future[InodePointer] =
    goneAsInvalidInode:
      val oldKey = entryKey(oldName)
      val newKey = entryKey(newName)
      val tr = tree
      for
        _ <- Directory.requireNameFits(newName)
        oold <- lookupTree.get(oldKey)
        // Read once if the names are equal, so a concurrent change cannot make one entry look like two
        onew <- if oldName == newName then Future.successful(oold) else lookupTree.get(newKey)
        old = oold.getOrElse(throw DirectoryEntryDoesNotExist(pointer, oldName))
        _ <- onew match
          // Both names link the same file, or are equal: POSIX rename does nothing. Committed only if both entries are
          // still as read, so the no-op is decided on one state of the directory
          case Some(vs) if InodePointer(vs.value.bytes).number == InodePointer(old.value.bytes).number =>
            tr.prepareRequireRevisions(List(oldKey -> old.revision, newKey -> vs.revision).distinct).map: _ =>
              tx.replaySafe("rename between two links of one file only checks both entries")
          case _ => prepareRenameEntry(tr, oldKey, old, newKey, onew)
      yield
        InodePointer(old.value.bytes)

  private def prepareRenameEntry(tr: TieredKeyValueList,
                                 oldKey: Key,
                                 old: ValueState,
                                 newKey: Key,
                                 onew: Option[ValueState])(using tx: Transaction): Future[Unit] =
    for
      // An entry already under the new name is replaced, if POSIX rename allows: unlink it
      _ <- onew match
        case None => Future.unit
        case Some(vs) =>
          val iptr = InodePointer(vs.value.bytes)
          checkReplaceable(entryName(newKey), InodePointer(old.value.bytes), iptr)
          prepareUnlink(iptr)
      // One batch, so a node is updated once even when deleting the old key joins its node into the new key's.
      // Both keys are written under the state just read: the old one is deleted at its revision as read (the pin;
      // a concurrent change of it aborts, so the value moved is the one read), the new one requires its revision
      // as read, or that it is still absent, so the entry unlinked above is the one replaced
      newInsert = onew match
        case None => TKVLInsert(newKey, old.value, requireDoesNotExist = true)
        case Some(vs) => TKVLInsert(newKey, old.value, requiredRevision = Some(vs.revision))
      _ <- tr.prepareUpdates(List(newInsert), Nil, List(oldKey -> old.revision))
      _ <- prepareTouch(fs, pointer)
    yield
      ()

  override def prepareHardLink(name: String, file: BaseFile)(using tx: Transaction): Future[Unit] =
    file.pointer match
      case dptr: DirectoryPointer => Future.failed(HardLinkToDirectory(dptr))
      case _ => prepareInsert(name, file.pointer)
}

object SimpleDirectory:
  /** An attempt to change a directory read nodes that lack another server's latest change. Not an FSError, so it is
    * made again (Directory.retrying)
    */
  private class StaleRead extends Exception("Directory read before another server's change was applied")

  /** Stages the update of directory `dptr`'s mtime and ctime for a change of its entries, so its inode revision (the
    * NFS change attribute) and mtime move with its content. Staged last, after the tree operation: the tree may write
    * the inode itself (a change of its root), and that write already sets both times, so the inode is not written
    * twice. The overwrite at the revision read is a pin.
    */
  def prepareTouch(fs: FileSystem, dptr: DirectoryPointer)(using tx: Transaction, ec: ExecutionContext): Future[Unit] =
    if tx.updates(dptr.pointer) then
      Future.unit
    else
      fs.readInode(dptr).map: (inode, _, revision) =>
        val now = Timespec.now
        tx.overwrite(dptr.pointer, revision, inode.update(mtime = Some(now), ctime = Some(now)).toDataBuffer)

  /** Deletes the content tree of a directory whose inode is gone. The tree holds no entries: the removal commits only if
    * the directory is empty, and every insert requires its inode. The tree's root is held in the task object, not the
    * inode, since the transaction enrolling the task deletes the inode.
    */
  object DeleteDirectoryContentTask extends DurableTaskFactory:
    private val RootKey: Key = Key(1)

    val typeUUID: UUID = UUID.fromString("c1fb782f-7f13-4921-8ddf-155123445730")

    override def createTask(client: AspenClient,
                            pointer: DurableTaskPointer,
                            revision: ObjectRevision,
                            state: Map[Key, KeyValueObjectState.ValueState],
                            taskExecutor: TaskExecutor): DurableTask =
      new DeleteDirectoryContentTask(client, pointer, TaskEnrollment(client, pointer, state))

    /** Returns a Future that completes when the task creation is prepared for commit of the transaction.
     * The inner future completes when the task finishes
     */
    def prepareTask(fs: FileSystem,
                    root: Root)
                   (using tx: Transaction, ec: ExecutionContext): Future[Future[Unit]] =
      fs.taskExecutor.prepareTask(DeleteDirectoryContentTask, List(RootKey -> root.encode())).map: fcomplete =>
        fcomplete.map(_ => ())

  class DeleteDirectoryContentTask private(client: AspenClient,
                                           val taskPointer: DurableTaskPointer,
                                           enrollment: TaskEnrollment
                                          ) extends DurableTask:

    import DeleteDirectoryContentTask.*

    given ExecutionContext = client.clientContext

    private val promise = Promise[Option[AnyRef]]()

    def completed: Future[Option[AnyRef]] = promise.future

    resume()

    def resume(): Unit =
      // Superseded: another server ran the task too and finished it
      client.retryStrategy.retryUntilSuccessful(_ => enrollment.requireCurrent()
        .recover { case e: TaskSuperseded => throw StopRetrying(e) }):
        new TieredKeyValueList(client, KVObjectRootManager(client, RootKey, taskPointer.kvPointer)).deleteTree(None)
      .onComplete:
        case Success(_) | Failure(_: TaskSuperseded) => promise.success(None)
        case Failure(err) => promise.failure(err)

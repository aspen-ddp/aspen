package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.{AllocationError, FatalReadError, StopRetrying, Transaction, TransactionCreationError,
  TransientReadError}
import org.aspen_ddp.aspen.client.tkvl.{BrokenTree, CorruptedLinkedList, InvalidRoot}
import org.aspen_ddp.aspen.amoebafs.error.{InvalidInode, UnknownAllocator}
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.amoebafs.{BaseFile, BlockDeviceInode, CharacterDeviceInode, DirectoryInode, FileMode,
  FileSystem, Inode, InodePointer, SetAttributes, SettingsChange, Timespec}
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

object SimpleBaseFile {

  /** True if `err` reports a missing, corrupt or broken object (a content segment, a tree node). Reading it again fails
    * the same way unless the file changed and a refresh drops the stale state that led to it.
    */
  private[amoebafs] def isUnreadableObject(err: Throwable): Boolean = err match
    case _: FatalReadError | _: BrokenTree | _: CorruptedLinkedList | _: InvalidRoot => true
    case _ => false

  /** An entry in a file's queue. Entries run one at a time, in order */
  sealed trait Queued

  private class Hold(val until: Future[Unit]) extends Queued {
    val acquired: Promise[Unit] = Promise()
  }

  /** Stages in `tx` a change of `iptr`'s inode that commits along with other objects: a directory entry and the link
    * count. `stage` is given the inode and the revision to require, and yields the inode it stages, or None if it
    * deletes it, with its result.
    *
    * The transaction takes its turn with the operations of the file's live object. Each of those moves the
    * inode's revision, so a steady stream of writes would otherwise abort every attempt. A transaction may hold only one
    * file so: two that each wait for the other's would never end. `tx` must be committed or aborted once staged.
    */
  private[simple] def stageInodeChange[T](fs: FileSystem, iptr: InodePointer)
                                         (stage: (Inode, ObjectRevision) => Future[(Option[Inode], T)])
                                         (using tx: Transaction, ec: ExecutionContext): Future[T] =
    val live = fs.liveFile(iptr)
    val finished = Promise[Unit]()
    val fstaged =
      for
        _ <- live.fold(Future.unit)(_.holdOperations(finished.future))
        (inode, _, revision) <- fs.readInode(iptr)
        (oupdated, result) <- stage(inode, revision)
      yield
        (revision, oupdated, result)
    fstaged.onComplete:
      case Failure(_) => finished.success(())
      case Success((revision, oupdated, _)) => tx.result.onComplete: committed =>
        // Before the next operation runs, so that it neither collides nor takes this for another writer's change
        if committed.isSuccess then
          for file <- live; updated <- oupdated do file.installCommitted(revision, updated, tx.revision)
        finished.success(())
    fstaged.map(_._3)

  trait FileOperation extends Queued {
    /** This promise completes after the file has been successfully updated and all internal data
      * structures (such as the FileIndex) have been updated to reflect the new file state.
      */
    val promise: Promise[Unit] = Promise[Unit]()

    def result: Future[Unit] = promise.future

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])]
  }

  case class Flush() extends FileOperation {
    override def prepareTransaction(pointer: DataObjectPointer,
                                    revision: ObjectRevision,
                                    inode: Inode)
                                   (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] = {
      // Nothing to do. Due to serial nature of execution, by the time this method is called, all previous operations
      // have successfully committed
      Future.successful((inode, () => Future.unit))
    }
  }

  /** Every change of an inode updates its ctime (POSIX). An operation that sets the ctime explicitly (SetCtime,
    * SetAttr) wins: the ctime is stamped before update applies the operation.
    */
  abstract class SimpleSet extends FileOperation {

    def update(inode: Inode): Inode

    def prepareTransaction(pointer: DataObjectPointer,
                           revision: ObjectRevision,
                           inode: Inode)
                          (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] = {

      val updatedInode = update(inode.update(ctime = Some(Timespec.now)))

      tx.overwrite(pointer, revision, updatedInode.toDataBuffer)

      Future.successful((updatedInode, () => Future.unit))
    }
  }

  case class SetUID(uid: Int) extends SimpleSet {
    def update(inode: Inode): Inode = inode.update(uid = Some(uid))
  }

  case class SetGID(gid: Int) extends SimpleSet {
    def update(inode: Inode): Inode = inode.update(gid = Some(gid))
  }

  case class SetMode(newMode: Int) extends SimpleSet {
    private val maskedMode = newMode & ~FileMode.S_IFMT
    def update(inode: Inode): Inode = inode.update(mode = Some((inode.mode & FileMode.S_IFMT) | maskedMode))
  }

  case class SetCtime(ts: Timespec) extends SimpleSet {
    def update(inode: Inode): Inode = inode.update(ctime = Some(ts))
  }

  case class SetMtime(ts: Timespec) extends SimpleSet {
    def update(inode: Inode): Inode = inode.update(mtime = Some(ts))
  }

  case class SetAtime(ts: Timespec) extends SimpleSet {
    def update(inode: Inode): Inode = inode.update(atime = Some(ts))
  }

  /** For directories only */
  case class SetSettings(change: SettingsChange) extends SimpleSet {
    def update(inode: Inode): Inode =
      val directory = inode.asInstanceOf[DirectoryInode]
      directory.setSettings(change.applyTo(directory.settings))
  }

  case class SetAttr(attrs: SetAttributes) extends SimpleSet {

    def update(inode: Inode): Inode = {
      val withRdev = (attrs.rdev, inode) match
        case (Some(rdev), b: BlockDeviceInode) => b.setDeviceType(rdev)
        case (Some(rdev), c: CharacterDeviceInode) => c.setDeviceType(rdev)
        case _ => inode

      withRdev.update(
        mode = attrs.mode.map(m => (inode.mode & FileMode.S_IFMT) | (m & ~FileMode.S_IFMT)),
        uid = attrs.uid, gid = attrs.gid, ctime = attrs.ctime, mtime = attrs.mtime, atime = attrs.atime)
    }
  }
}

/** Provides a simple mechanism for satisfying file modification operations across all file types.
  *
  * All updates to a file involve updating the mtime. To minimize conflicts, we'll use a per-file singleton object that multiple
  * file handles can refer to. All modification options are serialized by the File interface (internally maintains a concurrent
  * linked list of requested operations).
  *
  * All file operations are functions called to accomplish the specific requested task and return a Future to the result.
  * E.g. setMtime(newMtime), setCtime(newCtime) Base inode trait has common methods for doing the basic metadata updates across
  * all file types. Requires maintaining an internal queue of operations to prevent self-contention
  */
abstract class SimpleBaseFile(val pointer: InodePointer,
                              protected var cachedInodeRevision: ObjectRevision,
                              private var cachedInode: Inode,
                              val fs: FileSystem) extends BaseFile with Logging {

  import SimpleBaseFile._

  given ExecutionContext = fs.executionContext

  private val pendingOps = new java.util.concurrent.ConcurrentLinkedQueue[Queued]()
  private var activeOp: Option[Queued] = None

  def inode: Inode = synchronized { cachedInode }
  def revision: ObjectRevision = synchronized { cachedInodeRevision }

  def inodeState: (Inode, ObjectRevision) = synchronized {(cachedInode, cachedInodeRevision)}

  // Bumped by every change of the cached inode. Guarded by this.
  private var inodeGeneration: Long = 0

  // Refreshes begun that were not settled, and how many of those came before the latest completed settled one began.
  // Guarded by this.
  private var unsettledRefreshes: Long = 0
  private var settledRefreshes: Long = 0

  /** Whether a settled refresh has followed every refresh that was not */
  protected def refreshSettled: Boolean = synchronized { unsettledRefreshes == settledRefreshes }

  protected def setCachedInode(newInode: Inode, newRevision:ObjectRevision): Unit = synchronized {
    cachedInode = newInode
    cachedInodeRevision = newRevision
    inodeGeneration += 1
  }

  private[amoebafs] def installCommitted(requiredRevision: ObjectRevision, newInode: Inode,
                                 newRevision: ObjectRevision): Boolean = synchronized {
    val current = cachedInodeRevision == requiredRevision
    if current then
      setCachedInode(newInode, newRevision)
    current
  }

  /** Re-reads the inode. A read during which the cached inode changed (an operation committed, or another refresh
    * installed its read) is repeated rather than installed: it may predate that change, and an older inode installed
    * over a newer one makes the next operation collide. So once this completes, the cached inode is at least as new
    * as the stored one was when this was called.
    *
    * Not settled while this server is changing the inode, which would make every refresh of a busy file wait for its
    * writes. Another server's unapplied change then aborts this server's, whose retry refreshes again.
    */
  def refresh(): Future[Unit] = refresh(alwaysSettled = false)

  /** With `alwaysSettled`, settled even then: for an object found unreadable, which the inode may name only because its
    * stores are behind
    */
  protected def refresh(alwaysSettled: Boolean): Future[Unit] = {
    val (generation, settled, unsettledBefore) = synchronized:
      val settled = alwaysSettled || !changing
      if !settled then
        unsettledRefreshes += 1
      (inodeGeneration, settled, unsettledRefreshes)
    fs.readInode(pointer, settled).flatMap { (newInode, _, newRevision) =>
      val current = synchronized {
        if settled then
          settledRefreshes = math.max(settledRefreshes, unsettledBefore)
        if generation != inodeGeneration then
          false
        else
          if newRevision != cachedInodeRevision then
            // First, so that no reader pairs the new revision with content cached under an older one
            onForeignUpdate()
            setCachedInode(newInode, newRevision)
          true
      }
      if current then Future.unit else refresh(alwaysSettled)
    }
  }

  /** Whether this object has a change of the inode in progress */
  protected def changing: Boolean = synchronized { activeOp.nonEmpty }

  /** Called when a refresh finds that the inode changed by a transaction this object did not commit (another client,
    * another server), before the new inode is visible. Caches derived from the old state must be dropped. Holds this
    * file's lock, so it must not block or take a lock held while taking this one.
    */
  protected def onForeignUpdate(): Unit = ()

  def mode: Int = inode.mode
  def uid: Int = inode.uid
  def gid: Int = inode.gid
  def links: Int = inode.links
  def ctime: Timespec = inode.ctime
  def mtime: Timespec = inode.mtime
  def atime: Timespec = inode.atime

  def setMode(newMode: Int): Future[Unit] = enqueueOp(SetMode(newMode))
  def setUID(uid: Int): Future[Unit] = enqueueOp(SetUID(uid))
  def setGID(gid: Int): Future[Unit] = enqueueOp(SetGID(gid))
  def setCtime(ts: Timespec): Future[Unit] = enqueueOp(SetCtime(ts))
  def setMtime(ts: Timespec): Future[Unit] = enqueueOp(SetMtime(ts))
  def setAtime(ts: Timespec): Future[Unit] = enqueueOp(SetAtime(ts))

  def flush(): Future[Unit] = enqueueOp(Flush())

  def setattr(attrs: SetAttributes): Future[Unit] =
    val isDevice = inode match
      case _: BlockDeviceInode | _: CharacterDeviceInode => true
      case _ => false
    if attrs.rdev.isDefined && !isDevice then
      Future.failed(new IllegalArgumentException(s"rdev set on non-device inode ${pointer.number}"))
    else if attrs.isEmpty then
      Future.unit
    else
      enqueueOp(SetAttr(attrs))

  protected def enqueueOp(op: FileOperation): Future[Unit] = {
    pendingOps.add(op)
    beginNextOp()
    op.result.map(_=>())
  }

  private[amoebafs] def holdOperations(until: Future[Unit]): Future[Unit] = {
    val hold = new Hold(until)
    pendingOps.add(hold)
    beginNextOp()
    hold.acquired.future
  }

  private def finishActiveOp(): Unit = synchronized {
    activeOp = None
    beginNextOp()
  }

  private def beginNextOp(): Unit = synchronized {
    activeOp match {
      case Some(_) =>
      case None =>
        val next = pendingOps.poll()
        if (next != null) {
          //println(s"Begining Inode operation on ${inode.pointer.pointer.uuid} with revision ${inode.revision}")
          activeOp = Some(next)
          next match {
            case op: FileOperation => executeOp(op)
            case hold: Hold =>
              hold.acquired.success(())
              hold.until.onComplete(_ => finishActiveOp())
          }
        }
    }
  }

  /** To be called after an attempt to change the file, prepared against the inode at `failedRevision`, failed with
    * `foo`: refreshes the inode for the next attempt, or fails with StopRetrying if every attempt would fail
    */
  private def refreshForRetry(foo: Throwable, failedRevision: ObjectRevision): Future[Unit] = {
    // Fails identically on every attempt: an oversized write, a ranged write past the end, ... An allocator that does
    // not exist or has no pools needs an administrator, and waiting for one would hold up every later operation
    foo match
      case err @ (_: TransactionCreationError | _: UnknownAllocator | _: AllocationError) => throw StopRetrying(err)
      case _ =>

    // A transient read error is retried: giving up fails the write, and with it every later write through the
    // handle. Deletion and permanent read errors fail identically on every attempt. Settled if the inode decides below
    // that this one is permanent: the object can be in another pool, whose stores apply the change deleting it first.
    refresh(alwaysSettled = isUnreadableObject(foo)).recover {
      case err: TransientReadError => throw err
      case err: InvalidInode => throw StopRetrying(err)
      case err =>
        logger.error(s"Inode refresh of ${pointer.number} failed: $err")
        throw StopRetrying(err)
    }.map { _ =>
      // A preparation that read a missing, corrupt or broken object (a content segment, a tree node) clears only if
      // the file changed: another client's truncate deletes segments a stale cache still names, and the refresh that
      // finds its change drops those caches. Unchanged, the next attempt reads the same objects and fails the same
      // way, forever, holding up every later operation on the file.
      if isUnreadableObject(foo) && revision == failedRevision then
        logger.error(s"Operation on inode ${pointer.number} failed permanently: $foo")
        throw StopRetrying(foo)
    }
  }

  private def executeOp(op: FileOperation): Unit = {

    // The inode revision the latest attempt prepared against. Attempts run one at a time.
    @volatile var attemptRevision: ObjectRevision = revision

    def onCommitFailure(foo: Throwable): Future[Unit] = refreshForRetry(foo, attemptRevision)

    def attempt(): Future[(ObjectRevision, ObjectRevision, Inode, () => Future[Unit])] = {
      given tx: Transaction = fs.client.newTransaction()

      tx.note(s"FileOperation: ${op.getClass.getSimpleName}: ${op.toString}")

      val (ainode, arevision) = inodeState
      attemptRevision = arevision

      def commit(): Future[ObjectRevision] = {
        // An empty transaction commits immediately and successfully, leaving the inode
        // revision untouched. Always going through commit() is what keeps an aborted
        // transaction from being mistaken for an empty one -- it returns the stored failure.
        val addedNothing = tx.isEmpty
        tx.commit().map(_ => if addedNothing then arevision else tx.revision)
      }

      val fprep = op.prepareTransaction(pointer.pointer, arevision, ainode)

      // Only a preparation failure aborts. Once commit() is called the outcome belongs to the
      // stores and abort() would throw AbortAfterCommit.
      fprep.failed.foreach(err => tx.abort(err))

      for
        (updatedInode, postCommitOp) <- fprep

        updatedRevision <- commit()
      yield
        (arevision, updatedRevision, updatedInode, postCommitOp)
    }

    var retryCount = 0

    fs.retryStrategy.retryUntilSuccessful(onCommitFailure) {

      retryCount += 1

      if (retryCount % 10 == 0)
        logger.warn(s"Slow/Hung write. Retry count: $retryCount. ${op.getClass.getSimpleName}: ${op.toString}")

      val fattempt = attempt()

      //fattempt.failed.foreach: cause =>
      //  println(s"OP FAILED ${this.getClass.getSimpleName}: $cause")

      fattempt.map: t =>
        val (requiredRevision, newRevision, updatedInode, postCommitOp) = t
        if installCommitted(requiredRevision, updatedInode, newRevision) then
          postCommitOp
        else
          // A refresh installed this change's inode, or a later one, and dropped the caches. The post-commit cache
          // updates may be older than that inode
          () => Future.successful(onForeignUpdate())

    }.flatMap(postCommitOp => postCommitOp()).onComplete { result =>
      // Success or failure, the op is finished: a failure (the inode was deleted, the operation can never
      // commit, ...) must not keep the ops queued behind it from running
      synchronized:
        op.promise.complete(result)
        finishActiveOp()
    }
  }
}

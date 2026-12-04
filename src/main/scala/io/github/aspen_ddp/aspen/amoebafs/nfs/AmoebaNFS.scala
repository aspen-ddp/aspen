package io.github.aspen_ddp.aspen.amoebafs.nfs

import scala.language.implicitConversions
import java.io.IOException
import java.nio.ByteBuffer
import java.util.concurrent.CompletionException
import com.github.blemale.scaffeine.{LoadingCache, Scaffeine}
import io.github.aspen_ddp.aspen.client.TransientReadError
import io.github.aspen_ddp.aspen.amoebafs.error.{DirectoryEntryDoesNotExist, DirectoryEntryExists, DirectoryNotEmpty, HardLinkToDirectory, InvalidInode, IsADirectory, MoveIntoOwnSubtree, NameTooLong, NotADirectory, WriteFailed}
import io.github.aspen_ddp.aspen.amoebafs.{BaseFile, BlockDevice, BlockDeviceInode, CharacterDevice, CharacterDeviceInode, Directory, DirectoryInode, File, FileHandle, FileInode, FileSystem, FileType, InodePointer, SymlinkInode, SetAttributes, Symlink, Timespec}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.ObjectRevision

import javax.security.auth.Subject
import scribe.Logging
import io.github.aspen_ddp.aspen.amoebafs.nfs.AmoebaNFS.given_Conversion_Long_Inode
import org.dcache.nfs.ChimeraNFSException
import org.dcache.nfs.util.UnixSubjects
import org.dcache.nfs.status.{DelayException, ExistException, FBigException, InvalException, IsDirException, NameTooLongException, NfsIoException, NoEntException, NotDirException, NotEmptyException, NotSuppException, StaleException}
import org.dcache.nfs.v4.{NfsIdMapping, SimpleIdMap}
import org.dcache.nfs.v4.xdr.nfsace4
import org.dcache.nfs.vfs.{AclCheckable, DirectoryEntry, DirectoryStream, FsStat, Inode, Stat, VirtualFileSystem}

import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration
import scala.util.control.NonFatal


// mount -v -t nfs4 -o "vers=4.1" 192.168.56.1:/ /mnt

object AmoebaNFS {
  import scala.language.implicitConversions
  import scala.Conversion

  /** Placeholder FSSTAT capacity until real usage accounting exists (Todo.txt backlog). Large enough that no client
    * runs out of space or inodes, obviously fake in df (1.0E), and far below Long.MaxValue so client arithmetic
    * cannot overflow. Used space and files are reported as 0, meaning unknown.
    */
  val UnknownTotalBytes: Long = 1L << 60
  val UnknownTotalFiles: Long = 1L << 48

  /** The largest file size, and the end of the furthest byte a WRITE may touch. NFS offsets and sizes are uint64, so
    * one of 2^63 or more arrives as a negative Long; and well below Long.MaxValue, so offset arithmetic further in
    * (offset + count, the handle's read-ahead, segment ends) cannot overflow. nfs4j advertises Long.MaxValue as
    * maxfilesize, so a client finds this limit as FBIG.
    */
  final val MaxFileSize: Long = 1L << 62

  /** FBIG unless bytes [offset, offset + count) lie within MaxFileSize (count is a non-negative Int). */
  def requireWritable(offset: Long, count: Int): Unit =
    if offset < 0 || offset > MaxFileSize - count then
      throw new FBigException(s"offset $offset + count $count exceeds the maximum file size $MaxFileSize")

  /** FBIG unless `size` is a valid file size. */
  def requireFileSize(size: Long): Unit =
    if size < 0 || size > MaxFileSize then
      throw new FBigException(s"size $size exceeds the maximum file size $MaxFileSize")

  /** The inode number in a client-supplied file handle. STALE unless its file id is exactly the 8 bytes `long2inode`
    * writes: a longer one must not alias the inode its first 8 bytes name.
    */
  def inode2long(inode: Inode): Long =
    val id = inode.getFileId
    if id.length != 8 then
      throw new StaleException(s"malformed file handle: file id of ${id.length} bytes")
    ByteBuffer.wrap(id).getLong
  
  def long2inode(fd: Long): Inode = {
    val arr = new Array[Byte](8)
    ByteBuffer.wrap(arr).putLong(fd)
    Inode.forFile(arr)
  }

  given Conversion[Inode, Long] = inode => inode2long(inode)
  given Conversion[Long, Inode] = fd => long2inode(fd)

  def nfsFileType(pointer: InodePointer): Int = FileType.toMode(pointer.ftype)

  /** The NFSv4 change attribute of an inode at `revision`, for all but regular files (FileInode.version). Every write of
    * an inode gives it a new revision (directory entry changes write the directory's inode too), and nfs4j does not
    * advertise change_attr_type, so clients only compare the value for equality: a hash of the revision's UUID serves.
    */
  def changeId(revision: ObjectRevision): Long =
    revision.lastUpdateTxUUID.getMostSignificantBits ^ revision.lastUpdateTxUUID.getLeastSignificantBits

  /** The attributes of `file`, all of one state of its inode and so consistent with its change attribute, including
    * the writes (UNSTABLE) and truncates its handle has accepted and not yet applied: clients must see an acknowledged
    * write's size and mtime, and a change attribute that differs from the one before it. That is the one the file has
    * once the changes are applied, too: a client takes a new one for another client's change and drops its cached pages.
    */
  def nfsStat(file: BaseFile): Stat =
    // Before the inode, see FileHandle.pendingChanges
    val pending = file match
      case f: File => f.pendingChanges
      case _ => None
    val (inode, revision) = file.inodeState

    val stats = new Stat
    stats.setMode(inode.mode)
    stats.setNlink(inode.links) // Always 1 for a directory (see DirectoryInode.init)
    stats.setGeneration(inode match
      case f: FileInode => pending.fold(f.version)(_.versionAfter(f))
      case _ => changeId(revision))
    stats.setIno(file.pointer.number)
    stats.setATime(inode.atime.millis)
    stats.setMTime(pending.fold(inode.mtime)(_.lastChange).millis)
    stats.setCTime(pending.fold(inode.ctime)(p => inode.ctime.max(p.lastChange)).millis)
    stats.setUid(inode.uid)
    stats.setGid(inode.gid)

    inode match
      case f: FileInode => stats.setSize(pending.fold(f.size)(_.sizeAfter(f.size)))
      case l: SymlinkInode => stats.setSize(l.size)
      case _ => stats.setSize(0)

    inode match
      case d: CharacterDeviceInode => stats.setRdev(d.rdev)
      case d: BlockDeviceInode => stats.setRdev(d.rdev)
      case _ =>

    stats

  /** Writes `data` and, for DATA_SYNC and FILE_SYNC, waits until it is durable. UNSTABLE writes may
    * stay buffered in the handle until a COMMIT. The handle's writes commit the data and the inode
    * (size, mtime) in one transaction, so a durable write is also FILE_SYNC.
    */
  def stableWrite(fh: FileHandle, offset: Long, data: Array[Byte],
                  stabilityLevel: VirtualFileSystem.StabilityLevel)(using ExecutionContext): Future[Unit] =
    stableWrite(fh, offset, data, data.length, stabilityLevel)

  /** WRITE: stores the first `count` bytes of `data`, which may be longer. A count beyond the data is an invalid
    * request: it would write bytes the client never sent.
    */
  def stableWrite(fh: FileHandle, offset: Long, data: Array[Byte], count: Int,
                  stabilityLevel: VirtualFileSystem.StabilityLevel)(using ExecutionContext): Future[Unit] =
    if count < 0 || count > data.length then
      throw new InvalException(s"WRITE count $count does not fit its ${data.length} data bytes")
    requireWritable(offset, count)
    val written = fh.write(offset, DataBuffer(ByteBuffer.wrap(data, 0, count)))
    if stabilityLevel == VirtualFileSystem.StabilityLevel.UNSTABLE then
      written
    else
      written.flatMap(_ => fh.flush())

  /** READ: copies up to `count` bytes at `offset` of a file of `size` bytes into `data` and yields how many: 0 at or
    * past the end of file, as POSIX requires (nfs4j turns a negative count into an I/O error and decides EOF from the
    * file size itself). `size` is current, accepted writes included. Clients round their reads up to whole pages, and
    * the file itself would refresh its inode for a read that passes its end.
    */
  def readHandle(fh: FileHandle, data: Array[Byte], offset: Long, count: Int, size: Long)
                (using ExecutionContext): Future[Int] =
    // A negative offset is a uint64 of 2^63 or more
    if offset < 0 then
      throw new InvalException(s"READ offset $offset exceeds the maximum file size $MaxFileSize")
    if offset >= size then
      Future.successful(0)
    else
      fh.read(offset, math.min(count, size - offset).toInt).map {
        case None => 0
        case Some(db) =>
          db.asReadOnlyBuffer().get(data, 0, db.size)
          db.size
      }

  /** COMMIT: completes once every write buffered in `fh`, and in handles evicted before it
    * (`evicted`), is durable. Fails if any of them failed.
    */
  def commitHandle(fh: FileHandle, evicted: Future[Unit])(using ExecutionContext): Future[Unit] =
    commitFlush(fh.flush(), evicted)

  /** COMMIT of a handle whose flush is `flushed`: completes once it and the `evicted` flushes have. */
  def commitFlush(flushed: Future[Unit], evicted: Future[Unit])(using ExecutionContext): Future[Unit] =
    evicted.flatMap(_ => flushed)

  /** After a COMMIT of `inode`, whose own flush of its cached handle `fh` is `flushed`: a failed handle is dropped
    * from `handles`, so the next operation opens a fresh one. Its failure is recorded in `evictedFlushes` for the
    * next COMMIT unless `flushed` failed, i.e. this COMMIT reported it. A write queued after this COMMIT's flush can
    * fail after the flush succeeded (or before it completed, if the COMMIT failed first on an evicted flush): that
    * failure is not this COMMIT's to report, and dropping it would let a COMMIT on the fresh handle report success
    * for the lost data. Conditional, so that of concurrent callers only the one that removes it records its failure.
    */
  def releaseCommittedHandle(inode: Long, fh: FileHandle, flushed: Future[Unit],
                             handles: scala.collection.concurrent.Map[Long, FileHandle], evictedFlushes: EvictedFlushes): Unit =
    if fh.failed && handles.remove(inode, fh) && !flushed.value.exists(_.isFailure) then
      evictedFlushes.add(inode, fh.flush())

  /** READDIR entries for `entries` (cookie, name, pointer), their inodes read in parallel straight from the pointers.
    * An entry whose inode was deleted after the directory was read (InvalidInode) is left out, as if the listing had
    * been taken after the delete. Any other failure fails the listing.
    */
  def listEntries(fs: FileSystem, entries: List[(Long, String, InodePointer)])
                 (using ExecutionContext): Future[List[DirectoryEntry]] =
    Future.traverse(entries) { (entryCookie, name, iptr) =>
      fs.lookup(iptr)
        .map(file => Some(new DirectoryEntry(name, iptr.number, nfsStat(file), entryCookie)))
        .recover { case _: InvalidInode => None }
    }.map(_.flatten)

  /** A READDIR stream of the entries with cookies above `cookie`, fetched from the directory `batchSize` at a time
    * as nfs4j iterates it (`fetch(after, max)`: up to `max` entries with cookies above `after`, in cookie order) and
    * read through `read`, which may leave out entries (deleted ones). nfs4j stops iterating once its reply is full,
    * and decides EOF itself from whether the stream ran out, so a READDIR reads at most one batch beyond the entries
    * it returns. Only iteration and `tail` work: the set's other views (size, first, ...) see no entries, and nfs4j
    * uses none of them on a VFS listing.
    */
  def lazyDirectoryStream(cookie: Long, batchSize: Int)
                         (fetch: (Long, Int) => List[(Long, String, InodePointer)])
                         (read: List[(Long, String, InodePointer)] => List[DirectoryEntry]): DirectoryStream =
    new DirectoryStream(DirectoryStream.ZERO_VERIFIER, new LazyEntrySet(cookie, batchSize, fetch, read))

  /** An entry set whose iterator fetches and reads its entries `batchSize` at a time */
  private class LazyEntrySet(cookie: Long, batchSize: Int,
                             fetch: (Long, Int) => List[(Long, String, InodePointer)],
                             read: List[(Long, String, InodePointer)] => List[DirectoryEntry])
    extends java.util.TreeSet[DirectoryEntry]:

    override def iterator(): java.util.Iterator[DirectoryEntry] = new java.util.Iterator[DirectoryEntry]:
      private var after = cookie
      private var exhausted = false
      private var ready: List[DirectoryEntry] = Nil

      override def hasNext: Boolean =
        while ready.isEmpty && !exhausted do
          val batch = fetch(after, batchSize)
          exhausted = batch.size < batchSize
          batch.lastOption.foreach(last => after = last._1)
          ready = read(batch)
        ready.nonEmpty

      override def next(): DirectoryEntry =
        if !hasNext then
          throw new java.util.NoSuchElementException
        val e = ready.head
        ready = ready.tail
        e

    override def tailSet(from: DirectoryEntry, inclusive: Boolean): java.util.NavigableSet[DirectoryEntry] =
      val after = if inclusive then from.getCookie - 1 else from.getCookie
      new LazyEntrySet(math.max(cookie, after), batchSize, fetch, read)

  /** Fails with `error` if `name` is "." or "..", which name the directory and its parent and are never entries.
    * nfs4j's v4 NameFilter already rejects them; this keeps the VFS itself from accepting them.
    */
  def requireEntryName(name: String, error: String => Exception): Unit =
    if name == "." || name == ".." then
      throw error(s"\"$name\" is not a directory entry")

  /** Waits for `fn` and maps filesystem and read errors to NFS status exceptions. A deleted inode (InvalidInode) is
    * NFS4ERR_STALE: the client holds a handle for it, and so is a handle's write that failed on one. A transient read failure is NFS4ERR_DELAY,
    * so the client retries rather than seeing a missing file. Every other failure is NFS4ERR_IO: nfs4j reports only
    * ChimeraNFSExceptions as the operation's status, and fails the whole COMPOUND with SERVERFAULT, dropping the
    * results of the operations before it, for anything else.
    */
  def blockingCall[T](fn: => Future[T])(using ExecutionContext): T = try {
    Await.result(fn, Duration.Inf)
  } catch {
    case e: DirectoryEntryExists => throw new ExistException(e.toString)
    case e: NameTooLong => throw new NameTooLongException(e.toString)
    case e: DirectoryEntryDoesNotExist => throw new NoEntException(e.toString)
    case e: DirectoryNotEmpty => throw new NotEmptyException(e.toString)
    case e: IsADirectory => throw new IsDirException(e.toString)
    case e: NotADirectory => throw new NotDirException(e.toString)
    case e: MoveIntoOwnSubtree => throw new InvalException(e.toString)
    case e: HardLinkToDirectory => throw new IsDirException(e.toString)
    case e: InvalidInode => throw new StaleException(e.toString)
    case e: TransientReadError => throw new DelayException(e.toString)
    // A buffered write to an inode deleted since the handle was opened (the file was removed)
    case e @ WriteFailed(_: InvalidInode) => throw new StaleException(e.toString)
    case e: ChimeraNFSException => throw e
    case NonFatal(e) =>
      scribe.error("NFS operation failed with an I/O error", e)
      throw new NfsIoException(e.toString, e)
  }


}

/** AmoebaFS as an nfs4j VirtualFileSystem, served over NFSv4 only (NFSv3 is not supported: its READDIR would need
  * synthesized "." and ".." entries). Permission checks are not done here: the NFSv4 server wraps this VFS in nfs4j's PseudoFs per call, which enforces Unix mode/uid/gid (from getattr) and the export options
  * (ro, root squash, anonuid) before delegating. So getattr must report the true mode and owner.
  */
class AmoebaNFS(val fs: FileSystem,
                ec: ExecutionContext,
                fileHandleCacheMax: Int = 4096,
                readdirBatchSize: Int = 64) extends VirtualFileSystem with Logging {

  import AmoebaNFS._
  import io.github.aspen_ddp.aspen.amoebafs.nfs.AmoebaNFS.given_Conversion_Inode_Long

  given ExecutionContext = ec

  private val NoAcl = new Array[nfsace4](0)
  private val IdMapper = new SimpleIdMap

  private val evictedFlushes = new EvictedFlushes()

  // Saves READ, WRITE and COMMIT a load of their own, and keeps the file objects in use live, so that loading them by
  // number skips the inode table (FileSystem.lookup). Each READ and WRITE still refreshes the inode once, for the
  // getattrs nfs4j makes around it (sharingLoads): that is what makes other servers' changes visible.
  //
  // A file's cached content can be found only while its file object is live, so the limit also bounds how many files
  // are reread from the content cache. An idle handle takes about 3 KB.
  //
  // A handle is the file's single handle (File.open), so an evicted handle that still has writes queued is the one the
  // next get() of its inode returns: its queued writes keep the file reachable, and so in the filesystem's file cache.
  // Only a failed handle is replaced, and it holds no queued writes. evictionListener runs synchronously with the
  // eviction, so a later get() of the same inode (e.g. by COMMIT) cannot miss the evicted handle's flush, nor the
  // failure of a handle that was replaced.
  private val fileHandles: LoadingCache[Long, FileHandle] = Scaffeine().
    maximumSize(fileHandleCacheMax).
    evictionListener[Long, FileHandle]( (inode, fh, _) =>
      evictedFlushes.add(inode, fh.flush())
    ).
    build[Long, FileHandle]((inode: Long) => {
      sharedLoad(inode) match {
        case f: File => f.open()
        case _ => throw new NotSuppException("Cannot open non-regular file")
      }
    })

  /** The cached handle of `inode`, replaced if it failed: a failed handle fails every operation, and a busy file's
    * handle may never be evicted. Its failure goes to evictedFlushes, as an evicted handle's would, so the next
    * COMMIT still reports the writes it dropped.
    */
  private def getFileHandle(inode: Inode): FileHandle =
    val fh = cachedFileHandle(inode)
    if !fh.failed then
      fh
    else
      // Conditional, so that of concurrent callers only the one that removes it records its failure
      if fileHandles.asMap().remove(inode2long(inode), fh) then
        evictedFlushes.add(inode2long(inode), fh.flush())
      cachedFileHandle(inode)

  /** The cache wraps a checked exception of the loader (StaleException, ...) in a CompletionException */
  private def cachedFileHandle(inode: Inode): FileHandle =
    try fileHandles.get(inode)
    catch case e: CompletionException if e.getCause != null => throw e.getCause

  /** The file of a client-held inode number. A number that names no inode is a stale handle (NFS4ERR_STALE) */
  def load(inode: Long): BaseFile = blockingCall {
    fs.lookup(inode) map {
      case Some(f) => f
      case None => throw new StaleException(s"no such inode $inode")
    }
  }

  /** A loaded file and its attributes, the same ones however often they are asked for */
  private class Loaded(val file: BaseFile):
    lazy val stat: Stat = nfsStat(file)

  /** The files loaded so far by the operation this thread runs, or null outside sharingLoads */
  private val operationLoads = new ThreadLocal[mutable.Map[Long, Loaded]]

  /** Runs `operation`, one NFS operation, on this thread with `sharedLoad` loading each inode only once. The load
    * starts after the operation did, so it sees every change this server made before the operation. After a change the
    * operation makes itself (`changing`), inodes are loaded again.
    */
  private[nfs] def sharingLoads[T](operation: => T): T =
    operationLoads.set(mutable.Map())
    try operation
    finally operationLoads.remove()

  /** Runs `change`, a change of the filesystem, after which the loads shared so far are out of date */
  private def changing[T](change: => T): T =
    try change
    finally Option(operationLoads.get).foreach(_.clear())

  /** `load`, or the result of an earlier one within the same `sharingLoads` */
  private def sharedLoad(inode: Long): BaseFile = shared(inode).file

  private def shared(inode: Long): Loaded = operationLoads.get match
    case null => Loaded(load(inode))
    case loads => loads.getOrElseUpdate(inode, Loaded(load(inode)))

  private def getDirectory(inode: Long): Directory = sharedLoad(inode) match {
    case d: Directory => d
    case _ => throw new NotDirException(s"Inode $inode is not a directory")
  }

  private def getSymLink(inode: Long): Symlink = sharedLoad(inode) match {
    case f: Symlink => f
    case _ => throw new NotSuppException(s"Operation supported only on regular file")
  }


  /**
    * Create a new object in a given directory with a specific name.
    *
    * @param parent  directory where new object must be created.
    * @param type    the type of the object to be created.
    * @param name    name of the object.
    * @param subject the owner subject of a newly created object.
    * @param mode    initial permission mask.
    * @return the inode of the newly created object.
    * @throws IOException meh
    */
  @throws[IOException]
  def create(parent: Inode, `type`: Stat.Type, name: String, subject: Subject, mode: Int): Inode = changing {
    logger.debug(s"Create ${`type`} $name in directory ${inode2long(parent)}")
    requireEntryName(name, new ExistException(_))

    val dir = getDirectory(parent)

    val uid = UnixSubjects.getUid(subject).toInt
    val gid = UnixSubjects.getPrimaryGid(subject).toInt

    val iptr = `type` match {
      case Stat.Type.REGULAR => blockingCall { dir.createFile(name, mode, uid, gid) }
      case Stat.Type.DIRECTORY => blockingCall { dir.createDirectory(name, mode, uid, gid) }
      case Stat.Type.SYMLINK => blockingCall { dir.createSymlink(name, mode, uid, gid, "") }
      case Stat.Type.CHAR => blockingCall { dir.createCharacterDevice(name, mode, uid, gid, 0) }
      case Stat.Type.BLOCK => blockingCall { dir.createBlockDevice(name, mode, uid, gid, 0) }
      case Stat.Type.FIFO => blockingCall { dir.createFIFO(name, mode, uid, gid) }
      case Stat.Type.SOCK => blockingCall { dir.createUnixSocket(name, mode, uid, gid) }
      case _ =>
        throw new NotSuppException("Unknown FileType")
    }

    logger.debug(s"Created ${iptr.ftype} with name $name and inode ${iptr.number}")

    iptr.number
  }

  /**
    * Get file system's usage information.
    *
    * @return file system's usage information.
    * @throws IOException meh
    */
  @throws[IOException]
  def getFsStat: FsStat = {
    logger.debug("getFsStat")
    new FsStat(AmoebaNFS.UnknownTotalBytes, AmoebaNFS.UnknownTotalFiles, 0L, 0L)
  }

  /**
    * Get inode of the root object for given file system.
    *
    * @return inode of the root object.
    * @throws IOException meh
    */
  @throws[IOException]
  def getRootInode: Inode = 1L

  /**
    * Get inode of the object with a given name in provided directory.
    *
    * @param parent parent directory's inode.
    * @param name   object name.
    * @return inode of the object.
    * @throws IOException meh
    */
  @throws[IOException]
  def lookup(parent: Inode, name: String): Inode = {
    logger.debug(s"lookup ${inode2long(parent)} $name")
    val dir = getDirectory(parent)

    blockingCall { dir.lookup(name) } match {
      case Some(iptr) => iptr.number
      case None =>
        throw new NoEntException(s"No such file $name")
    }
  }

  /**
    * Create a hard-link to an existing file system object.
    *
    * @param parent  directory, where new object must be created.
    * @param link    an inode of existing file system object.
    * @param name    name of the new object.
    * @param subject the owner subject of a newly created object.
    * @return inode of the newly created object.
    * @throws IOException meh
    */
  @throws[IOException]
  def link(parent: Inode, link: Inode, name: String, subject: Subject): Inode = changing {
    logger.debug(s"link $name")
    requireEntryName(name, new ExistException(_))

    val pdir = getDirectory(parent)
    val target = sharedLoad(link)

    blockingCall { pdir.hardLink(name, target) }

    target.inodeNumber
  }

  /**
    * Get list of file system objects in the given directory, only those with cookies greater than `cookie` (0 for
    * the whole listing). Cookies are derived from entry names (see DirectoryKey), so they stay valid across
    * concurrent inserts and deletes and the verifier is always zero. The directory's tree holds its entries in cookie
    * order, so each call reads only the entries it returns, from `cookie` on.
    *
    * @param inode    inode of the directory to list.
    * @param verifier opaque verifier, unused.
    * @param cookie a logical offset in the listing.
    * @return DirectoryStream containing directory listing.
    * @throws IOException meh
    */
  @throws[IOException]
  def list(inode: Inode, verifier: Array[Byte], cookie: Long): DirectoryStream = {
    logger.debug(s"List directory ${inode2long(inode)} from cookie $cookie")

    val dir = getDirectory(inode)

    lazyDirectoryStream(cookie, readdirBatchSize) { (after, max) =>
      blockingCall { dir.listAfter(after, max) }
    } { batch =>
      blockingCall { listEntries(fs, batch) }
    }
  }

  /**
    * Generate a opaque directory verifier which is identified with can
    * be used as identifier of directory's state snapshot.
    *
    * @param inode inode of the directory to create verifier.
    * @return opaque verifier.
    * @throws IOException meh
    */
  @throws[IOException]
  def directoryVerifier(inode: Inode): Array[Byte] = DirectoryStream.ZERO_VERIFIER

  /**
    * Create a new sub-directory in a given directory.
    *
    * @param parent  directory, where new sub-directory must be created.
    * @param name    the name of the newly created sub-directory.
    * @param subject the owner subject of a newly created sub-directory.
    * @param mode    initial permission mask.
    * @return inode of the newly created sub-directory.
    * @throws IOException meh
    */
  @throws[IOException]
  def mkdir(parent: Inode, name: String, subject: Subject, mode: Int): Inode = changing {
    logger.debug(s"mkdir in dir ${inode2long(parent)} name $name mode ${mode.toOctalString}")
    requireEntryName(name, new ExistException(_))

    val pdir = getDirectory(parent)

    val uid = UnixSubjects.getUid(subject).toInt
    val gid = UnixSubjects.getPrimaryGid(subject).toInt

    val iptr = blockingCall { pdir.createDirectory(name, mode, uid, gid) }

    logger.debug(s"Created new directory $name in parent dir ${pdir.inodeNumber} with inode number ${iptr.number}")

    iptr.number
  }

  /**
    * Move file system object from one directory to another.
    *
    * @param src     the directory from which to move the object.
    * @param oldName object's name in the source directory.
    * @param dest    the directory where the file system object should be moved.
    * @param newName object's name in the new directory.
    * @return true if file system was changed.
    * @throws IOException meh
    */
  @throws[IOException]
  def move(src: Inode, oldName: String, dest: Inode, newName: String): Boolean = changing {
    requireEntryName(oldName, new InvalException(_))
    requireEntryName(newName, new InvalException(_))

    val s = getDirectory(src)
    val d = getDirectory(dest)

    logger.debug(s"move $oldName to $newName. Src ${s.inodeNumber} Dst ${d.inodeNumber}")

    val fcomplete = if s.inode.inodeNumber == d.inode.inodeNumber then
      s.rename(oldName, newName)
    else
      Directory.move(s, oldName, d, newName)

    blockingCall( fcomplete )
    true
  }

  /**
    * Get parent directory of a given object.
    *
    * @param inode inode of a file system object for which the parent inode is
    *              desired.
    * @return parent directory of the given object.
    * @throws IOException meh
    */
  @throws[IOException]
  def parentOf(inode: Inode): Inode = getDirectory(inode).inode.asInstanceOf[DirectoryInode].oparent match {
    case None => throw new NoEntException()
    case Some(ptr) => ptr.number
  }


  /**
    * Read data from file with a given inode into data. The file ends where the operation's getattr said: nfs4j decides
    * EOF from that size, so bytes another writer has added since are left to the next READ.
    *
    * @param inode  inode of the file to read from.
    * @param data   byte array for writing.
    * @param offset file's position to read from.
    * @param count  number of bytes to read.
    * @return number of bytes read from the file: zero at or past the end of file.
    * @throws IOException meh
    */
  @throws[IOException]
  def read(inode: Inode, data: Array[Byte], offset: Long, count: Int): Int = {
    logger.debug(s"read ${inode2long(inode)} offset $offset count $count")
    val fh = getFileHandle(inode)
    blockingCall { readHandle(fh, data, offset, count, shared(inode).stat.getSize) }
  }

  /**
    * Get value of a symbolic link object.
    *
    * @param inode symbolic link's inode.
    * @return value of a symbolic link.
    * @throws IOException meh
    */
  @throws[IOException]
  def readlink(inode: Inode): String = getSymLink(inode).symLinkAsString

  /**
    * Remove a file system object from the given directory and possibly the
    * object itself.
    *
    * Removing the last link frees the file at once: POSIX's open-but-unlinked files are not supported. NFS has no
    * close to tell when the last user is gone, and clients keep files they hold open
    * by renaming them instead of removing them (silly rename). Later I/O through a handle still cached here reports
    * STALE, as for any deleted inode, and buffered UNSTABLE writes fail with STALE at COMMIT.
    *
    * @param parent directory from which file system object is removed.
    * @param name   object's name in the directory.
    * @throws IOException meh
    */
  @throws[IOException]
  def remove(parent: Inode, name: String): Unit = changing {
    requireEntryName(name, new InvalException(_))

    val dir = getDirectory(parent)

    blockingCall { dir.delete(name) }
  }

  /**
    * Create a symbolic link.
    *
    * @param parent  inode of the directory, where symbolic link is created.
    * @param name    name of the symbolic link object.
    * @param link    the value the symbolic link points to.
    * @param subject the owner subject of a newly created object.
    * @param mode    initial permission mask.
    * @return inode of newly created object.
    * @throws IOException meh
    */
  @throws[IOException]
  def symlink(parent: Inode, name: String, link: String, subject: Subject, mode: Int): Inode = changing {
    requireEntryName(name, new ExistException(_))

    val pdir = getDirectory(parent)

    val uid = UnixSubjects.getUid(subject).toInt
    val gid = UnixSubjects.getPrimaryGid(subject).toInt

    val iptr = blockingCall { pdir.createSymlink(name, mode, uid, gid, link) }

    logger.debug(s"Created new symlink $name in parent dir ${pdir.pointer.number} with inode number ${iptr.number} pointing to $link")

    iptr.number
  }

  /**
    * Write provided data into inode with a given stability level.
    *
    * @param inode          inode of the file to write.
    * @param data           data to be written.
    * @param offset         the file position to begin writing at.
    * @param count          number of bytes to write.
    * @param stabilityLevel data stability level.
    * @return write result.
    * @throws IOException meh
    */
  @throws[IOException]
  def write(inode: Inode, data: Array[Byte], offset: Long, count: Int, stabilityLevel: VirtualFileSystem.StabilityLevel): VirtualFileSystem.WriteResult = changing {
    logger.debug(s"write ${inode2long(inode)} offset $offset count $count")

    blockingCall { stableWrite(getFileHandle(inode), offset, data, count, stabilityLevel) }

    new VirtualFileSystem.WriteResult(stabilityLevel, count)
  }

  /**
    * Flush data in dirty state to the stable storage. Typically
    * follows write() operation.
    *
    * @param inode  inode of the file to commit.
    * @param offset the file position to start commit at.
    * @param count  number of bytes to commit.
    * @throws IOException meh
    */
  @throws[IOException]
  def commit(inode: Inode, offset: Long, count: Int): Unit =
    // Not getFileHandle: this COMMIT reports a failed handle's error itself, so the handle is dropped afterwards
    // without its failure recorded for the next COMMIT, unless the failure came after this COMMIT's flush
    val fh = cachedFileHandle(inode)
    val evicted = evictedFlushes.drain(inode2long(inode))
    val flushed = fh.flush()
    try
      blockingCall { commitFlush(flushed, evicted) }
    finally
      releaseCommittedHandle(inode2long(inode), fh, flushed, fileHandles.asMap(), evictedFlushes)

  /**
    * Get file system object's attributes.
    *
    * @param inode inode of the file system object.
    * @return file's attributes.
    * @throws IOException meh
    */
  @throws[IOException]
  def getattr(inode: Inode): Stat = {
    val stat = shared(inode).stat
    logger.debug(s"getattr ${inode2long(inode)}: $stat")
    stat
  }

  /**
    * Set/update file system object's attributes.
    *
    * @param inode inode of the file system object.
    * @param stat  file's attributes to set.
    * @throws IOException meh
    */
  @throws[IOException]
  def setattr(inode: Inode, stat: Stat): Unit = changing {
    val i = sharedLoad(inode)
    def opt[T](attr: Stat.StatAttribute, value: => T): Option[T] =
      if stat.isDefined(attr) then Some(value) else None

    val isDevice = i match
      case _: BlockDevice | _: CharacterDevice => true
      case _ => false

    // Everything is checked before anything changes. st_dev identifies the containing file system and is not
    // settable, so it is accepted and ignored on devices.
    if stat.isDefined(Stat.StatAttribute.DEV) && !isDevice then
      throw new InvalException("Can't set device attribute on non-device file")
    if stat.isDefined(Stat.StatAttribute.RDEV) && !isDevice then
      throw new InvalException("Can't set rdevice attribute on non-device file")
    if stat.isDefined(Stat.StatAttribute.SIZE) then
      i match
        case _: File => requireFileSize(stat.getSize)
        case _: Directory => throw new IsDirException("Can't change size of a directory")
        case _ => throw new InvalException("Can't change size of non-regular file")

    // The size changes on the handle's queue, which orders it with the handle's buffered writes. It goes first so
    // that explicitly given times win over the mtime and ctime the truncate stamps.
    if stat.isDefined(Stat.StatAttribute.SIZE) then
      blockingCall { getFileHandle(inode).truncate(stat.getSize) }

    // Every other attribute changes in one transaction
    val attrs = SetAttributes(
      uid = opt(Stat.StatAttribute.OWNER, stat.getUid),
      gid = opt(Stat.StatAttribute.GROUP, stat.getGid),
      mode = opt(Stat.StatAttribute.MODE, stat.getMode),
      rdev = opt(Stat.StatAttribute.RDEV, stat.getRdev),
      atime = opt(Stat.StatAttribute.ATIME, Timespec(stat.getATime)),
      mtime = opt(Stat.StatAttribute.MTIME, Timespec(stat.getMTime)),
      ctime = opt(Stat.StatAttribute.CTIME, Timespec(stat.getCTime)))

    // Writes accepted before this SETATTR stamp the mtime and ctime when they are applied: not over the given ones. A
    // failed write is COMMIT's to report
    i match
      case f: File if attrs.mtime.isDefined || attrs.ctime.isDefined =>
        blockingCall { f.flushHandle().recover { case _ => () } }
      case _ =>

    blockingCall { i.setattr(attrs) }
  }

  /**
    * Get file system object's Access Control List.
    *
    * @param inode inode of the file system object.
    * @return object's access control list.
    * @throws IOException meh
    */
  @throws[IOException]
  def getAcl(inode: Inode): Array[nfsace4] = NoAcl

  /**
    * Set file system object's Access Control List. Only the empty one, which every object has, is accepted: nfs4j sets
    * the current list, adjusted to the new mode, with every SETATTR of the mode (chmod).
    *
    * @param inode inode of the file system object.
    * @param acl   access control list to set.
    * @throws IOException meh
    */
  @throws[IOException]
  def setAcl(inode: Inode, acl: Array[nfsace4]): Unit =
    if acl.nonEmpty then
      throw new NotSuppException("ACLs are not supported")

  /**
    * Returns true if file system object eligible for pNFS operations.
    *
    * @param inode inode of the file system object to test for PNFS operations.
    * @return true if file system object eligible for pNFS operations.
    * @throws IOException meh
    */
  @throws[IOException]
  def hasIOLayout(inode: Inode): Boolean =  false

  /**
    * Get instance of a AclCheckable object which can perform access
    * control list check.
    *
    * @return instance of AclCheckable.
    */
  def getAclCheckable: AclCheckable = AclCheckable.UNDEFINED_ALL

  /**
    * Get instance of a NfsIdMapping object which can provide principal
    * identity mapping.
    *
    * @return instance of NfsIdMapping.
    */
  def getIdMapper: NfsIdMapping = IdMapper

  /** Grants every requested bit. PseudoFs computes the caller's Unix permission mask from getattr first and ANDs it
    * with this result; AmoebaFS has no ACLs (getAclCheckable is UNDEFINED_ALL), so there is nothing to subtract.
    */
  def access(subject: Subject, inode: Inode, mode: Int): Int = mode

  def getCaseInsensitive: Boolean = false

  def getCasePreserving: Boolean = true
}


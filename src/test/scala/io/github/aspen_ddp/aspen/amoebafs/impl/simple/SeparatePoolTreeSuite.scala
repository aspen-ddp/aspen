package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.amoebafs.error.DirectoryEntryDoesNotExist
import io.github.aspen_ddp.aspen.amoebafs.{Directory, DirectoryInode, DirectoryKey, DirectoryPointer, FileInode, FilePointer,
  FileSystem}
import io.github.aspen_ddp.aspen.client.tkvl.{PutRequirement, Root, SinglePoolNodeAllocator, TieredKeyValueList}
import io.github.aspen_ddp.aspen.client.{PoolObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{IntegerKeyOrdering, Key, KeyOrdering, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.compute.{DurableTaskFactory, TaskExecutor}

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.DurationInt

/** Directories and files whose content trees are in another pool than their inodes. The stores of the tree's pool can
  * be behind those of the inode's
  */
class SeparatePoolTreeSuite extends FilesSystemTestSuite:

  private val TreePool = PoolId.InitialMetadataPoolId

  private val SegmentSize = 10

  private def emptyTree(ordering: KeyOrdering, nodeSize: Int = 64 * 1024): Root =
    Root(0, ordering, None, new SinglePoolNodeAllocator(client, TreePool, nodeSize))

  private def newDirectory(parent: Directory, name: String): Future[DirectoryPointer] =
    insertInode(parent, name, DirectoryInode.init(SimpleImplementations.Directory.typeUUID, 0, 1, 2,
      Some(parent.pointer), None, emptyTree(DirectoryKey.ordering))).map(_.asInstanceOf[DirectoryPointer])

  private def newFile(parent: Directory, nodeSize: Int = 64 * 1024,
                      dataPool: PoolId = radicle.poolId): Future[FilePointer] =
    insertInode(parent, "f", FileInode.init(SimpleImplementations.RegularFile.typeUUID, 0, 1, 2,
      emptyTree(IntegerKeyOrdering, nodeSize), PoolObjectAllocatorId(dataPool), SegmentSize))
      .map(_.asInstanceOf[FilePointer])

  private def revision(d: Directory): ObjectRevision = d.asInstanceOf[SimpleDirectory].revision

  private def createFile(d: Directory, name: String): Future[FilePointer] =
    d.createFile(name, mode = 0, uid = 1, gid = 2)

  private def loadFile(f: FileSystem, ptr: FilePointer): Future[SimpleFile] =
    f.loadFile(ptr).map(_.asInstanceOf[SimpleFile])

  private def data(size: Int, byte: Int): Array[Byte] = Array.fill(size)(byte.toByte)

  /** One write for each segment */
  private def writeSegments(file: SimpleFile, offset: Long, content: Array[Byte]): Future[Unit] =
    if content.isEmpty then
      Future.unit
    else
      val (segment, rest) = content.splitAt(SegmentSize)
      file.write(offset, List(DataBuffer(segment))).flatMap(_ => writeSegments(file, offset + segment.length, rest))

  /** A server for the filesystem "test-fs" that never deletes content cut off from a file. A lookup through a tree
    * node from before would still find it
    */
  private def serverWithoutTasks(contentCacheBytes: Long = ContentCache.defaultMaxBytes): Future[SimpleFileSystem] =
    val neverRun = new TaskExecutor:
      def prepareTask(taskType: DurableTaskFactory, initialState: List[(Key, Array[Byte])])
                     (using tx: Transaction): Future[Future[Option[AnyRef]]] = Future.successful(Future.never)
    for
      fsId <- client.getRegisteredId(FileSystem.RegistryNamespace, "test-fs")
      fsRoot <- client.getRegisteredKeyValueObject(fsId)
      kvos <- client.read(fsRoot)
    yield
      new SimpleFileSystem(client, kvos, neverRun, contentCacheBytes = contentCacheBytes)

  private def releaseSoon(release: () => Unit): Unit =
    client.backgroundTaskManager.schedule(100.millis)(fs.executionContext.execute(() => release()))

  /** Runs `act` on this server once `change`, another's, is acknowledged, but not applied in `pool`: its stores hear
    * the outcome 100 ms later
    */
  private def whileUnapplied[T](change: => Future[?], pool: PoolId = TreePool)(act: => Future[T]): Future[T] =
    for
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(change.map(_ => ()), _.poolId == pool)
      facted = act
      _ = releaseSoon(release)
      acted <- facted
    yield
      acted

  /** whileUnapplied, with `act` run once `local` shows that its inode changed */
  private def onceSeen[T](local: Directory, change: => Future[?])(act: => Future[T]): Future[T] =
    val before = revision(local)
    whileUnapplied(change):
      refreshUntil(local)(revision(local) != before).flatMap(_ => act)

  /** This server's root, the directory "d" in it, holding the file "old", and "d" as another server has it */
  private def sharedDirectory(): Future[(Directory, Directory, Directory)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newDirectory(root, "d")
      local <- f.loadDirectory(ptr)
      _ <- createFile(local, "old")
      other <- SimpleFileSystem.load(client, "test-fs")
      foreign <- other.loadDirectory(ptr)
    yield
      (root, local, foreign)

  atest("an ordinary read shows what an inode seen before it proves committed"):
    val key = DirectoryKey.entryKey("new")
    for
      (_, local, foreign) <- sharedDirectory()
      before = revision(local)
      tree = new TieredKeyValueList(client, new SimpleDirectoryRootManager(client, local.pointer.pointer))
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(createFile(foreign, "new").map(_ => ()), _.poolId == TreePool)
      unproven <- tree.get(key)
      _ = releaseSoon(release)
      _ <- refreshUntil(local)(revision(local) != before)
      proven <- tree.get(key)
    yield
      unproven should be (None)
      proven should not be empty

  atest("a listing and a lookup do not wait for another server's undecided change"):
    for
      (_, local, foreign) <- sharedDirectory()
      _ <- waitForTransactionsToComplete()
      release <- undecided(createFile(foreign, "new").map(_ => ()))
      reads = local.getContents().zip(local.lookup("old"))
      answered <- Future.firstCompletedOf(List(reads.map(Some(_)), client.after(30.seconds).map(_ => None)))
      _ = release()
      _ <- reads
    yield
      answered.map((listed, found) => (listed.map(_.name), found.isDefined)) should be (Some((List("old"), true)))

  atest("a lookup finds an entry another server has just created"):
    for
      (_, local, foreign) <- sharedDirectory()
      found <- onceSeen(local, createFile(foreign, "new")):
        fs.loadDirectory(local.pointer).flatMap(_.lookup("new"))
    yield
      found should not be empty

  atest("a listing shows an entry another server has just created"):
    for
      (_, local, foreign) <- sharedDirectory()
      listed <- onceSeen(local, createFile(foreign, "new")):
        fs.loadDirectory(local.pointer).flatMap(_.getContents())
    yield
      listed.map(_.name) should contain theSameElementsAs List("old", "new")

  atest("a name another server has just deleted can be created again"):
    for
      (_, local, foreign) <- sharedDirectory()
      deleted <- local.getEntry("old")
      created <- onceSeen(local, foreign.delete("old")):
        createFile(local, "old")
      found <- local.getEntry("old")
    yield
      created.number should not be deleted.get.number
      found.map(_.number) should be (Some(created.number))

  atest("a file another server has just created can be deleted"):
    for
      (_, local, foreign) <- sharedDirectory()
      _ <- onceSeen(local, createFile(foreign, "new")):
        local.delete("new").flatten
      listed <- local.getContents()
    yield
      listed.map(_.name) should be (List("old"))

  atest("a file another server has just created can be renamed"):
    for
      (_, local, foreign) <- sharedDirectory()
      _ <- onceSeen(local, createFile(foreign, "new")):
        local.rename("new", "renamed")
      listed <- local.getContents()
    yield
      listed.map(_.name) should contain theSameElementsAs List("old", "renamed")

  atest("a directory another server has just emptied can be removed"):
    for
      (root, local, foreign) <- sharedDirectory()
      _ <- onceSeen(local, foreign.delete("old")):
        root.delete("d").flatten
      found <- root.getEntry("d")
    yield
      found should be (None)

  atest("a segment another server has just written is read, not zeros"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root)
      other <- SimpleFileSystem.load(client, "test-fs")
      foreign <- loadFile(other, ptr)
      _ <- writeSegments(foreign, 0, data(SegmentSize, 1))
      content <- whileUnapplied(writeSegments(foreign, SegmentSize, data(SegmentSize, 2))):
        for
          local <- loadFile(f, ptr)
          _ <- refreshUntil(local)(local.inode.size == 2 * SegmentSize)
          content <- local.debugReadFully()
        yield
          content
    yield
      content.toList should be ((data(SegmentSize, 1) ++ data(SegmentSize, 2)).toList)

  /** A file of `size` bytes, all 1, whose index has upper tiers, through a server that deletes no content */
  private def indexedFile(size: Int): Future[SimpleFile] =
    for
      f <- bootstrap()
      _ = fs = f
      server <- serverWithoutTasks()
      root <- server.loadRoot()
      ptr <- newFile(root, nodeSize = 1024)
      file <- loadFile(server, ptr)
      _ <- writeSegments(file, 0, data(size, 1))
      // The splits' finalization actions grow the index
      _ <- waitForTransactionsToComplete()
      _ <- file.refresh()
    yield
      file.inode.contents.tier should be >= 1
      file

  atest("a truncated and extended file reads zeros where its old segments were"):
    val size = 30 * SegmentSize
    for
      file <- indexedFile(size)
      _ = file.sfc.invalidateSegmentCache()
      before <- file.debugReadFully()
      _ <- file.truncate(SegmentSize)
      _ <- file.truncate(size)
      after <- file.debugReadFully()
    yield
      before.toList should be (data(size, 1).toList)
      after.toList should be ((data(SegmentSize, 1) ++ data(size - SegmentSize, 0)).toList)

  atest("a read of content does not wait for another server's undecided change"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root, dataPool = TreePool)
      other <- serverWithoutTasks()
      foreign <- loadFile(other, ptr)
      _ <- writeSegments(foreign, 0, data(SegmentSize, 1))
      _ <- waitForTransactionsToComplete()
      local <- loadFile(f, ptr)
      release <- undecided(foreign.write(0, List(DataBuffer(data(SegmentSize, 2)))).map(_ => ()))
      read = local.debugReadFully()
      answered <- Future.firstCompletedOf(List(read.map(Some(_)), client.after(30.seconds).map(_ => None)))
      _ = release()
      _ <- read
    yield
      answered.map(_.toList) should be (Some(data(SegmentSize, 1).toList))

  /** Has another server truncate `foreign`, of `size` bytes, to its first segment and extend it again. Yields this
    * server's object of the file, and what it read at `offset` while the index's stores had applied neither. The
    * extension is all the inode shows, so the read misses the truncate before it. That is the accepted gap
    */
  private def readCutOff(server: FileSystem, foreign: SimpleFile, size: Int,
                         offset: Int): Future[(SimpleFile, List[Byte])] =
    for
      local <- loadFile(server, foreign.pointer)
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(
        foreign.truncate(SegmentSize).flatMap(_ => foreign.truncate(size)).map(_ => ()), _.poolId == TreePool)
      _ <- refreshUntil(local)(local.revision == foreign.revision)
      stale <- local.read(offset, SegmentSize)
      _ = release()
      _ <- waitForTransactionsToComplete()
    yield
      (local, stale.get.getByteArray.toList)

  atest("a write does not use a segment that a read found in a stale index"):
    val size = 30 * SegmentSize
    val offset = 20 * SegmentSize
    for
      foreign <- indexedFile(size)
      (local, stale) <- readCutOff(fs, foreign, size, offset)
      _ <- local.write(offset, List(DataBuffer(data(2, 2))))
      _ <- refreshUntil(foreign)(foreign.revision == local.revision)
      content <- foreign.debugReadFully()
    yield
      stale should be (data(SegmentSize, 1).toList)
      content.toList should be ((data(SegmentSize, 1) ++ data(offset - SegmentSize, 0) ++ data(2, 2) ++
        data(size - offset - 2, 0)).toList)

  atest("a read that finds a segment from a stale index deleted looks it up again, though the inode is unchanged"):
    val size = 30 * SegmentSize
    val offset = 20 * SegmentSize
    for
      foreign <- indexedFile(size)
      cutOff <- segments(fs, foreign.pointer).map(_(offset / SegmentSize))
      // Keeps where the segments are, but not their content
      server <- serverWithoutTasks(contentCacheBytes = 0)
      (local, stale) <- readCutOff(server, foreign, size, offset)
      meta <- client.readMetadata(cutOff)
      _ <- client.transact: tx =>
        Future.successful(tx.setRefcount(cutOff, meta.refcount, meta.refcount.decrement()))
      _ <- waitForTransactionsToComplete()
      content <- local.read(offset, SegmentSize)
    yield
      stale should be (data(SegmentSize, 1).toList)
      content.map(_.getByteArray.toList) should be (Some(data(SegmentSize, 0).toList))

  // The first attempt of a write can read the index as it was before the truncate, whose inode change it has seen
  atest("a segment written after another server's truncate is not added to the index nodes cut off"):
    val size = 30 * SegmentSize
    val segment = Key(size)
    for
      foreign <- indexedFile(size)
      local <- loadFile(fs, foreign.pointer)
      _ <- whileUnapplied(foreign.truncate(SegmentSize)):
        val tx = client.newTransaction()
        for
          _ <- refreshUntil(local)(local.inode.size == SegmentSize)
          _ <- local.sfc.trees.writes.set(segment, Value(Array[Byte](1)), PutRequirement.MustNotExist)(using tx)
        yield
          tx.abort(new Exception("The attempt failed"))
      _ <- waitForTransactionsToComplete()
      _ <- local.write(size, List(DataBuffer(data(SegmentSize, 2))))
      _ <- foreign.refresh()
      content <- foreign.debugReadFully()
    yield
      content.toList should be (
        (data(SegmentSize, 1) ++ data(size - SegmentSize, 0) ++ data(SegmentSize, 2)).toList)

  atest("a write to a segment another server cut off and deleted succeeds, though the inode's stores are behind"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root, dataPool = TreePool)
      local <- loadFile(f, ptr)
      _ <- writeSegments(local, 0, data(2 * SegmentSize, 1))
      _ = local.sfc.invalidateSegmentCache()
      _ <- local.debugReadFully()
      List(_, segment) <- segments(f, ptr): @unchecked
      other <- serverWithoutTasks()
      foreign <- loadFile(other, ptr)
      _ <- whileUnapplied(foreign.truncate(5), pool = radicle.poolId):
        for
          meta <- client.readMetadata(segment)
          _ <- client.transact: tx =>
            Future.successful(tx.setRefcount(segment, meta.refcount, meta.refcount.decrement()))
          _ <- local.write(SegmentSize, List(DataBuffer(data(2, 2))))
        yield
          ()
      content <- local.debugReadFully()
    yield
      content.toList should be ((data(5, 1) ++ data(5, 0) ++ data(2, 2)).toList)

  atest("a read of a segment another server cut off and deleted ends at the new size while this one changes the file"):
    val changed = Promise[Unit]()
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      ptr <- newFile(root, dataPool = TreePool)
      local <- loadFile(f, ptr)
      // Caches where the segments are, but not their content
      _ <- writeSegments(local, 0, data(2 * SegmentSize, 1))
      List(_, segment) <- segments(f, ptr): @unchecked
      other <- serverWithoutTasks()
      foreign <- loadFile(other, ptr)
      content <- whileUnapplied(foreign.truncate(5), pool = radicle.poolId):
        for
          meta <- client.readMetadata(segment)
          _ <- client.transact: tx =>
            Future.successful(tx.setRefcount(segment, meta.refcount, meta.refcount.decrement()))
          _ <- local.holdOperations(changed.future)
          content <- local.read(0, 2 * SegmentSize)
        yield
          content
      _ = changed.success(())
    yield
      content.map(_.getByteArray.toList) should be (Some(data(5, 1).toList))

  /** `directory` as an object whose deletes do `first`, and then find no entry, the first time only */
  private def missingFirst(directory: Directory)(first: => Future[?]): Future[SimpleDirectory] =
    val misses = new AtomicInteger(1)
    directory.getInode().map: (inode, revision) =>
      new SimpleDirectory(directory.pointer, revision, inode, fs):
        override def tree: TieredKeyValueList =
          new TieredKeyValueList(client, super.tree.rootManager):
            override def deleteIfPresent(key: Key, requiredRevision: Option[ObjectRevision],
                                         requirements: List[KeyValueUpdate.KeyRequirement])
                                        (using t: Transaction): Future[Boolean] =
              if misses.getAndDecrement() > 0 then
                first.map(_ => false)
              else
                super.deleteIfPresent(key, requiredRevision, requirements)

  atest("a delete of an entry gone since it was looked up fails"):
    for
      (_, local, foreign) <- sharedDirectory()
      late <- missingFirst(local)(foreign.delete("old").flatten)
      err <- late.delete("old").failed
    yield
      err should be (DirectoryEntryDoesNotExist(local.pointer, "old"))

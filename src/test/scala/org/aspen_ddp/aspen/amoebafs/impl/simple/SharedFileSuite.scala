package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.PinAudit
import org.aspen_ddp.aspen.amoebafs.error.{InvalidInode, WriteFailed}
import org.aspen_ddp.aspen.amoebafs.nfs.AmoebaNFS
import org.aspen_ddp.aspen.amoebafs.{Directory, DirectoryPointer, File, FileHandle, FileInode, FilePointer, FileSystem,
  InodePointer, InodeTable}
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.common.DataBuffer

import org.aspen_ddp.aspen.client.{InvalidObject, ReadTimeout, Transaction}
import org.aspen_ddp.aspen.common.ida.IDA
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.common.transaction.TransactionId
import org.aspen_ddp.aspen.amoebafs.Inode
import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleBaseFile.FileOperation

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Loads of one inode share a single live object, which is refreshed by every load and by reads that reach its cached
  * end of file, so changes made through another object (another client or server) become visible.
  */
class SharedFileSuite extends FilesSystemTestSuite:
  import FilesSystemTestSuite.GatedFile
  import SharedFileSuite.ScriptedOpFile

  private def bytes(s: String): DataBuffer = DataBuffer(s.getBytes("UTF-8"))

  private def str(odb: Option[DataBuffer]): String = new String(odb.get.getByteArray, "UTF-8")

  private def scriptedFile(): Future[(FileSystem, FilePointer, ScriptedOpFile)] =
    for
      (f, fptr) <- newFile()
      (inode, _, revision) <- f.readInode(fptr)
    yield
      (f, fptr, new ScriptedOpFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida))

  private def newFile(): Future[(FileSystem, FilePointer)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
    yield
      (f, fptr)

  /** A file whose content writes all wait for `gate` */
  private def gatedFile(gate: Promise[Unit]): Future[GatedFile] =
    for
      (f, fptr) <- newFile()
      (inode, _, revision) <- f.readInode(fptr)
    yield
      new GatedFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida, gate)

  atest("Every open of a file shares one handle, so writes through different opens keep their order"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h1 = file.open()
      h2 = file.open()
      _ <- h1.write(0, List(bytes("aaa")))
      _ <- h2.write(0, List(bytes("bbb")))
      _ = gate.success(())
      _ <- h1.flush()
      _ <- h2.flush()
      content <- file.read(0, 3)
    yield
      h2 should be theSameInstanceAs h1
      str(content) should be ("bbb")

  /** Returns once the clock shows a later time than any read before */
  private def nextMillisecond(): Unit =
    val start = System.currentTimeMillis()
    while System.currentTimeMillis() <= start do Thread.sleep(1)

  atest("The times reported for an accepted write or truncate are those stored once it is applied"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h = file.open()
      _ <- h.write(0, List(bytes("aaa")))
      accepted = AmoebaNFS.nfsStat(file)
      _ = nextMillisecond()
      _ = gate.success(())
      _ <- h.flush()
      applied = AmoebaNFS.nfsStat(file)
      ftruncated = h.truncate(1)
      truncating = AmoebaNFS.nfsStat(file)
      _ <- ftruncated
      truncated = AmoebaNFS.nfsStat(file)
    yield
      applied.getMTime should be (accepted.getMTime)
      applied.getCTime should be (accepted.getCTime)
      truncated.getMTime should be (truncating.getMTime)
      truncated.getCTime should be (truncating.getCTime)

  atest("A change of attributes after a write was accepted keeps its ctime, reported and stored"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h = file.open()
      _ <- h.write(0, List(bytes("aaa")))
      accepted = AmoebaNFS.nfsStat(file)
      _ = nextMillisecond()
      _ <- file.setMode(0x1a4)
      changed = file.ctime.millis
      pending = AmoebaNFS.nfsStat(file)
      _ = gate.success(())
      _ <- h.flush()
      applied = AmoebaNFS.nfsStat(file)
    yield
      changed should be > accepted.getCTime
      pending.getCTime should be (changed)
      applied.getCTime should be (changed)
      applied.getMTime should be (accepted.getMTime)

  atest("A read waits only for pending changes that can affect it"):
    val gate = Promise[Unit]()
    for
      (f, fptr) <- newFile()
      _ <- foreignWrite(f, fptr, 0, "abcdef")
      (inode, _, revision) <- f.readInode(fptr)
      h = new GatedFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida, gate).open()
      _ <- h.write(1, List(bytes("xy")))
      before <- h.read(0, 1)
      after <- h.read(3, 3)
      overlapping = h.read(2, 2)
      // Past the stored size, which a pending write may extend
      pastEnd = h.read(4, 10)
      ftruncated = h.truncate(5)
      truncated = h.read(3, 3)
      _ <- f.readInode(fptr) // lets anything that does not wait for the gate finish
      _ <- waitForTransactionsToComplete()
      waited = List(overlapping, pastEnd, truncated).map(!_.isCompleted)
      _ = gate.success(())
      results <- Future.sequence(List(overlapping, pastEnd, truncated))
      _ <- ftruncated
    yield
      str(before) should be ("a")
      str(after) should be ("def")
      waited should be (List(true, true, true))
      str(results.head) should be ("yd")
      str(results(2)) should be ("de")

  atest("A failed handle is replaced by the next open"):
    val gate = Promise[Unit]()
    for
      file <- gatedFile(gate)
      h1 = file.open()
      _ <- h1.write(0, List(bytes("aaa")))
      queuedOpen = file.open()
      _ = gate.failure(new RuntimeException("injected write failure"))
      err <- recoverToExceptionIf[WriteFailed](h1.flush())
      h2 = file.open()
    yield
      queuedOpen should be theSameInstanceAs h1
      h1.failed should be (true)
      h2 should not be theSameInstanceAs (h1)
      h2.failed should be (false)

  // open holds the file's lock, which the handle's operations take while holding the handle's
  atest("Opening a file does not wait for the lock of its handle"):
    for
      (f, fptr) <- newFile()
      file <- f.loadFile(fptr)
      h = file.open()
      reopened = h.synchronized:
        val p = Promise[FileHandle]()
        val t = new Thread(() => { p.success(file.open()); () }, "reopen")
        t.setDaemon(true)
        t.start()
        t.join(10_000)
        p.future.value
    yield
      reopened.map(_.get) should be (Some(h))

  // A READ between the two would cache the old content as the new revision's, and keep serving it
  atest("A refresh drops the content caches before another writer's inode is visible"):
    for
      (f, fptr) <- newFile()
      (inode, _, revision) <- f.readInode(fptr)
      seen = new AtomicReference(List.empty[ObjectRevision])
      file = new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida):
        override protected def onForeignUpdate(): Unit =
          seen.updateAndGet(this.revision :: _)
          super.onForeignUpdate()
      h = file.open()
      _ <- h.write(0, bytes("old"))
      _ <- h.flush()
      _ <- h.read(0, 3)
      before = file.revision
      _ = seen.set(Nil)
      _ <- foreignWrite(f, fptr, 0, "new")
      _ <- file.refresh()
      content <- h.read(0, 3)
    yield
      seen.get should be (List(before))
      file.revision should not be before
      str(content) should be ("new")

  atest("A transient read error refreshing the inode after a collision is retried, not a failed write"):
    val armed = new AtomicBoolean(false)
    for
      f <- faultyInodeReads(iptr => if armed.getAndSet(false) then Some(new ReadTimeout(iptr.pointer)) else None)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      local <- f.loadFile(fptr)
      h = local.open()
      // Creates the content tree, so the only inode read of the next write is the refresh after its collision
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      // Leaves the local object's cached inode stale, so its next write collides and refreshes it
      _ <- foreignWrite(f, fptr, 0, "def")
      _ = armed.set(true)
      _ <- h.write(0, List(bytes("xyz")))
      _ <- h.flush()
      content <- h.read(0, 3)
    yield
      armed.get should be (false) // the refresh consumed the fault
      h.failed should be (false)
      str(content) should be ("xyz")

  atest("Loads, lookups and handles of one inode share one object"):
    for
      (f, fptr) <- newFile()
      f1 <- f.loadFile(fptr)
      f2 <- f.loadFile(fptr)
      byNumber <- f.lookup(fptr.number)
      byPointer <- f.lookup(fptr)
      root1 <- f.loadRoot()
      root2 <- f.loadRoot()
    yield
      f2 should be theSameInstanceAs f1
      byNumber.get should be theSameInstanceAs f1
      byPointer should be theSameInstanceAs f1
      f1.open().file should be theSameInstanceAs f1
      root2 should be theSameInstanceAs root1

  /** A new filesystem whose inode table lookups go through `lookup`, given the number and the real table's lookup.
    * Becomes `fs`.
    */
  private def interceptedTable(intercept: (Long, Long => Future[Option[InodePointer]]) => Future[Option[InodePointer]]): Future[FileSystem] =
    for
      rootPool <- client.getStoragePool(radicle.poolId)
      alloc = new PoolObjectAllocator(client, rootPool)
      (_, fsRoot) <- SimpleFileSystem.create(client, alloc, "test-fs")
      _ <- waitForTransactionsToComplete()
      base <- SimpleFileSystem.load(client, fsRoot)
      kvos <- client.read(fsRoot)
    yield
      val f = new SimpleFileSystem(client, kvos, alloc, base.taskExecutor):
        override private[amoebafs] lazy val inodeTable: InodeTable =
          val self = this
          new InodeTable:
            val fs: FileSystem = self
            def prepareInodeAllocation(inode: Inode, directory: DirectoryPointer)
                                      (using tx: Transaction): Future[InodePointer] =
              base.inodeTable.prepareInodeAllocation(inode, directory)
            def delete(pointer: InodePointer)(using tx: Transaction): Future[Unit] = base.inodeTable.delete(pointer)
            def lookup(inodeNumber: Long): Future[Option[InodePointer]] = intercept(inodeNumber, base.inodeTable.lookup)
      fs = f
      f

  atest("A lookup by number of a live file refreshes it without reading the inode table"):
    val tableReads = new AtomicInteger(0)
    for
      f <- interceptedTable: (number, lookup) =>
        tableReads.incrementAndGet()
        lookup(number)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      local <- f.loadFile(fptr)
      _ <- foreignWrite(f, fptr, 0, "abc")
      before = tableReads.get
      found <- f.lookup(fptr.number)
      after = tableReads.get
    yield
      found.get should be theSameInstanceAs local
      local.size should be (3)
      after should be (before)

  // As an NFS client does: it has the number from the LOOKUP or CREATE before
  atest("A lookup by number of a file created or looked up before does not read the inode table"):
    val tableReads = new AtomicInteger(0)
    for
      f <- interceptedTable: (number, lookup) =>
        tableReads.incrementAndGet()
        lookup(number)
      root <- f.loadRoot()
      created <- root.createFile("created", mode = 0, uid = 1, gid = 2)
      other <- SimpleFileSystem.load(client, "test-fs")
      otherRoot <- other.loadRoot()
      foreign <- otherRoot.createFile("foreign", mode = 0, uid = 1, gid = 2)
      _ <- root.lookup("foreign")
      before = tableReads.get
      foundCreated <- f.lookup(created.number)
      foundForeign <- f.lookup(foreign.number)
      after = tableReads.get
      _ <- root.delete("created")
      deleted <- f.lookup(created.number)
    yield
      foundCreated.map(_.pointer.pointer.id) should be (Some(created.pointer.id))
      foundForeign.map(_.pointer.pointer.id) should be (Some(foreign.pointer.id))
      after should be (before)
      deleted should be (None)

  atest("A lookup by number of a live file that was deleted finds the inode that reused its number"):
    val reused = new java.util.concurrent.ConcurrentHashMap[Long, InodePointer]()
    for
      f <- interceptedTable: (number, lookup) =>
        Option(reused.get(number)) match
          case Some(iptr) => Future.successful(Some(iptr))
          case None => lookup(number)
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      other <- root.createFile("g", mode = 0, uid = 1, gid = 2)
      old <- f.loadFile(fptr)
      fdel <- root.delete("f")
      _ <- fdel
      _ = reused.put(fptr.number, new FilePointer(fptr.number, other.pointer))
      found <- f.lookup(fptr.number)
    yield
      old.pointer.number should be (fptr.number) // keeps the deleted file's object live through the lookup
      found.get.pointer.pointer.id should be (other.pointer.id)

  atest("A load refreshes the shared object"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      _ <- foreignWrite(f, fptr, 0, "abc")
      reloaded <- f.loadFile(fptr)
    yield
      reloaded should be theSameInstanceAs local
      local.size should be (3)

  atest("Refreshes and loads see a change another server acknowledged before the stores applied it"):
    for
      (f, fptr) <- newFile()
      foreign <- foreignFile(f, fptr)
      live <- f.loadFile(fptr)
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(foreign.setUID(42))
      // Both wait for the outcome, which is delivered only once their reads have been answered
      frefreshed = live.refresh()
      floaded = SimpleFileSystem.load(client, "test-fs").flatMap(_.loadFile(fptr))
      _ = client.backgroundTaskManager.schedule(100.millis)(f.executionContext.execute(() => release()))
      _ <- frefreshed
      loaded <- floaded
    yield
      live.uid should be (42)
      loaded.uid should be (42)

  atest("A directory can be moved into one that another server moved out of it before the stores applied that"):
    def createDirectory(parent: Directory, name: String): Future[Directory] =
      parent.createDirectory(name, mode = 0, uid = 1, gid = 2).flatMap(parent.fs.loadDirectory)
    for
      (f, _) <- newFile()
      root <- f.loadRoot()
      outer <- createDirectory(root, "outer")
      middle <- createDirectory(outer, "middle")
      inner <- createDirectory(middle, "inner")
      elsewhere <- createDirectory(root, "elsewhere")
      other <- SimpleFileSystem.load(client, "test-fs")
      otherMiddle <- other.loadDirectory(middle.pointer)
      otherElsewhere <- other.loadDirectory(elsewhere.pointer)
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(Directory.move(otherMiddle, "inner", otherElsewhere, "inner"))
      fmoved = Directory.move(root, "outer", inner, "outer")
      _ = client.backgroundTaskManager.schedule(100.millis)(f.executionContext.execute(() => release()))
      _ <- fmoved
      found <- inner.getEntry("outer")
    yield
      found.map(_.number) should be (Some(outer.pointer.number))

  /** Runs `find` on this server once another one's create of "new" in the root is acknowledged, but not applied: the
    * stores hear the outcome 100 ms later. Yields the new file and what was found
    */
  private def findUnapplied(find: (SimpleDirectory, FilePointer) => Future[Option[InodePointer]]): Future[(FilePointer, Option[InodePointer])] =
    val created = Promise[FilePointer]()
    for
      (f, _) <- newFile()
      root <- f.loadRoot()
      other <- SimpleFileSystem.load(client, "test-fs")
      otherRoot <- other.loadRoot()
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly:
        otherRoot.createFile("new", mode = 0, uid = 1, gid = 2).map(fptr => created.success(fptr)).map(_ => ())
      fptr <- created.future
      ffound = find(root.asInstanceOf[SimpleDirectory], fptr)
      _ = client.backgroundTaskManager.schedule(100.millis)(f.executionContext.execute(() => release()))
      found <- ffound
    yield
      (fptr, found)

  atest("A lookup by number finds a file another server created before the stores applied it"):
    for
      (fptr, found) <- findUnapplied((root, fptr) => root.fs.lookup(fptr.number).map(_.map(_.pointer)))
    yield
      found.map(_.number) should be (Some(fptr.number))

  /** Looks the file up by name, with the directory last refreshed while this server was changing it. `thenLookup` is
    * given the end of that change
    */
  private def findInChangingDirectory(thenLookup: (Promise[Unit], SimpleDirectory) => Future[Option[InodePointer]]): Future[org.scalatest.Assertion] =
    val changed = Promise[Unit]()
    for
      (fptr, found) <- findUnapplied: (root, _) =>
        for
          _ <- root.holdOperations(changed.future)
          _ <- root.refresh()
          found <- thenLookup(changed, root)
        yield
          found
      _ = changed.trySuccess(())
    yield
      found.map(_.number) should be (Some(fptr.number))

  atest("A lookup by name in a directory this server is changing finds a file another server created before the stores applied it"):
    findInChangingDirectory((_, root) => root.lookup("new"))

  atest("A lookup by name finds such a file also if this server's change has ended since the directory was refreshed"):
    findInChangingDirectory: (changed, root) =>
      changed.success(())
      for
        _ <- root.fs.readInode(root.pointer) // lets the change end
        found <- root.lookup("new")
      yield
        found

  atest("A lookup of a name that does not exist reads the directory's inode again only if its refresh was not settled"):
    val inodeReads = new AtomicInteger(0)
    val changed = Promise[Unit]()
    for
      f <- faultyInodeReads: _ =>
        inodeReads.incrementAndGet()
        None
      loaded <- f.loadRoot()
      root = loaded.asInstanceOf[SimpleDirectory]
      _ <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      _ <- root.refresh()
      before = inodeReads.get
      absent <- root.lookup("absent")
      settled = inodeReads.get - before
      _ <- root.holdOperations(changed.future)
      _ <- root.refresh()
      beforeUnsettled = inodeReads.get
      _ <- root.lookup("absent")
      _ <- root.lookup("f")
      unsettled = inodeReads.get - beforeUnsettled
      _ = changed.success(())
      _ <- root.fs.readInode(root.pointer) // lets the change end
      _ <- root.refresh()
      beforeSettled = inodeReads.get
      _ <- root.lookup("absent")
      settledAgain = inodeReads.get - beforeSettled
    yield
      absent should be (None)
      (settled, unsettled, settledAgain) should be ((0, 1, 0))

  atest("A read past the cached end of file sees data another writer appended"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      first <- h.read(0, 3)
      _ <- foreignWrite(f, fptr, 3, "def")
      appended <- h.read(3, 3)
      buf = new Array[Byte](3)
      nfsRead <- AmoebaNFS.readHandle(h, buf, 3, 3, local.size)
      pastEnd <- AmoebaNFS.readHandle(h, new Array[Byte](3), 10, 3, local.size)
    yield
      str(first) should be ("abc")
      str(appended) should be ("def")
      nfsRead should be (3)
      new String(buf, "UTF-8") should be ("def")
      pastEnd should be (0)

  atest("A read refreshes the inode only if its range passes the end of file"):
    val inodeReads = new AtomicInteger(0)
    for
      f <- faultyInodeReads: _ =>
        inodeReads.incrementAndGet()
        None
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      _ <- foreignWrite(f, fptr, 0, "abcdef")
      file <- foreignFile(f, fptr)
      before = inodeReads.get
      head <- new SimpleFileHandle(file, 0).read(0, 3)
      tail <- new SimpleFileHandle(file, 0).read(3, 3)
      within = inodeReads.get - before
      past <- new SimpleFileHandle(file, 0).read(3, 4)
      beyond = inodeReads.get - before - within
    yield
      str(head) should be ("abc")
      str(tail) should be ("def")
      str(past) should be ("def")
      within should be (0)
      beyond should be (1)

  atest("A read within the cached size of a file deleted elsewhere fails with InvalidInode"):
    for
      (f, fptr) <- newFile()
      _ <- foreignWrite(f, fptr, 0, "abc")
      // Holds the inode but none of the content
      file <- foreignFile(f, fptr)
      root <- f.loadRoot()
      fdel <- root.delete("f")
      _ <- fdel
      err <- new SimpleFileHandle(file, 0).read(0, 3).failed
    yield
      err shouldBe an [InvalidInode]

  atest("After a refresh, cached content another writer overwrote is not served"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      cached <- h.read(0, 3)
      _ <- foreignWrite(f, fptr, 0, "xyz")
      _ <- f.loadFile(fptr) // what NFS getattr does on open
      overwritten <- h.read(0, 3)
    yield
      str(cached) should be ("abc")
      str(overwritten) should be ("xyz")

  atest("A refresh that finds another writer's change clears the content tree's cache"):
    for
      (f, fptr) <- newFile()
      local <- f.loadFile(fptr)
      sfile = local.asInstanceOf[SimpleFile]
      h = local.open()
      _ <- h.write(0, List(bytes("abc")))
      _ <- h.flush()
      _ <- f.loadFile(fptr) // no foreign change: the cache is kept
      before = sfile.sfc.contentTreeCacheGeneration
      _ <- foreignWrite(f, fptr, 0, "xyz")
      _ <- f.loadFile(fptr)
    yield
      sfile.sfc.contentTreeCacheGeneration should not be (before)

  atest("Attribute changes and handle writes go through one object without losing either"):
    for
      (f, fptr) <- newFile()
      file <- f.loadFile(fptr)
      h = file.open()
      fwrite = h.write(0, List(bytes("abc"))).flatMap(_ => h.flush())
      other <- f.loadFile(fptr)
      fmode = other.setMode(0x1a4)
      _ <- fwrite
      _ <- fmode
      (inode, _, revision) <- f.readInode(fptr)
      content <- h.read(0, 3)
    yield
      other should be theSameInstanceAs file
      inode.mode & 0xfff should be (0x1a4)
      inode.asInstanceOf[FileInode].size should be (3)
      file.revision should be (revision)
      str(content) should be ("abc")

  /** Back-to-back writes until `done`. At most `max`, so that a change losing to them shows as retries, not as a hang */
  private def writeUntil(file: File, done: AtomicBoolean, max: Int): Future[Unit] =
    if done.get || max == 0 then Future.unit
    else file.write(0, List(bytes("b"))).flatMap(_ => writeUntil(file, done, max - 1))

  // Every write moves the inode's revision, which a change of the link count requires
  atest("Links to a file being written are added, removed and replaced on the first attempt"):
    for
      (f, fptr) <- newFile()
      root <- f.loadRoot()
      _ <- root.createFile("other", mode = 0, uid = 1, gid = 2)
      file <- f.loadFile(fptr)
      _ <- file.write(0, bytes("a"))
      _ <- waitForTransactionsToComplete()
      done = new AtomicBoolean(false)
      audit = new PinAudit(client)
      fwrites = writeUntil(file, done, 2000)
      _ <- root.hardLink("g", file)
      _ <- root.hardLink("h", file)
      _ <- root.delete("g")
      _ <- file.refresh()
      linked = file.links
      _ <- root.rename("other", "h")
      _ <- file.refresh()
      replaced = file.links
      _ <- root.delete("f").flatMap(identity)
      _ = done.set(true)
      _ <- fwrites.recover { case _: InvalidInode => () }
      _ <- waitForTransactionsToComplete()
      _ = audit.stop()
    yield
      audit.touching(root.pointer.pointer).size should be (5)
      linked should be (2)
      replaced should be (1)

  atest("Refreshes racing writes never leave the cached inode behind the stored one"):
    for
      (f, fptr) <- newFile()
      file <- f.loadFile(fptr)
      h = file.open()
      ops = (0 until 10).toList.map: i =>
        val fw = h.write(i, List(bytes("x"))).flatMap(_ => h.flush())
        val fr = file.refresh()
        fw.flatMap(_ => fr)
      _ <- Future.sequence(ops)
      _ <- h.flush()
      (inode, _, revision) <- f.readInode(fptr)
    yield
      file.revision should be (revision)
      file.size should be (inode.asInstanceOf[FileInode].size)

  atest("A deleted file fails to load, and keeps failing"):
    for
      (f, fptr) <- newFile()
      _ <- f.loadFile(fptr)
      root <- f.loadRoot()
      fdel <- root.delete("f")
      _ <- fdel
      err1 <- f.loadFile(fptr).failed
      err2 <- f.loadFile(fptr).failed
    yield
      err1 shouldBe an [InvalidInode]
      err2 shouldBe an [InvalidInode]

  atest("An operation whose preparation fails permanently on an unchanged inode fails, and later operations run"):
    val attempts = new AtomicInteger(0)
    for
      (f, fptr, file) <- scriptedFile()
      err <- file.scriptedOp: _ =>
        attempts.incrementAndGet()
        Future.failed(new InvalidObject(fptr.pointer, provesDeletion = true))
      .failed
      _ <- file.setUID(42)
    yield
      err shouldBe an [InvalidObject]
      attempts.get should be (1)
      file.inode.uid should be (42)

  atest("An operation whose preparation fails permanently is retried when the refresh finds the file changed"):
    val attempts = new AtomicInteger(0)
    for
      (f, fptr, file) <- scriptedFile()
      _ <- file.scriptedOp: tx =>
        if attempts.incrementAndGet() == 1 then
          // Another client changed the file: the stale state this attempt read may be what failed it
          foreignWrite(f, fptr, 0, "abc").flatMap: _ =>
            Future.failed(new InvalidObject(fptr.pointer, provesDeletion = true))
        else
          Future.unit
    yield
      attempts.get should be (2)
      file.size should be (3)

  // The content tree is created before the write's op is queued, in a transaction of its own
  atest("The first write to a file deleted meanwhile fails with InvalidInode instead of retrying forever"):
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      file <- f.loadFile(fptr)
      _ <- root.delete("f").flatMap(identity)
      err <- file.write(0, List(DataBuffer(Array[Byte](1)))).failed
    yield
      err shouldBe an [InvalidInode]

  atest("A committed operation does not replace a newer inode a refresh cached before it"):
    val newer = ObjectRevision(TransactionId(java.util.UUID.randomUUID()))
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      fptr <- root.createFile("f", mode = 0, uid = 1, gid = 2)
      (inode, _, revision) <- f.readInode(fptr)
      // The refresh lands between the operation's commit and its update of the cached inode
      file = new SimpleFile(fptr, revision, inode.asInstanceOf[FileInode], f, net.ida):
        override private[amoebafs] def installCommitted(required: ObjectRevision, updated: Inode, rev: ObjectRevision): Boolean =
          setCachedInode(updated.update(uid = Some(77)), newer)
          super.installCommitted(required, updated, rev)
      _ <- file.setGID(9)
    yield
      file.revision should be (newer)
      file.uid should be (77)
      file.gid should be (9)

object SharedFileSuite:
  /** A file whose scriptedOp runs `prepare` as an operation's preparation, then stamps the inode */
  class ScriptedOpFile(pointer: FilePointer, revision: ObjectRevision, inode: FileInode, fs: FileSystem, dataIDA: IDA)
    extends SimpleFile(pointer, revision, inode, fs, dataIDA):

    def scriptedOp(prepare: Transaction => Future[Unit]): Future[Unit] =
      enqueueOp(new FileOperation:
        def prepareTransaction(pointer: DataObjectPointer, revision: ObjectRevision, inode: Inode)
                              (using tx: Transaction, ec: ExecutionContext): Future[(Inode, () => Future[Unit])] =
          prepare(tx).map: _ =>
            val updated = inode.update(ctime = Some(org.aspen_ddp.aspen.amoebafs.Timespec.now))
            tx.overwrite(pointer, revision, updated.toDataBuffer)
            (updated, () => Future.unit))

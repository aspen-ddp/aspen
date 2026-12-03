package org.aspen_ddp.aspen.amoebafs.impl.simple

import java.nio.charset.StandardCharsets
import org.aspen_ddp.aspen.PinAudit
import org.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import org.aspen_ddp.aspen.client.{TestTransactions, Transaction}
import org.aspen_ddp.aspen.client.tkvl.{BrokenTree, Root, RootAlreadyModified, SinglePoolNodeAllocator, TieredKeyValueList}
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, Insert, IntegerKeyOrdering, Key, KeyAlreadyExists, LexicalKeyOrdering, ObjectPointer, ObjectRevision}
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import org.aspen_ddp.aspen.amoebafs.error.{DirectoryEntryDoesNotExist, DirectoryEntryExists, DirectoryNotEmpty, HardLinkToDirectory, InvalidInode, IsADirectory, MoveIntoOwnSubtree, NameTooLong, NotADirectory}
import org.aspen_ddp.aspen.amoebafs.{Directory, DirectoryInode, DirectoryKey, DirectoryPointer, FileInode, FileMode, FilePointer, FileSystem, Inode, InodePointer, Timespec}
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.network.Codec
import org.aspen_ddp.aspen.common.util.{int2byte, uuid2byte}
import org.aspen_ddp.aspen.compute.SteppedDurableTask

import scala.concurrent.Future

class DirectorySuite extends FilesSystemTestSuite:
  def cdir(dir: Directory, name: String, mode: Int, uid: Int, gid: Int): Future[DirectoryPointer] =
    given tx: Transaction = dir.fs.client.newTransaction()
    val fprep = dir.prepareCreateDirectory(name, mode, uid, gid)
    fprep.foreach(_ => tx.commit())
    fprep.flatMap(fresult => fresult)

  atest("Amoeba Bootstrap"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      (rootInode, _) <- rootDir.getInode()
    yield
      rootInode.uid should be (0)

  atest("Create Directory"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      newDirPointer <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      (newInode, _) <- newDir.getInode()
      newContent <- rootDir.getContents()
    yield
      initialContent.length should be (0)
      newInode.uid should be (1)
      newInode.gid should be (2)
      newContent.length should be (1)
      newContent.head.name should be ("foo")

  atest("Directory link counts are always 1"):
    def links(fs: FileSystem, ptrs: DirectoryPointer*): Future[List[Int]] =
      Future.sequence(ptrs.toList.map(p => fs.readInode(p).map(_._1.links)))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      bPtr <- cdir(a, "b", mode=0, uid=1, gid=2)
      cPtr <- cdir(rootDir, "c", mode=0, uid=1, gid=2)
      created <- links(fs, rootDir.pointer, aPtr, bPtr, cPtr)
      c <- fs.loadDirectory(cPtr)
      _ <- Directory.move(a, "b", c, "b")
      moved <- links(fs, rootDir.pointer, aPtr, bPtr, cPtr)
      _ <- c.refresh()
      fdeleted <- c.delete("b")
      _ <- fdeleted
      removed <- links(fs, rootDir.pointer, aPtr, cPtr)
    yield
      created should be (List(1, 1, 1, 1))
      moved should be (List(1, 1, 1, 1))
      removed should be (List(1, 1, 1))

  atest("Change Directory UID"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      newDirPointer <- cdir(rootDir,"foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      origUID = newDir.uid
      _ <- newDir.setUID(5)
      newDir2 <- fs.loadDirectory(newDirPointer)
    yield
      origUID should be (1)
      newDir.uid should be (5)
      newDir2.uid should be (5)

  atest("Change Directory UID with recovery from revision mismatch"):
    def vbump(ptr: ObjectPointer, revision: ObjectRevision): Future[Unit] =
      given tx: Transaction = client.newTransaction()
      tx.bumpVersion(ptr, revision)
      tx.commit().map(_=>())

    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()

      newDirPointer <- cdir(rootDir,"foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      (_, revision) <- newDir.getInode()
      origUID = newDir.uid

      _ <- vbump(newDir.pointer.pointer, revision)

      _ <- newDir.setUID(5)

      newDir2 <- fs.loadDirectory(newDirPointer)
    yield
      origUID should be (1)
      newDir.uid should be (5)
      newDir2.uid should be (5)

  atest("Setting a directory's parent pairs its cached inode with that inode's own revision"):
    /** A directory object whose `inode` getter lets a refresh land just after it reads, as a commit can between two
      * separate reads of the cached state */
    class RacingDirectory(ptr: DirectoryPointer, rev: ObjectRevision, ino: DirectoryInode, fs: FileSystem)
        extends SimpleDirectory(ptr, rev, ino, fs):
      @volatile var afterInodeRead: () => Unit = () => ()
      override def inode: DirectoryInode =
        val i = super.inode
        val hook = afterInodeRead
        afterInodeRead = () => ()
        hook()
        i
      def landRefresh(i: Inode, r: ObjectRevision): Unit = setCachedInode(i, r)

    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      xPtr <- cdir(rootDir, "x", mode=0, uid=1, gid=2)
      pPtr <- cdir(rootDir, "p", mode=0, uid=1, gid=2)
      parent <- fs.loadDirectory(pPtr)
      (staleInode, staleRevision) <- fs.loadDirectory(xPtr).flatMap(_.getInode())
      racing = new RacingDirectory(xPtr, staleRevision, staleInode, fs)
      // Another client changes x's mode; the racing object learns of it only between its reads
      _ <- fs.loadDirectory(xPtr).flatMap(_.setMode(FileMode.S_IRWXU))
      (newInode, _, newRevision) <- fs.readInode(xPtr)
      _ = racing.afterInodeRead = () => racing.landRefresh(newInode, newRevision)
      tx = fs.client.newTransaction()
      _ = racing.prepareSetParentDirectory(parent)(using tx)
      _ <- tx.commit().transform(scala.util.Success(_))
      (storedInode, _, _) <- fs.readInode(xPtr)
    yield
      (storedInode.mode & ~FileMode.S_IFMT) should be (FileMode.S_IRWXU)

  atest("Change multiple metadata attributes"):
    val u = 6
    val g = 7
    val m = 1
    val ct = Timespec(1,2)
    val mt = Timespec(3,4)
    val at = Timespec(4,5)
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      newDirPointer <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      fu = newDir.setUID(u)
      fg = newDir.setGID(g)
      fm = newDir.setMode(m)
      fx = newDir.setMtime(mt)
      fa = newDir.setAtime(at)
      fc = newDir.setCtime(ct) // Last: every other change stamps the ctime
      _ <- Future.sequence(List(fu, fg, fm, fx, fa, fc))
      d <- fs.loadDirectory(newDirPointer)
    yield
      d.uid should be (u)
      d.gid should be (g)
      d.mode should be (m | FileMode.S_IFDIR)
      d.ctime should be (ct)
      d.mtime should be (mt)
      d.atime should be (at)

  atest("Delete non-empty Directory"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      newDirPointer <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      _ <- cdir(newDir, "bar", mode=0, uid=1, gid=2)
      dc <- newDir.getContents()
      if dc.length == 1
      _ <- recoverToSucceededIf[DirectoryNotEmpty](rootDir.delete("foo"))
    yield
      initialContent.length should be (0)

  atest("Create file fails if file already exists"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      _ <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryEntryExists](rootDir.createFile("foo", mode=0, uid=1, gid=2))
    yield
      initialContent.length should be (0)

  atest("Insert fails, replacing nothing, if the name exists"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      fooPtr <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      barPtr <- cdir(rootDir, "bar", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryEntryExists](rootDir.insert("foo", barPtr))
      entry <- rootDir.getEntry("foo")
    yield
      entry.map(_.number) should be (Some(fooPtr.number))

  atest("Delete file fails if file does not exist"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      _ <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryEntryDoesNotExist](rootDir.delete("INVALID"))
    yield
      initialContent.length should be (0)

  atest("Rename file fails if source file does not exist"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      _ <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryEntryDoesNotExist](rootDir.rename("INVALID", "bar"))
    yield
      initialContent.length should be (0)

  atest("Rename fails if destination file is a non-empty directory"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      _ <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      barPtr <- cdir(rootDir, "bar", mode=0, uid=1, gid=2)
      barDir <- fs.loadDirectory(barPtr)
      _ <- cdir(barDir, "bar_subdir", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryNotEmpty](rootDir.rename("foo", "bar"))
    yield
      initialContent.length should be (0)

  atest("Rename file succeeds if destination file exists"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      _ <- cdir(rootDir, "foo", mode = 0, uid = 1, gid = 2)
      _ <- cdir(rootDir, "bar", mode = 0, uid = 1, gid = 2)
      _ <- rootDir.rename("foo", "bar")
    yield
      initialContent.length should be(0)

  atest("HardLink file fails with DirectoryEntryExists if the destination name exists"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      initialContent <- rootDir.getContents()
      fooptr <- createFile(rootDir, "foo")
      _ <- cdir(rootDir, "bar", mode=0, uid=1, gid=2)
      foo <- fs.lookup(fooptr)
      _ <- recoverToSucceededIf[DirectoryEntryExists](rootDir.hardLink("bar", foo))
    yield
      initialContent.length should be (0)

  atest("Delete empty Directory"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      _ <- rootDir.delete("foo")
      oentry <- rootDir.getEntry("foo")
    yield
      oentry should be (None)

  atest("Delete Directory with data tiered list"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      newDirPointer <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      _ <- cdir(newDir, "bar", mode=0, uid=1, gid=2)
      dc <- newDir.getContents()
      if dc.length == 1
      _ <- newDir.delete("bar")
      obar <- newDir.getEntry("bar")
      _ <- rootDir.delete("foo")
      ofoo <- rootDir.getEntry("foo")
    yield
      obar should be (None)
      ofoo should be (None)

  atest("Test Symlink"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateSymlink("foo", mode=0, uid=1, gid=2, link="bar")
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      sl1 <- fs.loadSymlink(sptr)
      origSize = sl1.size
      origLink = sl1.symLinkAsString
      _<-sl1.setSymLink("quux".getBytes(StandardCharsets.UTF_8))
      sl2 <- fs.loadSymlink(sptr)
    yield
      origSize should be (3)
      origLink should be ("bar")
      sl1.size should be (4)
      sl1.symLinkAsString should be ("quux")
      sl2.size should be (4)
      sl2.symLinkAsString should be ("quux")

  atest("Test UnixSocket"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateUnixSocket("foo", mode=0, uid=1, gid=2)
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      us <- fs.loadUnixSocket(sptr)
    yield
      us.uid should be (1)

  atest("Test FIFO"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateFIFO("foo", mode=0, uid=1, gid=2)
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      us <- fs.loadFIFO(sptr)
    yield
      us.uid should be (1)

  atest("Test CharacterDevice"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateCharacterDevice("foo", mode=0, uid=1, gid=2, rdev=10)
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      us <- fs.loadCharacterDevice(sptr)
      _ <- us.setrdev(20)
      reloaded <- fs.loadCharacterDevice(sptr)
      _ <- reloaded.refresh()
    yield
      us.uid should be (1)
      us.rdev should be (20)
      reloaded.rdev should be (20)

  atest("Test BlockDevice"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateBlockDevice("foo", mode=0, uid=1, gid=2, rdev=10)
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      us <- fs.loadBlockDevice(sptr)
      _ <- us.setrdev(20)
      reloaded <- fs.loadBlockDevice(sptr)
      _ <- reloaded.refresh()
    yield
      us.uid should be (1)
      us.rdev should be (20)
      reloaded.rdev should be (20)

  atest("Test Hardlink"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.getContents()
      sptr <-
        given tx: Transaction = rootDir.fs.client.newTransaction()
        val fprep = rootDir.prepareCreateBlockDevice("foo", mode=0, uid=1, gid=2, rdev=10)
        fprep.foreach(_ => tx.commit())
        fprep.flatMap(fresult => fresult)
      us <- fs.loadBlockDevice(sptr)
      _ <- fs.client.transact { tx =>
        given t: Transaction = tx
        rootDir.prepareHardLink("bar", us)
      }
      us2 <- fs.loadBlockDevice(sptr)
      postLinkContent <- rootDir.getContents()
    yield
      us2.links should be (2)
      postLinkContent.size should be (2)

  // ========== CORNER CASE TESTS ==========

  atest("Create directory with very long name"):
    val longName = "a" * 255 // Maximum typical filename length
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      newDirPointer <- cdir(rootDir, longName, mode=0, uid=1, gid=2)
      newDir <- fs.loadDirectory(newDirPointer)
      contents <- rootDir.getContents()
    yield
      contents.length should be (1)
      contents.head.name should be (longName)

  atest("Create directory with special characters in name"):
    val specialName = "test-dir_with.special@chars#123"
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      newDirPointer <- cdir(rootDir, specialName, mode=0, uid=1, gid=2)
      contents <- rootDir.getContents()
    yield
      contents.length should be (1)
      contents.head.name should be (specialName)

  atest("Large directory with many entries"):
    val numEntries = 50
    def rcreate(rootDir: Directory, l: List[Int]): Future[Unit] =
      if l.isEmpty then
        Future.unit
      else
        //println("---------------------------------------------")
        //println(s"Creating directory number ${l.head}")
        cdir(rootDir, s"dir${l.head}", mode=0, uid=1, gid=2).flatMap: _ =>
          rcreate(rootDir, l.tail)

    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      //_ <- Future.sequence((1 to numEntries).map(i => cdir(rootDir, s"dir$i", mode=0, uid=1, gid=2)))
      _ <- rcreate(rootDir, (1 to numEntries).toList)
      contents <- rootDir.getContents()
    yield
      contents.length should be (numEntries)
      contents.map(_.name).toSet should be ((1 to numEntries).map(i => s"dir$i").toSet)

  atest("Deep directory nesting"):
    val depth = 10
    def createNestedDirs(fs: FileSystem, dir: Directory, currentDepth: Int): Future[Directory] =
      if currentDepth == 0 then
        Future.successful(dir)
      else
        val dirName = s"level$currentDepth"
        cdir(dir, dirName, mode=0, uid=1, gid=2).flatMap: newDirPtr =>
          fs.loadDirectory(newDirPtr).flatMap: newDir =>
            createNestedDirs(fs, newDir, currentDepth - 1)

    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      deepestDir <- createNestedDirs(fs, rootDir, depth)
      contents <- deepestDir.getContents()
    yield
      contents.length should be (0) // Deepest directory should be empty

  atest("Concurrent directory modifications"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create multiple directories concurrently
      futures = (1 to 20).map(i => cdir(rootDir, s"concurrent$i", mode=0, uid=1, gid=2))
      _ <- Future.sequence(futures)

      contents <- rootDir.getContents()
    yield
      contents.length should be (20)
      contents.map(_.name).toSet should be ((1 to 20).map(i => s"concurrent$i").toSet)

  atest("Rename of a missing entry to its own name fails"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- recoverToSucceededIf[DirectoryEntryDoesNotExist](rootDir.rename("missing", "missing"))
      tx = client.newTransaction()
      err <- rootDir.prepareRename("missing", "missing")(using tx).failed
      _ = tx.abort(err)
    yield
      err shouldBe a [DirectoryEntryDoesNotExist]

  atest("Rename with same source and destination name"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- cdir(rootDir, "samename", mode=0, uid=1, gid=2)
      initialContents <- rootDir.getContents()
      _ <- rootDir.rename("samename", "samename") // Should be no-op
      finalContents <- rootDir.getContents()
    yield
      initialContents.size should be (1)
      finalContents.size should be (1)
      initialContents.head.name should be (finalContents.head.name)

  atest("Multiple renames in sequence"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- cdir(rootDir, "original", mode=0, uid=1, gid=2)
      _ <- rootDir.rename("original", "renamed1")
      _ <- rootDir.rename("renamed1", "renamed2")
      _ <- rootDir.rename("renamed2", "final")
      contents <- rootDir.getContents()
      oentry1 <- rootDir.getEntry("original")
      oentry2 <- rootDir.getEntry("renamed1")
      oentry3 <- rootDir.getEntry("renamed2")
      ofinal <- rootDir.getEntry("final")
    yield
      contents.length should be (1)
      contents.head.name should be ("final")
      oentry1 should be (None)
      oentry2 should be (None)
      oentry3 should be (None)
      ofinal shouldBe defined

  atest("Directory tree iteration with mixed content"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create mixed content
      dir1Ptr <- cdir(rootDir, "subdir1", mode=0, uid=1, gid=2)
      dir1 <- fs.loadDirectory(dir1Ptr)
      _ <- cdir(dir1, "nested", mode=0, uid=1, gid=2)

      _ <- fs.client.transact { tx =>
        given t: Transaction = tx
        rootDir.prepareCreateFile("file1", mode=0, uid=1, gid=2)
      }.flatMap(identity)

      contents <- rootDir.getContents()
      isEmpty <- rootDir.isEmpty()
    yield
      contents.length should be (2)
      isEmpty should be (false)

  atest("Hard link reference counting edge cases"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create file and multiple hard links
      filePtr <- fs.client.transact { tx =>
        given t: Transaction = tx
        rootDir.prepareCreateFile("original", mode=0, uid=1, gid=2)
      }.flatMap(identity)

      file <- fs.loadFile(filePtr)
      initialLinks = file.links

      // Create hard links
      _ <- fs.client.transact { tx =>
        given t: Transaction = tx
        rootDir.prepareHardLink("link1", file)
      }

      _ <- fs.client.transact { tx =>
        given t: Transaction = tx
        rootDir.prepareHardLink("link2", file)
      }

      fileAfterLinks <- fs.loadFile(filePtr)
      // Loads share one object, so record the count before the delete updates it
      linksAfterLinks = fileAfterLinks.links

      // Delete one link
      fdelComplete <- rootDir.delete("link1")
      _ <- fdelComplete

      fileAfterDelete <- fs.loadFile(filePtr)


    yield
      initialLinks should be (1)
      linksAfterLinks should be (3)
      fileAfterDelete.links should be (2)

  // Each step first sets the ctime far in the past, then checks that the change moved it to the present
  private val staleCtime = Timespec(1, 0)

  private def ctimeStamped(f: org.aspen_ddp.aspen.amoebafs.BaseFile)(change: => Future[Unit]): Future[Boolean] =
    for
      _ <- f.setCtime(staleCtime)
      before = System.currentTimeMillis()
      _ <- change
      _ <- f.refresh()
    yield
      f.ctime.millis >= before

  atest("every inode change updates the ctime"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      file <- fs.loadFile(filePtr)
      mode <- ctimeStamped(file)(file.setMode(0x1ff))
      uid <- ctimeStamped(file)(file.setUID(9))
      gid <- ctimeStamped(file)(file.setGID(9))
      mtime <- ctimeStamped(file)(file.setMtime(Timespec(5, 0)))
      atime <- ctimeStamped(file)(file.setAtime(Timespec(5, 0)))
      write <- ctimeStamped(file)(file.write(0, List(DataBuffer(Array[Byte](1, 2, 3)))).map(_ => ()))
      truncate <- ctimeStamped(file)(file.truncate(1).flatMap(identity))
      link <- ctimeStamped(file)(rootDir.hardLink("g", file))
      unlink <- ctimeStamped(file)(rootDir.delete("g").flatMap(identity))
      dirPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      dstPtr <- cdir(rootDir, "dst", mode=0, uid=1, gid=2)
      dir <- fs.loadDirectory(dirPtr)
      dst <- fs.loadDirectory(dstPtr)
      move <- ctimeStamped(dir)(Directory.move(rootDir, "d", dst, "d"))
    yield
      mode should be (true)
      uid should be (true)
      gid should be (true)
      mtime should be (true)
      atime should be (true)
      write should be (true)
      truncate should be (true)
      link should be (true)
      unlink should be (true)
      move should be (true)

  atest("Directory isEmpty with deleted entries"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create and then delete entries
      _ <- cdir(rootDir, "temp1", mode=0, uid=1, gid=2)
      _ <- cdir(rootDir, "temp2", mode=0, uid=1, gid=2)

      contentsAfterCreate <- rootDir.getContents()
      isEmptyAfterCreate <- rootDir.isEmpty()

      _ <- rootDir.delete("temp1")
      _ <- rootDir.delete("temp2")

      contentsAfterDelete <- rootDir.getContents()
      isEmptyAfterDelete <- rootDir.isEmpty()

    yield
      contentsAfterCreate.length should be (2)
      isEmptyAfterCreate should be (false)
      contentsAfterDelete.length should be (0)
      isEmptyAfterDelete should be (true)

  atest("Case sensitivity handling"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      _ <- cdir(rootDir, "CaseTest", mode=0, uid=1, gid=2)
      _ <- cdir(rootDir, "casetest", mode=0, uid=1, gid=2)
      _ <- cdir(rootDir, "CASETEST", mode=0, uid=1, gid=2)

      contents <- rootDir.getContents()
      entry1 <- rootDir.getEntry("CaseTest")
      entry2 <- rootDir.getEntry("casetest")
      entry3 <- rootDir.getEntry("CASETEST")

    yield
      contents.length should be (3) // All should be treated as different
      entry1 shouldBe defined
      entry2 shouldBe defined
      entry3 shouldBe defined

  atest("Batch operations consistency"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create multiple entries in parallel
      createFutures = (1 to 10).map(i => cdir(rootDir, s"batch$i", mode=0, uid=1, gid=2))
      _ <- Future.sequence(createFutures)

      contentsAfterCreate <- rootDir.getContents()

      // Delete half of them in parallel
      deleteFutures = (1 to 5).map(i => rootDir.delete(s"batch$i"))
      _ <- Future.sequence(deleteFutures)

      contentsAfterDelete <- rootDir.getContents()

    yield
      contentsAfterCreate.length should be (10)
      contentsAfterDelete.length should be (5)
      contentsAfterDelete.map(_.name).toSet should be ((6 to 10).map(i => s"batch$i").toSet)

  atest("Resource cleanup after failures"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()

      // Create directory
      dirPtr <- cdir(rootDir, "cleanup_test", mode=0, uid=1, gid=2)
      dir <- fs.loadDirectory(dirPtr)

      // Add content to make it non-empty
      _ <- cdir(dir, "subcontent", mode=0, uid=1, gid=2)

      // Attempt to delete non-empty directory (should fail)
      _ <- recoverToSucceededIf[DirectoryNotEmpty](rootDir.delete("cleanup_test"))

      // Verify directory still exists and is accessible
      contents <- rootDir.getContents()
      dirAfterFailedDelete <- fs.loadDirectory(dirPtr)
      subContents <- dirAfterFailedDelete.getContents()

    yield
      contents.length should be (1)
      contents.head.name should be ("cleanup_test")
      subContents.length should be (1)
      subContents.head.name should be ("subcontent")

  atest("two initial-node creations in one transaction fail with RootAlreadyModified and abort it"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dirPointer <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      rm = new SimpleDirectoryRootManager(client, dirPointer.pointer)
      tx = client.newTransaction()
      _ <- rm.createInitialNode(Map())(using tx)
      err <- rm.createInitialNode(Map())(using tx).failed
      txErr <- tx.result.failed
      (_, _, oroot) <- rm.getRootNode()
    yield
      assert(err == RootAlreadyModified(dirPointer.pointer))
      assert(txErr == err)
      assert(oroot.isEmpty)

  atest("inserting an absent name requires that it does not exist: a concurrent create of the name is not overwritten"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      // The concurrent create, committed after the inserter's read found the name absent
      targetPtr <- cdir(rootDir, "target", mode=0, uid=1, gid=2)
      otherPtr <- cdir(rootDir, "other", mode=0, uid=1, gid=2)
      (rootInode, rootRevision) <- rootDir.getInode()
      // Its entry read is the stale one: it saw "target" absent
      stale = new SimpleDirectory(rootDir.pointer, rootRevision, rootInode, fs):
        override def tree: TieredKeyValueList =
          val real = super.tree
          new TieredKeyValueList(real.client, real.rootManager):
            override def get(key: Key): Future[Option[ValueState]] =
              if key == DirectoryKey.entryKey("target") then Future.successful(None) else super.get(key)
      tx = client.newTransaction()
      outcome <- stale.prepareInsert("target", otherPtr, incref = false)(using tx)
        .flatMap(_ => tx.commit()).map(_ => "committed")
        .recover { case _: KeyAlreadyExists => "refused" }
      entry <- rootDir.getEntry("target")
    yield
      outcome should be ("refused")
      entry.map(_.number) should be (Some(targetPtr.number))

  // `mv tmp target` racing `ln src target`: the link's read finds "target" absent, then the rename commits. The link
  // must fail as POSIX link() does (EEXIST), not replace and unlink the renamed file
  atest("a hard link whose name a concurrent change created after the link's read replaces nothing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      (rootInode, rootRevision) <- rootDir.getInode()
      srcPtr <- createFile(rootDir, "src")
      targetPtr <- createFile(rootDir, "target")
      src <- fs.loadFile(srcPtr)
      // Only the first read of "target" is stale: any later read in the same prepare sees the committed entry
      staleReads = new java.util.concurrent.atomic.AtomicInteger(1)
      stale = new SimpleDirectory(rootDir.pointer, rootRevision, rootInode, fs):
        override def tree: TieredKeyValueList =
          val real = super.tree
          new TieredKeyValueList(real.client, real.rootManager):
            override def get(key: Key): Future[Option[ValueState]] =
              if key == DirectoryKey.entryKey("target") && staleReads.getAndDecrement() > 0 then Future.successful(None)
              else super.get(key)
      tx = client.newTransaction()
      outcome <- stale.prepareHardLink("target", src)(using tx)
        .flatMap(_ => tx.commit()).map(_ => "committed")
        .recover { case _: KeyAlreadyExists => "refused" }
      entry <- rootDir.getEntry("target")
      (srcInode, _, _) <- fs.readInode(srcPtr)
    yield
      outcome should be ("refused")
      entry.map(_.number) should be (Some(targetPtr.number))
      srcInode.links should be (1)

  atest("hardLink fails with DirectoryEntryExists, replacing nothing, if the name exists"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      srcPtr <- createFile(rootDir, "src")
      targetPtr <- createFile(rootDir, "target")
      src <- fs.loadFile(srcPtr)
      _ <- recoverToSucceededIf[DirectoryEntryExists](rootDir.hardLink("target", src))
      entry <- rootDir.getEntry("target")
      (srcInode, _, _) <- fs.readInode(srcPtr)
    yield
      entry.map(_.number) should be (Some(targetPtr.number))
      srcInode.links should be (1)

  // The planned delete finds nothing: without the entry's KeyRevision the move's half is unpinned, so it fails as an
  // absent entry rather than with UnpinnedTransaction
  atest("a delete whose entry a concurrent unlink removed after it was read fails as an absent entry"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      targetPtr <- cdir(rootDir, "target", mode=0, uid=1, gid=2)
      (rootInode, rootRevision) <- rootDir.getInode()
      seen <- rootDir.getEntry("target")
      // The concurrent unlink, committed after the deleter's read found the entry
      _ <- rootDir.delete("target")
      stale = new SimpleDirectory(rootDir.pointer, rootRevision, rootInode, fs):
        override def tree: TieredKeyValueList =
          val real = super.tree
          new TieredKeyValueList(real.client, real.rootManager):
            override def get(key: Key): Future[Option[ValueState]] =
              if key == DirectoryKey.entryKey("target") then
                Future.successful(Some(ValueState(org.aspen_ddp.aspen.common.objects.Value(targetPtr.toArray),
                  ObjectRevision(org.aspen_ddp.aspen.common.transaction.TransactionId(java.util.UUID.randomUUID())),
                  org.aspen_ddp.aspen.common.HLCTimestamp.now)))
              else super.get(key)
      tx = client.newTransaction()
      outcome <- stale.prepareDelete("target", decref = false)(using tx)
        .map(_ => "staged")
        .recover { case _: DirectoryEntryDoesNotExist => "absent" }
    yield
      seen.map(_.number) should be (Some(targetPtr.number))
      outcome should be ("absent")

  atest("a cross-directory move stages its delete and insert before committing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      subPtr <- cdir(a, "sub", mode=0, uid=1, gid=2)
      sub0 <- fs.loadDirectory(subPtr)
      // A non-empty directory: the move must not treat its source entry as a deletion
      _ <- cdir(sub0, "inner", mode=0, uid=1, gid=2)
      sub <- fs.loadDirectory(subPtr)
      _ <- a.refresh()
      _ <- b.refresh()
      audit = new PinAudit(client)
      _ <- client.transact: tx =>
        Directory.prepareMove(a, "sub", b, "moved")(using tx)
      _ = audit.stop()
      aEntry <- a.getEntry("sub")
      bEntry <- b.getEntry("moved")
      moved <- fs.loadDirectory(subPtr)
      (movedInode, _) <- moved.getInode()
      innerEntry <- moved.getEntry("inner")
    yield
      val ops = audit.builtExceptMarks.map(_.kvOps.values.flatten.toList)
      val moveTxs = ops.filter: o =>
        o.exists { case d: Delete => d.key == DirectoryKey.entryKey("sub"); case _ => false } &&
          o.exists { case i: Insert => i.key == DirectoryKey.entryKey("moved"); case _ => false }
      moveTxs.size should be (1)
      aEntry should be (None)
      bEntry.map(_.number) should be (Some(subPtr.number))
      movedInode.oparent.map(_.number) should be (Some(bPtr.number))
      innerEntry shouldBe defined

  /** Renames (`crossDirectory` false) or moves `src` onto an existing `target` of the other type: a directory over a
    * file fails with NotADirectory, a file over a directory with IsADirectory, and neither entry changes
    */
  private def replaceAcrossTypes(crossDirectory: Boolean, directoryOverFile: Boolean): Future[org.scalatest.Assertion] =
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      dst = if crossDirectory then b else a
      srcPtr <- if directoryOverFile then cdir(a, "src", mode=0, uid=1, gid=2) else createFile(a, "src")
      targetPtr <- if directoryOverFile then createFile(dst, "target") else cdir(dst, "target", mode=0, uid=1, gid=2)
      fmove = if crossDirectory then Directory.move(a, "src", b, "target") else a.rename("src", "target")
      err <- fmove.map(_ => None).recover { case e => Some(e) }
      srcEntry <- a.getEntry("src")
      targetEntry <- dst.getEntry("target")
    yield
      if directoryOverFile then
        err.map(_.getClass) should be (Some(classOf[NotADirectory]))
      else
        err.map(_.getClass) should be (Some(classOf[IsADirectory]))
      srcEntry.map(_.number) should be (Some(srcPtr.number))
      targetEntry.map(_.number) should be (Some(targetPtr.number))

  atest("a rename of a directory onto a file fails with NotADirectory"):
    replaceAcrossTypes(crossDirectory = false, directoryOverFile = true)

  atest("a rename of a file onto a directory fails with IsADirectory"):
    replaceAcrossTypes(crossDirectory = false, directoryOverFile = false)

  atest("a cross-directory move of a directory onto a file fails with NotADirectory"):
    replaceAcrossTypes(crossDirectory = true, directoryOverFile = true)

  atest("a cross-directory move of a file onto a directory fails with IsADirectory"):
    replaceAcrossTypes(crossDirectory = true, directoryOverFile = false)

  atest("a cross-directory move of a file onto a file replaces it"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      srcPtr <- createFile(a, "src")
      _ <- createFile(b, "target")
      _ <- Directory.move(a, "src", b, "target")
      srcEntry <- a.getEntry("src")
      targetEntry <- b.getEntry("target")
    yield
      srcEntry should be (None)
      targetEntry.map(_.number) should be (Some(srcPtr.number))

  /** Two hard links to one file, `x` in `a` and `y` in `a` or (`crossDirectory`) `b`: the file and both directories */
  private def hardLinked(crossDirectory: Boolean): Future[(FileSystem, Directory, Directory, FilePointer)] =
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      dst = if crossDirectory then b else a
      fPtr <- createFile(a, "x")
      f <- fs.loadFile(fPtr)
      _ <- dst.hardLink("y", f)
    yield
      (fs, a, dst, fPtr)

  // POSIX: old and new naming the same file is a successful no-op
  private def renameBetweenLinks(crossDirectory: Boolean): Future[org.scalatest.Assertion] =
    for
      (fs, a, dst, fPtr) <- hardLinked(crossDirectory)
      _ <- if crossDirectory then Directory.move(a, "x", dst, "y") else a.rename("x", "y")
      _ <- waitForTransactionsToComplete()
      x <- a.getEntry("x")
      y <- dst.getEntry("y")
      (inode, _, _) <- fs.readInode(fPtr)
    yield
      x.map(_.number) should be (Some(fPtr.number))
      y.map(_.number) should be (Some(fPtr.number))
      inode.links should be (2)

  atest("a rename between two hard links of one file does nothing"):
    renameBetweenLinks(crossDirectory = false)

  atest("a cross-directory move between two hard links of one file does nothing"):
    renameBetweenLinks(crossDirectory = true)

  // The no-op is decided from two reads: it commits only if both entries are still as read
  private def linkNoOpRaced(crossDirectory: Boolean): Future[org.scalatest.Assertion] =
    for
      (fs, a, dst, fPtr) <- hardLinked(crossDirectory)
      tx = client.newTransaction()
      _ <- if crossDirectory then Directory.prepareMove(a, "x", dst, "y")(using tx)
           else a.prepareRename("x", "y")(using tx)
      _ <- dst.delete("y").flatMap(identity)
      failed <- tx.commit().map(_ => false).recover(_ => true)
    yield
      failed should be (true)

  atest("a rename between hard links fails to commit if an entry changes after it was read"):
    linkNoOpRaced(crossDirectory = false)

  atest("a cross-directory move between hard links fails to commit if an entry changes after it was read"):
    linkNoOpRaced(crossDirectory = true)

  // POSIX rename: an existing destination is replaced on every attempt, not only on the first
  atest("a cross-directory move replaces an existing destination entry, also after a failed attempt"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      movedPtr <- cdir(a, "src", mode=0, uid=1, gid=2)
      _ <- cdir(b, "target", mode=0, uid=1, gid=2)
      racerPtr <- cdir(b, "racer", mode=0, uid=1, gid=2)
      (bInode, bRevision) <- b.getInode()
      // The first attempt's insert is followed by a committed replacement of the destination entry, so that attempt
      // fails at commit with the destination name still present
      attempts = new java.util.concurrent.atomic.AtomicInteger(0)
      racingDst = new SimpleDirectory(bPtr, bRevision, bInode, fs):
        override def prepareMoveIn(name: String, ptr: org.aspen_ddp.aspen.amoebafs.InodePointer)
                                  (using tx: Transaction): Future[Unit] =
          super.prepareMoveIn(name, ptr).flatMap: _ =>
            if attempts.incrementAndGet() == 1 then b.rename("racer", "target") else Future.unit
      _ <- Directory.move(a, "src", racingDst, "target")
      srcEntry <- a.getEntry("src")
      targetEntry <- b.getEntry("target")
      racerEntry <- b.getEntry("racer")
      moved <- fs.loadDirectory(movedPtr)
      _ <- moved.refresh()
      (movedInode, _) <- moved.getInode()
    yield
      attempts.get should be (2)
      srcEntry should be (None)
      racerEntry should be (None)
      targetEntry.map(_.number) should be (Some(movedPtr.number))
      targetEntry.map(_.number) should not be (Some(racerPtr.number))
      movedInode.oparent.map(_.number) should be (Some(bPtr.number))

  atest("a cross-directory move onto a non-empty directory fails with DirectoryNotEmpty and changes nothing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      movedPtr <- cdir(a, "src", mode=0, uid=1, gid=2)
      targetPtr <- cdir(b, "target", mode=0, uid=1, gid=2)
      target <- fs.loadDirectory(targetPtr)
      _ <- cdir(target, "inner", mode=0, uid=1, gid=2)
      _ <- recoverToSucceededIf[DirectoryNotEmpty](Directory.move(a, "src", b, "target"))
      srcEntry <- a.getEntry("src")
      targetEntry <- b.getEntry("target")
    yield
      srcEntry.map(_.number) should be (Some(movedPtr.number))
      targetEntry.map(_.number) should be (Some(targetPtr.number))

  // The moved inode is the one under the name when the move runs, not one a caller read before
  atest("a cross-directory move moves the entry as it reads it, and a replacement after its read aborts it"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      firstPtr <- cdir(a, "sub", mode=0, uid=1, gid=2)
      secondPtr <- cdir(a, "other", mode=0, uid=1, gid=2)
      thirdPtr <- cdir(a, "third", mode=0, uid=1, gid=2)
      // Staged against "sub" as first created, then "sub" is replaced before the commit: the commit must fail
      staged = client.newTransaction()
      _ <- Directory.prepareMove(a, "sub", b, "moved")(using staged)
      _ <- a.rename("other", "sub")
      stagedFailed <- staged.commit().map(_ => false).recover(_ => true)
      afterRace <- b.getEntry("moved")
      // A move run now moves the replacement
      _ <- Directory.move(a, "sub", b, "moved")
      // Replaced again between a caller's read and the move: the move takes what the name holds when it runs
      seen <- a.getEntry("third")
      replacementPtr <- cdir(a, "sub2", mode=0, uid=1, gid=2)
      _ <- a.rename("sub2", "third")
      _ <- Directory.move(a, "third", b, "third")
      aSub <- a.getEntry("sub")
      bMoved <- b.getEntry("moved")
      bThird <- b.getEntry("third")
      moved <- fs.loadDirectory(secondPtr)
      _ <- moved.refresh()
      (movedInode, _) <- moved.getInode()
    yield
      stagedFailed should be (true)
      afterRace should be (None)
      aSub should be (None)
      bMoved.map(_.number) should be (Some(secondPtr.number))
      movedInode.oparent.map(_.number) should be (Some(bPtr.number))
      seen.map(_.number) should be (Some(thirdPtr.number))
      bThird.map(_.number) should be (Some(replacementPtr.number))

  /** A directory whose tree has nodes of `nodeSize` bytes, so that a few long names span several tier-0 nodes */
  private def smallNodeDirectory(parent: Directory, name: String, nodeSize: Int): Future[DirectoryPointer] =
    client.transact { tx =>
      given Transaction = tx
      for
        pool <- client.getStoragePool(parent.pointer.pointer.poolId)
        root = Root(0, DirectoryKey.ordering, None, new SinglePoolNodeAllocator(client, pool.poolId, nodeSize))
        inode = DirectoryInode.init(0, 1, 2, Some(parent.pointer), None, root)
        fcreated <- CreateFileTask.prepareTask(parent.fs, parent.pointer, name, inode)
      yield fcreated
    }.flatMap(identity).map(_.asInstanceOf[DirectoryPointer])

  atest("a rename across tier-0 nodes unlinks the existing target entry"):
    val pad = "x" * 180
    val names = (1 to 12).map(i => f"m$i%02d$pad").toList
    def fill(d: Directory, names: List[String]): Future[Unit] = names match
      case Nil => Future.unit
      case n :: rest => cdir(d, n, mode=0, uid=1, gid=2).flatMap(_ => fill(d, rest))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- smallNodeDirectory(rootDir, "d", 1024)
      d <- fs.loadDirectory(dPtr)
      _ <- fill(d, names)
      _ <- waitForTransactionsToComplete()
      _ <- d.refresh()
      tr = d.asInstanceOf[SimpleDirectory].tree
      nodes <- Future.sequence(names.map(n => tr.getContainingNode(DirectoryKey.entryKey(n)).map(o => n -> o.get)))
      // Entries are in hash order: the source is the first name, the target one in another node
      source = names.head
      target = nodes.find(_._2.nodeUUID != nodes.head._2.nodeUUID).get._1
      sourcePtr <- d.getEntry(source).map(_.get)
      targetPtr <- d.getEntry(target).map(_.get)
      targetRevision = nodes.toMap.apply(target).get(DirectoryKey.entryKey(target)).get.revision
      audit = new PinAudit(client)
      _ <- d.rename(source, target)
      _ = audit.stop()
      sourceEntry <- d.getEntry(source)
      targetEntry <- d.getEntry(target)
      // The replaced entry is unlinked: a directory, deleted by the rename itself
      targetErr <- fs.readInode(targetPtr).failed
    yield
      sourceEntry should be (None)
      targetEntry.map(_.number) should be (Some(sourcePtr.number))
      targetErr shouldBe an [InvalidInode]
      audit.unpinned.filterNot(PinAudit.isMark) shouldBe empty
      val built = audit.builtExceptMarks
      // The new key is written at the revision the rename read
      built.flatMap(_.description.requirements).exists:
        case kvu: KeyValueUpdate => kvu.requirements.contains(KeyValueUpdate.KeyRevision(DirectoryKey.entryKey(target), targetRevision))
        case _ => false
      .should(be(true))

  /** A rename whose old entry is alone in its tier-0 node, so that deleting it joins the node with its right
    * neighbor, and whose new name falls in that neighbor. The join and the write of the new name update the same
    * node: they must be staged as one update of it
    */
  private def renameIntoJoinedNeighbor(replaceTarget: Boolean): Future[org.scalatest.Assertion] =
    val pad = "x" * 180
    val names = (1 to 12).map(i => f"m$i%02d$pad").toList
    def fill(d: Directory, names: List[String]): Future[Unit] = names match
      case Nil => Future.unit
      case n :: rest => cdir(d, n, mode=0, uid=1, gid=2).flatMap(_ => fill(d, rest))
    def deleteAll(d: Directory, names: List[String]): Future[Unit] = names match
      case Nil => Future.unit
      case n :: rest => d.delete(n).flatMap(f => f).flatMap(_ => deleteAll(d, rest))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- smallNodeDirectory(rootDir, "d", 1024)
      d <- fs.loadDirectory(dPtr)
      _ <- fill(d, names)
      _ <- waitForTransactionsToComplete()
      tr = d.asInstanceOf[SimpleDirectory].tree
      inKeyOrder = names.sortWith((a, b) => DirectoryKey.ordering.compare(DirectoryKey.entryKey(a), DirectoryKey.entryKey(b)) < 0)
      nodes <- Future.sequence(inKeyOrder.map(n => tr.getContainingNode(DirectoryKey.entryKey(n)).map(o => n -> o.get.nodeUUID)))
      // Nodes in key order, each with the names it holds
      groups = nodes.foldLeft(List.empty[(java.util.UUID, List[String])]):
        case ((u, ns) :: rest, (n, nu)) if u == nu => (u, ns :+ n) :: rest
        case (acc, (n, nu)) => (nu, List(n)) :: acc
      .reverse
      _ = groups.size should be > 2
      sourceGroup = groups(1)._2
      neighborGroup = groups(2)._2
      source = sourceGroup.head
      // An absent target must fall in the neighbor's key range: between its first key and the next node's
      nextMin = groups.lift(3).map(g => DirectoryKey.entryKey(g._2.head))
      inNeighbor = (n: String) =>
        val k = DirectoryKey.entryKey(n)
        DirectoryKey.ordering.compare(k, DirectoryKey.entryKey(neighborGroup.head)) > 0 &&
          nextMin.forall(m => DirectoryKey.ordering.compare(k, m) < 0)
      target = if replaceTarget then neighborGroup.last else Iterator.from(0).map(i => s"q$i").find(inNeighbor).get
      sourcePtr <- d.getEntry(source).map(_.get)
      _ <- deleteAll(d, sourceGroup.tail)
      _ <- waitForTransactionsToComplete()
      _ <- d.refresh()
      osourceNode <- tr.getContainingNode(DirectoryKey.entryKey(source))
      otargetNode <- tr.getContainingNode(DirectoryKey.entryKey(target))
      _ = osourceNode.get.keys should be (Set(DirectoryKey.entryKey(source)))
      _ = osourceNode.get.nodeUUID should not be (otargetNode.get.nodeUUID)
      audit = new PinAudit(client)
      _ <- d.rename(source, target)
      _ = audit.stop()
      _ <- waitForTransactionsToComplete()
      sourceEntry <- d.getEntry(source)
      targetEntry <- d.getEntry(target)
      contents <- d.getContents()
    yield
      audit.unpinned.filterNot(PinAudit.isMark) shouldBe empty
      sourceEntry should be (None)
      targetEntry.map(_.number) should be (Some(sourcePtr.number))
      val expected = (names.toSet -- sourceGroup) + target
      contents.map(_.name).toSet should be (expected)

  atest("a rename whose delete joins the old entry's node into the new name's node commits"):
    renameIntoJoinedNeighbor(replaceTarget = false)

  atest("a rename whose delete joins the old entry's node into the node of the entry it replaces commits"):
    renameIntoJoinedNeighbor(replaceTarget = true)

  private def createFile(dir: Directory, name: String): Future[FilePointer] =
    client.transact { tx =>
      given Transaction = tx
      dir.prepareCreateFile(name, mode=0, uid=1, gid=2)
    }.flatMap(identity)

  // The unlink's completion includes the release of the content it enrolled
  atest("unlinking a file frees its content tree and data segments"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      file <- fs.loadFile(filePtr)
      _ <- file.write(0, DataBuffer(Array[Byte](1, 2, 3)))
      _ <- waitForTransactionsToComplete()
      (inode, _, _) <- fs.readInode(filePtr)
      contentRoot = inode.asInstanceOf[FileInode].contents.rootKeyValuePointer.get
      rootKvos <- client.read(contentRoot)
      segments = rootKvos.contents.values.map(vs => DataObjectPointer(vs.value.bytes)).toList
      fdel <- rootDir.delete("f")
      _ <- fdel
      oroot <- client.readOptional(contentRoot)
      osegments <- Future.sequence(segments.map(client.readOptional))
      oinode <- client.readOptional(filePtr.pointer)
    yield
      segments should not be empty
      oroot should be (None)
      osegments.flatten shouldBe empty
      oinode should be (None)

  // The content task must not depend on the inode the same unlink step deletes
  atest("unlinking a directory frees its content tree"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      _ <- cdir(d, "x", mode=0, uid=1, gid=2)
      fx <- d.delete("x")
      _ <- fx
      (inode, _, _) <- fs.readInode(dPtr)
      contentRoot = inode.asInstanceOf[DirectoryInode].contents.rootKeyValuePointer.get
      fdel <- rootDir.delete("d")
      _ <- fdel
      oroot <- client.readOptional(contentRoot)
      oinode <- client.readOptional(dPtr.pointer)
    yield
      oroot should be (None)
      oinode should be (None)

  // A create racing an rmdir can leave an entry in a directory whose last link is gone. Its content deletion
  // unlinks the entry, exactly once
  atest("deleting a non-empty directory's content unlinks each entry once"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      filePtr <- createFile(rootDir, "f")
      file <- fs.loadFile(filePtr)
      _ <- client.transact { tx =>
        given Transaction = tx
        d.prepareHardLink("g", file)
      }
      (linked, _, _) <- fs.readInode(filePtr)
      // Unlink d without the emptiness check
      funlink <- client.transact { tx =>
        UnlinkFileTask.prepareTask(fs, dPtr)(using tx)
      }
      _ <- funlink
      (after, _, _) <- fs.readInode(filePtr)
      oinode <- client.readOptional(dPtr.pointer)
    yield
      linked.links should be (2)
      after.links should be (1)
      oinode should be (None)

  /** Enrolls a CreateFileTask for `name` directly, without the caller's existence check, as a create that lost a race
    * to another create of the name does
    */
  private def enrollCreate(dir: Directory, name: String, inode: Inode): Future[Future[InodePointer]] =
    client.transact { tx =>
      given Transaction = tx
      CreateFileTask.prepareTask(dir.fs, dir.pointer, name, inode)
    }

  atest("a create of an existing name fails and leaves the existing file"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      origPtr <- createFile(rootDir, "foo")
      fcreated <- enrollCreate(rootDir, "foo",
        FileInode.init(0, 1, 2, Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(client, rootDir.pointer.pointer.poolId))))
      _ <- recoverToSucceededIf[DirectoryEntryExists](fcreated)
      _ <- waitForTransactionsToComplete()
      oentry <- rootDir.getEntry("foo")
      (origInode, _, _) <- fs.readInode(origPtr)
    yield
      oentry.map(_.number) should be (Some(origPtr.number))
      origInode.links should be (1)

  atest("a mkdir of an existing name fails and leaves the existing directory's content"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      origPtr <- cdir(rootDir, "foo", mode=0, uid=1, gid=2)
      orig <- fs.loadDirectory(origPtr)
      barPtr <- createFile(orig, "bar")
      fcreated <- enrollCreate(rootDir, "foo",
        DirectoryInode.init(0, 1, 2, Some(rootDir.pointer), None,
          Root(0, DirectoryKey.ordering, None, new SinglePoolNodeAllocator(client, rootDir.pointer.pointer.poolId))))
      _ <- recoverToSucceededIf[DirectoryEntryExists](fcreated)
      _ <- waitForTransactionsToComplete()
      oentry <- rootDir.getEntry("foo")
      obar <- orig.getEntry("bar")
      (barInode, _, _) <- fs.readInode(barPtr)
    yield
      oentry.map(_.number) should be (Some(origPtr.number))
      obar.map(_.number) should be (Some(barPtr.number))
      barInode.links should be (1)

  // A hard link committed between an unlink's two steps (step 1 took the count to zero, the link took it back to
  // one) keeps the inode: the deletion step decides on the count it reads, not on step 1's
  atest("an unlink whose count a hard link restored between its steps keeps the inode"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      // An UnlinkFileTask whose step 1 recorded links = 0, while the inode, linked by "f", has links = 1
      fdone <- client.transact { tx =>
        fs.taskExecutor.prepareTask(UnlinkFileTask, List(
          SteppedDurableTask.StepStateKey ->
            Codec.encodeSteppedDurableTaskState(1, Map("updatedLink" -> int2byte(0))),
          UnlinkFileTask.FileSystemUUIDKey -> uuid2byte(fs.uuid),
          UnlinkFileTask.InodePointerKey -> filePtr.toArray))(using tx)
      }
      _ <- fdone
      (inode, _, _) <- fs.readInode(filePtr)
      oentry <- rootDir.getEntry("f")
    yield
      inode.links should be (1)
      oentry.map(_.number) should be (Some(filePtr.number))

  // An rmdir that commits between a create's two steps: step 2 finds the directory gone, frees the step-1 inode and
  // finishes, rather than retrying forever
  atest("a create whose directory was removed after its first step fails and frees the new inode"):
    val fileInode = FileInode.init(0, 1, 2, Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(client, radicle.poolId)))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      frm <- rootDir.delete("d")
      _ <- frm
      _ <- waitForTransactionsToComplete()
      // The state a CreateFileTask's committed step 1 leaves: the inode is allocated and in the inode table
      allocTx = TestTransactions.replaySafe(client.newTransaction())
      newPtr <- fs.inodeTable.prepareInodeAllocation(fileInode)(using allocTx)
      _ <- allocTx.commit()
      fdone <- client.transact { tx =>
        fs.taskExecutor.prepareTask(CreateFileTask, List(
          SteppedDurableTask.StepStateKey ->
            Codec.encodeSteppedDurableTaskState(1, Map("newFilePointer" -> newPtr.toArray)),
          CreateFileTask.FileSystemUUIDKey -> uuid2byte(fs.uuid),
          CreateFileTask.DirectoryInodeKey -> dPtr.toArray,
          CreateFileTask.InodeKey -> fileInode.toArray,
          CreateFileTask.FileNameKey -> "f".getBytes(StandardCharsets.UTF_8)))(using tx)
      }
      result <- fdone
      _ <- waitForTransactionsToComplete()
      oiptr <- fs.inodeTable.lookup(newPtr.number)
      inodeErr <- fs.readInode(newPtr).failed
    yield
      result should be (Some(InvalidInode(dPtr.number)))
      oiptr should be (None)
      inodeErr shouldBe an [InvalidInode]

  // An unlink whose inode is already gone has no link to remove, and finishes rather than retrying forever
  atest("an unlink of an inode that is already gone finishes"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      fdel <- rootDir.delete("f")
      _ <- fdel
      _ <- waitForTransactionsToComplete()
      gone <- fs.readInode(filePtr).failed
      fdone <- client.transact { tx =>
        fs.taskExecutor.prepareTask(UnlinkFileTask, List(
          SteppedDurableTask.StepStateKey -> Codec.encodeSteppedDurableTaskState(0, Map()),
          UnlinkFileTask.FileSystemUUIDKey -> uuid2byte(fs.uuid),
          UnlinkFileTask.InodePointerKey -> filePtr.toArray))(using tx)
      }
      result <- fdone
    yield
      gone shouldBe an [InvalidInode]
      result should be (None)

  atest("a cross-directory move into a removed directory fails with InvalidInode instead of retrying forever"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- createFile(rootDir, "f")
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      frm <- rootDir.delete("d")
      _ <- frm
      _ <- waitForTransactionsToComplete()
      err <- Directory.move(rootDir, "f", d, "g").failed
      oentry <- rootDir.getEntry("f")
    yield
      err shouldBe an [InvalidInode]
      oentry.map(_.number) should not be (None)

  atest("a move of a directory into its own subtree fails with MoveIntoOwnSubtree and changes nothing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      bPtr <- cdir(a, "b", mode=0, uid=1, gid=2)
      b <- fs.loadDirectory(bPtr)
      intoChild <- Directory.move(rootDir, "a", b, "x").map(_ => None).recover { case e => Some(e) }
      intoItself <- Directory.move(rootDir, "a", a, "x").map(_ => None).recover { case e => Some(e) }
      aEntry <- rootDir.getEntry("a")
      bx <- b.getEntry("x")
      ax <- a.getEntry("x")
      (aInode, _) <- a.getInode()
    yield
      intoChild.map(_.getClass) should be (Some(classOf[MoveIntoOwnSubtree]))
      intoItself.map(_.getClass) should be (Some(classOf[MoveIntoOwnSubtree]))
      aEntry.map(_.number) should be (Some(aPtr.number))
      bx should be (None)
      ax should be (None)
      aInode.oparent.map(_.number) should be (Some(rootDir.pointer.number))

  // Moving into itself both rewrites the directory's parent and creates its empty tree's first node, two overwrites of
  // one inode, so the check must fail before either is staged
  atest("a move of an empty directory into itself fails with MoveIntoOwnSubtree and changes nothing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      err <- Directory.move(rootDir, "a", a, "x").failed
      aEntry <- rootDir.getEntry("a")
      ax <- a.getEntry("x")
      (aInode, _) <- a.getInode()
    yield
      err shouldBe an [MoveIntoOwnSubtree]
      aEntry.map(_.number) should be (Some(aPtr.number))
      ax should be (None)
      aInode.oparent.map(_.number) should be (Some(rootDir.pointer.number))

  atest("a directory moves deeper below an ancestor of it that is the source directory"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      bPtr <- cdir(a, "b", mode=0, uid=1, gid=2)
      cPtr <- cdir(a, "c", mode=0, uid=1, gid=2)
      b <- fs.loadDirectory(bPtr)
      _ <- Directory.move(a, "c", b, "c")
      cEntry <- b.getEntry("c")
      c <- fs.loadDirectory(cPtr)
      (cInode, _) <- c.getInode()
    yield
      cEntry.map(_.number) should be (Some(cPtr.number))
      cInode.oparent.map(_.number) should be (Some(bPtr.number))

  // mv a b/x racing mv b a/y: each alone passes the ancestor check, together they would form a cycle
  atest("two crossing directory moves cannot both commit"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      // Non-empty, so neither insert creates its tree's initial node, which would rewrite the destination's inode
      _ <- createFile(a, "f")
      _ <- createFile(b, "f")
      tx1 = client.newTransaction()
      tx2 = client.newTransaction()
      _ <- Directory.prepareMove(rootDir, "a", b, "x")(using tx1)
      _ <- Directory.prepareMove(rootDir, "b", a, "y")(using tx2)
      _ <- tx1.commit()
      second <- tx2.commit().map(_ => "committed").recover(_ => "aborted")
      _ <- waitForTransactionsToComplete()
      aEntry <- rootDir.getEntry("a")
      bEntry <- rootDir.getEntry("b")
    yield
      second should be ("aborted")
      aEntry should be (None)
      bEntry.map(_.number) should be (Some(bPtr.number))

  atest("a hard link to a directory fails with HardLinkToDirectory and changes nothing"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      err <- b.hardLink("link", a).map(_ => None).recover { case e => Some(e) }
      linkEntry <- b.getEntry("link")
      (aInode, _) <- a.getInode()
    yield
      err.map(_.getClass) should be (Some(classOf[HardLinkToDirectory]))
      linkEntry should be (None)
      aInode.links should be (1)
      aInode.oparent.map(_.number) should be (Some(rootDir.pointer.number))

  /** An rmdir of `d` staged while it is empty, then a create in `d` committed before the rmdir commits. With
    * `priorEntry`, `d`'s tree already has a node (an entry was created and removed), so the create writes only that
    * node, not the inode
    */
  private def rmdirRacingCreate(priorEntry: Boolean): Future[org.scalatest.Assertion] =
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      _ <- if priorEntry then createFile(d, "old").flatMap(_ => d.delete("old")).flatMap(identity) else Future.unit
      (dInode, _) <- d.getInode()
      tx = client.newTransaction()
      _ <- rootDir.prepareDelete("d")(using tx)
      fPtr <- createFile(d, "f")
      outcome <- tx.commit().map(_ => "committed").recover { case _ => "aborted" }
      dEntry <- rootDir.getEntry("d")
      fEntry <- d.getEntry("f")
      (fInode, _, _) <- fs.readInode(fPtr)
    yield
      dInode.contents.orootObject.isDefined should be (priorEntry)
      outcome should be ("aborted")
      dEntry.map(_.number) should be (Some(dPtr.number))
      fEntry.map(_.number) should be (Some(fPtr.number))
      fInode.links should be (1)

  atest("an rmdir does not commit over a create into an existing node of the directory's tree"):
    rmdirRacingCreate(priorEntry = true)

  atest("an rmdir does not commit over the create of the first node of the directory's tree"):
    rmdirRacingCreate(priorEntry = false)

  // The rmdir's own transaction deletes the directory, so nothing can be inserted into it afterwards, through a
  // Directory loaded before the removal or not, and nothing inserted is then unlinked with its content
  atest("a removed directory is gone when its removal commits, and refuses inserts"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      fPtr <- createFile(rootDir, "f")
      // The inner future (the content deletion) is not awaited: the state checked is the commit's
      _ <- client.transact { tx =>
        rootDir.prepareDelete("d")(using tx)
      }
      inodeErr <- fs.readInode(dPtr).failed
      otable <- fs.inodeTable.lookup(dPtr.number)
      moveErr <- Directory.move(rootDir, "f", d, "f").failed
      createErr <- d.createFile("g", mode=0, uid=1, gid=2).failed
      fEntry <- rootDir.getEntry("f")
      (fInode, _, _) <- fs.readInode(fPtr)
    yield
      inodeErr shouldBe an [InvalidInode]
      otable should be (None)
      moveErr shouldBe an [InvalidInode]
      createErr shouldBe an [InvalidInode]
      fEntry.map(_.number) should be (Some(fPtr.number))
      fInode.links should be (1)

  // A move staged before the rmdir commits: the rmdir requires the directory's inode revision the move's insert
  // also requires, so the move aborts and its retry finds the directory gone
  atest("a move into a directory racing its removal fails and keeps the moved file"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      fPtr <- createFile(rootDir, "f")
      moveTx = client.newTransaction()
      _ <- Directory.prepareMove(rootDir, "f", d, "f")(using moveTx)
      frm <- rootDir.delete("d")
      _ <- frm
      outcome <- moveTx.commit().map(_ => "committed").recover { case _ => "aborted" }
      retryErr <- Directory.move(rootDir, "f", d, "f").failed
      _ <- waitForTransactionsToComplete()
      fEntry <- rootDir.getEntry("f")
      (fInode, _, _) <- fs.readInode(fPtr)
    yield
      outcome should be ("aborted")
      retryErr shouldBe an [InvalidInode]
      fEntry.map(_.number) should be (Some(fPtr.number))
      fInode.links should be (1)

  atest("a directory renamed over an empty directory deletes the replaced one in the rename"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      b <- fs.loadDirectory(bPtr)
      _ <- rootDir.rename("a", "b")
      inodeErr <- fs.readInode(bPtr).failed
      otable <- fs.inodeTable.lookup(bPtr.number)
      createErr <- b.createFile("g", mode=0, uid=1, gid=2).failed
      bEntry <- rootDir.getEntry("b")
    yield
      inodeErr shouldBe an [InvalidInode]
      otable should be (None)
      createErr shouldBe an [InvalidInode]
      bEntry.map(_.number) should be (Some(aPtr.number))

  // ========== DIRECTORY INODE TOUCH (NFS change attribute, mtime) ==========

  /** The directory's inode revision, mtime and ctime as stored */
  private def dirTimes(fs: FileSystem, dptr: DirectoryPointer): Future[(ObjectRevision, Long, Long)] =
    fs.readInode(dptr).map((inode, _, revision) => (revision, inode.mtime.millis, inode.ctime.millis))

  /** Runs `op` and checks that it wrote directory `dptr`'s inode with mtime and ctime no earlier than its start */
  private def touches[T](fs: FileSystem, dptr: DirectoryPointer)(op: => Future[T]): Future[T] =
    for
      (before, _, _) <- dirTimes(fs, dptr)
      start = System.currentTimeMillis()
      result <- op
      (after, mtime, ctime) <- dirTimes(fs, dptr)
    yield
      after should not be (before)
      mtime should be >= start
      ctime should be >= start
      result

  atest("every entry change writes the directory's inode, updating its mtime and ctime"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dptr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dptr)
      // The first entry also creates the tree's root node, a write of the inode by the tree itself
      _ <- touches(fs, dptr)(createFile(d, "first"))
      fptr <- touches(fs, dptr)(createFile(d, "second"))
      _ <- touches(fs, dptr)(cdir(d, "sub", mode=0, uid=1, gid=2))
      _ <- touches(fs, dptr)(d.rename("second", "renamed"))
      f <- fs.loadFile(fptr)
      _ <- touches(fs, dptr)(fs.client.transact { tx =>
        given Transaction = tx
        d.prepareHardLink("link", f)
      })
      _ <- touches(fs, dptr)(d.delete("link").flatMap(identity))
      _ <- touches(fs, dptr)(d.insert("inserted", fptr))
    yield
      succeed

  atest("a cross-directory move writes both directories' inodes"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      aPtr <- cdir(rootDir, "a", mode=0, uid=1, gid=2)
      bPtr <- cdir(rootDir, "b", mode=0, uid=1, gid=2)
      a <- fs.loadDirectory(aPtr)
      b <- fs.loadDirectory(bPtr)
      _ <- createFile(a, "f")
      _ <- createFile(b, "g")
      (bBefore, _, _) <- dirTimes(fs, bPtr)
      _ <- touches(fs, aPtr)(Directory.move(a, "f", b, "f"))
      (bAfter, _, _) <- dirTimes(fs, bPtr)
    yield
      bAfter should not be (bBefore)

  atest("an entry change in a multi-tier directory, which leaves its root alone, writes the directory's inode"):
    val pad = "x" * 180
    // Splits run as finalization actions: wait for them before reading the tier
    def fill(fs: FileSystem, d: Directory, dptr: DirectoryPointer, i: Int): Future[Unit] =
      waitForTransactionsToComplete().flatMap(_ => fs.readInode(dptr)).flatMap: (inode, _, _) =>
        if inode.asInstanceOf[DirectoryInode].contents.tier > 0 then
          Future.unit
        else if i >= 50 then
          Future.failed(new Exception("the directory's tree never grew a second tier"))
        else
          createFile(d, f"m$i%02d$pad").flatMap(_ => fill(fs, d, dptr, i + 1))
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dptr <- smallNodeDirectory(rootDir, "d", 1024)
      d <- fs.loadDirectory(dptr)
      _ <- fill(fs, d, dptr, 0)
      _ <- touches(fs, dptr)(createFile(d, s"z$pad"))
      _ <- touches(fs, dptr)(d.delete(s"m00$pad").flatMap(identity))
      (inode, _, _) <- fs.readInode(dptr)
    yield
      inode.asInstanceOf[DirectoryInode].contents.tier should be > 0

  // Names are bounded in UTF-8 bytes, not characters: 128 two-byte characters are 256 bytes
  atest("every insert of a name over 255 bytes fails with NameTooLong and changes nothing"):
    val tooLong = "\u00e9" * 128
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- cdir(rootDir, "d", mode=0, uid=1, gid=2)
      d <- fs.loadDirectory(dPtr)
      fPtr <- createFile(rootDir, "f")
      f <- fs.lookup(fPtr)
      errs <- Future.sequence(List(
        rootDir.createFile(tooLong, mode=0, uid=1, gid=2).failed,
        rootDir.createDirectory(tooLong, mode=0, uid=1, gid=2).failed,
        rootDir.createSymlink(tooLong, mode=0, uid=1, gid=2, link="t").failed,
        rootDir.insert(tooLong, fPtr).failed,
        rootDir.hardLink(tooLong, f).failed,
        rootDir.rename("f", tooLong).failed,
        Directory.move(rootDir, "f", d, tooLong).failed))
      _ <- waitForTransactionsToComplete()
      contents <- rootDir.getContents()
      dContents <- d.getContents()
      (fInode, _, _) <- fs.readInode(fPtr)
    yield
      all (errs) shouldBe a [NameTooLong]
      contents.map(_.name).toSet should be (Set("d", "f"))
      dContents should be (Nil)
      fInode.links should be (1)

  atest("a name of exactly 255 bytes is accepted"):
    val longest = "\u00e9" * 127 + "a"
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      fPtr <- createFile(rootDir, longest)
      entry <- rootDir.getEntry(longest)
    yield
      entry.map(_.number) should be (Some(fPtr.number))

  // A name the length bound lets through but that no node of the directory can hold: the create's insert step fails
  // with NodeSizeExceeded on every attempt, so it frees the step-1 inode and finishes rather than retrying forever.
  // The directory holds an entry: an empty tree's first node is created whatever its size
  atest("a create whose name fits no node of its directory fails with NameTooLong and frees the new inode"):
    val fileInode = FileInode.init(0, 1, 2, Root(0, IntegerKeyOrdering, None, new SinglePoolNodeAllocator(client, radicle.poolId)))
    val name = "n" * 255
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      dPtr <- smallNodeDirectory(rootDir, "d", 256)
      d <- fs.loadDirectory(dPtr)
      _ <- createFile(d, "a")
      // The state a CreateFileTask's committed step 1 leaves: the inode is allocated and in the inode table
      allocTx = TestTransactions.replaySafe(client.newTransaction())
      newPtr <- fs.inodeTable.prepareInodeAllocation(fileInode)(using allocTx)
      _ <- allocTx.commit()
      fdone <- client.transact { tx =>
        fs.taskExecutor.prepareTask(CreateFileTask, List(
          SteppedDurableTask.StepStateKey ->
            Codec.encodeSteppedDurableTaskState(1, Map("newFilePointer" -> newPtr.toArray)),
          CreateFileTask.FileSystemUUIDKey -> uuid2byte(fs.uuid),
          CreateFileTask.DirectoryInodeKey -> dPtr.toArray,
          CreateFileTask.InodeKey -> fileInode.toArray,
          CreateFileTask.FileNameKey -> name.getBytes(StandardCharsets.UTF_8)))(using tx)
      }
      result <- fdone
      _ <- waitForTransactionsToComplete()
      oiptr <- fs.inodeTable.lookup(newPtr.number)
      inodeErr <- fs.readInode(newPtr).failed
      contents <- d.getContents()
    yield
      result should be (Some(NameTooLong(name)))
      oiptr should be (None)
      inodeErr shouldBe an [InvalidInode]
      contents.map(_.name) should be (List("a"))

  // POSIX: st_nlink and the ctime are updated when unlink() or rename() returns, not some time after
  atest("a link count is decremented by the transaction that removes or replaces the entry"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      file <- fs.loadFile(filePtr)
      _ <- rootDir.hardLink("g", file)
      _ <- rootDir.hardLink("h", file)
      _ <- createFile(rootDir, "other")
      (linked, _, _) <- fs.readInode(filePtr)
      _ <- rootDir.delete("g")
      (deleted, _, _) <- fs.readInode(filePtr)
      _ <- rootDir.rename("other", "h")
      (replaced, _, _) <- fs.readInode(filePtr)
      _ <- rootDir.delete("f")
      gone <- fs.readInode(filePtr).failed
    yield
      linked.links should be (3)
      deleted.links should be (2)
      replaced.links should be (1)
      gone shouldBe an [InvalidInode]

  atest("concurrent unlinks of one file's links remove each link once, and the losers of one name see it absent"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "keep")
      file <- fs.loadFile(filePtr)
      names = (0 until 4).map(i => s"l$i").toList
      _ <- names.foldLeft(Future.unit)((f, n) => f.flatMap(_ => rootDir.hardLink(n, file)))
      results <- Future.traverse(names ++ names): n =>
        rootDir.delete(n).map(_ => "deleted").recover { case _: DirectoryEntryDoesNotExist => "absent" }
      (inode, _, _) <- fs.readInode(filePtr)
      // The last link: the loser may find the inode gone before it finds the entry gone
      last <- Future.traverse(List(1, 2)): _ =>
        rootDir.delete("keep").map(_ => "deleted").recover { case _: DirectoryEntryDoesNotExist => "absent" }
      gone <- fs.readInode(filePtr).failed
    yield
      results.count(_ == "deleted") should be (4)
      results.count(_ == "absent") should be (4)
      inode.links should be (1)
      last.sorted should be (List("absent", "deleted"))
      gone shouldBe an [InvalidInode]

  atest("a symbolic link's target may be 4095 bytes long, and fails with NameTooLong beyond"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      ptr <- rootDir.createSymlink("fits", mode = 0, uid = 1, gid = 2, link = "x" * 4095)
      link <- fs.loadSymlink(ptr)
      _ <- recoverToSucceededIf[NameTooLong](rootDir.createSymlink("long", mode = 0, uid = 1, gid = 2, link = "x" * 4096))
      absent <- rootDir.getEntry("long")
    yield
      link.size should be (4095)
      absent should be (None)

  atest("operations on a directory whose content tree is broken fail instead of retrying forever"):
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      filePtr <- createFile(rootDir, "f")
      file <- fs.loadFile(filePtr)
      (inode, revision) <- rootDir.getInode()
      broken = new SimpleDirectory(rootDir.pointer, revision, inode, fs):
        override def tree: TieredKeyValueList =
          val real = super.tree
          new TieredKeyValueList(real.client, real.rootManager):
            override def get(key: Key): Future[Option[ValueState]] = Future.failed(new BrokenTree)
      _ <- recoverToSucceededIf[BrokenTree](broken.delete("f"))
      _ <- recoverToSucceededIf[BrokenTree](broken.rename("f", "g"))
      _ <- recoverToSucceededIf[BrokenTree](broken.hardLink("g", file))
      _ <- recoverToSucceededIf[BrokenTree](broken.createFile("g", mode = 0, uid = 1, gid = 2))
    yield
      succeed

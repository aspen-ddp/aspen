# AmoebaFS File Type Factories Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every AmoebaFS inode names its implementation by UUID, and everything that depends on the implementation is done by the `RegisteredTypeFactory` registered under it.

**Architecture:** A `FileImplementation` trait, with one subtrait per file type, replaces `FileFactory`. The seven Simple implementations are objects registered through `StaticTypeRegistry`. `FileSystem` finds the implementation of an inode it read in `client.typeRegistry`, and that of a new inode by asking `newInodeImplementation`, the one place the later per-directory setting will change.

**Tech Stack:** Scala 3, ScalaPB (configured in `build.sbt`), ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-03-amoebafs-file-type-factories-design.md`

## Global Constraints

- `bytes type_uuid = 10` in the `Inode` message. Missing or not 16 bytes: the inode fails to decode (`CorruptedInode` from `readInode`)
- Ordinary updates keep the UUID. Nothing converts an inode, and none of the spec's "Future conversion" safeguards are built
- No per-directory setting, parent walk, cache, gossip or CLI command
- An unregistered UUID, or one registered for anything but an implementation of the inode's file type, fails with `UnknownFileImplementation(inodeNumber, typeUUID)`, an `FSError`
- `amoebafs create` must not look anything up in the registry: it registers no AmoebaFS types
- Existing filesystems need not be readable
- `amoebafs.proto` imports nothing from `codec.proto`
- Scala 3 quiet syntax for new code, indented if/then/else, lines up to 120 characters. Commit on `main`
- Full test run: `timeout 80 sbt test` (longer only for a first compile)

## Review Focus

Each is pinned by a test in the task named.

- chmod, hard link, directory move or tree growth of an inode loses its UUID: it must be kept (Task 1, updates test)
- A UUID registered for something else entirely, e.g. a root manager: `UnknownFileImplementation`, not a `ClassCastException` (Task 2)
- `rename` onto a name held by an inode of unknown implementation: fails, and both entries stay (Task 2)
- `rmdir` of a directory of unknown implementation: fails, and the entry stays (Task 2)
- A second server loading files that another server created with a different implementation: each gets its own class (Task 2)

## File Structure

| File (under `src/main/scala/org/aspen_ddp/aspen/amoebafs/`) | Responsibility |
|---|---|
| `FileImplementation.scala` (new) | The trait and its seven subtraits |
| `impl/simple/SimpleImplementations.scala` (new) | The seven Simple implementations |
| `error/UnknownFileImplementation.scala` (new) | The error |
| `FileFactory.scala`, `impl/simple/SimpleFileFactory.scala` | Deleted in Task 2 |

---

### Task 1: Inodes carry the UUID of the implementation that created them

**Files:**
- Create: `FileImplementation.scala`, `impl/simple/SimpleImplementations.scala` (paths as above)
- Modify: `src/main/protobuf/amoebafs.proto`, and in the AmoebaFS package `Inode.scala`, `Directory.scala:194-227`, `FileSystem.scala`, `impl/simple/SimpleFileSystem.scala`, `impl/StaticTypeRegistry.scala`
- Test: `src/test/scala/org/aspen_ddp/aspen/amoebafs/InodeSuite.scala`; call sites of `init` in `impl/simple/SimpleFileSystemTestSuite.scala`, `impl/simple/DirectorySuite.scala:1152` and `nfs/AmoebaNFSReaddirSuite.scala:30`

**Interfaces:**
- Produces:
  - `Inode.typeUUID: UUID`, the first constructor parameter of `Inode` and all seven subclasses, and the first parameter of every `XInode.init`
  - In `FileImplementation.scala`:
    ```scala
    sealed trait FileImplementation[P <: InodePointer, I <: Inode, F <: BaseFile] extends RegisteredTypeFactory:
      val fileType: FileType.Value

      /** The live object of an inode that was read */
      def load(fs: FileSystem, pointer: P, inode: I, revision: ObjectRevision): Future[F]

      /** Stages the deletion of the content `inode` owns, in the transaction that deletes the inode. The outer future
        * completes once staged, the inner one when the content is freed in this process
        */
      def prepareContentDeletion(fs: FileSystem, inode: I)(using tx: Transaction): Future[Future[Unit]] =
        Future.successful(Future.unit)
    ```
  - Subtraits (not sealed), each with a `final val fileType` and `createInode`, which returns the initial inode, its number not yet assigned:
    - `RegularFileImplementation extends FileImplementation[FilePointer, FileInode, File]`
    - `DirectoryImplementation`, `SymlinkImplementation`, `UnixSocketImplementation`, `FIFOImplementation`, `CharacterDeviceImplementation`, `BlockDeviceImplementation`, with the matching types
    - `def createInode(fs: FileSystem, parent: DirectoryPointer, mode: Int, uid: Int, gid: Int): Future[FileInode]`, and the matching inode type in the others. Symlink adds `link: String`, the two devices `rdev: Int`
  - `object SimpleImplementations` holding `object RegularFile`, `Directory`, `Symlink`, `UnixSocket`, `FIFO`, `CharacterDevice`, `BlockDevice`, and `val all: List[FileImplementation[?, ?, ?]]`, and `def of(fileType: FileType.Value): FileImplementation[?, ?, ?]`
  - `FileSystem.newInodeImplementation(directory: Directory, fileType: FileType.Value): Future[FileImplementation[?, ?, ?]]`, `private[amoebafs]`, abstract; `SimpleFileSystem` implements it as `Future.successful(SimpleImplementations.of(fileType))`

- [ ] **Step 1: Write the failing tests** in `InodeSuite`

Give the suite `private val typeUUID = new UUID(-9, 10)`, pass it to every constructor and `init`, and add `i.typeUUID` to `fields`, so that the round trip covers it. Extend "a missing required part is rejected" with:

```scala
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.EMPTY))
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.copyFrom(new Array[Byte](15))))
    an [Exception] should be thrownBy decode(f.withTypeUuid(ByteString.copyFrom(new Array[Byte](17))))
```

```scala
  test("every update keeps the implementation"):
    val dir = directory(Some(parent), fullRoot)
    val updated = inodes.map(_.update(mode = Some(0x1ff | FileMode.S_IFREG), links = Some(2), inodeNumber = Some(5))) ++ Seq(
      dir.setParentDirectory(None), dir.setContentTree(emptyRoot),
      file().setContentTree(emptyRoot), file().updateContent(9, ContentChange(), complete = true),
      symlink(Array[Byte](1)).setContents(Array[Byte](2)),
      CharacterDeviceInode.init(typeUUID, 0, 1, 2, 3).setDeviceType(4),
      BlockDeviceInode.init(typeUUID, 0, 1, 2, 3).setDeviceType(4))
    for inode <- updated do
      inode.typeUUID should be (typeUUID)
```

- [ ] **Step 2: Run it**

Run: `sbt 'testOnly *InodeSuite'`
Expected: does not compile (`typeUUID` is not a member)

- [ ] **Step 3: Add the field** to `amoebafs.proto` after `xattrs`, and to `Inode.scala`

```proto
  bytes type_uuid = 10;      // FileImplementation, 16 bytes
```

Change the comment below it to "11 to 15 being free for more". Encode with `uuid2byte`. Decode through a helper that throws `InvalidProtocolBufferException` unless there are exactly 16 bytes, then `byte2uuid`.

- [ ] **Step 4: Write the traits and the Simple implementations**

`load` is what `SimpleFileFactory` does now. `createInode` for files and directories is what `Directory.prepareCreateFile` and `prepareCreateDirectory` do now to build the pool-fitted `Root` (the directory's with `FileSystem.NamespaceNodeSize`), with the pool of `parent`. Move the comments along. `prepareContentDeletion` is overridden by `RegularFile` and `Directory` with the two cases of `InodeRemoval.prepareContentDeletion`, including the check that there is a root object. UUIDs:

| | |
|---|---|
| `RegularFile` | `74351f38-444d-4277-aea1-3244d6bfb1d0` |
| `Directory` | `dc5f19da-5eea-492d-a5da-59e469abbb98` |
| `Symlink` | `9739e8ec-9937-4b50-921b-0895ef6d5624` |
| `UnixSocket` | `61bd98d9-dd1b-4bd5-b673-cfb856987b45` |
| `FIFO` | `0f02b3ce-9d75-4d54-adac-7389382380d8` |
| `CharacterDevice` | `28805152-4023-4e1a-80cf-b2012d9cf7ef` |
| `BlockDevice` | `a492d241-310f-4bf2-b66e-31735b112c66` |

Append `SimpleImplementations.all` to `StaticTypeRegistry.factories`.

- [ ] **Step 5: Create inodes through the implementation**

Each `prepareCreateX` in `Directory` gets `fs.newInodeImplementation(this, FileType.X)`, casts it to its subtrait, and passes the result of `createInode` to `prepareCreateInode`. `prepareCreateSymlink` still checks the target's length first. `SimpleFileSystem.create` passes `SimpleImplementations.Directory.typeUUID` to `DirectoryInode.init`. Comment on `newInodeImplementation` that it is the only place that decides a new inode's implementation.

In the other test suites, pass `SimpleImplementations.RegularFile.typeUUID` or `SimpleImplementations.Directory.typeUUID` to `init`.

- [ ] **Step 6: Run the tests**

Run: `sbt 'testOnly *InodeSuite *TypeRegistrySuite *amoebafs*'`
Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add -A src
git commit -m "amoebafs: inodes carry the UUID of their implementation"
```

### Task 2: Load and delete through the registered implementation

**Files:**
- Create: `error/UnknownFileImplementation.scala`
- Modify: `FileSystem.scala:109-183,209`, `impl/simple/InodeRemoval.scala:44-60`, `impl/simple/SimpleFileSystem.scala:159`
- Delete: `FileFactory.scala`, `impl/simple/SimpleFileFactory.scala`
- Test: create `src/test/scala/org/aspen_ddp/aspen/amoebafs/impl/simple/FileImplementationSuite.scala`; modify `src/test/scala/org/aspen_ddp/aspen/amoebafs/nfs/AmoebaNFSErrorSuite.scala:72`

**Interfaces:**
- Consumes: everything Task 1 produces
- Produces:
  - `case class UnknownFileImplementation(inodeNumber: Long, typeUUID: UUID) extends FSError(...)`, whose message names both
  - `FileSystem.implementationOf(inode: Inode): Try[FileImplementation[?, ?, ?]]`, `private[amoebafs]`
  - In the new suite, `OtherFile` and `OtherDirectory` (class and implementation object) and `mixedFileSystem()`, which Task 3 extends

- [ ] **Step 1: Write the failing tests**, `class FileImplementationSuite extends FilesSystemTestSuite`

In its companion object:
- `class OtherFile extends SimpleFile`, `class OtherDirectory extends SimpleDirectory`, with the same constructor parameters (a file's last two defaulted)
- `object OtherFileImplementation extends RegularFileImplementation` (UUID `121384c5-b183-4564-9d59-ea8d8a61e362`) and `object OtherDirectoryImplementation extends DirectoryImplementation` (UUID `27b93852-f474-4138-9717-1cbdf792549b`). `load` creates the Other class. `createInode` builds an inode with the object's own `typeUUID` and an empty tree as Simple's does. `prepareContentDeletion` adds `inode.inodeNumber` to a concurrent set `deleted` in the object, then delegates to Simple's. Numbers are random, so tests running in parallel can share the set

In the suite:
- `override def userTypeFactories` is `super.userTypeFactories` with the two objects added
- `@volatile private var other = false`
- `private def mixedFileSystem(): Future[FileSystem]` creates "test-fs" as `faultyInodeReads` does, as a `SimpleFileSystem` overriding `newInodeImplementation`: files and directories are Other while `other` is true, all else is `super`'s. Sets `fs`

```scala
  atest("two implementations share a filesystem, and every server loads each inode as its own")
    // Create directories "sd" (other = false) and "od" (other = true) in the root, then files "s" and "o" likewise in
    // each directory. Load everything through the filesystem, and through SimpleFileSystem.load(client, "test-fs")
    // For both, on each directory and file:
      sd.getClass should be (classOf[SimpleDirectory])
      od.getClass should be (classOf[OtherDirectory])
      s.getClass should be (classOf[SimpleFile])
      o.getClass should be (classOf[OtherFile])

  atest("the content of a deleted inode is deleted by its own implementation")
    // Files "s" and "o" in the root, "abc" written to each with foreignWrite, and empty directories "sd" and "od".
    // Delete all four, flattening each delete's inner future. `segment` as in FileSystemLoadSuite.pendingDeletionIsRun
      OtherFileImplementation.deleted.contains(oPtr.number) should be (true)
      OtherFileImplementation.deleted.contains(sPtr.number) should be (false)
      OtherDirectoryImplementation.deleted.contains(odPtr.number) should be (true)
      OtherDirectoryImplementation.deleted.contains(sdPtr.number) should be (false)
      oSegmentAfter should be (None)
      sSegmentAfter should be (None)
```

For the unknown ones, a helper `insertInode(dir: Directory, name: String, inode: Inode): Future[InodePointer]` commits `dir.prepareCreateInode(name, inode)` with `client.transact`. Trees are empty `Root`s with a `SinglePoolNodeAllocator`, as in `SimpleFileSystemTestSuite`.

```scala
  atest("an inode whose UUID is not that of an implementation of its file type does not load")
    // A FileInode for each of: new UUID(1, 2), SimpleImplementations.Symlink.typeUUID, SimpleFileRootManager.typeUUID
    // err <- fs.loadFile(ptr).failed
      err should be (UnknownFileImplementation(ptr.number, uuid))

  atest("the last link to an inode of unknown implementation cannot be removed, another one can")
    // "u" is a FileInode of UUID new UUID(1, 2). root.insert("u2", ptr), root.delete("u2"), then:
    // err <- root.delete("u").failed
    // renameErr <- root.rename("plain", "u").failed      ("plain" is a file created normally)
    // (inode, _, _) <- fs.readInode(ptr)
      err shouldBe an [UnknownFileImplementation]
      renameErr shouldBe an [UnknownFileImplementation]
      u2 should be (None)
      u.map(_.number) should be (Some(ptr.number))
      plain.map(_.number) should be (Some(plainPtr.number))
      inode.links should be (1)

  atest("a directory of unknown implementation cannot be removed")
    // "d" is a DirectoryInode of UUID new UUID(1, 2)
      err shouldBe an [UnknownFileImplementation]
      d.map(_.number) should be (Some(ptr.number))
```

In `AmoebaNFSErrorSuite`, beside the `CorruptedInode` assertion:

```scala
      an [IOException] should be thrownBy AmoebaNFS.blockingCall(Future.failed(UnknownFileImplementation(5, new UUID(1, 2))))
```

- [ ] **Step 2: Run them**

Run: `sbt 'testOnly *FileImplementationSuite *AmoebaNFSErrorSuite'`
Expected: does not compile. With only the error class added, the NFS suite passes and every `FileImplementationSuite` test fails: everything loads as Simple

- [ ] **Step 3: Implement**

- `implementationOf` looks up `client.typeRegistry.getType[RegisteredTypeFactory](inode.typeUUID)` and matches on `FileImplementation` with `fileType == inode.fileType`. `getType` casts without checking, so the match is what makes the result safe. It logs the unknown one as an error
- `doLoad[PointerType, FileType](pointer)` loses `createFn` and loads with `implementationOf(inode)`. The seven `loadX` methods keep their signatures. A failure in `implementationOf` must fail the future, so that `loading` is cleared
- `InodeRemoval.prepareDeleteInode` calls `prepareContentDeletion` of `implementationOf(inode)` before it stages anything. Its private `prepareContentDeletion` goes
- Delete `FileFactory`, `SimpleFileFactory` and `fileFactory`

- [ ] **Step 4: Run the tests**

Run: `sbt 'testOnly *amoebafs*'`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add -A src
git commit -m "amoebafs: files are loaded and deleted by their registered implementation"
```

### Task 3: Files open their own handles

**Files:**
- Modify: `File.scala:69-79`, `FileSystem.scala:211-212`, `impl/simple/SimpleFile.scala`, `impl/simple/SimpleFileSystem.scala:143,179-180`, `Todo.txt`, `Amoebafs.md:29`
- Test: `src/test/scala/org/aspen_ddp/aspen/amoebafs/impl/simple/FileImplementationSuite.scala`

**Interfaces:**
- Consumes: `OtherFile`, `mixedFileSystem()` from Task 2
- Produces: `protected def newHandle(): FileHandle` in `File`, abstract. `FileSystem.openFileHandle` is gone

- [ ] **Step 1: Write the failing test**

Add `class OtherHandle(file: File) extends SimpleFileHandle(file, 0)` to the companion, and to `OtherFile`: `override protected def newHandle(): FileHandle = new OtherHandle(this)`.

```scala
  atest("a file is opened with its own implementation's handle")
    // Files "s" and "o" as in the deletion test
      s.open().getClass should be (classOf[SimpleFileHandle])
      s.open().asInstanceOf[SimpleFileHandle].writeBufferSize should be (1024 * 1024)
      o.open().getClass should be (classOf[OtherHandle])
      o.open() should be theSameInstanceAs o.open()
```

- [ ] **Step 2: Run it**

Run: `sbt 'testOnly *FileImplementationSuite'`
Expected: does not compile (`newHandle` overrides nothing)

- [ ] **Step 3: Implement**

`File.open` calls `newHandle()`. `SimpleFile` creates `new SimpleFileHandle(this, size)`, with the size from a `private[simple] val writeBufferSize` of `SimpleFileSystem`, reached through a cast of `fs` as `SimpleFileContent` does. Move the comment on `writeBufferSize` to the parameter. Remove `openFileHandle` from both filesystem classes.

- [ ] **Step 4: Update the documents**

Remove the first item of `Todo.txt` (lines 4 to 7 and the blank line after). In `Amoebafs.md:29`, replace "Embed a type UUID in the Inode to support multiple File implementations" with "Additional File implementations, selected by the type UUID in the Inode", keeping its two sub-items. Add to the allocator item of `Todo.txt`, as its last point:

```
  - Let a directory also name the FileImplementation for new files and the one for new directories below it, with the
    same chaining, cache, invalidation and CLI treatment. FileSystem.newInodeImplementation is where it is decided
```

- [ ] **Step 5: Run the full suite**

Run: `timeout 80 sbt test`
Expected: all pass. If the time runs out, find out whether it was compilation before blaming a test

- [ ] **Step 6: Commit**

```bash
git add -A src Todo.txt Amoebafs.md
git commit -m "amoebafs: files open their own handles"
```

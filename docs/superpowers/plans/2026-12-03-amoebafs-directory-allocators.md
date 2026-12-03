# AmoebaFS Directory Allocators Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A directory can name the allocators and file implementations used for what is created below it, set and shown with `amoebafs` commands.

**Architecture:** Directory inodes carry five optional settings. Each `FileSystem` caches every directory's own settings and parent, and finds a setting by walking that cache upwards. Files record their data allocator and segment size at creation. Trees that may be outside their inode's pool get a second, settled tree for lookups.

**Tech Stack:** Scala 3, ScalaPB, Scaffeine, scopt, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-03-amoebafs-directory-allocators-design.md`

## Global Constraints

- Settings affect only what is created afterwards. An existing file keeps its data allocator and segment size
- Directory allocator: tree nodes of directories **and** index nodes of files. Data allocator: segments only
- Allocators are persisted as the 17-byte `ObjectAllocatorId`, implementations as 16-byte type UUIDs
- Segment size: 4 MiB (`SimpleFileSystem.PreferredSegmentSize`), or the data allocator's `maxObjectSize` when smaller
- A data allocator is a pool, or a group with one fixed IDA. Any other group is refused when set
- Cache entries: keyed by the inode object's `ObjectId`, expire one minute after write, filled with settled reads
- An unusable setting fails the creation. Never fall back to another allocator or implementation, and never retry forever
- Filesystems without settings keep ordinary tree reads
- Gossip only speeds things up. One message per settings change, none for moves
- Symlinks, sockets, FIFOs and devices stay Simple. The inode table, filesystem root object and tasks stay in the filesystem's pool
- Existing filesystems need not be readable. `amoebafs.proto` imports nothing from `codec.proto`
- `amoebafs` may not use `server` or `vdisk` code, nor the `aspen` program (`ProgramBoundarySuite`)
- Use Scaffeine for caches. Scala 3 quiet syntax for new code, indented if/then/else, lines up to 120 characters
- Tests must be deterministic and fast: no real waits for expiry. Commit on `main`
- Full test run: `timeout 80 sbt test` (longer only for a first compile)

## Review Focus

Each is pinned by a test in the task named.

- A setting names a group that has no members: the create fails with an error, rather than an NFS client hanging while it retries (Task 5)
- chmod, rename, tree growth or a write drops a directory's settings or a file's recorded allocator: they must be kept (Tasks 1 and 2)
- Two `set-allocator` commands at once, each changing a different option: both changes survive (Task 3)
- `rmdir` of a directory, or `rm` of a file, right after another server's change of that directory, with the tree in another pool: no false "not empty" or "does not exist" (Task 4)
- A path with a trailing slash, a missing component or a file in the middle: handled, or a one-line error, never a stack trace (Task 6)

## File Structure

All under `src/main/scala/org/aspen_ddp/aspen/amoebafs/` unless stated.

| File | Responsibility |
|---|---|
| `DirectorySettings.scala` (new) | `DirectorySettings`, `SettingsChange`, `Setting`, `EffectiveSettings` |
| `DirectorySettingsCache.scala` (new) | The cache and the walk. Knows nothing of `FileSystem` |
| `SettingsGossip.scala` (new) | Message type, encoding, and the listener that invalidates a cache |
| `impl/simple/ContentTrees.scala` (new) | The write tree and lookup tree of one inode |
| `error/UnknownAllocator.scala`, `error/UnsuitableDataAllocator.scala`, `error/UnusableImplementation.scala` (new) | `FSError`s |
| `cmdline/SettingsCommands.scala` (new) | Resolving names and paths, and formatting, for the four commands |

Tests mirror these under `src/test/scala/org/aspen_ddp/aspen/amoebafs/`.

---

### Task 1: Files record their data allocator and segment size

**Files:**
- Modify: `src/main/protobuf/amoebafs.proto`, `Inode.scala`, `FileSystem.scala`, `impl/simple/SimpleFileSystem.scala`, `impl/simple/SimpleImplementations.scala`, `impl/simple/SimpleFile.scala`, `impl/simple/SimpleFileContent.scala`, `impl/simple/SimpleBaseFile.scala` (`refreshForRetry`)
- Create: `error/UnknownAllocator.scala`, `error/UnsuitableDataAllocator.scala`
- Test: `InodeSuite.scala`, `impl/simple/FilesSystemTestSuite.scala` (helpers), `impl/simple/FileDataAllocatorSuite.scala` (new), and the call sites of `FileInode.init` in `SimpleFileSystemTestSuite` and `FileImplementationSuite`

**Interfaces:**
- Produces:
  - `message FileContent` gains `bytes data_allocator = 5; uint32 segment_size = 6;`
  - `FileInode(..., contents: Root, val dataAllocator: ObjectAllocatorId, val segmentSize: Int)`
  - `FileInode.init(typeUUID, mode, uid, gid, contents: Root, dataAllocator: ObjectAllocatorId, segmentSize: Int)`
  - `UnknownAllocator(id: ObjectAllocatorId)` and `UnsuitableDataAllocator(id: ObjectAllocatorId)`, case classes extending `FSError`
  - On `FileSystem`, `private[amoebafs]`:
    - `def defaultAllocatorId: ObjectAllocatorId`
    - `def allocator(id: ObjectAllocatorId): Future[ObjectAllocator]`: `client.getAllocator`, with `NoSuchElementException` mapped to `UnknownAllocator`
    - `def dataIDA(id: ObjectAllocatorId): Future[IDA]`: the pool's IDA, or the group's `state.ida`. Fails with `UnsuitableDataAllocator` if the group has none
    - `def segmentSizeFor(id: ObjectAllocatorId): Future[Int]`
  - Removed: `FileSystem.defaultSegmentAllocator`, `FileSystem.defaultSegmentSize`
  - `SimpleFile` gains a last constructor parameter `odataIDA: Option[IDA] = None`. `None` means the filesystem's own `ida`, and then `require`s `initialInode.dataAllocator == fs.defaultAllocatorId`
  - Test helpers in `FilesSystemTestSuite`:
    - `def servedPool(name: String, ida: IDA = net.ida, maxSliceSize: Option[Int] = None): Future[PoolId]`, as `FsifIndexAllocationStrategySuite.createServedPool`, but passing `maxSliceSize.map(_.toLong)` and `Some(ida)` to `loadStore`
    - `def insertInode(dir: Directory, name: String, inode: Inode): Future[InodePointer]`, moved from `FileImplementationSuite`
    - `def segments(f: FileSystem, ptr: FilePointer): Future[List[DataObjectPointer]]`: the values of the file's content tree, in order

- [ ] **Step 1: Write the failing `InodeSuite` tests.** Give `file()` a `GroupObjectAllocatorId` data allocator and segment size 12345, and add both to `typeFields`, so the round-trip and update tests cover them. Add:

```scala
test("a file without a valid data allocator and segment size is rejected"):
  def broken(f: codec.FileContent => codec.FileContent) =
    val m = codec.Inode.parseFrom(file().toArray)
    m.copy(content = codec.Inode.Content.File(f(m.content.file.get)))
  an [Exception] should be thrownBy decode(broken(_.copy(dataAllocator = ByteString.EMPTY)))
  an [Exception] should be thrownBy decode(broken(_.copy(dataAllocator = ByteString.copyFrom(new Array[Byte](16)))))
  an [Exception] should be thrownBy decode(broken(_.copy(segmentSize = 0)))
```

Also check that `setContentTree`, `updateContent` and `update` each keep the two fields.

- [ ] **Step 2: Write the failing `FileDataAllocatorSuite extends FilesSystemTestSuite`.** Files are made with `insertInode` and a `FileInode.init` naming the other pool. For each of `Replication(3, 2)`, `ReedSolomon(5, 3, 4)` and `RandomAccessReedSolomon(5, 3, 4, 8)` as the other pool's IDA, with a Replication filesystem:

```scala
atest(s"a file's data is kept in its own data allocator's pool with $ida"):
  // segment size 1000. Write 2500 bytes, overwrite 10 at 995, truncate to 1500, extend to 1600 by a write at 1590
  // segments(f, ptr).map(_.poolId).toSet should be (Set(otherPool))
  // a second SimpleFileSystem.load of the filesystem reads back the same bytes, checked against an in-memory model
```

And:

```scala
atest("a new file records the filesystem's pool and a segment size that fits it"):
  // inode.dataAllocator should be (PoolObjectAllocatorId(radicle.poolId)); inode.segmentSize should be (4 * 1024 * 1024)
atest("a segment size fits the allocator's pool"):
  // pool with maxSliceSize 4096: fs.segmentSizeFor(id) should be (pool.maxObjectSize.get)
atest("a write to a file whose data allocator does not exist fails"):
  // PoolObjectAllocatorId(PoolId(new UUID(1, 2))): loading or writing fails with UnknownAllocator, and does not hang
atest("a group without a fixed IDA cannot hold file data"):
  // createAllocationGroup(..., idaPolicy = IDAPolicy.AllowAll): fs.dataIDA fails with UnsuitableDataAllocator
```

- [ ] **Step 3: Run them.** `timeout 300 sbt 'testOnly *InodeSuite *FileDataAllocatorSuite'`. Expected: compilation fails on the missing members.

- [ ] **Step 4: Implement the format and the `FileSystem` members.** Every `new FileInode` in `Inode.scala` passes the two fields on. A decoded segment size that is not positive fails like any other missing part.

- [ ] **Step 5: Implement the users.**
  - `SimpleImplementations.RegularFile.createInode` uses `fs.defaultAllocatorId` and `segmentSizeFor` (Task 5 makes it configurable)
  - `RegularFile.load` passes `Some(ida)` from `fs.dataIDA(inode.dataAllocator)`
  - `SimpleFileContent`: `segmentSize = osegmentSize.getOrElse(file.inode.segmentSize)`, `rangedIO` from the file's data IDA, and new segments from `fs.allocator(file.inode.dataAllocator)`
  - `refreshForRetry` stops retrying on `UnknownAllocator` and on `AllocationError` (`client.AllocationError`, a `Throwable`), as it does on `TransactionCreationError`
  - Update the scaladoc that says segment size comes from the filesystem

- [ ] **Step 6: Run the AmoebaFS tests.** `timeout 300 sbt 'testOnly *amoebafs*'`. Expected: PASS.

- [ ] **Step 7: Commit.** `amoebafs: files record their data allocator and segment size`

### Task 2: Directory settings and the cache that finds them

**Files:**
- Create: `DirectorySettings.scala`, `DirectorySettingsCache.scala`
- Modify: `src/main/protobuf/amoebafs.proto`, `Inode.scala`
- Test: `InodeSuite.scala`, `DirectorySettingsCacheSuite.scala` (new, no network)

**Interfaces:**
- Produces:

```scala
case class DirectorySettings(inodeAllocator: Option[ObjectAllocatorId] = None,
                             directoryAllocator: Option[ObjectAllocatorId] = None,
                             dataAllocator: Option[ObjectAllocatorId] = None,
                             fileImplementation: Option[UUID] = None,
                             directoryImplementation: Option[UUID] = None)

/** None leaves a setting as it is, Some(None) removes it */
case class SettingsChange(inodeAllocator: Option[Option[ObjectAllocatorId]] = None, /* ... the same five names ... */):
  def isEmpty: Boolean
  def applyTo(settings: DirectorySettings): DirectorySettings

/** @param source the directory that sets it. None for the filesystem's default */
case class Setting[T](value: T, source: Option[DirectoryPointer])

case class EffectiveSettings(inodeAllocator: Setting[ObjectAllocatorId],
                             directoryAllocator: Setting[ObjectAllocatorId],
                             dataAllocator: Setting[ObjectAllocatorId],
                             fileImplementation: Setting[UUID],
                             directoryImplementation: Setting[UUID])

object EffectiveSettings:
  /** @param chain a directory's own settings, then those of each ancestor, up to the root's */
  def apply(chain: List[(DirectoryPointer, DirectorySettings)], defaultAllocator: ObjectAllocatorId): EffectiveSettings

class DirectorySettingsCache(ticker: Ticker = Ticker.systemTicker())(using ExecutionContext):
  type Read = DirectoryPointer => Future[(DirectorySettings, Option[DirectoryPointer])]
  /** `directory` and its ancestors, nearest first. `read` yields a directory's own settings and parent */
  def chain(directory: DirectoryPointer)(read: Read): Future[List[(DirectoryPointer, DirectorySettings)]]
  def invalidate(directory: ObjectId): Unit
```

  - Default implementations are `SimpleImplementations.RegularFile.typeUUID` and `Directory.typeUUID`
  - `DirectoryInode(..., contents: Root, val settings: DirectorySettings = DirectorySettings())`, `def setSettings(s: DirectorySettings): DirectoryInode`
  - `DirectoryContent` gains `optional bytes` fields `inode_allocator = 3`, `directory_allocator = 4`, `data_allocator = 5`, `file_implementation = 6`, `directory_implementation = 7`

- [ ] **Step 1: Write the failing `InodeSuite` tests.** A directory with all five settings (pools and groups) and one with none survive a round trip. `update`, `setParentDirectory` and `setContentTree` keep the settings. Each field with the wrong length is rejected.

- [ ] **Step 2: Write the failing `DirectorySettingsCacheSuite`.** `read` is backed by a mutable map and counts its calls, the ticker is advanced by hand as in `TransactionStatusCacheSuite`. Directories `root <- a <- b <- c`:

```scala
"the nearest directory that sets a setting wins, each setting on its own"
"without any setting the filesystem's allocator and the Simple implementations apply, with no source"
"a second walk reads nothing, and a sibling's walk reads only the sibling"
"an invalidated directory is read again, and its descendants see the change without being read"
"entries are read again once a minute has passed, and not before"   // 59 s: 0 reads, 61 s: reads
"a read that an invalidation overtakes is not cached"               // the read's promise completes after invalidate
"concurrent walks share one read per directory"
"a failed read is not remembered"
"a walk over a deleted ancestor starts again from fresh reads"      // b's cached parent deleted (InvalidInode), b moved
"a walk over cached parents that form a circle starts again"        // a under b cached, b under a cached, then fresh
"a walk that fails twice fails, and does not loop"                  // both the deleted and the circular case
```

- [ ] **Step 3: Run them.** `timeout 300 sbt 'testOnly *InodeSuite *DirectorySettingsCacheSuite'`. Expected: compilation fails.

- [ ] **Step 4: Implement.** The cache is a Scaffeine cache by `ObjectId` (`expireAfterWrite` 1 minute, `maximumSize` 10,000, the ticker) plus a map of reads in flight, both guarded by the object's lock. A read's result is cached only if the map still holds that same future. `invalidate` removes from both. A walk that meets `InvalidInode`, or a directory it has already passed, invalidates every directory it used and runs once more. A second circle fails with `IllegalStateException`. The cache must keep no reference to `read` after a walk ends.

- [ ] **Step 5: Run the tests of Step 3.** Expected: PASS.

- [ ] **Step 6: Commit.** `amoebafs: directory settings and the cache that finds them`

### Task 3: Changing settings, and telling other servers

**Files:**
- Create: `SettingsGossip.scala`, `error/UnusableImplementation.scala`
- Modify: `FileSystem.scala`, `Directory.scala` (`move`), `impl/simple/SimpleFileSystem.scala`, `impl/simple/SimpleDirectory.scala`, `impl/simple/SimpleBaseFile.scala`
- Test: `impl/simple/DirectorySettingsSuite.scala` (new, extends `FilesSystemTestSuite`), `SettingsGossipSuite.scala` (new, no network)

**Interfaces:**
- Consumes: Task 1's `allocator` and `dataIDA`, Task 2's types
- Produces:
  - On `FileSystem`:
    - `def effectiveSettings(directory: DirectoryPointer): Future[EffectiveSettings]`, reading with `readInode(ptr, settled = true)`
    - `private[amoebafs] def settingsCache: DirectorySettingsCache`
    - `private[amoebafs] def implementation(typeUUID: UUID, fileType: FileType.Value): Try[FileImplementation[?, ?, ?]]`: from the type registry, else `UnusableImplementation(typeUUID, fileType)`
  - On `Directory`: `def changeSettings(change: SettingsChange): Future[Unit]`
  - `SimpleFileSystem` gains a last constructor parameter `settingsTicker: Ticker = Ticker.systemTicker()`
  - `SettingsGossip`:

```scala
object SettingsGossip:
  val MessageType: UUID = UUID.fromString("5d0c3a52-7c0b-4f0e-9a39-3f6a1d7be2c4")
  /** 32 bytes: the filesystem's UUID, then the UUID of the directory's inode object */
  def encode(fileSystem: UUID, directory: ObjectId): Array[Byte]
  def decode(data: Array[Byte]): Option[(UUID, ObjectId)]   // None unless exactly 32 bytes
  class Listener(fileSystem: UUID, cache: DirectorySettingsCache) extends GossipListener
```

- [ ] **Step 1: Write the failing tests.** `SettingsGossipSuite`: round trip; lengths 0, 31 and 33 decode to `None`; the listener invalidates for its own filesystem, and ignores another filesystem's and malformed messages. `DirectorySettingsSuite`:

```scala
"a change applies to the directory and everything below it, and removing it chains up again"
"a change keeps the settings it does not name, and updates the ctime"
"two servers changing different settings at once both succeed"
    // two SimpleFileSystem.load instances, Future.sequence of the two changeSettings, then both settings are there
"a refused change changes nothing"
    // an unknown pool (UnknownAllocator), an AllowAll group as data allocator (UnsuitableDataAllocator), an
    // unregistered UUID and a Symlink UUID as file implementation (UnusableImplementation), each together with a
    // valid inodeAllocator: the inode's revision is unchanged
"another server follows a change when its gossip arrives"
    // the second instance has cached the old settings. It still sees them until
    // client.receiveClientGossip(ClientGossip(UUID.randomUUID(), SettingsGossip.MessageType, SettingsGossip.encode(...)))
"another server follows a change without gossip once its entries expire"    // settingsTicker, advanced by hand
"a change sends one gossip message, after it has committed"
    // a FileSystem over a client whose sendGossip is recorded, or TestNetwork's cliMessenger recording sendClientGossip
"a moved directory inherits from its new parent at once on the server that moved it"
```

- [ ] **Step 2: Run them.** `timeout 300 sbt 'testOnly *SettingsGossipSuite *DirectorySettingsSuite'`. Expected: compilation fails.

- [ ] **Step 3: Implement.**
  - `SimpleDirectory.changeSettings` first validates every allocator and implementation the change names (`fs.allocator`, `fs.dataIDA` for the data allocator, `fs.implementation`), then runs a `SimpleSet` operation whose `update` applies the change to the inode it is given, so each retry keeps what others have changed. On success it invalidates the local entry, then calls `fs.client.sendGossip`
  - `SimpleFileSystem` creates the cache and registers the listener in its constructor. The listener holds the cache only
  - `Directory.move` invalidates the moved directory's entry after its transaction commits and before its result completes

- [ ] **Step 4: Run the tests of Step 2, then `timeout 300 sbt 'testOnly *amoebafs*'`.** Expected: PASS.

- [ ] **Step 5: Commit.** `amoebafs: change directory settings and tell other servers`

### Task 4: Settled lookups in trees outside their inode's pool

Comes before anything creates such trees, so `main` is never wrong.

**Files:**
- Create: `impl/simple/ContentTrees.scala`
- Modify: `impl/simple/SimpleDirectory.scala`, `impl/simple/SimpleFileContent.scala`, `FileSystem.scala` (the `readInode` scaladoc)
- Test: `impl/simple/SeparatePoolTreeSuite.scala` (new, extends `FilesSystemTestSuite`); `acknowledgedOnly` moves from `SharedFileSuite` to `FilesSystemTestSuite`

**Interfaces:**
- Produces:

```scala
/** The content tree of one inode. `writes` reads with the client. `lookups` is for everything shown to a caller or
  * deciding an error: the same tree if all its nodes are in the inode's pool, and otherwise one with settled reads and
  * a cache of its own
  */
class ContentTrees(client: AspenClient, inode: DataObjectPointer, root: Root,
                   rootManager: (TierCache, Option[ObjectReader]) => RootManager):
  val writes: TieredKeyValueList
  val lookups: TieredKeyValueList
  def generation: Long              // of the write tree's cache, for contentTreeCacheGeneration
  def clear(): Unit                 // both caches
  /** Hides the lookup tree's cache while `f`, the transaction of a splitTree of `writes`, is undecided */
  def suspendLookupsUntil(f: Future[?]): Unit

object ContentTrees:
  /** Whether every tier of `root` allocates from exactly the inode's pool. A group never counts */
  def inInodesPool(inode: DataObjectPointer, root: Root): Boolean
```

  - In `SimpleDirectory`, `tree` stays the overridable write tree, and `protected def lookupTree: TieredKeyValueList` is `tree` itself when the trees are the same (`DirectorySuite` overrides `tree`)
  - `acknowledgedOnly` gains a parameter `to: StoreId => Boolean = _ => true`: only outcomes for those stores are held

- [ ] **Step 1: Write the failing tests.** Directories and files are made with `insertInode` and a `Root` whose `NodeAllocator` names `PoolId.InitialMetadataPoolId`, a second pool every `TestNetwork` already serves. `other` is a second `SimpleFileSystem.load`. Each case holds outcomes with `acknowledgedOnly(to = _.poolId == PoolId.InitialMetadataPoolId)` and releases them 100 ms later, as `findUnapplied` does. Each directory first gets an entry, so that its root node exists:

```scala
"a lookup finds an entry another server has just created"
"a listing shows an entry another server has just created"
"a name another server has just deleted can be created again"
"a file another server has just created can be deleted, and renamed"
"a directory another server has just emptied can be removed"
"a segment another server has just written is read, not zeros"
    // the file already has an index node, and the new segment is the second one
"a truncated and extended file reads zeros where its old segments were"
    // through one object, with an index of tier >= 1 (small nodes), so a lookup cache left uncleared would show
"a tree in its inode's pool is read with ordinary reads"
    // lookups eq writes, and ContentTrees.inInodesPool for: the same pool, another pool, a group holding only that pool
```

- [ ] **Step 2: Run them.** `timeout 300 sbt 'testOnly *SeparatePoolTreeSuite'`. Expected: the first six and the last fail (the last to compile: write it after the others have been seen to fail).

- [ ] **Step 3: Implement `ContentTrees` and use it.**
  - `SimpleDirectory`: `getEntry`, `getEntryRevision`, `isEmpty`, `listAfter`, and the `get`s of `prepareNewEntry`, `prepareMoveIn`, `prepareDelete` and `prepareRename` use `lookupTree`. Every staged change uses `tree`
  - Two write-path reads decide errors that `Directory.isPermanent` never retries. When `deleteIfPresent` finds nothing although the lookup did, look up again: only a settled absence is `DirectoryEntryDoesNotExist`. When `prepareRequireEmpty` is false, only a settled non-empty `isEmpty()` is `DirectoryNotEmpty`. Otherwise fail with a private exception that is not an `FSError`, so the attempt is retried
  - `SimpleFileContent`: `findSegment` uses `lookups`, `set` and `splitTree` use `writes`, `invalidateForeignUpdate` clears both, and `truncate` calls `suspendLookupsUntil(tx.result)` before `splitTree`
  - Correct the `readInode` scaladoc: it holds only for trees in the inode's pool

- [ ] **Step 4: Run `timeout 300 sbt 'testOnly *amoebafs*'`,** then the new suite 20 times in one sbt session, under CPU load, to rule out flakes. Expected: PASS.

- [ ] **Step 5: Commit.** `amoebafs: settled lookups in trees outside their inode's pool`

### Task 5: New inodes use the settings

**Files:**
- Modify: `InodeTable.scala`, `Directory.scala` (`isPermanent`), `impl/simple/SimpleInodeTable.scala`, `impl/simple/SimpleDirectory.scala`, `impl/simple/SimpleFileSystem.scala`, `impl/simple/SimpleImplementations.scala`, `FileSystem.scala`
- Test: `impl/simple/CreationSettingsSuite.scala` (new, extends `FilesSystemTestSuite`); `SharedFileSuite.scala:257` for the changed signature

**Interfaces:**
- Consumes: `effectiveSettings`, `allocator`, `implementation`, `segmentSizeFor`, `changeSettings`
- Produces:
  - `InodeTable.prepareInodeAllocation(inode: Inode, directory: DirectoryPointer)(using tx: Transaction): Future[InodePointer]`
  - `SimpleImplementations.newTree(fs: FileSystem, allocatorId: ObjectAllocatorId, ordering: KeyOrdering, preferredNodeSize: Int): Future[Root]`: an empty tree of one tier, its node size fitted with `NodeAllocator.fittingNodeSize(preferredNodeSize, NodeAllocator.nodeSizeLimit(allocator, TreeKind.KeyValueObjects))`
  - Removed: `FileSystem.defaultInodeAllocator`, and `SimpleInodeTable`'s unused `inodeAllocator` parameter

- [ ] **Step 1: Write the failing tests.** Pools `a`, `b`, `c` from `servedPool`:

```scala
"inodes, trees and data go to the pools set, each setting on its own"
    // settings on /d: inode a, directory b, data c. In /d/sub create a file, a directory and a symlink, write to the
    // file and create an entry in the directory:
    //   every new inode's pointer.poolId is a
    //   the directory's and the file's root.orootObject.get.poolId are b
    //   segments(...) are in c
    // and /d's own inode and tree, and everything created outside /d, are in radicle.poolId
"the nearest ancestor wins"
"a file keeps its data allocator when the setting changes"
    // write, change --data from c to a, append past a segment boundary here and through another server: all in c.
    // A file created afterwards is in a
"a group can be the inode and directory allocator"
    // AllocationGroupId.DefaultMetadataGroupId: objects land in PoolId.InitialMetadataPoolId, and a second server finds them
"node and segment sizes fit the pools set"
    // a pool with maxSliceSize 4096: many entries with long names in a new directory, and a 20 KB file
"new files and directories are of the implementation set, other types stay Simple"
    // FileImplementationSuite's OtherFileImplementation and OtherDirectoryImplementation, registered as it does
"a creation whose setting cannot be used fails, and creates nothing"
    // an empty AllowAll group as inode allocator, then as directory allocator: create fails with AllocationError. An
    // implementation this server has not registered (set by writing the inode with setSettings directly): fails with
    // UnusableImplementation. The name does not exist afterwards
"a write to a file whose data group is empty fails"     // an ExactMatch group without members: AllocationError
```

- [ ] **Step 2: Run them.** `timeout 300 sbt 'testOnly *CreationSettingsSuite'`. Expected: FAIL, as everything is created in the filesystem's pool.

- [ ] **Step 3: Implement.**
  - `newInodeImplementation`: files and directories take the effective setting. Without a source it is `SimpleImplementations.of(fileType)`, with one it comes from `fs.implementation`. Other types are always `SimpleImplementations.of`
  - `RegularFile.createInode` and `Directory.createInode` build their trees with `newTree` and the effective directory allocator, with the node sizes they prefer today. Files take the effective data allocator and its `segmentSizeFor`
  - `prepareInodeAllocation` allocates from the effective inode allocator of `directory`
  - `Directory.isPermanent` includes `AllocationError`. An empty directory's first node is allocated by an insert, so it is covered too

- [ ] **Step 4: Run `timeout 300 sbt 'testOnly *amoebafs*'`.** Expected: PASS. If a test that counts inode reads now sees the settings' reads, load the settings first in that test rather than loosening its count.

- [ ] **Step 5: Commit.** `amoebafs: new inodes use the settings of their directory`

### Task 6: The commands and documentation

**Files:**
- Create: `cmdline/SettingsCommands.scala`
- Modify: `cmdline/AmoebafsArgs.scala`, `cmdline/Main.scala`, `Amoebafs.md`, `Todo.txt`
- Test: `cmdline/MainSuite.scala`, `cmdline/SettingsCommandsSuite.scala` (new, extends `FilesSystemTestSuite`)

**Interfaces:**
- Consumes: `Directory.changeSettings`, `FileSystem.effectiveSettings`
- Produces:
  - `AmoebafsArgs` gains `path: String = ""` and `inodeAllocator`, `directoryAllocator`, `dataAllocator`, `fileImplementation`, `directoryImplementation`, each `Option[String] = None`
  - `SettingsCommands`, where every user error is a `ConfigError` with a one-line message:

```scala
object SettingsCommands:
  /** "none" is Some(None) */
  def allocatorChange(client: AspenClient, ref: Option[String]): Future[Option[Option[ObjectAllocatorId]]]
  def implementationChange(ref: Option[String], fileType: FileType.Value): Option[Option[UUID]]
  def setAllocators(fs: FileSystem, path: String, inode: Option[String], directory: Option[String],
                    data: Option[String]): Future[Unit]
  def setImplementations(fs: FileSystem, path: String, file: Option[String], directory: Option[String]): Future[Unit]
  def showAllocators(fs: FileSystem, path: String): Future[String]
  def showImplementations(fs: FileSystem, path: String): Future[String]
```

- [ ] **Step 1: Write the failing `MainSuite` tests.** The commands are `serve, create, list, set-allocator, set-implementation, show-allocator, show-implementation`. Each option reaches its field. `set-allocator` and `set-implementation` without an option do not parse. The help of `set-allocator` contains `none`.

- [ ] **Step 2: Write the failing `SettingsCommandsSuite`.**

```scala
"an allocator is named by the name or UUID of a pool or group"
"a name that a pool and a group share is refused, and either UUID works"     // message: contains "UUID"
"an unknown name or UUID is refused"
"none removes a setting, even if an allocator is named none"    // a group named "none", still settable by its UUID
"a path may end in a slash, and / is the root"
"a path is refused if it is relative, or has . or .., a missing component or a file in the middle"
"settings can only be set on a directory"                       // a file, and a symlink to a directory
"a refused option leaves the others unset"
"implementations are named simple or by UUID, and must be registered for the file type"
"show-allocator shows where each setting comes from"
"show-allocator of a file shows what the file uses"             // after the directory's settings have changed
"show-implementation shows a directory's settings and a file's implementation"
```

The exact output, with columns padded to their longest value and separated by two spaces, for settings on `/foo/bar` and `/`:

```
Inode:      pool   nvme         <uuid>  set on /foo/bar
Directory:  pool   nvme         <uuid>  set on /foo/bar
Data:       group  archive-hdd  <uuid>  set on /
```

`filesystem default` replaces `set on ...` without a source. For a regular file the rows are `Inode:` (its object's pool), `Index:` and `Data:`, without the last column. For other types there is only `Inode:`. `show-implementation` prints `File:` and `Directory:` with the columns name (`simple`), UUID and source, or one `Implementation:` row without a source for anything but a directory. An unknown name is shown as `-`.

- [ ] **Step 3: Run them.** `timeout 300 sbt 'testOnly *amoebafs.cmdline*'`. Expected: compilation fails.

- [ ] **Step 4: Implement `SettingsCommands`.** Walk the path from the root with `Directory.lookup`, keeping the pointers passed, and name a setting's source by finding its inode number among them. If it is not there, a directory was moved meanwhile: fail with a message to try again. A UUID is a pool if `listStoragePools` has it, a group if `listAllocationGroups` does.

- [ ] **Step 5: Implement the commands in `Main`.**
  - They open the client as `run_amoebafs` does, with `StaticTypeRegistry.factories`, and report through `awaitAndReport`, with the messages that `run_amoebafs` gives for an unknown filesystem
  - Arguments are `<client-config-file> <filesystem-name> <path>`. Option texts follow the spec, and each allocator option's says: `Name or UUID of a storage pool or allocation group. "none" always removes the setting, so that the parent directory's applies; give an allocator named "none" by UUID`
  - `checkArgs` requires an option for the two set commands
  - `unconfirmedMessage`: `Could not confirm that all messages left this process. Running servers follow changed settings within a minute.`

- [ ] **Step 6: Run the tests of Step 3 and `*ProgramBoundarySuite`.** Expected: PASS.

- [ ] **Step 7: Document.** `Amoebafs.md`: a "Directory settings" section with the five settings, when each is taken, inheritance, the minute other servers may take, and the commands with one example. Remove "Customizing the AllocationGroups used for each directory" and its sub-items from its list of future features. Remove the item "Add optional inode, directory, and data object allocator UUIDs..." from `Todo.txt`, all of it, and keep the two items after it.

- [ ] **Step 8: Run everything.** `timeout 80 sbt test` once compiled. Expected: PASS.

- [ ] **Step 9: Commit.** `amoebafs: commands to set and show directory settings`

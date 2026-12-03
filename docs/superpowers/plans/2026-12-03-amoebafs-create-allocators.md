# AmoebaFS Create Allocators Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `amoebafs create` takes a storage pool or allocation group, and optional separate allocators for inodes, directories and data, which become the root directory's settings.

**Architecture:** `SimpleFileSystem.create` writes the three allocators into the root inode in its one transaction. `load` takes the allocator for task objects from the node allocator in the inode table's root. The filesystem-wide default allocator then goes away: allocators always come from a directory, and the root's cannot be removed.

**Tech Stack:** Scala 3, scopt, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-03-amoebafs-create-allocators-design.md`

## Global Constraints

- `<allocator>` holds the filesystem root object, task executor and task objects, and the inode table. The inode allocator holds the root directory's inode, the directory allocator its tree
- `--inode`, `--directory` and `--data` each default to `<allocator>`
- The data allocator is a pool, or a group with one fixed IDA. Otherwise nothing is created
- Creation stays one transaction and a single attempt. It claims the name before it allocates
- Nothing new is persisted, and `amoebafs.proto` does not change. Existing filesystems need not be readable
- The root directory always has all three allocator settings. They can be replaced but not removed. Its implementation settings can be removed
- `none` has no special meaning in `create`
- Node sizes: `FileSystem.NamespaceNodeSize`, or the limit of the tree's own allocator when smaller
- `amoebafs` may not use `server` or `vdisk` code, nor the `aspen` program (`ProgramBoundarySuite`)
- Scala 3 quiet syntax for new code, indented if/then/else, lines up to 120 characters
- Tests must be deterministic and fast. Commit on `main`
- Full test run: `timeout 80 sbt test` (longer only for a first compile)

## Review Focus

Each is pinned by a test in the task named.

- The group named has no pools yet: `create` fails at once with the group's name, and the filesystem's name stays free (Task 2)
- The group's pools differ, so the filesystem's own objects are spread over several: it still loads and works (Task 2)
- `set-allocator --inode nvme --data none /`: refused as a whole, and the inode allocator is unchanged (Task 3)
- `create` is repeated with a name already taken: a one-line error, and the first filesystem is untouched (Task 4)
- A typo in one of the optional allocators: a one-line error naming it, and the name stays free for the next attempt (Task 4)

## Files

| File (below `src/main/scala/org/aspen_ddp/aspen/amoebafs/`) | Change |
|---|---|
| `impl/simple/SimpleFile.scala` | Requires its data IDA |
| `impl/simple/SimpleFileSystem.scala` | `create`, `load`, constructor |
| `impl/simple/SimpleImplementations.scala` | `newTree` takes an allocator and no `FileSystem` |
| `impl/simple/SimpleDirectory.scala` | Refuses to remove an allocator from the root |
| `FileSystem.scala`, `DirectorySettings.scala`, `Inode.scala` | No default allocator; helpers usable without a filesystem |
| `error/RootNeedsAllocator.scala` | New |
| `cmdline/CreateCommand.scala` | New: what `create` does, without the printing |
| `cmdline/SettingsCommands.scala`, `cmdline/Main.scala`, `cmdline/AmoebafsArgs.scala` | Options, resolution, messages |

Tests are in the same packages below `src/test/scala/`.

---

### Task 1: A SimpleFile is always given its data IDA

A refactoring: no behavior changes, so the existing suites are its tests.

**Files:**
- Modify: `impl/simple/SimpleFile.scala`, `impl/simple/SimpleImplementations.scala`, `impl/simple/SimpleFileSystem.scala`
- Test: every suite that constructs a `SimpleFile`, a subclass of it, or a `SimpleFileSystem`

**Interfaces:**
- Produces:
  - `class SimpleFile(pointer: FilePointer, cachedInodeRevision: ObjectRevision, initialInode: FileInode, fs: FileSystem, dataIDA: IDA, osegmentSize: Option[Int] = None, opageSize: Option[Int] = None)`
  - `class SimpleFileSystem(aclient, fsRoot, defaultAllocator, executor, writeBufferSize, contentCacheBytes, settingsTicker)`: as today without `ida`

- [ ] **Step 1: Change both constructors as above.** Remove `odataIDA`, its `require`, the `asInstanceOf[SimpleFileSystem].ida` fallback, and `SimpleFileSystem.ida`. `RegularFile.load` passes the IDA it has from `fs.dataIDA`
- [ ] **Step 2: Adapt the tests.** Find them with `grep -rnE "(new|extends) SimpleFile(System)?\(" src/test`. Pass `net.ida` where a file had no IDA, as its data is in the test network's pool. Classes declared in companion objects (`GatedFile`, `OtherFile`, and those in `SimpleFileContentSuite` and `SharedFileSuite`) have no `net`: give them a `dataIDA: IDA` parameter, which `FileImplementation.load` overrides fill from `fs.dataIDA(inode.dataAllocator)`. Delete the test "a file object for another data allocator needs its IDA" in `FileDataAllocatorSuite`, which the compiler now ensures
- [ ] **Step 3: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass
- [ ] **Step 4: Commit** `amoebafs: a file object always gets the IDA of its data`

---

### Task 2: Create a filesystem on any allocators

**Files:**
- Modify: `impl/simple/SimpleFileSystem.scala`, `impl/simple/SimpleImplementations.scala`, `FileSystem.scala`, `Inode.scala`
- Test: `impl/simple/CreationSettingsSuite.scala`; expectations in `impl/simple/DirectorySettingsSuite.scala` and `cmdline/SettingsCommandsSuite.scala`

**Interfaces:**
- Consumes: the constructors of Task 1
- Produces:
  - `SimpleFileSystem.create(client: AspenClient, allocator: ObjectAllocator, fsName: String, inodeAllocator: Option[ObjectAllocator] = None, directoryAllocator: Option[ObjectAllocator] = None, dataAllocator: Option[ObjectAllocator] = None): Future[(UUID, KeyValueObjectPointer)]`. None means `allocator`. Fails with `UnsuitableDataAllocator`
  - `SimpleFileSystem.bootstrap` keeps its signature
  - In `object FileSystem`: `private[amoebafs] def allocator(client: AspenClient, id: ObjectAllocatorId): Future[ObjectAllocator]` (fails with `UnknownAllocator`) and `private[amoebafs] def fixedIDA(allocator: ObjectAllocator): IDA` (throws `UnsuitableDataAllocator`). The trait's `allocator` and `dataIDA` use them
  - `SimpleImplementations.newTree(client: AspenClient, allocator: ObjectAllocator, ordering: KeyOrdering, preferredNodeSize: Int): Root`
  - `DirectoryInode.init` gets a last parameter `settings: DirectorySettings = DirectorySettings()`
  - `SimpleFileSystem.InodeTableRootKey` becomes `private[simple]`

- [ ] **Step 1: Write the failing tests** in `CreationSettingsSuite`, whose helpers they use:

```scala
  private def allocator(id: PoolId): Future[ObjectAllocator] = client.getAllocator(PoolObjectAllocatorId(id))

  /** The pools of the filesystem's root object, its task executor and the inode table's root node */
  private def ownPools(fsRoot: KeyValueObjectPointer): Future[Set[PoolId]] =
    client.read(fsRoot).map: kvos =>
      val executor = KeyValueObjectPointer(kvos.contents(SimpleFileSystem.TaskExecutorRootKey).value.bytes)
      val table = Root(client, kvos.contents(SimpleFileSystem.InodeTableRootKey).value.bytes)
      Set(fsRoot.poolId, executor.poolId, table.orootObject.get.poolId)

  for (inode, directory, data) <- List((false, false, false), (true, false, false), (false, true, false),
                                       (false, false, true), (true, true, true)) do
    atest(s"a filesystem is created with its own allocators: inode $inode, directory $directory, data $data"):
      for
        main <- servedPool("main")
        i <- servedPool("i")
        d <- servedPool("d")
        c <- servedPool("c")
        mainAllocator <- allocator(main)
        List(ia, da, ca) <- Future.traverse(List(i, d, c))(allocator)
        (_, fsRoot) <- SimpleFileSystem.create(client, mainAllocator, "test-fs", Option.when(inode)(ia),
          Option.when(directory)(da), Option.when(data)(ca))
        _ <- waitForTransactionsToComplete()
        own <- ownPools(fsRoot)
        f <- SimpleFileSystem.load(client, "test-fs")
        _ = fs = f
        root <- f.loadRoot()
        (rootInode, _) <- root.getInode()
        file <- mkfile(root, "file")
        sub <- mkdir(root, "sub")
        _ <- mkfile(sub, "entry")
        _ <- write(file, 0, bytes(100))
        trees <- Future.traverse(List(root, sub, file))(x => treePool(x.pointer))
        segments <- segmentPools(file)
      yield
        val inodePool = if inode then i else main
        val directoryPool = if directory then d else main
        val dataPool = if data then c else main
        own should be (Set(main))
        rootInode.settings should be (DirectorySettings(pool(inodePool), pool(directoryPool), pool(dataPool)))
        List(root, file, sub).map(_.pointer.pointer.poolId).toSet should be (Set(inodePool))
        trees.toSet should be (Set(directoryPool))
        segments should be (Set(dataPool))
```

  And three more, in the same style:
  - `"a filesystem on a group of two pools is written, loaded again, read and deleted from"`: `servedPool("a")` and `servedPool("b")` are added to a group made with `ida = Some(net.ida)`, whose allocator alone is given to `create`. Creates 20 files in the root and writes 100 bytes to each. A second `SimpleFileSystem.load` then finds all 20 names, reads the same content back, and deletes one with `root.delete(name).flatten`. Asserts that each of the root's three settings is the group, that `ownPools` and all inodes' pools are within `Set(a, b)`, that the deleted file's segment is gone (`client.readOptional` yields None), and that the task objects listed in the executor object (its values are `KeyValueObjectPointer`s) are non-empty and within `Set(a, b)`
  - `"a group without a fixed IDA needs another allocator for data"`: a group with `idaPolicy = IDAPolicy.AllowAll` holding one pool. `create` with it alone fails with `UnsuitableDataAllocator(groupId)`, after which `client.listRegisteredIds(FileSystem.RegistryNamespace)` is empty. With `dataAllocator` set to a pool, the same name works, and a file can be written and read back
  - `"a filesystem cannot be created on an empty group"`: a group with `ida = Some(net.ida)` and no members. Fails with an `AllocationError` whose message includes the group's name, and no name is registered

- [ ] **Step 2: Run** `sbt 'testOnly *CreationSettingsSuite'`. Expected: does not compile, as `create` lacks the parameters
- [ ] **Step 3: Implement `create`.** Before the transaction, check `fixedIDA` of the data allocator, as a failed future and not an exception. In it, in this order: claim the name, allocate the task executor, allocate the root directory's inode from the inode allocator with the settings and a `newTree` on the directory allocator, make the inode table with `Root.create` (which checks the node size and allocates the first node) from a `NodeAllocator` with the one tier `allocator.allocatorId`, allocate the filesystem root object, register it. The getStoragePool call for the task root goes away
- [ ] **Step 4: Implement `load`.** The allocator is `FileSystem.allocator(client, id)`, where `id` is that of the first tier of the decoded inode table root's `nodeAllocator`. It must not be a bare `client.getAllocator`: `Main.loadErrorMessage` takes its `NoSuchElementException` for a filesystem that does not exist
- [ ] **Step 5: Update the expectations that change**, as the root now has settings of its own: in `DirectorySettingsSuite` every `(defaultPool, None)` becomes `(defaultPool, Some(1L))`. In `SettingsCommandsSuite`, "a path may end in a slash" expects all three allocators for the root, and "show-allocator shows where each setting comes from" expects `set on /` in `default`
- [ ] **Step 6: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass
- [ ] **Step 7: Commit** `amoebafs: create filesystems on any allocators, which the root directory sets`

---

### Task 3: The root's settings are the only default allocators

**Files:**
- Create: `error/RootNeedsAllocator.scala`
- Modify: `FileSystem.scala`, `DirectorySettings.scala`, `impl/simple/SimpleFileSystem.scala`, `impl/simple/SimpleDirectory.scala`, `cmdline/SettingsCommands.scala`, `cmdline/Main.scala` (help of `set-allocator`)
- Test: `DirectorySettingsCacheSuite.scala`, `impl/simple/DirectorySettingsSuite.scala`, `impl/simple/CreationSettingsSuite.scala`, `cmdline/SettingsCommandsSuite.scala`, `cmdline/MainSuite.scala`, and the users of what goes away

**Interfaces:**
- Consumes: root inodes with all three allocators (Task 2)
- Produces:
  - `case class RootNeedsAllocator() extends FSError("The root directory needs all its allocators, as it has no parent to take one from")`
  - `SettingsChange.removesAllocator: Boolean`: whether one of the three allocators is `Some(None)`
  - `EffectiveSettings(chain: List[(DirectoryPointer, DirectorySettings)])`: throws `CorruptedInode` with the number of the chain's last directory if nothing in the chain sets an allocator
  - `class SimpleFileSystem(aclient, fsRoot, executor, writeBufferSize, contentCacheBytes, settingsTicker)`
  - Gone: `FileSystem.defaultAllocatorId`, and the constructor's `defaultAllocator`

- [ ] **Step 1: Write the failing tests**
  - `DirectorySettingsCacheSuite`: drop the `pool(0)` arguments. Replace "without any setting ..." by two tests. `"without an implementation setting the Simple implementations apply, with no source"`: the root sets three allocators, which have the source `Some(root)`, and the implementations have `None`. `"a root without one of the allocators is corrupted"`: for each of the three missing in turn, `the [CorruptedInode] thrownBy EffectiveSettings(f.chain(dirC))` has `inodeNumber` equal to `root.number`
  - `DirectorySettingsSuite`, `"an allocator of the root can be replaced but not removed"`:

```scala
    for
      (_, root, a, _) <- directories()
      before <- storedInode(root)
      errs <- Future.traverse(List(
        SettingsChange(inodeAllocator = Some(None)),
        SettingsChange(directoryAllocator = Some(None)),
        SettingsChange(dataAllocator = Some(None)),
        inodesToMetadataPool.copy(dataAllocator = Some(None))))(root.changeSettings(_).failed)
      refused <- storedInode(root)
      _ <- root.changeSettings(inodesToMetadataPool)
      _ <- root.changeSettings(SettingsChange(fileImplementation = Some(None), directoryImplementation = Some(None)))
      replaced <- storedInode(root)
      _ <- a.changeSettings(SettingsChange(Some(None), Some(None), Some(None)))
    yield
      errs.toSet should be (Set(RootNeedsAllocator()))
      refused.settings should be (before.settings)
      refused.ctime should be (before.ctime)
      replaced.settings should be (before.settings.copy(inodeAllocator = Some(metadataPool)))
```

  - `CreationSettingsSuite`, `"creations fail if the root lacks an allocator"`: `storeSettings(root, DirectorySettings())`, then `mkfile` and `mkdir` in the root fail with a `CorruptedInode` whose `inodeNumber` is 1
  - `SettingsCommandsSuite`, `"none is refused for the allocators of /"`: `refusal(setAllocators(fs, "/", Some(metadataPoolName), None, Some("none")))` includes `"'none'"` and `"another allocator"`, and `settings()` is unchanged. `setImplementations(fs, "/", Some("none"), None)` succeeds
  - `MainSuite`: the help of `set-allocator` also includes `"cannot be removed from /"`
- [ ] **Step 2: Run** `sbt 'testOnly *DirectorySettings* *CreationSettingsSuite *SettingsCommandsSuite *MainSuite'`. Expected: does not compile
- [ ] **Step 3: Implement.** `SimpleDirectory.changeSettings` fails with `RootNeedsAllocator` if `change.removesAllocator` and its inode's `oparent` is None, before `requireUsable` and before it queues anything. `setAllocators` turns that into the ConfigError `"The allocators of / cannot be removed with 'none', as it has no parent directory. Give another allocator instead"`. The help text of the `set-allocator` options ends with `"Allocators cannot be removed from /"`
- [ ] **Step 4: Remove the default allocator** as listed above, and adapt the comments that speak of it (`Setting.source`, `effectiveSettings`, `ContentTrees` if it does). Tests that used `fs.defaultAllocatorId` use `PoolObjectAllocatorId(radicle.poolId)`, or `PoolObjectAllocatorId(parent.pointer.poolId)` in `FileImplementationSuite`'s companion object. Find the rest with `grep -rn "defaultAllocator\|new SimpleFileSystem(" src`
- [ ] **Step 5: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass, and the grep finds no `defaultAllocator` in `amoebafs`
- [ ] **Step 6: Commit** `amoebafs: the root directory always has its allocators, with no default behind them`

---

### Task 4: The create command, and documentation

**Files:**
- Create: `cmdline/CreateCommand.scala`, and its test `cmdline/CreateCommandSuite.scala`
- Modify: `cmdline/AmoebafsArgs.scala`, `cmdline/Main.scala`, `cmdline/SettingsCommands.scala`, `Amoebafs.md`, `README.md`, `Todo.txt`
- Test: `cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: `SimpleFileSystem.create` (Task 2)
- Produces:
  - `SettingsCommands.allocatorId(client: AspenClient, nameOrUUID: String): Future[ObjectAllocatorId]`: the resolution now inside `allocatorChange`, which handles only absence and `none` itself
  - `CreateCommand.create(client: AspenClient, fsName: String, allocator: String, inode: Option[String], directory: Option[String], data: Option[String]): Future[UUID]`. What the user got wrong fails with a one-line `ConfigError`
  - `AmoebafsArgs.allocator: String` replaces `poolName`. The options reuse `inodeAllocator`, `directoryAllocator` and `dataAllocator`

- [ ] **Step 1: Write the failing tests**
  - `MainSuite`: replace "create takes a filesystem name and a pool name" by `"create takes a filesystem name, an allocator, and optional ones for inodes, directories and data"`. `create myfs fast` parses to `allocator == "fast"` and three `None`s. `create --inode i --directory d --data c myfs fast` parses to `Some("i")`, `Some("d")`, `Some("c")`. `create myfs` does not parse
  - `CreateCommandSuite extends FilesSystemTestSuite`. Each test loads the result and compares the root inode's `settings`:
    - `"allocators are given by name or UUID, and default to the filesystem's"`: pools `a` and `b`; `create(client, "one", "a", None, None, None)` gives `a` three times; `create(client, "two", a.uuid.toString, Some("b"), None, Some(b.uuid.toString))` gives `b, a, b`
    - `"an allocator named none is an ordinary one"`: a pool named `none`, given as both the filesystem's allocator and `--data`
    - `"what cannot be used is refused, and the name stays free"`: with an `AllowAll` group `any` and a pool `a`, these fail with a `ConfigError` whose one-line message includes the text given, and afterwards no filesystem name is registered:

| allocator, inode, directory, data | Message includes |
|---|---|
| `no-such`, -, -, - | `'no-such'` |
| `a`, `typo-i`, -, - | `'typo-i'` |
| `a`, -, `typo-d`, - | `'typo-d'` |
| `a`, -, -, `typo-c` | `'typo-c'` |
| `any`, -, -, - | `'any'` and `--data` |
| `a`, -, -, `any` | `'any'` and `no fixed IDA` |

    - `"a name already taken is refused"`: the message is `A filesystem named 'one' already exists`, and the registered UUID is still the first one's
- [ ] **Step 2: Run** `sbt 'testOnly *CreateCommandSuite *amoebafs*MainSuite'`. Expected: does not compile
- [ ] **Step 3: Implement `CreateCommand.create`.** Resolves all given allocators, gets each with `client.getAllocator`, and calls `SimpleFileSystem.create`. Translates `KeyAlreadyExists` as above, and `UnsuitableDataAllocator` to `"Allocation group '<name>' cannot hold file data, as it has no fixed IDA"`, followed by `". Name another allocator for it with --data"` if `data` is None
- [ ] **Step 4: Change `Main`.** `create_filesystem` calls it, prints `Error: <message>` for any failure, and keeps its output on success. The argument is `<allocator>`, `"Name or UUID of the storage pool or allocation group for the inode table, and for everything that no option below places elsewhere"`. The options are `--inode` (`"Inodes"`), `--directory` (`"Trees of directories, and index trees of files"`) and `--data` (`"Content of files"`), each followed by `". Default: <allocator>. Can be changed later with set-allocator"`
- [ ] **Step 5: Run** the command of Step 2. Expected: all pass
- [ ] **Step 6: Documentation**
  - `Amoebafs.md`, "Directory settings": `create` sets the root directory's allocators, with an example using a group and `--data`. The root's can be replaced but not removed. What is always in the filesystem's allocator (inode table and tasks). Replace every mention of the filesystem's pool. A filesystem on a group uses the slower reads everywhere, which the last bullet of the list should say
  - `README.md`: the example command stays. The text before it says that a pool or allocation group is given
  - `Todo.txt`: remove the item "Update the amoebafs create command ..." with everything below it
- [ ] **Step 7: Run** `timeout 80 sbt test`. Expected: all pass
- [ ] **Step 8: Commit** `amoebafs: create takes any allocator, and others for inodes, directories and data`

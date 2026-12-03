# AmoebaFS Ordinary Reads Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** AmoebaFS reads no longer wait for other servers' undecided transactions, except three rare reads that protect stored data.

**Architecture:** Reading an inode at revision R proves that R committed. `FileSystem.readInode` records that in the client's transaction status cache, and ordinary reads already re-read stores that hold a lock of a known-committed transaction. Settled reads then go from inodes, the inode table, directories and file reads. Files keep a settled index tree for writes and truncates only.

**Tech Stack:** Scala 3, sbt, ScalaTest

**Spec:** `docs/superpowers/specs/2026-12-03-amoebafs-ordinary-reads-design.md`

## Global Constraints

- Settled reads stay in exactly these places: the segment a truncate shortens; the index lookup of a segment, for a write or truncate, that is not cached from such a lookup or this object's own write; the inode, after an object was found missing or broken
- No special handling of files or directories whose tree is in the inode's pool
- No extra reads or messages on the normal path, and nothing new persisted
- `client/` and its readers change only by the test hook of Task 1
- Scala 3 quiet syntax, indented if/then/else, lines up to 120 characters
- Work on `main` directly. Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
- Tests must not be flaky: poll for a state, never sleep for a fixed time and assume it
- Paths below are relative to `src/{main,test}/scala/org/aspen_ddp/aspen/`

## Review Focus

- A server that writes and then reads its own file, directory or new inode at once: it sees its own change, as its commits are in the status cache. All suites of `amoebafs`, once they use a status cache (Task 1)
- A write to a segment that a read found after another server cut it off: not lost. Task 4, "a write does not use a segment that a read found in a stale index"
- A listing, lookup or load in a directory another server is changing, with the outcome stuck: answers at once. Tasks 2 and 3
- A truncate of a file whose last write is not applied in the data pool: leaves no old bytes. Existing test in `FileDataAllocatorSuite`, adapted in Task 2
- A truncate, then an extension, through one server: zeros, though reads now have a tree cache of their own. Existing test in `SeparatePoolTreeSuite`, "a truncated and extended file reads zeros where its old segments were"

---

### Task 1: An inode read proves its transaction committed

**Files:**
- Modify: `amoebafs/FileSystem.scala` (`readInode`), `client/TransactionStatusCache.scala`
- Test: `amoebafs/impl/simple/FilesSystemTestSuite.scala`, `amoebafs/impl/simple/FileSystemRegistrationSuite.scala`, `amoebafs/impl/simple/SeparatePoolTreeSuite.scala`

**Interfaces:**
- Produces:
  - `TransactionStatusCache.forgetForTest(): Unit`, `private[aspen]`: drops every entry
  - In `FilesSystemTestSuite`:
    - `def refreshUntil(file: BaseFile)(seen: => Boolean): Future[Unit]`: refreshes until `seen`, 1 ms apart through `client.after`, and fails after 10 seconds
    - `acknowledgedOnly` as today, but this client forgets all outcomes once `change` completes, as all test servers share it: `client.txStatusCache.forgetForTest()`
    - `def undecided(change: => Future[Unit]): Future[() => Unit]`: like `acknowledgedOnly`, also forgetting, but holds every `TxAcceptResponse`, `TxResolved` and `TxFinalized` to every store. So no store, not even the leader, applies `change` until the release

- [ ] **Step 1: Give the test clients a status cache, as production has.** `FilesSystemTestSuite` and `FileSystemRegistrationSuite` override `testHostOptions` with `super.testHostOptions.copy(clientStatusCache = true)`. Check with `grep -rn testHostOptions src/test/scala/org/aspen_ddp/aspen/amoebafs` that no subclass undoes it. Add the helpers above
- [ ] **Step 2: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass. The settled reads are still there
- [ ] **Step 3: Write the failing test** in `SeparatePoolTreeSuite`. It reads the tree with the plain client, as everything will later:

```scala
  atest("an ordinary read shows what an inode seen before it proves committed"):
    for
      (_, local, foreign) <- sharedDirectory()
      before = local.asInstanceOf[SimpleDirectory].revision
      (unproven, proven) <- whileUnapplied(createFile(foreign, "new")):
        val tree = new TieredKeyValueList(client, new SimpleDirectoryRootManager(client, local.pointer.pointer))
        val key = DirectoryKey.entryKey("new")
        for
          unproven <- tree.get(key)
          _ <- refreshUntil(local)(local.asInstanceOf[SimpleDirectory].revision != before)
          proven <- tree.get(key)
        yield
          (unproven, proven)
    yield
      unproven should be (None)
      proven should not be empty
```

  `unproven` guards against a test that proves nothing. If it finds the entry, a store of `TreePool` applied the change as its leader: fix the helper, not the assertion. The 100 ms timer must not decide the test: `unproven` is read first, long before it. If that proves unreliable under load, release after `unproven` is read instead
- [ ] **Step 4: Run** `sbt 'testOnly *SeparatePoolTreeSuite -- -z "proves committed"'`. Expected: FAIL, `proven` is None
- [ ] **Step 5: Implement.** In `readInode(iptr, settled)`, for every object read, before decoding it: `client.txStatusCache.transactionCommitted(TransactionId(dos.revision.lastUpdateTxUUID))`. Its scaladoc says why: stores apply only committed transactions, every change of a directory's entries or a file's content writes the inode too, and so later ordinary reads of those objects, in any pool, wait for this transaction and show it. Also name the accepted gap: an earlier change that the content's stores have not applied either can be missed
- [ ] **Step 6: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass
- [ ] **Step 7: Commit** `amoebafs: reading an inode records that its transaction committed`

---

### Task 2: Ordinary reads of inodes and the inode table

**Files:**
- Modify: `amoebafs/FileSystem.scala` (`doLoad`, `effectiveSettings`, `readInode` scaladoc), `amoebafs/Directory.scala` (`lookup`, `refreshSettled`, `changingEntries`, `prepareRequireNotAncestor`), `amoebafs/impl/simple/SimpleBaseFile.scala` (`refresh`), `amoebafs/impl/simple/SimpleDirectory.scala` (`changing`), `amoebafs/impl/simple/SimpleFile.scala` (`read`), `amoebafs/impl/simple/SimpleInodeTable.scala`, `amoebafs/impl/simple/SimpleFileSystem.scala`, `amoebafs/cmdline/SettingsCommands.scala`, `amoebafs/nfs/AmoebaNFS.scala` (comments)
- Test: `amoebafs/impl/simple/SharedFileSuite.scala`, `SeparatePoolTreeSuite.scala`, `FileDataAllocatorSuite.scala`

**Interfaces:**
- Consumes: `refreshUntil`, `undecided`, `acknowledgedOnly` of Task 1
- Produces:
  - `SimpleBaseFile.refresh(): Future[Unit]` is ordinary. `protected def refresh(settled: Boolean): Future[Unit]` replaces `refresh(alwaysSettled)`
  - `class SimpleInodeTable(val fs: FileSystem, val root: RootManager)`
  - `readInode(iptr, settled)` keeps its signature

- [ ] **Step 1: Write the failing test** in `SharedFileSuite`, in place of "Refreshes and loads see a change another server acknowledged before the stores applied it":

```scala
  atest("Refreshes, loads and lookups do not wait for another server's undecided change"):
    for
      (f, fptr) <- newFile()
      root <- f.loadRoot()
      live <- f.loadFile(fptr)
      other <- SimpleFileSystem.load(client, "test-fs")
      otherRoot <- other.loadRoot()
      foreign <- foreignFile(f, fptr)
      _ <- waitForTransactionsToComplete()
      release <- undecided:
        foreign.setUID(42).flatMap(_ => otherRoot.createFile("new", mode = 0, uid = 1, gid = 2)).map(_ => ())
      second <- SimpleFileSystem.load(client, "test-fs")
      reads = Future.sequence(List(live.refresh(), second.loadFile(fptr), root.refresh(), root.lookup("absent"),
        f.lookup(fptr.number), f.effectiveSettings(root.pointer)))
      answered <- Future.firstCompletedOf(List(reads.map(_ => true), client.after(10.seconds).map(_ => false)))
      _ = release()
      _ <- refreshUntil(live)(live.uid == 42)
    yield
      answered should be (true)
```

  `release()` must come after the reads have been answered, not on a timer. A settled read would wait for it forever, so the 10 seconds only bound a failure
- [ ] **Step 2: Run** `sbt 'testOnly *SharedFileSuite -- -z "undecided change"'`. Expected: FAIL after 10 seconds, `false was not equal to true`
- [ ] **Step 3: Implement**
  - `doLoad`, `effectiveSettings` and both reads in `SettingsCommands`: `readInode(pointer)`
  - `SimpleBaseFile`: `refresh()` is `refresh(settled = false)`. `refreshSettled`, `unsettledRefreshes`, `settledRefreshes` and `changing` go, also from `SimpleDirectory`. `refreshForRetry` passes `settled = isUnreadableObject(foo)`, and `SimpleFile.read`'s recovery `settled = true`. The repeat after a raced change keeps `settled`
  - `Directory`: `refreshSettled` and `changingEntries` go. `lookup` of a name is `getEntry(name)` followed by `fs.sawPointer`
  - `prepareRequireNotAncestor`: one walk with `readInode(dptr)`. No `recoverWith`. Its scaladoc says that another server's move that is not applied yet can make it refuse wrongly, for a moment
  - `SimpleInodeTable`: `lookup` uses `table`. `SimpleFileSystem.inodeTable` passes one root manager
  - `SimpleDirectory.goneAsInvalidInode` keeps its settled read
  - Adapt scaladoc that promises more than now holds. Find it with `grep -rnE -i "settled|every change|acknowledged|other servers' changes" src/main/scala/org/aspen_ddp/aspen/amoebafs`. A refresh can miss another server's change until the stores have applied it. A change made by this server is always seen
- [ ] **Step 4: Adapt the other tests**
  - `SharedFileSuite`: delete "A directory can be moved into one that another server moved out of it before the stores applied that", `findUnapplied`, `findInChangingDirectory`, the three tests using them, and "A lookup of a name that does not exist reads the directory's inode again only if its refresh was not settled"
  - `SeparatePoolTreeSuite`: delete "a directory can be moved into one whose former parent another server has just deleted"
  - Tests that act on another server's change once this one's inode shows it must now first wait for that, as the inode's stores may be a moment behind the acknowledgement. In the `act` of `whileUnapplied` with the default pool, begin with `refreshUntil(...)`: the directory's `revision` differs from before the change, or the file's `size` is the new one. `FileDataAllocatorSuite`'s truncate test replaces `file.refresh()` with `refreshUntil(file)(file.inode.size == 500)`. Those that hold back the inode's own pool (`pool = radicle.poolId`) stay as they are: they test the settled re-read after a missing object
- [ ] **Step 5: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass
- [ ] **Step 6: Commit** `amoebafs: ordinary reads of inodes and the inode table`

---

### Task 3: One tree for each directory

**Files:**
- Modify: `amoebafs/impl/simple/SimpleDirectory.scala`
- Test: `amoebafs/impl/simple/SeparatePoolTreeSuite.scala`

**Interfaces:**
- Consumes: `undecided`, `refreshUntil`
- Produces: `SimpleDirectory.tree: TieredKeyValueList` is used for everything. It stays a `def` that tests override, over one tree with one cache for the object's life. `SimpleDirectory.trees` goes. `SimpleDirectoryRootManager` keeps its `readWith`, which `SimpleRootManagerReadSuite` uses

- [ ] **Step 1: Write the failing test**

```scala
  atest("a listing and a lookup do not wait for another server's undecided change"):
    for
      (_, local, foreign) <- sharedDirectory()
      _ <- waitForTransactionsToComplete()
      release <- undecided(createFile(foreign, "new").map(_ => ()))
      reads = local.getContents().zip(local.lookup("old"))
      answered <- Future.firstCompletedOf(List(reads.map(Some(_)), client.after(10.seconds).map(_ => None)))
      _ = release()
      _ <- reads
    yield
      answered.map((listed, found) => (listed.map(_.name), found.isDefined)) should be (Some((List("old"), true)))
```

- [ ] **Step 2: Run** `sbt 'testOnly *SeparatePoolTreeSuite -- -z "undecided change"'`. Expected: FAIL, None
- [ ] **Step 3: Implement.** Replace `lookupTree` by `tree` throughout. `separateLookups`, `requireNotEmpty`, `requireAbsent` and `StaleRead` go. `prepareRequireEmpty` is `goneAsInvalidInode(tree.prepareRequireEmpty())`. In `prepareDelete`, an entry the delete does not find fails with `DirectoryEntryDoesNotExist(pointer, name)`. If `Directory.retrying`'s or another comment names `StaleRead`, adapt it
- [ ] **Step 4: Adapt the tests.** Delete "a delete that reads the tree from before the entry's creation is made again". Keep "a delete of an entry gone since it was looked up fails"
- [ ] **Step 5: Run** `sbt 'testOnly *amoebafs*'`. Expected: all pass, including the five tests of another server's entries in `SeparatePoolTreeSuite`, which now rest on Task 1 alone
- [ ] **Step 6: Commit** `amoebafs: directories use one tree with ordinary reads`

---

### Task 4: Ordinary reads of file content

**Files:**
- Modify: `amoebafs/impl/simple/ContentTrees.scala`, `amoebafs/impl/simple/SimpleFileContent.scala`, `Amoebafs.md` and `Todo.txt` (repository root), `client/tkvl/CLAUDE.md` if its remark on `ContentTrees` no longer fits
- Test: `amoebafs/impl/simple/SeparatePoolTreeSuite.scala`

**Interfaces:**
- Consumes: `acknowledgedOnly`, `undecided`, `refreshUntil`
- Produces:
  - `class ContentTrees(client: AspenClient, rootManager: (TierCache, Option[ObjectReader]) => RootManager)` with
    - `val reads`: `TierCache.default()`, reader None. For content shown to a caller
    - `val lookups`: its own `TierCache.default()`, reader `Some(client.settledReader)`. For the segment a write or truncate changes
    - `val writes`: `NoCache`, reader None. For staging changes
    - `def generation: Long`: that of `reads`' cache
    - `def clear(): Unit` and `def suspendLookupsUntil(f: Future[?]): Unit`: the caches of `reads` and `lookups`
  - `SimpleFileContent.Segment(pointer: DataObjectPointer, stored: Option[(ObjectRevision, Int)], forChanges: Boolean)`
  - `private def findSegment(segmentOffset: Long, forChange: Boolean): Future[Option[Segment]]`

- [ ] **Step 1: Write the tests**

```scala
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
      answered <- Future.firstCompletedOf(List(read.map(Some(_)), client.after(10.seconds).map(_ => None)))
      _ = release()
      _ <- read
    yield
      answered.map(_.toList) should be (Some(data(SegmentSize, 1).toList))

  // The extension is all the inode shows, so the read can miss the truncate before it. That is the accepted gap
  atest("a write does not use a segment that a read found in a stale index"):
    val size = 30 * SegmentSize
    val offset = 20 * SegmentSize
    for
      foreign <- indexedFile(size)
      local <- loadFile(fs, foreign.pointer)
      before = local.revision
      _ <- waitForTransactionsToComplete()
      release <- acknowledgedOnly(
        foreign.truncate(SegmentSize).flatMap(_ => foreign.truncate(size)).map(_ => ()), _.poolId == TreePool)
      _ <- refreshUntil(local)(local.revision == foreign.revision)
      stale <- local.read(offset, SegmentSize)
      _ = release()
      _ <- waitForTransactionsToComplete()
      _ <- local.write(offset, List(DataBuffer(data(2, 2))))
      _ <- refreshUntil(foreign)(foreign.revision == local.revision)
      content <- foreign.debugReadFully()
    yield
      local.revision should not be before
      stale.map(_.getByteArray.toList) should be (Some(data(SegmentSize, 1).toList))
      content.toList should be ((data(SegmentSize, 1) ++ data(offset - SegmentSize, 0) ++ data(2, 2) ++
        data(size - offset - 2, 0)).toList)
```

  `stale` guards against a test that proves nothing. If it reads zeros, `TreePool` applied the truncate, or this client knows its outcome: fix the setup, not the assertion
- [ ] **Step 2: Run** `sbt 'testOnly *SeparatePoolTreeSuite'`. Expected: the first new test FAILS with None. The second fails too: its read waits for the release that follows it. Stop it after 80 seconds
- [ ] **Step 3: Switch the reads only.** `ContentTrees` as above. `together`, `inInodesPool`, `everSplit` and the companion object go. `fetchPages` reads segments with `fs.client`, and `findSegment` without `forChange` uses `trees.reads`. Writes and truncates still take any cached segment
- [ ] **Step 4: Run** `sbt 'testOnly *SeparatePoolTreeSuite -- -z "stale index"'`. Expected: FAIL on `content`, zeros where the write of 2s should be. This shows the test catches the lost write
- [ ] **Step 5: Implement the rest.** A segment `forChange` comes from the cache only if its `forChanges` is true, and otherwise from `trees.lookups`, which caches it with `forChanges = true`. A lookup for a read caches it with `forChanges = false`. What this object's own write stores has `forChanges = true`. `write` and `truncate` pass `forChange = true`, `fetchPages` false. `truncate.shorten` keeps its settled reads. The scaladoc of `Segment` says why: a segment found by an ordinary lookup may have been cut off but not yet deleted, and a write would commit to it and be lost
- [ ] **Step 6: Adapt the other tests.** Delete "a tree in its inode's pool is read with ordinary reads" and the imports only it uses
- [ ] **Step 7: Documentation**
  - `Amoebafs.md`: delete the item that begins "Lookups in the tree of a directory or file use slower reads". Add to the paragraph after the list: "Servers do not wait for each other: a change made through one can take a moment to show on others."
  - Scaladoc of `ContentTrees` and the class comment of `SimpleFileContent`, whose "never older than the file's cached inode" now has the accepted gap
  - `Todo.txt`: delete the item, keeping the heading
- [ ] **Step 8: Check that only the allowed settled reads remain.** `grep -rnE "settledReader|settled = true" src/main/scala/org/aspen_ddp/aspen/amoebafs`. Expected: `FileSystem.readInode`'s choice of reader, `goneAsInvalidInode`, `SimpleFile.read`'s recovery, `ContentTrees.lookups`, and the two in `truncate.shorten`. (`refreshForRetry` passes a condition)
- [ ] **Step 9: Run everything.** `sbt 'testOnly *amoebafs*'` five times, then once with all CPUs busy, to find flaky tests. Then `sbt test`. Expected: all pass. A full run of 80 seconds or more means a hang
- [ ] **Step 10: Commit** `amoebafs: ordinary reads of file content`

# AmoebaFS Inode Protobuf Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Encode every AmoebaFS inode object as one Protocol Buffers message defined by AmoebaFS.

**Architecture:** A new `amoebafs.proto` defines `Inode`: common fields and a `oneof` of per-type content. The Scala `Inode` classes stay and convert to and from the message only in `toArray` and `Inode.apply`.

**Tech Stack:** Scala 3.7, ScalaPB 0.11.17 (already configured in `build.sbt`), ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-03-amoebafs-inode-protobuf-design.md`

## Global Constraints

- `amoebafs.proto` imports nothing from `codec.proto`; its package is `org.aspen_ddp.aspen.amoebafs.codec`
- `Inode(client, data)`, `FileInode(client, data)`, `DirectoryInode(client, data)`, `toArray` and `toDataBuffer` keep their signatures. No caller changes
- Object pointers, the parent `InodePointer` and the TKVL `Root` are `bytes` in their existing encodings
- `InodePointer`'s binary format does not change
- No support for reading the old format; no preservation of unknown fields
- Scala 3 quiet syntax for new code, indented if/then/else. Commit on `main`

## Review Focus

Each is pinned by a test in Task 1.

- An inode of one type decoded as another (`FileInode(client, directoryData)`): fails, never a default-filled inode
- Data cut short at a field boundary, which proto3 accepts as defaults: every proper prefix is rejected
- `uid`/`gid` above `Int.MaxValue` (stored as negative Ints, e.g. nobody = -2): survive the round trip
- Symlink targets that are not valid UTF-8, or are empty: bytes survive exactly
- Inode data in a `DataBuffer` that does not start at index 0 of its buffer: decodes from the buffer's position

---

### Task 1: Encode inodes with amoebafs.proto

**Files:**
- Create: `src/main/protobuf/amoebafs.proto`
- Modify: `src/main/scala/org/aspen_ddp/aspen/amoebafs/Inode.scala`
- Modify: `src/main/scala/org/aspen_ddp/aspen/amoebafs/Timespec.scala` (remove the binary encoding)
- Modify: `CLAUDE.md:110`, `src/main/scala/org/aspen_ddp/aspen/common/network/CLAUDE.md:4`, `Todo.txt`
- Test: `src/test/scala/org/aspen_ddp/aspen/amoebafs/InodeSuite.scala`

**Interfaces:**
- Produces: `Inode.apply(client: AspenClient, content: DataBuffer): Inode`, `FileInode.apply(client, content): FileInode`, `DirectoryInode.apply(client, content): DirectoryInode`, `Inode.toArray: Array[Byte]`, `Inode.toDataBuffer: DataBuffer` (all as today); generated `org.aspen_ddp.aspen.amoebafs.codec.*`

- [ ] **Step 1: Write the schema**, `src/main/protobuf/amoebafs.proto`

```proto
syntax = "proto3";

// AmoebaFS's own persisted formats. Imports nothing from Aspen's codec.proto: AmoebaFS will move to its own repository.
// Aspen values (object pointers, TKVL roots) are bytes in the encodings Aspen defines for them.
package org.aspen_ddp.aspen.amoebafs.codec;

option java_multiple_files = true;

message Timespec {
  int64 seconds = 1;       // Negative before the epoch
  uint32 nanoseconds = 2;
}

message Inode {
  sfixed64 inode_number = 1; // Random, so fixed width
  uint32 mode = 2;           // Its file type bits match the content
  uint32 uid = 3;
  uint32 gid = 4;
  uint32 links = 5;
  Timespec ctime = 6;
  Timespec mtime = 7;
  Timespec atime = 8;
  optional bytes xattrs = 9; // KeyValueObjectPointer

  // Numbered after every common field, 10 to 15 being free for more. Content is thus written last, and data cut short
  // lacks it
  oneof content {
    FileContent file = 16;
    DirectoryContent directory = 17;
    SymlinkContent symlink = 18;
    UnixSocketContent unix_socket = 19;
    DeviceContent character_device = 20;
    DeviceContent block_device = 21;
    FIFOContent fifo = 22;
  }
}

message FileContent {
  uint64 size = 1;
  sfixed64 version = 2;   // Sums of random steps, so fixed width
  sfixed64 last_step = 3;
  bytes root = 4;         // TKVL Root
}

message DirectoryContent {
  optional bytes parent = 1; // InodePointer. Absent for the root directory
  bytes root = 2;            // TKVL Root
}

message SymlinkContent {
  bytes target = 1; // Not necessarily UTF-8
}

message UnixSocketContent {}

message DeviceContent {
  uint32 rdev = 1;
}

message FIFOContent {}
```

- [ ] **Step 2: Write the failing tests**, `InodeSuite.scala`. No client is needed: decoding a `Root` only stores it, so pass `null`.

```scala
package org.aspen_ddp.aspen.amoebafs

import com.google.protobuf.ByteString
import org.aspen_ddp.aspen.client.PoolObjectAllocatorId
import org.aspen_ddp.aspen.client.tkvl.{NodeAllocator, Root}
import org.aspen_ddp.aspen.common.DataBuffer
import org.aspen_ddp.aspen.common.objects.{DataObjectPointer, IntegerKeyOrdering, KeyValueObjectPointer, ObjectId}
import org.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.util.UUID

class InodeSuite extends AnyFunSuite with Matchers:

  private val poolId = PoolId(new UUID(1, 2))
  private val kvPointer = KeyValueObjectPointer(ObjectId(new UUID(-3, 4)), poolId, Array[Byte](5, 6))
  private val parent = new DirectoryPointer(Long.MinValue, DataObjectPointer(ObjectId(new UUID(7, -8)), poolId))
  private val allocator = new NodeAllocator(null, Seq((PoolObjectAllocatorId(poolId), 4096)))
  private val emptyRoot = Root(0, IntegerKeyOrdering, None, allocator)
  private val fullRoot = Root(3, IntegerKeyOrdering, Some(kvPointer), allocator)

  private val ctime = Timespec(-1, 999_999_999)
  private val mtime = Timespec(Long.MaxValue, 0)
  private val atime = Timespec(Long.MinValue, 1)

  // uid -2 is nobody, 4294967294 unsigned
  private def file(root: Root = fullRoot, xattrs: Option[KeyValueObjectPointer] = Some(kvPointer)): FileInode =
    new FileInode(Long.MinValue, FileMode.S_IFREG | 0xfff, -2, Int.MinValue, Int.MaxValue, ctime, mtime, atime, xattrs,
      Long.MaxValue, Long.MinValue, -1, root)

  private def directory(oparent: Option[DirectoryPointer], root: Root): DirectoryInode =
    new DirectoryInode(-1, FileMode.S_IFDIR | 0x1ed, 0, 0, 1, ctime, mtime, atime, None, oparent, root)

  private def symlink(target: Array[Byte]): SymlinkInode =
    new SymlinkInode(1, FileMode.S_IFLNK, 1, 2, 1, ctime, mtime, atime, None, target)

  private val inodes: Seq[Inode] = Seq(
    file(), file(emptyRoot, None),
    directory(Some(parent), fullRoot), directory(None, emptyRoot),
    symlink("target".getBytes), symlink(Array[Byte](-1, 0, -128)), symlink(Array.emptyByteArray),
    UnixSocketInode.init(0x1ff, 1, 2),
    FIFOInode.init(0, 0, 0),
    CharacterDeviceInode.init(0x1b6, 1, 2, -1),
    BlockDeviceInode.init(0x1b6, 1, 2, 0x801))

  private def typeFields(inode: Inode): Any = inode match
    case f: FileInode => (f.size, f.version, f.lastStep, f.contents.encode().toSeq)
    case d: DirectoryInode => (d.oparent.map(_.toArray.toSeq), d.contents.encode().toSeq)
    case s: SymlinkInode => s.content.toSeq
    case c: CharacterDeviceInode => c.rdev
    case b: BlockDeviceInode => b.rdev
    case _: UnixSocketInode | _: FIFOInode => ()

  private def fields(i: Inode): Any =
    (i.getClass, i.inodeNumber, i.mode, i.uid, i.gid, i.links, i.ctime, i.mtime, i.atime, i.oxattrs, typeFields(i))

  private def decode(m: codec.Inode): Inode = Inode(null, DataBuffer(m.toByteArray))

  test("every inode type survives a round trip"):
    for inode <- inodes do
      fields(Inode(null, inode.toDataBuffer)) should be (fields(inode))

  test("an inode is decoded from the position of its buffer"):
    val bytes = file().toArray
    val bb = ByteBuffer.wrap(Array[Byte](9, 9, 9) ++ bytes ++ Array[Byte](9))
    bb.position(3).limit(3 + bytes.length)
    fields(Inode(null, DataBuffer(bb))) should be (fields(file()))

  test("decoding as a specific type returns that type and rejects every other"):
    fields(FileInode(null, file().toDataBuffer)) should be (fields(file()))
    val dir = directory(Some(parent), fullRoot)
    fields(DirectoryInode(null, dir.toDataBuffer)) should be (fields(dir))
    an [Exception] should be thrownBy FileInode(null, dir.toDataBuffer)
    an [Exception] should be thrownBy DirectoryInode(null, file().toDataBuffer)

  test("an inode cut short anywhere is rejected"):
    for
      inode <- inodes
      bytes = inode.toArray
      length <- bytes.indices
    do
      withClue(s"${inode.fileType}, $length of ${bytes.length} bytes: "):
        an [Exception] should be thrownBy Inode(null, DataBuffer(bytes.take(length)))

  test("the old format, which began with a zero byte, is rejected"):
    an [Exception] should be thrownBy Inode(null, DataBuffer(Array[Byte](0) ++ file().toArray))

  test("a missing required part is rejected"):
    val f = codec.Inode.parseFrom(file().toArray)
    val d = codec.Inode.parseFrom(directory(None, emptyRoot).toArray)
    an [Exception] should be thrownBy decode(f.clearCtime)
    an [Exception] should be thrownBy decode(f.clearMtime)
    an [Exception] should be thrownBy decode(f.clearAtime)
    an [Exception] should be thrownBy decode(f.withContent(codec.Inode.Content.Empty))
    an [Exception] should be thrownBy decode(f.withFile(f.getFile.withRoot(ByteString.EMPTY)))
    an [Exception] should be thrownBy decode(d.withDirectory(d.getDirectory.withRoot(ByteString.EMPTY)))

  test("content that does not match the mode's file type is rejected"):
    val messages = inodes.map(i => codec.Inode.parseFrom(i.toArray))
    for
      m <- messages
      other <- messages
      if FileType.fromMode(m.mode) != FileType.fromMode(other.mode)
    do
      an [Exception] should be thrownBy decode(m.withMode(other.mode))
    an [Exception] should be thrownBy decode(messages.head.withMode(0))
```

- [ ] **Step 3: Run the tests to see them fail**

Run: `sbt 'testOnly *amoebafs.InodeSuite'`
Expected: compiles (the schema is generated). The missing-part and file-type-mismatch tests FAIL, since `parseFrom` rejects the old encoding.

- [ ] **Step 4: Implement the conversion in `Inode.scala`**

  - `Inode`: replace `encodedSize`, `encodeInto`, `baseEncodingVersion` and `fileTypeEncodingVersion` with
    `protected def encodedContent: codec.Inode.Content`, which each subclass implements with its `oneof` case, and
    `final def toArray: Array[Byte]`, which builds `codec.Inode` from the common fields and `encodedContent`.
    `toDataBuffer` stays
  - `Inode.apply(client, content)`: parse with
    `codec.Inode.parseFrom(CodedInputStream.newInstance(content.asReadOnlyBuffer()))`, then match on the `oneof` to
    construct the inode. `Content.Empty` and an absent timestamp throw
    `com.google.protobuf.InvalidProtocolBufferException` with a message naming what is missing. After construction,
    throw the same if the content's `FileType` is not `FileType.fromMode(mode)`, which itself throws
    `InvalidFileMode` for an unknown type
  - Decode with the owners' functions: `KeyValueObjectPointer(bytes)`, `InodePointer(bytes)` (cast to
    `DirectoryPointer`), `Root(client, bytes)`. An empty `root` already fails there with a buffer underflow
  - `FileInode.apply` and `DirectoryInode.apply`: call `Inode(client, content)` and return the inode if it has that type,
    else throw `InvalidProtocolBufferException` naming the expected and actual `fileType`
  - Remove `Inode.decode`, the other five companions' `apply(content)` (only `Inode.apply` used them), all
    `encodedSize`/`encodeInto` overrides and the imports this leaves unused
  - `Timespec.scala`: remove `size`, `encodeInto`, `apply(bb: ByteBuffer)` and the `ByteBuffer` import. Nothing else uses them

- [ ] **Step 5: Run the tests to see them pass**

Run: `sbt 'testOnly *amoebafs.InodeSuite'`
Expected: 7 tests, all PASS

- [ ] **Step 6: Update the docs**

  - `CLAUDE.md:110`: `- **Protocol Buffers**: all Aspen encoding in `common.network.Codec` and one `codec.proto`. AmoebaFS inodes have their own `amoebafs.proto`, which must not import it`
  - `common/network/CLAUDE.md:4`: say "all of Aspen's encoding and decoding", and that AmoebaFS inodes are encoded in `amoebafs/Inode.scala` with `amoebafs.proto`
  - `Todo.txt`: remove the first item (the paragraph starting "Switch to using Protocol Buffers")

- [ ] **Step 7: Run the full test suite**

Run: `timeout 300 sbt test` (the tests take under 80 s; the rest allows for compilation)
Expected: all PASS, including the AmoebaFS suites and `ProgramBoundarySuite`, with no existing test changed

- [ ] **Step 8: Commit**

```bash
git add src/main/protobuf/amoebafs.proto src/main/scala/org/aspen_ddp/aspen/amoebafs/Inode.scala \
  src/main/scala/org/aspen_ddp/aspen/amoebafs/Timespec.scala \
  src/test/scala/org/aspen_ddp/aspen/amoebafs/InodeSuite.scala \
  src/main/scala/org/aspen_ddp/aspen/common/network/CLAUDE.md CLAUDE.md Todo.txt
git commit -m "amoebafs: inodes are encoded with Protocol Buffers"
```

End the message with the session's attribution line.

# AmoebaFS inodes in Protocol Buffers

Status: approved 2026-12-03

## Intent

Replace the hand-written `ByteBuffer` encoding of inode objects with Protocol Buffers. AmoebaFS will move to its own
repository, so the schema is its own rather than part of Aspen's `codec.proto`. The next Todo items add fields to the
inode (file implementation type UUID, object allocator UUIDs), which should then be simple field additions.

## Goals

- Every inode object is encoded as one protobuf message defined by AmoebaFS
- Callers of `Inode(client, data)`, `FileInode(client, data)`, `DirectoryInode(client, data)`, `toArray` and
  `toDataBuffer` do not change
- A malformed inode still fails to decode (`CorruptedInode`, or `InvalidRoot` from the root managers)

## Non-goals

- The type UUID, `RegisteredTypeFactory` and allocator UUID items themselves
- `InodePointer` (directory entries, inode table values): not an inode object, keeps its binary format
- Reading existing filesystems. They must be recreated. An old inode starts with a zero byte, which is never a valid
  protobuf tag, so it fails as `CorruptedInode`
- Preserving unknown fields: an older server that rewrites an inode drops the fields a newer one added

## Design

- `src/main/protobuf/amoebafs.proto`, package `org.aspen_ddp.aspen.amoebafs.codec`, importing nothing from
  `codec.proto`. sbt already compiles that directory
- One `Inode` message: the common fields, and a `oneof` with the content of each file type (file, directory, symlink,
  Unix socket, FIFO, character device, block device)
- Object pointers, the parent `InodePointer` and the TKVL `Root` are `bytes` in their existing encodings, which their
  owners define
- The Scala `Inode` classes stay, and convert to and from the message only when encoding and decoding
- proto3 defaults missing fields silently, so decoding fails when a timestamp, the content or a tree root is absent,
  and when the content's type is not the mode's file type. Decoding as a specific type (`FileInode(...)`) fails for an
  inode of another type

## Approaches

1. **One message with a `oneof`, converted at the boundary** (chosen). Common fields are declared once, callers are
   untouched and the schema is independent of Aspen's
2. Importing `codec.proto`'s `UUID` and `ObjectPointer`: ties the schema to Aspen's internal one across the split
3. A message per file type: repeats the common fields, so each later addition is made seven times
4. The generated classes as the inodes: touches every caller for no gain

## Testing

- Round trip of every inode type with extreme values (negative and extreme longs, pre-epoch times, optional fields
  present and absent, non-UTF-8 symlink content)
- Rejection of old-format, empty and truncated data, missing required parts, and content that does not match the mode
- The existing AmoebaFS suites pass unchanged

## Left to the builder

Field numbers and integer types (fixed width suits the random 64-bit inode number, version and step), and helper
structure within `Inode.scala`.

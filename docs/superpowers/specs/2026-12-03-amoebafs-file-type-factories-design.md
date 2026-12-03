# AmoebaFS file implementations by registered type

Status: awaiting approval

## Intent

Let different `File`, `Directory` and other file implementations coexist transparently in one filesystem, so that new
ones can be added later without changing the rest of AmoebaFS. Each inode names its implementation by UUID, and the
implementation is found in the client's `TypeRegistry`.

## Goals

- Every inode carries the UUID of its implementation, fixed for the inode's life
- Everything that depends on the implementation goes through it: creating the initial inode, loading the object,
  opening a file's handle, and deleting the content
- One function decides the implementation of a new inode. It is the only code the per-directory setting will change

## Non-goals

- A second implementation
- The per-directory setting, with its walk up the parents, cache, gossip invalidation and CLI command. It is built with
  the object allocator item of `Todo.txt`, which needs the same machinery. Decided for it: a directory can name the
  implementation for new inodes below it, the nearest ancestor's setting applies, Simple is the default, and existing
  inodes never change implementation
- Implementation-specific inode state. A file keeps its size, version and TKVL root. An implementation that needs more
  adds fields to `amoebafs.proto`
- Reading existing filesystems. They must be recreated

## Design

- **Inode**: `bytes type_uuid = 10` in the `Inode` message, and a `typeUUID` on the Scala `Inode`, which every update
  keeps. One that is missing or not 16 bytes fails to decode, as `CorruptedInode`
- **Factories**: one `RegisteredTypeFactory` per file type, seven for Simple, so that a directory can later choose its
  file and subdirectory implementations separately. They replace `FileFactory`. Each one
  - states its file type
  - builds the initial inode for a creation (for files and directories, including the empty content tree)
  - creates the live object from an inode that was read
  - stages the deletion of the inode's content. By default there is none
- **Registration**: the Simple factories join `StaticTypeRegistry.factories`, which `amoebafs serve` already registers.
  `amoebafs create` only writes the root directory's UUID and needs no registry
- **Loading**: `FileSystem.doLoad` reads the inode and looks its UUID up. A UUID that is not registered, or whose factory
  is not for the inode's file type, fails with a new `FSError`, `UnknownFileImplementation(inodeNumber, typeUUID)`. The
  inode is intact, so this is not `CorruptedInode`
- **Creation**: `Directory`'s `prepareCreate...` methods ask the filesystem for the implementation of a file type in this
  directory. The answer is a `Future`, since the later setting reads ancestors. For now it is always Simple
- **Deletion**: `InodeRemoval` stages the content deletion through the inode's factory instead of matching on the inode's
  class. If the factory is unknown, removing the last link fails with `UnknownFileImplementation` and changes nothing:
  deleting the inode would leak its content. Removing one of several links needs no factory and works
- **Handles**: `File.open` asks the file itself for a new handle, rather than `FileSystem.openFileHandle`, which is
  removed. The file object already is the implementation, so its factory need not be involved

### Effect of an unknown implementation

Over NFS it is an I/O error, as for any unreadable inode. READDIR reads each entry's attributes, so listing a directory
that holds such an inode fails too, as it does today for a corrupted one. Every AmoebaFS server of a filesystem must
therefore have an implementation registered before any server creates inodes with it.

## Approaches

1. **Factories now, the setting with the allocator item** (chosen). The walk, cache and invalidation are built once, for
   both settings. Until then the choice cannot be configured, but there is only one implementation to choose
2. Everything now: a much larger change, with machinery shaped by a setting that has only one real value
3. The setting now, without a cache: every create would read every ancestor's inode when nothing is set, and the
   allocator item would replace it
4. Copying the parent's setting into each new directory: changing it would miss existing subdirectories

## Testing

- `InodeSuite`: the UUID survives a round trip and every kind of update, for every inode type. A missing or wrong-sized
  one is rejected
- A filesystem holding two implementations: a test implementation registered beside Simple and selected by overriding the
  decision function. Both load as their own class, from a separately loaded filesystem too, and each one's
  content deletion runs for its own inodes only
- An unregistered UUID, and one registered for another file type, fail to load with `UnknownFileImplementation`.
  Removing the last link to such an inode fails and leaves the entry and inode. Removing another link succeeds
- The existing AmoebaFS suites pass, changed only where they construct inodes

## Left to the builder

Names and signatures of the factory traits, how the typed factories share code, the UUID values, and how `SimpleFile`
gets the filesystem's write buffer size.

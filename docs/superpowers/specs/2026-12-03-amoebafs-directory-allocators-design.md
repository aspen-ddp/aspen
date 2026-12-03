# AmoebaFS per-directory allocators and implementations

Status: approved 2026-12-03

## Intent

Let an administrator choose, per directory, which storage pools or allocation groups hold what is created below it:
for example NVMe for one subtree and spinning disks for another (`Amoebafs.md`). The same mechanism chooses the
`FileImplementation` of new files and directories, which the file implementations design left to this item.

## Goals

- A directory can name an allocator for new inodes, for new directories' trees, and for new files' data, and an
  implementation for new files and for new directories. Each of the five is independent and optional
- The nearest directory that sets one applies, starting with the directory the new entry is created in. Without any,
  the filesystem's pool and the Simple implementations apply, as today
- Running servers normally follow a change at once, and always within about a minute
- `amoebafs` commands set, clear and show the settings

## Non-goals

- Moving anything that already exists. A setting affects only what is created after it (decided)
- A second file implementation
- Choosing implementations for symlinks, sockets, FIFOs and devices. They stay Simple
- Allocators for the inode table, the filesystem's root object and its tasks. They stay in the filesystem's pool
- Reading existing filesystems. They must be recreated

## Anti-goals

- Slowing down filesystems that use no settings
- Correctness that depends on a gossip message arriving

## What the settings apply to

| Setting | Applies to | Taken when |
|---|---|---|
| inode allocator | The inode object of every file type | The inode is created |
| directory allocator | The tree nodes of directories, and the index tree nodes of files (decided) | The directory or file is created, into its TKVL root's node allocator |
| data allocator | The segments holding file content | The file is created, into its inode |
| file implementation | New regular files | The file is created |
| directory implementation | New directories | The directory is created |

- A file keeps the data allocator it was created with, also when it grows later (decided). Files have no parent, and can
  have links in several directories, so they could not chain up
- A setting on `/foo` applies to what is created in `/foo` and below it. `/foo`'s own inode and tree stay as they are.
  The same holds for `/`, whose inode and tree are always in the filesystem's pool
- A moved directory inherits from its new ancestors for what is created in it from then on

## Design

### Persisted state

In `amoebafs.proto`:

- `DirectoryContent` gains five optional fields, one per setting. Allocators are stored as the 17-byte
  `ObjectAllocatorId`, not a bare UUID, which would not tell a pool from a group. Implementations are 16-byte type UUIDs
- `FileContent` gains the file's data allocator (`ObjectAllocatorId`) and its segment size. Both are required

Malformed or missing required values fail to decode, as `CorruptedInode`. Every other update of an inode keeps them.

The segment size must be stored: today it is derived from the filesystem's pool whenever a file is opened, and deriving it
from a per-file allocator would tie the layout of existing content to a constant in the code. It is 4 MiB, or
the data allocator's `maxObjectSize` when that is smaller, decided when the file is created.

### Finding a setting

Each `FileSystem` has a cache from a directory to its own five settings and its parent. Finding a setting walks from the
directory upwards through the cache, reading the inodes it lacks, until a directory sets it or the root is passed.

- Entries are keyed by the UUID of the directory's inode object, as inode numbers can be reused
- An entry expires one minute after it was written, and the cache is bounded in size
- Entries are filled with settled reads, so that a re-read after an invalidation sees the change
- A read that was under way when its entry was invalidated must not put the old state into the cache
- Cached parents can be out of date after moves by other servers. They can then lead to a deleted directory, or in a
  circle. Such a walk drops the entries it used and starts again, once. If that fails too, so does the creation
- A creation takes all its settings from the cache in the same way. `FileSystem.newInodeImplementation` uses it for the
  implementation

A setting that names an allocator or implementation that cannot be used fails the creation. It does not fall back to
another one, which would put data where the administrator did not want it.

### Invalidation

After the transaction that changes a directory's settings commits, the `FileSystem` that changed it drops its own entry
and sends one gossip message: the filesystem's UUID and the UUID of the directory's inode object. Every other client with
that filesystem loaded drops that entry. Descendants need nothing, since their walks pass through it. Malformed
messages and those of other filesystems are ignored.

Each `FileSystem` registers its own listener when it is loaded. Listeners cannot be unregistered, so it refers only to the
cache and not to the `FileSystem`. A process loads one filesystem, so a registry shared by several is not worth having.

A server that moves a directory drops the moved directory's entry itself. Moves send no gossip: they are ordinary
operations, and gossip is for rare events. Other servers follow them when the entry expires.

### Trees and data outside the inode's pool

Today the nodes of a tree are in its inode's pool. An ordinary read of them is therefore as new as a settled read of the
inode, since a store applies a transaction's objects together (`FileSystem.readInode`). Directory lookups, listings
and file index lookups rely on it to show what other servers have changed. With different pools it no longer holds: a
file just created by another server could be missing from a lookup, and a file's new segment could read as zeros.

- A tree whose node allocator is not exactly the pool holding its inode is read with the settled reader wherever the
  result is shown to a caller or decides an error (such as `DirectoryEntryExists`)
- A group never counts as the inode's pool, even if it has only that pool as a member
- A tree in its inode's pool is read as today. The filesystem's default allocator is always a pool, so filesystems without
  settings keep their speed
- Write paths keep ordinary reads and a cache of their own, as `SimpleInodeTable` does with its two trees: their
  requirements catch stale reads. Whatever clears a tree's cache must clear both

Segments are already read with settled reads.

Whether a file's segments support ranged I/O depends on the IDA of its data allocator, not of the filesystem's pool. So a
data allocator must have one fixed IDA: a pool, or a group with the `ExactMatch` policy. Setting any other group
is refused. A group's policy and IDA never change, and the default is a pool, so creations need not check again. Inode and directory allocators can be any pool or group.

Node sizes are fitted to the chosen allocator (`NodeAllocator.nodeSizeLimit`), as they are to the parent's pool
today. Index and directory trees keep their preferred sizes.

### Commands

```
amoebafs set-allocator [options] <config> <filesystem-name> <path>
  --inode <allocator>        New inodes
  --directory <allocator>    Trees of new directories, and index trees of new files
  --data <allocator>         Content of new files

amoebafs set-implementation [options] <config> <filesystem-name> <path>
  --file <implementation>
  --directory <implementation>

amoebafs show-allocator <config> <filesystem-name> <path>
amoebafs show-implementation <config> <filesystem-name> <path>
```

- `<allocator>` is the name or UUID of a storage pool or an allocation group. A name that both a pool and a group have is
  an error that asks for the UUID. `<implementation>` is `simple` or a type UUID, and must be registered in the
  command's own registry for that file type
- `none` removes the setting, so that lookups chain up again. It always means this, even if an allocator is named
  `none`, which can still be given by UUID. The help says so
- The set commands need at least one option, and change all given settings in one transaction, or none. They update the
  directory's ctime, and retry when they collide with a running server
- The set commands take directories only. For any other path they fail with a message
- `<path>` is absolute within the filesystem. Symlinks are not followed, and `.` and `..` are not accepted, so the path a
  setting comes from is always a prefix of the path given
- The gossip message leaves the process before it exits, through the drain every command already runs
  (`ClientSession.drainAndShutdown`). Its message for a timeout must fit this case: servers follow within a minute

The show commands print what a new entry in the directory would get, and where each setting comes from:

```
$ amoebafs show-allocator client.yaml myfs /foo/bar/baz
Inode:      pool   nvme-pool     5c0c...  set on /foo/bar
Directory:  pool   nvme-pool     5c0c...  set on /foo/bar
Data:       group  archive-hdd   91ab...  set on /
$ amoebafs show-allocator client.yaml myfs /other
Inode:      pool   aspen-bootstrap  0000...  filesystem default
...
```

For a regular file, `show-allocator` instead prints what the file uses: the pool of its inode, and the allocators of its
index tree and data. `show-implementation` prints its implementation. For any other file type they print the inode's
pool, or its implementation. An allocator or implementation whose name cannot be found is shown by UUID.

## Approaches

How a creation finds its settings:

1. **Cache each directory's own settings and parent, and walk the chain in memory. Picked.** An invalidation drops one
   entry, and everything below follows. Siblings share their ancestors' entries. Costs a map lookup per level
2. Cache the resolved answer per directory. One lookup per creation, but a change must find every cached descendant, so
   entries must record the chain they came from, or every change must clear the whole cache
3. Gossip paths, as `Todo.txt` suggested. AmoebaFS works with inodes and does not know its directories' paths, so each
   client would have to resolve them, and a rename in the meantime would invalidate the wrong entry

Where an existing file's new data goes:

1. **The allocator the file was created with. Picked.** Simple, and adds no lookups to writes. A growing file stays where
   it is until it is copied
2. The current setting. Every file would need a directory to chain up from, with rules for moves and hard links, and for
   allocators too small for the file's segments

## Testing

- `InodeSuite`: the new fields survive a round trip and every kind of update. Malformed ones are rejected
- On a system with several pools and a group: new inodes, directory trees, index trees and segments land in the pools
  set, each setting independently, from the nearest ancestor, and by default in the filesystem's pool
- An existing file keeps its data allocator and segment size after a change, when growing and when loaded again. Files
  on a small-slice pool and on a classic Reed-Solomon pool can be written, read and truncated from a filesystem on
  another kind of pool
- `none` restores chaining. A refused value changes nothing
- The cache: a gossip message makes another client follow a change at once, without one it follows after the expiry (with
  a controlled clock, not a real wait), a moved directory inherits from its new parent, and walks over stale
  parents (deleted, circular) recover. A read overtaken by an invalidation is not cached
- With trees outside the inode's pool, a lookup finds an entry another server has just created while the tree's stores
  have not applied it yet, and a create of a name another server has just deleted succeeds
- The commands' argument parsing, allocator resolution (ambiguous, unknown, `none`) and output
- The existing AmoebaFS suites pass, changed only where they construct inodes or files

## Documentation

`Amoebafs.md` gets a section on the settings and commands, and its list of future features loses what is now done. The item
is removed from `Todo.txt`.

## Left to the builder

- Names and signatures, how implementations are given the settings when they create an inode, and field numbers
- How `SimpleFileContent` learns its allocator's IDA, and the cache's maximum size
- How the two trees of a directory or file outside its inode's pool share code, and what replaces `SinglePoolNodeAllocator`

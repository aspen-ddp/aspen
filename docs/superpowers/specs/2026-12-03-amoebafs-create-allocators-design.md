# AmoebaFS: choosing allocators when a filesystem is created

Status: approved 2026-12-03

Builds on `2026-12-03-amoebafs-directory-allocators-design.md`, and replaces what it says about the filesystem's pool
as the default allocator.

## Intent

`amoebafs create` takes only a pool name, and everything defaults to that pool. It should take any object allocator, so
that a filesystem can be created on an allocation group, and should be able to place inodes, directories and data
separately from the start, without a `set-allocator` afterwards.

## Goals

- `create` requires an allocator: a storage pool or an allocation group. It holds the inode table, and by default
  everything else
- `--inode`, `--directory` and `--data` choose other allocators for the root directory's settings
- The root directory always has all three allocator settings. They can be replaced but not removed (decided)

## Non-goals

- Faster reads of trees allocated from a group. They use settled reads, as today. `Todo.txt` has an item for it
- Changing the allocator of the inode table later
- Options for the implementations. The root has none set, and `simple` stays the built-in default
- Reading existing filesystems. They must be recreated

## Command

```
amoebafs create [options] <config> <filesystem-name> <allocator>
  --inode <allocator>        Inodes. Default: <allocator>
  --directory <allocator>    Trees of directories, and index trees of files. Default: <allocator>
  --data <allocator>         Content of files. Default: <allocator>
```

- Allocators are given by name or UUID, resolved as `set-allocator` does, with the same errors for unknown and ambiguous
  ones. `none` has no special meaning here, as there is nothing to remove
- The data allocator must have one fixed IDA: a pool, or a group with the `ExactMatch` policy. Otherwise nothing is
  created. If it was not given by `--data`, the message says to give one that way

## Design

| What | Allocated from |
|---|---|
| Filesystem root object, task executor and task objects, inode table | `<allocator>` |
| The root directory's inode | The inode allocator |
| The root directory's tree | The directory allocator |

- The root directory's inode and tree thus follow the options, like those of every other directory. The inode is
  created with the three settings, in the one transaction that creates the filesystem
- Node sizes of the inode table and the root directory's tree are each fitted to their own allocator. `create` checks all
  allocators before it allocates anything
- Nothing new is persisted. `load` takes the allocator for task objects from the inode table's root, whose node
  allocator never changes, and no longer from the pool of the root object
- `defaultAllocatorId` and the `ida` of `SimpleFileSystem` go away. A `SimpleFile` is always given the IDA of its data
  allocator
- Allocator settings always come from a directory. Finding none up to the root means that the root's inode is corrupted,
  and fails as `CorruptedInode`. Implementations can still come from the filesystem's default
- `Directory.changeSettings` refuses to remove an allocator from the root, the one directory without a parent, with an
  error of its own. It changes nothing then, even if other changes were given with it. The command reports that the root
  needs an allocator, and that another one can be given instead

`show-allocator` therefore prints `set on /` where it printed `filesystem default`.

## Approaches

1. **The root directory's settings are the only defaults. Picked.** One source for each allocator, and the data allocator is
   always one that was checked. Costs changes in the test suites that use `defaultAllocatorId`
2. Also store a default allocator in the filesystem's root object, behind the root's settings. A smaller change, but it
   stores what the inode table's root has already, for a fallback that is never used
3. Create the filesystem, then change the root's settings. A crash in between leaves a filesystem without them, and the
   root's own inode and tree would be in the wrong place

## Testing

- On a system with several pools and a group: the objects in the table above land where it says, with each option on its
  own, with all, and with none. So do files and directories created afterwards, also after loading the filesystem again
- A filesystem on a group can be created, loaded, written and read, and its deletion tasks run
- A group without a fixed IDA is refused, creates nothing and leaves the name free. With a suitable `--data` it works
- Removing an allocator from the root fails and changes nothing. Replacing it works, and so does removing one from any
  other directory, and an implementation from the root
- A root inode without an allocator setting fails creations with `CorruptedInode`
- Argument parsing of `create`, and its error messages
- The existing AmoebaFS suites pass, changed only where they use what goes away or expect `filesystem default`

## Documentation

`Amoebafs.md` describes the new options and no longer speaks of the filesystem's pool. The help of `set-allocator` says that
`none` does not work on `/`. `README.md`'s example stays valid, and gets a mention of allocators. The item is removed from
`Todo.txt`.

## Left to the builder

Names and signatures, and how `create` shares the checks of `changeSettings` without a loaded filesystem.

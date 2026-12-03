# AmoebaFS

AmoebaFS is being co-developed alongside Aspen as its first real-world use case to
keep the design and implementation grounded in reality and to verify that it can be
effectively employed to build a practical solution.

The goal of AmoebaFS isn't to build a better Ceph or Gluster, rather it is intended
to provide a distributed system with maximal flexibility and the ability to adapt,
on-the-fly to a changing runtime environment. This is why it was named after the
mighty Amoeba.

The implementation of AmoebaFS takes maximum advantage of what Aspen is capable
of and serves to both test and demonstrate its capabilities.

Presently, AmoebaFS consists of a very simple and straight-forward implementation
of a traditional POSIX file system that is exported to the outside world via the
dCache NFS library. In the future though, it could be extended to support all
kinds of features. To name a few:

* UnionFS style system. Read-only root w/ CopyOnWrite to writable layers
* All writes to NVMe w/ background migration to slower media
* Track hot/cold data and migrate between storage media
* Geo-dispersed base FS with per-site cache for hot files
* Background compression / deduplication
* Btrfs-style COW implementation with snapshotting support
* Additional File implementations, selected by the type UUID in the Inode
  * Could have implementation optimized for concurrent write access
  * Optimizations for append-only log files

Currently, AmoebaFS is very much in the experimental stage. The core
functionality is implemented but it has seen little practical testing. It
consists of about 3k lines of code and is a good example of how to use
Aspen. Please refer to the [Readme](README.md) and 
[Architecture](Architecture.md) documents for additional information.

## Directory settings

A filesystem is created on a storage pool or an allocation group, its allocator. By default,
everything in it is stored there. Settings on a directory choose other storage pools or
allocation groups for what is created in and below it, for example to keep one subtree on NVMe
and another on spinning disks. They also choose the implementations of new files and
directories.

`create` gives the root directory its allocators: the filesystem's, or those named by the
options `--inode`, `--directory` and `--data`. They also hold the root directory's own inode
and tree. This creates a filesystem on the allocation group `nvme`, with the content of files
on spinning disks:
```
$ ./amoebafs create --data archive-hdd aspen-client-config.yaml myfs nvme
```
The inode table and the filesystem's internal objects, such as its tasks, always stay in the
filesystem's allocator.

| Setting | Option | Applies to | Taken when |
|---|---|---|---|
| Inode allocator | `set-allocator --inode` | The inodes of all file types | The inode is created |
| Directory allocator | `set-allocator --directory` | The trees of directories, and the index trees of files | The directory or file is created |
| Data allocator | `set-allocator --data` | The content of files | The file is created |
| File implementation | `set-implementation --file` | Regular files | The file is created |
| Directory implementation | `set-implementation --directory` | Directories | The directory is created |

* Symlinks, sockets, FIFOs and devices always use the `simple` implementation
* Each setting is independent. The nearest directory that has it applies, starting with the
  one the new entry is created in. The root directory always has all three allocators, which
  can be replaced but not removed. Without an implementation setting, `simple` is used
* Settings affect only what is created afterwards. The directory's own inode and tree stay
  where they are, and an existing file keeps its data allocator, also when it grows
* A moved directory inherits from its new ancestors for what is created in it from then on
* An allocator is given by the name or UUID of a storage pool or allocation group. File
  content needs a pool, or a group with a fixed IDA
* An implementation is `simple` or a type UUID, which all servers of the filesystem must have
* `none` removes a setting, so that the parent directory's applies again. An allocator that
  is named `none` can be given by its UUID
* A creation fails if its setting cannot be used, for example when a group has no pools. It
  never falls back to another allocator or implementation
* Lookups in the tree of a directory or file use slower reads if the tree is not in the same
  pool as the inode, and always if it is allocated from a group. This applies to the whole of
  a filesystem created on a group. Setting the inode and directory allocators to the same pool
  is fastest

Running servers usually follow a change of settings at once, but it can take them up to a
minute. After a move, other servers may take up to a minute to use the settings of the new
ancestors.

Paths are absolute within the filesystem, and symlinks in them are not followed. To store
everything new below `/foo/bar` on NVMe, except for the content of files, which goes to
spinning disks in the whole filesystem:
```
$ ./amoebafs set-allocator --inode nvme --directory nvme aspen-client-config.yaml myfs /foo/bar
$ ./amoebafs set-allocator --data archive-hdd aspen-client-config.yaml myfs /
$ ./amoebafs show-allocator aspen-client-config.yaml myfs /foo/bar/baz
Inode:      pool   nvme         5c0c7a52-52e1-4d0b-9b0e-0d6b6d1f3c11  set on /foo/bar
Directory:  pool   nvme         5c0c7a52-52e1-4d0b-9b0e-0d6b6d1f3c11  set on /foo/bar
Data:       group  archive-hdd  91ab3f0e-7c36-4a53-8f4d-2b1f0a9c6e77  set on /
```
`show-allocator` shows what a new entry in a directory gets, and where each setting comes
from. For a file, it shows what the file itself uses. `show-implementation` does the same for
the implementations.

# AmoebaFS: ordinary reads instead of settled reads

Status: approved 2026-12-03

Replaces what `2026-12-03-amoebafs-directory-allocators-design.md` says about reading trees and data outside the inode's
pool.

## Intent

AmoebaFS uses settled reads so that one server sees at once what another has acknowledged. Tight coordination between
servers is not a goal, and real systems use several pools, where nearly every read would be settled. A settled read
costs nothing extra on an idle object. On a busy one it waits for the transactions holding its write locks, which can
take hours while a store of one of them is down.

## Goals

- Normal reads of inodes, the inode table, directory trees, file index trees and segments never wait for a transaction
  that is not known to have committed
- A stale answer goes away by itself. Content is as new as the inode it is served with, except for the gap below
- Staleness never damages stored data

## Non-goals

- Consistency between servers while a change is being applied. Any stale answer is allowed, including false errors:
  "no such file" for a file just created, "exists", "not empty", a refused move. Scripts spanning servers are out of
  scope (decided)
- Special handling of files whose index is in the inode's pool. That is very uncommon in practice (decided)
- Changing settled reads themselves. The event log and the task executor still use them

## Anti-goals

- Extra reads or messages on the normal path
- Persisting anything to detect staleness

## Approaches

1. **Use what the inode proves (chosen).** See below. Waits only for transactions known to have committed. Has a gap
2. Keep settled reads, with a time limit, for content outside the inode's pool. No gap until the limit is hit, but
   lookups in busy directories keep waiting for undecided transactions
3. Ordinary reads, not caching results that may be stale. Simplest, but NFS clients keep old content cached under the
   new change attribute until the file or directory changes again

## Design

### What the inode proves

Stores apply only committed transactions, so an inode read at revision R proves that R committed.
`FileSystem.readInode` records it with `client.txStatusCache.transactionCommitted` before it returns. Every ordinary
read already re-reads a store whose reply holds a lock of a transaction in that cache (`BaseReadDriver.knownCommitted`).
So later reads of the objects R changed, in any pool, show R.

Every change of a directory's entries or a file's content writes the inode in the same transaction. So this covers
directory trees, index trees and segments. A server's own commits are in the cache already.

**The gap (accepted).** Only the latest change is known. If Q and then R change one file or directory, and the stores of
the content's pool have still not applied Q when another server reads the inode at R, that server can miss Q. Its
caches, and those of its NFS clients, can then keep the old content until the next change. The same holds if the
stores lag by more than the status cache's lifetime (30 s by default).

### Reads that become ordinary

- `readInode` for loads, refreshes and `effectiveSettings`. Servers still follow changed settings within a minute, and
  usually at once. A server's own changes are seen at once
- `SimpleInodeTable`: one tree for lookups and writes. `settledRoot` goes
- Directories: one tree for lookups and writes. `lookupTree`, `separateLookups`, `requireNotEmpty`, `requireAbsent` and
  `StaleRead` go. Requirements still catch every stale read that a change is based on
- `Directory.lookup` no longer reads again after a miss. `refreshSettled`, its two counters and `changing` go
- The ancestor walk of a move is made once. Its locks on the chain still prevent circles
- File content shown to a caller: index lookups and segment pages
- The settings commands

### Reads that stay settled

Each is rare, and a stale one would damage data or make a write fail for good. They can wait as long as today.

| Read | Without it |
|---|---|
| The segment shortened by a truncate | It can seem shorter than it is and be left alone. Extending the file then exposes the old bytes |
| A write's or truncate's index lookup of a segment that is not cached | The write goes to a segment or index node that another server's truncate has cut off, and is lost |
| The inode, after an object was found missing or broken | A write fails for good, though the file has only changed. For directories: a deleted one does not fail as STALE |

### Files: lookups for reads and for writes

A segment found by an ordinary lookup must not serve a write: it may have been cut off but not yet deleted, so that
the write would commit to it. So every file has three views of its index tree, wherever the index is:

| Tree | Reads | Cache | Used for |
|---|---|---|---|
| reads | Ordinary | Its own | Content shown to a caller |
| lookups | Settled | Its own | Finding the segment a write or truncate changes |
| writes | Ordinary | None | Staging changes. It is never cached today either, if the index is outside the inode's pool |

- `ContentTrees` is then used by files only. `together`, `inInodesPool` and `everSplit` go. `clear` and
  `suspendLookupsUntil` cover both caches
- A cached `Segment` records whether a settled lookup or this object's own write found it. Writes and truncates ignore
  one that was not, and look it up again. Reads use either

### Documentation

- `Amoebafs.md`: the item on slower lookups goes. A short one says that servers may briefly show each other's changes late
- Scaladoc of `readInode`, `refresh`, `ContentTrees`, `SimpleInodeTable` and `Directory.lookup`
- `Todo.txt`: the item goes

## Testing

With stores that hold back applying a transaction, as `SharedFileSuite` and `SeparatePoolTreeSuite` do today:

- A load, lookup by name or number, and listing complete while another server's transaction is undecided
- After the inode is seen at R, a listing, a lookup and a segment read in another pool show R
- The tests of the three reads that stay settled keep passing: a truncate, then an extension, reads zeros; a write after
  another server's truncate is not lost; a write to a deleted segment succeeds
- New: a read caches a segment that another server has cut off but not deleted. A write there is not lost
- The test that a tree in its inode's pool is read with ordinary reads goes
- Tests that require other servers' changes to be visible before they are applied are removed, or changed to require
  that they become visible once applied

## Left to the builder

Names, the order of the steps, and how tests hold back stores.

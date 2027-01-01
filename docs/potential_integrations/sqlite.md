# SQLite on Aspen

**This has been built: the project amoebasqlite**, in a repository of its own, normally checked out beside this one
(`../amoebasqlite`). It is a Scala library with a VFS in the JVM (Option A below), copy-on-write pages and true
snapshots. Its `docs/Design.md` describes what was built and why. An application can add its own updates and
requirements to the Aspen transaction of an SQL commit.

This document is the sketch that came before, kept for the options not taken and those still open: a sidecar, commits
across databases, shard splitting. What it says about SQLite was corrected where that project found it wrong. Its
statements about other projects were written from memory and are not checked.

## Why

The target is many small, independent, transactional databases (per tenant, per user, per application instance),
each placed on chosen pools by its ObjectPointers and free to move between hosts with its stores. This is the niche of
Turso/libSQL and Cloudflare D1. mvsqlite (SQLite over FoundationDB) is the closest precedent and worth studying first.

It is a poor fit for one large database with heavy concurrent writing: every commit contends on one root object
(see [Commit mapping](#commit-mapping)), and collisions are expensive in Aspen. The way past that limit is sharding
across many databases that can still commit atomically together
([Writers, sharding and cross-database commits](#writers-sharding-and-cross-database-commits)).

## The integration point: SQLite's VFS

All of SQLite's file I/O goes through a `sqlite3_vfs` and its per-file `sqlite3_io_methods`: function pointers for
open, read, write, truncate, sync, file size, lock/unlock and file control. A custom VFS registered with
`sqlite3_vfs_register` replaces the disk entirely. The work divides into two problems:

1. Reaching an AspenClient (Scala, JVM) from SQLite (C)
2. Mapping SQLite's page writes, locks and syncs onto Aspen transactions

## Bridging C and the JVM

### Option A: in-process VFS through the Java FFM API

Load the real `libsqlite3` into the JVM with the Foreign Function & Memory API (final in Java 22). Fill a
`sqlite3_vfs` / `sqlite3_io_methods` struct with upcall stubs, Scala methods exposed as C function pointers, and
register it. `jextract` can generate the bindings.

* No extra process and no serialization; AspenClient's futures and caches sit directly behind `xRead` / `xWrite`
* VFS methods are synchronous, so each upcall blocks on an Aspen future. SQLite must run on its own threads, never on
  a client callback thread
* Serves JVM applications only
* The xerial sqlite-jdbc driver works with a VFS written in Scala, its Java classes unmodified: its native library is
  built again with the `sqlite3_*` functions exported, and the VFS is registered in that same library through the FFM
  API. amoebasqlite does this, so applications have full JDBC

### Option B: native VFS plus an Aspen sidecar

A small VFS written in C or Rust forwards page reads and commits over a Unix socket (shared memory for page payloads,
if needed) to a local JVM daemon that runs AspenClient. Loaded as a SQLite loadable extension or via `LD_PRELOAD`,
it works unchanged with SQLite bindings in every language and with the `sqlite3` CLI. This is mvsqlite's
architecture (native VFS, separate server owning the FoundationDB connection).

* The daemon is an ordinary Aspen client application: it uses the public `client` API only, like AmoebaFS
* The socket protocol needs only a few operations: open database, begin read (returns a root revision), read pages,
  commit page set, close
* The daemon can share one page cache among all local SQLite connections to the same database

### Option C: no code (baseline only)

Run stock SQLite on an ordinary file system on an amoebadisk block device. It works today and is the latency and
correctness baseline, but allows one writer host and hides Aspen's transactions from SQLite. Do not run SQLite on
AmoebaFS: SQLite's documentation warns that NFS locking is unreliable.

## Commit mapping

### Batch atomic writes replace the journal

This needs an SQLite compiled with `SQLITE_ENABLE_BATCH_ATOMIC_WRITE`. The option is off by default, so a stock
library always uses the journal. With it, if the VFS's `xDeviceCharacteristics` reports `SQLITE_IOCAP_BATCH_ATOMIC`,
SQLite skips the rollback journal and brackets each commit's page writes with the file controls
`SQLITE_FCNTL_BEGIN_ATOMIC_WRITE` and `SQLITE_FCNTL_COMMIT_ATOMIC_WRITE` (`SQLITE_FCNTL_ROLLBACK_ATOMIC_WRITE` on
abort). The mechanism was added for F2FS. The VFS buffers dirty pages between the two calls and submits them as one
Aspen transaction on commit, so SQLite's atomicity is Aspen's atomicity.

* Check the journal-mode interaction: batch atomic writes apply in rollback-journal modes, not WAL. The VFS should
  refuse or ignore WAL (`xShmMap` unimplemented)
* SQLite falls back to the journal when changed pages have to leave its page cache before the commit (`PRAGMA
  cache_spill=OFF` prevents that), with `PRAGMA synchronous=OFF`, when a commit covers several databases (see
  [Cross-database atomic commits](#cross-database-atomic-commits)), and when the batch fails with an I/O error.
  `VACUUM` does use a batch. A new database is best created with its first page in place, so that SQLite never sees an
  empty file
* A failed Aspen commit, for whatever reason, maps to `SQLITE_BUSY_SNAPSHOT`, on which SQLite rolls back. After a
  plain `SQLITE_BUSY` it keeps the transaction open though it has closed its in-memory journal, and the next write
  crashes the process. After an I/O error it tries again with a journal file. The real cause has to reach the
  application another way

### Object layout

* **Root object**, one per database: page size, page count, the page table's root, and (for cache invalidation) the
  list of pages changed by the latest commit. The root's ObjectPointer is the database's identity and must be stored
  in some other object, e.g. a directory of databases (the allocation rule in `CLAUDE.md`)
* **Page objects**: one DataObject per page, or per run of N pages to cut object count and read round trips. Runs
  turn small commits into ranged writes, which require a Replication or RandomAccessReedSolomon pool
* **Page table**: a TKVL tree from page number to ObjectPointer, or, for small databases, an array inside the root

The root is the pin (`CLAUDE.md`, pin rule): every commit carries a revision requirement on the root and updates it.
That serializes writers optimistically. SQLite already admits one writer at a time, so this costs no concurrency
SQLite would otherwise have. SQLite's own locks (`xLock` up to EXCLUSIVE) become local hints only; correctness comes
from the root requirement.

### Consistent reads

Aspen does not track reads (`docs/ACID.md`). A reader that fetches pages from two different commits sees a torn
database, so the VFS must guarantee a consistent view for the span of a SQLite read transaction (from SHARED lock to
unlock).

* **Validate at end (simplest).** Record the root revision when the SHARED lock is taken; when the read transaction
  ends, re-read the root and report an error (so SQLite retries) if it changed and any page read came from after the
  change. Long reads can starve under write load. The exact signalling to SQLite needs investigation, since SQLite
  does not expect a read to fail after the fact
* **Copy-on-write pages (true snapshots).** Each commit allocates new objects for changed pages and points the root
  at a new page table, so a reader that pins one root revision reads an immutable snapshot. Old pages are freed by
  refcount decrements once no reader can need them, which requires a reader-horizon scheme. More work, but reads
  never fail

Recommendation: start with whichever makes SQLite's error handling simplest; the copy-on-write design is likely the
long-term answer.

### Page cache

Each uncached page read is a network round trip, so the VFS (or sidecar) keeps a page cache keyed by database and
page number, using Scaffeine on the JVM side.

* On each SHARED lock, read the root. An unchanged revision means the whole cache is valid
* A changed revision invalidates the pages listed in the root's changed-page list. If more than one commit was
  missed, fall back to dropping that database's cache (or keep a short history of changed-page lists)
* With copy-on-write pages, cache entries can be keyed by page ObjectPointer instead and never need invalidation

## Writers, sharding and cross-database commits

SQLite admits one writer per database. On Aspen that limit is softer than elsewhere, and the recommended way past it is
many databases committing together, not many writers on one database. `sql.md` places this option among the
alternatives for SQL on Aspen.

### One writer, but any host

* **No leader.** The root requirement is an optimistic lock, so any sidecar on any host may commit to any database.
  There is no election, lease or failover; a host that dies mid-commit leaves either a committed transaction or
  nothing. Concurrent writers on different hosts only collide, and one of them fails
* **Writer affinity, for speed only.** SQLite already serializes writers within one sidecar, so contention reaches
  Aspen only between hosts. Routing a database's writing clients to one sidecar where convenient (a hint in the
  database directory, say) keeps collisions rare. Correctness never depends on the routing, so a stale hint costs
  only collisions
* **Readers anywhere.** With copy-on-write pages, any number of readers on any host read immutable snapshots that
  never fail and never block the writer

### Multiple writers on one database

Page-level optimistic concurrency, in the style of mvsqlite (believed to offer it; verify), lets two writers commit
together when their page sets are disjoint: the VFS records each page read and written, guards the reads
(`sharedLockRevision`) and requires the written pages' revisions, and no longer requires the root. It gains little for
SQLite:

* **Page 1 changes on nearly every commit.** Its header holds the file change counter, the database size and the
  free-list head. The VFS could synthesize the change counter, but the size and free list are real shared state:
  every commit that allocates or frees a page contends on them, which means most inserts
* **Interior B-tree pages** change whenever a leaf splits, and every insert at the end of a rowid table hits the same
  rightmost leaf
* **The root still changes**: its page table and changed-page list record every commit, unless they are split into
  per-page objects, which costs reads and allocations elsewhere
* **SQLite's locks become fiction.** Each writer believes it holds RESERVED/EXCLUSIVE; conflicts appear only as
  a failed commit, after the whole transaction ran

Removing those hot spots means virtualizing SQLite's file format (page allocation, the header, rowid assignment),
which is most of the work of a native engine (`sql.md`) for little of its payoff. Worth a measurement once the
single-writer VFS exists, on update-in-place workloads; not a long-term plan.

### Sharded databases

The scalable model is many small databases: one per tenant, user, or entity group, each with its own writer. Aspen
suits it well:

* **A database directory**: a TKVL tree from shard key (or database name) to the database's root pointer and settings
  (pools, writer-affinity hint). Creating a database allocates its root and inserts it in one transaction (the
  allocation rule)
* **Placement by pointer.** Each database's objects live on pools chosen at creation; moving one is moving stores,
  which Aspen does freely, so rebalancing data between hosts needs no copying at this layer
* **Splitting a hot shard.** With copy-on-write pages a copy is cheap: a new root shares every page by refcount. A
  split is a Durable Task: copy the database, delete each half's foreign rows, and switch the directory entries, the
  last step one transaction. The split's first step fences writers at no cost to ordinary commits: it writes a
  "splitting" mark into the shard's root, which every commit already requires, so a commit built on the old root
  aborts and a sidecar that reads the mark waits for the directory switch
* **Routing** reads the directory through a cache; a stale entry is detected because the root it names is marked as
  split or deleted, and the client rereads the directory

### Cross-database atomic commits

Aspen transactions span any objects in any pools, so commits to several databases can be one Aspen transaction: each
root's requirement and update, plus all their pages. Few SQLite deployments can offer this (Turso and D1 cannot, as
far as known). Atomicity is Aspen's; nothing like SQLite's super-journal is needed.

**Mechanics.** A commit group spans several SQLite transactions, on one connection with `ATTACH` or on several
connections in one sidecar:

* Each database's `SQLITE_FCNTL_COMMIT_ATOMIC_WRITE` hands its buffered page set to the group and blocks
* When every member has arrived, the sidecar submits one Aspen transaction. If it commits, every member returns
  `SQLITE_OK`; if it aborts, every member fails with `SQLITE_BUSY_SNAPSHOT`, and SQLite rolls each back
* The group is declared through the sidecar's own API (begin group, list members, commit), since SQLite has no notion
  of it across connections
* With `ATTACH` on one connection, SQLite coordinates a multi-database commit with a super-journal (formerly the
  master journal), and **does not use batch atomic writes then**: every file is committed with a rollback journal of its
  own. So the group has to be made of separate connections, unless the VFS handles journals and treats the
  super-journal's deletion (SQLite's commit point) as the moment to submit one Aspen transaction. amoebasqlite makes
  attached databases read-only

**Reading across databases.** A query that must see several databases at one moment reads their roots with
`AspenClient.readSnapshot`; with copy-on-write pages, those roots are a consistent snapshot of all of them. Without
copy-on-write, validate-at-end applies to every root.

**Costs.** A group commit requires every root it touches, so its collision exposure grows with its fan-out: keep
groups small and use them for the cross-shard cases (transfers between tenants, moving a row between shards), not as
the default commit.

## Aspen constraints to respect

* **Pin rule:** the root update is the pin of every commit (see above)
* **Allocation rule:** every transaction that allocates page objects also stores their pointers (in the page table
  or root) in the same transaction
* **Each object at most once per transaction:** coalesce repeated writes to one page within a batch
* **Collisions are expensive:** one hot root per database is acceptable for SQLite's single-writer model; many
  writers on one database are not
* **Object size limits:** `maxSliceSize` of the pool's AllocationGroup bounds page-run objects
* **Threading:** in the sidecar or FFM bridge, never block a client callback thread; SQLite calls block on futures
  from their own threads

## Suggested phases

These were for starting with the sidecar. amoebasqlite started with step 8 and has the parts of steps 3 and 5 that
suit it.

1. Baseline: stock SQLite on amoebadisk; record commit latency and read throughput
2. Sidecar (Option B), one page per object, batch atomic writes, validate-at-end reads, no cache. Run SQLite's own
   test suite (or a relevant subset) against the VFS for correctness
3. Page cache with changed-page lists
4. Page runs per object and ranged writes; measure
5. Copy-on-write snapshots and garbage collection of old pages, if long reads matter
6. Database directory and cross-database group commits; consistent multi-database reads with `readSnapshot`
7. Shard splitting as a Durable Task (needs copy-on-write)
8. In-process FFM VFS (Option A) for JVM users, if the socket hop is a measurable cost
9. Optional experiment: page-level multiple writers on update-in-place workloads, measured against sharding

## Open questions

* How to make a late-detected inconsistent read acceptable to SQLite under validate-at-end
* Whether a database's root, page table and pages should share a pool (simplest) or split hot metadata from bulk
  pages
* Database lifecycle: create, delete (refcount the whole page set), copy (cheap with copy-on-write: share pages)
* Multi-database commits under `ATTACH`: whether a VFS that handles journals can map the whole commit onto one Aspen
  transaction
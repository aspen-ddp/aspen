# SQLite on Aspen

This document sketches how SQLite could store its databases in Aspen, so that each SQLite commit is one Aspen
transaction. It is a guide for future work: none of it exists yet. Statements about SQLite and third-party projects
were written from memory and should be checked against current documentation before implementation.

## Why

The target is many small, independent, transactional databases (per tenant, per user, per application instance),
each placed on chosen pools by its ObjectPointers and free to move between hosts with its stores. This is the niche of
Turso/libSQL and Cloudflare D1. mvsqlite (SQLite over FoundationDB) is the closest precedent and worth studying first.

It is a poor fit for one large database with heavy concurrent writing: every commit contends on one root object
(see [Commit mapping](#commit-mapping)), and collisions are expensive in Aspen.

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
* Existing JNI wrappers (e.g. xerial sqlite-jdbc) embed SQLite but are believed not to accept a VFS written in Java;
  verify before ruling them out

### Option B: native VFS plus an Aspen sidecar (recommended first step)

A small VFS written in C or Rust forwards page reads and commits over a Unix socket (shared memory for page payloads,
if needed) to a local JVM daemon that runs AspenClient. Loaded as a SQLite loadable extension or via `LD_PRELOAD`,
it works unchanged with SQLite bindings in every language and with the `sqlite3` CLI. This is mvsqlite's
architecture (native VFS, separate server owning the FoundationDB connection).

* The daemon is an ordinary Aspen client application: it uses the public `client` API only, like AmoebaFS
* The socket protocol needs only a few operations: open database, begin read (returns a root revision), read pages,
  commit page set, close
* The daemon can share one page cache among all local SQLite connections to the same database

### Option C: no code (baseline only)

Run stock SQLite on an ordinary file system on an amoeba-disk block device. It works today and is the latency and
correctness baseline, but allows one writer host and hides Aspen's transactions from SQLite. Do not run SQLite on
AmoebaFS: SQLite's documentation warns that NFS locking is unreliable.

## Commit mapping

### Batch atomic writes replace the journal

If the VFS's `xDeviceCharacteristics` reports `SQLITE_IOCAP_BATCH_ATOMIC`, SQLite skips the rollback journal and
brackets each commit's page writes with the file controls `SQLITE_FCNTL_BEGIN_ATOMIC_WRITE` and
`SQLITE_FCNTL_COMMIT_ATOMIC_WRITE` (`SQLITE_FCNTL_ROLLBACK_ATOMIC_WRITE` on abort). The mechanism was added for
F2FS. The VFS buffers dirty pages between the two calls and submits them as one Aspen transaction on commit, so
SQLite's atomicity is Aspen's atomicity.

* Check the journal-mode interaction: batch atomic writes apply in rollback-journal modes, not WAL. The VFS should
  refuse or ignore WAL (`xShmMap` unimplemented)
* Writes outside a batch (e.g. the first write of a new database, `VACUUM`, large transactions that exceed SQLite's
  limits for the batch) must still be handled correctly; find out exactly when SQLite falls back to the journal
* A failed Aspen commit maps to `SQLITE_BUSY` (collision) or `SQLITE_IOERR` (anything else)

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

1. Baseline: stock SQLite on amoeba-disk; record commit latency and read throughput
2. Sidecar (Option B), one page per object, batch atomic writes, validate-at-end reads, no cache. Run SQLite's own
   test suite (or a relevant subset) against the VFS for correctness
3. Page cache with changed-page lists
4. Page runs per object and ranged writes; measure
5. Copy-on-write snapshots and garbage collection of old pages, if long reads matter
6. In-process FFM VFS (Option A) for JVM users, if the socket hop is a measurable cost

## Open questions

* Exactly when SQLite bypasses batch atomic writes, and how the VFS must handle those writes
* How to make a late-detected inconsistent read acceptable to SQLite under validate-at-end
* Whether a database's root, page table and pages should share a pool (simplest) or split hot metadata from bulk
  pages
* Database lifecycle: create, delete (refcount the whole page set), copy (cheap with copy-on-write: share pages)

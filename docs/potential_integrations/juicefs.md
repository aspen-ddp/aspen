# JuiceFS on Aspen

This document sketches how JuiceFS could use Aspen as both its metadata engine and its object storage. It is a guide
for future work: none of it exists yet. Statements about JuiceFS internals (interface names, key layout, counter and
compaction behaviour) were written from memory and should be checked against the JuiceFS source before
implementation.

## Background

JuiceFS splits a file system into two pluggable layers:

* **Metadata engine** (Redis, TiKV, FoundationDB, SQL, etcd, Badger): inodes, directory entries, and per-chunk slice
  lists saying where a file's data lives
* **Object storage** (S3 and similar): file data, cut into chunks, slices and immutable blocks (4 MiB by default),
  each block written once

Aspen can fill both. JuiceFS brings a FUSE client, an S3 gateway, a Hadoop SDK, a Kubernetes CSI driver, local
caching and an existing user base.

## Bridging Go and the JVM

JuiceFS is Go; Aspen's client is Scala. A native Go Aspen client would mean reimplementing the client's transaction
protocol, IDA encoding and read logic, which is too large a first step. The integration has three parts:

1. A **JVM gateway** daemon that runs AspenClient and exposes a small RPC API (KV operations and block operations).
   It is an ordinary Aspen application in its own repository, using the public `client` API only
2. A Go **metadata engine** for JuiceFS that talks to the gateway
3. A Go **object storage backend** for JuiceFS that talks to the gateway

## Metadata engine

### Plug in at the transactional-KV layer

JuiceFS has an internal transactional key-value abstraction (the "tkv" client) shared by its TiKV, FoundationDB,
etcd and Badger engines. A transaction is a Go function that reads and writes keys (get, batch get, scan, set,
append, increment, delete) and is retried on conflict. Implementing this interface reuses all of JuiceFS's metadata
logic: key layout, operations, garbage collection, quotas.

### Transactions

Aspen's optimistic model maps directly:

* Every get and scan goes to the gateway and returns values with their revisions; the Go side records them as the
  transaction's read set
* Writes are buffered on the Go side. Append and increment become read-modify-write of the key
* At commit, the gateway builds one Aspen transaction: the writes, plus a `KeyRevision` requirement on every key in
  the read set. A collision returns JuiceFS's retryable conflict error
* Because every read is declared, the transaction is serializable over what it read, closing the untracked-read gap
  described in `docs/ACID.md`
* Each key appears at most once per Aspen transaction; coalesce repeated writes to a key on the Go side

### Pin rule

Every commit must contain a pin (`CLAUDE.md`). A transaction that writes a key it read gets one automatically from
that key's revision requirement. For a blind write (set without a prior get), the gateway reads the key first so the
commit can carry a requirement. Read-only transactions never commit.

### Phantoms: the main correctness review item

A `KeyRevision` requirement protects only keys that were read. A scan can miss keys that another transaction inserts
concurrently. Most JuiceFS operations also read and update the parent inode's attributes, which catches the race in
the common cases: `rmdir`'s emptiness check and a concurrent create both touch the directory's attribute key. Every
scan-based operation must be checked for a shared key that always exists. Where none exists, the gateway needs a range
or absence requirement, which Aspen may not offer yet (see the gaps listed in `docs/ACID.md`).

### Layout

* One TKVL tree per volume. JuiceFS's key prefixes keep an inode's attributes, directory entries and chunk slice
  lists adjacent, so they share tree nodes
* `readdir` is a TKVL range scan
* Check JuiceFS's key and value sizes against TKVL's limits; slice lists grow until compaction

### Contention risks

Collisions are expensive in Aspen, so these need measuring early:

* **Global counters** (next inode, next chunk, used space, inode count). JuiceFS reserves IDs in batches and is
  believed to flush usage statistics periodically; this reduces contention but may not remove it
* **Hot directories.** Every create in a directory updates its attributes (mtime, nlink). TiKV absorbs this with
  cheap retries; in Aspen it means repeated collisions. Create-heavy workloads in one directory suffer most
* **Chunk slice lists** grow with each write to a file until compaction. Concurrent writers to one file collide;
  this pattern is rare

## Object storage

JuiceFS's object storage interface is small: put, get with offset and length, delete, list, head.

* **Put** allocates a DataObject and records `block key -> ObjectPointer` in a block-index TKVL tree in the same
  transaction (the allocation rule in `CLAUDE.md`)
* **Get** looks up the pointer, then reads the object: whole, or by byte range on RandomAccessReedSolomon or
  Replication pools (`client/CLAUDE.md`). Pointers can be cached indefinitely, since blocks never change
* **Delete** lowers the block's refcount and removes its index entry in one transaction
* **List** is a TKVL range scan of the block index; JuiceFS's garbage collector depends on it
* **Head** reads the index entry (and the object size, if JuiceFS needs it)

Blocks are written once, never modified, and smaller than `maxSliceSize`, so they suit erasure-coded pools: no
collisions, no ranged writes, no cache invalidation. JuiceFS's local block cache works unchanged.

The main inefficiency is the name lookup before every uncached block read: an ObjectPointer is the result of an
allocation and cannot be computed from a block name, and JuiceFS's metadata stores slice ids, not pointers. The
pointer cache hides most lookups.

### Alternative: an S3 gateway

An S3-compatible gateway on Aspen would let JuiceFS's existing S3 backend work unchanged and would serve other S3
users too. It costs HTTP overhead and exposes nothing Aspen-specific. The native backend is preferred for JuiceFS;
an S3 gateway is worth building separately for its wider reach.

## What the integration gains and does not gain

Gains:

* One system for metadata and data, with erasure coding and stores that move freely between machines
* JuiceFS's clients and ecosystem on top of Aspen

Does not gain:

* JuiceFS uses Aspen as a FoundationDB-like KV store. Everything goes through keyed lookups, so the locality that
  ObjectPointers encode is mostly lost. AmoebaFS remains the Aspen-native file system design
* JuiceFS writes data blocks before committing metadata and garbage-collects orphaned blocks. With both layers in
  Aspen, data and metadata could commit in one transaction, but only by changing JuiceFS, whose two interfaces are
  separate. That is an upstream change, not a first step

## Suggested phases

1. Gateway KV operations (get, batch get, scan, commit with read-set requirements) and the Go tkv client. Pass
   JuiceFS's metadata tests, with data on any S3 store
2. Phantom review of every scan-based operation; add range or absence requirements to Aspen if needed
3. Create-heavy and many-small-files benchmarks to measure counter and hot-directory contention
4. Gateway block operations and the native object storage backend
5. Only then consider upstream changes, such as atomic data and metadata commits

## Open questions

* Exact shape of JuiceFS's tkv interface, and whether its engines assume any behaviour (e.g. snapshot reads within a
  transaction) beyond what the read-set design provides
* Whether every scan-based operation is protected by a shared key, or Aspen needs range requirements
* How badly counters and hot directories collide in practice, and whether JuiceFS's batching settings can absorb it
* Gateway RPC protocol (gRPC or a custom framing) and whether the gateway runs per client host or shared
* Pool placement: metadata tree on replicated pools, blocks on erasure-coded pools, block index on either

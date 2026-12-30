# SQL on Aspen

This document compares ways to offer a SQL relational database on Aspen and proposes a path from a near-term option to
a long-term design. It is a guide for future work: none of it exists yet. Statements about third-party projects
(SQLite, mvsqlite, Calcite, Iceberg engines, Oracle, TiDB, FoundationDB layers, Neon) were written from memory and
should be checked against their current documentation and source before implementation.

## Why not a generic ordered key-value store

The usual recipe for distributed SQL (CockroachDB, TiDB, the FoundationDB layers) encodes every table and index into
one ordered keyspace and runs SQL over it. On Aspen that keyspace would be a TKVL tree, and the fit is poor. The
B-tree is not the problem; flattening the data model into one generic keyspace is:

* **Pointers are thrown away.** Every row access, index hop and foreign-key join is a descent from the root to a
  leaf; a secondary-index lookup is two descents. Aspen's distinguishing feature, ObjectPointers that locate data
  directly, goes unused
* **Hot spots concentrate.** Sequential keys land on one rightmost leaf, and collisions are expensive in Aspen
* **Range guards are expensive.** SQL isolation needs a guard on every leaf a scan visits. The only range guard today
  is `FullContentLock`, exclusive and a change (gaps 4 and 6 in `docs/ACID.md`)
* **Two transaction layers.** Ported engines run their own transaction protocol (lock records and timestamps,
  Percolator-style in TiDB) on top of the key-value store, paying for it and for Aspen's Paxos

## The options

| Option | SQL coverage | Writers | Effort | Role |
|---|---|---|---|---|
| SQLite VFS (`sqlite.md`) | Full SQLite | One per database; many databases commit atomically together | Small | Near term, transactional |
| Iceberg catalog (`iceberg.md`) + DuckDB/Trino/Spark | The engines' SQL | Table-level optimistic commits | Small | Near term, analytics |
| Engine native to Aspen, Calcite front end | Calcite's SQL | Row-level | Large | Long term |
| Port of a distributed SQL engine onto a KV API | Full | Many | Large | Not recommended |
| Postgres over an Aspen page server (Neon-style) | Full Postgres | One primary | Very large | Not recommended |

### 1. SQLite VFS (near term)

Designed in `sqlite.md`. One writer per database is less limiting on Aspen than elsewhere: any host can be the writer
(the root requirement is an optimistic lock, with no leader election), copy-on-write pages let any number of readers
on any host read true snapshots, and commits to many databases can be one Aspen transaction. That turns the
single-writer limit into a sharding design: one database per tenant or entity group, with atomic commits across
shards. See `sqlite.md` for multiple writers, sharded databases and cross-database commits.

### 2. Iceberg catalog (analytics now)

Designed in `iceberg.md`. DuckDB, Trino and Spark get SQL over Aspen data with no engine work. Immutable Parquet files
suit erasure-coded pools, and RandomAccessReedSolomon's byte-range reads match Parquet's column-chunk reads. Analytics
only, not transactional workloads.

### 3. Engine native to Aspen (long term)

[Apache Calcite](https://calcite.apache.org/) is on the JVM and fits Scala: a SQL parser, a cost-based optimizer and a
JDBC driver (Avatica). The engine supplies a catalog, scan, index-scan and modify rules over a storage layer designed
around Aspen's features, described in [Native engine design](#native-engine-design). It is an ordinary Aspen
application in its own repository, using the public API only.

### Not recommended

* **TiDB (TiKV protocol), the FoundationDB Record/Relational layer, CockroachDB over a KV API**: two transaction
  protocols plus the keyspace problem above
* **Postgres over an Aspen page server (Neon-style)**: still a single primary writer, like SQLite, for far more work
* **H2, HSQLDB, Derby**: single-writer file stores, no better than SQLite

## Native engine design

### Layout

* **Catalog**: schemas, tables, indexes and partitions as Aspen objects; each table names its partitions' roots and
  its indexes. Created by transactions that also store the new pointers (the allocation rule in `CLAUDE.md`)
* **A structure per table partition and per index, never one shared keyspace.** A table is N partitions, each with its
  own root, placed on chosen pools and migrating freely with its stores. Scale comes from pointers, as in the rest of
  Aspen. The index trees can likely reuse the TKVL node machinery (`TierEngine`); the data model above them changes
* **Rows clustered by primary key** in KeyValue leaf objects, one key per row whose value is the whole row (not one key
  per column)

### Stable row identity

An ObjectPointer survives updates and store migration, unlike a Postgres tuple id or an LSM key. The engine uses it:

* **Secondary index entries** hold the primary key plus a hint, the pointer of the leaf that held the row. A lookup
  reads the hinted leaf directly; the existing `WithinRange` requirement catches a stale hint at commit for free, and
  a descent by primary key is the fallback. This is the idea of Oracle's guessed rowids in index-organized tables
* **Large rows and blobs** get their own objects (or chunk manifests), and indexes point at them directly
* **Foreign-key columns** may cache the target's pointer, so a join is one direct read, with the key as fallback
* Updating a column no index covers never touches an index

### Concurrency

* **Row-level concurrency inside a leaf.** Per-key revisions and `SharedKeyGuard` let two transactions update or read
  different rows of one leaf without colliding
* **Indexes and constraints in the same transaction.** Secondary indexes, UNIQUE (a `DoesNotExist` on the index key)
  and foreign keys are maintained and checked atomically with the row write. No index lag, no asynchronous repair
* **Serializable isolation.** The engine knows every read it makes, so it declares every guard itself: the optional
  mode in `docs/ACID.md`. The missing core piece is shared range guards (predicate locks over a key range) to block
  phantoms; a SQL engine is the strongest reason to build them. Read-only statements use the settled validation pass
  and skip Paxos
* **Hot spots by design.** Default to HLC- or UUID-based keys, or sequences per partition; append-heavy tables (logs,
  events) use RandomAccessReedSolomon append objects

### Background work

* **Durable Tasks** for online schema changes, index backfills and reclaiming space after deletes: each step one
  exactly-once transaction
* **Finalization actions** only for what they already do well (node splits and joins, fast cleanup), never index
  maintenance, which must be atomic with the row write
* **Later, mixed workloads**: a Durable Task compacts cold row groups into immutable column-chunk objects on
  erasure-coded pools, read by column with ranged reads

## Suggested path

1. SQLite sidecar VFS, including atomic commits across databases (`sqlite.md`)
2. Iceberg catalog for analytics (`iceberg.md`)
3. In Aspen itself: shared range guards and the serializable transaction mode (`docs/ACID.md`). Useful whichever
   engine wins
4. Calcite engine prototype: one partitioned table, a primary key, one secondary index, serializable isolation.
   Benchmark it against the SQLite VFS on the same workload

## Open questions

* How much SQL the prototype needs (joins, subqueries, DDL) before the comparison with the SQLite VFS is meaningful
* Whether secondary-index hints or per-row objects give better performance for typical row sizes
* The shape of shared range guards: per-leaf key ranges, their lock class against K/N writers, and their cost when an
  object holds none (it must be zero)
* Whether snapshot isolation with HLC-stamped versions is worth offering beside serializable, given its storage cost

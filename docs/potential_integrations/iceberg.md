# Apache Iceberg on Aspen

This document sketches how Aspen could serve as the catalog for Apache Iceberg tables and, optionally, as the
storage under their files. It is a guide for future work: none of it exists yet. Statements about Iceberg's spec and
libraries (file contents, interface names, REST endpoints, requirement kinds) were written from memory and should be
checked against the current Iceberg spec and source before implementation.

## What Iceberg is

Iceberg is an **open table format**: a specification for laying out a table's data and metadata as files on storage,
plus libraries implementing it (Java reference implementation, PyIceberg, iceberg-rust, iceberg-go). There is no
Iceberg server. Query engines (Spark, Trino, Flink, DuckDB and others) embed a library and do all the work.

### A tree of immutable files under one mutable pointer

```
catalog:  "db.orders"  -->  current metadata file          (the only mutable piece)
                               |
metadata file (JSON)  schemas, partition specs, sort orders, snapshots, branches/tags, properties
                               | current snapshot
manifest list (Avro)  one per snapshot: its manifests, with partition summaries
                               |
manifests (Avro)      data and delete files, with partition values and column statistics
                               |
data files            Parquet / ORC / Avro, plus delete files
```

* **Reads** walk the tree from the current metadata file, using partition values and column statistics to skip files
* **Writes** write new data files, then new manifests and a manifest list, then a new metadata file, and finally ask
  the catalog to swap the table's pointer from the old metadata file to the new one, only if it is unchanged. If
  another writer committed first, the engine reapplies its changes on the new state and retries

In short, an Iceberg table is a copy-on-write persistent data structure whose root is swapped by compare-and-swap,
built over object stores that offer no transactions of their own.

### The catalog

The spec needs somewhere to keep `table name -> current metadata file` with an atomic compare-and-swap; Iceberg does
not provide it. Existing catalogs include Hive Metastore, AWS Glue, Nessie, Apache Polaris and JDBC databases. The
**REST catalog spec** is an open HTTP API that lets any engine talk to any catalog service that implements it.

Inside the Java library, two interfaces are what a backend implements:

* `Catalog` (with its table-operations classes): the pointer and its commits
* `FileIO`: reading and writing data, manifest and metadata files

## Where Aspen fits

Iceberg's design is close to Aspen's own model, a tree of pointer-linked objects whose root is updated by
transactions. That suggests three roles, from most to least worthwhile:

1. **The catalog** (strongest fit): Aspen holds every table's root pointer, and a commit is one Aspen transaction.
   Commits across several tables become one transaction, which few existing catalogs can do atomically
2. **Storage under the files** (reasonable fit): every file is immutable and written once, which suits erasure-coded
   pools. The value is mostly operational; engines still find files by path
3. **The metadata tree stored natively with pointers instead of paths** (not recommended): elegant, but no engine
   could read the table. Iceberg's value is that every engine reads the same spec-conformant files

Aspen provides the catalog and, optionally, the storage. It does not replace the format.

## Role 1: the catalog

Aspen can be offered as a catalog in two ways:

* A Java `Catalog` implementation that JVM engines load directly
* A service implementing the REST catalog spec, built on that implementation, which reaches every engine (including
  PyIceberg and DuckDB) without an Aspen jar. This is the recommended delivery

Either is an ordinary Aspen application in its own repository, using the public `client` API only.

### Layout

* A TKVL tree of namespaces; per namespace, a TKVL tree from table name to a **table object**
* The table object holds the current metadata location, the recent metadata log and the table UUID. Views, if
  supported, get their own objects in the same trees
* **Create table** allocates the table object and inserts its pointer into the namespace tree in one transaction
  (the allocation rule in `CLAUDE.md`)
* **Rename** is a delete and an insert in one transaction, even across namespaces
* **Drop** lowers the table object's refcount and removes its tree entry; purging files is a separate step
* Namespace properties live in the namespace tree's entries or a per-namespace object

### Single-table commits

A REST commit carries requirements (e.g. current snapshot is X, schema id is Y, table UUID is Z) and updates. The
catalog:

1. Reads the table object and its current metadata file
2. Checks Iceberg's requirements against that metadata
3. Applies the updates and writes the new metadata file
4. Commits one Aspen transaction with a revision requirement on the table object, updating its metadata location.
   That update is the pin (`CLAUDE.md`, pin rule)

A collision returns Iceberg's commit-failed response, and engines already rebase and retry. A failed commit leaves
the new metadata file orphaned; delete it on failure where possible.

With the Java `Catalog` route, the engine performs steps 1 to 3 itself and the catalog performs step 4.

### Multi-table commits: the headline feature

The REST spec has a transaction-commit endpoint that applies updates to several tables atomically. With Aspen, the
catalog runs steps 1 to 3 per table, then commits one Aspen transaction carrying a revision requirement and an update
for every table object. Each object appears once, as Aspen requires.

This enables consistent writes across fact and dimension tables, atomic table swaps, and multi-table pipeline steps
that land together or not at all.

### Contention

Per-table commit rates are modest, even for Flink streaming (one commit per checkpoint, every few seconds). Many
concurrent writers to one table collide, and collisions are expensive in Aspen, but Iceberg already assumes
optimistic retries. Measure a high-concurrency single-table workload before advertising it.

## Role 2: storage under the files

JVM engines can load an Aspen `FileIO`; non-JVM engines need an S3-compatible gateway on Aspen. The `FileIO` design:

* **Immutable files** suit erasure-coded pools: no collisions, no ranged writes, caches never go stale
* **Large files need a chunked layout.** Data files are often 128 to 512 MB, above `maxSliceSize`. A file is a
  manifest object listing chunk objects. Chunks are written as data streams in; the final transaction writes the
  manifest and the path-index entry, linking everything. Decide how chunks written before a crash are found and
  freed (they must be linked from somewhere at allocation, per the allocation rule, e.g. a per-writer in-progress
  object)
* **Seekable reads** (Parquet footer, then column chunks) map to manifest lookup plus ranged reads within chunks on
  RandomAccessReedSolomon or Replication pools (`client/CLAUDE.md`)
* **Path index.** Iceberg chooses a file's location before writing it, and an ObjectPointer exists only after
  allocation, so `FileIO` keeps a `path -> pointer` TKVL index. Files never change, so lookups are cacheable forever
* **Prefix listing** is a TKVL range scan of the index; orphan-file cleanup depends on it
* **Delete** lowers refcounts of the manifest and its chunks and removes the index entry

## What the integration gains and its limits

Gains:

* Atomic multi-table commits
* A strongly consistent, highly available catalog with no Hive Metastore or relational database to run
* Optionally, table files on erasure-coded pools whose stores move freely between machines

Limits:

* Engines write data files before the catalog commit, so failed commits leave orphan files for cleanup. Executors
  write files over minutes on many hosts, so the files cannot share the commit transaction. This stays as it is
* Engines reach files through paths, so pointer locality matters little. The win is transactions, not addressing

## Suggested phases

1. Java `Catalog` and REST catalog service with single-table commits, data files on any existing S3 store. Pass
   Iceberg's catalog test suite. Useful on its own: a consistent catalog for existing lakes with no metastore to run
2. Atomic multi-table commits through the transaction endpoint
3. Aspen `FileIO` with chunked files, path index and ranged reads; benchmark Parquet scans in Spark or Trino
4. S3 gateway, if non-JVM engines need direct data access

## Open questions

* Which REST spec endpoints and requirement kinds must be supported first, and whether views are in scope
* Whether the catalog keeps metadata JSON files on storage (spec-conformant, readable by other tools) or holds table
  metadata natively in Aspen objects and serves it over REST
* Chunk layout details: chunk size, and cleanup of chunks from writers that crash mid-file
* Authentication and authorization for the REST service, and whether it vends any credentials
* Pool placement: catalog trees on replicated pools, data chunks on erasure-coded pools

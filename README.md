<p align="center">
  <picture>
    <!-- Displayed when GitHub user is in Dark Mode -->
    <source media="(prefers-color-scheme: dark)" srcset="assets/aspen-logo-dark.svg">
    <!-- Displayed when GitHub user is in Light Mode -->
    <source media="(prefers-color-scheme: light)" srcset="assets/aspen-logo-light.svg">
    <!-- Fallback for renders that do not support <picture> -->
    <img alt="Project Logo" src="assets/aspen-logo-dark.svg" width="450">
  </picture>
</p>

<h3 align="center">A general-purpose distributed data platform.</h3>

---

## What it is

Aspen provides a general-purpose distributed data management platform for building higher-level
distributed applications. It takes a unique approach to solving the problem of managing distributed
data at scale that provides both application designers and runtime operators with unprecedented
degrees of flexibility.

Rather than trying to be the best solution for a single domain, Aspen instead aims to be a good
solution across many domains. You can use it to build a 
[distributed file system](https://github.com/aspen-ddp/amoebafs), an 
[S3 object storage system](https://github.com/aspen-ddp/amoebas3), a 
[relational database](https://github.com/aspen-ddp/amoebasqlite), a 
[graph database](https://github.com/aspen-ddp/amoebagraph), an 
[event logging system](https://github.com/aspen-ddp/amoebaevents)... pretty much any kind of system you 
can imagine. Due to Aspen's general-purpose nature, it may not match the performance of a system designed
specifically for its niche. You won't, for example, be able to build an event streaming system on
Aspen to rival Kafka. However, Aspen does do one thing better than almost anyone else and that's
**integration between various applications**.

## The problem almost nobody solves

Here's a routine request: *close a customer's account.*

Delete their files from the object store. Remove their rows from the database. Publish an "account 
closed" event. Three systems, three APIs, three failure modes, and **no way to make them agree**.

If the search cluster times out after the files are gone, you're left half done. So you build an
outbox table, a saga, a retry queue, an idempotency layer and a reconciliation job, and then you test
them against every way each of the three systems can fail. Every feature that crosses a system boundary
needs another one of these. Your ops team, meanwhile, learns three different ways to replicate,
rebalance, back up and recover.

This is the price of building distributed applications by **composition**. The only alternative so far
has been to build your own distributed system from scratch, solving consensus, replication,
erasure coding, transactions and disk-failure recovery yourself.

## Aspen is the third option

Aspen is a distributed data platform that the higher-level systems are built *on*. File systems, block
devices, graph databases, search indexes, queues and tables become **libraries** over one shared
substrate of transactional objects, instead of separate clusters that can't talk to each other.

Because they share one data model and one transaction model, **they integrate by default**:

```scala
// One Aspen transaction spanning three applications' data
def sign(id: Int, pdf: Array[Byte]): Future[Unit] =
    db.transact: (conn, tx) =>
      given Transaction = tx
      for
        stored <- s3.prepare(Put(bucket, pdfKey(id), pdf))
        _ <- auditLog.prepareAppend(List(signedEvent(id).getBytes))
        _ = markSigned(conn, id, etagOf(stored.head))
      yield
        ()
```

All of it commits, or none of it does. No outbox, no saga, no two-phase-commit coordinator to run.
If a host crashes halfway through, nothing is half applied. And this isn't just theoretical pseudocode.
It's an [integration test](https://github.com/aspen-ddp/aspen-integration-tests) between real 
applications built on Aspen.

The same goes for things composition makes very hard:

* **Pointers across applications.** A graph vertex can hold a direct pointer to a file's inode, and an
  index entry can point straight at a block-device extent. They're all just Aspen objects.
* **Requirements across applications.** Commit a search-index update *only if* the file it describes
  hasn't changed since you read it.
* **Exactly-once workflows across applications.** A
  [durable task](docs/Architecture.md#durable-tasks) that steps through several systems records each
  step in the same transaction that does the work, so a crash resumes it without doing anything twice.
* **One operational model.** One cluster, one set of storage pools, one repair and rebuild process,
  whether the data underneath is a file system, a disk image or a graph.

## How it works, in four ideas

1. **Transactional objects.** All data lives in objects. Transactions update many objects at once and
   are atomic, consistent and durable, and serializable over the object states they declare as
   requirements ([where that differs from full ACID](docs/ACID.md)).
2. **Pointers, not shards.** Allocating an object returns a small binary pointer that encodes where it
   lives. Embed pointers in other objects to build distributed data structures, much as you would with
   pointers in memory. There's no consistent hashing and no resharding.
3. **Storage pools.** Each pool chooses replication or erasure coding (Reed-Solomon) for the objects
   allocated in it, so one application can keep hot metadata triple-replicated and bulk data
   erasure-coded.
4. **Movable data stores.** The stores holding a pool's data are logical. They migrate between
   machines, drives and data centers while the system runs.

## New answers to old problems

Nearly every distributed data system decides where data lives by hashing or range-partitioning a key.
That choice shapes everything built on top: the key picks the shard, a node owns the shard, and the
only data structure is the partitioned map. Many problems in distributed systems are hard *because*
of that choice, and the workarounds become part of the application.

Aspen doesn't make that choice. An object lives wherever its pool's stores are, and its pointer says
where that is. That opens up approaches that are impractical, or impossible, when data is sharded:

* **Build the data structure the problem needs.** A sharded store gives you a map, so everything
  gets encoded into keys. With Aspen you build B-trees, linked lists, logs or trees of immutable
  blocks, joined by pointers just as they would be in memory. A pointer leads straight to its object,
  with no hash ring or lookup service in between.
* **Treat placement as a design decision.** Keep related data together, or split one structure
  apart. The top tiers of a B-tree can sit on NVMe in one rack while its leaves are erasure-coded
  across spinning disks in several sites. `/regions/sacramento` can live physically in Sacramento.
  When the office moves, rename the folder to `/regions/dallas` and migrate its stores to Texas, with
  no downtime.
* **Make growth an operational choice.** In a hash-partitioned system, the partitioning scheme
  decides what moves when nodes are added, and applications often design their keys around it. In
  Aspen, data moves as whole stores, and the application never notices: its pointers stay valid
  wherever a store goes. Aspen keeps the stores in a device set evenly loaded, and operators choose
  which devices belong to which sets. That lets them isolate workloads and decide how much data moves
  as a deployment grows from one machine to several sites. These are run-time decisions for each
  deployment, not problems every application must solve in its design.
* **Separate compute from data.** In a sharded system, the node that owns a shard serves it. Aspen
  objects can be read and updated from any host, so work can move freely. A
  [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen) index writer moves to another host
  without copying the index, and readers on any number of hosts read it in place.
* **Transact without shard boundaries.** Sharded systems make transactions within one shard cheap and
  treat transactions across shards as an expensive exception, so the shard layout leaks into the
  application's design. Aspen has no such boundary: a transaction involves the stores holding the
  objects it touches, wherever they are.

## It takes care of itself

* **Self-healing.** Missed updates are repaired automatically. Lost stores are rebuilt while the
  system runs. Hosts can be killed at any moment without losing committed data, because there is no
  clean shutdown path to depend on.
* **Self-hosting.** Aspen's own metadata, error logs and repair tracking are Aspen objects and
  transactions. The platform runs on what it gives you.

## Built on Aspen

Each of these is an ordinary library over Aspen's public API, in its own repository, and they can
all share one Aspen system:

| Project | What it is |
|---|---|
| [AmoebaFS](https://github.com/aspen-ddp/amoebafs) | A distributed file system served over NFSv4.1 |
| [amoebadisk](https://github.com/aspen-ddp/amoebadisk) | Replicated or erasure-coded virtual block devices, exported over iSCSI |
| [amoebas3](https://github.com/aspen-ddp/amoebas3) | An S3-compatible object store. Applications on Aspen can also change its objects inside their own transactions |
| [amoebasqlite](https://github.com/aspen-ddp/amoebasqlite) | SQLite databases stored in Aspen, where SQL changes can commit in the same transaction as any other Aspen data |
| [AmoebaEvents](https://github.com/aspen-ddp/amoebaevents) | An event log library for audit trails, work queues and change feeds: durable, consecutively numbered events that all readers see in one order |
| [AmoebaGraph](https://github.com/aspen-ddp/amoebagraph) | A transactional graph database library |
| [amoebagraph-tinkerpop](https://github.com/aspen-ddp/amoebagraph-tinkerpop) | An Apache TinkerPop provider: run Gremlin over AmoebaGraph, embedded or through Gremlin Server |
| [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen) | Apache Lucene indexes stored in Aspen instead of on local disk, with writers that can move between hosts |
| [lucene-aspen-opensearch](https://github.com/aspen-ddp/lucene-aspen-opensearch) | An OpenSearch plugin that stores each shard once in Aspen, replicated or erasure coded, as an alternative to OpenSearch's full copy per replica. Replicas, failover and relocation copy no data, nodes need no RAID or disk headroom, and acknowledged writes survive the loss of every OpenSearch node |
| [lucene-aspen-elasticsearch](https://github.com/aspen-ddp/lucene-aspen-elasticsearch) | An Elasticsearch plugin that does the same for Elasticsearch, as a self-hosted alternative to its stateless mode. Currently needs a [fork of Elasticsearch](https://github.com/aspen-ddp/lucene-aspen-elasticsearch#project-status) |

Design sketches for [Apache Iceberg](docs/potential_integrations/iceberg.md),
[JuiceFS](docs/potential_integrations/juicefs.md), and [Apache Pekko](docs/potential_integrations/pekko.md)
show where this could go next.

## The honest trade-off

Aspen aims to be **good at many things rather than the best at one**. A file system built on Aspen
won't beat a purpose-built one in every benchmark. Few deployments need that last 20%, though, while
almost all of them pay the cost of integration and operating several clusters.

Think of Aspen as doing for distributed data what Python did for web development. Nobody writes web
platforms in C anymore. That isn't because C is slow. It's because the higher-level tool makes the
hard parts easy and runs fast enough.

To use Aspen well, you need to understand its model: it's a foundation you design on, not a black box.
The docs below are written for exactly that.

## Try it

You need JDK 22+ and sbt.

```bash
git submodule update --init --recursive
```

```bash
sbt compile
```

Bootstrap a single-host system. The pool uses 3-way replication, with read and write thresholds of
2 and 3:

```bash
./aspen bootstrap /tmp/aspen-test/bootstrap-host bootstrap-host 127.0.0.1 replication 2 3 3 --output-client-config /tmp/aspen-test/aspen-client-config.yaml
```

```bash
./aspen host /tmp/aspen-test/bootstrap-host
```

Next, mount a file system with [AmoebaFS](https://github.com/aspen-ddp/amoebafs#nfs-server-demo)
or create a virtual disk with the
[amoebadisk guide](https://github.com/aspen-ddp/amoebadisk/blob/main/docs/amoebadisk-tcmu-setup.md).
The [Operation guide](docs/Operation.md) covers adding hosts, devices and pools, and explains why the
client config should be treated as a secret.

To build your own application, run `sbt publishLocal` and depend on
`"io.github.aspen-ddp" %% "aspen" % "0.6-SNAPSHOT"`. Aspen isn't on a public repository yet. Its test
fixtures, which run a whole Aspen system in memory, are published too
(`% "compile->compile;test->test"`).

## Learn more

* **[Usage Guide](docs/UsageGuide.md)** starts with a guided tour of allocating, linking and
  transactionally updating objects, then covers durable tasks and the built-in distributed B+tree.
* **[Architecture](docs/Architecture.md)** explains how Aspen works and the design trade-offs behind it.
* **[ACID](docs/ACID.md)** describes exactly what isolation Aspen provides today.
* **[IDA](docs/IDA.md)** covers replication and erasure coding, and how to choose thresholds.
* **[Operation](docs/Operation.md)** explains how to bootstrap, grow and run a deployment.

# Apache Pekko on Aspen

This document sketches a set of Apache Pekko plugins that store persistent actor state in Aspen. It is a guide for
future work: none of it exists yet. Statements about Pekko's SPIs were written from memory and should be checked
against the current Pekko documentation and source before implementation.

## Shape of the integration

Pekko already has pluggable extension points for persistence, coordination and projections. The integration is a set
of plugins for them, in its own repository like AmoebaFS, using Aspen's public `client` API only (applications are
ordinary users; see `CLAUDE.md`). Pekko is Scala and JVM, so no language bridge is needed.

| Pekko SPI | Aspen fit |
|---|---|
| Durable State (`DurableStateUpdateStore`) | Excellent: nearly a direct mapping |
| Event journal (`AsyncWriteJournal`) | Very good, with free split-brain fencing |
| Snapshots (`SnapshotStore`) | Very good |
| Coordination `Lease` | Good |
| Projections (exactly-once offsets) | Excellent when the projection target is in Aspen |
| Persistence Query by tag or slice | Hard: the one real design problem |

## Locating an entity

Each persistenceId has a **head object**, found through a TKVL tree keyed by persistenceId. The plugin caches
persistenceId to pointer. The first write for an entity allocates its head and inserts the pointer into the tree in
the same transaction (the allocation rule in `CLAUDE.md`).

Open choice: one tree per plugin instance, or one per entity type, so that types can live on different pools.

## Durable State

`upsertObject(persistenceId, revision, value, tag)` is already compare-and-set.

* One object per entity holds Pekko's revision number, the serialized value (serializer id, manifest, payload) and
  the tag. For Durable State the head object can simply be this object
* An upsert requires the object's Aspen revision and updates the object; the update is the pin (`CLAUDE.md`, pin
  rule). The plugin knows the Aspen revision after each of its own commits, so normal operation needs no extra read
* A collision means another writer won; report it as the revision-mismatch failure Pekko expects
* `deleteObject` lowers the refcount and removes the tree entry in one transaction
* Values larger than the pool's `maxSliceSize` need a chunked layout; decide whether to support them or reject them

This is the smallest plugin and the place to start.

## Event journal

### Layout

* **Head**: highest sequence number, `deletedTo`, and pointers to segment objects. A long journal keeps its segment
  index in a per-entity TKVL keyed by starting sequence number instead of in the head
* **Segments**: DataObjects of length-prefixed event records (sequence number, writer UUID, serializer id, manifest,
  payload, HLC timestamp, tags). A segment is sealed when it nears the pool's `maxSliceSize` and a new one is
  allocated and linked from the head in the same transaction
* Segments live on Replication or RandomAccessReedSolomon pools, which support appends and ranged reads
  (`client/CLAUDE.md`)

### Writes

* Each `AtomicWrite` is one Aspen transaction: append its events to the current segment and update the head with a
  requirement on the head's revision. Check whether an append with a revision requirement is itself a pin; the head
  update is in any case
* Do not pack several persistenceIds into one Aspen transaction: each `AtomicWrite` must succeed or fail on its own,
  and a collision on one would fail all. Run them concurrently instead
* A persistent actor stashes messages while a persist is in flight, so one actor's throughput is bounded by commit
  latency. `asyncWriteMessages` receives batches, and `persistAsync` serves actors that need more

### Split-brain fencing

Cluster Sharding should keep one live actor per persistenceId, but a split brain can produce two. With the head
revision requirement, the stale actor's next persist collides and fails, and Pekko stops it. Collisions on the head
therefore occur only in this abnormal case.

### Replay, highest sequence number, delete

* `asyncReadHighestSequenceNr` reads the head
* `asyncReplayMessages` reads the head, then segments from `fromSequenceNr` with ranged reads, honouring `max` and
  `deletedTo`
* `asyncDeleteMessagesTo` advances `deletedTo` and lowers the refcount of segments wholly below it, in one transaction

## Snapshots

* Saving a snapshot allocates an object, ideally on an erasure-coded pool for large state, and links its metadata
  (sequence number, timestamp, pointer) from the head, in one transaction
* That same transaction may also advance the journal's `deletedTo`, giving an atomic snapshot-and-truncate
* `loadAsync` with selection criteria reads the head's snapshot list; deletes lower refcounts and update the list
* Snapshots above `maxSliceSize` need chunking across several objects

## Lease

Implements Pekko's coordination `Lease` (acquire, release, check), used by the Split Brain Resolver's lease-majority
strategy and for singleton or shard fencing.

* One object per lease name holds the owner and an HLC expiry (`common.HLCTimestamp`; HLC is for cross-host time
  comparisons)
* Acquire, renew and release are transactions with a revision requirement on the lease object
* Lease traffic is low-rate, so contention is irrelevant
* Work out how the holder learns it has lost the lease (renewal failure, local expiry check) so `checkLease` is safe

## Projections

A projection handler that writes its results to Aspen objects commits those writes and its offset in one transaction:
exactly-once processing with no idempotency tricks. This is the integration's strongest selling point, but it applies
only when the projection's target data is in Aspen. Each object may appear only once per transaction, so a handler
batch must coalesce writes to the same object.

## Persistence Query

### By persistenceId (easy)

`eventsByPersistenceId` and `currentEventsByPersistenceId` read the head and segments, then poll the head for live
streams. Aspen has no push notifications, so the poll interval sets query latency.
`currentPersistenceIds` scans the persistenceId tree.

### By tag or slice (hard)

`eventsByTag` and `eventsBySlice` need an ordered stream across many entities. A single global tag log would be a
hot object, and collisions are expensive in Aspen. The approach of the Pekko R2DBC plugin looks right:

* Index entries go into objects keyed by `(slice, HLC time bucket)`, written in the same transaction as the events.
  Contention is limited to entities in the same slice and time window
* Offsets are an HLC timestamp plus sequence number. Readers wait a settle window before treating a time range as
  complete, since a transaction can commit after a later-stamped one becomes visible; size the window from Aspen's
  commit and timestamp behaviour
* Alternative: write the index asynchronously, at least once, via a Durable Task or finalization action. This keeps
  index writes out of the commit path at the cost of lag

Indexing synchronously or asynchronously is the main open design question.

## Practicalities

* Run Pekko's plugin TCKs (`JournalSpec`, `SnapshotStoreSpec`, and the Durable State equivalents) against each plugin
* Complete Aspen futures onto a dedicated Pekko dispatcher, never doing work on client callback threads
* Configuration: the Aspen client config path, the pools for heads, segments and snapshots, and the tree pointers'
  location, through standard Pekko plugin config
* Use Aspen's own test fixtures (`IntegrationTestSuite`, `TestNetwork`) for integration tests

## Suggested phases

1. Durable State plugin
2. Journal and snapshot store, passing the TCKs
3. Lease
4. `eventsByPersistenceId`, `currentPersistenceIds`, and exactly-once Projections
5. Tag or slice queries, after settling the indexing design

## Open questions

* Synchronous or asynchronous tag/slice indexing, and the settle window
* Whether appends with revision requirements count as pins, or whether every write needs the head update
* One persistenceId tree per plugin or per entity type, and pool placement for heads, segments and snapshots
* Handling of values and snapshots larger than `maxSliceSize`

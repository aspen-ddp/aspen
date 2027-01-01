# Usage Guide
This document will give you a brief introduction to the main Aspen classes and how to use them.
The [Architecture](Architecture.md) document needs to be read in order to fully understand how
to properly use Aspen to build distributed applications. It's rather long and involved though so
for those just looking to get the gist of what Aspen is and how to use it, the next section provides
an extremely condensed overview.

**Note:** Aspen is written in Scala and implemented in terms of the standard Future library. For
those unfamiliar with Scala or asynchronous programming using Scala Futures, the following code
will look a little weird. If you just look at it as oddly structured pseudo code though, you 
should be able to understand the key points.

## Architecture Crash Course
Aspen is all about building and using distributed data structures. Objects allocated in Aspen
result in a small, binary pointer that must be used to read the object's contents and metadata.
All objects are allocated and modified using transactions that can update multiple objects
simultaneously. Either all the objects are updated or none of them are. A transaction is isolated
from others only for the object states it names as requirements: Aspen does not track what a
transaction read. Reading back several objects with ordinary reads can show some updated by a
transaction and others not yet, while `client.readSnapshot` returns them all as of one moment. See
[ACID.md](ACID.md) for the details.

Objects are allocated from StoragePools that define the replication/erasure-coding strategy for
objects within the pool. These can vary between StoragePools and is a tunable design parameter.
The DataStores that comprise the pool and store the actual object data are not fixed in location
and can be moved on-the-fly to different geographical locations and backing storage media.

**Key Concept:** DataStore placement is a critical performance tuning nob. For low-latency data
lookups on a distributed B+ Tree, put the upper tiers of the tree in co-located, NVMe backed
media. The bulk data can go on cheaper spinning disks spread across the country.

**Key Concept:** Application design and operational runtime are intertwined yet distinct. Your
application can be designed to put upper tiers on co-located, NVMe media but a deployed instance
of your application can start off on a single host and a single storage device. The application
will function just fine, you just won't have the ideal reliability and performance. Your ops team
can incrementally grow your deployment as performance needs rise until they ultimately implement
the hardware to back your ideal deployment strategy.

**Key Concept:** DurableTasks - These are crash-proof, long-running operations that can provide
exactly-once operational guarantees. An example of such a task is deleting a file in AmoebaFS.
This is a multi-step operation that must delete the file content, which could take a very long time 
for a multi-terabyte file, and must properly deallocate the inode when the operation is complete. Aspen
provides a basic distributed processing service that ensures that if the host running your DurableTask
fails, another will pick it up and resume operation relatively quickly.

**Key Concept:** Aspen is self-hosting in that it is implemented largely in terms of itself. All 
metadata needed to define and operate an Aspen system is stored within the system itself. There are
no external metadata servers or databases. It is entirely self-sufficient.

**Key Concept:** Aspen prefers waiting over failing. If the hosts holding an object are unreachable, a read waits until
they return, for as long as that takes, unless you ask for a [timeout](#timed-reads). Transactions are different. Each is
decided within about 20 seconds or its [outcome is reported as unknown](#transaction-outcomes).

One last item is the Radicle. This is the name for the root object in an Aspen system from which all
other objects can be found. All Aspen systems are effectively a giant distributed graph structure and
the Radicle is the root object from which all others can be found.

This should be enough to get you going but to really understand what's going on, read through 
the [Architecture](Architecture.md) document.

## Key Classes & Concepts
Despite being a fairly large project, the end-user API for developing applications on top of Aspen is
actually quite small. The following sections describe the most important classes that end-users will
interact with along with some of the important concepts concerning their use.

### AspenClient
The AspenClient class is the primary interface to an Aspen system. It provides several essential
functions.
* Exposes an ExecutionContext for use with the Future API
* read() methods for reading objects stored in the system, including parts of objects
* Creates new transactions via the newTransaction() method
* Access to system metadata
* Creates ObjectAllocator instances for allocating new objects from groups of StoragePools
  (Read the [Architecture](Architecture.md) for more information on why this is important)
* Provides registries for storing and retrieving the ObjectPointers to your application's root objects
* Provides the ability to register DurableTasks and [DurableServices](#durable-services)
* Provides a BackgroundTaskManager for scheduling polling operations and other periodic operations
* Sends and receives [gossip](#gossip): small best-effort messages to every other client
* Sends and receives [client-to-client messages](#client-to-client-messages): the same, directly to one other client
* Writes to and reads from the [system event log](#system-event-log)

AspenClient also provides a few convenience mechanisms that continually retry operations in the
event of failure. The retries employ and exponential backoff mechanism to prevent overloading the
system. Two such methods are `transactUntilSuccessful` and `transactUntilSuccessfulWithRecovery`. The 
first just continually retries transactions until they eventually succeed. The "WithRecovery" variant
passes the Throwable that caused the transaction to fail to a handler mechanism that can take corrective
action and/or abort the retry loop if it determines that success is impossible. Failing the handler's Future, or throwing,
does not end the loop unless the error is a `StopRetrying`. `StopRetrying.unlessCollision` is a ready-made handler that
retries only the failures that a retry can fix. See [Transaction outcomes](#transaction-outcomes).

### Timed reads
By default a read never gives up. It keeps retrying until it restores the object or hits an error that retrying
cannot fix, such as the object not existing. This keeps error handling simple in the general case: when a network
partition or downed hosts make the stores unreachable, the application just freezes until they are restored, then
carries on as if nothing happened. There is no "the read failed, now what?" path to write.

Sometimes giving up is the better choice, for example a status page that should show "unavailable" rather than
hang, or a background scan that should skip an unreachable object and move on. For those cases,
`client.withReadTimeout(d)` returns a reader with every read method of the client (`read`, `readKeys`,
`readRange`, `readMetadata`, ...), whose reads fail with `ReadTimeout` after `d`. A timed-out read stops retrying,
so nothing keeps running in the background. A `ReadTimeout` means only that no answer arrived in time: unlike
`InvalidObject`, it says nothing about whether the object exists.

```scala
given ExecutionContext = client.clientContext

// Reads through `patient` give up after half a second rather than waiting for the stores to come back
val patient = client.withReadTimeout(500.millis)

def readIfAvailable(ptr: KeyValueObjectPointer): Future[Option[KeyValueObjectState]] =
  patient.read(ptr).map(Some(_)).recover:
    case _: ReadTimeout => None // no answer in time; the object may well exist
```

This example runs as a test (`src/test/scala/io/github/aspen_ddp/aspen/examples/TimedReadsSuite.scala`), which shows
it returning the object while the stores are reachable and `None` while every store is silent.

### DataObject & KeyValueObject
Objects come in two flavors: Data and KeyValue. Both share the same metadata of ObjectRevision,
ObjectRefcount, and HLCTimestamp. The ObjectRevision is just the UUID of the last transaction to
successfully update the object and HLCTimestamp is the time that transaction started. The refcount is
exactly that. It's just a number for tracking reference counts and when a transaction sets it to zero, 
the object is deleted.

DataObjects are just binary blobs. KeyValueObjects are what the name implies. A collection of key-value
pairs. Each KeyValue pair has an associated ObjectRevision and HLCTimestamp and Transactions may target
them individually. Of critical importance is that Transactions operating on disjoint sets of kv pairs
will not conflict with each other. This makes them extremely useful for the efficient implementation of
certain data structures but they come at a cost. Their storage efficiency is poor and they require
significantly more overhead to use. Prefer using DataObjects and fall back to KeyValueObjects only as
needed.

Not every operation needs the whole object. `readKeys` and `readKeyRange` read some of the pairs in a KeyValueObject, and
`readMetadata` reads no content at all. For DataObjects in pools that use the `Replication` or `RandomAccessReedSolomon` IDA,
there are also byte-range operations that transfer little more than the bytes involved:

```scala
def appendRecord(ptr: DataObjectPointer, record: Array[Byte]): Future[Unit] =
  client.readAppendPosition(ptr).flatMap: position =>
    client.transact: tx =>
      tx.append(position, record)
      Future.unit

def patch(ptr: DataObjectPointer, offset: Int, data: Array[Byte]): Future[Unit] =
  val write = RangedWrite(offset, data)
  client.readRangedWriteState(ptr, List(write)).flatMap: state =>
    client.transact: tx =>
      tx.rangedWrite(state, write)
      Future.unit

def readMiddle(ptr: DataObjectPointer): Future[Array[Byte]] =
  client.readRange(ptr, 4096, Some(1024)).map(_.data.getByteArray)
```

Both writes require the revision that was read, so they abort if the object has changed in the meantime. `append` returns
the next append position, which saves a read when appending repeatedly. In `ReedSolomon` pools, these operations fail with
`AppendNotSupported`, `RangeWriteNotSupported` and `RangeReadNotSupported`.

### Transaction
Transactions are used for all object allocations and updates. DataObjects support simple overwrite
operations while KeyValue objects support more complex operations. Transactions also specify a list 
of requirements that must be met in order for the Transaction to successfully commit. This includes 
things like the ObjectRevision of a DataObject must exactly match a given value, a Key must not exist
within a KeyValue object, or the HLCTimestamp on a key must be greater or lower than a certain value.

The Transaction class records the set of object updates and transaction requirements that should be 
applied and, when everything is ready, the `def commit(): Future[HLCTimestamp]` method is used to 
attempt to commit the transaction.

**Note:** An object can only be updated once per transaction. A second attempt to modify the same
object will abort the Transaction and throw an exception.

**Note:** To reduce visual clutter, Transaction instances are usually passed via implicit arguments
similar to how ExecutionContexts are implicitly passed for Future callback handling. So, in the code
snippets below, note that the transactions are being used even though they aren't being explicitly passed
to the functions that require them.

#### Every transaction needs a pin
Networks can deliver a message twice. To ensure that a transaction can never be applied twice, at least one of its writes
must invalidate one of its own requirements. Such a write is called a *pin*. These are pins:

* Overwriting, appending to, or range-writing a DataObject, all of which require the object's current revision
* `bumpVersion`, which changes an object's revision and nothing else
* Updating a KeyValueObject with a required object revision
* Inserting or deleting a key with a `KeyRevision` requirement on that same key
* Changing a reference count

Allocations, revision locks, and `DoesNotExist` requirements are not. Most transactions contain a pin naturally. One that
doesn't fails with `UnpinnedTransaction` when it is committed, and the message lists what was found. If applying the
transaction twice would do no harm, say so with `tx.replaySafe("reason")`:

```scala
// Inserting a key that must not exist is not a pin. If the key was deleted in the meantime, a replay would insert it again
def addTag(ptr: KeyValueObjectPointer, tag: Key): Future[Unit] =
  client.transact: tx =>
    tx.update(ptr, None, None, List(KeyValueUpdate.DoesNotExist(tag)), List(Insert(tag, Array.emptyByteArray)))
    tx.replaySafe("tags are only hints, an extra one is harmless")
    Future.unit
```

#### Blind updates are refused
Updates to a KeyValueObject must say something about the state they're based on. Otherwise they fail with
`BlindKeyValueWrite`:

* An `Insert` needs a requirement on its key (`DoesNotExist`, `Exists`, `KeyRevision`, or one of the timestamp
  requirements), a required object revision, or a `FullContentLock`
* A `Delete` needs a `KeyRevision` on its key or a `FullContentLock`
* Changing the object's minimum, maximum, left, or right value needs a required object revision

New reference counts must be derived from the current one with `increment`, `decrement`, `setCount`, or `update`.

#### Isolation comes from requirements
Requirements are also how a transaction is isolated from others. Aspen validates them at commit time, under locks,
so a transaction is serializable with respect to everything its requirements name. Reads are not recorded, though:
if a transaction's decision depends on an object it reads but does not write, add a requirement for that object, or
another transaction can change it unseen (write skew). For a DataObject, `tx.sharedLockRevision(ptr, revision)` does
this. For a KeyValueObject a revision lock is **not** enough, since key inserts and deletes do not change the object
revision: name each key read with `KeyRevision` (or `DoesNotExist` for an absent key), or the whole content with a
`FullContentLock`. Neither revision lock detects a refcount change. [ACID.md](ACID.md) lists these gaps and a
possible fully ACID mode that would close them.

#### Transaction outcomes
`commit()` completes successfully once the transaction has committed. Otherwise it fails with one of the following:

| Failure | Meaning |
|---|---|
| `TransactionAborted` | Final. The transaction did not commit and never will |
| `TransactionOutcomeUnknown` | The outcome could not be learned within the [transaction horizon](Architecture.md#the-transaction-horizon), about 20 seconds. The transaction may or may not have committed, or may still be about to |
| A `TransactionCreationError`, such as `UnpinnedTransaction` | The transaction is malformed and was never sent |

`TransactionOutcomeUnknown` is rare. It usually means that too few of an object's DataStores were reachable. The important
part is that it is not an abort. If the transaction did commit, simply running the same code again does the
work twice, or fails because the work is already done. The retry helpers on `AspenClient` retry both failures, so **code
that is retried must be able to recognize its own earlier success**. Work that isn't naturally idempotent can do this with
an identifier that is chosen once, outside of the retried block:

```scala
def addOrder(orders: KeyValueObjectPointer, order: Array[Byte]): Future[Key] =
  val orderId = Key(UUID.randomUUID()) // the same for every attempt
  val retry = StopRetrying.collisionRetry()

  client.transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
    client.read(orders).map: kvos =>
      // If an earlier attempt may have committed and the order is there, it did. An empty transaction always succeeds
      if !(retry.mayHaveCommitted && kvos.contents.contains(orderId)) then
        tx.update(orders, Some(kvos.revision), None, Nil, List(Insert(orderId, order)))
      orderId
```

`StopRetrying.collisionRetry()` retries only `TransactionAborted` and `TransactionOutcomeUnknown`, and remembers whether the
latter has occurred. DurableTasks don't need any of this as each step records its completion in the same transaction that
does the work.

### RegisteredTypeFactory
DurableTasks and a few other types that can be instantiated within the Aspen implementation use 
RegisteredTypeFactory instances to look up a Factory instance to create class instances. The lookup
is done by a UUID which is the single abstract variable exported by the class. Specifically for a
DurableTask, you register the DurableTaskType UUID along with the initial task state. When Aspen
launches the task, the factory is looked up via the registered UUID. When initializing the AspenClient
class, you can pass in a list of your custom RegisteredTypeFactory instances to make them available to
the system.

**Note:** All Hosts and other processes attached to the same Aspen system must have access to these
types in order for them to work properly. FinalizationActions and DurableTasks run on the Hosts, so a
Host started from the command line loads your types from jar files. See
[Loading Your Types into Hosts](#loading-your-types-into-hosts).

### Tiered Key Value List (TKVL)
This is a distributed B+ Tree provided by Aspen and is the workhorse underlying most of Aspen's internal
implementation. It's a general-purpose data structure and may be used by end-user applications. Its key
characteristic is that set() operations targeting different keys will not result in transaction
contention. Thus it is well suited to concurrent updates.

* Writes are checked by default: a `set()` or `delete()` aborts if another transaction changes the same key first.
* An object may be updated only once per transaction, and keys that are close to one another share an object. To be safe, use
  `prepareUpdates` to change multiple keys in a single transaction.
* `DataObjectTKVL` is a variant that stores its nodes in DataObjects. It is more compact but transactions updating the same
  node do conflict, even if the keys differ. Use it for trees that have a single writer or are rarely updated.

### Durable Services
A [DurableService](Architecture.md#durable-services) always runs on one host, and moves to another if that host fails.
`prepareRegisterDurableService` registers one as part of your own transaction, so the service and the objects it works on
are created together or not at all. It returns a pointer to the service's state object, which you may store in your own
objects:

```scala
// The id is chosen outside of the retried block: it is the same for every attempt
def createQueue(root: KeyValueObjectPointer, serviceId: UUID): Future[Unit] =
  val retry = StopRetrying.collisionRetry()

  client.transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
    given Transaction = tx
    for
      // If an earlier attempt may have committed, its service is registered and the root names that service's state
      registered <- if retry.mayHaveCommitted then client.getDurableServiceState(serviceId) else Future.successful(None)
      kvos <- client.settledReader.read(root)
      stored = kvos.contents.get(ServiceStateKey).map(vs => KeyValueObjectPointer(vs.value.bytes))
      _ <-
        if registered.isDefined && registered == stored then
          Future.unit // It did commit. An empty transaction always succeeds
        else
          // Fails with KeyAlreadyExists if something else uses the id
          val initialState = Map(RootKey -> root.toArray)
          client.prepareRegisterDurableService(QueueService.typeUUID, serviceId, initialState).map: state =>
            tx.update(root, Some(kvos.revision), None, Nil, List(Insert(ServiceStateKey, state.toArray)))
    yield ()
```

This example runs as a test (`src/test/scala/io/github/aspen_ddp/aspen/examples/DurableServiceExampleSuite.scala`), also
with an id that something else uses, and with an attempt that committed although its outcome was reported unknown.

`prepareUnregisterDurableService` removes the service and its state object in the same way. It yields false, and stages
nothing, if the service was not registered: then it does not [pin](#every-transaction-needs-a-pin) your transaction.
`getDurableServiceState` finds the state object of a service by its id. Never delete that object yourself: unregistering
does.

`sendServiceMessage(serviceId, bytes)` sends a message to the service, on whichever host runs it, and the service's
`receiveMessage` gets it. Messages can be lost. When a service's host dies, all of them are, until its lease expires
(within 15 seconds), another host claims it, and the sender stops using the old host, which it remembers for up to 5
seconds. So use messages only to make the service react sooner, and let it also poll for its work.

* **Registering an id twice fails** with `KeyAlreadyExists`. Unregistering an unknown id does nothing.
* **Register or unregister at most one service per transaction.** A second one fails with `MultipleDurableServices`.
* **A failed registration or unregistration aborts your transaction.**
* **The service runs on for a while after it is unregistered.** Its host only notices at its next scan of the services:
  within 30 seconds in a system of one host, but hosts scan less often the more of them there are, each about every 15
  seconds times the number of hosts. With 100 hosts it can take over half an hour. The service must tolerate its objects
  being gone.
* **Use a new id for every service.** If an id is registered again soon after it was unregistered, the old and the new
  service can run at the same time for a short while.
* **Keep the state object small.** It lives in the bootstrap pool, along with Aspen's own metadata. Store anything sizable
  in objects of your own, and only their pointers in the state.
* **Hosts that should run the service need its `DurableServiceFactory`.** Other hosts leave the service alone. If no host
  has the factory, the service waits. See [Loading Your Types into Hosts](#loading-your-types-into-hosts).
* **Prefer few services.** Hosts scan all of them, and each one's lease is renewed every few seconds.

### Object Size Limits
* **8 MiB per object.** No object may be larger, in any pool.
* **32 MiB per store per transaction.** What one transaction gives any single DataStore to log, its description plus
  the object data that store receives, may not exceed 32 MiB. Replicated pools send every store the whole object, so
  four 8 MiB objects in one replicated pool already exceed it. Erasure-coded pools send each store about `1/k` of each
  object (`k` the read threshold), so they carry several times as much.
* **Pools and allocation groups may set lower limits.** A pool's backend may hold less, as an FSIF pool does when its
  segments are sized for small objects. An allocation group picks one of its members for each allocation, so it may
  declare a lower limit in order to include such pools: it promises only what every member can hold. Key-value
  objects have a lower limit than data objects, because each slice keeps room for updates its store hasn't seen yet.

Code against `maxObjectSize`, reported by the `StoragePool` or `ObjectAllocator` you allocate from, never against a
hard-coded 8 MiB. The client rejects a transaction over a limit while building it, with `ObjectSizeLimitExceeded` or
`TransactionSizeLimitExceeded`. Split larger writes across transactions, or spread them over objects in different
pools.

Both caps come from the current implementation, not from Aspen's design. Every device's Crash Recovery Log must hold
a transaction of the per-store cap within half of one of its files, so that cap sets the minimum size of every CRL,
and the object cap leaves room for several objects within it. They may be raised in future releases.
[Object Size Limits](Architecture.md#object-size-limits) in the Architecture document covers how each IDA turns a
slice limit into an object limit, how limits are set, and how they are enforced.

### Allocation Group IDA Policy

An allocation group is created with an IDA policy and, for the default `ExactMatch` policy, an IDA. Both are
fixed at creation. A pool or child group may join only if its IDA is equal (`==`: same type and every parameter)
to the group's; otherwise joining fails with `MemberIDAMismatch` before any state changes. A child group's IDA
is the one it was created with, so an `AllowAll` child cannot join an `ExactMatch` group. An `AllowAll` group has
no IDA and accepts any member.

Pools join through their pool group, which holds the settings they all share. The same checks are made once, when the
pool group is assigned to the allocation group, and a refused assignment changes nothing.

* **Client**: `createAllocationGroup(name, level, maxSliceSize, idaPolicy = ExactMatch, ida = Some(ida))`, or
  `idaPolicy = IDAPolicy.AllowAll` with no `ida`. Any other combination throws `IllegalArgumentException`.
* **CLI**: `create-allocation-group <name> <level> <ida-type> <width> <read-threshold> <write-threshold>`, taking
  the same IDA arguments and `--cell-size` as `create-pool-group`, or `create-allocation-group <name> <level>
  --allow-any-ida`.
* **Assigning a pool group**: `assignPoolGroup(poolGroupId, allocationGroupId)`, or `assign-pool-group <pool-group>
  <allocation-group>`. See [Assigning a Pool Group](Operation.md#assigning-a-pool-group-to-an-allocation-group) in the
  Operation guide.

A TKVL tier's `maxNodeSize` may never exceed what its allocator can store, and violating this fails loudly
with `NodeSizeExceedsAllocatorLimit` naming the tier, requested size and limit. For a tier allocating from a
pool, the limit is the pool's key-value limit (see [Object Size Limits](Architecture.md#object-size-limits)) or its `maxObjectSize`,
whichever is smaller. Key-value objects replicate their keys in every slice and IDA-slice only the values, so the limit
does not increase with `k`. For a `DataObjectTKVL`, the limit is the pool's `maxObjectSize`.
Tiers allocating from a group are checked against the group's current `maxObjectSize`, and again, in full,
when each node is allocated in the pool that was chosen.

### Gossip
Hosts use a gossip protocol among themselves to spread news such as a host going offline. Applications can use it too:
`client.sendGossip(messageType, data)` sends a small message to every other client in the system, and
`client.registerGossipListener(listener)` receives those of the message types it names. Clients do not run the protocol
themselves. They hand their messages to a few hosts, and receive everyone else's from them.

Gossip is a hint that makes things faster. The typical use is cache invalidation: a client that changes something tells
the others to drop their cached copies now rather than when they expire.

```scala
// One fixed random UUID per message type, the same in every process
val CacheEntryChanged = UUID.fromString("8ae3971d-8c10-41be-9b79-c9f6dc1f733d")

// The expiry time bounds how long an entry stays stale when its message is lost
val cache: Cache[String, String] = Scaffeine().expireAfterWrite(5.minutes).build[String, String]()

client.registerGossipListener(new GossipListener:
  val messageTypes: Set[UUID] = Set(CacheEntryChanged)
  def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
    cache.invalidate(new String(data, UTF_8)))

// Call only after the transaction that changed the entry has committed
def announceChange(key: String): Unit =
  cache.invalidate(key) // our own listener does not hear our own message
  client.sendGossip(CacheEntryChanged, key.getBytes(UTF_8))
```

Delivery is best-effort, and code using gossip has to be written with that in mind:

* **Messages can be lost, and the sender is never told.** Never depend on a message arriving for correctness.
* **Nothing is replayed.** A client misses whatever is sent while it is disconnected, or before it has first subscribed
  to a host's gossip shortly after starting. Give cached data an expiry time as well, so an entry whose message was
  missed does not stay stale forever.
* **Messages can be duplicated.** Each one reaches a client several times by different routes. The client filters the
  repeats, but only remembers recent messages, so handling a message twice must be harmless.
* **Messages can be delayed and reordered.** Prefer messages that say "re-read this" to ones carrying new values. A late
  "re-read this" costs one extra read, while a late value would put old state back.
* **Send only after the transaction commits.** A receiver acting on an earlier message would re-read, and cache again,
  the old state.
* **A client does not normally hear its own messages.** Apply the change to your own state directly.
* **Every message goes to every host and every client**, whether or not it listens for that type. Use gossip for rare
  events, not on every write, and keep messages small. `sendGossip` refuses more than 8 KiB of data.
* **Any client with credentials for the system can send any message type.** Treat the data as untrusted input.
* **Use one fixed random UUID per message type**, so that applications sharing a system do not receive each other's
  messages.
* **A short-lived process must let its messages leave before it exits**, by calling
  `NetworkPlugin.awaitPendingMessagesSent` and then `shutdown`. Otherwise the message may never be sent.

Listeners run on the client's ExecutionContext, possibly several at once and in no guaranteed order. They should not
block for long, since the client's own reads and transactions run on the same few threads. An exception thrown by one is logged and affects no other. A listener stays registered for the life of the
client.

This example runs as a test (`src/test/scala/io/github/aspen_ddp/aspen/examples/GossipSuite.scala`).

### Client-to-Client Messages
A client can send a small message directly to another client that listens for them. Long-lived clients, such as the
gateways of one service, use this to tell each other to look for new state now rather than at their next poll. Unlike
[gossip](#gossip), which every host and every client receives, a message goes only to the client it is sent to. Use
gossip for rare news of interest to everyone, and these messages for frequent news to peers you know.

A client listens only if it is created with a `ClientListenConfig`, which names the address and UDP port other clients
reach it at. It then has a `ClientEndpoint`. Store it in Aspen wherever your application keeps track of its clients:

```scala
val (client, network, radicle) = ClientSession.createAspenClient(session,
  clientListen = Some(ClientListenConfig("gateway-1.example.com", 4100)))

val bytes = client.clientEndpoint.get.toArray // store these, and read them back with ClientEndpoint.fromArray
```

Any client can send to that endpoint, whether or not it listens itself, and so can the clients inside hosts:

```scala
// One fixed random UUID per message type, the same in every process
val WorkAdded = UUID.fromString("0d6c1b7e-3a52-4d0b-9f0e-6f1f5c1d2a94")

// The guarantee: work is found within 30 seconds, whether or not a message arrives
client.backgroundTaskManager.scheduleNonConcurrentPollingTask("work queue", 30.seconds):
  takeWork()

// The shortcut: a message has this client look now. takeWork may run while an earlier call still does
client.registerClientMessageListener(new ClientMessageListener:
  val messageTypes: Set[UUID] = Set(WorkAdded)
  def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit =
    takeWork())

// Call only after the transaction that added the work has committed. `peers` are the endpoints the clients of this
// service have stored in Aspen. Our own may be among them: a message to it is dropped
def announceWork(peers: List[ClientEndpoint]): Unit =
  peers.foreach(client.sendClientMessage(_, WorkAdded, Array[Byte]()))
```

Delivery is best-effort, and code using these messages has to be written with that in mind:

* **Messages can be lost, delayed and reordered, and the sender is never told.** Keep polling as the guarantee. A message
  only makes the news arrive sooner.
* **An endpoint is valid for one run of the client.** Publish it again at every start. Messages to an old one are lost.
* **Send only after the transaction commits.** A receiver acting on an earlier message would re-read the old state.
* **Prefer messages that say "re-read this" to ones carrying new values.** A late value would put old state back.
* **Combine bursts.** One message can announce many changes. While 1024 messages wait for a client's listeners or run in
  them, further ones are dropped.
* **Peers need an open UDP path to the listening port.** Nothing is relayed. Behind a port mapping, give the outside port
  as `advertisedPort`.
* **Any client with credentials for the system can send any message type.** Treat the data as untrusted input.
* **Messages are limited to 8 KiB of data.** `sendClientMessage` refuses more.
* **A short-lived process must let its messages leave before it exits**, by calling
  `NetworkPlugin.awaitPendingMessagesSent` and then `shutdown`.

Listeners run on the client's ExecutionContext, under the same rules as gossip listeners.

This example runs as a test (`src/test/scala/io/github/aspen_ddp/aspen/examples/ClientMessageSuite.scala`).

### System Event Log
Every Aspen system contains an event log that applications can write to and read from. An event consists of a timestamp,
a type UUID, and a binary payload that only your application needs to understand. Unlike gossip, events are stored
durably. They may also be part of a transaction, in which case the event is logged if and only if the transaction commits:

```scala
// One fixed random UUID per event type
val UserRenamed = UUID.fromString("5b0f3c1e-8f0a-4d0c-9a53-5f7b5d0f6f11")

// The rename and its event are committed together
def rename(user: DataObjectPointer, revision: ObjectRevision, newName: String): Future[Unit] =
  client.transact: t =>
    given Transaction = t
    t.overwrite(user, revision, newName.getBytes(UTF_8))
    client.prepareSystemEventLogEntry(EventLogEntry(HLCTimestamp.now, UserRenamed, newName.getBytes(UTF_8)))

def lastHour(): Future[Vector[EventLogEntry]] =
  // The upper 48 bits of an HLCTimestamp are the wall clock time in milliseconds
  val from = HLCTimestamp((System.currentTimeMillis() - 3600 * 1000) << 16)
  client.readSystemEvents(from)
```

`logSystemEvent` logs an event in a transaction of its own. To log several events in one transaction, use
`prepareSystemEventLogEntries`.

* **Reads don't miss events but may repeat them.** Every event logged before the read began is returned, but some may
  appear more than once. If that matters, include a unique identifier in the payload.
* **Reads have a timeout.** It defaults to 60 seconds, after which the read fails with `SystemEventLogReadTimeout`. Partial
  results are never returned.
* **Events should be small.** One that is too large for the log's storage pool is replaced with a `DroppedEvent`.
  `setSystemLogAllocator` moves the log to a different pool or allocation group.
* **Observers are best-effort.** An `EventObserver` is called on a host as events are processed, shortly after they are
  logged. It may miss events when a host fails. Observers are created by an `EventObserverFactory`, which
  [every host needs to have](#loading-your-types-into-hosts), and are registered with `addSystemEventObserver`.
* **Provide an `EventFactory`** for your types to have `decodeSystemEvent` turn entries into `Event` instances.

## Code examples
### A Guided Tour
If you're new to Aspen, start here. This example builds a toy "bookmark store" out of two objects
and then exercises it, covering the things nearly every Aspen application does: allocating objects,
embedding pointers to form a data structure, following those pointers back, guarding updates with
requirements, and deleting an object when you're done with it.

The store consists of an *index* (a KeyValueObject mapping a bookmark name to a URL) and a *note*
(a DataObject holding a free-form description). The index holds the note's ObjectPointer as one of
its values. That's the whole trick behind distributed data structures in Aspen: a pointer is just
bytes, so any object can hold pointers to other objects, and following them is how you walk the
structure.

The code below lives in `src/test/scala/io/github/aspen_ddp/aspen/examples/GuidedTourSuite.scala` and runs
as part of the test suite, so it can't drift away from a working API. Run it with:

```
sbt 'testOnly *GuidedTourSuite'
```

`client`, `radicle`, and `atest` come from `IntegrationTestSuite`, which stands up a complete
in-memory Aspen system. A real application gets its `client` from `SimpleAspenClient` instead — see
[Initializing an AspenClient](#initializing-an-aspenclient) below — and would reach its own root
object through the registry rather than through `radicle`. Everything after that point is identical.

#### Keys and helpers used throughout
The tour refers to these throughout, so they're defined once at the top of the suite. `Key` has
overloads for `String`, `Long`, and `UUID`, all of which just encode down to the byte array a Key
really is. The two converters exist only to keep the example readable — Aspen deals in bytes and has
no opinion about text encoding.

```scala
private def bytes(s: String): Array[Byte] = s.getBytes(UTF_8)
private def string(b: Array[Byte]): String = new String(b, UTF_8)

// The key under which we hang our index off of a root object.
private val BookmarkStoreKey = Key("guided-tour-bookmarks")

// Keys within the index itself.
private val NotePointerKey = Key("note-pointer")
private val AspenKey       = Key("aspen")
private val ScalaKey       = Key("scala")
```

#### Step 1: Allocate two objects and link them in, atomically
Allocation always happens inside a transaction. Here we use `client.transact`, which creates a
transaction, runs our block against it, and commits when the Future our block returns completes.

The critical rule: **the same transaction that allocates an object must also store that object's
pointer somewhere reachable.** Aspen has no directory of "all objects" — an object whose only
pointer was dropped on the floor is unreachable forever, and its storage is leaked. Doing the
allocation and the linking atomically makes that impossible.

```scala
val tourText = "Bookmarks collected during the guided tour."

def buildStore(): Future[(KeyValueObjectPointer, DataObjectPointer)] =
  client.transact { t =>
    given tx: Transaction = t

    for
      // Every pool defines its own IDA -- its replication or erasure-coding strategy -- so the
      // pool you allocate from determines how durable the object is and where it lives.
      // Radicle.poolId is the bootstrap pool, which always exists.
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      // A DataObject is an opaque blob of bytes. The Array[Byte] converts implicitly to
      // DataBuffer, which is why `import scala.language.implicitConversions` is needed above.
      notePtr <- alloc.allocateDataObject(bytes(tourText))

      // A KeyValueObject is a map. We seed it with one real bookmark and with the note's
      // pointer, serialized via `toArray`. This is the embedded-pointer pattern: the index now
      // knows how to find the note.
      indexPtr <- alloc.allocateKeyValueObject(Map(
        NotePointerKey -> Value(notePtr.toArray),
        AspenKey       -> Value(bytes("https://github.com/aspen-ddp/aspen"))))

      // And now we make the index itself reachable, in this same transaction.
      //
      // IMPORTANT -- do not do this in a real application. We are writing our pointer straight
      // into the radicle because it keeps the example to a single concept, but the radicle is
      // Aspen's own root object and application data does not belong in it. Real applications
      // register their roots instead:
      //
      //   _ <- client.prepareRegisterId("my-app", "bookmark-store", storeUUID)
      //   _ <- client.prepareRegisterObject(storeUUID, indexPtr)
      //
      // and recover them later with `client.getRegisteredId` / `client.getRegisteredObject`.
      // Both prepare* forms stage into the transaction you supply, so registration stays atomic
      // with the allocation exactly as the direct write below is. See SimpleFileSystem.create
      // in the AmoebaFS sources for the real-world version of this step.
      //
      // Note what we require and what we do *not*. We require only that our own key is absent
      // -- not that the whole object is unchanged. Transactions touching disjoint keys of a
      // KeyValueObject do not conflict, so leaving `requiredRevision` as None lets unrelated
      // writers proceed concurrently. Passing Some(revision) from a prior read would instead
      // lock the entire object against any concurrent change, which is occasionally what you
      // want and usually not. Note also that we never had to read the radicle to write to it.
      _ = tx.update(
            radicle,
            None,                                                  // requiredRevision
            None,                                                  // contentLock
            List(KeyValueUpdate.DoesNotExist(BookmarkStoreKey)),   // requirements
            List(Insert(BookmarkStoreKey, indexPtr.toArray)))      // operations
    yield
      (indexPtr, notePtr)
  }
```

#### Step 2: Find the data again by following pointers
This is what a read path looks like in a real application: start from a known root, decode a
pointer out of it, read the object it names, and repeat. Note that this re-derives everything from
the root — it never uses the pointers Step 1 returned — which demonstrates that the link we stored
really is sufficient to recover the whole structure after a restart.

```scala
def loadStore(): Future[(KeyValueObjectPointer, DataObjectPointer, String)] =
  for
    rkvos <- client.read(radicle)

    // `contents` is a Map[Key, ValueState]. A ValueState carries the value's bytes plus the
    // revision and timestamp of the transaction that last wrote *that key* -- per-key metadata
    // is what makes fine-grained requirements possible. It's also part of what makes their storage
    // efficiency quite poor. The keys and metadata must be replicated on each node even when
    // erasure-coding is being used. Use KeyValueObjects judiciously.
    indexPtr = KeyValueObjectPointer(rkvos.contents(BookmarkStoreKey).value.bytes)

    index <- client.read(indexPtr)
    notePtr = DataObjectPointer(index.contents(NotePointerKey).value.bytes)

    note <- client.read(notePtr)
  yield
    (indexPtr, notePtr, string(note.data.getByteArray))
```

#### Steps 3 & 4: Requirements are what make an operation safe
These two helpers issue the same `Insert` operation. The only difference between them is the
requirement attached, and that difference is everything: `DoesNotExist` makes the first an
insert-if-absent, while `KeyRevision` makes the second a compare-and-swap.

Aspen has no separate "set" operation — `Insert` overwrites an existing key. The
requirement is the part you have to think about, and leaving it out is not an option: an `Insert` that nothing checks
is refused with [`BlindKeyValueWrite`](#blind-updates-are-refused) when the transaction is built. So is a `Delete`
without the key's `KeyRevision`.

These also show the transaction being driven by hand, rather than through `transact`, so the commit
is visible. `commit()` returns a Future that fails if the transaction aborts or its
[outcome is unknown](#transaction-outcomes).

```scala
def addBookmark(indexPtr: KeyValueObjectPointer, key: Key, url: String): Future[Unit] =
  val tx = client.newTransaction()
  tx.update(
    indexPtr,
    None,
    None,
    List(KeyValueUpdate.DoesNotExist(key)),
    List(Insert(key, bytes(url))))
  tx.commit().map(_ => ())

def updateBookmark(indexPtr: KeyValueObjectPointer,
                   key: Key,
                   expected: ObjectRevision,
                   url: String): Future[Unit] =
  val tx = client.newTransaction()
  tx.update(
    indexPtr,
    None,
    None,
    List(KeyValueUpdate.KeyRevision(key, expected)),
    List(Insert(key, bytes(url))))
  tx.commit().map(_ => ())

// A helper for the two steps below that expect an abort. An unmet requirement surfaces as a
// failed commit Future carrying TransactionAborted -- requirements are checked by the stores,
// not the client, so you learn the outcome at commit time rather than when building.
def expectAbort(f: Future[Unit]): Future[Boolean] =
  f.map(_ => false).recover { case _: TransactionAborted => true }
```

#### Running the tour
The rest of the example drives those pieces and demonstrates both requirement types failing as well
as succeeding. Steps 5 and 6 then show a single transaction spanning both object flavors, and the
refcount-based deletion of an object.

```scala
for
  // Steps 1 and 2.
  (allocatedIndex, allocatedNote) <- buildStore()
  (indexPtr, notePtr, noteText) <- loadStore()

  // Step 3: a new key, so DoesNotExist holds and the commit succeeds.
  _ <- addBookmark(indexPtr, ScalaKey, "https://scala-lang.org")

  // The same insert a second time. The key exists now, DoesNotExist fails, and the whole
  // transaction aborts -- no partial application, even though the operation itself is valid.
  duplicateAborted <- expectAbort(addBookmark(indexPtr, ScalaKey, "https://example.com"))

  // Step 4: read the key's current revision, then compare-and-swap against it.
  afterInsert <- client.read(indexPtr)
  scalaRevision = afterInsert.contents(ScalaKey).revision
  _ <- updateBookmark(indexPtr, ScalaKey, scalaRevision, "https://docs.scala-lang.org")

  // Reusing the revision we captured before that update makes it stale, so this aborts. This
  // is exactly the collision a second writer would hit. Aspen can retry through contention --
  // see transactUntilSuccessful -- but the mechanism is inefficient under load, so prefer
  // designs that keep concurrent writers off the same keys in the first place.
  staleAborted <- expectAbort(
                    updateBookmark(indexPtr, ScalaKey, scalaRevision, "https://example.com"))

  // -------------------------------------------------------------------------------------
  // Step 5: One transaction spanning both object flavors.
  //
  // Deleting a bookmark from the KeyValueObject and rewriting the DataObject happen together
  // or not at all. Mixing object types in a single transaction is ordinary -- the only hard
  // rule is that a given object may be modified once per transaction.
  // -------------------------------------------------------------------------------------
  current <- client.read(indexPtr)
  note <- client.read(notePtr)

  _ <- client.transact { t =>
         given tx: Transaction = t

         // A delete names the revision of the key it removes, read just above: it is refused if the
         // key is gone or was rewritten since. A delete without one (or guarded only by Exists) is
         // refused when the transaction is built, because stores keep no record of a deleted key
         // to order a late or replayed delete against later writes.
         tx.update(
           indexPtr,
           None,
           None,
           List(KeyValueUpdate.KeyRevision(ScalaKey, current.contents(ScalaKey).revision)),
           List(Delete(ScalaKey)))

         // DataObjects have no per-key structure, so `overwrite` replaces the whole blob and
         // the required revision applies to the object as a whole.
         tx.overwrite(notePtr, note.revision, bytes("Bookmarks, trimmed during the tour."))

         Future.successful(())
       }

  // -------------------------------------------------------------------------------------
  // Step 6: Delete the note object.
  //
  // Objects are not deleted by a delete call; they are deleted by setting their refcount to
  // zero. Because the index still holds a pointer to the note, we drop that pointer in the
  // same transaction -- otherwise we would leave a dangling pointer that a later reader would
  // follow into an InvalidObject error. Keeping pointer and referent in step is the caller's
  // job, and the transaction is the tool for it.
  // -------------------------------------------------------------------------------------
  noteState <- client.read(notePtr)
  indexState <- client.read(indexPtr)

  _ <- client.transact { t =>
         given tx: Transaction = t

         tx.update(
           indexPtr,
           None,
           None,
           List(KeyValueUpdate.KeyRevision(NotePointerKey, indexState.contents(NotePointerKey).revision)),
           List(Delete(NotePointerKey)))

         tx.setRefcount(notePtr, noteState.refcount, noteState.refcount.decrement())

         Future.successful(())
       }

  // `readOptional` returns None for an object that no longer exists, where `read` would fail.
  deletedNote <- client.readOptional(notePtr)
  finalIndex <- client.read(indexPtr)
yield
  // Step 1 handed back the same pointers Step 2 recovered by traversal.
  allocatedIndex.id should be (indexPtr.id)
  allocatedNote.id should be (notePtr.id)

  // The note read back through two pointer hops is the text we allocated it with.
  noteText should be (tourText)

  // Both requirement violations aborted their transactions.
  duplicateAborted should be (true)
  staleAborted should be (true)

  // The compare-and-swap took effect, and the guarded delete removed the key.
  string(current.contents(ScalaKey).value.bytes) should be ("https://docs.scala-lang.org")
  finalIndex.contents.contains(ScalaKey) should be (false)

  // The note object is gone and the index no longer points at it.
  deletedNote should be (None)
  finalIndex.contents.contains(NotePointerKey) should be (false)

  // The original bookmark was never targeted by any of it and is untouched.
  string(finalIndex.contents(AspenKey).value.bytes) should be (
    "https://github.com/aspen-ddp/aspen")
```

#### What to take away
* Allocate and link in the same transaction, always.
* A pointer is just bytes. `toArray` to store one, `KeyValueObjectPointer(bytes)` or
  `DataObjectPointer(bytes)` to get it back.
* The operation says what to change; the **requirement** says when that's allowed. Choosing the
  right requirement is most of what correct Aspen code is.
* Requirements are evaluated by the stores, so a violation surfaces as a failed `commit()` carrying
  `TransactionAborted`, not as an exception while you're building the transaction.
* `TransactionAborted` does not tell you *why* a transaction failed, only that it did.
* An abort is final. A commit can also fail with `TransactionOutcomeUnknown`: the transaction was not resolved
  within the transaction horizon (20 s after it started), so it may have committed or aborted, and no store will join
  it again. The retry helpers retry it as they do an abort, so make retried work idempotent or check for it.
* Objects die by refcount, and it's on you to remove pointers to them in the same transaction.
* Object refcounts exist for user convenience. It is perfectly acceptable to store multiple pointers
  to an object while leaving its refcount at 1. The distinction is similar to strong vs weak pointers
  in languages like Java & Python. Use whatever scheme best suits your application.

### Initializing an AspenClient
AspenClient accepts several parameters to tweak the timeouts for various internal components. Also,
the networking backend for Aspen is pluggable. The following example builds the QUIC plugin,
which needs the TLS credentials from the client config. Both the networking plugin and AspenClient are implemented in
terms of each other so the initialization process is a touch awkward. The following is condensed from `ClientSession`, which
all of Aspen's command line programs use. The `BootstrapConfig.Config` is obtained by fetching the bootstrap yaml from a
running host (`GET /bootstrap`), starting from the cached hosts in `aspen-client-config.yaml`; `onRefresh` is
called whenever the network later receives a newer copy. `NetworkBridge` is a small class that passes the messages
received by the network on to the client.
```scala
  def createAspenClient(clientConfig: ClientConfig.Config,
                        bootstrapConfig: BootstrapConfig.Config,
                        onRefresh: (String, BootstrapConfig.Config) => Unit,
                        userTypeFactories: List[RegisteredTypeFactory]): (AspenClient, NetworkPlugin) =

    val tls = TlsCredentials.fromPem(bootstrapConfig.caCertificate,
                                     clientConfig.credentials.certificate,
                                     clientConfig.credentials.privateKey)

    val heartbeatPeriod = Duration(10, SECONDS)
    val bridge = new NetworkBridge
    val network = new QuicNet(bootstrapConfig, onRefresh, None, None, heartbeatPeriod, bridge, tls,
      QuicConfig(eventLoopThreads = 1), networkCache = NetworkCache.NoCache)

    // How long the client remembers the outcome of its transactions
    val txStatusCacheDuration = FiniteDuration(30, SECONDS)
    // How long reads wait before asking the stores again, and the most that delay grows to. These are not read timeouts
    val initialReadDelay = Duration(2, SECONDS)
    val maxReadDelay = Duration(6, SECONDS)
    val txRetransmitDelay = Duration(1, SECONDS)
    val allocationRetransmitDelay = Duration(5, SECONDS)

    val sched = Executors.newScheduledThreadPool(3, DaemonThreads.factory("aspen-client"))
    val ec: ExecutionContext = ExecutionContext.fromExecutorService(sched)

    val client = new SimpleAspenClient(network.clientMessenger, network.clientId, ec, Radicle.pointer,
      bootstrapConfig.bootstrapIDA,
      txStatusCacheDuration,
      initialReadDelay,
      maxReadDelay,
      txRetransmitDelay,
      allocationRetransmitDelay,
      userTypeFactories)

    bridge.oclient = Some(client)
    network.startIoThread(client)

    (client, network)
```

### Initializing AmoebaFS
The next excerpt is condensed from [AmoebaFS](https://github.com/aspen-ddp/amoebafs) and shows the steps needed to create and register a new 
filesystem with Aspen. Everything happens in a single transaction, so there is never a filesystem without a name or a name
without a filesystem. The complete version, in `SimpleFileSystem.scala`, also allows the inodes, directories, and file
content to be allocated from different pools.

```scala
  /** Create a new filesystem and register it under `fsName`.
   *
   *  Returns the new filesystem's UUID and the pointer to its root object. The name is
   *  registered in the namespaced registry under [[FileSystem.RegistryNamespace]] and the id
   *  is registered in the object registry against the root object, so that
   *  `load(client, fsName)` finds it again on a later run -- and on a later process.
   *
   *  Fails with KeyAlreadyExists if `fsName` is already taken. 
   */
  def create(client: AspenClient,
             allocator: ObjectAllocator,
             fsName: String): Future[(UUID, KeyValueObjectPointer)] = {

    given ExecutionContext = client.clientContext

    val fileSystemUUID: UUID = UUID.randomUUID()

    val rootDirMode = FileMode.S_IFDIR | FileMode.S_IRWXU | FileMode.S_IRGRP | FileMode.S_IXGRP |
                      FileMode.S_IROTH | FileMode.S_IXOTH

    val rootDirInode = DirectoryInode.init(SimpleImplementations.Directory.typeUUID, rootDirMode, 0, 0, None, Some(1),
      SimpleImplementations.newTree(client, allocator, DirectoryKey.ordering, FileSystem.NamespaceNodeSize),
      DirectorySettings(
        inodeAllocator = Some(allocator.allocatorId),
        directoryAllocator = Some(allocator.allocatorId),
        dataAllocator = Some(allocator.allocatorId)))

    client.transact { t =>
      given tx: Transaction = t

      for
        // Claim the name first. A name that is already taken aborts the transaction before anything is allocated
        _ <- client.prepareRegisterId(FileSystem.RegistryNamespace, fsName, fileSystemUUID)
        taskRoot <- allocator.allocateKeyValueObject(Map())
        rootDirectory <- allocator.allocateDataObject(rootDirInode.toArray)
        rootDirectoryPointer = new DirectoryPointer(1, rootDirectory)
        // An empty tree with the node size and allocator for the inode table
        emptyTable = SimpleImplementations.newTree(client, allocator, IntegerKeyOrdering, FileSystem.NamespaceNodeSize)
        inodeTableRoot <- Root.create(client, emptyTable.ordering, emptyTable.nodeAllocator,
          Map(Key(1) -> Value(rootDirectoryPointer.toArray)))
        content = Map( FileSystemUUIDKey -> Value(uuid2byte(fileSystemUUID)),
          TaskExecutorRootKey -> Value(taskRoot.toArray),
          InodeTableRootKey -> Value(inodeTableRoot.encode()))
        fsRootPointer <- allocator.allocateKeyValueObject(content)
        _ <- client.prepareRegisterObject(fileSystemUUID, fsRootPointer)
      yield
        (fileSystemUUID, fsRootPointer)
    }
  }
```

### A Multi-Step Durable Task
The next snippet makes use of the SteppedDurableTask class inside Aspen. It is an illustration: AmoebaFS
itself removes a link in the transaction that removes the directory entry. SteppedDurableTask handles the 
details of tracking which step a durable task is on and restarting the last step when recovering from 
a crash. At each step, the state map may be updated to track durable state that should be maintained 
between each step. The steps themselves are defined in the `steps` array. The implementation starts at
index 0 and calls each step in order as the transactions implementing the step successfully complete.

Note that DurableTaskFactory derives from RegisteredTaskFactory. To create an instance of a DurableTask, 
TaskExecutor looks up the UnlinkFileTask object (which is a RegisteredTaskFactory) via its UUID, casts
the object to a DurableTaskFactory, invokes `createTask` and then calls the task's `start()`. A task
begins its work there, not in its constructor: SteppedDurableTask runs its first step from `start()`, after
the subclass's constructor has set `steps` and any field a step uses.

Also note that if the transaction to complete a step fails, SteppedDurableTask will continually retry
until the step succeeds. So if, for example, multiple entities are modifying the link count on the 
inode, there may be some contention but eventually the decrement will occur. And it will occur exactly
once. The transaction that updates the inode link count is the same transaction that updates the step of
the task. So if the update to the inode object succeeds, then the update to the state succeeded as well.
So, the update cannot happen more than once for a given task.

After the update to the link succeeds, the count is checked to see if it was set to zero. If so, the 
file content is deleted (a potentially long duration activity for enormous files), the inode is removed
from the inode table, and the task completes.

```scala
object UnlinkFileTask extends DurableTaskFactory:
  val typeUUID: UUID = UUID.fromString("B02539DC-3AE1-4E50-B52B-A5EFA6B5B330")

  private val FileSystemUUIDKey = Key(1)
  private val InodePointerKey   = Key(2)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    val fsUUID = byte2uuid(state(FileSystemUUIDKey).value.bytes)
    val ptr = InodePointer(state(InodePointerKey).value.bytes)
    val fs = FileSystem.getRegisteredFileSystem(fsUUID).get

    new UnlinkFileTask(pointer, fs, ptr)

  def prepareTask(fileSystem: FileSystem,
                  inodePointer: InodePointer)(using tx: Transaction): Future[Future[Option[AnyRef]]] =
    val (stepKey, stepValue) = SteppedDurableTask.getInitialContent(Map.empty)
    val istate = List(
      stepKey -> stepValue.bytes,
      FileSystemUUIDKey -> uuid2byte(fileSystem.uuid),
      InodePointerKey -> inodePointer.toArray
    )
    fileSystem.taskExecutor.prepareTask(this, istate)


class UnlinkFileTask(
  taskPointer: DurableTaskPointer,
  val fs: FileSystem,
  val iptr: InodePointer
) extends SteppedDurableTask(taskPointer, fs.client):

  val steps: Array[(Transaction, Map[String, Array[Byte]], ObjectRevision) => Future[Map[String, Array[Byte]]]] =
    Array(decrementLinkCount, checkForDeletion)

  def decrementLinkCount(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    for
      (inode, _, revision) <- fs.readInode(iptr)
    yield
      val newLinks = inode.links - 1
      tx.overwrite(iptr.pointer, revision, inode.update(links = Some(newLinks)).toArray)
      state.updated("updatedLink", int2byte(newLinks))

  def checkForDeletion(tx: Transaction, state: Map[String, Array[Byte]], stepRevision: ObjectRevision): Future[Map[String, Array[Byte]]] =
    given Transaction = tx
    val updatedLink = byte2int(state("updatedLink"))
    updatedLink match
      case 0 =>
        // Everything in the step's own transaction: the content task is enrolled exactly once, with the
        // inode's removal. A step must never commit transactions of its own while it is prepared
        for
          (inode, _, revision) <- fs.readInode(iptr)
          ffreed <- UnlinkFileTask.prepareContentDeletion(fs, inode)
          _ <- fs.inodeTable.delete(iptr)
        yield
          tx.bumpVersion(iptr.pointer, revision)
          tx.setRefcount(iptr.pointer, ObjectRefcount(0, 1), ObjectRefcount(1, 0))
          state
      case _ => Future.successful(state)
```

### One Transaction, Inside Aspen and Out
A customer signs a contract. You store the signed document, mark the contract as signed in the database, add an event to
the audit log, and publish a copy to S3. If the process dies halfway through, which of those happened? The usual answer
is an outbox table, a retry queue and a reconciliation job. This example does it first with everything in Aspen, and
then with an S3 service that is not, as will often be the case in practice.

#### Everything in Aspen
Libraries that keep their data in Aspen can add their changes to a transaction of yours. Here three of them do:
[amoebasqlite](https://github.com/aspen-ddp/amoebasqlite) stores SQLite databases,
[amoebaevents](https://github.com/aspen-ddp/amoebaevents) event logs, and
[amoebas3](https://github.com/aspen-ddp/amoebas3) is an S3-compatible object store. `db` is a database of the first,
`auditLog` a log of the second and `s3` a session of the third:

```scala
db.transact: (conn, tx) =>
  given Transaction = tx
  given ExecutionContext = db.sqlContext
  for
    contract <- client.read(contractPtr)
    _        <- auditLog.prepareAppend(List(event))                                              // an event log
    _        <- s3.prepare(Put("contracts", s"$contractId/signed.pdf", signedPdf))               // an S3 object
  yield
    tx.overwrite(contractPtr, contract.revision, signedPdf)                                      // an Aspen object
    Using.resource(conn.prepareStatement("update contracts set status = 'signed' where id = ?")): update =>
      update.setInt(1, contractId)                                                               // ordinary JDBC
      update.executeUpdate()
```

`db.transact` makes the transaction, and commits it once the block's Future completes. The row, the document, the audit
event and the S3 object are all stored, or none of them is. If the SQL breaks a constraint, there is no event and
nothing in S3. If someone else changed the document or the database first, nothing is stored and the block runs again on
fresh data.

#### Reaching outside Aspen
Most services cannot take part in an Aspen transaction: S3 on another system, email, a payment. What can take part is
the durable task that does the work. Suppose that the signed contract has to go to an S3 service outside Aspen, such as
Amazon's. The block then records a task in place of the S3 object:

```scala
db.transact: (conn, tx) =>
  given Transaction = tx
  given ExecutionContext = db.sqlContext
  for
    contract <- client.read(contractPtr)
    _        <- auditLog.prepareAppend(List(event))
    _        <- publishToS3.prepareTask(tasks, contractPtr, s"$contractId/signed.pdf")           // only a promise
  yield
    ...                                                                                          // as before
```

The task is one that you write, on Aspen's `SteppedDurableTask`. This one uploads with the AWS SDK:

```scala
class PublishToS3(s3: S3AsyncClient) extends DurableTaskFactory:
  val typeUUID = UUID.fromString("6f0d7c1e-3b52-4a86-9d14-c2e85b7fa903")

  /** Records the task in the transaction: it exists if and only if that commits */
  def prepareTask(tasks: TaskExecutor, contract: DataObjectPointer, key: String)
                 (using Transaction): Future[Future[Option[AnyRef]]] =
    val (stateKey, state) = SteppedDurableTask.getInitialContent(
      Map("contract" -> contract.toArray, "key" -> key.getBytes("UTF-8")))
    tasks.prepareTask(this, List(stateKey -> state.bytes))

  /** Called once that has committed, and again by a later process if this one dies before the task is done */
  def createTask(client: AspenClient, pointer: DurableTaskPointer, revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState], tasks: TaskExecutor): DurableTask =
    PublishToS3Task(client, pointer, s3)

class PublishToS3Task(client: AspenClient, pointer: DurableTaskPointer, s3: S3AsyncClient)
  extends SteppedDurableTask(pointer, client):

  val steps = Array(upload)                                       // a step that fails is retried until it succeeds

  def upload(tx: Transaction, state: Map[String, Array[Byte]], revision: ObjectRevision) =
    for
      contract <- client.read(DataObjectPointer(state("contract")))
      _        <- s3.putObject(
                    _.bucket("contracts").key(String(state("key"), "UTF-8")),
                    AsyncRequestBody.fromBytes(contract.data.getByteArray)).asScala
    yield
      state
```

`publishToS3` is a `PublishToS3` that is also among the `userTypeFactories` of the `AspenClient`, so that a later
process can resume its tasks. `tasks` is the application's `TaskExecutor`, such as Aspen's `SimpleTaskExecutor`.

The task is recorded by the same commit as the SQL. From then on a failed attempt is retried, and a task cut off by a
crash is resumed by the next process to run your tasks. That is a weaker promise than the first example's. A step's
changes to Aspen objects happen exactly once, but what it does outside Aspen may happen again, if the process dies
before the step is recorded as done:

| | S3 on Aspen: `s3.prepare` | S3 elsewhere: a durable task |
|---|---|---|
| What the commit stores | the S3 object itself | the promise to upload it |
| When the object is there | with the row, at once | some time after the row, and late if S3 is down |
| If S3 refuses the object | nothing is stored | the row is already stored, and the task keeps trying |
| How often it is written | once | at least once, so the upload must be idempotent |

A PUT of the same content to the same key, as here, is idempotent. An email or a payment needs more care, such as an
idempotency key kept in the task's state.

## Loading Your Types into Hosts
Your application passes its RegisteredTypeFactory instances to the AspenClient it creates. A Host
started with `aspen host` has no knowledge of your code, though, and it is the Host that runs your
FinalizationActions and DurableTasks. So you package your types into one or more jar files, copy
them to each Host, and start the Host with `--load-jars`. Three things are needed:

1. A class in your code that lists your factories
2. A one-line file in your jar that names that class
3. The jar(s) placed in the Host's directory

### 1. List your factories in an AspenTypeProvider
Write a class (not an `object`) with a no-arg constructor that extends `AspenTypeProvider`. The
factories it returns can be objects, as they usually are:

```scala
package com.example.myapp

import io.github.aspen_ddp.aspen.client.{AspenTypeProvider, RegisteredTypeFactory}

class MyAppTypes extends AspenTypeProvider:
  def factories: List[RegisteredTypeFactory] = List(UnlinkFileTask, MyFinalizationAction)
```

Your application can use the same class to build the list it passes to its own client,
`userTypeFactories = new MyAppTypes().factories`, so the Hosts and the application can never
disagree about what is registered.

### 2. Name the class in a service file
Aspen finds providers with Java's standard
[ServiceLoader](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/ServiceLoader.html)
mechanism, the same one JDBC drivers and logging backends use. Create this file in your project:

```
src/main/resources/META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider
```

containing the fully qualified name of your provider class, one per line:

```
com.example.myapp.MyAppTypes
```

The file name must be exactly the name of the `AspenTypeProvider` trait. Lines starting with `#` are
comments. sbt, Maven, and Gradle all copy `src/main/resources` into the jar unchanged, so no other build
configuration is needed for this step. A jar may list several providers and several jars may each
supply their own; Aspen combines them all.

### 3. Configure the build
Depend on Aspen as `Provided`. The Host already has Aspen and all of its libraries (Scala included),
and those are the copies your code will see, so they should not be packaged into your jar. Build with
the same Scala 3 version as Aspen (see Aspen's `build.sbt`) or an older 3.x one. Aspen is not
published to a public repository, so run `sbt publishLocal` in the Aspen checkout first.

```scala
// build.sbt
libraryDependencies += "io.github.aspen-ddp" %% "aspen" % "0.1" % Provided
```

Then choose how to ship your own third-party dependencies:

- **One "fat" jar (recommended).** Use the [sbt-assembly](https://github.com/sbt/sbt-assembly)
  plugin. `Provided` dependencies are already left out and its default merge strategy correctly
  combines `META-INF/services` files from several libraries.

  ```scala
  // project/plugins.sbt
  addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.3.1")

  // build.sbt: the Host supplies the Scala library too
  assemblyPackageScala / assembleArtifact := false
  ```

  `sbt assembly` writes a single jar to `target/scala-<version>/`.

- **Loose jars.** Build your jar with `sbt package` and copy it to the Host together with the jars of
  every library it needs that Aspen does not already include. Every jar in the version directory is
  loaded, so nothing else needs to be configured.

Using Maven or Gradle instead? Mark Aspen as `provided` / `compileOnly`, and if you build a fat jar make
sure service files are merged: the Maven Shade plugin's `ServicesResourceTransformer`, or the Gradle
Shadow plugin's `mergeServiceFiles()`.

To check the result, print the service file from the finished jar:

```
unzip -p target/scala-3.7.3/myapp-assembly-1.2.0.jar META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider
```

One caveat: because Aspen's own copy of a shared library always wins, your code cannot use a
different version of a library Aspen already depends on.

### 4. Install the jars on each Host
Jars live in a directory per version under the Host's directory. A `latest` symlink lets the Host's
startup command stay the same across upgrades:

```
<host-dir>/jars/
    1.1.0/myapp-assembly-1.1.0.jar
    1.2.0/myapp-assembly-1.2.0.jar
    latest -> 1.2.0
```

```
mkdir -p <host-dir>/jars/1.2.0
cp target/scala-3.7.3/myapp-assembly-1.2.0.jar <host-dir>/jars/1.2.0/
ln -sfn 1.2.0 <host-dir>/jars/latest

aspen host <host-dir> --load-jars=latest
```

Jars are read once, at startup. To switch versions, repoint the symlink and restart the Host. Copying
the jars to every Host is currently a manual step and must be done before restarting them.

The Host refuses to start, with a message saying what is wrong, if the version directory is missing or
has no jars, if no jar registers a provider, if a provider or one of its dependencies cannot be loaded,
or if two different types share a UUID. A UUID collision names both classes and the jars they came
from, including when one of them is a built-in Aspen type. Every type's UUID must be unique and must
never change once it has been used, since it is stored in Aspen objects.

## Where To Go From Here
The [AmoebaFS](https://github.com/aspen-ddp/amoebafs) implementation is a good source for examples of how to use Aspen as are portions of the
Aspen codebase itself. Aspen is a self-hosting system and is implemented in terms of itself. All the
metadata needed to define and run an Aspen system is stored within the Aspen system as are most 
of the operations it performs. Things like migrating a DataStore from one StorageDevice to another are 
implemented in terms of DurableTasks and Transactions that update metadata state objects. Of particular
note are the AspenClient and Host classes. These make heavy use of metadata objects. And for examples of
how to build distributed data structures, take a look at the implementation of the linked list 
implementation in the aspen.client.tkvl package. The Tiered Key Value List that implements a
distributed B+ Tree on top of it is also a good example.

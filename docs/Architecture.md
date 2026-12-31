# Architecture Overview

Aspen is a general-purpose distributed data platform that aims to serve as the foundation for building
distributed applications of various types. Given this intent, Aspen’s design focuses on providing highly
flexible tools for application design and also for highly flexible run-time operation.

To achieve this, Aspen provides an object storage system where, similar to C++, object allocation in 
Aspen results in a binary pointer. Those pointers may be stored in other objects to create arbitrary 
distributed data structures. Just like various in-memory data structures are optimized for specific use 
cases, so too may their distributed variants and generally for the exact same reasons. Those data 
structures then serve as the foundation upon which the desired application is built.

All updates to Aspen objects are made by way of transactions. Transactions may simultaneously update
multiple objects and are atomic, consistent and durable. They are also serializable with respect to every
object state they declare as a requirement, but reads are not tracked automatically, so a read the
transaction does not declare is not isolated. [ACID.md](ACID.md) describes exactly where this falls short
of full ACID isolation and what an optional fully ACID mode would take. Multi-object transactions are often employed to ensure the consistency of 
distributed data structures. For example, splitting a node in a distributed B-Tree would use a 
transaction that allocates a new node with the migrated content, deletes the migrated content from the
old node, and includes a revision guard requirement that ensures no new data has been added to the 
node being split since the last time it was read. Should data have been added in the intervening 
space, the transaction will fail and the split operation would have to be restarted.

# System Foundations

Aspen is a self-hosting system that is largely implemented in terms of itself. At the core are just 
four fundamental components: DataStores, StoragePools, Objects, and ObjectPointers. Everything else
in Aspen is built upon those four key pillars.

As one might expect, DataStores are the logical component that actually stores the data and metadata
associated with objects. There are two important aspects to DataStores from the system perspective. 
First, the backend storage mechanism is pluggable. There is no silver-bullet storage backend that 
provides ideal performance across all possible use cases, so each StoragePool chooses the backend of
its stores. Two are currently available:

* **RocksDB**, the default, is the general-purpose choice. It suits KeyValueObjects and small objects.
* **FSIF** (FixedSizeIndexedFile) is a flat file of fixed-size segments, each holding one object's slice.
  It suits large numbers of similarly sized DataObjects, such as the content of files and virtual disks.
  Appends and small writes into the middle of an object cost about the size of the change.

The second key aspect of DataStores is that they are not fixed in place. They can be migrated between
machines and physical storage devices while the system is running. This means that DataStores can be 
moved to the geo-location and on the backing media most advantageous to the application. For ultra 
low-latency access, placing the stores on machines in the same data center and on NVMe media might be
best. For bulk data that doesn’t have strict access time requirements, spreading it out across 
multiple data centers to prevent downtime should a site go offline might be the better option. Aspen
allows the flexibility to mix and match these options as needed to best suit the application. It can
also change on-the-fly as the system grows. Start out on a single machine, grow to a handful of 
servers, then a data center, and eventually across the globe as needed.

StoragePools contain DataStores. Each StoragePool contains a number of DataStores defined by the 
width of the pool’s Information Dispersal Algorithm or IDA for short. The IDA defines whether the 
pool is using replication or erasure-coding to protect against data loss and the numbers associated 
with that algorithm. For replication, the width is the number of replicas to create and the 
write-threshold is the number of DataStores that must agree to commit a transaction in order for it 
to succeed. At a minimum, the write-threshold must be a simple majority of stores as we determine 
the most recent version of an object by finding the version that the majority agrees upon. However, 
a simple majority for the write-threshold isn’t enough for real-world use since that would mean that
a recently-written object could tolerate zero device failures before becoming unreadable. Practical
systems will set this to a more conservative value of, say 4 out of 5, which would allow a write to
succeed in the presence of a failed drive and still allow one more drive failure to be sustained 
before data was irreparably lost.

Erasure-coding is an alternative to replication and will almost always be the better choice for 
real-world solutions. A quick primer on erasure coding for those unfamiliar with it is that it is a 
mechanism used to recover from data loss with far less overhead than replication. In the previous 
example, only 2 drive failures could be lost and it required 500% more storage to achieve. A good 
erasure-coding approach could tolerate 6 simultaneous failures but with only 60% more storage. A very
brief but accurate description of how this works is that you take your chunk of data and slice it 
into 10 equally sized slices. You then do some complex math to synthesize 6 more slices yielding a 
total of 16 slices of data to store. When it comes time to restore the original chunk of data, you 
just need any 10 slices, original or synthesized. In terms of the IDA numbers for erasure-coding, 
the width is the total number of slices (which could be 16 in the previous example). The 
read-threshold is the number of slices needed to restore the object (10 in the previous example). 
And the write-threshold is the number of slices that must be written for a write operation to succeed.
It functions identically to the replication scenario: its margin above the read-threshold is the guard
against failures for recently-written objects.

For every IDA, the read-threshold is a majority of the width, and the write-threshold is at least the
read-threshold. That holds for replication too. Any one replica contains the whole object, but a majority
of the stores must agree on the object's revision before we know which replica is the current one. An
object held by fewer stores than its read-threshold is lost, so choose the thresholds with that in mind.

There are three IDAs: Replication, ReedSolomon and RandomAccessReedSolomon. The last is erasure coding with
the data laid out so that an object can be appended to, read in byte ranges, and partially overwritten
without transferring the rest of it. Replication supports those operations too. ReedSolomon does not. The
[IDA guide](IDA.md) compares them and explains how each encodes objects.

Back to the StoragePools, the IDA is the most important value the pool defines but it may also 
optionally define a maximum slice size, which limits how large the objects allocated from the pool may
be. Some backends impose a limit of their own, such as the segment size of an FSIF pool. An additional point to note is that StoragePools constrain the 
data dependencies. Object data is stored exclusively amongst the DataStores contained within the 
pool and Objects cannot be moved between pools. Likewise, DataStores cannot be moved between pools. 
Their physical location can migrate but not their logical location of belonging to the pool. In fact,
the identity of a DataStore is the UUID of the pool it belongs to plus its index into the array of 
DataStores that comprise the pool.

Objects in Aspen come in two flavors: DataObjects and KeyValueObjects. Common between the two is that, in
addition to their data, they each have an HLCTimestamp indicating the time of their last update, a 
Revision which changes with each update, and a ReferenceCount. Objects are deleted when a transaction 
sets the reference count to zero.

DataObjects are traditional binary blobs. They can be overwritten as a whole and, if the pool's IDA
supports it, appended to and partially overwritten. KeyValueObjects are significantly more complex. As 
their name implies, KeyValueObjects contain key, value pairs and are implemented such that 
transactions operating on disjoint sets of keys do not conflict with one another. Their storage 
efficiency is poor and they require significantly more overhead to use but the non-conflicting 
updates to different keys can be very useful for effective implementation and use of certain data 
structures. They can also be helpful for reducing the potential for transaction contention when 
designing applications built on top of Aspen. As with everything else though, they’re an effective 
tool when used appropriately but don’t go thinking you can use these to build a solution that will 
compete with a dedicated key-value database like FoundationDB. DataObjects should be the default 
choice with the fallback option of KeyValueObjects when non-conflicting updates are truly needed.

The final core component is ObjectPointers. These are quite simple and, as mentioned before, they are 
logically equivalent to C++ pointers. They’re used to read and write the corresponding object content 
and that content cannot be accessed without them. If you lose the ObjectPointer for an allocated 
object, it is forever leaked. Consequently the same transaction that allocates an object should also 
store the pointer in an appropriate place for future retrieval, such as in the previous node of a 
linked list when adding a new node.

Logically, ObjectPointers consist of three things: the UUID of the object, the UUID of the 
StoragePool the object belongs to, and an optional array of bytes that can be used by the DataStore 
backend to locate the object within the store. The FSIF backend uses this byte array to hold the index
of the object's segment. RocksDB looks objects up by UUID and leaves it empty. Due to the optional and variably-sized array, ObjectPointers do not have a fixed size.

## Transaction Model

In addition to the four key concepts mentioned above, we need to add the concept of a Client in order 
to discuss the transaction model. Most of the details can be deferred to later though. For the moment,
just consider it to be the thing that communicates with DataStores to read objects and initiate 
transactions.

Once a client has read a few objects and wants to make changes, it creates a TransactionDescription 
which defines all the objects to be modified, the requirements that must be met for the transaction 
to commit, a primary object, and a designated leader index. The object and requirement lists are 
straight-forward to understand but the primary object and designated leader index need a bit more 
explaining. The purpose of those two attributes of the TransactionDescription is to define which 
DataStore should drive the transaction to conclusion. Clients initiate transactions but it’s up to 
the DataStores to ensure that the transactions are eventually driven to conclusion. The reason for 
this is that a Client is a single point of failure. If it crashes, there is no obvious candidate to 
take over and finish what it started. The DataStores, on the other hand, always come in groups that 
already exist for the sole purpose of providing redundancy and error recovery. The primary object 
defines which set of DataStores is responsible for driving the transaction to its conclusion and the 
designated leader is the randomly chosen index within that set of stores that will serve as the 
“designated leader” of the transaction. That store will drive the transaction to conclusion. Unless, 
of course, that store is offline. In which case, failure recovery kicks in and another DataStore will 
volunteer to take over.

Transactions are designed to let the client learn a commit as fast as possible: in one round trip, with
one durable write, in the error-free case. The TransactionDescription and updated object content are sent
along with the Prepare message, to every DataStore of every object in the transaction. Each DataStore examines
the state of its local objects and, if all the requirements are met, takes their locks and writes its
"VoteCommit" decision to persistent state, along with the TransactionDescription, its local object data, and the
Paxos promise. Only once that write is durable does it send its Promise (with the vote) to the designated leader
and its vote (`TransactionVote`) to the client. A vote never changes once written. Two conflicting transactions
cannot both gather a write threshold of commit votes on one object: the votes hold locks, and the write threshold
is a majority. So once every object has its pool's write threshold of commit votes, commit is the only outcome the
transaction can have, and the client completes `Committed` on those votes alone, without waiting for the leader.

The designated leader tallies the votes from the Promises. When every object has its write threshold of commit votes,
it announces commit to the stores and the client at once: the durable votes already decide it, so there is no Accept
round, and a commit costs each store a single CRL write, its vote. When some object can no longer reach its write
threshold, the leader proposes abort through ordinary single-decree Paxos, whose only value is abort: it sends the
Accept messages and announces abort once a quorum has accepted it. The stores learn the outcome from the leader, so
it takes them a little longer than the client. Abort is never learned from votes.
The client completes `Aborted` only on the leader's message, after Paxos has chosen abort. Aborts are not the fast
path, since the client retries them anyway.

It's worth pointing out that the transaction recovery process is pessimistic. The DataStore driving a recovery
does not have the full data for every object being modified and so cannot re-transmit Prepare messages with each
store's local object updates. Recovery and every other store-side driver therefore send prepares that prefer abort.
On such a prepare, a DataStore that has not yet voted never checks the transaction's requirements. It proves the
commit at once if an object it hosts already shows the transaction's update. Otherwise it waits (up to 5 seconds) for
the client's own prepare, and votes abort if none arrives. Recovery therefore never gathers fresh commit votes. But no
driver ever proposes abort unless its tally is abort-certain: some object has too few possible commit votes left to
ever reach its write threshold. Otherwise it waits, or re-proposes an abort its promise quorum already accepted. If
enough stores voted commit, recovery commits.

One reason transactions are intended to commit/abort as fast as possible is that once a DataStore 
votes to commit a transaction, the objects it hosts are locked to that transaction until the 
transaction completes with a commit/abort decision. If two transactions simultaneously try to update 
the same object, a DataStore grants VoteCommit to at most one of them: the other sees a collision with the lock
holder, which is an ordinary VoteAbort. There is one exception. If the transaction builds on the holder (it requires
the revision the holder writes, of the object or of one of its keys, and the holder still holds its locks), the DataStore withholds its vote until the
holder releases its locks, then checks the requirements again. Past `Tx.CollisionWait` (500 ms, checked at the store's
1 s heartbeat) it stops waiting and votes abort. A withheld vote takes no locks, so waits cannot form cycles.

A driver tallies the votes per object, against the `w` (width) and `t` (write threshold) of the object's pool, with
`c` commit votes and `a` abort votes from the current round:

1. Abort-certain, `w - a < t`: the object can no longer reach `t` commit votes. Any abort-certain object makes the
   proposal abort, so abort needs more than `w - t` abort votes on some object.
2. Commit-certain, `c >= t`, on every object: the driver resolves commit at once, with no Accept.
3. Otherwise the tally is undecided and the driver waits. A store that is silent, or answers `Undetermined` (it
   learned the outcome before voting), casts no vote, so a lack of commit votes alone never aborts. A promise quorum
   that reports an accepted abort lets the round re-propose it.

No timestamps are compared. Votes are immutable and only accumulate, so drivers that see the same votes reach the
same outcome. An undecided tally never proposes abort, however long it waits; such a transaction ends by expiry
(see the next section). Contention is expensive to resolve, so applications should be designed to avoid it in the common case.

### The Transaction Horizon
Messages can be delayed, duplicated and lost, and DataStores cannot remember every finished transaction forever. That
combination is dangerous. If a store forgot a finished transaction and then received a delayed copy of its Prepare, it
would take it for a new one. Aspen prevents this by bounding the lifetime of every transaction. The bound is the
**transaction horizon**: 20 seconds, measured from the transaction's start timestamp.

* **Joining.** Past the horizon, no DataStore joins a transaction it does not already hold. Every store remembers the
  outcome of a transaction for longer than the horizon, so no store ever rejoins a transaction it forgot. A store that
  has just been loaded, for example after its host restarted, no longer has that memory. It refuses every transaction
  that it could have taken part in before it went down.
* **The client.** The client re-transmits its Prepare messages until the horizon plus 2 seconds has passed. If it still
  has no answer, the commit fails with `TransactionOutcomeUnknown`. This is not an abort: the transaction may have
  committed. `TransactionAborted`, in contrast, is final. How applications should handle the two is described in the
  [Usage Guide](UsageGuide.md#transaction-outcomes).
* **The stores.** Most transactions still in progress at the horizon are simply finished by the DataStores that hold
  them. One that remains unresolved or unfinalized about 8 seconds later **expires**. From then on its stores cast no
  votes and accept no proposals for it, so their states are final. Each store that holds it asks all of the others for
  their state and decides from the replies.

Expiry has three possible results:

1. **Commit**, when the votes prove that commit is the only outcome the transaction can have had.
2. **Discard**, when an accepted abort, or too few commit votes, rules a commit out.
3. **Hold**, when the replies do not settle it, typically because a store is offline and could have cast the deciding
   vote. The stores keep asking, and the transaction's objects stay locked until the missing store returns or is
   replaced.

A transaction is never discarded if its client may have been told that it committed. The one exception is when so many
stores are lost that the update has fallen below its read threshold. The data is gone in that case, and the discard is
logged as an error.

The horizon compares a timestamp made by the client with the clocks of the storage hosts, so **all machines must keep
their clocks synchronized**, with NTP for example. DataStores ignore a transaction whose start time is more than 2
seconds ahead of their own clock until their clock catches up. A client whose clock is far behind starts transactions
that are already too old to join.

**The join ceiling.** A store that has just been loaded has to know which transactions it could have taken part in
before. Judged by its load time alone, that would be every transaction started before the load, including those started
while its host was down, which it cannot have seen. If the stores of several hosts refused those, the transactions could
end with an unknown outcome. Each host therefore keeps a **join ceiling**: a timestamp on its disk that it raises every
250 ms to about 3 seconds ahead of its clock, and never lowers. A store joins only transactions that started before the
ceiling already on disk. After a restart, the ceiling left by the previous process thus proves that the host's stores
never joined a transaction started at or after it, so they may safely join those. After an outage of more than about 3
seconds, that includes every new transaction. Should the host fall behind in raising its ceiling, its stores sit out the
newest transactions until it catches up. This can delay transactions, but it is never unsafe. The ceiling says nothing
about a store that arrives from another host. Such a store refuses transactions started up to 10 seconds after its
arrival instead.

The horizon limits only how long a transaction may take to be *decided*. FinalizationActions may run for longer, and
DurableTasks, which are sequences of transactions, have no limit at all.

### Replay Safety
As a second line of defence, every transaction is required to contain a **pin**: a write that invalidates one of the
transaction's own requirements once it has been applied. Overwriting an object at a required revision is the typical
example. The write changes the revision, so a replay of the same transaction fails its requirement and cannot commit a
second time. Allocations, locks and "key must not exist" requirements are not pins. A transaction without a pin is
refused, unless the application declares that repeating it would be harmless.

For a related reason, most blind updates to KeyValueObjects are refused as well. Two DataStores may apply two
transactions in opposite orders, so the updates must carry enough information for both to arrive at the same result.
For example, deleting a key requires naming the revision of the key being deleted. The [Usage Guide](UsageGuide.md)
lists the rules.

### Reads
To read an object, a client asks all of the DataStores in the object's pool and waits until a read-threshold of them
agree on the object's current revision. DataStores that are slow or offline do not matter as long as the rest are
sufficient. Reads take no locks, and they see only committed data: a store serves only the state it has applied, and
it applies only committed transactions. Reading several objects one after another does not produce a snapshot of
them, though. `client.readSnapshot` does: it returns the committed state of every requested object at one moment, at
the cost of at least one extra round of settled reads (see [Settled Reads](#settled-reads)). A read inside a
transaction is isolated only if the transaction states it as a requirement ([ACID.md](ACID.md)). A client always sees the transactions it recently learned have committed. If a store has not applied
one of those yet, the read waits for it.

**By default, reads never time out.** The client keeps re-sending its request until it can restore the object or learns
something that retrying cannot change, such as that the object was deleted. When a network partition or a set of downed
hosts makes an object unreachable, the application simply pauses and carries on once the stores return. That removes an
entire class of error handling. The cost is that a Future returned by a read may stay incomplete for hours.

Where that is the wrong trade-off, a read timeout can be requested. `client.withReadTimeout(duration)` returns a reader
with all of the client's read methods, whose reads fail with `ReadTimeout` once the time has passed. A `ReadTimeout`
says nothing about the object. It may exist and be perfectly healthy, so never treat a timeout as a deletion. Aspen uses
timed reads for its own background work: store repairs and rebuilds use them to step past an object that cannot
currently be read and come back to it later. See [Timed reads](UsageGuide.md#timed-reads) for an example.

Reads are also never used to repair stale stores. That is the job of the repair process described below.

#### Settled Reads
An ordinary read promises less than it may seem to. It reflects every transaction the client knows has committed, but
a client can learn of a commit without being told directly. Suppose transaction T updates objects A and B, which are in
different pools. A client reads A and sees T applied, so T has committed. When it then reads B, the stores of B that
have applied T may be slow to answer. Others voted to commit T and still hold its lock on B, but have not applied it
yet. A read-threshold of those stores can agree on B's old revision, and the read returns B as it was before T. The
client has seen T's effect on A and then the state T replaced on B.

Most applications never notice. Their data structures are designed so that a stale read leads to a failed transaction
requirement and a retry, not a wrong answer. Some algorithms rely on the order of their reads to prove that nothing was
missed, though. The system event log reader is one: it reads an object to learn that an entry has moved, then reads
the object the entry was moved to. If the second read could return the state from before the move, the entry would
appear in neither place.

For these, `client.settledReader` returns a reader whose results reflect every transaction that committed before the
read began, whether or not the client knows of it. It works because a store that voted to commit a transaction keeps
the transaction's locks until it applies it. A committed transaction has a write-threshold of such stores. The stores
that neither applied it nor hold its lock are too few to reach the read threshold on their own. A settled read
therefore uses no reply from a store until that store has released every write lock its first reply held. Locks taken
after the first reply are not waited for, so a stream of new transactions on a busy object cannot hold the read back.

The price is waiting. Each of those transactions must resolve at the store holding its lock, which normally takes a few
milliseconds. When the transaction cannot yet be decided, because one of its stores is silent and the outcome depends
on that store's vote, the wait can last for hours. Returning early would break the guarantee, so a settled read never
does. Callers that must not wait forever use `client.settledReaderBy(deadline)`, whose reads fail with `ReadTimeout` at
the deadline. All of this cost falls on the settled reader alone. Ordinary reads and transactions are unaffected, and
that is why settled reads are not the default.

### Finalization Actions
In addition to the content mentioned in the previous section, TransactionDescriptions also carry a 
list of FinalizationActions. These are cleanup activities that must be successfully completed before 
the state for a transaction that resolved in a commit can be forgotten by a DataStore. 
FinalizationActions provide “at least once” guarantees and must be idempotent as the transaction 
recovery process can cause them to be executed multiple times.

FinalizationActions are intended for short-duration activities only as they consume persistent 
storage space and, if too many are left running at once, they could potentially clog up the 
transaction system resulting in slowdowns or potentially even lockups in the extreme case.

Two example use cases that Aspen uses internally are recording DataStores that are suspected of 
having been offline during a successful transaction commit so the object can be later repaired and 
inserting an ObjectPointer for a newly allocated node in a distributed B-Tree into the tier above it. 
Both are idempotent, short-duration activities that are well suited to this lightweight mechanism.

### Durable Tasks
For long-duration and/or multi-step tasks, Aspen provides a crash-proof DurableTask solution that 
consists of two things: a UUID that identifies the task type and an ObjectPointer to the 
DurableTask’s state. As each step in the task is completed, the state object is updated to indicate 
that the next step should be started. Should the entity driving the task crash, the task can be 
recovered and restarted later, either by the recovered entity or some other volunteer. Upon recovery, 
the state of the task is read and the current step is restarted.

In addition to crash-recovery, DurableTasks can also provide exactly-once guarantees when needed. To 
do this, simply add the objects that need to be modified exactly once to the transaction that updates 
the task state. Either the operation succeeds and the task moves on to the next step or the operation 
must be retried until success is achieved.

### Tiered Key Value Lists (TKVLs)
The Tiered Key Value List is the general-purpose distributed data structure that supports most of 
Aspen’s internal structure. It is essentially a distributed B+ Tree implemented in terms of tiers of 
linked lists with sorted key-value pairs. The bottom tier, Tier-0, stores the data and the linked 
list tiers above it contain pointers to the nodes in the tier below with the key being the minimum 
key allowed within the node, just like a standard B+ Tree. Any element can be found by starting with 
the first node of the tier-0 linked list and simply scanning to the right until the target key is 
found. The upper tiers simply serve as a short cut to reduce the amount of scanning required to find 
the target key.

The wrinkle is that navigating left-to-right within a single tier is guaranteed to be consistent due 
to transactional updates inserting and removing nodes from the linked list. Top-to-bottom navigation, 
however, is not guaranteed to be consistent. To reduce the potential for transaction contention, 
inserting or removing a node from a tier does not also include the insertion/removal of the pointer 
to it in the tier above. Instead, the transaction that does the insertion/removal includes a 
FinalizationAction that will modify the upper tier on its behalf. This is a short-duration operation 
and multiple attempts at performing the same action do not cause problems so it is well suited to 
being implemented as a FinalizationAction.

The potential for downward pointers being missing or pointing to nodes that no longer exist 
complicates the tree navigation logic a bit and may require some additional scanning but the result 
is a scalable tree structure that can hold vast quantities of data and that has minimal potential for 
transaction contention. By default, KeyValueObjects are used for all nodes so individual insertions and
removals have little chance of running into conflicts. 

Trees may also be built from DataObjects. These are far more compact, particularly with erasure coding, but
every update rewrites a whole node at its current revision. They're intended for trees with a single writer
or very little contention. The block map of a virtual disk is one example.

### Recovering From Missed Transactions
A transaction commits once a write-threshold of each object's DataStores has voted for it. The remaining stores
may have been offline or may have missed the messages, and their copies of the objects are then out of date. To
find and repair those copies, each StoragePool has two TKVLs:

* The **error tree** lists objects that are likely in need of repair. When a transaction is finalized, the
  DataStore driving it looks for stores that have not confirmed the update within a couple of seconds, or that
  reported an error while applying it. It adds an entry for each object such a store hosts.
* The **unacknowledged commits tree** lists transactions that a store voted to commit but did not confirm applying.
  A store recovering from a crash uses it to learn that such a transaction did commit, even if every other
  store has long since forgotten it.

The keys in both trees begin with the 1-byte index of the DataStore within the StoragePool. An error tree key
continues with the UUID of the object, and its value contains the time of the missed transaction and what is needed
to rebuild the ObjectPointer. The 1-byte prefix ensures that all of the key-value pairs for a specific DataStore bunch
together and, as the tree size grows, each store effectively gets its own sub-tree within the overall TKVL.

To repair the errors, each host periodically scans both trees on behalf of each of its online DataStores. A store is
scanned about every 30 seconds while there is work to do, backing off to every 15 minutes when there is none. A scan
repairs several entries at once, and one that runs out of time is resumed where it stopped. For each
entry, the repair process reads the current state of the object and brings the store's copy up to date. The
entry is then removed. Objects that are locked by a transaction in progress, or that cannot be read at the moment,
are left for a later scan. This process continues on indefinitely as missed transactions can happen at any time.

An out-of-date copy can make its store vote against transactions, and an object may have to wait long for its turn when
there are many entries. So when a store votes to abort a transaction because an object is not in the state the
transaction requires, its host looks the object up in the error tree, and repairs it at once if it has an entry.

One point to note is that transactions modifying the bootstrap pool's own error and
unacknowledged commits trees disable the usual FinalizationAction that records missed updates when DataStores may not
have successfully handled the transaction. This prevents an infinite loop from forming when the
DataStores hosting those trees are unavailable. Elsewhere tracking stays on, entry deletions included:
an entry about one pool lives in a tree one level closer to the bootstrap pool, so the chain of entries
ends there. Repairs to the objects comprising the bootstrap pool's own trees are made by the repair
service's periodic sweep of those trees on each store of the bootstrap pool, which reconciles the
store's copy of every node against the other stores.

### Recovering Lost DataStores
In addition to the trees above, each StoragePool also has an “allocation tree”. When objects are allocated, the
allocating transaction has a FinalizationAction to insert a pointer to the newly allocated object into the
allocation tree. If a store is lost due to the failure of its underlying storage media, it is rebuilt on another
device. An empty DataStore backend of the appropriate type is created and the allocation tree is walked from left to
right. As each object is read, the lost store's slice of it is computed and written to the new DataStore.

A rebuild can take a long time, so it must cope with whatever happens in the meantime:

* Progress is saved periodically. If the host restarts, the rebuild resumes from where it left off.
* Objects may be modified after the rebuild has passed them. Those updates are recorded in the error tree, just as they
  are for a store that is offline, and are repaired once the rebuilt store is in service.
* Objects allocated recently may not be in the allocation tree yet. Before the walk, the rebuild asks the other stores
  in the pool for the allocations they have in progress and restores those objects as well.
* An object that cannot be read is retried. If it remains unreadable, the rebuild does not finish, as finishing would
  silently lose that store's slice. An operator who knows the object is lost for good can tell the rebuild to
  proceed without it.

A rebuilt store has lost more than its objects. It also lost its memory of the transactions it was voting on. It
therefore takes no part in transactions that started before its rebuild finished, or within a few seconds afterwards,
so it can never contradict a vote cast by its former self.

Rebuilds are started by the operator's declaration that a device has failed, or by a host that finds that a store on
one of its devices is missing or damaged. A host going offline never starts one. Its stores are expected to return, and
repair brings them up to date when they do.

## Self Hosting
Much of Aspen’s functionality is implemented in terms of itself. All the metadata needed to define 
and operate an Aspen system is stored within the system itself. Similarly, background services and 
tasks needed to operate the system and keep it healthy are defined in terms of Aspen objects.

### Metadata
When an aspen system is bootstrapped, it creates a pool named “aspen-bootstrap” that contains the 
metadata needed to define and operate the system. Specifically, that metadata includes:

* Host Machines
* Storage Devices
* Storage Pools
* Storage Pool Groups
* Storage Device Sets
* Allocation Groups

One point to note is that the primary identifier for all metadata entries is a UUID. Some entries  
also have human readable names for convenience but, internally, everything is implemented in terms of 
UUIDs.

Bootstrapping also creates a second pool, “aspen-metadata-1”, and an Allocation Group
containing it, “aspen-default-storage-pool-metadata”. They hold the trees that track the content of all the other
pools. See [Metadata Pools](#metadata-pools) below. Each of the two pools belongs to a Storage Pool Group of its own,
“aspen-bootstrap” and “aspen-metadata”.

#### Host Machines
Storing the list of hosts that comprise the system within the system itself does lead to a 
bootstrapping issue when bringing the system up. To support this, all applications connecting to an 
Aspen system, including the Aspen command-line utility and the storage hosts themselves, must use a 
bootstrapping configuration that lists the network connection information for the machines 
hosting the DataStores that belong to the “aspen-bootstrap” StoragePool. Once an application has 
access to this pool, it can look up the connection information for all other host machines.

Each host keeps a copy of the bootstrapping configuration, updates it as those DataStores move, and serves it over HTTP.
Clients start with a small client configuration file that holds their credentials and a list of hosts to fetch
the current bootstrapping configuration from.

In addition to network connection information, the host metadata also includes a list of all 
StorageDevices it contains.

#### Storage Devices
The primary intention for StorageDevice metadata entries is to define all of the physical storage 
media available within an Aspen system. Typically this will be hdd, ssd, and NVMe drives but could 
also refer to more exotic setups like RAID arrays or LVM volumes in the (unlikely) event it makes 
sense to do so.

The data tracked for each StorageDevice is:
* Host Machine Id the device belongs to
* Storage Device Set Id the device belongs to
* Status: Operational, ShuttingDown, Shutdown, or Failed
* Health, as observed by its host: Healthy or Hung
* Total size in bytes
* Approximate current usage in bytes
* The list of Data Store Ids assigned to this device and their associated state which is one of: 
  Initializing, Active, TransferringIn, TransferringOut, Rebuilding, Offline

When a StorageDevice fails, it is always considered a total loss and all DataStores it was hosting 
are considered lost as well. Declaring a device failed is a decision made by the operator and it cannot be
undone. Aspen then rebuilds each of the device's DataStores on another device from the same Storage Device Set
as the store's pool.

Drives don't always fail cleanly. Some simply stop responding, leaving every operation on them stuck. To detect this,
each host periodically writes and syncs a small file on each of its devices. A device whose probe has been stuck for too
long is marked Hung, and it returns to Healthy if the probe ever completes. This is for information only at present:
nothing is moved off of a Hung device automatically.

#### Storage Pools
The metadata entries for StoragePools contain the following items:
* Storage Pool Group Id the pool belongs to
* IDA
* Optional maximum slice size (fixed at creation)
* Storage Device Set Id the pool is assigned to
* Maximum store size in bytes
* Approximate current usage in bytes
* List of Allocation Group Ids the pool is a member of
* Array of StoreEntries with one entry per DataStore
* Roots of the Allocation, Error, and Unacknowledged Commits Trees
* Backend configuration for the pool's DataStores

The maximum slice size is the most any one DataStore will hold for a single object (see
[Object Size Limits](#object-size-limits)).

There are a few other items as well but those are the key elements. The array of StoreEnties requires 
a bit more explanation. The StoreEntry is a tuple of (StorageDeviceId, HostId). The StorageDeviceId 
alone is technically sufficient since we can use that to look up the StorageDevice metadata which 
contains the Host Machine Id. However, that would mean multiple extra reads with no additional 
benefit for an extremely common operation so we cache the Host Machine Id in the StoragePool.

Maximum DataStore size and current usage is a fuzzy issue. The only hard limit is that DataStores 
cannot exceed the size of the physical media backing them. In Aspen, DataStores are either completely 
healthy or completely lost. There is no concept of partial failure, it’s all or nothing. So 
DataStores cannot logically straddle physical media. The “maximum size” in the StoragePool’s metadata 
is a soft limit. Like the pool's other settings, it is fixed by the pool's Storage Pool Group.

In practical terms, DataStores should generally be kept small compared to the size of the backing 
media. 10% is a good rule of thumb. The reason for this is to facilitate rebalancing efforts where 
DataStores are shuffled between StorageDevices to keep their usage approximately equal. Adding and 
removing StorageDevices is implemented in terms of rebalancing and is also facilitated by having 
small stores relative to the size of the media.

When it comes to current usage, this value is a best-effort guess that is complicated by a number of 
factors. One is that while all DataStores should, in theory, report back the same value, practical 
complications like missed transactions that add, delta, and change the size of objects can be missed. 
This skews the values between stores so an average is the best we can do. Another complication is 
that not all backends can report an accurate number. RocksDB, for example, doesn’t immediately clean 
up deleted data so it may report much higher usage than necessary.

##### Object Size Limits
Two global caps (`common.SizeLimits`) bound every transaction: no object may exceed **8 MiB**, and no transaction may
give any one DataStore more than **32 MiB** to log, counting its serialized description and the object data that
store receives. Both come from the Crash Recovery Log, which keeps one store's part of a transaction in a single log
entry of at most half a CRL file, so the per-store cap sets the minimum size of every CRL (see
[Implementation](#implementation)). They could be raised in future releases; they are not limits of the design.

Below the 8 MiB cap, limits are expressed per slice. `maxSliceSize` is the most any one DataStore holds for one
object. A pool may declare one, which comes from its pool group (`createStoragePoolGroup`, or `--max-slice-size` on
`create-pool-group`), and its backend may impose its own, such as an FSIF pool's segment size. Each store enforces the
smaller of the two, read from its own config file. An allocation group may declare one too (`createAllocationGroup`, or
`--max-slice-size` on `create-allocation-group`). A group's limit is a floor its members must meet: a pool or group may
join only if it has no limit or one at least as large, so an allocation sized for the group fits whichever member is
chosen. An unlimited group accepts only unlimited members. All of these limits are fixed at creation.

Pools and allocators report the largest object they accept as `maxObjectSize`. It is exact to the byte, at most
8 MiB, and derived from the slice limit by the IDA (`k` is the read threshold):
* Replication: `maxSliceSize`, since every slice is a full copy
* ReedSolomon: `k * maxSliceSize - 1`
* RandomAccessReedSolomon: `(maxSliceSize / cellSize) * (k * cellSize) - 8`, the 8 being the length trailer

Key-value objects have a lower limit. Updates to different keys of one object may commit on different sets of
stores, so each slice keeps room for updates its store hasn't seen yet: it may grow to only about
`writeThreshold / width` of `maxSliceSize`, 2/3 of it for a `Replication(3, 2)` pool.

How much of the per-store cap an object uses also depends on the IDA. Replication sends every store the whole
object, so four 8 MiB objects in one replicated pool already exceed 32 MiB. Erasure-coded pools send each store
about `1/k` of each object.

The limits are enforced twice. While building a transaction, the client throws `ObjectSizeLimitExceeded` or
`TransactionSizeLimitExceeded`; its checks are the exact inverse of the stores', so a transaction that builds is
never aborted for size. Later updates to key-value objects are the exception, since the client doesn't know their
current content. Stores check independently: they vote to abort with `SliceSizeExceeded` when a slice would grow past
its limit, and drop a prepare over the transaction cap. An update that doesn't grow a slice that is already over the
limit, such as shrinking or deleting the object, always passes.

##### Metadata Pools
Every pool has an allocation tree, an error tree and an unacknowledged commits tree, and these grow along with the
pool. Aspen keeps them in **metadata pools**, StoragePools that hold nothing else. A pool's own state object stays in
the bootstrap pool, because it is small and every client needs it to find anything. The trees it points to live
elsewhere:

| Pool           | Where its trees live                              |
|----------------|---------------------------------------------------|
| Ordinary pool  | A metadata pool, reached through a metadata group |
| Metadata pool  | The bootstrap pool                                |
| Bootstrap pool | The bootstrap pool itself                         |

There are three reasons for this arrangement.

* **Keeping the bootstrap pool small and quiet.** Every client and host must reach the bootstrap pool before it can do
  anything else, so it should stay small and lightly loaded. Every allocation in the system writes an allocation tree,
  and every missed update writes an error tree. If those trees lived in the bootstrap pool, its size and its write
  traffic would grow with the size of the whole system.
* **Scaling and placing metadata independently.** Metadata pools are organized into metadata Allocation Groups, which
  accept only metadata pools and other metadata groups. When a pool is created, its trees are allocated from the
  default metadata group unless its pool group names another. As the system grows, metadata capacity is added by
  creating another metadata pool in a pool group that is assigned to the metadata group. Metadata pools can be placed
  on faster devices than the data they describe, since they take a write for every allocation. A separate group can
  also keep a site's metadata at that site.
* **Ending missed-update chains.** Recording a missed update is itself a transaction, and that transaction can miss a
  store too. The layout is a strict hierarchy, so an error tree entry about a pool is always written one level closer
  to the bootstrap pool. A chain of missed updates therefore walks downward and ends at the bootstrap pool. Only there
  does a pool's tree live in the pool itself, so only there is missed-update tracking turned off (see
  [Recovering From Missed Transactions](#recovering-from-missed-transactions)). Allowing a pool's trees in the same pool,
  or in a cycle of pools, could produce an endless chain of entries. Every path that could build such a layout is
  refused: whether a pool group or allocation group is for metadata is fixed when it is created, and a pool or group
  may join only a group of the same kind.

Metadata pools are as critical as the pools that depend on them. Without its metadata, a pool cannot record new
allocations or rebuild a lost DataStore, so metadata pools should be protected at least as well as the data they
describe.

#### Storage Device Sets
Storage Device Sets aggregate StorageDevices and other StorageDeviceSets into logical groups of 
storage. The sets have a fixed numeric level assigned to them. Level-0 sets consist exclusively of 
StorageDevices and Level-1+ sets consist exclusively of StorageDeviceSets below their level (using 
explicit levels is just a simple way to prevent the accidental formation of cycles).

Sets are defined by the runtime operators and are tailored to the deployment and use case. Using a 
distributed file system as an example, it might make sense to define the Level-0 sets: 
sacramento-5400rpm-hdd, austin-5400rpm-hdd, boston-5400rpm-hdd. Then maybe the Level-1 set 
us-5400rpm-hdd that contains those three Level-0 sets.

StoragePools are assigned to a specific StorageDeviceSet and spread their DataStores uniformly across 
the set members. So, a pool assigned to sacramento-5400-rpm-hdd would be local to Sacramento. A pool 
assigned or migrated to us-5400rpm-hdd would have its DataStores spread across the three regional sites.

Level-0 StorageDeviceSets also define the scope in which rebalancing efforts are made. A background 
task periodically queries the current usage of StorageDevices in Level-0 sets and will migrate 
DataStores between members of the set to keep all members as close to balanced as possible. This 
mechanism is also used to gracefully add and remove StorageDevices from the set.

#### Allocation Groups
AllocationGroups exist to spread object allocations across a group of StoragePools or other 
AllocationGroups. Similar to StorageDeviceSets, AllocationGroups use the same Leveling strategy to 
form groups of groups for allocation purposes.

An AllocationGroup may carry a maximum slice size, fixed at creation, that every member must meet (see
[Object Size Limits](#object-size-limits)).

An AllocationGroup also has an IDA policy, fixed at creation. Under the default `ExactMatch` policy the group is
created with an IDA and every member pool or group must have an IDA equal to it (same type and every parameter);
mixing IDAs is almost always a mistake. `AllowAll` groups accept any member.

Allocation groups track the approximate usage of all group members and employs a weighted selection 
method when choosing a pool or group to allocate an object from. Pools and groups that are relatively 
empty will receive proportionately more allocations than those that are more full.

#### Storage Pool Groups
Pools are fixed in width and small compared to the devices that hold them, so a system needs many, and more are created
as it grows. A StoragePoolGroup lets the operators manage them together. It holds:
* A description of what the pools are for
* The settings of its pools: IDA, slice and store size limits, backend, and whether they are metadata pools
* The AllocationGroups and the StorageDeviceSet the pools are assigned to
* The list of its pools

Every pool is created in a pool group and stays in it. The settings are fixed when the pool group is created, so all
of its pools are always alike. A pool group with other settings may be assigned to the same AllocationGroup if that
group's IDA and slice size rules allow it.

The assignments may be changed. The pool group records what is wanted, and each pool's own metadata what has
taken effect. A DurableTask compares the two and brings the existing pools into line, migrating at most one pool at a
time to a new StorageDeviceSet. New pools follow the change from the start.

Only the management of pools uses pool groups. Reads, transactions, allocation, rebalancing and repair work with the
pools themselves.

### Durable Services
DurableTasks are good for defining multi-step operations that can recover from crashes. However, 
something must detect that a DurableTask needs to be resumed in the event of a crash. Some tasks are 
local to a persistent entity like a host machine which can know to look for and restart any tasks 
that it was running previously. However, not all entities connecting to an Aspen system will 
necessarily be persistent. The Aspen CLI, for example, can initiate long-duration operations such as 
rebalancing a StorageDeviceSet but it would be completely unreasonable to expect that CLI process to 
drive the potentially multi-hour process to conclusion and reconnect and resume that operation should 
the CLI crash. A more general-purpose mechanism is needed.

On a related note, some persistent services need to be continually run. Rebalancing, for example, 
must periodically scan StorageDevices and shuffle DataStores around to ensure smooth operation. It 
needs to always be running somewhere in the system.

To solve these issues, Aspen includes the concept of DurableServices. These are similar to 
DurableTasks in that they use a UUID to identify the service type and an object to store the service 
state but they are intended to always be running somewhere in the system. To facilitate this, there 
is a global DurableServices TKVL. The key is a UUID identifying the service instance and the value is 
a tuple of (ServiceTypeUUID, leaseExpiryTimestamp, stateObjectPointer).

All host machines periodically scan the durable services tree and examine the lease timestamps. If a 
host sees that the timestamp for a service has expired, it will attempt to claim ownership of the 
service. If it succeeds, it uses the ServiceTypeUUID to look up a factory for creating the 
DurableService instance and invokes it.

Presently there are four DurableServices: the SystemTaskExecutorService, the RebalancingService, the
NetworkCachingService, and the EventLogDurableService.

#### SystemTaskExecutorService
This service periodically scans a global TKVL where DurableTasks can be registered that need to be 
executed. To prevent a single machine from being overloaded, the service doesn’t execute the task 
itself. Instead, when a new task is found, the service chooses a random host machine and asks that 
machine to execute the task on its behalf. A heartbeating mechanism is used to ensure the task 
remains running and if the heartbeats stop, the task is reassigned to another machine. Upon 
completion, the entry for that task in the global TKVL is deleted and the service forgets it ever 
existed.

To ensure timely action to newly registered tasks, a nudge message is sent to the service to cause it 
to immediately re-scan the global TKVL. Thus if the CLI creates a DurableTask to rebuild the DataStores
of a failed device, it will send the nudge to the service so it picks the task up immediately 
rather than waiting for the next polling cycle to notice it.

#### RebalancingService
As the name implies, this is a service that periodically scans the usage of StorageDevices in level-0 
StorageDeviceSets and initiates DataStore transfers to balance the usage across the set members. By 
default, this is done every 8 hours but the Aspen CLI may be used to trigger an immediate rebalance. 
A motivator for doing so would be after adding a few new StorageDevices to an almost-full set. The CLI
can also change the interval or disable automatic rebalancing.

A DataStore is offline while it is being transferred, so a transfer is only started if enough of its pool's
other DataStores are online. As long as that is the case, multiple transfers run at once.

#### NetworkCachingService
Hosts and clients cache the network location of the hosts and DataStores they communicate with, and learn of changes
through gossip. A node that was offline may miss some of those messages. Once a day, this service writes a snapshot
of all host addresses and DataStore locations. Hosts and clients read the snapshot to catch up on what they missed.

#### EventLogDurableService
The system event log is a time-ordered log of events, stored in Aspen objects. An event has a timestamp, a type UUID, and
a binary payload defined by the application. Any client may log one, either by itself or as part of a larger transaction.
In the latter case, the event is logged if and only if the transaction commits.

Logging an event inserts it into a TKVL so that clients logging events do not conflict with one another. This service
then moves the events from that tree into large, compressed objects sorted by time. It also passes each event to the
observers that have been registered with the log. Observers are best-effort and may miss events.

Reading a range of time returns every event logged before the read began, but may return an event more than once.

### The Radicle
If you’ve ever seen a grove of Aspen trees, you probably didn’t realize you were looking at a single 
organism, not a collection of individual trees. Aspens grow in large clonal clusters, formed from a 
single seedling, and sprout new trees as the clusters spread through the soil. Essentially, they are 
nature’s implementation of a distributed graph that can live for tens of thousands of years and is 
robust against the destruction of individual trees.

In Botany, the radicle is the first part of the seedling to emerge from the seed. Correspondingly in 
Aspen, the Radicle is the root object from which all others can be found. The Radicle stores the root 
node for the HostMachine, StorageDevice, StoragePool, StoragePoolGroup, StorageDeviceSet, and 
AllocationGroup TKVL trees along with a TKVLs for a general purpose NameRegistry which maps namespaced names to UUIDs
and a general purpose ObjectRegistry which maps UUIDs to ObjectPointers. Applications built on top of Aspen may use
these two registries to obtain references to their distributed data structures without needing to modify the Radicle
directly.

# Implementation
Several languages were tried for implementing Aspen but Scala ultimately won out in the end. The 
flexibility of the JVM paired with Scala’s excellent support for asynchronous programming hit the 
sweet spot for the initial implementation.

One aspect of the codebase that was hinted at in previous sections is that Aspen clients can inject 
their own implementations for DurableTasks, Services, and FinalizationActions into the library. Aspen 
defines a RegisteredTypeFactory that contains a single abstract UUID variable. When an instance of a 
Service, DurableTask, or FinalizationAction is needed, it looks up the RegisteredTypeFactory for the 
given UUID and dynamically casts it to a factory class that can create an instance of the appropriate 
type. If the cast succeeds, the appropriate subclass can be constructed. Applications built on top of 
Aspen can pass in a list of RegisteredTypeFactory instances at initialization time to allow their own 
subtypes to be used.

One big caveat to note with this approach is that those types must be passed to every host and client 
attached to the Aspen system. FinalizationActions are executed by the machines hosting the DataStores 
so they must have access to the code that implements the actions. Hosts started from the command line 
load these types from user-supplied jar files (`aspen host --load-jars=<version>`) using a classloader 
and Java's ServiceLoader. See "Loading Your Types into Hosts" in UsageGuide.md.

Another point to note is that Aspen’s networking subsystem is pluggable. The initial implementation 
was built on top of ZeroMQ for simplicity and has since been replaced by one based on Netty & QUIC. All
connections use mutual TLS, with certificates issued by a certificate authority that is created when the
system is bootstrapped.

Hosts use a gossip protocol to track which of them are online and to spread news such as a DataStore having moved.
Applications may use it to send small, best-effort messages to all other clients, to invalidate caches for example. See
“Gossip” in the [Usage Guide](UsageGuide.md#gossip). A client may also listen for messages that other clients send
directly to it. See “[Client-to-Client Messages](UsageGuide.md#client-to-client-messages)”.

Most people that have spent much time with real-world, large-scale distributed systems realize that 
you can’t rely on direct communication with network endpoints for correctness. Machines go offline, 
network partitions cut off communication, and all other sorts of things can go wrong that make “do 
this now” communication unreliable. A common pattern in Aspen’s implementation is to write a request 
for action, such as registering a DurableTask with the system service for execution, into a location 
that is periodically polled and sending a “nudge” message that causes the service to poll immediately 
rather than waiting for the next timeout to expire. This has the same effect as a “RunThisTaskNow” 
direct message but it’s guaranteed to be reliable even if the nudge message is lost because the 
polling operation will eventually pick it up.

An important note about polling operations in Aspen though is that, because reads do not time out by default,
all polling operations need to be protected against pileups. If a network partition occurs that cuts 
off communication, potentially hundreds or thousands of read operations could be initiated and all of 
them will flood the system when communication is restored. The BackgroundTaskManager class has a 
scheduleNonConcurrentPollingTask() for this purpose that only invokes the supplied function if the 
previous call has completed. If a poll should give up and try again later rather than wait, read with a timeout as
described in [Reads](#reads). A timed-out read stops re-sending its request, so it leaves nothing behind
to pile up.

Hosts are designed so that a problem with one device or DataStore stays there. Each DataStore is owned by a single
thread at a time and shares no state with the others, so the code that processes transactions needs almost no locks. All
disk operations run on threads that belong to the device in question. Consequently, a drive that stops responding
stalls only its own DataStores while the rest of the host carries on.

The host's own periodic work follows the same rule: whatever waits for a disk must not wait on a shared thread. The
[join ceiling](#the-transaction-horizon) is the main example. It belongs to the host rather than to a device, and each
time it is raised the host waits for the disk, so this is done on a thread that does nothing else. It is also a polling
operation in the sense described above: a renewal that comes due while the previous one is still being written is
skipped. Without these two precautions, a disk slower than the renewal period would let renewals pile up on the threads
that also complete transactions, whose objects would then stay locked for longer and longer.

In terms of operational safety, Aspen uses a crash-only architecture. There is no clean shutdown 
process and it’s safe to kill -9 a process at any time.

To protect the integrity of transactions in the event of system crashes or kill -9 commands, Aspen 
uses a CrashRecoveryLog which functions much like a WriteAheadLog for a database. The 
TransactionDescription, local object data, and required Paxos state is written to disk when a 
transaction is started and the Paxos state is updated as needed. The current implementation functions 
much like a circular ring buffer split over a few files. When the writer moves on to the next file in 
the ring, it first copies forward any state of live transactions still held in the file after that 
one, the next to be overwritten, so the file being written never holds anything recovery needs. 
This process continues indefinitely and the CRL data is never read during normal operation. The only 
time the log is read is during the initialization process to restore into memory the state needed to 
resume the transactions from where they left off.

The CRL limits how much in-flight transaction state a device admits. When that limit is reached and 
disk space allows, the CRL grows by adding a whole file, up to a configured cap and only while the 
device keeps a configured fraction of its space free, which raises the limit. A CRL never shrinks. 
A single transaction is bounded too: no store may be given more than 32 MiB of it to log, and every CRL 
file is at least 64 MiB + 16 KiB, so half of one holds a transaction of that size (see 
[Object Size Limits](#object-size-limits)). Stores drop, unsaved, a prepare over the cap or over their 
CRL's bound, as a backstop for clients that bypass the transaction builder.

Each StorageDevice has its own CRL, stored on the device itself and shared by the DataStores it hosts. 
A device's in-flight transaction state therefore travels with the drive, so a drive can be pulled out of 
one host, even a running or crashed one, and plugged into another. The new host notices the drive within 
ten seconds and adopts it in a single transaction that moves the device and its DataStores to the new 
host. It then loads them and recovers their transactions from the device's CRL, as the original host 
would have done after a crash. Updates the DataStores missed while the drive was out are repaired like 
those missed during any host outage. If the original host is still running, it stops serving the device 
once it sees that the device has a new owner. The `shutdown-device` command is still useful for a 
planned move: it takes the device's DataStores offline cleanly and marks the device Shutdown. A 
shut-down drive left in, or returned to, its original host stays offline until `restart-device` is 
used. A drive is adopted only when its CRL is on it.

Aspen is currently being co-developed with the distributed file system [AmoebaFS](https://github.com/aspen-ddp/amoebafs) which is 
Aspen's first real-world use case. AmoebaFS is designed to both validate and demonstrate most of 
Aspen's capabilities. It's still in the early stages of development but the core functionality is in 
place and it serves as a good demonstration of how to use Aspen's feature set.

A second application, [amoebadisk](https://github.com/aspen-ddp/amoebadisk), provides virtual block devices stored in Aspen that can be
exported as iSCSI LUNs. Both are separate projects that use Aspen as a library.

For those interested in the details, the `docs/safety` directory contains specifications of the guarantees provided by
the transaction, recovery, repair, and rebuild processes along with the reasoning behind them.

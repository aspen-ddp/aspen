# Aspen and ACID

This document says how far Aspen's transactions meet the ACID model as it stands, where they fall short of full
isolation, and what an optional, fully ACID (serializable) transaction mode would require. It is a guide for future
work: the mode described in the second half does not exist yet.

Code paths are relative to `src/main/scala/io/github/aspen_ddp/aspen/`. `w`, `t` and `r` are a pool's width, write
threshold and read threshold (`IDA.consistentRestoreThreshold`), as in `CLAUDE.md`.

## Summary

| Property | Status |
|---|---|
| Atomicity | Provided. Paxos makes the outcome all-or-nothing across every object and pool in the transaction |
| Consistency | Provided, in the ACID sense. Requirements let a transaction commit only from the states the application built it on |
| Isolation | **Serializable over the reads a transaction declares as requirements.** Reads are not tracked, so an undeclared read is not isolated |
| Durability | Provided within the failure budget. A commit needs `t` durable votes per object; losing an object below `r` stores is outside every guarantee (`CLAUDE.md`) |

Aspen is more than "ACD": its commit protocol gives serializability whenever the application states what it read.
It is less than textbook ACID: the database does not enforce isolation by itself, and some reads cannot be fully
declared with today's requirements (see the gaps below).

## What provides isolation today

Aspen uses optimistic concurrency control. A client reads without locks, builds a transaction whose requirements say
which states it depends on, and the stores validate those requirements at commit time
([transaction-requirements.md](safety/transaction-requirements.md)).

* **Validation and locks in one step.** Each store checks a transaction's requirements and takes its locks in the
  same executor step (`server/store/RequirementsChecker`, `RequirementsLocker`). It holds those locks until the
  transaction resolves and, on commit, until the update is applied there (`Tx.doCommit` releases and applies in one
  step).
* **Quorums overlap.** A commit needs `t` commit votes for every object, and `2t > w`, so two transactions that
  conflict on an object share at least one voting store. At that store the second one either finds the first's lock
  (a collision, so an abort vote) or finds the first already applied (its revision check fails).
* **A serialization point.** When the leader decides commit, every counted voter still holds the transaction's locks,
  so every requirement holds at a quorum of each object's stores at that moment. A committed transaction is
  therefore equivalent to one executed atomically at its decision. That point lies between the start of `commit()` and
  its completion, so with declared reads the order is strictly serializable.
* **No lost updates.** The pin rule and the blind-write rule (`common/transaction/Pins`, `BlindWrites`) make every
  write either name the revision it was built on or check the keys it writes. A read-modify-write that races another
  writer aborts.
* **No dirty reads.** Stores serve only applied state, and they apply only committed transactions.
* **Atomic multi-object reads on request.** `AspenClient.readSnapshot` returns every requested object's committed
  state at one moment (design: `docs/superpowers/specs/2026-12-08-snapshot-read-design.md`). Settled reads
  (`AspenClient.settledReader`) reflect every transaction that committed before the read began
  ([Architecture.md, Settled Reads](Architecture.md#settled-reads)).

Declaring a read: `tx.sharedLockRevision(ptr, rev)` for a DataObject read and not written, `tx.exclusiveLockRevision`
where other readers must also be excluded, and for a KeyValue object `tx.guardKeys(ptr, within, items)` per key read
(`SharedKeyGuard.Item.Present(key, revision)` or `Item.Absent(key)`; `within` the tree ordering for a TKVL node), or a
`FullContentLock` for the whole content inside `tx.update`. `guardKeys` is a shared guard: readers of one key do not
collide, and the guard is lock-only. The builder merges guards per object and folds those on an object the
transaction updates into that `KeyValueUpdate` (shared items; where the update already requires the key, a covering
`KeyRevision`/`DoesNotExist` absorbs the guard and an `Exists`/`MayExist` is upgraded to one). A key read and also
written must be required with `KeyRevision`/`DoesNotExist` by the writer: the builder refuses a guard on a key the
update writes without such a requirement (`ConflictingRequirements`), it does not upgrade the write. For TKVL
trees: `TieredKeyValueList.prepareGuardKeys`, `RootManager.prepareGuardEmpty`, and `prepareUpdates`'s
`guardAtRevision`/`guardAbsent`. `KeyRevision`/`DoesNotExist` inside `tx.update` remain available, exclusive.

## Where it falls short

### 1. Reads are not tracked

`Transaction` (`client/Transaction.scala`) has no reads. An application reads through an `ObjectReader` and must add a
requirement for every object it read and does not write. One it forgets is not validated, which permits **write
skew**: T1 reads A and B and writes A; T2 reads A and B and writes B; both commit, and no serial order gives that
result. Writes are always validated (pins), so the anomaly is confined to undeclared reads.

### 2. A revision guard does not cover a KeyValue object's keys

A key-level `Insert` or `Delete` without a `requiredRevision` changes the content but not the object revision
(`server/store/RequirementsApplyer`: the revision moves only with a required revision; transaction-requirements 2.3).
A `SharedRevisionLock` or `ExclusiveRevisionLock` on a KeyValue object therefore blocks key writers only while they
are in their commit window. A key write that committed between the read and the commit passes unseen. A transaction
that read a KeyValue object and guarded it by revision can commit on stale content, including phantoms. The correct
guards are `KeyRevision`/`DoesNotExist` per key or a `FullContentLock`.

### 3. A revision guard does not cover the refcount

A `RefcountUpdate` leaves the revision unchanged, and no lock-only requirement checks a refcount. A refcount read is
validated only when it reaches 0 (every requirement on a refcount-0 object fails `MissingObject`) or when the
transaction itself changes the refcount.

### 4. KeyValue read guards cost what writes cost

**Key-level fix (2026-12-11):** `SharedKeyGuard` (`tx.guardKeys`) holds keys present at a revision or absent with a
multi-holder lock class (G) that collides only with writers of the key and whole-object requests, and is lock-only:
no backend commit, no timestamp move, no missed-update mark (design
`docs/superpowers/specs/2026-12-11-shared-key-guard-design.md`, transaction-requirements 2.1, 3, 4, R17). What
follows still holds for the exclusive key requirements, and for range reads, which have no shared guard yet.

Before it, the only key-level guards were `KeyValueUpdate` requirements:

* `KeyRevision`, `Exists` and `DoesNotExist` take single-holder K and N locks, so two transactions that only read the
  same key collide with each other.
* Every `KeyValueUpdate` counts as a change (`RequirementsApplyer.changedObjects`), even with no operations. It costs
  a backend commit, moves the object timestamp, and is subject to missed-update marking, unlike the lock-only objects
  of `TransactionDescription.lockOnlyObjects`.
* A range read has no guard short of `FullContentLock` on the whole object, an exclusive C lock.

### 5. Ordinary reads are not atomic across objects

An ordinary read of A then B can see transaction T applied on A but not on B
([Architecture.md, Settled Reads](Architecture.md#settled-reads)). This is harmless for a transaction whose reads are
all declared, because a stale read fails validation. It is visible to code that acts on reads without committing.
`readSnapshot` and settled reads fix it at extra cost.

### 6. Multi-node TKVL reads

TKVL reads add no requirements. A point read can be declared on the leaf it came from (`WithinRange` plus a key
guard), but a range scan across leaves needs a content guard on every leaf visited, which gap 4 makes exclusive.

### 7. Finalization actions run outside the transaction

Finalization actions (`client/FinalizationAction`) run after commit as separate work. Other transactions can observe
the state between the commit and the actions' completion (for example a TKVL node that is over-full until its split
action runs). Data structures are designed for this; it is not part of any transaction's isolation.

## An optional fully ACID mode

### Goal

An opt-in transaction mode in which every read made through the transaction is validated at commit, so committed
transactions are strictly serializable with no requirement written by hand for reads. Ordinary transactions keep
today's semantics and cost: the mode must add nothing to the path of a transaction that does not use it
(the rule against hot-path costs for rare cases).

### Client API

* `client.newTransaction(isolation = Isolation.Serializable)` (or a `transactSerializable` retry helper) returns a
  transaction with a bound `reader: ObjectReader`.
* The reader records each read: pointer, read type (full, metadata, key set, key range, byte range) and the state
  returned. Reads through any other reader are not recorded, so library code that must take part receives the
  transaction's reader.
* At `commit()`, the builder turns the read set into guards (next section) and merges them with the writes, keeping
  "each object at most once per transaction".
* Retry helpers treat a validation failure like any collision: `TransactionAborted`, retried with backoff.

### Mapping reads to guards

| Read | Guard | Exists today? |
|---|---|---|
| DataObject (full, byte range, metadata) not written | Shared guard on revision **and refcount** | Revision only (`SharedRevisionLock`); refcount needs a new field or requirement (gap 3) |
| DataObject also written | The write's own required revision, which must equal the revision read; a different revision means the read is stale, so abort before sending | Yes |
| KeyValue key read, present | Shared key guard on (key, revision) | Yes: `SharedKeyGuard.Item.Present` (`tx.guardKeys`) |
| KeyValue key read, absent | Shared absence guard on the key | Yes: `SharedKeyGuard.Item.Absent` (`tx.guardKeys`) |
| KeyValue key range | Shared range guard: the set of (key, revision) within `[start, end]` is unchanged | No: needs a predicate lock (below) |
| KeyValue full read | Shared content guard on (key, revision) for all keys, plus the object revision (it covers min/max/left/right) | `FullContentLock` + revision, exclusive and a change |
| KeyValue object also written | The guards above become requirements of the same `KeyValueUpdate`; a read key the update also writes must be required by the writer itself, with `KeyRevision`/`DoesNotExist` | Yes: the builder folds the object's guards into its `KeyValueUpdate` as `SharedKeyRevision`/`SharedDoesNotExist` (plus `WithinRange`). A guarded key the update already requires is folded into that requirement: dropped under a `KeyRevision`/`DoesNotExist` that covers it, an `Exists`/`MayExist` upgraded to `KeyRevision`/`DoesNotExist`. A guarded key the update writes without requiring it is refused (`ConflictingRequirements`), not upgraded |
| Object found deleted (`InvalidObject`) | None: ids are never reused and a deleted object never returns | n/a |

Revisions are transaction ids and never repeat, and every refcount change advances `ObjectRefcount.updateSerial`, so
equality checks cannot miss an intervening change (no ABA). The snapshot read's match rule
(`client/internal/read/SnapshotMatch`) already relies on the same facts.

### Server changes

The key part of items 1 to 4 is done: `SharedKeyGuard(ptr, within, items)` with present and absent items, the G lock
class, per-key and per-object preference windows, and the safety argument (transaction-requirements R17). G is
multi-holder, so recovered votes need no `displacedLocks` for it. What remains is `SharedObjectGuard` (gap 3), range
items and the shared content guard.

1. **New lock-only requirements** in the sealed `TransactionRequirement` hierarchy, for example
   `SharedObjectGuard(ptr, revision, refcount)` and `SharedKeyGuard(ptr, items)`, where an item is a present key at a
   revision, an absent key, or a range with its expected (key, revision) set. They apply nothing, so they belong in
   `lockOnlyObjects` and are excluded from backend commits and missed-update marking. Each needs Codec/proto
   support, a `RequirementsChecker` case, a `RequirementsLocker` case, `RequirementsApplyer.changedObjects` (no
   change), and `DescriptionValidator` rules (guards are not pins; at most one guard per object; never beside a
   write of the same object, where they go inside the `KeyValueUpdate`).
2. **Shared key and range lock classes** on `KVObjectState`: multi-holder shared-present and shared-absent key locks,
   which collide with K/N writers of the key and with C and X; and shared range locks, which collide with any K or N
   write of a key inside the range. The write-side check is a predicate test against held range locks. It must cost
   nothing when an object holds none (an empty-set fast path), so only objects with active readers pay.
3. **Lock matrix and recovery.** Extend the compatibility matrix and per-operation summary
   (transaction-requirements 3 to 5). Recovered commit votes re-take locks without a check, so the new classes need
   the `displacedLocks` treatment of the existing ones (transaction-requirements 3, 10.5). The exclusive-preference
   window (`SharedRevisionLock.ExclusivePreferenceWindow`) should apply to the new shared classes so a stream of
   readers cannot starve a writer.
4. **Safety documents.** Add the requirements to transaction-requirements.md, with the argument that a guard is sound
   (quorum intersection plus lock, as for `SharedRevisionLock`), and check repair proofs and rebuild for interactions
   (they ignore lock-only objects today).

### Read-only transactions

A serializable transaction that writes nothing should not go through Paxos: commits with only shared guards would
cost CRL writes and collide with writers, which the snapshot read design rejected for the same reason. Instead,
`commit()` of a read-only serializable transaction runs a **settled validation pass**: a settled read of every
recorded object, compared with the recorded state using `SnapshotMatch`. If everything matches, the reads were the
committed state at the start of the pass, which is the transaction's serialization point. Otherwise it fails
`TransactionAborted` and the retry helper runs it again. This reuses the validation step of
`client/internal/read/SnapshotReader`, and has no pin to satisfy because nothing is sent to the stores.

### Consistency during the read phase (opacity)

Serializability constrains committed transactions only. A transaction that will abort can still observe an
inconsistent mix of states while it runs (gap 5), for example a pointer in A to an object that B's state says was
freed. Its commit then aborts, but code that loops or throws on impossible states can misbehave first. The options:

* State it in the API: code running inside a serializable transaction must tolerate inconsistent reads; only its
  commit is guaranteed. This is the cheapest and the recommended starting point.
* Read with `readSnapshot` where several objects must be seen together, then record those states in the read set.
* Validate on read: before returning each read, re-validate the read set with a settled pass. This gives opacity but
  costs a pass per read; worth offering only if an application needs it.

### Costs and constraints

* Every guarded object brings its pool's stores into the transaction: more prepares and votes, a larger description
  in every store's CRL (watch `maxTransactionBytes`), and more chances of collision. Large read sets should go to
  read-only transactions (validated by reads, not Paxos) or be narrowed.
* Shared guards collide with writers in their commit window, so hot objects read by many serializable transactions
  slow writers down. TKVL code in this mode should guard only the leaf it relies on (`WithinRange` plus key or range
  guards), never the upper tiers, which a split or join updates by revision.
* Reads take no locks and the commit window is short, so a long read phase does not hold up other transactions. It
  only raises the chance of an abort at commit. The transaction horizon (20 s) still bounds the commit itself.
* The pin rule is unchanged: guards are not pins. A read-write serializable transaction has its writes' pins; a
  read-only one sends nothing.
* Finalization actions and durable task steps stay outside the transaction (gap 7). A durable task step can run in
  serializable mode like any other transaction.
* Strict serializability holds for transactions in the mode only. Ordinary reads outside it keep today's semantics.

### A first version without server changes

A client-only first step can use existing requirements: `SharedRevisionLock` for DataObjects, and `KeyRevision`,
`DoesNotExist` or `FullContentLock` in a `KeyValueUpdate` with no operations (accepted by `TransactionBuilder`
today) for KeyValue reads. It is correct for revisions and keys but has the costs of gap 4 (reader-reader collisions,
backend commits and missed-update marks for KeyValue guards, whole-object locks for range reads), and leaves refcounts
unguarded. It is useful for validating the API and tests before the server work.

### Testing

* Unit tests for each anomaly the mode must prevent: write skew, a stale KeyValue read under a revision guard (gap 2),
  a refcount change (gap 3), a phantom key in a range read, and a read-only transaction across a concurrent
  multi-object update.
* A randomized history test: concurrent serializable transactions over a small set of objects, under `LaggingStores`
  and store failures within the margin, with a checker that builds the dependency graph from revisions and fails on
  any cycle.
* Tests that ordinary transactions are unaffected, including a check that no new lock state is touched on their path.

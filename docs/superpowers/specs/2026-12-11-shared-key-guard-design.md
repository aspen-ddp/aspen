# Shared key guards

Date: 2026-12-11

## Intent

Give Aspen a key-level guard that holds a KeyValue object's key at a revision, or holds it absent, without counting
as a change. Many transactions can hold the guard on one key at once. The guard excludes only writers of that key.

Today the only key-level guards are `KeyRevision`, `Exists` and `DoesNotExist` inside a `KeyValueUpdate`
(`docs/ACID.md`, gap 4). They take single-holder K/N locks, so two transactions that only read one key collide. Every
`KeyValueUpdate` also counts as a change: it costs a backend commit, moves the object timestamp, and is subject to
missed-update marking.

The first user is AmoebaGraph (`../Todo.txt`, items 1 and 2):

* Every commit that writes a vertex will guard its label's key in a keyed index catalog. Writers of one label must not
  take turns on that key. A definition change on a label must bounce only that label's writers.
* Commits into a label tree require the label's key in the label index. They become a shared guard.
* `ReadValidation` guards every index key a transaction read and did not write. Two transactions that only read one
  vertex must stop colliding.

The sketch in `docs/ACID.md`, "Server changes", items 1 to 4, is the starting point. This document settles what it
leaves open.

## Goals

* **Step 1: a standalone `SharedKeyGuard` requirement.** It is lock-only: it applies nothing, it is in
  `TransactionDescription.lockOnlyObjects`, and it gets no backend commit, no timestamp move and no missed-update mark.
* **Step 2: shared items inside a `KeyValueUpdate` that also writes the object.** A key the update reads but does not
  write takes the shared class instead of K/N.
* **Guards never collide with each other**, with `SharedRevisionLock`, with `WithinRange`, or with locks on other keys.
  They collide with writers of their key, and with whole-object requests on their object.
* **No writer is starved.** Preference windows let a writer through a stream of guards. A writer of key k blocks new
  guards on k only, not on the whole object.
* **TKVL support.** Guard keys of a `TieredKeyValueList` in a transaction (step 1), and accept guards inside a
  `prepareUpdates` batch (step 2).
* **Safety documents, ACID.md and tests**, as for `SharedRevisionLock`.
* Finish with `sbt publishLocal`, so AmoebaGraph can build on it.

## Non-goals

* **Range guards** (a predicate lock over `[start, end]`) and the shared content guard. They come later, on the same
  machinery.
* **The fully ACID mode** of ACID.md: read tracking, read-only transaction validation, and refcount guards (gap 3).
* **DataObject-backed trees** (`DataObjectTKVL`). Their keys are not KeyValue keys. AmoebaGraph's trees are
  KeyValue trees.
* **Moving existing callers to guards.** `RepairProofs.proveKey` and `TieredKeyValueList.prepareRequireRevisions` keep
  their exclusive, update-based checks. Switching them is a possible follow-up.
* **Backward compatibility** of the wire format or of persisted CRL state (CLAUDE.local.md).

## Anti-goals

* **Any cost on the path of transactions that use no guard.** The new state must be empty-checked cheaply. An object
  that never held a guard pays nothing beyond an empty-map test. This is the rule against hot-path costs for rare
  cases.
* **A guard holder that looks like a pending write to readers.** Parked reads must not wait on guard holders. Commit
  0a724888 fixed the same bug for S.
* **A per-object window for key guards.** It would bring back the cost AmoebaGraph's keyed catalog exists to avoid: a
  definition change on one label would bounce every vertex writer in the database for 250 ms.
* **Lock-only behaviour that depends on a requirement's content rather than its type** (the rejected approach B
  below).

## Constraints

* Requirements are a sealed hierarchy, and every match over it is exhaustive (CLAUDE.md).
* Each object appears at most once per transaction in its updates and locks (`DescriptionValidator`).
* A guard is not a pin. A transaction made only of guards needs `replaySafe`, like `prepareRequireRevisions`. Replaying
  a lock-only transaction is harmless: it applies nothing.
* Recovered commit votes re-take locks without a check (transaction-requirements 10.5). Multi-holder sets need no
  `displacedLocks`: a recovered vote adds itself.
* Server threading: all new state lives on `ObjectState`/`KVObjectState` and is touched only on the store's executor.
* `KVObjectState.keyLocks` must only hold present keys. A committed apply ignores locks (`applying = true`) and may
  delete a guarded key. So guard state must not live in `keyLocks`.

## Approaches

**A. A new requirement type, `SharedKeyGuard`, plus two new `KeyRequirement` kinds for step 2 (chosen).** This is
what ACID.md and the TODO sketch. The sealed hierarchy makes the compiler point at every match that must handle it:
codec, checker, locker, applier, validator, `lockOnlyObjects`, `Pins`, `Tx`. It is lock-only by its type, as
`SharedRevisionLock` is. Cost: one item shape is represented two ways (standalone and embedded), which share their
checking and locking code.

**B. A lock-only form of `KeyValueUpdate`** (no operations, no required revision, only shared items). Rejected.
Whether an update changes the object would depend on its content. Pins, blind-write checks, `changedObjects`,
missed-update marking, stubs, repair and recovery would each need a "but not when lock-only" rule that the compiler
cannot find. A missed rule would be a silent safety bug.

**C. Guards outside requirements**, as a transaction-level field. Not viable: stores vote only on requirements, and
recovery rebuilds locks from them.

The user chose A on 2026-12-11. In the same conversation they also decided:

* One shared lock class per key, standing for both present and absent (not two classes).
* A per-key exclusive-preference window for key guards.

## Design

### Requirement types (`common/transaction/TransactionRequirement`)

```scala
case class SharedKeyGuard(objectPointer: KeyValueObjectPointer,
                          within: Option[KeyOrdering],
                          items: List[SharedKeyGuard.Item]) extends KeyValueTransactionRequirement

object SharedKeyGuard:
  enum Item:
    case Present(key: Key, revision: ObjectRevision)  // present, at this revision
    case Absent(key: Key)                             // absent
```

* `within`: when `Some(ordering)`, every item's key must lie within the object's `[min, max]` under that ordering,
  the check `WithinRange` makes today. A guard on a TKVL node passes the tree's ordering, so a split or join that moved
  the key out of the node fails the guard. Without this check, an absent key that a split moved elsewhere would still
  pass, trivially absent from the old node. `None` skips the check, for an object that is not a tree node, such as a
  root's host object.
* The present-item check is `KeyRevision`'s: the key is present, its revision matches, and its timestamp is not later
  than the transaction's (`KeyTimestampError`). The absent check is `DoesNotExist`'s. The errors are the existing
  `KeyExistenceError`, `RevisionMismatch`, `KeyTimestampError` and `WithinRangeError`.
* Step 2 adds `KeyValueUpdate.SharedKeyRevision(key, revision)` and `KeyValueUpdate.SharedDoesNotExist(key)`, with
  the same checks. They are excluded from `KeyValueUpdate.checkedKeys`: they never sit on a written key (below), so
  the blind-write rule is unaffected.
* Revisions are transaction ids and never repeat, so equality cannot miss an intervening change (no ABA).

The names are my call, open to change.

### Server lock state

New on `KVObjectState`:

* `keyGuards: Map[Key, Set[TransactionId]]`: class **G**, by key, whether the key is present or absent. It is kept
  apart from `content` and `keyLocks`, so an applied Delete or Insert of a guarded key leaves the holders in place.
  It is taken by standalone items and by step-2 shared items. An entry with no holders left is removed.
* `keyGuardWaitUntil: Map[Key, Long]`: the per-key preference window (below). Expired entries are pruned when they
  are next looked at. The map must stay bounded: prune on any check that touches the object while it is non-empty.
  How is left to the builder.

There is no separate range class. The guard's `within` check holds through G itself: `min`/`max` change only through
whole-object requests (a required revision, transaction-requirements Q8), and whole-object requests collide with
every G holder on the object.

`ObjectState.lockedWriteTransactions` excludes G holders: guards never change the object, so readers do not wait on
them. A step-2 holder still appears there through its own K/N locks, which is correct. `lockHolders` includes G
holders, for lock-residency decisions. `lockedKeys` and `objectLevelLocked` are unchanged.

### Lock-compatibility matrix

New columns, G (same k) and G (other k), and new rows. `x` is a collision. Held G is always another transaction's.

| Request \ Held | X | S | C | R | K same | K other | N same | N other | G same | G other |
|---|---|---|---|---|---|---|---|---|---|---|
| Whole-object request (as today) | x | x | x | x | x | x | x | x | x | x |
| `SharedRevisionLock` | x | - | x | x | x | x | x | x | - | - |
| Key-level KV on k (requirement, Insert, Delete; K or N) | x | x | x | - | x | - | x | - | x | - |
| `WithinRange` only | x | x | x | - | - | - | - | - | - | - |
| `SharedKeyGuard` item on k | x | - | x | - | x | - | x | - | - | - |
| Step-2 shared item on k (inside a writing update) | x | x* | x | - | x | - | x | - | - | - |

\* The update holding it collides with S as any non-shared KeyValue request does today (conservative, unchanged).

Notes:

* A standalone guard does not collide with R: R holders are key-level writers, and they collide with the guard only
  through their K/N locks on the same key.
* `SharedRevisionLock` and guards are compatible: neither changes the object.
* The present-or-absent distinction lives in the check, not the lock. A guard on k collides with any writer of k:
  K if k is present, N if absent.
  *Ruling R8, made during implementation:* a guard item, standalone or step 2, collides with other holders of
  **both** K(k) and N(k), whatever k's current presence, in the checker and in `lockHolders`/`HeldLocks`/
  `PlannedLocks` alike. A writer can hold N(k) on a key that has since become present (a committed non-voter's Insert
  applied under its lock), and testing only the slot the presence selects would miss it. K(k) on an absent key is
  not constructible for a live vote (`keyLocks` keeps present keys only); a displaced K holder can outlive its key,
  and `lockHolders` counts it.

### Preference windows

`onlySharedBlocked` in `RequirementsChecker` generalises. A blocked request records each shared collision with its
scope:

* **Object scope.** A request blocked only by S holders, or a whole-object request blocked only by S or G holders,
  opens `ObjectState.exclusiveWaitUntil`, as today. A `SharedKeyGuard` collides with an open object window, as S
  does. This lets a split or join through a stream of guards on a hot leaf.
* **Key scope.** A key-level request on k blocked only by G(k) holders opens `keyGuardWaitUntil(k)`. A guard item on
  k, standalone or step 2, collides with an open window on k. Other keys of the object are unaffected.
  *Ruling made during implementation:* a key-level request blocked only by guards opens the window of **every**
  guarded key it names in one attempt, not only the first key met, so a writer of several guarded keys is not starved
  by their windows expiring one by one.

Step-2 items obey the key window only, not the object window: the update holding them is a key-level writer, and
key-level writers do not obey the object window today. A split held up by step-2 holders waits as it waits for any
key-level writer now. (My call.) *Ruling R4, made during implementation:* the per-`KeyValueUpdate` scan for
`GuardedKeyWritten` is structural (a property of the update alone, at vote and apply re-check alike), not part of any
window.

As today, a window opens only for a transaction whose only errors at this store are these shared collisions. A
collision raised by an open window names the requesting transaction itself.

Residual risk, as for S: a writer that opens a window and then aborts elsewhere, or never retries, makes guards on
that key (or object) collide for up to 250 ms.

### `RequirementsChecker`

* A `SharedKeyGuard` case. Load the state with a check like `getSharedState`, which collides with object-level locks
  and the object window, but not with `checkPartLocks`. Then per item: the `within` check, the key check, and a
  collision with K(k)/N(k) holders and an open key window. It records no `sharedCollision` and opens no window.
* Key-level requests (key requirements and written keys) also collide with other holders of G(k), through the
  `sharedCollision` path, so the key window can open.
* Whole-object requests (`checkPartLocks`) also collide with any other G holder on the object, through the
  `sharedCollision` path, so the object window can open.
* Step 2: the shared items of a `KeyValueUpdate` are checked like standalone items. A shared item whose key the
  update's operations write fails with a new `RequirementError`, `GuardedKeyWritten`, in the manner of `FalsePin`.
  The builder refuses it first.
* `applying = true` enforces no lock and no window, as today.
* `lockHolders`/`lockHoldersIn`, `LockView`, `HeldLocks`, `PlannedLocks`: extend them with G per the matrix. A
  committed transaction's apply treats guard holders as it treats S holders today.

### `RequirementsLocker`

* `PlannedLock` gains `Guard(key)`. `plannedLocks` emits one per standalone item and per step-2 shared item.
* `lock` adds the transaction to `keyGuards(key)`. Recovered votes do the same, with no displacement.
* `unlock` removes it, for `SharedKeyGuard` and for the shared items inside `unlockKV`, dropping empty entries.

### `RequirementsApplyer`

`changedObjects` returns `None` for `SharedKeyGuard`, and `apply` does nothing for it, as for `SharedRevisionLock`.
Step-2 shared items are ignored by apply: the update's own operations apply as usual.

### Structural rules (`DescriptionValidator`, `TransactionBuilder`)

* In a description, `SharedKeyGuard` counts as a lock. It cannot sit beside an update of the same object
  (`DataUpdate`, `KeyValueUpdate`, `VersionBump`), a `RefcountUpdate` of it (my call: it keeps "lock-only" a property
  of the object, not of a mix), or any other lock on it (X, S, or a second guard). So there is at most one guard per
  object. The builder merges guards (Client API, below), so these rules hold however the callers staged them.
  *Ruling R7, made during implementation:* the builder does not refuse every guard beside a `RefcountUpdate` of its
  object. It allows one that folds away entirely into a `FullContentLock` `KeyValueUpdate` of the same object (a TKVL
  join's update of the node it absorbs and deletes): nothing of the guard reaches the description, so the store-side
  rule above is unchanged. The check runs at build (`foldKeyGuards`), since the update may be staged after either.
* Its items are non-empty and name distinct keys.
* Step 2: shared items name distinct keys, distinct from the update's other key requirements (*ruling R1, made
  during implementation:* `WithinRange` is exempt, in the validator, the checker and the builder: it checks no state
  of the key, and the fold adds one beside a shared item). A key that is read and
  also written takes `KeyRevision`/`DoesNotExist` instead (ACID.md's table). "Not written by the operations" is
  checked at the store (`GuardedKeyWritten`), since the validator does not decode operations, and in the builder,
  which has them.
* `TransactionDescription.lockOnlyObjects` includes `SharedKeyGuard`. This also covers `ExpiryTally.changedPools` and
  `MissedUpdateFinalizationAction`.
* `Pins`: a guard is not a pin, with a reason string like the one for `SharedRevisionLock`.

### Transaction protocol (`server/transaction/Tx`)

* The apply re-check of a lock-only object that fails is skipped and logged, as now. No change is needed, but check
  that the explanation in `checkVoteCommitApplied`'s doc still holds for guards.
* `buildsOn` (CollisionWait) is not extended to guard items. It covers no key-level requirement today (`KeyRevision`
  included), and guards follow it. This is my call.

### Codec

A `SharedKeyGuard` message in `codec.proto`, with the pointer, an optional ordering (encoded as `WithinRange`'s is),
and repeated items (key plus optional revision; absent when no revision). It becomes a new field of
`TransactionRequirement`, and the two step-2 kinds become new `KeyRequirement` variants. Encode and decode go in
`Codec`, with round-trip tests.

### Client API (`client/Transaction`, `TransactionBuilder`)

* `tx.guardKeys(pointer: KeyValueObjectPointer, within: Option[KeyOrdering], items: List[SharedKeyGuard.Item])`.
  It may be called any number of times per object, before or after an update of that object. **The builder merges**
  (decided by the user, 2026-12-11), so that independent callers (AmoebaGraph's catalog guard, label-index guard,
  `ReadValidation`, a root's `prepareGuardEmpty`) need not coordinate. Guards are kept per object while the
  transaction is staged, and folded when the description is built:
  - **Guards on one object merge into one `SharedKeyGuard`.** An item repeated identically is kept once. Two items on
    one key that differ (another revision, or present against absent) fail with `ConflictingRequirements`: the
    transaction read inconsistent states and cannot commit. Guards with different `within` on one object fail the
    same way.
  - **Guards on an object the transaction updates with a `KeyValueUpdate` fold into that update.** Each item becomes
    `SharedKeyRevision`/`SharedDoesNotExist`, plus `WithinRange(key, ordering)` when `within` is set. Exceptions:
    - A guarded key that the update also checks with a requirement must agree with it. A present item at revision r
      is covered by `KeyRevision(k, r)`, and an absent item by `DoesNotExist(k)`: the item is dropped. Where the
      requirement checks less than the item (`Exists(k)` or `MayExist(k)`), it is upgraded to `KeyRevision(k, r)` or
      `DoesNotExist(k)`. Both already take the key's exclusive lock, so nothing new is excluded. Any other pairing
      fails with `ConflictingRequirements`.
    - When the update carries a `FullContentLock`, every item is checked against the lock's list (present at its
      revision in the list, or absent from it) and then dropped, since the content lock checks exact content. This
      covers a split or join that moves a guarded key: its update has a content lock and deletes the moved keys. An
      item the list contradicts fails with `ConflictingRequirements` before anything is sent.
    - Otherwise, a guarded key that the update's operations write fails with `ConflictingRequirements`. A read key
      that is also written must be required with `KeyRevision`/`DoesNotExist` by the writer (ACID.md's table).
  - **A guard beside any other change or lock of the object fails with `ConflictingRequirements`.** That covers
    `exclusiveLockRevision`, `sharedLockRevision`, `setRefcount`, `bumpVersion`, and a DataObject.
* *Rulings made during implementation:* R2, the fold adds `WithinRange(k, o)` only if the update lacks an identical
  `WithinRange(k, o)`; R5, it adds it also for items dropped or upgraded against the update's own key requirement
  (not for items under a `FullContentLock`); R6, `guardKeys` with empty `items` stages nothing.
* Step 2: the new kinds can also be passed directly in `tx.update`'s requirement list. The builder refuses a shared
  item on a key the operations write, or on a key another requirement of the update names.
* Missed-update marking skips guarded objects through `lockOnlyObjects` (as cc078365 does for S).

### TKVL (`client/tkvl`)

* **Step 1: `TieredKeyValueList.prepareGuardKeys(atRevision: List[(Key, ObjectRevision)], absent: List[Key])`.**
  - It finds each key's leaf fresh (`getContainingNodeForWrite`), as `prepareRequireRevisions` does, and checks the
    node read. A present key not at the revision fails `KeyNotAtRevision`. An absent key that is present fails with
    the error `prepareUpdates` uses for `requireAbsent`.
  - It stages one `SharedKeyGuard` per leaf, with `within = Some(tree ordering)`.
  - The transaction may also write those leaves, for example through `prepareUpdates`. The builder folds the guard
    into the leaf's update, as above.
* **Empty tree** (no root node): absent keys are held through the root. A new
  `RootManager.prepareGuardEmpty()(using Transaction): Future[Boolean]` is the shared counterpart of
  `prepareRequireEmpty`:
  - `KVObjectRootManager` stages a `SharedKeyGuard` on its host object's tree key, at the revision read fresh, with
    `within = None`. Creating the first node rewrites that key, so it collides.
  - The default implementation delegates to `prepareRequireEmpty`, which is correct but exclusive. It inherits that
    method's behaviour, including `RequireEmptyUnsupported` for root managers without it (my call). AmoebaGraph's
    `DeletableTreeRootManager` can override it in AmoebaGraph's own change.
  - `KVObjectRootManager`'s guard is an ordinary `guardKeys` call, so it merges with other guards or updates of the
    host object. It does not go through `RootManager.updateInitialRoot`.
  - A fresh read that finds a root node yields false. The caller then retries with the leaves, as `TierEngine` does
    for `prepareRequireEmpty`.
* **Step 2: `prepareUpdates` gains `guardAtRevision` and `guardAbsent` parameters.** For a caller that has its
  guards and writes in hand together, they are a convenience: the batch stages a `guardKeys` call per leaf, and the
  builder folds them. As a result:
  - A guarded key in a leaf the batch writes becomes a step-2 shared item, plus `WithinRange`, in that leaf's
    update.
  - A guarded key in a leaf the batch does not write gets a standalone guard on that leaf.
  - A guarded key that the batch itself writes is refused before staging: the caller must use
    `requireAtRevision`/`requireAbsent` for such a key. (*Made during implementation:* `BatchOp.from` refuses a
    guarded key the batch inserts, deletes or requires.)
  - When the batch rewrites a leaf as a whole (a split or join), the rewrite's `FullContentLock` covers the leaf's
    guarded keys, including moved ones, as the builder's folding rule says. The batch checks the guards against the
    node it read before staging, so a stale guard fails early.
  - On an empty tree, a batch that inserts holds absent guards through `createInitialNode`, as it holds
    `requireAbsent` today. A batch that inserts nothing uses `prepareGuardEmpty`.
    *Ruling made during implementation (final review):* likewise a batch with no inserts that requires keys absent
    holds its absent guards through its `prepareRequireEmpty`. `TierEngine.prepareUpdatesHoldingEmpty` reports
    whether the batch's empty-tree plan staged `CreateInitialNode` or `RequireEmpty`; if so no `prepareGuardEmpty` is
    staged (for a root manager keeping the default it would update the host a second time and abort with
    `RootAlreadyModified` on every retry), and a present guard fails `KeyNotAtRevision`. Only a batch that stages
    nothing on the empty tree (plain deletes) uses `prepareGuardEmpty`.
* Update `client/tkvl/CLAUDE.md`.

### Safety documents

* `docs/safety/transaction-requirements.md`:
  - section 2.1/2.2: the new requirements.
  - section 3: class G and the window state.
  - section 4: the matrix above and the two-scope window.
  - section 5: per-operation rows.
  - section 6: invariants. Keep G out of `lockedWriteTransactions`, and keep G apart from `keyLocks`.
  - section 10.5: recovered guard holders.
  - section 2.5: the structural rules.
* **Soundness argument.** A committed transaction's guard items held at its decision: quorum intersection plus the
  lock, as for `SharedRevisionLock`. Suppose writer W of key k and guard holder T both commit. Then `2t > w` gives a
  store where both voted. There, the second to vote either met the first's lock (a collision) or found it applied:
  W applied means T's key check fails, and T applied changes nothing for W to check. So T commits first, and its
  guard held at its decision. The `within` part holds the same way, against whole-object writers.
* **Repair proofs and rebuild.** Check that ignoring lock-only objects is still correct with guards. Expected: a
  guard leaves nothing to repair. The rebuild's inherited-vote handling (`Frontend.inheritedVoteLock`) must cover
  guards as it covers S. Record the result.
* **`docs/ACID.md`.** Gap 4 now has a key-level fix. Update the mapping table's "Exists today?" column for present
  keys, absent keys, and the "KeyValue object also written" row. Update "Declaring a read".
* **Module guides.** `server/store/CLAUDE.md` (locks), `client/internal/transaction/CLAUDE.md` (missed-update
  marking), `client/tkvl/CLAUDE.md`.

### Tests

* **Unit tests:**
  - `RequirementsCheckerSuite`: every matrix cell for G, with the item checks and `within`.
  - `GuardedKeyWritten`.
  - Both windows (deterministic clock), including the case where a window on k leaves other keys alone.
  - Locker tests: lock, unlock, recovered, and a key deleted under holders.
  - `CodecRoundTripSuite` for the requirement and the step-2 kinds.
  - `DescriptionValidator` and `TransactionBuilder` rules.
  - The builder's merge: identical items deduplicated, contradictory items refused, a guard before and after an
    update, folding into requirements that agree or conflict, folding into a `FullContentLock` update (a split moving
    a guarded key), a written key refused, and a guard beside a refcount change refused.
  - `lockOnlyObjects` and missed-update marking.
  - `lockedWriteTransactions` excludes G.
* **Integration suite** (`SharedKeyGuardIntegrationSuite`, modelled on `SharedRevisionLockIntegrationSuite`):
  - Guards never collide with each other, present or absent.
  - A writer of the key aborts, or collides, while a guard is held.
  - The key window lets the writer through.
  - A guard on another key is unaffected by the window.
  - A guard whose key a split moved fails `WithinRangeError`.
  - A guard holder recovered after a crash keeps excluding writers.
  - A guard-only transaction is replaySafe and makes no backend commit.
* **TKVL tests:**
  - `prepareGuardKeys` on present and absent keys.
  - An empty tree through `prepareGuardEmpty`.
  - A concurrent first insert collides.
  - A `prepareUpdates` batch with guards on written and unwritten leaves.
  - Refusal of a guarded key the batch writes.
* All tests must be deterministic (`LockstepThreading`) and fast (CLAUDE.local.md).

## Left to the builder

* How expired key-window entries are pruned, within the bound above.
* Error names, beyond those fixed here (`GuardedKeyWritten`), and test layout.
* Whether step 1 and step 2 land as separate commits. Both must be done before `publishLocal`.
* Where in `TransactionBuilder` the fold runs, and how staged guards are held until then.

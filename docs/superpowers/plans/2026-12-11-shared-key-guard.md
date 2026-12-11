# Shared Key Guards Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A lock-only, multi-holder KeyValue key guard (`SharedKeyGuard`). Step 2 adds shared key items inside a
writing `KeyValueUpdate`. Both are exposed through `Transaction.guardKeys` (with builder merging) and through TKVL.

**Architecture:** New sealed requirement types, with a new multi-holder lock class G (`KVObjectState.keyGuards`)
enforced in `RequirementsChecker`/`RequirementsLocker` per the design's matrix. G is excluded from
`lockedWriteTransactions`. There are two preference-window scopes: per object, and per key. `TransactionBuilder`
merges guards per object and folds them into the transaction's own `KeyValueUpdate` of that object. TKVL stages one
guard per leaf.

**Tech Stack:** Scala 3, sbt, ScalaTest (`AnyFunSuite`, `IntegrationTestSuite` with `atest`), ScalaPB
(`src/main/protobuf/codec.proto`).

**Spec:** `docs/superpowers/specs/2026-12-11-shared-key-guard-design.md`. Read it first: it holds the lock matrix,
the window rules, the builder's folding rules and the soundness argument this plan relies on.

## Global Constraints

- Package root `src/main/scala/io/github/aspen_ddp/aspen/` (written `B/` below). Tests mirror it under
  `src/test/scala/io/github/aspen_ddp/aspen/` (written `T/`).
- Read the module guides before touching a subsystem: `B/server/CLAUDE.md`, `B/server/store/CLAUDE.md`,
  `B/client/internal/transaction/CLAUDE.md`, `B/client/tkvl/CLAUDE.md`, `B/common/network/CLAUDE.md`.
- Scala 3 quiet syntax. Indented `if/then/else`.
- No cost on the path of transactions that use no guard. Every new check is behind an emptiness test of
  `keyGuards` / `keyGuardWaitUntil`.
- G holders are never in `ObjectState.lockedWriteTransactions`. They are in `lockHolders`.
- G state never lives in `KVObjectState.keyLocks`, whose keys must stay present.
- The window length is `SharedRevisionLock.ExclusivePreferenceWindow` (250 ms), reused for both scopes.
- Tests are deterministic (`LockstepThreading`, injected `nanoTime`) and fast. Flaky tests are not permitted.
- Run a single suite with `sbt 'testOnly *SuiteName'`. Use a 100 s timeout for the full run.
- Commit after each task, ending the message with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Wire and persisted formats need no backward compatibility.

## Review Focus

1. **A committed apply deletes (or inserts) a guarded key while G holders hold it.** The holders stay in
   `keyGuards`, `keyLocks` keeps its invariant, and unlock removes the entries. Test in Task 2.
2. **A guard on a deleted object (refcount 0) or an absent object** fails `MissingObject`, as every requirement does.
   Add `SharedKeyGuard` to the existing "every requirement on a deleted object" loop. Task 2.
3. **Key-window entries for many keys** do not accumulate: expired entries are pruned. Task 3.
4. **A guard on an object the transaction allocates** fails with `ConflictingRequirements` rather than folding into
   the allocation's initial content. Task 5.
5. **A transaction made only of guards** fails `UnpinnedTransaction` unless marked `replaySafe`, and commits with
   it. Tasks 5 and 6.

---

### Task 1: Requirement types, codec, and classification

**Files:**
- Modify: `B/common/transaction/TransactionRequirement.scala`, `B/common/transaction/RequirementError.scala`,
  `B/common/transaction/TransactionDescription.scala` (`lockOnlyObjects`), `B/common/transaction/Pins.scala`
- Modify: `src/main/protobuf/codec.proto`, `B/common/network/Codec.scala`
- Modify: `B/server/store/RequirementsApplyer.scala`, `B/server/store/DescriptionValidator.scala`,
  `B/server/store/RequirementsChecker.scala`, `B/server/store/RequirementsLocker.scala`,
  `B/server/transaction/Tx.scala`: only the exhaustive matches the compiler flags
- Test: `T/common/network/CodecRoundTripSuite.scala`, `T/server/store/DescriptionValidatorSuite.scala`,
  `T/server/store/RequirementsApplyerSuite.scala`, a `lockOnlyObjects` test beside the existing one (grep
  `lockOnlyObjects` in `T/`)

**Interfaces:**
- Produces:
  ```scala
  case class SharedKeyGuard(objectPointer: KeyValueObjectPointer, within: Option[KeyOrdering],
                            items: List[SharedKeyGuard.Item]) extends KeyValueTransactionRequirement
  object SharedKeyGuard:
    enum Item:
      case Present(key: Key, revision: ObjectRevision)
      case Absent(key: Key)
      def key: Key
  object KeyValueUpdate:  // added
    case class SharedKeyRevision(key: Key, revision: ObjectRevision) extends KeyRequirement
    case class SharedDoesNotExist(key: Key) extends KeyRequirement
  case class GuardedKeyWritten() extends RequirementError
  ```
- Proto: a `SharedKeyGuard` message (`object_pointer`, optional `KeyComparison within` via a `has_within` bool or a
  wrapper, repeated `KeyRevision items`, where an unset revision means absent). Add it as
  `TransactionRequirement.shared_key_guard = 8`. Add `KEY_REQUIREMENT_SHARED_KEY_REVISION = 9` and
  `KEY_REQUIREMENT_SHARED_DOES_NOT_EXIST = 10`.

- [ ] **Step 1: Write failing tests**
  - `CodecRoundTripSuite`:
    - `"SharedKeyGuard round-trips with and without within"`: Present and Absent items, `within = Some(ByteArrayKeyOrdering)` and `None`; assert `decode(encode(r)) == r`.
    - `"SharedKeyRevision and SharedDoesNotExist round-trip in a KeyValueUpdate"`.
  - `DescriptionValidatorSuite`, each asserting `validate(...).isDefined`:
    - a guard beside a `KeyValueUpdate` of the same object;
    - a guard beside a `RefcountUpdate` of it;
    - a guard beside a `SharedRevisionLock` of it;
    - two guards on one object;
    - a guard with empty items;
    - a guard with a repeated key;
    - an update whose shared item names a key another of its requirements names.
  - `DescriptionValidatorSuite`: a lone guard plus an unrelated pin is valid.
  - `lockOnlyObjects` contains the guarded object.
  - `RequirementsApplyerSuite`: applying a guard changes neither metadata nor content, and `changedObjects` excludes
    the object.
- [ ] **Step 2: Run them.** `sbt 'testOnly *CodecRoundTripSuite *DescriptionValidatorSuite *RequirementsApplyerSuite'`. Expected: compile failure.
- [ ] **Step 3: Implement**
  - The types, and the codec as above.
  - `KeyValueUpdate.checkedKeys` excludes the two shared kinds.
  - `lockOnlyObjects` partitions `SharedKeyGuard` with the locks.
  - `Pins.whyUnpinned` reason: `"a SharedKeyGuard (a lock is not a pin)"`.
  - `DescriptionValidator.structure` counts a guard with the locks. It adds `refcounts > 0 && guards > 0` to the
    refused cases, and adds the item rules.
  - Applyer: `changedObjects` gives `None`, and `apply` does nothing for the guard and ignores the shared kinds.
  - `Tx.buildsOn`: no case (falls to `_ => false`).
  - `RequirementsChecker` and `RequirementsLocker`, interim, fail closed: a `SharedKeyGuard` raises
    `ObjectErr(oid, RequirementCheckFailure())`, and the shared kinds do the same inside `checkKVRequirements`. The
    locker plans and releases nothing for them. Tasks 2 and 4 replace these.
- [ ] **Step 4: Run the tests from step 2, plus `sbt compile test:compile`.** Expected: PASS.
- [ ] **Step 5: Commit** "SharedKeyGuard: requirement types, codec, structural rules".

### Task 2: Server lock class G and the standalone guard

**Files:**
- Modify: `B/server/store/KVObjectState.scala` (add `keyGuards`), `B/server/store/ObjectState.scala`,
  `B/server/store/RequirementsChecker.scala`, `B/server/store/RequirementsLocker.scala`
- Test: `T/server/store/RequirementsCheckerSuite.scala`, `T/server/store/RequirementsLockerSuite.scala`,
  `T/server/store/ObjectStateSuite.scala`

**Interfaces:**
- Consumes: Task 1 types.
- Produces:
  - `KVObjectState.keyGuards: Map[Key, Set[TransactionId]]`, where an entry never holds an empty set.
  - `RequirementsLocker.PlannedLock.Guard(key: Key)`.
  - `LockView.guards(k: Key): Set[TransactionId]` and `LockView.anyGuards: Set[TransactionId]`.

- [ ] **Step 1: Write failing tests** in `RequirementsCheckerSuite`. Use a KV fixture with key `a` present at `rev1`
  and `b` absent, and with `min`/`max` set for the `within` cases. Follow the existing shared-lock fixture style.
  - Passes, or fails with the error named:
    - `"SharedKeyGuard passes on a present key at its revision and an absent key"`;
    - a present item at the wrong revision gives `RevisionMismatch`;
    - an absent item on a present key gives `KeyExistenceError`;
    - a key timestamp later than the transaction's gives `KeyTimestampError`;
    - a key outside `[min, max]` under `within` gives `WithinRangeError`;
    - the same key passes with `within = None`.
  - Matrix cells, each with tx1 locked first via `RequirementsLocker.lock`, then tx2 checked:
    - two guards on the same key both pass, present and absent;
    - a guard passes beside a held `SharedRevisionLock`;
    - a guard passes beside a held `WithinRange`-only update;
    - a guard on `a` passes while `b` is K/N-locked;
    - a guard on `a` collides (`TransactionCollision(tx1)`) with a held K(a), and a guard on `b` with a held N(b);
    - a guard collides with held X and C;
    - a key-level `KeyRevision(a)` + `Insert(a)` update collides with a held guard on `a`;
    - an `Insert(b)` of the absent key collides with a held guard on `b`;
    - a key-level write of another key passes beside a guard;
    - a whole-object update (required revision) collides with a held guard on any key.
  - `applying = true` ignores held guards.
  - Add `SharedKeyGuard(kp1, None, List(Present(...)))` to the "every requirement on a deleted object" loop.
  - `lockHolders`:
    - includes a guard holder for a writer of the key and for a whole-object request;
    - excludes it for a writer of another key.
  - `RequirementsLockerSuite`:
    - lock then unlock leaves `keyGuards` empty;
    - two holders, with one unlocked, leaves the other;
    - `recovered = true` adds the holder with no `displacedLocks` entry;
    - **Review Focus 1**: lock a guard on `a`, apply a committed `Delete(a)` from tx2 (`RequirementsTesting.apply`),
      then assert the holder is still in `keyGuards(a)` and `keyLocks` has no `a`. Unlock, then assert
      `keyGuards` is empty.
  - `ObjectStateSuite`: a guard holder is in `lockHolders` but not `lockedWriteTransactions`, and `lockedKeys` and
    `objectLevelLocked` are unchanged.
- [ ] **Step 2: Run them.** `sbt 'testOnly *RequirementsCheckerSuite *RequirementsLockerSuite *ObjectStateSuite'`. Expected: FAIL.
- [ ] **Step 3: Implement**
  - **Checker:** a `SharedKeyGuard` case, using a loader like `getSharedState`. It collides with
    `checkObjectLocks`, not with `checkPartLocks`, and honours the object window. Per item: the `within` check (as
    `WithinRange`), the item check (as `KeyRevision`/`DoesNotExist`), and a collision with K(k)/N(k).
  - **Collisions with G from other requests**, recorded through `sharedCollision`, so Task 3 can open windows:
    - key-level requests and written keys collide with other holders of G(k);
    - whole-object requests (where `checkPartLocks` runs) collide with any other G holder.
  - **Locker:** `PlannedLock.Guard`. `lock` adds the holder, and `unlock` removes it, dropping empty entries.
  - **Lock views:** `HeldLocks`/`PlannedLocks` and `lockHoldersIn`, per the spec's matrix.
- [ ] **Step 4: Run the tests from step 2.** Expected: PASS. Then run `sbt 'testOnly *server.store.*'`.
- [ ] **Step 5: Commit** "SharedKeyGuard: lock class G, checker and locker".

### Task 3: Preference windows, by object and by key

**Files:**
- Modify: `B/server/store/KVObjectState.scala` (add `keyGuardWaitUntil: Map[Key, Long]`), `B/server/store/RequirementsChecker.scala`
- Test: `T/server/store/RequirementsCheckerSuite.scala`

**Interfaces:**
- Produces: `KVObjectState.keyGuardWaitUntil: Map[Key, Long]`, a `nanoTime` deadline per key. An expired entry is
  removed when the key's window is next tested. The map is pruned of every expired entry whenever any check reads it
  while it is non-empty.

- [ ] **Step 1: Write failing tests** with the fixed clock (`now`, `window`, as the existing window tests do).
  - `"a writer of a key blocked only by guards opens that key's window"`: assert
    `keyGuardWaitUntil(a) == now + window`, and that `exclusiveWaitUntil == 0`.
  - A guard on `a` at `now + window - 1` collides with its own transaction id. At `now + window` it passes.
  - A guard on `b`, at `now + 1` during `a`'s window, passes.
  - A writer of `a` that also fails a revision check opens no window.
  - `"a whole-object request blocked only by guards opens the object window"`: assert `exclusiveWaitUntil` is set,
    and that a guard on any key collides inside the window.
  - A key-level writer blocked by guards does not open the object window.
  - **Review Focus 3**: open windows on 100 keys, then run any check on the object at `now + window + 1`. Assert
    `keyGuardWaitUntil` is empty.
- [ ] **Step 2: Run them.** `sbt 'testOnly *RequirementsCheckerSuite'`. Expected: FAIL.
- [ ] **Step 3: Implement**
  - Generalise `sharedBlocked` to record a scope: `Object` or `Key(k)`.
  - After the loop, `onlySharedBlocked` decides as today, then opens `exclusiveWaitUntil` for object scopes and
    `keyGuardWaitUntil(k)` for key scopes.
  - A `SharedKeyGuard` collides with an open object window and with an open window on each of its keys.
- [ ] **Step 4: Run the tests from step 2.** Expected: PASS.
- [ ] **Step 5: Commit** "SharedKeyGuard: per-key and per-object preference windows".

### Task 4: Step 2, shared items inside a writing KeyValueUpdate (server)

**Files:**
- Modify: `B/server/store/RequirementsChecker.scala` (`checkKVRequirements`, the `KeyValueUpdate` case), `B/server/store/RequirementsLocker.scala` (`plannedLocks`, `unlockKV`)
- Test: `T/server/store/RequirementsCheckerSuite.scala`, `T/server/store/RequirementsLockerSuite.scala`

**Interfaces:**
- Consumes: G from Task 2, and the key window from Task 3.

- [ ] **Step 1: Write failing tests**
  - An update with `SharedKeyRevision(a, rev1)` plus `KeyRevision(c, …)` + `Insert(c)` passes. Locking it adds the
    holder to `keyGuards(a)` and a K lock on `c`.
  - Two such updates from tx1 and tx2, guarding `a` and writing different keys, both pass.
  - A shared item on `a` collides with a held K(a).
  - A `SharedDoesNotExist(b)` collides with a held N(b).
  - A shared item on `a` collides with `a`'s open key window, but not with an open object window.
  - `SharedKeyRevision(c, …)` with `Insert(c)` in the same update fails `GuardedKeyWritten`.
  - Unlock releases both the guard and the key lock.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement**
  - Replace Task 1's fail-closed cases. The shared kinds are checked like standalone items, with no `within` (the
    update carries `WithinRange` itself). They collide with K/N and the key window.
  - The `GuardedKeyWritten` check uses the update's `KVWrites` keys.
  - `plannedLocks` emits `Guard(k)`. `unlockKV` releases it.
  - `lockHoldersIn`: the shared kinds use `guards`-aware rules, not `keyHolders`.
- [ ] **Step 4: Run the tests from step 2, then `sbt 'testOnly *server.store.*'`.** Expected: PASS.
- [ ] **Step 5: Commit** "SharedKeyGuard: shared key items in KeyValueUpdate".

### Task 5: Client API and the builder's merge

**Files:**
- Modify: `B/client/Transaction.scala`, `B/client/internal/transaction/TransactionImpl.scala`,
  `B/client/internal/transaction/TransactionBuilder.scala`, `B/client/internal/transaction/CLAUDE.md`
- Test: `T/client/internal/transaction/TransactionBuilderSuite.scala`,
  `T/client/internal/transaction/MissedUpdateFinalizationActionSuite.scala`

**Interfaces:**
- Produces:
  `def guardKeys(pointer: KeyValueObjectPointer, within: Option[KeyOrdering], items: List[SharedKeyGuard.Item]): Unit`
  on `Transaction`. It throws `ConflictingRequirements(pointer)` at once when the object is exclusively or
  shared-locked, or allocated by the transaction, or when the call contradicts already-staged items or `within`.
  Otherwise refusals surface from `buildTransaction`.
- Builder state: `keyGuards: Map[KeyValueObjectPointer, (Option[KeyOrdering], Map[Key, SharedKeyGuard.Item])]`.
  `exclusiveLockRevision`, `sharedLockRevision`, `setRefcount` and `bumpVersion` on a guarded object throw
  `ConflictingRequirements`.

- [ ] **Step 1: Write failing tests** in `TransactionBuilderSuite`, inspecting the built description:
  - Two `guardKeys` calls on one object, on disjoint keys, give one `SharedKeyGuard` with all items. An identical
    item repeated appears once.
  - `Present(a, r1)` then `Present(a, r2)` throws `ConflictingRequirements`. So does `Present(a)` then `Absent(a)`,
    and `within` `Some(x)` then `None`.
  - Folding into an update (guard before the `update` call, and again after it):
    - a guard on `a` beside `update(... Insert(c) with KeyRevision(c) ...)` gives one `KeyValueUpdate` with
      `SharedKeyRevision(a, r)`, plus `WithinRange(a, o)` when `within = Some(o)`, and no `SharedKeyGuard`;
    - `Present(a, r)` with the update's `KeyRevision(a, r)` is dropped;
    - with `Exists(a)` it is upgraded to `KeyRevision(a, r)`;
    - `Absent(a)` with `MayExist(a)` becomes `DoesNotExist(a)`;
    - `Present(a, r)` with `DoesNotExist(a)` throws `ConflictingRequirements`.
  - `FullContentLock`:
    - an update with `FullContentLock(List(KeyRevision(a, r)))` drops a guard `Present(a, r)` and a guard
      `Absent(b)`;
    - a guard `Present(a, r2)` throws `ConflictingRequirements`;
    - a guard `Absent(a)` throws `ConflictingRequirements`.
  - A guarded key that the update `Insert`s or `Delete`s, outside the content-lock case, throws
    `ConflictingRequirements`.
  - Refusals:
    - a guard plus `exclusiveLockRevision`, `sharedLockRevision`, `setRefcount` or `bumpVersion` on the object
      throws;
    - **Review Focus 4**: a guard on an object the transaction allocates throws.
  - **Review Focus 5**: a guard-only transaction throws `UnpinnedTransaction`. With `replaySafe` it builds.
  - `MissedUpdateFinalizationActionSuite`: a guarded object is not marked, and an object whose guard folded into an
    update is marked as updated.
- [ ] **Step 2: Run them.** `sbt 'testOnly *TransactionBuilderSuite *MissedUpdateFinalizationActionSuite'`. Expected: FAIL.
- [ ] **Step 3: Implement**
  - `guardKeys` stages into the builder's `keyGuards` map.
  - The fold runs at the top of `buildTransaction`, before `refuseBlindWrites` and the `Pins.writesCheckedKey`
    pass, so upgraded requirements count for both:
    - for objects in `keyValueUpdates`, rewrite the staged `KVUpdate.requirements` per the spec's folding rules;
    - for the rest, emit one `SharedKeyGuard` each.
  - Also refuse a shared kind that a caller passes directly in `update` when the operations write its key.
  - Update the module CLAUDE.md: guards, the merge, and missed-update exclusion.
- [ ] **Step 4: Run the tests from step 2, then `sbt 'testOnly *client.internal.*'`.** Expected: PASS.
- [ ] **Step 5: Commit** "SharedKeyGuard: Transaction.guardKeys and builder merging".

### Task 6: Integration suite

**Files:**
- Create: `T/SharedKeyGuardIntegrationSuite.scala`, modelled on `T/SharedRevisionLockIntegrationSuite.scala`. Use
  the radicle for keys, or a KV object allocated and linked as `allocate` does there.
- Modify: product code only if a test exposes a bug; fix it in the task that owns it, and say so in the commit.

- [ ] **Step 1: Write the tests** (`atest`):
  - `"concurrent transactions guarding one key all commit"`: eight transactions guard `Present(k, rev)` on one
    object, each writing its own DataObject. All commit, and `k`'s revision is unchanged.
  - The same with `Absent(k)`.
  - `"a write of the guarded key after the read makes the guard fail"`: guard at the old revision after an
    overwrite of `k` gives `TransactionAborted`.
  - `"a guard on another key is unaffected by a write"`.
  - `"a guard-only transaction makes no backend commit and leaves the object timestamp unchanged"`: `replaySafe`;
    compare `client.read` metadata before and after.
  - `"a guard holder recovered after a crash keeps excluding writers"`: follow the crash/recovery pattern
    `FrontendSuite` or `T/server/...` already uses for a recovered `SharedRevisionLock` vote. Grep
    `recovered = true` in `T/` to find it. If no store-level recovery fixture exists in integration form, put this
    test in `FrontendSuite` instead.
  - The key window and a split moving a key are covered in Task 3 and Task 7.
- [ ] **Step 2: Run.** `sbt 'testOnly *SharedKeyGuardIntegrationSuite'`. Expected: PASS. A failure is a bug in
  Tasks 2–5: diagnose it (superpowers:systematic-debugging) and fix it there.
- [ ] **Step 3: Commit** "SharedKeyGuard: integration suite".

### Task 7: TKVL guards

**Files:**
- Modify: `B/client/tkvl/TieredKeyValueList.scala`, `B/client/tkvl/RootManager.scala`,
  `B/client/tkvl/KVObjectRootManager.scala`, `B/client/tkvl/TierEngine.scala` (only if leaf lookup needs a helper),
  `B/client/tkvl/BatchOp.scala` (`from` validation), `B/client/tkvl/CLAUDE.md`
- Test: `T/client/tkvl/TKVLBatchSuite.scala` (or a new `T/client/tkvl/TKVLGuardSuite.scala` on `TKVLBatchSuiteSupport`)

**Interfaces:**
- Consumes: `Transaction.guardKeys` (Task 5).
- Produces:
  - `TieredKeyValueList.prepareGuardKeys(atRevision: List[(Key, ObjectRevision)], absent: List[Key])(using Transaction): Future[Unit]`
  - `RootManager.prepareGuardEmpty()(using Transaction): Future[Boolean]`, defaulting to `prepareRequireEmpty()`
  - `TieredKeyValueList.prepareUpdates(..., guardAtRevision: List[(Key, ObjectRevision)] = Nil, guardAbsent: List[Key] = Nil)`

- [ ] **Step 1: Write failing tests** (KeyValueObjects tree kind; DataObjects gives `UnsupportedRequirement`, as
  batch requirements do):
  - `prepareGuardKeys` on a present key at its revision and on an absent key, with a pin elsewhere, commits.
  - Two such transactions on the same keys both commit.
  - A key not at the revision fails `KeyNotAtRevision`. A present key guarded absent fails `KeyNotAbsent`.
  - The staged guard has `within = Some(tree ordering)`: inspect via `TransactionBuilder.onBuilt`, as `PinAudit`
    does.
  - **A guard whose key a split moved fails:** guard `k` on leaf L in tx1 (staged, not committed). Then commit a
    batch that splits L so that `k` moves to a new node, and finalize. Commit tx1: `TransactionAborted`.
  - **Empty tree:** `prepareGuardEmpty` stages a guard on the host's tree key. A guarded-absent transaction commits
    beside another guarded-absent one. A transaction that creates the first node concurrently makes the guard
    abort.
  - `prepareUpdates` with `guardAbsent` on a leaf the batch writes gives one `KeyValueUpdate` on that leaf with
    `SharedDoesNotExist`, and no `SharedKeyGuard`. On a leaf it does not write, it gives a `SharedKeyGuard`.
  - A guarded key that the batch inserts or deletes throws `IllegalArgumentException`.
  - A batch that splits a leaf holding a guarded key commits (the content lock covers it).
- [ ] **Step 2: Run.** `sbt 'testOnly *TKVLBatchSuite*'` (or the new suite). Expected: FAIL.
- [ ] **Step 3: Implement**
  - `prepareGuardKeys` locates leaves as `prepareRequireRevisions` does (`getContainingNodeForWrite`) and checks
    them against the node read. It makes one `guardKeys` call per leaf.
  - On an empty tree with absent keys it calls `prepareGuardEmpty`. If that yields false, it re-runs the leaf path.
    A present key on an empty tree fails `KeyNotAtRevision`.
  - `KVObjectRootManager.prepareGuardEmpty` guards `treeKey` at its fresh revision (or `Absent` if the key is
    missing), with `within = None`, through `guardKeys`, not `updateInitialRoot`.
  - `prepareUpdates` runs the batch, then `prepareGuardKeys`, after `BatchOp.from` refuses guard keys the batch
    writes.
  - Update the TKVL CLAUDE.md.
- [ ] **Step 4: Run the tests from step 2, then `sbt 'testOnly *tkvl.*'`.** Expected: PASS.
- [ ] **Step 5: Commit** "TKVL: prepareGuardKeys, prepareGuardEmpty and batch guards".

### Task 8: Safety documents, ACID.md, guides, full run, publish

**Files:**
- Modify: `docs/safety/transaction-requirements.md` (sections 2.1, 2.2, 2.5, 3, 4, 5, 6, 10.5), `docs/ACID.md`,
  `B/server/store/CLAUDE.md`

- [ ] **Step 1: Check repair and rebuild against the code, and record the result in transaction-requirements**
  - Grep `lockOnlyObjects`, `SharedRevisionLock` and `inheritedVoteLock` in `B/server/repair` and
    `B/server/rebuild`, and in `Frontend`.
  - Confirm three things:
    - `Frontend.inheritedVoteLock` makes a rebuilt store vote abort on a guard as on S;
    - repair has nothing to repair for a lock-only object;
    - `Tx.checkVoteCommitApplied`'s note on lock-only re-check failures covers guards.
  - If any of these fails, stop and report it before continuing.
- [ ] **Step 2: Write the documents**
  - Write the safety text:
    - the G class row;
    - the matrix columns and rows (copy them from the spec);
    - the two window scopes;
    - per-operation rows;
    - the invariants: G is not in `lockedWriteTransactions`, and G is not in `keyLocks`;
    - recovered guard holders;
    - the soundness argument from the spec.
  - In ACID.md:
    - gap 4 now has a key-level fix;
    - the mapping table's present, absent, and "also written" rows say yes;
    - "Declaring a read" names `guardKeys`.
  - In the store guide: the locks section.
- [ ] **Step 3: Full test run.** `timeout 100 sbt test` under normal load. Expected: all pass. Run any failure on its
  own, three times, to tell a flake from a bug. Flakes must be fixed too.
- [ ] **Step 4: Commit** "SharedKeyGuard: safety documents and ACID.md".
- [ ] **Step 5: Publish.** `sbt publishLocal`. Expected: success. Then, per CLAUDE.md, run `sbt test` in
  `../amoebafs` and `../amoeba-disk` if they are checked out, since `client`/`common` changed. Report the results.

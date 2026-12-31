# Storage Pool Groups

**Date:** 2026-12-30
**Status:** Draft, awaiting approval
**Branch:** `storage-pool-groups`, not `main`, because the change is high risk (Decided)

"Decided" marks what the project owner decided. "Call" marks the author's choices, open to correction.

## Why

Pools are fixed in size and small compared to the devices that hold them, so a system needs many, and more are
created as it grows. Today every pool is configured by hand: its settings, its allocation groups and its device set.
Nothing records what a pool is for, or what settings its siblings had, so a pool added six months later can easily
be created with different settings, or never be added to the right allocation group.

A **StoragePoolGroup** is a layer over pools for the people who operate the system. Its settings are entered once,
and pools are created and assigned through it.

## Goals

- Adding capacity is one command that names a group and repeats no settings.
- Every pool in a group has identical settings, always.
- Assignments to allocation groups and device sets are made for the whole group, and reach every pool even if
  hosts or clients crash.
- An operator can see what a group is for, what it is assigned to, and whether its pools have caught up.

## Non-goals

- Any change to how pools, allocation, rebalancing or repair work. (Decided) The one exception is a fix to a bug in
  pool migration; see below.
- Creating pools automatically when space runs low.
- Deleting pools or groups, renaming groups, or moving a pool between groups.
- Converting existing systems. Backward compatibility with persisted data is not required.

It would be a failure if a pool could silently differ from its group, or if allocation or the data path came to
depend on the group object.

## Terms

An ObjectAllocator that pools are assigned to is an **allocation group** (`AllocationGroupState`) in the code and CLI.
This document uses that name, and always writes "pool group" in full for the new concept.

## Approaches considered

How a change to a pool group reaches its existing pools:

1. **One transaction over the group and every pool.** Atomic, but it grows with the group. Pool objects are also
   rewritten as usage changes, so any one of them can collide and force a full retry. A device set change would
   start every migration at once.
2. **Record the change on the group; a durable task updates the pools.** Survives crashes, works at any size, and can
   migrate pools one at a time. Pools lag behind the group for a while.
3. **The command loops over the pools.** Least code, but an interrupted command leaves the group half-assigned.

**Picked: 2.** (Decided)

## The pool group

`StoragePoolGroupState` is a DataObject in the bootstrap pool, protobuf-encoded through `Codec`. It has its own tree in
the Radicle and its own registry namespace (`pool-group`), like the other metadata kinds.

| Field | Changeable? |
|---|---|
| id, name | no |
| purpose (free text) | yes |
| IDA | no (Decided) |
| backend configuration, including FSIF segment size and count | no (Decided) |
| maximum store size, maximum slice size | no (Decided) |
| FSIF allocation bitmap count, metadata pool flag, metadata group | no (Call) |
| allocation groups it is assigned to | yes |
| storage device set | yes |
| pools, in order of creation | grows |
| next sequence number, starting at 1 | grows |
| whether its update task is running | set by the system |

The settings beyond the original request are the rest of what `create-pool` accepts today. Leaving any out would mean
giving it again for each pool. The metadata group is resolved to an id when the pool group is created, including when
it is the default.

To use different settings, create another pool group and assign it to the same allocation group. The allocation
group's own rules decide whether it is accepted.

### Changes to existing objects

- `StoragePoolState` gains the id of its pool group. It keeps its own settings, allocation groups and device set, which
  is what the running system reads.
- `AllocationGroupState` gains the list of pool groups assigned to it, beside its members.
- `StorageDeviceSetState` gains the list of pool groups assigned to it, beside `assignedPools`.

The last two hold what has been assigned. The existing pool lists hold what has taken effect. (Decided: both are kept)

Every pool belongs to exactly one pool group, for life.

## Operations

### Create a pool group

One transaction creates the object, registers the name, and adds the group to its device set and any allocation groups
given. All setting checks that pool creation makes today happen here, before anything is written, as do the
allocation group checks below. It creates no pools.

### Create a pool

Takes only the pool group. One transaction:

- takes the next sequence number and names the pool `<group>-<number>`;
- adds the pool to the group's pool list;
- creates the pool with the group's settings on the group's device set, as today;
- adds it to every allocation group the pool group is assigned to, with the usual usage propagation to parents.

A pool therefore never exists half-configured. The transaction must require the revision of the pool group that
its settings and device selection came from. If the group has changed, the whole attempt starts again, device selection
included. An attempt whose outcome was unknown must not create a second pool or use a second number.

Sequence numbers are never reused. Generated names can't collide, because pool group names are unique and the
suffix is a plain number.

### Assign to, or unassign from, an allocation group

The IDA, slice limit and metadata checks that apply to a pool joining an allocation group are made once against the pool
group. They throw the same errors, before anything is written. Because the settings are fixed, passing once means every
present and future pool passes.

One transaction updates the pool group and the allocation group, and enrolls the update task if it isn't running.
Repeating an assignment that exists, or removing one that doesn't, succeeds and does nothing.

Unassigning only stops new allocations from those pools. Existing objects are unaffected. (Call: unassigning was not
in the request, but without it a mistaken assignment could not be undone.)

### Change the device set

One transaction updates the pool group and both device sets' pool group lists, and enrolls the update task if it isn't
running. New pools go to the new set at once. Existing pools are migrated by the task. Changing the set again
before that finishes is allowed.

### Change the purpose

A plain update of the group.

## The update task

A system durable task, at most one per pool group. Its only state is the group's id. The group says what every pool
should look like, so the task compares and corrects, and needs no progress record:

1. Read the pool group, then its pools.
2. For each pool, make its allocation groups exactly those of the pool group, one transaction per change, using the
   existing add and remove code. This always comes before migration work, so a slow migration never delays it.
3. Migrate pools to the group's device set **one pool at a time**, using the existing pool migration. If a pool is
   already migrating to some other set, redirect it. Wait for it to complete before starting the next.
4. When a pass finds every pool matching, clear the running flag and finish in one transaction that requires
   the group revision read in step 1.

The requirement in step 4 closes the race with a new change: either the change sees the flag and relies on the running
task, or the task's finish collides and it makes another pass.

While waiting on a migration the task looks again at least every 30 seconds, so an assignment made in the meantime
takes effect promptly. (Call)

If one pool's migration can't proceed, the rest wait behind it. That is visible in `show-pool-group`, and choosing
another device set gets it moving again. (Call: simple and visible, rather than skipping ahead.)

### A bug to fix first in pool migration

`MigratePoolToSetDurableTask` marks a migration complete as soon as every store's recorded device is in the target set. It
doesn't check for transfers still in flight, and a store's recorded device stays the source until its transfer ends. So
if a pool moving from A to B is sent back to A, the migration can complete at once, and the stores in flight then
land in B. The pool says A, is marked complete, and has stores in B.

The fix: a migration is not complete while any of the pool's stores is in transfer. A store that then lands outside the
target set is moved back by the task's normal pass. (Call: a bug fix, needed for "ends on the final set" and "one pool at
a time" to be true.) It comes with a test that fails without it.

## Bootstrap

Bootstrap creates two pool groups, with fixed ids, for the pools it creates: (Call)

| Pool group | Pool | Notes |
|---|---|---|
| `aspen-bootstrap` | `aspen-bootstrap` | Creating another pool in it is refused: there is only ever one bootstrap pool |
| `aspen-metadata` | `aspen-metadata-1` (now `aspen-initial-storage-pool-metadata`) | Assigned to `aspen-default-storage-pool-metadata`. More pools can be created in it |

Both can be moved to another device set, as their pools can today. The bootstrap pool keeps its name, as the one
exception to the naming rule.

## Command line

| New | |
|---|---|
| `create-pool-group <name> <ida-type> <width> <read-threshold> <write-threshold> <device-set> [maximum-store-size]` | Takes today's `create-pool` options, plus `--purpose <text>` (required), `--allocation-group <name>` (repeatable) and `--metadata` |
| `create-pool <pool-group>` | Prints the new pool's name and id |
| `assign-pool-group <pool-group> <allocation-group>` | |
| `unassign-pool-group <pool-group> <allocation-group>` | |
| `move-pool-group-to-set <pool-group> <device-set>` | |
| `set-pool-group-purpose <pool-group> <text>` | |
| `list-pool-groups` | Name, id and purpose |
| `show-pool-group <name or id>` | See below |

Removed: `create-metadata-pool`, `add-pool-to-group`, `migrate-pool`, and `create-pool` in its old form. No single-pool
version of these remains. (Call, stated to the owner: this is how "instead" was read.) Purpose is required so
that no group goes unexplained. (Call)

`show-pool`, `show-allocation-group` and `show-device-set` also show pool groups.

```
Pool Group: file-content
  Purpose:           Contents of user files. Large objects, appended to
  IDA:               RandomAccessReedSolomon 16/10/12
  Backend:           fsif, 200000 segments
  Max Store Size:    unbounded
  Metadata Group:    aspen-default-storage-pool-metadata
  Device Set:        hdd-2026          2 of 3 pools moved
  Allocation Groups: app-files         3 of 3 pools added
  Pools:
    file-content-1   hdd-2026
    file-content-2   hdd-2026
    file-content-3   hdd-2024, moving to hdd-2026
```

The progress counts are computed from the pools, not stored.

## Client API

`AspenClient` gains public equivalents of the commands above, plus lookup by name, state retrieval and listing, in
the style of the other metadata kinds. The public methods that create, assign or migrate a single pool are removed. Their
working parts remain internal, for use by pool creation and the update task.

## Also changes

- **Aspen:** `docs/Operation.md`, `docs/UsageGuide.md`, `docs/Architecture.md`, the module guides for `client` and
  `common/metadata`, and `scripts/stability/cluster.sh`.
- **Tests:** many suites create single pools. The shared fixtures get one public helper that creates a pool group and one
  pool in it, so that these suites, and the applications' suites, stay short.
- **Applications:** amoebafs, amoebadisk, amoebas3, lucene-aspen, lucene-aspen-elasticsearch and lucene-aspen-opensearch
  use the removed commands or methods in tests, scripts or docs. Each is updated in its own repository after
  `sbt publishLocal`.

## What the tests must show

- Pools created before and after other changes have the group's settings, sequential names, and all its assignments.
- Concurrent creations in one group give distinct numbers. A retry after an unknown outcome gives one pool.
- An incompatible assignment is refused and changes nothing.
- Assigning and unassigning reach every existing pool, including when the task is interrupted and restarted.
- A pool created while an assignment or device set change is in progress ends up matching the group.
- A change made just as the task finishes is not lost.
- Changing the device set migrates one pool at a time. Changing it again midway, including back to the original set
  with transfers in flight, ends with every store on the final set.
- The bootstrap groups match the pools bootstrap creates, and a second bootstrap pool is refused.

Tests follow the project's priorities: correct, never flaky, then fast.

## Left to the builder

Class, method and protobuf names; error types; the shape of the settings type; how the task waits; exact output
formatting; and the order of work.

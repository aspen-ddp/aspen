### Tiered Key Value List (TKVL)
- Very simple B-Tree like data structure implemented in terms of a hierarchy of linked lists.
- Trees use a KeyOrdering instance to sort keys. Current orderings include Integer, Lexical, and ByteArray
- A tree is KeyValue-object or DataObject based (`TreeKind` in its `Root`); shared logic is `TierEngine` over a
  pluggable `NodeEncoding`. `DataObjectTKVL` is more compact, stores values only (no per-key revisions/requirements)
  and uses whole-node revision checks: intended for single-writer / low-contention use. A second update to one of its
  nodes in a transaction fails with `NodeAlreadyModified`; `TieredKeyValueListNode` is KV-only
  (`DataObjectTKVL.getContainingNode` returns the generic `ListNode`). The walks (`foreach`, `foreachFrom`, a KV
  tree's `foreachInRange`) take a `stopWhen` predicate that ends the walk early, reading nothing more (nothing at all
  if it holds from the start). With `getContainingNode`, `DataObjectTKVL`'s let a caller walk from a key near the end
  of a large tree without reading from the start (the event log's reader and service).
- `prepareUpdates(inserts: List[TKVLInsert], deletes)` changes many keys in one transaction on either kind, updating
  each node once. `TKVLInsert.requireDoesNotExist` makes allocate-and-insert retry loops safe. Writes are per-key
  checked by default; `PutRequirement` (`MustNotExist`, ...) chooses the check. A `DoesNotExist` put is no pin, so it
  needs a pin elsewhere in the transaction or `replaySafe`. There is no unchecked put: stores refuse an Insert that
  checks nothing of its key (transaction-requirements 2.5).
- Each `RootManager` owns a `TierCache` (default `LruTierCache`: 5 nodes per tier >= 1, plus the root when on
  tier >= 1; `NoCache` for tests and finalization actions). Stale entries cost only reads, except that `splitTree`
  through another instance can make warm instances return moved entries. `LruTierCache(anyRoot = true)` also
  keeps tier-0 and empty roots and shares one read among concurrent root misses; writes then read the root fresh.
  Only for a single writer that remembers its own changes (an amoebadisk's `BlockMap`, whose `refresh` clears it)
- `get` reads its tier-0 node with `readKeys` (partial: holds at most the key; minimum, maximum and link are kept). A
  partial node is never cached, never returned from `getContainingNode*`, and never reaches a write path.
  (`NodeEncoding.readForKey`, `TierEngine.lookupNode`; only `TierEngine.get` / `TieredKeyValueList.get` pass
  `lookupOnly`, and `keyNodeForWrite`. Root reads, tier >= 1 reads and restart refreshes stay full reads; DataObject
  trees read whole.)
- `deleteByKeyRead` (KV only, `private[aspen]`, used by `DeletionFinalizationAction`) removes a key after a partial read
  of its node, the root included (`TierEngine.keyNodeForWrite`), if the stores report the node larger than `SmallNode`
  (`KeyValueObjectState.reportedSize`: the whole object's size, which `sizeOnStore` of a partial state is not). It
  stages what `delete` would. A smaller node may be about to empty and goes through `delete`, which reads it whole
- Root managers read the root through `RootManager.readRootState`. A tree reads as empty (not cached) only when its
  root node read fails with `InvalidObject.provesDeletion` and a fresh host read still names that node: the state a
  `deleteTree` leaves before it clears the root. A host naming a different root (a root reduction ran between the two
  reads) restarts the read, at most `MaxRootRereads` times. Every other failure (a timeout, an unproven
  InvalidObject) fails the read: reporting such a tree as empty would let callers delete or overwrite live content.
  AmoebaFS's managers (`SimpleDirectoryRootManager` and `SimpleFileRootManager`, in its repository) take `readWith` like
  `KVObjectRootManager`
- A tree whose host object is proven deleted is gone for good (object ids are never reused). `KVObjectRootManager`
  reads it as an empty tree, never cached, whose node allocator allocates nothing (`GoneNodeAllocator`): reads see an
  empty tree and the split, join and tail removal actions finish without effect, rather than retrying forever on the
  host read's `InvalidObject`. Its writes (`prepareRootUpdate`, `createInitialNode`, `prepareRequireEmpty`,
  `prepareGuardEmpty`) fail with `TreeHostDeleted`, aborting: staging nothing would let a write commit without the
  root's requirement. A host InvalidObject without proof of deletion (allocation pending) still fails the read.
  amoebas3's `EntryRootManager` does the same for its host entry
- Every time a new node is added to a list, an the minimum value of the new node and a pointer to the new object is
  inserted into the tier above it.
- Tier-0 holds the data, the upper tiers consist exclusively of (minimum_key, object-pointer) pairs
- The root of the tree is replaced every time the current root node is split into two nodes
- Every root write names the root it replaces: `RootManager.prepareRootUpdate(from: RootId, ...)` reads the root as
  stored in its host fresh (not the root node: `deleteTree` updates the root after deleting it) and, if its tier and
  pointer are not `from`'s, aborts with `RootChanged`, staging nothing; otherwise it requires that read's revision.
  A growth (`SplitFinalizationAction.createNewRoot`) or reduction (`JoinFinalizationAction.setNewRoot`) decided from
  a root that has since changed would otherwise drop the other change's root; both retry under
  `retryUntilSuccessful` from a fresh read, and `deleteTree` starts over (nodes it already deleted read as gone).
  A root with a right link is never reduced (`JoinFinalizationAction`).
- FinalizationActions are used to insert/remove entries in upper tiers as nodes are split/joined.
  `SplitFinalizationAction` takes the new node to be gone (a later join) only when its read proves the deletion
  (`InvalidObject.provesDeletion`). A read that fails otherwise is retried, and one straight after the split
  resolves, which the stores answer `AllocationPending`, waits for them to apply it, so the new node always gets its
  upper-tier entry (transaction-requirements 9.4).
  `JoinFinalizationAction` removes its key's entry only while the entry names the joined node, under the revision as
  read, so a repeat or late run leaves the entry a later split at the same minimum added. One that finds the root below
  its tier completes: the reduction deleted that tier, and no node of it held the entry.
  The actions write upper tiers through `NodeEncoding.insert`/`delete`. `delete` requires the node's revision as
  read (a pin on KV nodes; every DataObject write already does), so the removals of one node are serialized: each
  decides from the node's size whether it empties the node or leaves a needless root, and with per-key requirements
  alone concurrent joins emptied a node with no removal pending, which kept the tree from reducing. On KV trees
  `insert` is checked per key, like a tier-0 write, so a tier's split actions commit side by side: requiring the
  revision made every action of a tier contend for one node, each round committing one and backing the rest off
  further (amoebas3's 64-writer prefill: 10-15 aborts each, 20-50 s of backoff). Inserts only grow a node, and those
  running together can overfill it (even past what a split in two can hold): each action therefore settles the node
  holding its entry after its insert (`NodeEncoding.settle`, `KeyValueListNode.planSettle`), splitting it into as
  many nodes as it needs if it is over its size. The settle step re-reads the node with a settled read (bounded by
  `SettleReadLimit`), which reflects every insert committed before it, so the action whose insert commits last leaves
  the node within its size even if no later insert reaches it; an ordinary read can miss a concurrent insert, and
  the descent hands back the root node as read before the insert. Any planner also splits a node it reads over its
  size (`splitPlan`). A removal that read the node before an insert, which moves no KV revision, may still
  plan it empty: its join keeps the inserted key, and the tail removal it leaves finds the key and removes nothing.
- Left to right navigation in a tier is guaranteed to be consistent. Navigation between tiers is not
- Readers: every `ListNode` carries the `ObjectReader` it was read with (`ListNode.reader`), and the entry walks,
  descents and right scans (`TierEngine.containingNode`, `readRight`, the `fetch*`/`scan*` helpers, which take an
  `ObjectReader`) read the nodes they reach with the reader of the node they came from. `KVObjectRootManager`'s
  `readWith` sets the reader of the root's host object and root node, and so of a whole read walk (the event log
  reader passes `client.settledReader`). Write paths (`setPinned`, `prepareUpdates`, deletes and the joins they cause,
  splits, `splitTree`, `deleteTree`, `prepareRequireRevisions`) read with the client, root included:
  `TierEngine.writeRoot` is `RootManager.forWrites`, which for a `KVObjectRootManager` with `readWith` is a manager
  reading with the client on `TierCache.invalidateOnly(cache)` (lookups miss, fills are ignored, so nodes it reads
  never reach a read walk; clears, evictions and suspensions still reach the shared cache). Settled reads are never
  needed for writes: their requirements catch stale reads. One exception: an insert led by upper tiers from before
  another instance's `splitTree` can commit into a node that moved to the new tree, as the split did not write it
  (amoebafs `ContentTrees` caches no upper tiers for such writes). The finalization actions decode their root managers,
  which read with the client
- A read that times out (`ReadTimeout`, only with a timed reader) fails a descent at once with that error: no other
  candidate is tried, and nothing is evicted or cleared. Any other failed read of a child sends the descent to the next
  candidate to the left (`TierEngine.fetchNode`)
- The entry walks (`foreach*`, through `TierEngine.walk`) survive joins: a right-neighbour read that fails because a
  join deleted the neighbour (often caused by `fn` itself deleting what it visits) descends again to the node holding
  the last visited key and continues after it, up to `MaxJoinRaceRestarts` restarts in a row without a visited key.
  A delete from inside a walk must go through the tree (`deleteIfPresent`), not the node handed to `fn`: that node is
  the walk's snapshot, so a delete through it neither sees that it empties the node nor registers the upper-tier
  finalization actions
- `foreachNode` (`TierEngine`, KV facade on `TieredKeyValueList`) hands `fn` every node of every tier as `(tier,
  pointer)`: the root as stored (`RootManager.readStoredRoot`, which, unlike `getFreshRootNode`, has no empty-tree
  fallback for an unreadable root node) and its root node, each tier's leftmost node by descent along
  `Key.AbsoluteMinimum`, then each tier left to right through its links. It does not restart on joins: an
  `InvalidObject` ends that tier (the root node or the descent: the tiers below too) and returns
  `NodeWalk(visited, complete = false)`, so a periodic caller (the repair sweep) retries on its next pass. `complete`
  reflects deletions only: nodes created by splits (or a new root tier) during the walk may be missed and are covered
  by the next pass. A failing `fn` is logged; other read failures fail the walk. It reads with the tree's reader
  (`RootManager.nodeReader`), never from the cache
- A join absorbs a node's right neighbor, so a tier's rightmost node is never joined away. A join is also declined when
  the joined node would be larger than the neighbor, which happens when the emptied node's minimum is longer than the
  neighbor's. In both cases the node is left empty and `TailRemovalFinalizationAction` removes it: its predecessor
  (found by a descent through the upper tiers, not a scan of the tier) is pointed at the empty node's link, and its
  upper-tier entry is removed. If the neighbor's minimum is longer than the empty node's by then, the predecessor may
  no longer fit and splits in the normal manner; if it cannot be split, the node stays empty. Removing the upper-tier
  entries lets `JoinFinalizationAction` reduce the root by as many tiers as are left with a single entry. It reduces
  a two-entry root that still holds the removed node's entry (the action runs at least once), or a root left with a
  single entry. It deletes each node it passes as read and requires the node it stops at, the new root, unchanged
  (`NodeEncoding.prepareDeleteAsRead` / `prepareRequireUnchanged`; a `FullContentLock` on KV nodes, whose key writes
  move no revision), so an entry added to or removed from any of them before the commit aborts the reduction. A
  removal that read the root before a reduction made its node the root can still leave that root a single entry: a
  removal leaving a link-less node with one entry therefore collapses a needless root after it commits.
- The size, split and join decisions of both encodings are in pure `plan*` functions (`KeyValueListNode` over a
  `NodeShape`, `DataObjectNodeEncoding` over a `NodeContent`); `insert`, `rename`, `delete`, `relink` and `splitAt`
  only apply the plan to a Transaction. The separation exists for testing: the node-size arithmetic is subtle and needs
  thousands of randomized cases, which are only practical without a running Aspen system (see `KeyValueNodePlanSuite`
  and `DataObjectNodePlanSuite`). Put new decision logic in the plan functions, not in the executors.
- KV node size limit (`NodeAllocator.nodeSizeLimit`, `KeyValueObjects`): the pool's KeyValue limit
  `IDA.maxKVSliceSize(maxSliceSize)`, `t / w` of the slice (2/3 for Replication(3, 2)), capped at its
  `maxObjectSize`; DataObject trees keep the pool's `maxObjectSize`. Stores admit KeyValue growth only within it, so
  the union of committed updates, which repair and rebuild install, fits the slice (transaction-requirements R16). A
  configured KV tier above it fails `NodeSizeExceedsAllocatorLimit`; `TransactionBuilder` checks an allocated KV
  object's initial content against it too
- Concurrency limit near the slice limit: each writer checks only its own inserts against the node it read, so
  concurrent inserts of disjoint keys into one node may together exceed `maxNodeSize` when it is close to the pool's
  KeyValue limit. Stores admit concurrent growth of one object only while all of it fits
  the KeyValue limit together (`server/store/CLAUDE.md`, slice-size reservations): the writers that do not fit get an
  abort vote (`SliceSizeExceeded`) and retry, re-reading the node, which their plan then splits. A node read over
  `maxNodeSize` is split by every planner (`planInsert`, `planRename`, `planRelink`, `planBatch`) into as many nodes as
  it needs when no split in two fits (`KeyValueListNode.splitPlan`)
- `prepareUpdates` (both facades, and `KeyValueListNode` for a bare list) applies a batch of inserts and deletes in one
  transaction, updating each node once; `set`/`delete` are one-op batches. `TierEngine` splits the ops among each
  upper-tier node's down pointers and descends in parallel, falling back left like the single-key descent; groups
  landing on the same tier-0 node are merged. `ListBatch` then reads everything first (so an `InvalidObject` from a
  racing join restarts the batch with nothing staged) and stages each node once, aborting the transaction if a later
  node fails. A node can split into several (`SplitMany`, `planMultiSplit` over `SplitPlan.runs`, which keeps only a
  node count per start, so its memory is linear in the entries, and asks `fits` only of an end that would lower a
  start's count; `planSplit` sizes its split points from prefix sums and goes straight to `planMultiSplit` when the
  pairs fill more than two nodes: a batch of 100,000 small entries into one node plans in ~1.5 s, not ~2 minutes); an
  empty tree gets a list of nodes (`allocateChain`). A node the batch empties absorbs its right neighbor only if the
  batch leaves the neighbor alone; otherwise it is left empty for
  `TailRemovalFinalizationAction`.
- KV trees split a node appended past at its end (`KeyValueListNode.splitPlan` via `endSplit`, so for `planInsert`,
  `planRename` and `planBatch` alike, at every tier): when every written key is above every key of the node as read and
  the node's largest key is its newest entry by `ValueState.timestamp` (a tie counts: a split or join gives the entries
  it moves its own transaction's timestamp), and the node's last update (the object's timestamp as read,
  `NodeShape.lastUpdate`, which every update advances) has that same timestamp, the written keys move to a new node with
  the fewest of the node's own largest keys (none, one, ..., fewer than half its entries) that let the left node fit
  with its new maximum and right pointer and the right node fit too. The left node of a tier's last node gains that
  maximum and pointer (~80 bytes plus the key), so a node full to its last pair often gives one or two keys along; those
  are carried like any split's. If none fits, the split is balanced (`planSplit`, or `SplitMany`), as for random keys.
  Rising keys thus leave nearly full nodes rather than half-full ones. The last-update condition keeps an end split's
  left node, whose maximum and pointer update is newer than its keys, from splitting again at its end for each key
  arriving late into the gap above it (one new node per key): it splits balanced. The rule is strict: timestamps are set
  when a transaction is built, so under concurrent writers a lower key whose attempt aborted can commit later with a
  newer timestamp, and its node then splits balanced. `SplitCounters` counts end, balanced and multi splits
  process-wide, as planned (aborted transactions' splits included), for measurement. `DataObjectNodeEncoding` has no
  per-key timestamps and always splits balanced.
- Every write is checked by default (`PutRequirement.Checked`). On KV trees the planners derive per-key requirements
  from the node as read (`KeyValueListNode.putRequirements`/`deleteRequirements`): a put of a held key requires its
  `KeyRevision`, of an absent key `DoesNotExist`; a delete (single, batch, rename's old key, `deleteInGroups`)
  requires the key's `KeyRevision`, and a key the node does not hold is not deleted; rename's new key gets
  `KeyRevision` or `DoesNotExist`. These are per key: no node-level serialization. A competing write fails them as an
  ordinary abort that the caller retries, never `KeyAlreadyExists`. `AtRevision(rev)` requires a given revision.
- KV trees only: `TKVLInsert(requiredRevision = Some(rev))` is an `AtRevision` put, and `prepareUpdates`'
  `deletesAtRevision` deletes a key only if the node read holds it at the given revision, else the batch aborts with
  `KeyNotAtRevision` (DataObject planning rejects it with `UnsupportedRequirement`). Together they move an entry under
  the state the caller read, as amoebafs rename does: other writes derived from the old value never commit against a
  changed one. Use a batch, not `set` plus `delete`, whenever the two keys may share a node or a join may merge theirs.
- `TieredKeyValueList.prepareRequireRevisions` (KV only) checks keys without writing: one requirement-only update per
  containing node, `KeyNotAtRevision` at once if a node read differs. It is no pin, so a transaction made only of it
  needs `replaySafe` (harmless: it writes nothing). Used for decisions that change nothing, such as amoebafs rename
  between two links of one file.
- `prepareUpdates`' `requireAtRevision` / `requireAbsent` (KV only; `BatchOp.Require`, `None` = absent) are the
  batch form of that check. Unlike `prepareRequireRevisions`, whose requirement-only updates may not share a node
  with other writes of the transaction (one update per object), they may share nodes with the batch's writes: each
  adds `KeyRevision`, or `WithinRange` + `DoesNotExist`, to the update of the node holding its key (`InPlace`, splits,
  `Empties`), and a node holding only requirements gets a requirement-only update (`RequirementsOnly`). `WithinRange`
  stops a split from moving an absent key's range to a new node that could then take it. Planning fails at once with
  `KeyNotAtRevision` / `KeyNotAbsent` when the node read contradicts one. A key is in at most one op of a batch
  (`BatchOp.from` throws `IllegalArgumentException`). Requirements neither put nor remove, so a node whose removes
  empty it still empties (`ListBatch.empties`). No pin. DataObject planning rejects them with
  `UnsupportedRequirement` (and `DataObjectTKVL.prepareUpdates` does not take them).
- `TieredKeyValueList.prepareUpdatesReporting(inserts, deletes)` (KV only) stages what `prepareUpdates` does and
  yields each insert's key as the tier-0 node the batch read held it (`None` if absent or the tree was empty; a
  declined `replaces` still reported), so a caller need not read them first (`TierEngine.prepareUpdatesReadingNodes`).
- A batch on an empty tree (no root node) keeps every requirement, planned by the pure `ListBatch.planEmptyTree`:
  DataObject trees reject requirement ops, deletes at a revision and `AtRevision` puts with `UnsupportedRequirement`;
  on KV trees each of them that names a revision fails `KeyNotAtRevision`, aborting the transaction, as on a node
  lacking the key. Puts create the initial node (`createInitialNode`), whose host write requires the root as read
  (`KVObjectRootManager`: `KeyRevision` of the tree key; AmoebaFS: the inode's revision), so of two concurrent
  creators one aborts and the creation holds every absence requirement. A creator whose fresh read of the root
  already finds a node (another won since the batch read the tree empty) fails `InitialNodeAlreadyExists`, aborting
  and staging nothing: a collision, which a retry in a new transaction inserts past. Without puts, an absence
  requirement stages `RootManager.prepareRequireEmpty`: a requirement-only update of the host at the root as read fresh,
  aborted by any commit that creates the first node; no pin. If that read finds a root node, the batch starts over (at
  most `MaxRootRereads` times). Plain deletes alone stage nothing. The trait's default `prepareRequireEmpty` fails such
  a batch with `RequireEmptyUnsupported`: only `KVObjectRootManager` overrides it (AmoebaFS's managers keep the default;
  nothing there requires keys absent). It shares `updateInitialRoot`'s `RootAlreadyModified` when the transaction
  already updates the host.
- Moves keep key revisions: a key's revision changes only when its value is written. A split, multi-split, batch
  join, `splitTree` (`splitAt`) and the splits `planRelink` (tail-removal relink) makes carry each moved entry's
  revision as read (`Insert.revision`, the `HasRevisionMask` encoding), so `requireAtRevision`, `AtRevision`,
  `deletesAtRevision` and `prepareRequireRevisions` still hold across the move. A key the batch writes (a put, the
  inserted or renamed key, even one that already existed) carries nothing and gets the writing transaction's revision.
  The moved entry's timestamp is the moving transaction's. Every carry is proven in the same transaction: the move's
  source is updated under a `FullContentLock` (`rightContentLock` for a join's absorbed node), which states the
  carried (key, revision) on a different object; the builder and stores refuse an unproven carry
  (`UnprovenCarriedRevision` / `CarriedRevisionRefused`), and a carry also needs an update with a required revision or
  an allocation (client/internal/transaction CLAUDE.md). Every move site calls `tx.ensureHappensAfter` on the carried
  entries' timestamps, so the start timestamp is strictly later than them (`appliedBy`'s argument, server/store
  CLAUDE.md). `allocateChain`, `createInitialNode` and `SplitFinalizationAction` write new content: no carry
- `TieredKeyValueList.prepareRequireEmpty` (KV only) binds "the tree is empty" to a commit: a requirement-only update
  with an empty `FullContentLock` on every tier-0 node, read fresh. An insert into any node fails it (a key insert
  moves no object revision, so a revision requirement or lock would not), and new tier-0 nodes come only from splits
  of locked ones. It does not guard the root's host object, which the caller must require (amoebafs rmdir bumps the
  inode, which the first node's creation rewrites). No pin.
- Shared key guards (KV only; design 2026-12-11-shared-key-guard). `TieredKeyValueList.prepareGuardKeys(atRevision,
  absent)` holds keys present at a revision or absent, writing nothing, shared: concurrent guards of the same keys do
  not collide, only writers of a guarded key (or whole-node writes such as splits and joins) do. Like
  `prepareRequireRevisions` it locates each key's tier-0 node with `getContainingNodeForWrite`, fails at once with
  `KeyNotAtRevision` / `KeyNotAbsent` (aborting) if the node read contradicts it, then makes one `Transaction.guardKeys`
  call per node with `within = Some(tree ordering)`, so a split or join that moves the key's range off the node fails
  the guard at commit. On an empty tree a key at a revision fails `KeyNotAtRevision`; absent keys stage
  `RootManager.prepareGuardEmpty` (`KVObjectRootManager`: a guard on the host's tree key at its fresh revision, or
  `Absent` if the host lacks the key, `within = None`; the first node's creation rewrites that key). If that read finds
  a root node, or the descents disagree on emptiness, the guard starts over (at most `MaxRootRereads`). The trait
  default is `prepareRequireEmpty` (exclusive, so AmoebaFS's managers fail with `RequireEmptyUnsupported`).
  `prepareUpdates`' `guardAtRevision` / `guardAbsent` run the batch, then `prepareGuardKeys`: the builder folds a guard
  on a node the batch writes into that node's update (`SharedKeyRevision` / `SharedDoesNotExist` plus `WithinRange`;
  under a split's `FullContentLock`, checked against the lock and dropped), so guards may share nodes with the batch. On
  an empty tree a batch whose plan creates the initial node or stages `prepareRequireEmpty`
  (`TierEngine.prepareUpdatesHoldingEmpty` reports it) holds its absent guards through that write and stages no
  `prepareGuardEmpty` (with the trait default it would update the host twice: `RootAlreadyModified` on every retry); a
  present guard there fails `KeyNotAtRevision`. A guard on a node a join of the batch deletes (the absorbed neighbour:
  content-locked update plus refcount change) folds into that lock too, which the builder allows beside the refcount
  change. `BatchOp.from` refuses a guarded key the batch inserts, deletes or requires (`IllegalArgumentException`).
  DataObject trees fail with `UnsupportedRequirement` before anything is staged. Not a pin. A `guardKeys` refusal
  (`ConflictingRequirements`, e.g. an item contradicting the transaction's own earlier guard) aborts the transaction,
  leaf or host.
- Conditional insert, both kinds: `TKVLInsert(replaces = Some(held => ...))` is a `Checked` put. Given the value the
  node holding the key holds, the function returns the value to write (`BatchOp.Put.resolve`; the held one written
  again moves the key's revision) or `None`, and `ListBatch.assign` drops the put (no write, no requirement); an
  absent key is always inserted with the insert's value. A competing write aborts it and the retry decides again, so
  writers sharing a function never move a value backward. A batch whose puts all decline stages nothing
  (`tx.isEmpty`): don't commit it. Used by `MissedUpdateMarker` (newest miss wins, an older one rewrites the held
  value; put-if-absent with `_ => None`)
- `TKVLInsert.requireDoesNotExist` (`MustNotExist`) works on both kinds: KV via `DoesNotExist`, DataObject via the
  node's revision guard (the key's range changes only through an update of its node). Only it fails with
  `KeyAlreadyExists`, when the node read holds the key. On DataObject trees `Checked` adds nothing (every
  rewrite requires the node revision); `AtRevision` is KV-only (`UnsupportedRequirement`).
- A node deleted by a join, a tail removal, a root reduction or a DataObject `deleteList` has its revision changed (a
  version bump, or for KV tail removals and reductions an update at its revision under a `FullContentLock`), not just
  its revision locked. A lock leaves the revision unchanged, so a racing removal that read the node as a predecessor could still
  rewrite it after it was deleted and leave a live node linked to a deleted one (batches empty adjacent nodes
  routinely, which exposed this as a hang). Stores now also fail every requirement on a zero-refcount object
  (`RequirementsChecker.loaded`), which closes that race on its own. The bump is kept as a second guard.
- `deleteList` (both encodings, so `deleteTree`) deletes the nodes right of the head one at a time, reading the node to
  delete from the head's link each step, never from the step before, so a step whose commit outcome was lost cannot
  end the walk. A node is taken as already deleted only when its read proves it (`InvalidObject.provesDeletion`); any
  other failure is retried with backoff, since taking an unreadable node as gone would leak every node past it (and
  `deleteTree` the tiers below it). A head that still links to a node proven deleted fails the deletion rather than
  looping. A `StopRetrying` failure, from a callback included, fails the deletion with its reason, wherever in the list
  it happens. Nodes are read with the `reader` given (`deleteTree` passes each tier's root node's reader).
  Nodes may split while the list is deleted (or a split be first seen then), so each deletion requires the revision the
  node's link was read at: the head takes over the link of the state deleted, never one read before the node was
  emptied, and a head found linked again is not deleted but walked again. Either omission leaks the split's new nodes
- TKVL's finalization actions have no `limitKey` (unlimited): a tier's split actions insert side by side (per-key
  checks, above), so running them one at a time per tree and tier, as was done while their inserts required the
  node's revision, would only serialize them

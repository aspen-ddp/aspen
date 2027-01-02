### Allocation
- Pool/group rules and the metadata layout: `common/metadata/CLAUDE.md`
- FSIF pools use `FsifIndexAllocationStrategy`: the allocated indices are tracked in several bitmap KeyValue objects in
  the metadata group (25 by default, `create-pool-group --allocation-bitmaps`, fixed at creation), each covering a contiguous
  range of the indices (`FsifIndexPartition`). Several, because stores persist the commits to one object one at a time
  whatever keys they touch. A transaction allocates from one bitmap, chosen at random, until it is full, and reads only
  those it allocates from or frees in. Bits are set/cleared in the transaction, so a deletion updates every bitmap its
  objects came from, or by a system DurableTask after `Transaction.deferAllocationRelease()`
  (`FsifReleaseIndicesTask`: one task per transaction, covering all its FSIF pools, one bitmap per step). The pool
  state names the bitmaps; their number is stored nowhere else. Metadata pools can't use FSIF
- A pool's allocation strategy lives on its `StoragePool`, and `AspenClient.getStoragePool` caches the load's
  Future, so concurrent callers (the commit hooks included) share one instance. Building a second `StoragePool` for
  the same pool would give it a second strategy that the commit hooks never call
- `AllocationFinalizationAction` records each allocated object in its pool's AllocationTree, through the pool's
  batcher `StoragePool.allocationTreeInserts` (below): one transaction for a batch (`record`). Every insert carries a
  `SharedRevisionLock` on the object as read, so a replay or a run after its deletion fails its lock and leaves no
  orphan. It skips the entry only when the read proves the deletion (`InvalidObject.provesDeletion`). Any other read
  failure sends that entry alone back to wait, and the batch goes on without it. So does a read longer than
  `MetadataReadTimeout` (5 s): untimed, one object whose stores are silent would hold up its whole node. Entries
  already present stage nothing and take no lock: the batch's one read of the node decides (`TKVLInsert.replaces`).
  Entries of unread objects are looked for before the insert, so that a committed batch waits on no further read.
  The locks are staged after the tree's updates, and skipped for an object that is itself a tree node the batch
  updates, as in the bootstrap pool, whose tree lives in the pool: the update requires the node to exist. Read
  straight after resolution, the object's commit voters answer `AllocationPending` until they apply it
  (transaction-requirements 9.4); the read waits for that (`client/internal/CLAUDE.md`). Residual: an object already
  below writeThreshold live copies reads as deleted and gets no entry. A deletion straight after the allocation meets
  the lock; the stores' votes on it wait for the lock's release rather than colliding (`Tx.awaitableHolders`), so the
  deletion does not abort
- `DeletionFinalizationAction` removes a deleted object's entry through the pool's batcher,
  `StoragePool.allocationTreeRemovals` (`AllocationTreeBatcher`): the entries that wait for one tree node commit
  together, because stores persist the commits to one object one at a time. `AspenClient.getStoragePool` shares one
  StoragePool, so there is one batcher per client, pool and kind. An action completes only once the transaction
  holding its entry has committed, or if there is nothing to write. A cancelled one fails, unless its entry is in a
  batch, which runs to its end. Once the client is shut down (`AspenClient.isShutDown`) a batcher starts nothing more,
  and the entries still waiting stay pending
- The batcher bounds the node reads and transactions in flight: at most `MaxNodes` (16) batches of up to `MaxBatch`
  (64) entries for each pool and kind. It does not bound the backlog: each waiting entry keeps its action, finalizer and
  transaction description alive, so the backlog's memory grows with the unfinalized transactions. CRL admission limits
  those, as each holds its CRL entries until it is finalized
- An entry is tried for as long as it fails, and its action only waits. From its 5th failure on the batcher warns of
  the cause (`WarnAfter`), at most once a minute: what a stalled finalization's log line cannot say
- `AllocationTreeEntry` is what the two actions share: the pool lookup with its retries, the hand-over to the batcher,
  cancel, and (`AllocationTreeEntry.batcher`) a batcher with the client's backoff and timer. A batch's keys may be in
  several nodes by the time it commits, so its transaction must find the nodes itself

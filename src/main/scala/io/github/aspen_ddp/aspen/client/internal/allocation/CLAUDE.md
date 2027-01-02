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
- `AllocationFinalizationAction` records each allocated object in its pool's AllocationTree. Every insert carries a
  `SharedRevisionLock` on the object as read, so a replay or a run after its deletion fails its lock and leaves no
  orphan. It skips the entry only when the read proves the deletion (`InvalidObject.provesDeletion`). Any other read
  failure is retried. Read straight after resolution, the object's commit voters answer `AllocationPending` until they
  apply it (transaction-requirements 9.4); the read waits for that (`client/internal/CLAUDE.md`). Residual: an
  object already below writeThreshold live copies reads as deleted and gets no entry. A deletion straight after the
  allocation meets the lock; the stores' votes on it wait for the lock's release rather than colliding
  (`Tx.awaitableHolders`), so the deletion does not abort
- `DeletionFinalizationAction` removes a deleted object's entry through the pool's batcher,
  `StoragePool.allocationTreeRemovals` (`AllocationTreeBatcher`): the removals that wait for one tree node commit
  together, because stores persist the commits to one object one at a time. `AspenClient.getStoragePool` shares one
  StoragePool, so there is one batcher per client and pool. An action completes only once the transaction holding its
  removal has committed. A cancelled one fails, unless its entry is in a batch, which runs to its end. Once the client is
  shut down (`AspenClient.isShutDown`) a batcher starts nothing more, and the entries still waiting stay pending
- `AllocationTreeEntry` is what such an action shares with others of its kind: the pool lookup with its retries, the
  hand-over to the batcher, cancel, and (`AllocationTreeEntry.batcher`) a batcher with the client's backoff and timer.
  A batch's keys may be in several nodes by the time it commits, so its transaction must find the nodes itself

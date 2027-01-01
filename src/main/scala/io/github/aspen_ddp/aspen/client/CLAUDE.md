### Client API
- `AspenClient` is the primary interface for applications: object allocation, transaction building, reading objects
- Clients start from a local `aspen-client-config.yaml` (system id, credentials, and a cached list of bootstrap hosts)
  and fetch the current bootstrap yaml (bootstrap StoragePool and network endpoints) from any host via `GET /bootstrap`
  (`BootstrapFetcher`). From this the Radicle object (zeroed UUID) is loaded; it embeds pointers to the roots of all
  system metadata structures
- CLI programs never take the client config positionally: `CommandLineProgram.clientArgs` gives every client command
  `--config`/`--system`/`--bootstrap-host`, and `cmdline.ClientConfigLocator` falls back to `ASPEN_CLIENT_CONFIG` /
  `ASPEN_SYSTEM`, then an upward search for `aspen-client-config.yaml`. No persistent "current system", by design
- Transaction rules every caller must follow (pin rule, one update per object, store new pointers) are in the root
  CLAUDE.md; builder internals in `internal/transaction/CLAUDE.md`
- Pools are managed only through pool groups: `createStoragePoolGroup`, `createStoragePool(groupId)`,
  `assignPoolGroup`/`unassignPoolGroup`, `movePoolGroupToSet`, `setStoragePoolGroupPurpose`, and lookup by name, state
  and list. Assigning and moving complete once recorded; existing pools follow in the background
  (`common/metadata/CLAUDE.md`)
- Object size: every object is capped at 8 MiB (`common.SizeLimits.MaxObjectBytes`), on top of any pool or group
  `maxSliceSize`. `StoragePool.maxObjectSize`/`ObjectAllocator.maxObjectSize` are always `Some`, never above the
  cap; `TransactionBuilder` throws `ObjectSizeLimitExceeded` past it, and for a new KV object checks its initial
  content against the cap-derived KV slice limit (later KV growth is checked by the stores)
- Per-store transaction size: no store may be given more than 32 MiB (`SizeLimits.MaxStoreTransactionBytes`) by one
  transaction, counted exactly as the stores do (`SizeLimits.storeTransactionBytes`: serialized description plus each
  update's data and fixed overhead). `buildTransaction` throws `TransactionSizeLimitExceeded(storeId, bytes, maxBytes)`
  for the worst store. Replication puts every object whole on every store, so four 8 MiB objects exceed it there but
  not on an erasure-coded pool; split such work across transactions
- Reads are untimed: they retry until they restore the object or fail fatally. `withReadTimeout(d)` returns an
  `ObjectReader` (`internal/ClientObjectReader`, `Limit.Each`) whose every read method fails with `ReadTimeout` after
  `d` and stops retrying. `ReadTimeout` is not an `InvalidObject` (it proves nothing about existence) and `readOptional` does not
  swallow it. `Duration.Inf` returns the client; non-positive or non-finite durations are refused. The timeout is one
  deadline over IDA resolution (an uncached pool's load) and the object read; only the caller's wait on the pool
  load is bounded, since `getStoragePool` shares that load with untimed callers and must never fail it with a
  timeout (`BaseAspenClient.resolveIdaWithin`). For callers that must not wait forever (repair scans, rebuild walks); the
  usage example is `docs/UsageGuide.md` "Timed reads", kept compiling by `examples/TimedReadsSuite`
- `readSnapshot(reads, deadline)` reads several objects (`SnapshotRead`: `Data`, `KeyValue`, `Keys`, `KeyRange`,
  `Metadata`, each object named once) and returns their committed states at one moment (`SnapshotResult`, typed per
  request, with the pass count): if a returned object reflects a transaction, so does every returned object it wrote,
  even one a later transaction overwrote. Read-only and client-side: writers pay nothing. Two passes when nothing
  changes; like `settledReader` it waits out lock holders, and objects that never stop changing never settle. Untimed
  unless given a deadline: then `ReadTimeout` or `SnapshotNotStable`. Any read error (an `InvalidObject` for an object
  deleted while it runs) fails the whole read. Mechanism: `internal/CLAUDE.md` "Snapshot reads"
- Slow-operation reports: `SimpleAspenClient`/`BaseAspenClient` take a trailing `slowOps: SlowOpPolicy` (default
  `SlowOpPolicy.Default`: 1 s threshold; `Disabled` turns every report off), exposed as `ReadDriverClient.slowOps`. The
  cmdline sessions pass `GlobalOptions.slowOps` (`--slow-op-threshold`, `--no-slow-op-reports`). Lines and use:
  `docs/diagnosing-slow-operations.md`; mechanism: `internal/CLAUDE.md`

### Name registries
- `client.registries.Registry` (name-to-id maps such as pool, pool-group, group and device-set names, each a TKVL).
  `get` confirms a miss with a settled read (`settledReader` through `KVObjectRootManager.readWith`): an ordinary read
  can miss a registration that committed but no store has applied, as when the registering process learned the commit
  from the votes and exited before the leader resolved it, and another process looks the name up at once (seen with
  `aspen create-pool` followed by a lookup). A hit costs nothing more; a true miss waits out the lock holders of the
  node its first replies showed. `scan` (all lists of pools, pool groups, hosts, allocation groups and device sets)
  always reads settled, as it cannot tell a miss
- `prepareUnregister` (`AspenClient.prepareUnregisterId`) removes a name inside the caller's transaction, only while it
  holds the expected value: a settled read decides, and the delete (through the ordinary tree) requires the revision
  read, which is the pin. There is no non-transactional form

### Durable services
- `prepareRegisterDurableService` / `prepareUnregisterDurableService` stage a DurableService's registration (its state
  object, in the bootstrap pool, and its services tree entry) or removal into the caller's transaction;
  `SimpleDurableServiceExecutor.registerService` / `unregisterService` use them too. Commit and retry are the caller's.
  Both pin: registration by the tree node's revision (`prepareSetPinned`, so a replay after an unregistration adds
  nothing), removal by the entry's revision as read, so a lease renewal or claim before the commit aborts it. Any
  failure of either aborts the transaction, as the state object's allocation or part of a join may be staged
- One service per transaction: two could update one tree node twice. A transaction attachment marks the one that is
  staged, and a second fails with `MultipleDurableServices`, which the retry strategy never retries. A call that stages
  nothing, or fails, frees the mark
- A registered id fails registration with `KeyAlreadyExists`. An unregistration yields whether it staged a removal: an
  unknown id is no failure, but stages nothing and pins nothing. That, and a None from `getDurableServiceState`, is
  confirmed with a settled read, as in the name registries. The owning host stops a removed service at its next scan
- A state object proven deleted does not stop an unregistration. A settled read then finds the entry gone (another
  unregistration committed), or still naming that object, and the entry is removed alone. Nothing leaks: the object is
  gone. An entry that cannot be decoded fails with `CorruptServiceEntry` and is kept, as removing it would leak the
  state object it names. `unregisterService` retries only collisions, so it fails then too
- The usage example is `docs/UsageGuide.md` "Durable Services", kept compiling by `examples/DurableServiceExampleSuite`
- `sendServiceMessage` is best-effort and caches the host of a claimed service for 5 s per client (`serviceHosts` in
  `BaseAspenClient`), so frequent messages do not load the services tree. For up to 5 s after a service moves, messages
  may go to its old host and be lost, so services also poll. `getServiceHost` is not cached

### Gossip
- `sendGossip(messageType, data)` and `registerGossipListener(GossipListener)`: small (8 KiB) best-effort messages to
  every other client, clients inside hosts included. They can be lost, repeated, late or reordered, so they may only
  make things faster; a cache invalidated by gossip also needs an expiry time. Every message reaches every host and
  client, so use it for rare events only. User rules: `docs/UsageGuide.md` "Gossip", kept compiling by `examples/GossipSuite`

### Client-to-client messages
- `sendClientMessage(endpoint, messageType, data)` and `registerClientMessageListener`: small (8 KiB) best-effort
  messages directly to one listening client. A client listens when created with a `ClientListenConfig`, and its
  `clientEndpoint` (address, certificate UUID and per-process `ClientId`) is a value applications store themselves:
  there is no directory of clients. `ClientMessageDispatcher` drops messages past 1024 waiting ones. User rules:
  `docs/UsageGuide.md` "Client-to-Client Messages", kept compiling by `examples/ClientMessageSuite`

### System event log
- `logSystemEvent`, `prepareSystemEventLogEntry(ies)` (inside the caller's transaction), `readSystemEvents(from, to,
  limit, timeout)` (one deadline for the whole read, default 60 s, failing `SystemEventLogReadTimeout`),
  `decodeSystemEvent`, observer add/remove/list and `setSystemLogAllocator` are thin wrappers over
  `common.eventlog.SystemEventLog` / `EventLogReader`. Reads may return duplicates and never omit; observers are
  best-effort; an event too large for the log allocator is replaced by a `DroppedEvent`. Details: `common/eventlog/DESIGN.md`

### IDA data operations
- RandomAccessReedSolomon lays data out in rows of `k * cellSize` bytes with an 8-byte length trailer, so
  DataObjects in such pools support efficient appends (`Transaction.append` with an `AppendPosition`) and
  byte-range/tail reads (`readRange`, `readAppendPosition`, `readRanges`), all served by a single `ByteRanges`
  read request (ranges plus an optional tail). `readRanges` and `readRangedWriteState` therefore read one
  consistent revision. They also support ranged writes
  (`Transaction.rangedWrites`): the caller supplies a `RangedWriteState` (from `RangedWriteState.fromObject` or
  `ObjectReader.readRangedWriteState`) and stores receive only sparse XOR deltas of the changed bytes
- Replication supports all of them too. Classic ReedSolomon does not: those operations fail with
  `RangeReadNotSupported` / `AppendNotSupported` / `RangeWriteNotSupported`
- Store side of the deltas (`EncodedAppendDelta`): see `server/store/CLAUDE.md`
- Every IDA's width is at most `IDA.MaxWidth` (127): pool indices are signed Bytes (`StoreId.poolIndex`), the
  serialized IDA type stores width and thresholds as signed bytes, and the repair scans take a store's tree entries
  as the key range `[poolIndex, poolIndex + 1)`. Each IDA's constructor refuses a wider pool

### Transaction outcomes
- A commit fails with `TransactionAborted` (final: it did not and will not commit) or, past the transaction horizon
  (`common.transaction.TransactionHorizon`, 20 s from `startTimestamp`), `TransactionOutcomeUnknown`: it may have
  committed or aborted and the client can no longer find out. The two are siblings, not subtypes. Unknown records
  nothing in the client's status cache
- Retry is the default for both: `StopRetrying.unlessCollision` retries aborted and unknown. An Unknown may have
  committed, so a retry re-runs `prepare` against what that attempt wrote. **A retry closure must recognize its own
  committed attempt** rather than redo the work or fail on it (paxos-transactions 10.11): use
  `StopRetrying.collisionRetry()` and, only when `mayHaveCommitted`, accept this call's own post-state (identified by
  an id or key chosen outside the closure) as success, staging nothing so the empty transaction succeeds. Post-commit
  announcements made from `tx.result` must then be made by the attempt that finds the work done, since the committed
  attempt's `tx.result` failed with Unknown. Creates go through `BaseAspenClient.runIdempotentCreate`; durable task
  enrollments that a caller's own guards would not stop pass a fixed `taskId` to `prepareSystemDurableTask`
- `SimpleTaskExecutor.allocateTask` uses one key per allocation, so a retry after an Unknown returns the committed
  attempt's task object. Its allocations run one at a time per executor, so they do not collide on the executor
  object's cached revision. amoebadisk's `DiskCatalog.deleteContents` maps unknown to `Fenced`.
  `SimpleTaskExecutor.prepareTask` re-reads the task object (settled) when its transaction fails, and runs the task if
  the object holds the one that transaction enrolled. If the object is free but has a newer revision, another process's
  executor uses it, and this one drops it
- Processes that share an executor object (AmoebaFS servers) call `SimpleTaskExecutor.takeOverTasksEvery`: an executor
  runs a task it finds with the same enrollment at two looks in a row and does not run itself, since its process most
  likely died. So every task type enrolled there must allow two processes to run one task (`TaskEnrollment`). AmoebaFS
  does not use system tasks for this: they take about twice the transactions per delete, all in one cluster-wide tree

## Write holds (client side)
`AspenClient.openWriteHold(pointer, exempt, limit, openWait, drainExcluding)` (`private[aspen]`) returns a `WriteHold`
backed by `internal/WriteHoldSession`: it sends `OpenWriteHold` to every store of the pool's IDA (the IDA is resolved
first, as pointers do not carry it), resends every 100 ms to stores that have not answered (opens, and the admit once
asked) until released. `opened` completes once every store answered, or at `openWait` with a write threshold (fails
with fewer); `admit` completes at a write threshold of drains from stores other than `drainExcluding`, and a late
open reply admits its writers too. Callers bound the drain and always `release()` (which never throws). `newRepairTransaction(id)` / `newTransactionWithId(id)` build a transaction under a caller-chosen id (a
hold's exempt set names it before the transaction exists).

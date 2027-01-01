### Messaging & Serialization
- Google ProtocolBuffers is used for serializstion/deserialization of both network messages and arbitrary data 
  structures
- Currently, all of Aspen's encoding and decoding is done within the Codec class and a single codec.proto file.
  Applications encode their own data: AmoebaFS, for one, has its own proto file in its repository
- A common pattern and naming scheme is used for all encode/decode functions
- The common.network.Message module defines all network messages
- `ReadError` (`ObjectReadError` in codec.proto) includes `AllocationPending`: a store's answer to a client read of
  an object whose allocation it voted to commit but has not applied yet
- Messages are sent between logical entities e.g. Clients and DataStores or DataStores to other DataStores.
- `CurrentAllocationsRequest`/`CurrentAllocationsReply` (client request/response): a store's list of the
  allocations in its pool held by transactions it has not seen finalized or abort (`PendingAllocation`). A rebuild
  asks its peers through `AspenClient.currentAllocations` (`client/internal/CurrentAllocationsQuery`), which resends to
  silent stores until enough answer (rebuild-process 5.3). The reply also carries `HeldVote`s: transactions whose
  commit vote may still count, and (`committed`) ones known committed and not finalized (`Frontend.heldVotes`)
- `OpenWriteHold`/`WriteHoldOpened`, `AdmitWrites`/`WritesDrained`, `ReleaseWriteHold` (client requests and
  responses): the write hold a repairer asks an object's stores for (repair-process 8.4). `OpenWriteHold` carries the
  hold id, object id, exempt transaction ids and `limitMillis`; `WriteHoldOpened` the store's in-flight writers;
  `AdmitWrites` the admitted ids. Logically addressed to the DataStore: `StoreRouter` routes the requests to the
  store's executor (`Frontend.receiveOpenWriteHold`, `receiveAdmitWrites`, `receiveReleaseWriteHold`), and an unknown
  store answers nothing. Encoded
  in `Codec`/`codec.proto` and the QUIC message codec like the other client messages. Handling: `server/store/CLAUDE.md`
  (Write holds) and `client/internal/CLAUDE.md` (write-hold sessions)
- `TransactionVote` (client response): a store's durable vote (`TransactionDisposition`) on a transaction, sent to
  the originating client. `stale` marks an abort vote whose requirements failed only against committed state
  (`RequirementError.stale`), which makes the client's `AbortCause`. `TransactionManager.receive(vote)` hands it to the registered driver and keeps the driver
- `ClientGossip` is the one `Gossip` message applications send (`AspenClient.sendGossip`); the others are hosts'
  announcements. It reaches the client through `MessageHandler.onClientGossipReceived`, on hosts too, and is never
  retransmitted by `GossipRetransmitter`
- `StoreArrived` goes to hosts only (`MessageHandler.onStoreArrived`), never to clients, and not to its own sender. It is
  a hint for where to send an `ArrivedStoreStatusRequest`; nothing else is routed by it
- `ClientMessage` goes directly from one client to another that listens (`AspenClient.sendClientMessage`), never through
  a host. It reaches the client through `MessageHandler.onClientMessageReceived`. It names the intended `ClientId`, so a
  process that took over an address drops its predecessor's messages
- `DeliverSystemTaskMessage` (host message) carries an `AspenClient.sendSystemTaskMessage` message from the
  `SystemTaskExecutorService` to the host it assigned the task to, whose `SystemTaskRunner` hands it to the task if that
  mixes in `compute.DurableTaskMessageReceiver`. The sender reaches the service with a `ServiceMessage`. Best-effort: it
  is dropped wherever the task is not known
- `StoreSweptQuery` (host message) / `StoreSweptReply` (host response, the only kind): whether a host has completed a
  repair sweep of a store. The client call is the `private[aspen]` `AspenClient.isStoreSwept`: best-effort, never
  retransmitted, never fails, and no answer within `BaseAspenClient.StoreSweptTimeout` (5 s) is a no. A host sends the
  reply with `server.network.Messenger.sendHostResponse`; it reaches `MessageHandler.onHostResponseReceived`. QUIC
  records the asker's route from the query, as for a `ClientRequest`, so an asker that has sent the host nothing else
  still gets the reply. The answer comes from `RepairService.isSwept` (`server/repair/CLAUDE.md`)
- Low-level networking dealing with things like network endpoints, transport protocols, and the like are mostly 
  handled by the networking plugin.
- The Network Layer is pluggable via `common.network.NetworkPlugin`. QUIC is the only plugin
  (`implementations/quic/CLAUDE.md`)

### Network cache and snapshots
- A pluggable `NetworkCache` persists store->host and host->endpoint mappings, scoped to the system id.
  - `NoCache` for the CLI; RocksDB for hosts (`<host-root>/cache/network`) and `amoebafs --network-cache-dir`
  - MetadataManager seeds from it at startup, trusts entries immediately, and writes every change back
- `NetworkCachingService` (`snapshot/`) writes a daily snapshot of every host endpoint and store->host mapping.
  `NetworkSnapshotReader` applies it at startup when the cache was empty (always for `NoCache`) and otherwise at a
  random slot each day. Newer entries replace held ones; entries absent from it and older than its scan start by more
  than a 10 minute drop margin are dropped.

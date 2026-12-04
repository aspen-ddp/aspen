# Client Gossip

Date: 2026-12-03

## Intent

Let Aspen clients send small typed messages to each other over the gossip system the hosts already run. The first user
is AmoebaFS, for best-effort cache invalidation: changing a directory's allocator tells running AmoebaFS clients to
drop the allocator UUIDs they cached.

## Goals

- A client registers a listener for a set of message types, and any client can send a message of any type.
- Only hosts run the gossip protocol. Clients send and receive through their relay hosts, as they already receive
  host online/offline events.
- The delivery semantics are documented where users will read them.

## Non-goals

- Frequent messages (decided). Usage is rare events. There is no relay-side filtering by type, rate limiting or batching:
  every message reaches every host and every client. Filtering can be added later without changing the API.
- Delivery guarantees, ordering, or replay to clients that were not connected.
- The periodic re-sends of `GossipRetransmitter`, which remain for the hosts' own messages.
- The AmoebaFS allocator cache and its commands, which are a later Todo item.

## Anti-goals

- Anything whose correctness depends on a message arriving. Gossip may only make things faster.
- Blocking or breaking host membership or the network threads with a slow or throwing listener.

## Approaches

How a client's message enters the host cluster:

- **A. Send to one relay.** Least traffic, but silently lost if that relay has died and is not yet reported offline.
- **B. Send to all relays, no filtering of repeats.** Survives a dead relay and adds no state. A listener runs up to
  `relayCount`² (9) times per message.
- **C. Send to all relays, and clients filter repeats by message ID. Picked.** As reliable as B, and a listener
  normally runs once. Costs an ID per message and a small cache per client. Listeners must still tolerate
  duplicates, since the cache forgets.

## API

In `org.aspen_ddp.aspen.client`:

```scala
trait GossipListener:
  val messageTypes: Set[UUID]
  def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit

// on AspenClient
def registerGossipListener(listener: GossipListener): Unit
def sendGossip(messageType: UUID, data: Array[Byte]): Unit
```

- `sendGossip` never blocks on the network and reports no delivery failure. It throws `IllegalArgumentException` when
  `data` exceeds 8 KiB (enough for a maximum-length Linux path).
- Listeners run on the client's `ExecutionContext`, never on a network or membership thread, in no guaranteed order
  and possibly concurrently. An exception is logged and affects no other listener.
- `messageTypes` is read once, at registration. There is no unregister: a listener lives as long as its client.
- A sender does not normally hear its own message: its ID goes into the sender's repeat filter before it is sent. A
  sender therefore applies the change to its own state directly.

## Message flow

A new `Gossip` subtype, `ClientGossip(messageId: UUID, messageType: UUID, data: Array[Byte])`, is used on every hop.

1. **Client sends.** The client picks a random `messageId`, records it in its filter, and hands the message to its
   `Messenger`, which sends it to every current relay. The send must happen on the caller's thread, not be queued
   on an event loop, so that `awaitPendingMessagesSent` covers it. A CLI command that sends gossip and exits relies
   on this. If the client has no relays (`relayCount` 0, or none chosen yet), it sends to up to 3 known hosts.
2. **Relay accepts.** A host receiving `ClientGossip` directly from a connection treats it as a submission: it
   spreads it through membership, forwards it to its own subscribers, and gives it to its own client. It drops
   messages over the size limit. Other gossip arriving directly at a host is still ignored.
3. **Other hosts** receive it through membership, forward it to their subscribers and give it to their own client.
   They never re-broadcast it.
4. **Client receives.** The client drops a message whose ID its filter holds, and otherwise records the ID and runs
   the listeners registered for its type. Checking and recording is one atomic step, as copies arrive on several
   threads.

Clients inside hosts use the same API. Their sends skip the relays and start at step 2 on the local host.

The filter is a Scaffeine cache of message IDs, bounded by size and expiring after a few minutes: far longer than a
message takes to spread.

## Documentation

Scaladoc on `GossipListener` and both client methods, and a "Gossip" section in `UsageGuide.md`, covering:

- Messages can be lost, duplicated, delayed and reordered, and the sender is never told.
- A client misses whatever is sent while it is disconnected or before its first relay subscription, with no replay.
  Cached data therefore also needs an expiry time.
- Handlers must be idempotent. Prefer "re-read this" messages to ones that carry new values, so that a late or
  reordered message cannot install old state.
- Send after the transaction commits, never before.
- Every message costs traffic to every host and client, so use it for rare events and keep messages small.
- Any client with credentials for the system can send any type. Treat `data` as untrusted input.
- Choose one fixed random UUID per message type.
- A short-lived process must drain the network (`awaitPendingMessagesSent`) before it exits.

The client and network module `CLAUDE.md` files get a short entry each.

## Testing

Over real in-process QUIC hosts and clients with `GossipConfig.ForTests`, waiting on events:

- A message sent by one client reaches a listener on another client and on a client inside a host, and a message
  sent by a host's client reaches clients.
- It still arrives when one of the sender's relays is dead.
- A message sent just before `awaitPendingMessagesSent` and `shutdown` arrives.

Without a network:

- Repeats run a listener once, and the sender's own message runs none.
- Only listeners for the message's type run, and one that throws does not stop the others.
- Oversized data is refused by the client, and by a host that receives it directly.
- Codec round trip.

## Left to the builder

- How `QuicNet` hands a received message to its client, and the names of the internal methods.
- The filter's exact size and expiry.
- How `TestNetwork` supports the new calls.

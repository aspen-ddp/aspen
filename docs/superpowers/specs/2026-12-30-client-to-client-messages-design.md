# Client-to-Client Messages

Date: 2026-12-30

## Intent

Let one Aspen client send a small message directly to another. Long-lived clients, such as S3 gateways and event stream
services, learn of each other's changes by polling state in Aspen. A direct nudge lets a client pick up a change at once
instead of at its next poll.

Client gossip (`archive/2026-12-03-client-gossip-design.md`) already carries messages between clients, but each one
reaches every host and every client, so it is for rare events. This is for frequent messages to known peers.

## Goals

- A client may opt in to listening on a UDP port. Any client can then send it messages directly, including the clients
  inside hosts.
- A listening client's address is a value, `ClientEndpoint`, which applications store in their own objects.
- The delivery semantics are documented where users will read them.

## Non-goals

- A system-wide directory of clients (option A below). It can be added on top later.
- Delivery guarantees, acknowledgements, ordering, or replies. An application that wants an answer puts its own endpoint
  in the message data.
- Combining bursts of messages. Applications do that, since they know what can be combined.
- Relaying for clients that cannot reach each other. Peers need a direct network path.
- Receiving on a host's internal client. `ServiceMessage` already reaches services inside hosts.
- Changes to amoebas3 or any other application, including their command line options.

## Anti-goals

- Anything whose correctness depends on a message arriving. Polling remains the guarantee.
- Weakening a client that listens: its port must not become a way to forge store responses, and a
  busy sender or slow listener must not grow its heap without limit.
- Any new cost for clients that do not listen or send.

## Approaches

Where a client's address lives:

- **A. System directory.** A tree of `PersistentClient` entries under the Radicle, maintained by Aspen. Applications
  address peers by UUID. It adds a lease protocol, a lookup cache and steady renewal writes to system metadata, and
  applications still need their own record of which clients to nudge.
- **B. Endpoints as values. Picked.** Applications store endpoints where they already track their peers, as they embed
  ObjectPointers. No system metadata and no leases, but each application publishes and refreshes its own endpoints.
- Not pursued: more use of gossip, or topics on it. Every message would still reach every host.

## API

In `client`:

```scala
/** Where a listening client can be reached. Valid for the life of that client's process */
final case class ClientEndpoint(clientId: ClientId, certificateId: UUID, address: String, port: Int):
  def toArray: Array[Byte]

object ClientEndpoint:
  def fromArray(bytes: Array[Byte]): ClientEndpoint

trait ClientMessageListener:
  val messageTypes: Set[UUID]
  def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit

// on AspenClient
def clientEndpoint: Option[ClientEndpoint]   // None when this client does not listen
def registerClientMessageListener(listener: ClientMessageListener): Unit
def sendClientMessage(to: ClientEndpoint, messageType: UUID, data: Array[Byte]): Unit
```

Listening is chosen when the client is created, by a new optional argument of `ClientSession.createAspenClient`:

```scala
final case class ClientListenConfig(advertisedAddress: String, port: Int, advertisedPort: Option[Int] = None)
```

- `advertisedAddress` is an IP address or host name that peers can reach. It is always configured, never guessed, since
  containers and NAT make guessing unreliable. `advertisedPort` defaults to `port`, and differs under port mapping.
- The client listens on all interfaces, as hosts do. A port already in use fails client creation.
- `sendClientMessage` never blocks on the network and reports no delivery failure. It throws `IllegalArgumentException`
  when `data` exceeds 8 KiB. Sending does not require listening.
- A message to the client's own endpoint is dropped silently, so an application may send to its whole peer list. As with
  gossip, a sender applies the change to its own state directly.
- Listeners follow the `GossipListener` rules: they run on the client's `ExecutionContext`, never on a network thread,
  possibly concurrently and in no guaranteed order. Exceptions are logged and affect no other listener. There is no
  unregister.

## Identity

- `clientId` is random per process (`QuicNet` generates it), so it names one run of one client. A restarted client has a
  new endpoint and must publish it again.
- `certificateId` is the UUID in the client's certificate. Several processes may share a certificate.
- The sender checks the peer's certificate against `certificateId` before anything is sent, as `connect` does for hosts.
- Each message carries the intended `ClientId`, and the receiver drops one that is not its own. This catches an address
  and certificate reused by another process. No reply is sent.
- Certificates need no change: clients and hosts are verified the same way today.

## Message flow

A new message, `ClientMessage(toClient: ClientId, messageType: UUID, data: Array[Byte])`, encoded in `Codec`,
`codec.proto` and `QuicMessageCodec` like the others.

1. The sender finds or dials the outbound connection for the endpoint. At most one connection, or one dial, exists per
   endpoint. Messages sent during the handshake wait in the connection's existing bounded queue.
2. Sends run on the caller's thread and use the existing streams and send budget. `awaitPendingMessagesSent` and
   `shutdown` cover these connections.
3. The receiver checks `toClient` and the size, then runs the listeners registered for the type.
4. At most 1024 received messages (so at most 8 MiB of data) may be waiting for or running in listeners, over the whole
   client. Further ones are dropped, with a rate-limited warning, until some finish. The `ExecutionContext`'s own queue is
   unbounded, so without this a slow listener would fill the heap. One noisy peer can crowd out others, which is
   acceptable for messages that may be lost anyway.

Connection life:

- Peer connections send no keepalives. An unused one closes at the idle timeout (30 s by default) and the next send
  dials again. Its map entry goes when it closes, so endpoints of dead clients leave nothing behind.
- A failed handshake drops the messages waiting on it. The next send dials again.
- An unreachable peer is an ordinary event, not a fault. Its failures and drops are logged at debug, not warn.

## Safety of the listening port

- A connection accepted on a client's listening port may deliver only `ClientMessage`. Any other message closes the
  connection. Without this, a peer could forge a `ClientResponse`.
- The same holds in the other direction: an outbound connection to a peer client delivers nothing to the sender. A
  message arriving on one closes it.
- Peer connections refuse a frame larger than an 8 KiB message needs before allocating memory for it. The stream decoder
  has no such limit today, since it trusts hosts.
- A host drops a `ClientMessage` it receives.
- Any client with credentials for the system can connect and send any type. Applications must treat `data` as
  untrusted input. This is the same trust as gossip.
- There is no limit on the number of connections, and no special stream or window settings. Holders of credentials are
  trusted not to be hostile, as they are by hosts. The limits here guard against bugs and overload.

## Documentation

- Scaladoc on the new public types and methods.
- A "Client-to-client messages" section in `docs/UsageGuide.md`, with an example kept compiling by a suite under
  `examples/`, as gossip has. It covers: when to use this rather than gossip; that messages can be lost, delayed and
  reordered; keeping a poll as the guarantee; sending only after the transaction commits; preferring "re-read this" to
  carrying values; publishing the endpoint again at every start; combining bursts; and that peers need an open UDP path.
- `client/CLAUDE.md`, `common/network/CLAUDE.md` and the QUIC plugin's `CLAUDE.md` get short entries.

## Testing

Over real in-process QUIC clients, waiting on events:

- A message reaches a listening client from a client that listens, from one that does not, and from a host's client.
- After an idle close, the next send arrives.
- After the receiver restarts on the same port, a message to its new endpoint arrives and one to the old is dropped.
- An endpoint with the wrong `certificateId` delivers nothing.
- A forged `ClientResponse` is not delivered, sent either to a listening port or back over an outbound peer connection.
- An oversized frame is refused.
- With listeners blocked, messages over the waiting limit are dropped, and delivery resumes once they are released.
- Sending to an unreachable endpoint neither blocks nor throws, and leaves no connection behind.
- A message sent just before `awaitPendingMessagesSent` and `shutdown` arrives.
- A port in use fails client creation, and leaves no threads or channels behind.

Without a network: listeners run only for their types, one that throws does not stop the others, oversized data is
refused, a message to oneself is dropped, and `ClientMessage` and `ClientEndpoint` round trip.

`AspenClient`, `ClientSession` and the test fixtures change, so `sbt publishLocal` here and `sbt test` in amoebafs and
amoebadisk must pass.

## Left to the builder

- How `QuicNet` marks a connection as belonging to a peer client, and how the dial code is shared with host entries.
- How the endpoint and the listen configuration pass through `NetworkPlugin`, `Messenger` and `MessageHandler`.
- Whether the listener registry shares code with `GossipDispatcher`. Repeats need no filter here.
- How tests get a free port, and how `TestNetwork` supports the new calls.

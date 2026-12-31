# Client-to-Client Messages Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Any Aspen client can send small best-effort messages straight to a client that opted in to listening.

**Architecture:** `QuicNet` in client mode optionally binds a server port and keeps outbound connections keyed by `ClientEndpoint`. A new `ClientMessage` travels on the existing streams. A bounded dispatcher runs the application's listeners.

**Tech Stack:** Scala 3, Netty 4.2 QUIC, protobuf, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-30-client-to-client-messages-design.md`

**Execution:** I recommend **native** (I implement it all here, then one fresh reviewer checks the whole change), because the four tasks build closely on each other's interfaces. The alternative is a fresh subagent and review per task.

## Global Constraints

- `data` is at most 8 KiB (8192 bytes). At most 1024 received messages may wait or run per client.
- Sending never blocks on the network and never reports delivery failure.
- No new cost for clients that neither listen nor send. No system metadata, leases, keepalives or connection cap.
- Peer failures and drops log at debug. Only the receiver's waiting-limit drop warns, rate-limited (`LogRateLimit`, 10 s).
- Commit directly on `main`. Tests wait on events, never on fixed sleeps. Lines are at most 120 characters.
- Paths: `M` = `src/main/scala/io/github/aspen_ddp/aspen`, `T` = `src/test/scala/io/github/aspen_ddp/aspen`, `Q` = `common/network/implementations/quic`.

## Review Focus

- Corrupt stored endpoint bytes: `fromArray` throws `IllegalArgumentException`, not a protobuf error (Task 1).
- Blank address, or a port outside 1-65535: refused when the value is built (Task 1).
- Many threads sending first to one endpoint: one dial, and every message arrives (Task 3).
- A host name that does not resolve: the caller neither blocks nor throws (Task 3).
- A peer that crashes without closing: sends stay harmless and its connection is forgotten (Task 3).

---

### Task 1: Values, wire message and codecs

**Files:**
- Create: `M/client/ClientEndpoint.scala`, `M/client/ClientListenConfig.scala`, `T/client/ClientEndpointSuite.scala`
- Modify: `src/main/protobuf/codec.proto`, `M/common/network/{Message,Codec}.scala`, `M/Q/QuicMessageCodec.scala`
- Test: `T/common/network/CodecRoundTripSuite.scala`, `T/Q/QuicMessageCodecSuite.scala`

**Interfaces, produces:**
- `ClientEndpoint(clientId: ClientId, certificateId: UUID, address: String, port: Int)`, `toArray: Array[Byte]`, `ClientEndpoint.fromArray(bytes: Array[Byte]): ClientEndpoint`
- `ClientListenConfig(advertisedAddress: String, port: Int, advertisedPort: Option[Int] = None)`
- `ClientMessage(toClient: ClientId, messageType: UUID, data: Array[Byte]) extends Message`, with array equality as `ClientGossip` has, and `ClientMessage.MaxDataSize = 8 * 1024`

- [ ] Write failing tests: `ClientMessage` round trips through both codecs at 0, 1 and 8192 bytes; `ClientEndpoint` round trips with an IPv4 address, an IPv6 address and a host name; `fromArray` of empty, truncated and random bytes throws `IllegalArgumentException`; blank addresses and ports 0, -1 and 65536 throw it in both case classes.
- [ ] Run `sbt 'testOnly *ClientEndpointSuite *CodecRoundTripSuite *QuicMessageCodecSuite'`. Expect compile failure.
- [ ] Implement. Proto messages `ClientMessage` and `ClientEndpoint`; `client_message` takes the next free number (45) in `Message.oneof`. `require` checks go in the constructors.
- [ ] Rerun; expect PASS. Commit "Client messages: endpoint, message and codecs".

### Task 2: Client API and bounded dispatch

**Files:**
- Create: `M/client/ClientMessageListener.scala`, `M/client/internal/ClientMessageDispatcher.scala`, `T/client/internal/ClientMessageDispatcherSuite.scala`
- Modify: `M/client/AspenClient.scala`, `M/client/internal/BaseAspenClient.scala`, `M/client/internal/network/Messenger.scala`, `M/common/network/MessageHandler.scala`, `M/cmdline/ClientSession.scala` (`NetworkBridge`), `T/TestNetwork.scala`

**Interfaces, consumes:** Task 1's types. **Produces:**
- `trait ClientMessageListener`: `val messageTypes: Set[UUID]`, `def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit`
- `AspenClient`: `clientEndpoint: Option[ClientEndpoint]`, `registerClientMessageListener(listener)`, `sendClientMessage(to: ClientEndpoint, messageType: UUID, data: Array[Byte]): Unit`, `receiveClientMessage(msg: ClientMessage): Unit`
- `Messenger` defaults: `clientEndpoint = None`, `sendClientMessage(to: ClientEndpoint, msg: ClientMessage): Unit = ()`
- `MessageHandler.onClientMessageReceived(msg: ClientMessage): Unit = ()`, which `NetworkBridge` forwards to the client
- `ClientMessageDispatcher(ec: ExecutionContext, maxWaiting: Int = 1024)` with `register` and `receive`
- `TestNetwork.takeCapturedClientMessages(): List[(ClientEndpoint, ClientMessage)]`

- [ ] Write failing tests, modelled on `GossipDispatcherSuite`:
  - only listeners for the type run, each with its own copy of the data, and one that throws does not stop the others
  - with a queueing context, 1025 messages run 1024 listeners; after they finish, the next message runs
  - a message with two listeners counts once, and is released when both finish; a rejecting executor releases it too
  - 8192 bytes are sent and 8193 throw `IllegalArgumentException`; changing the array after sending changes nothing
  - a message whose `to.clientId` is the client's own never reaches the messenger
  - a message pushed through `NetworkBridge` reaches the listener
- [ ] Run `sbt 'testOnly *ClientMessageDispatcherSuite'`. Expect compile failure.
- [ ] Implement. Count waiting messages with an `AtomicInteger`. Do not share code with `GossipDispatcher`: only the listener map is common.
- [ ] Run it with `*GossipDispatcherSuite`; expect PASS. Commit "Client messages: client API and bounded listeners".

### Task 3: QUIC transport

**Files:**
- Create: `T/Q/QuicNetClientMessageSuite.scala`
- Modify: `M/Q/QuicNet.scala`, `M/Q/QuicConnection.scala`, `M/Q/StreamFrameDecoder.scala`, `T/Q/QuicNetFixture.scala`
- Test: `T/Q/StreamFrameDecoderSuite.scala`

**Interfaces, consumes:** Tasks 1 and 2. **Produces:**
- `QuicNet(..., clientListen: Option[ClientListenConfig] = None)` as the last parameter; `require` that it is not combined with `ohost`
- `StreamFrameDecoder(..., maxFrameBytes: Long = Long.MaxValue)`, checked on the frame length before anything is allocated for the frame
- `QuicConnection(..., peerClient: Boolean = false)`: marks a client-to-client connection, and logs its drops at debug
- Test accessor `peerConnectionsForTests: Int`; fixture `client(..., listen: Option[ClientListenConfig] = None)` and a `clientMessages` queue on `RecordingHandler`

**Decisions:**
- Bind the port in client mode with the existing `probeDataPort`, server codec and `initOrAbort`. Every inbound connection there is `peerClient`.
- `certificateId` comes from `CertificateVerifier.extractId(tls.certificate)`; fail construction if it is absent.
- Outbound: `ConcurrentHashMap[ClientEndpoint, QuicConnection]`. Whoever installs the connection dials it. Closing removes it with `remove(key, conn)`. Never call `startKeepalive`.
- `startDial`, `dial` and `connect` take a small target value (address, port, certificate UUID, action on a wrong certificate) instead of `QuicHostEntry`. Host behaviour does not change.
- On a `peerClient` connection the frame limit is `MaxDataSize + 1024`, and a protocol error closes the connection.
- In `dispatch`, before anything else: an inbound peer connection accepts only `ClientMessage`; an outbound one accepts nothing. Anything else closes it. A host drops `ClientMessage`.
- The receiver drops a message with another `toClient` or with oversized data, at debug.

- [ ] Write a failing decoder test: a frame one byte over `maxFrameBytes` fails without calling `allocSection`; one at the limit decodes.
- [ ] Write failing network tests:
  - messages arrive from a listening client, a non-listening client and a host's client messenger, at 1 and 8192 bytes
  - `advertisedAddress` and `advertisedPort` appear in `clientEndpoint`, which is None without listening
  - after an idle close (`peerConnectionsForTests` reaches 0) the next send arrives
  - after a restart on the same port and certificate, the new endpoint hears its message and the old endpoint's is not delivered
  - a wrong `certificateId` delivers nothing
  - a forged `ClientResponse` to the listening port, and one sent back over an outbound peer connection, reach no handler and close the connection (use `QuicTestPeer`)
  - an oversized frame closes the connection; a `ClientMessage` sent to a host reaches no handler
  - 16 threads making the first send to one endpoint create one connection, and all 16 messages arrive
  - a dead port and an unresolvable name: the send returns, and `peerConnectionsForTests` returns to 0
  - after `crashForTests` on the receiver, sends do not throw and its connection is forgotten
  - a message sent just before `awaitPendingMessagesSent` and `shutdown` arrives
  - a port in use throws `BindException` and leaves no `aspen-quic` threads behind
- [ ] Run `sbt 'testOnly *QuicNetClientMessageSuite *StreamFrameDecoderSuite'`. Expect failure.
- [ ] Implement as decided above, then rerun; expect PASS.
- [ ] Run `sbt 'testOnly *quic*'`; expect PASS, showing host dialing is unchanged. Run the new suite 20 times under full CPU load; expect no failure.
- [ ] Commit "Client messages: QUIC transport".

### Task 4: Public entry point, documentation and applications

**Files:**
- Create: `T/examples/ClientMessageSuite.scala`
- Modify: `M/cmdline/ClientSession.scala`, `T/Q/QuicEndToEndSuite.scala`, `docs/UsageGuide.md`, `docs/Architecture.md`, and the `CLAUDE.md` of `M/client`, `M/common/network` and `M/Q`

**Interfaces, produces:** `ClientSession.createAspenClient(session, onetworkCacheDir, userTypeFactories, clientListen: Option[ClientListenConfig] = None)`

- [ ] Write a failing end-to-end test: a listening client stores its endpoint bytes in an Aspen object; a second client, and the client inside the host, read them back and each reach its listener.
- [ ] Pass `clientListen` through `createClientNetwork` to `QuicNet`. Run `sbt 'testOnly *QuicEndToEndSuite'`; expect PASS.
- [ ] Write the example suite: a nudge triggers an immediate poll, with the periodic poll as the guarantee. Reproduce it verbatim in a new UsageGuide section, "Client-to-client messages", covering every point under the spec's Documentation heading.
- [ ] Add Scaladoc, the three short `CLAUDE.md` entries, and one sentence beside gossip in `Architecture.md`.
- [ ] Run the full `sbt test` with a 100-second limit; expect PASS.
- [ ] Run `sbt publishLocal`, then `sbt test` in `../amoebafs` and `../amoebadisk`; expect PASS.
- [ ] Commit "Client messages: entry point and documentation".

## When work starts

- [ ] Before Task 1, copy this plan to `docs/superpowers/plans/2026-12-30-client-to-client-messages.md` and commit it.

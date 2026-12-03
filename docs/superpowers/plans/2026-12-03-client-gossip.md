# Client Gossip Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Any Aspen client can send small typed best-effort messages to all other clients through the hosts' gossip, and register listeners for them.

**Architecture:** A new `ClientGossip` message is used on every hop. A client sends it to all its relay hosts; a host receiving it directly spreads it through membership, forwards it to its subscribers and hands it to its own client. `GossipDispatcher`, owned by `BaseAspenClient`, filters repeats by message ID and runs listeners on the client's `ExecutionContext`.

**Tech Stack:** Scala 3, Protocol Buffers (scalapb), Netty QUIC, scalecube-cluster, Scaffeine, ScalaTest.

**Spec:** `docs/superpowers/specs/2026-12-03-client-gossip-design.md`

## Global Constraints

- `data` is at most 8 KiB (8192 bytes, inclusive). `sendGossip` throws `IllegalArgumentException` above that; a host drops an oversized direct submission.
- Only hosts run the gossip protocol. No type filtering at relays, rate limiting or batching, and no `GossipRetransmitter` re-sends for `ClientGossip`.
- Listeners never run on a network or membership thread.
- A sender does not normally hear its own message.
- `ClientGossip` is sent on the caller's thread, never queued on an event loop, so `awaitPendingMessagesSent` covers it.
- Scala 3 quiet syntax, indented if/then/else, lines up to 120 characters. Commit directly on `main`.
- Tests wait on events, never fixed sleeps. Run sbt from the repository root.
- End commit messages with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

- `data` of exactly 8192 bytes, or empty: accepted and delivered intact, across the membership hop too (Tasks 1 and 2).
- Copies of one message arriving on several threads at once: the listener runs once (Task 1).
- A listener that modifies its `data` array: other listeners still see the original bytes (Task 1).
- A CLI command that sends immediately after creating its client, before relays are chosen, then exits: delivered (Task 2).
- A message arriving after the client's executor was shut down: nothing is thrown into the network thread (Task 1).

## File Structure

Paths are under `src/main/scala/org/aspen_ddp/aspen/` (tests under `src/test/scala/org/aspen_ddp/aspen/`).

- Create `client/GossipListener.scala`: the public trait, with the delivery semantics in its Scaladoc.
- Create `client/internal/GossipDispatcher.scala`: listener registry, repeat filter, dispatch.
- Modify `common/network/Message.scala`, `Codec.scala`, `implementations/quic/QuicMessageCodec.scala`, `src/main/protobuf/codec.proto`: the message.
- Modify `common/network/MessageHandler.scala`, `cmdline/ClientSession.scala` (`NetworkBridge`): network to client.
- Modify `client/AspenClient.scala`, `client/internal/BaseAspenClient.scala`, `client/internal/network/Messenger.scala`: client to network.
- Modify `common/network/implementations/quic/QuicNet.scala`: sending, accepting, delivering.

---

### Task 1: The message, the client API and listener dispatch

**Files:**
- Create: `client/GossipListener.scala`, `client/internal/GossipDispatcher.scala`
- Modify: `src/main/protobuf/codec.proto`, `common/network/{Message,Codec,MessageHandler,StoreAvailabilityTracker}.scala`, `common/network/implementations/quic/{QuicMessageCodec,QuicNet}.scala`, `server/GossipRetransmitter.scala`, `client/AspenClient.scala`, `client/internal/BaseAspenClient.scala`, `client/internal/network/Messenger.scala`, `cmdline/ClientSession.scala`
- Test: create `client/internal/GossipDispatcherSuite.scala`; modify `common/network/CodecRoundTripSuite.scala`, `common/network/implementations/quic/{QuicMessageCodecSuite,QuicNetFixture}.scala`

**Interfaces:**
- Produces:
  - `final case class ClientGossip(messageId: UUID, messageType: UUID, data: Array[Byte]) extends Gossip`, and `object ClientGossip { val MaxDataSize: Int = 8 * 1024 }`
  - `trait GossipListener { val messageTypes: Set[UUID]; def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit }` in `org.aspen_ddp.aspen.client`
  - On `AspenClient`: `def registerGossipListener(listener: GossipListener): Unit`, `def sendGossip(messageType: UUID, data: Array[Byte]): Unit`, `private[aspen] def receiveClientGossip(msg: ClientGossip): Unit`
  - On the client `Messenger`: `def sendClientGossip(msg: ClientGossip): Unit = ()` (networks without gossip ignore it; `TestNetwork` keeps this default)
  - On `MessageHandler`: `def onClientGossipReceived(msg: ClientGossip): Unit` (abstract)
  - `class GossipDispatcher(ec: ExecutionContext)` with `register(l: GossipListener): Unit`, `recordSent(messageId: UUID): Unit`, `receive(msg: ClientGossip): Unit`
  - `RecordingHandler.clientGossip: LinkedBlockingQueue[Delivery[ClientGossip]]`, counted in `total`

- [ ] **Step 1: Write the failing codec tests**

`CodecRoundTripSuite`, beside "StoreOffline round trips":

```scala
test("ClientGossip round trips"):
  for size <- List(0, 1, ClientGossip.MaxDataSize) do
    val m = ClientGossip(UUID.randomUUID(), UUID.randomUUID(), Array.tabulate[Byte](size)(_.toByte))
    Codec.decodeGossip(Codec.encodeGossip(m)) shouldBe Right(m)
```

`QuicMessageCodecSuite`, "ClientGossip round trips through the QUIC codec": the same three sizes with `roundTrip(m) shouldBe m`.

- [ ] **Step 2: Write the failing dispatcher and client tests**

`GossipDispatcherSuite`. Use `ExecutionContext.parasitic` except where a test says otherwise. `Recorder(types)` is a `GossipListener` that appends `(messageType, data.toSeq)` to a concurrent queue. `SimpleAspenClientSuite.TestClient` is the client, with a `RecordingMessenger` subclass that also records `sendClientGossip`.

```scala
test("only listeners for the message's type run"):
  // a: Set(T1), b: Set(T1, T2), c: Set(T3); receive one T1 and one T2 message
  a.received shouldBe List(T1 -> data1); b.received shouldBe List(T1 -> data1, T2 -> data2); c.received shouldBe Nil

test("a repeated message runs a listener once, and the same data under a new id runs it again")
  // receive(m); receive(m); receive(m.copy(messageId = UUID.randomUUID()))
  r.received.size shouldBe 2

test("copies arriving at once on several threads run a listener once")
  // 8 threads released by one latch, each calling receive(m); joined
  r.received.size shouldBe 1

test("a throwing listener does not stop the others")
  // first registered listener throws
  noException should be thrownBy d.receive(m); second.received.size shouldBe 1

test("a listener that modifies its data does not affect the others")
  // first registered listener does data(0) = 99
  second.received.head._2 shouldBe original

test("listeners run on the given ExecutionContext")
  // an ExecutionContext that only queues its Runnables
  // after receive(m): r.received shouldBe Nil; after running the queue: r.received.size shouldBe 1

test("receiving after the executor was shut down throws nothing")
  // ExecutionContext.fromExecutorService over a shut-down single-thread executor
  noException should be thrownBy d.receive(m)

test("sendGossip hands the messenger one message, which the sender's own listeners do not hear")
  client.sendGossip(T1, data)
  val List(sent) = messenger.gossip
  (sent.messageType, sent.data.toSeq) shouldBe (T1, data.toSeq)
  client.receiveClientGossip(sent); r.received shouldBe Nil

test("sendGossip accepts 8192 bytes and refuses 8193")
  client.sendGossip(T1, new Array[Byte](8192))
  an[IllegalArgumentException] should be thrownBy client.sendGossip(T1, new Array[Byte](8193))
  messenger.gossip.size shouldBe 1

test("NetworkBridge hands gossip to its client")
  // bridge.oclient = Some(client); bridge.onClientGossipReceived(m)
  r.received.size shouldBe 1
```

- [ ] **Step 3: Run them to verify they fail**

Run: `sbt 'testOnly *GossipDispatcherSuite *CodecRoundTripSuite *QuicMessageCodecSuite'`
Expected: compilation fails, `ClientGossip` not found.

- [ ] **Step 4: Add the message and its encoding**

- `codec.proto`: `message ClientGossip { UUID messageId = 1; UUID messageType = 2; bytes data = 3; }`, and `ClientGossip client_gossip = 39;` in the `Message` oneof.
- `Message.scala`: define it with content-based `equals`/`hashCode`, as `ClusterTransportMessage` has for its array. Its Scaladoc states the flow: from a client to a host it is a submission; from a host to a client it is a forwarded message. Update `Gossip`'s Scaladoc, which says "membership gossip" only.
- Encode and decode it in `Codec` (including `encodeGossip`/`decodeGossip`) and in `QuicMessageCodec`.
- The other exhaustive matches on `Gossip`: `StoreAvailabilityTracker.gossipReceived` and `QuicNet.applyGossip` ignore it (Task 2 changes the latter); `GossipRetransmitter.subject` returns `m.messageId`, with a comment that client gossip is never retransmitted.

- [ ] **Step 5: Implement `GossipDispatcher`**

- The repeat filter is a Scaffeine cache of message IDs with `maximumSize(10000)` and `expireAfterWrite(10.minutes)`. `receive` uses `asMap().putIfAbsent` so checking and recording is one atomic step. `recordSent` puts the ID.
- The registry is a `@volatile` immutable `Map[UUID, List[GossipListener]]`, replaced under `synchronized`. `messageTypes` is read once, in `register`. Listeners of a type keep registration order.
- `receive` submits one task per listener, each with its own `data.clone()`. A listener's exception, and a rejected submission, are logged and never propagate.

- [ ] **Step 6: Implement the client API and the bridge**

- `BaseAspenClient` owns one dispatcher on `executionContext`. `sendGossip` checks the size, builds the message with a random ID, calls `recordSent`, then `messenger.sendClientGossip`, in that order.
- `NetworkBridge.onClientGossipReceived` calls `receiveClientGossip` on its client. `HostNetworkBridge` inherits it, so clients inside hosts are covered.
- Write the Scaladoc on `GossipListener` and both client methods now. It must state every bullet of the spec's Documentation section in brief, plus the threading and ordering rules of its API section.

- [ ] **Step 7: Run the tests to verify they pass**

Run: `sbt 'testOnly *GossipDispatcherSuite *CodecRoundTripSuite *QuicMessageCodecSuite *GossipRetransmitterSuite'`
Expected: all pass, with no new non-exhaustive match warnings.

- [ ] **Step 8: Commit**

```bash
git add src && git commit -m "client: gossip listeners and sendGossip; ClientGossip message"
```

---

### Task 2: Carry client gossip over the QUIC network

**Files:**
- Modify: `common/network/implementations/quic/QuicNet.scala` (`CliMessenger`, class Scaladoc, `relays`, `applyGossip`, the relaying section, `deliver`)
- Test: `common/network/implementations/quic/{QuicNetLivenessSuite,QuicNetFlushSuite,QuicEndToEndSuite}.scala`

**Interfaces:**
- Consumes from Task 1: `ClientGossip`, `ClientGossip.MaxDataSize`, `Messenger.sendClientGossip`, `MessageHandler.onClientGossipReceived`, `RecordingHandler.clientGossip`, and the `AspenClient` methods.
- Produces: no new public names.

- [ ] **Step 1: Write the failing network tests**

`QuicNetLivenessSuite`. `gossip(size)` builds a `ClientGossip` with random IDs. `subscribed(c)` waits until both A and B list `c` in `subscribersForTests`. Receivers use `await(node.handler.clientGossip, n)`.

```scala
test("client gossip reaches every host's client and every subscribed client"):
  // awaitOnline(); c1 and c2 subscribed
  val m = gossip(ClientGossip.MaxDataSize)
  c1.net.clientMessenger.sendClientGossip(m)
  for n <- List(fx.a, fx.b, c2) do await(n.handler.clientGossip, 1).head.message shouldBe m

test("client gossip submitted to one host reaches the others through membership"):
  // awaitOnline(); c subscribed
  fx.a.net.dispatchForTests(m)
  for n <- List(fx.a, fx.b, c) do await(n.handler.clientGossip, 1).head.message shouldBe m

test("client gossip sent by a host's client reaches other hosts and clients"):
  // awaitOnline(); c subscribed
  fx.a.net.clientMessenger.sendClientGossip(m)
  for n <- List(fx.b, c) do await(n.handler.clientGossip, 1).head.message shouldBe m

test("client gossip arrives when one of the sender's relays is dead"):
  // awaitOnline(); c1 and c2 subscribed to both; c1.net.relaysForTests == Set(A, B)
  fx.crashB()
  c1.net.clientMessenger.sendClientGossip(m)
  await(c2.handler.clientGossip, 1).head.message shouldBe m

test("a host drops oversized client gossip"):
  fx.a.net.dispatchForTests(gossip(ClientGossip.MaxDataSize + 1))
  fx.a.net.dispatchForTests(ok)
  await(fx.a.handler.clientGossip, 1).head.message shouldBe ok

test("a client without relays sends gossip to hosts it knows"):
  // client with GossipConfig.ForTests.copy(relayCount = 0)
  await(fx.a.handler.clientGossip, 1).head.message shouldBe m
```

`QuicNetFlushSuite`, modeled on "send, flush, shutdown delivers" including its 20 iterations and timings:

```scala
test("gossip sent by a new client, then flush and shutdown, is delivered"):
  // c is created and sends at once, usually before its first relay renewal
  c.net.clientMessenger.sendClientGossip(m)
  c.net.awaitPendingMessagesSent(LoadProbe.scale(Duration(5, SECONDS))) shouldBe true
  c.net.shutdown(LoadProbe.scale(Duration(50, MILLISECONDS)))
  // A sees its own copy and, through membership, may see B's: wait for this iteration's message id
```

- [ ] **Step 2: Write the failing end-to-end test**

In `QuicEndToEndSuite`, pass the running host to `withSystem`'s function as well (`(AspenClient, Main.RunningHost) => Unit`) and adapt `roundTrip`.

```scala
test("gossip travels between a client and a client inside a host"):
  // listeners that complete a Promise[(UUID, Seq[Byte])], one on `client`, one on `running.host.client`
  // wait until the host's QuicNet lists client.clientId in subscribersForTests
  client.sendGossip(typeA, Array[Byte](1, 2))
  Await.result(hostHeard.future, Timeout) shouldBe (typeA, Seq[Byte](1, 2))
  running.host.client.sendGossip(typeB, Array[Byte](3))
  Await.result(clientHeard.future, Timeout) shouldBe (typeB, Seq[Byte](3))
```

- [ ] **Step 3: Run them to verify they fail**

Run: `sbt 'testOnly *QuicNetLivenessSuite *QuicNetFlushSuite *QuicEndToEndSuite -- -z gossip'`
Expected: the new tests fail waiting for messages; the oversized test fails because A never receives `ok`.

- [ ] **Step 4: Implement it in `QuicNet`**

- Make `relays` `@volatile`: still written only on `loops(0)`, now read by senders. Update its comment.
- `CliMessenger.sendClientGossip(msg)`:
  - Client mode: on the caller's thread, `sendToHostId` to each of `relays`. If that is empty, to at most 3 of `metadataManager.resolvedHostEntries`, shuffled, those online first (as `renewRelays` orders its candidates).
  - Host mode: `membership.broadcast(msg)` and `forwardToSubscribers(msg)`. Not to our own client, which sent it.
- `deliver`: add a `ClientGossip` case before the general `Gossip` case. In host mode it is a submission: drop it with a warning when `data.length > ClientGossip.MaxDataSize`; otherwise broadcast, forward to subscribers, then `messageHandler.onClientGossipReceived`. In client mode it goes to `applyGossip` like other gossip.
- `applyGossip`: a `ClientGossip` goes to `messageHandler.onClientGossipReceived`. `membershipListener.gossipReceived` then already covers hosts that receive it through membership.
- Extend the class Scaladoc's relay paragraph with the client gossip flow.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `sbt 'testOnly *QuicNetLivenessSuite *QuicNetFlushSuite *QuicEndToEndSuite *QuicNetRoutingSuite'`
Expected: all pass.

- [ ] **Step 6: Check the new tests for flakiness**

Run the Step 3 command 10 times while another process loads every CPU (for example `stress-ng --cpu 0`, or one `yes > /dev/null` per core, killed afterwards).
Expected: no failures. Fix the cause of any failure rather than lengthening a wait.

- [ ] **Step 7: Commit**

```bash
git add src && git commit -m "quic: clients send gossip through their relays"
```

---

### Task 3: User documentation

**Files:**
- Modify: `UsageGuide.md` (new `### Gossip` section after "Timed reads", and a bullet in the AspenClient list), `Todo.txt` (remove the finished top item), `client/CLAUDE.md`, `client/internal/CLAUDE.md`, `common/network/CLAUDE.md`, `common/network/implementations/quic/CLAUDE.md`
- Test: create `examples/GossipSuite.scala`

**Interfaces:**
- Consumes: the `AspenClient` methods and `GossipListener` from Task 1.

- [ ] **Step 1: Write the example as a test**

`GossipSuite extends IntegrationTestSuite`, modeled on `TimedReadsSuite`, with the same `---- UsageGuide.md: Gossip (begin) ----` / `(end)` markers. The example:
- holds a Scaffeine cache with an `expireAfterWrite` of 5 minutes
- defines a fixed `val CacheEntryChanged: UUID = UUID.fromString("...")` (generate one)
- registers a listener that decodes a UTF-8 key from `data` and invalidates it
- defines `def announceChange(key: String): Unit`, which invalidates the local entry and then calls `client.sendGossip`, with a comment that it must be called after the transaction commits

Outside the markers:

```scala
cache.put("k", "old")
client.receiveClientGossip(ClientGossip(UUID.randomUUID(), CacheEntryChanged, "k".getBytes(UTF_8)))
// the listener runs on the client's ExecutionContext: poll until it has
cache.getIfPresent("k") shouldBe None
// and announceChange("k2") leaves no "k2" in the local cache
```

- [ ] **Step 2: Run it**

Run: `sbt 'testOnly *examples.GossipSuite'`
Expected: PASS (the API exists already; this keeps the guide's example working).

- [ ] **Step 3: Write the guide section**

What gossip is for, the example verbatim, and every bullet of the spec's Documentation section, each with its reason. End by naming the test that runs the example, as "Timed reads" does.

- [ ] **Step 4: Update the module guides and the Todo**

- `client/CLAUDE.md`: the two methods, best-effort semantics, pointer to the guide section.
- `client/internal/CLAUDE.md`: `GossipDispatcher` (repeat filter, sender's own ID recorded first, one task per listener).
- `common/network/CLAUDE.md`: `ClientGossip` and the `MessageHandler.onClientGossipReceived` route.
- `quic/CLAUDE.md`: sends go to all relays on the caller's thread and why; a direct `ClientGossip` at a host is a submission, while other direct gossip is ignored.
- `Todo.txt`: delete the "Open up the Gossip messaging system to Aspen clients" item.

- [ ] **Step 5: Run the full test suite**

Run: `timeout 300 sbt test` (the tests themselves should finish within about 80 seconds; the rest allows for compilation)
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add -A UsageGuide.md Todo.txt src && git commit -m "docs: client gossip"
```

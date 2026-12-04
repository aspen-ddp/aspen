package io.github.aspen_ddp.aspen.client

import java.util.UUID

/** Receives gossip: small messages any client sends to every other client with `AspenClient.sendGossip`. Register one
  * with `AspenClient.registerGossipListener`.
  *
  * Gossip is best-effort, so it may only make things faster. Nothing may depend on a message arriving:
  *  - Messages can be lost, duplicated, delayed and reordered, and the sender is never told. Repeats are filtered, so a
  *    listener normally hears a message once, but the filter forgets: handling one must be idempotent.
  *  - A client misses whatever is sent while it is disconnected, or before its first subscription to a relay host, and
  *    nothing is replayed. Data cached on the strength of gossip therefore also needs an expiry time.
  *  - Prefer messages that say "re-read this" to ones that carry new values, so a late or reordered message cannot
  *    install old state.
  *  - Any client with credentials for the system can send any type: treat `data` as untrusted input.
  *
  * `onGossipReceived` runs on the client's ExecutionContext, possibly concurrently with itself and in no guaranteed
  * order. It should not block for long: the client's own reads and transactions run on the same few threads. An
  * exception it throws is logged and affects no other listener.
  */
trait GossipListener:
  /** The message types to receive: a fixed random UUID per type, chosen by the application. Read once, when the
    * listener is registered */
  val messageTypes: Set[UUID]

  /** `data` is this listener's own copy */
  def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit

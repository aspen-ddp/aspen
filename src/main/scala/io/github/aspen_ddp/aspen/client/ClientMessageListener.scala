package io.github.aspen_ddp.aspen.client

import java.util.UUID

/** Receives the messages other clients send directly to this one with `AspenClient.sendClientMessage`. Register one with
  * `AspenClient.registerClientMessageListener`. Only a client that listens (`ClientListenConfig`) receives any.
  *
  * Messages are best-effort, so they may only make things faster. Nothing may depend on one arriving:
  *  - Messages can be lost, delayed and reordered, and the sender is never told. Keep polling, less often, for whatever
  *    a message announces.
  *  - While 1024 messages wait for listeners or run in them, further ones are dropped.
  *  - Prefer messages that say "re-read this" to ones that carry new values, so a late or reordered message cannot
  *    install old state.
  *  - Any client with credentials for the system can send any type: treat `data` as untrusted input.
  *
  * `onClientMessageReceived` runs on the client's ExecutionContext, possibly concurrently with itself and in no
  * guaranteed order. It should not block for long: the client's own reads and transactions run on the same few threads.
  * An exception it throws is logged and affects no other listener.
  */
trait ClientMessageListener:
  /** The message types to receive: a fixed random UUID per type, chosen by the application. Read once, when the
    * listener is registered */
  val messageTypes: Set[UUID]

  /** `data` is this listener's own copy */
  def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit

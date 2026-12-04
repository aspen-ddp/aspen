package io.github.aspen_ddp.aspen.client.internal

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.client.GossipListener
import io.github.aspen_ddp.aspen.common.network.ClientGossip
import scribe.Logging

import java.util.UUID
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.util.control.NonFatal

object GossipDispatcher:
  /** How many message ids are remembered, and for how long: far longer than a message takes to spread */
  private val RememberedMessages = 10000
  private val RememberedFor = 10.minutes

/** A client's gossip listeners, and the filter that drops repeats. A message reaches a client once from each of its
  * relays for each relay the sender gave it to. Thread-safe: copies arrive on several network threads.
  *
  * @param ec runs the listeners, never the network thread a message arrives on
  */
class GossipDispatcher(ec: ExecutionContext) extends Logging:
  import GossipDispatcher.*

  /** Ids of the messages already received or sent */
  private val seen: Cache[UUID, Unit] = Scaffeine()
    .maximumSize(RememberedMessages)
    .expireAfterWrite(RememberedFor)
    .build[UUID, Unit]()

  @volatile private var listeners: Map[UUID, List[GossipListener]] = Map()

  def register(listener: GossipListener): Unit = synchronized:
    listener.messageTypes.foreach: t =>
      listeners += t -> (listeners.getOrElse(t, Nil) :+ listener)

  /** Call before sending a message, so that its echo from a relay is dropped as a repeat */
  def recordSent(messageId: UUID): Unit = seen.put(messageId, ())

  /** Runs the listeners for `msg`'s type unless it is a repeat. Never throws and never blocks. */
  def receive(msg: ClientGossip): Unit =
    if seen.asMap().putIfAbsent(msg.messageId, ()).isEmpty then
      listeners.getOrElse(msg.messageType, Nil).foreach: l =>
        try ec.execute(() => run(l, msg))
        catch case NonFatal(e) => logger.debug(s"Dropping gossip of type ${msg.messageType}: $e") // shut down

  private def run(listener: GossipListener, msg: ClientGossip): Unit =
    try listener.onGossipReceived(msg.messageType, msg.data.clone())
    catch case NonFatal(e) => logger.error(s"Gossip listener failed on a message of type ${msg.messageType}: $e", e)

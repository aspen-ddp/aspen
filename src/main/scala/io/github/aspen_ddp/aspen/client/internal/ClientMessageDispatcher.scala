package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.ClientMessageListener
import io.github.aspen_ddp.aspen.common.network.ClientMessage
import io.github.aspen_ddp.aspen.common.util.LogRateLimit
import scribe.Logging

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.ExecutionContext
import scala.util.control.NonFatal

object ClientMessageDispatcher:
  /** With the limit on a message's data, bounds what waiting messages hold to 8 MiB */
  val MaxWaiting: Int = 1024

/** A client's listeners for messages from other clients. Thread-safe.
  *
  * @param ec         runs the listeners, never the network thread a message arrives on
  * @param maxWaiting how many messages may wait for their listeners, or be running in them. More are dropped: `ec`'s own
  *                   queue is unbounded, so slow listeners would otherwise fill the heap
  */
class ClientMessageDispatcher(ec: ExecutionContext,
                              maxWaiting: Int = ClientMessageDispatcher.MaxWaiting) extends Logging:

  @volatile private var listeners: Map[UUID, List[ClientMessageListener]] = Map()

  private val waiting = new AtomicInteger(0)

  private val dropLog = new LogRateLimit(10_000L)

  def register(listener: ClientMessageListener): Unit = synchronized:
    listener.messageTypes.foreach: t =>
      listeners += t -> (listeners.getOrElse(t, Nil) :+ listener)

  /** Runs the listeners for `msg`'s type, unless too many messages are waiting. Never throws and never blocks. */
  def receive(msg: ClientMessage): Unit =
    val toRun = listeners.getOrElse(msg.messageType, Nil)
    if toRun.nonEmpty then
      if waiting.incrementAndGet() > maxWaiting then
        waiting.decrementAndGet()
        dropLog.admit().foreach: held =>
          logger.warn(s"Dropping a client message of type ${msg.messageType}: $maxWaiting are waiting for their " +
            s"listeners${LogRateLimit.heldText(held)}")
      else
        val unfinished = new AtomicInteger(toRun.size)
        def finished(): Unit =
          if unfinished.decrementAndGet() == 0 then
            waiting.decrementAndGet()
        toRun.foreach: l =>
          try
            ec.execute: () =>
              try run(l, msg)
              finally finished()
          catch
            case NonFatal(e) =>
              finished()
              logger.debug(s"Dropping a client message of type ${msg.messageType}: $e") // shut down

  private def run(listener: ClientMessageListener, msg: ClientMessage): Unit =
    try listener.onClientMessageReceived(msg.messageType, msg.data.clone())
    catch case NonFatal(e) => logger.error(s"Client message listener failed on type ${msg.messageType}: $e", e)

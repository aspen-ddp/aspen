package io.github.aspen_ddp.aspen.compute.systemtask

import io.github.aspen_ddp.aspen.client.{AspenClient, GossipListener}
import io.github.aspen_ddp.aspen.common.network.ClientGossip
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import scribe.Logging

import java.util.UUID
import scala.concurrent.duration.{Duration, DurationInt, FiniteDuration}
import scala.util.control.NonFatal

/** Tells the system tasks concerned with some object, on whichever hosts they run, that something they wait for may have
  * happened. Sent as client gossip, since the sender does not know which host runs a task: each host's SystemTaskRunner
  * passes it to `DurableTask.onWakeup` of the tasks it runs.
  *
  * Best-effort: it can be lost, so it only makes a task that polls react sooner.
  */
object SystemTaskWakeup extends Logging:

  private[aspen] val MessageType: UUID = UUID.fromString("5d0c7a52-93e4-4b0e-8f0b-6b1c5f2e7ad9")

  /** How soon a woken task looks again. Its first look may come before the stores have applied the change it was told of,
    * or be dropped because a pass was already running
    */
  val DefaultRecheckPeriod: FiniteDuration = 5.seconds

  /** The time until the next look of a task that has reason to look sooner than its poll */
  def soon(recheckPeriod: Duration, pollPeriod: Duration): Duration =
    if recheckPeriod < pollPeriod then recheckPeriod else pollPeriod

  /** Wakes the tasks concerned with `subject`, a pool or pool group id for one. Call it once the change has committed.
    * Never throws */
  def send(client: AspenClient, subject: UUID): Unit =
    try
      client.sendGossip(MessageType, uuid2byte(subject))
      // A client does not hear its own gossip, and the task may run on this host
      client.receiveClientGossip(ClientGossip(UUID.randomUUID(), MessageType, uuid2byte(subject)))
    catch
      case NonFatal(e) => logger.debug(s"Failed to send the wake-up for $subject: $e")

  /** Calls `wake` with the subject of each wake-up `client` hears, for the life of the client */
  private[systemtask] def listen(client: AspenClient)(wake: UUID => Unit): Unit =
    client.registerGossipListener(new GossipListener:
      val messageTypes: Set[UUID] = Set(MessageType)
      def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
        // Any client can send this type
        if data.length == 16 then wake(byte2uuid(data)))

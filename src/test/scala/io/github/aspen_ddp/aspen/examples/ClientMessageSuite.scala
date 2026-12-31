package io.github.aspen_ddp.aspen.examples

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{ClientEndpoint, ClientMessageListener}
import io.github.aspen_ddp.aspen.common.network.{ClientId, ClientMessage}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.*

/** The nudge example of UsageGuide.md ("Client-to-Client Messages"), run as a normal test so the guide can never drift
  * from a working API. The code between the markers is reproduced in the guide verbatim.
  */
class ClientMessageSuite extends IntegrationTestSuite:

  atest("a nudge has a peer look for work at once") {

    val looks = new AtomicInteger(0)
    val looked = Promise[Unit]()

    def takeWork(): Future[Unit] =
      looks.incrementAndGet()
      looked.trySuccess(())
      Future.unit

    val peers = List(
      ClientEndpoint(client.clientId, UUID.randomUUID(), "10.1.2.3", 4000),
      ClientEndpoint(ClientId(UUID.randomUUID()), UUID.randomUUID(), "10.1.2.4", 4000))

    // ---- UsageGuide.md: Client-to-Client Messages (begin) ----
    // One fixed random UUID per message type, the same in every process
    val WorkAdded = UUID.fromString("0d6c1b7e-3a52-4d0b-9f0e-6f1f5c1d2a94")

    // The guarantee: work is found within 30 seconds, whether or not a message arrives
    client.backgroundTaskManager.scheduleNonConcurrentPollingTask("work queue", 30.seconds):
      takeWork()

    // The shortcut: a message has this client look now. takeWork may run while an earlier call still does
    client.registerClientMessageListener(new ClientMessageListener:
      val messageTypes: Set[UUID] = Set(WorkAdded)
      def onClientMessageReceived(messageType: UUID, data: Array[Byte]): Unit =
        takeWork())

    // Call only after the transaction that added the work has committed. `peers` are the endpoints the clients of this
    // service have stored in Aspen. Our own may be among them: a message to it is dropped
    def announceWork(peers: List[ClientEndpoint]): Unit =
      peers.foreach(client.sendClientMessage(_, WorkAdded, Array[Byte]()))
    // ---- UsageGuide.md: Client-to-Client Messages (end) ----

    announceWork(peers)
    net.takeCapturedClientMessages() should be (
      List((peers(1), ClientMessage(peers(1).clientId, WorkAdded, Array[Byte]()))))

    // As if a peer had announced its work
    val before = looks.get()
    client.receiveClientMessage(ClientMessage(client.clientId, WorkAdded, Array[Byte]()))
    looked.future.map: _ =>
      looks.get() should be > before
  }

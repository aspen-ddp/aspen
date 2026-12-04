package io.github.aspen_ddp.aspen.examples

import com.github.blemale.scaffeine.{Cache, Scaffeine}
import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.GossipListener
import io.github.aspen_ddp.aspen.common.network.ClientGossip

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.*

/** The cache invalidation example of UsageGuide.md ("Gossip"), run as a normal test so the guide can never drift from
  * a working API. The code between the markers is reproduced in the guide verbatim.
  */
class GossipSuite extends IntegrationTestSuite:

  atest("gossip invalidates cached entries") {

    // ---- UsageGuide.md: Gossip (begin) ----
    // One fixed random UUID per message type, the same in every process
    val CacheEntryChanged = UUID.fromString("8ae3971d-8c10-41be-9b79-c9f6dc1f733d")

    // The expiry time bounds how long an entry stays stale when its message is lost
    val cache: Cache[String, String] = Scaffeine().expireAfterWrite(5.minutes).build[String, String]()

    client.registerGossipListener(new GossipListener:
      val messageTypes: Set[UUID] = Set(CacheEntryChanged)
      def onGossipReceived(messageType: UUID, data: Array[Byte]): Unit =
        cache.invalidate(new String(data, UTF_8)))

    // Call only after the transaction that changed the entry has committed
    def announceChange(key: String): Unit =
      cache.invalidate(key) // our own listener does not hear our own message
      client.sendGossip(CacheEntryChanged, key.getBytes(UTF_8))
    // ---- UsageGuide.md: Gossip (end) ----

    cache.put("theirs", "old")
    cache.put("ours", "old")
    cache.put("unrelated", "current")

    // As if another client had announced its change
    client.receiveClientGossip(ClientGossip(UUID.randomUUID(), CacheEntryChanged, "theirs".getBytes(UTF_8)))
    announceChange("ours")

    // The listener runs on the client's ExecutionContext
    def untilInvalidated(deadline: Deadline): Future[Unit] =
      if cache.getIfPresent("theirs").isEmpty || deadline.isOverdue() then
        Future.unit
      else
        client.after(5.millis).flatMap(_ => untilInvalidated(deadline))

    untilInvalidated(10.seconds.fromNow).map: _ =>
      cache.getIfPresent("theirs") should be (None)
      cache.getIfPresent("ours") should be (None)
      cache.getIfPresent("unrelated") should be (Some("current"))
  }

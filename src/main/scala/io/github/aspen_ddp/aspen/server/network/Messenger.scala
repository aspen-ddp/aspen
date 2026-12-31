package io.github.aspen_ddp.aspen.server.network

import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{ClientResponse, Gossip, HostResponse, TxMessage}
import io.github.aspen_ddp.aspen.common.store.StoreId

import scala.concurrent.Future

trait Messenger {

  def sendClientResponse(msg: ClientResponse): Unit

  // Answers a HostMessage, best-effort. Networks without support ignore it.
  def sendHostResponse(msg: HostResponse): Unit = ()

  def sendTransactionMessage(msg: TxMessage): Unit

  def sendTransactionMessages(msg: List[TxMessage]): Unit

  // Used in response to receiving an error message indicating that a host
  // received a message for a store it does not know about. Usually this
  // means that the store has been transferred to a hew host but the network
  // layer is still using the old host. This method will cause the network
  // layer to drop its cached value and lookup the new store location
  def dropCacheForStore(storeId: StoreId): Unit

  // Spreads `g` to every other host. Networks without host membership ignore it.
  def broadcastGossip(g: Gossip): Unit = ()

  // Approximate number of hosts in the system, this one included. 0 when unknown.
  def knownHostCount: Int = 0
}

package io.github.aspen_ddp.aspen.common.network

trait MessageHandler:
  def onClientResponseReceived(msg: ClientResponse): Unit
  def onClientRequestReceived(msg: ClientRequest): Unit
  def onTransactionMessageReceived(msg: TxMessage): Unit
  def onHostMessageReceived(msg: HostMessage): Unit
  /** Gossip from another client. The same message may arrive several times, on several threads */
  def onClientGossipReceived(msg: ClientGossip): Unit

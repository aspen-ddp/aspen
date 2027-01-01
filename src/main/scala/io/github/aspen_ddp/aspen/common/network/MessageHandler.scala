package io.github.aspen_ddp.aspen.common.network

trait MessageHandler:
  def onClientResponseReceived(msg: ClientResponse): Unit
  def onClientRequestReceived(msg: ClientRequest): Unit
  def onTransactionMessageReceived(msg: TxMessage): Unit
  def onHostMessageReceived(msg: HostMessage): Unit
  /** A host's answer to a HostMessage this process sent. Called on a network thread */
  def onHostResponseReceived(msg: HostResponse): Unit = ()
  /** Gossip from another client. The same message may arrive several times, on several threads */
  def onClientGossipReceived(msg: ClientGossip): Unit
  /** Another host announced a store that arrived there (StoreArrived). Only hosts receive it, not this host's own. Called
    * on the gossip thread */
  def onStoreArrived(msg: StoreArrived): Unit = ()
  /** A message another client sent directly to this one. Called on a network thread */
  def onClientMessageReceived(msg: ClientMessage): Unit = ()

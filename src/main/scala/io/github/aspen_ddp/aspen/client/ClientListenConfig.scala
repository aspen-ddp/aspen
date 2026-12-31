package io.github.aspen_ddp.aspen.client

/** Has a client listen for messages other clients send it (`AspenClient.sendClientMessage`).
  *
  * @param advertisedAddress the IP address or host name other clients reach this one at. It is always given, since a
  *                          process cannot tell how it is seen from outside a container or a NAT
  * @param port              the UDP port to listen on, on all interfaces
  * @param advertisedPort    the port other clients send to, if a port mapping makes it another than `port`
  */
final case class ClientListenConfig(advertisedAddress: String, port: Int, advertisedPort: Option[Int] = None):
  ClientEndpoint.requireReachable(advertisedAddress, port)
  advertisedPort.foreach(ClientEndpoint.requireReachable(advertisedAddress, _))

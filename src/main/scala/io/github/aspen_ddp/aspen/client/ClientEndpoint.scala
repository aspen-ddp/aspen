package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.network.{ClientId, Codec}

import java.util.UUID
import scala.util.control.NonFatal

/** Where a client that listens for messages from other clients can be reached (`AspenClient.sendClientMessage`).
  *
  * Applications store it, encoded by `toArray`, wherever they keep track of their peers. It is valid for the life of the
  * listening client's process only: a restarted client has a new `clientId`, so it must publish its endpoint again.
  * Messages to the old one are lost.
  *
  * @param clientId      the listening client, which has a new id in each process
  * @param certificateId the UUID in that client's certificate, which senders verify
  * @param address       an IP address or host name
  */
final case class ClientEndpoint(clientId: ClientId, certificateId: UUID, address: String, port: Int):
  ClientEndpoint.requireReachable(address, port)

  def toArray: Array[Byte] = Codec.encode(this).toByteArray

object ClientEndpoint:
  /** Decodes what `toArray` encoded
    *
    * @throws IllegalArgumentException if `bytes` are no endpoint
    */
  def fromArray(bytes: Array[Byte]): ClientEndpoint =
    try Codec.decode(codec.ClientEndpoint.parseFrom(bytes))
    catch case NonFatal(e) => throw new IllegalArgumentException(s"Not an encoded ClientEndpoint: $e", e)

  private[client] def requireReachable(address: String, port: Int): Unit =
    require(!address.isBlank, "the address is blank")
    require(port >= 1 && port <= 65535, s"the port must be from 1 to 65535: $port")

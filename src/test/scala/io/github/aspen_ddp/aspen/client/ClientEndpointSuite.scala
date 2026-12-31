package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.network.ClientId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class ClientEndpointSuite extends AnyFunSuite with Matchers:

  private def endpoint(address: String, port: Int = 4000): ClientEndpoint =
    ClientEndpoint(ClientId(UUID.randomUUID()), UUID.randomUUID(), address, port)

  test("endpoints round trip"):
    for address <- List("10.1.2.3", "fe80::1", "gateway-1.example.com"); port <- List(1, 4000, 65535) do
      val e = endpoint(address, port)
      ClientEndpoint.fromArray(e.toArray) shouldBe e

  test("bytes that are no endpoint are refused with IllegalArgumentException"):
    val whole = endpoint("10.1.2.3").toArray
    for n <- whole.indices do
      withClue(s"the first $n of ${whole.length} bytes: "):
        an[IllegalArgumentException] should be thrownBy ClientEndpoint.fromArray(whole.take(n))
    an[IllegalArgumentException] should be thrownBy ClientEndpoint.fromArray(Array.fill[Byte](40)(-1))
    an[IllegalArgumentException] should be thrownBy ClientEndpoint.fromArray("not an endpoint".getBytes)

  test("a blank address and a port outside 1 to 65535 are refused"):
    for address <- List("", "  ") do
      an[IllegalArgumentException] should be thrownBy endpoint(address)
      an[IllegalArgumentException] should be thrownBy ClientListenConfig(address, 4000)
    for port <- List(0, -1, 65536) do
      an[IllegalArgumentException] should be thrownBy endpoint("10.1.2.3", port)
      an[IllegalArgumentException] should be thrownBy ClientListenConfig("10.1.2.3", port)
      an[IllegalArgumentException] should be thrownBy ClientListenConfig("10.1.2.3", 4000, Some(port))

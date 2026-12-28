package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.codec
import io.github.aspen_ddp.aspen.common.metadata.{HostId, HostState}

import scala.concurrent.{ExecutionContext, Future}

/** Host-scoped repair load ceiling.
  *
  * The ceiling belongs to the host rather than the pool because it is a property of the machine:
  * a host may hold thousands of stores across many pools, and what bounds the damage a sweep can
  * do is how many of those it scans at once, and how many objects it repairs at once.
  *
  * @param maxConcurrentStoreScans stores scanned at once
  * @param maxConcurrentRepairs objects repaired at once across all of the host's stores
  *   (`RepairPermits`)
  */
case class HostRepairLimits(maxConcurrentStoreScans: Int, maxConcurrentRepairs: Int = 16):

  def encode(): Array[Byte] =
    codec.HostRepairLimits(
      maxConcurrentStoreScans = maxConcurrentStoreScans,
      maxConcurrentRepairs = maxConcurrentRepairs
    ).toByteArray

object HostRepairLimits:

  val Default: HostRepairLimits = HostRepairLimits(maxConcurrentStoreScans = 4)

  /** A non-positive value is treated as unset, field by field. Both bounds must be positive, and
    * a zero read from a never-written proto3 field must not be able to stop repair entirely.
    */
  def decode(bytes: Array[Byte]): HostRepairLimits =
    val m = codec.HostRepairLimits.parseFrom(bytes)

    def orDefault(value: Int, default: Int): Int =
      if value <= 0 then default else value

    HostRepairLimits(
      orDefault(m.maxConcurrentStoreScans, Default.maxConcurrentStoreScans),
      orDefault(m.maxConcurrentRepairs, Default.maxConcurrentRepairs))

  def read(client: AspenClient, hostId: HostId)(using ec: ExecutionContext): Future[HostRepairLimits] =
    for
      ptr <- client.getHostPointer(hostId)
      kvos <- client.read(ptr, "repair limits")
    yield
      kvos.contents.get(HostState.RepairLimitsKey) match
        case Some(vs) => decode(vs.value.bytes)
        case None => Default

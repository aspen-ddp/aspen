package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.ReadTimeout
import io.github.aspen_ddp.aspen.common.metadata.{HostId, HostState}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import scala.concurrent.Future
import scala.concurrent.duration.{Duration, DurationInt, MINUTES, SECONDS}

class RepairPolicySuite extends IntegrationTestSuite with ReadOutage:

  private def reads: RepairReads = RepairReads(client, 10.seconds)

  test("the repair policy defaults preserve the CLI repair timings"):
    Future.successful:
      RepairPolicy.Default.scanIntervalFloor shouldBe Duration(30, SECONDS)
      RepairPolicy.Default.scanIntervalCap shouldBe Duration(15, MINUTES)
      RepairPolicy.Default.minErrorEntryAgeForDeletion shouldBe Duration(60, SECONDS)
      RepairPolicy.Default.bootstrapSweepInterval shouldBe Duration(60, SECONDS)
      HostRepairLimits.Default.maxConcurrentStoreScans shouldBe 4
      HostRepairLimits.Default.maxConcurrentRepairs shouldBe 16

  test("a repair policy survives a codec round trip"):
    Future.successful:
      val p = RepairPolicy(Duration(5, SECONDS), Duration(90, SECONDS), Duration(120, SECONDS), 7, Duration(45, SECONDS))
      RepairPolicy.decode(p.encode()) shouldBe p

  test("proofAfterDeferrals defaults to 10"):
    Future.successful:
      RepairPolicy.Default.proofAfterDeferrals shouldBe 10
      RepairPolicy(Duration(5, SECONDS), Duration(90, SECONDS), Duration(120, SECONDS)).proofAfterDeferrals shouldBe 10

  test("host repair limits survive a codec round trip"):
    Future.successful:
      val l = HostRepairLimits(11, 7)
      HostRepairLimits.decode(l.encode()) shouldBe l

  // proto3 scalars read as zero when never written, which is also what a record written before
  // a field was added looks like. Zero must mean "use the default", not "scan every 0 seconds".
  test("unset fields in an encoded policy fall back to the defaults"):
    Future.successful:
      RepairPolicy.decode(Array[Byte]()) shouldBe RepairPolicy.Default
      HostRepairLimits.decode(Array[Byte]()) shouldBe HostRepairLimits(4, 16)

  test("each unset host repair limit takes its own default"):
    Future.successful:
      HostRepairLimits.decode(HostRepairLimits(0, 7).encode()) shouldBe HostRepairLimits(4, 7)
      HostRepairLimits.decode(HostRepairLimits(11, 0).encode()) shouldBe HostRepairLimits(11, 16)

  test("a pool with no repair policy key reads as the default policy"):
    RepairPolicy.read(reads, PoolId.BootstrapPoolId).map: p =>
      p shouldBe RepairPolicy.Default

  test("a host with no repair limits key reads as the default limits"):
    HostRepairLimits.read(reads, HostId.BootstrapHostId).map: l =>
      l shouldBe HostRepairLimits.Default

  test("policy and limits reads during an outage leave no read running"):
    val short = RepairReads(client, 200.millis)
    for
      policy <- failureInOutage(RepairPolicy.read(short, PoolId.BootstrapPoolId))
      limits <- failureInOutage(HostRepairLimits.read(short, HostId.BootstrapHostId))
    yield
      policy shouldBe a [ReadTimeout]
      limits shouldBe a [ReadTimeout]

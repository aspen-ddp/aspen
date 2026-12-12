package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.internal.read.ReadDriver
import io.github.aspen_ddp.aspen.client.internal.transaction.ClientTransactionDriver
import io.github.aspen_ddp.aspen.client.ObjectState
import io.github.aspen_ddp.aspen.common.network.ReadResponse
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, SlowCompletionLimit, SlowOpPolicy}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future}

object SlowOpSweeperSuite:
  private val Second = 1_000_000_000L

  /** A transaction driver that is slow for as long as the test says: only its age and snapshot are real */
  class StubTx(age: Long, line: String)
    extends ClientTransactionDriver(null, null, Map()):
    val snapshots = new AtomicInteger(0)
    override def ageNanos(now: Long): Long = age
    override private[internal] def slowSnapshot(now: Long): Option[String] =
      snapshots.incrementAndGet()
      Some(line)

  class StubRead(age: Long, line: String) extends ReadDriver:
    override def readResult: Future[ObjectState] = Future.never
    override def begin(): Unit = ()
    override def settle(): Unit = ()
    override def shutdown(): Unit = ()
    override def timeOut(): Unit = ()
    override def receiveReadResponse(response: ReadResponse): Boolean = false
    override def ageNanos(now: Long): Long = age
    override def slowSnapshot(now: Long): Option[String] = Some(line)

  def tx(i: Int, age: Long = 2 * Second): StubTx = new StubTx(age + i, s"SLOW TX t$i")
  def read(i: Int, age: Long = 2 * Second): StubRead = new StubRead(age + i, s"SLOW READ r$i")

class SlowOpSweeperSuite extends AnyFunSuite with Matchers:
  import SlowOpSweeperSuite.*

  private def sweeper(policy: SlowOpPolicy, reads: List[ReadDriver], txs: List[ClientTransactionDriver],
                      completions: SlowCompletionLimit = SlowCompletionLimit(SlowOpPolicy(), "slow completions")) =
    new SlowOpSweeper(policy, () => reads, () => txs, completions, () => 10 * Second)

  test("sweep reports transactions and reads, capped per kind"):
    val lines = sweeper(SlowOpPolicy(maxDetailed = 5), List(read(0)), (0 until 7).toList.map(tx(_))).sweep()
    lines should have size 7 // 5 transactions, the summary of the other 2, and 1 read
    lines.take(5).foreach(_ should startWith ("SLOW TX"))
    lines(5) should include ("and 2 more slow transactions")
    lines(6) shouldBe "SLOW READ r0"

  test("transactions are reported before reads, oldest first"):
    val lines = sweeper(SlowOpPolicy(), List(read(0)), List(tx(0), tx(1))).sweep()
    lines shouldBe List("SLOW TX t1", "SLOW TX t0", "SLOW READ r0")

  test("operations younger than the threshold are not reported"):
    sweeper(SlowOpPolicy(), List(read(0, age = Second / 2)), List(tx(0, age = Second / 2))).sweep() shouldBe Nil

  test("an operation younger than the threshold is never asked for its snapshot"):
    val young = tx(0, age = Second / 2)
    sweeper(SlowOpPolicy(), Nil, List(young)).sweep() shouldBe Nil
    young.snapshots.get shouldBe 0

  test("each sweep starts a completion period and reports the completion lines held back"):
    val completions = SlowCompletionLimit(SlowOpPolicy(maxDetailed = 1), "slow completions")
    completions.admit() shouldBe true
    completions.admit() shouldBe false
    val s = sweeper(SlowOpPolicy(), Nil, Nil, completions)
    s.sweep() shouldBe List("and 1 more slow completions not shown")
    completions.admit() shouldBe true

  test("nothing in flight reports nothing"):
    sweeper(SlowOpPolicy(), Nil, Nil).sweep() shouldBe Nil

  private class CountingBtm extends BackgroundTaskManager(ExecutionContext.parasitic):
    val periodicCalls = new AtomicInteger(0)
    override def schedulePeriodic(period: Duration, callNow: Boolean = false)(fn: => Unit):
      BackgroundTaskManager.ScheduledTask =
      periodicCalls.incrementAndGet()
      BackgroundTaskManager.NoTask

  test("disabled schedules nothing"):
    val btm = new CountingBtm
    try
      sweeper(SlowOpPolicy.Disabled, Nil, Nil).start(btm)
      btm.periodicCalls.get shouldBe 0
    finally btm.shutdown(Duration.Zero)

  test("enabled schedules one periodic sweep"):
    val btm = new CountingBtm
    try
      sweeper(SlowOpPolicy(), Nil, Nil).start(btm)
      btm.periodicCalls.get shouldBe 1
    finally btm.shutdown(Duration.Zero)

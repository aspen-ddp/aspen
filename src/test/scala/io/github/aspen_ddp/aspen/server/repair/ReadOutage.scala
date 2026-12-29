package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.IntegrationTestSuite

import scala.concurrent.duration.DurationInt
import scala.concurrent.Future

/** Runs calls while no store of the test network answers a read, and checks that they leave no read running */
trait ReadOutage:
  this: IntegrationTestSuite =>

  /** Completes once the client has no read running */
  private def noReadLeft(until: Long = System.nanoTime() + 10.seconds.toNanos): Future[Unit] =
    if net.client.testingOnlyOutstandingReads == 0 then
      Future.unit
    else if System.nanoTime() > until then
      Future(fail(s"${net.client.testingOnlyOutstandingReads} reads are still running"))
    else
      Future(Thread.sleep(1)).flatMap(_ => noReadLeft(until))

  /** Completes once no read or transaction has run for `Turns` turns of the test's one executor thread. The host starts
    * its services while a test begins, and an outage would leave that read running, too
    */
  private def quiet(until: Long = System.nanoTime() + 30.seconds.toNanos, turns: Int = ReadOutage.Turns): Future[Unit] =
    if turns == 0 then
      Future.unit
    else if System.nanoTime() > until then
      Future(fail("the test network never went quiet"))
    else
      Future(net.handleEvents()).flatMap: _ =>
        val busy = net.hasTransactions || net.client.testingOnlyOutstandingReads > 0
        quiet(until, if busy then ReadOutage.Turns else turns - 1)

  /** What `f` fails with while no store answers a read. It must leave no read running, with the stores still silent */
  protected def failureInOutage(f: => Future[Any]): Future[Throwable] =
    quiet().flatMap: _ =>
      net.withReadSilenced(net.stores.map(_.storeId).toSet):
        for
          err <- within(10.seconds, "the call")(f.failed)
          _ <- noReadLeft()
        yield err

object ReadOutage:
  private val Turns = 200

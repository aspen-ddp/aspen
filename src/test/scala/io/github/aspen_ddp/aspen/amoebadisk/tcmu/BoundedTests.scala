package io.github.aspen_ddp.aspen.amoebadisk.tcmu

import org.scalatest.Assertion
import org.scalatest.funsuite.AsyncFunSuite

import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.{Future, Promise}

/** Tests that fail, instead of hanging the run, when something they wait for never happens */
trait BoundedTests extends AsyncFunSuite:

  private val LimitSeconds = 10L

  def boundedTest(name: String)(body: => Future[Assertion]): Unit =
    test(name):
      val expired = Promise[Unit]()
      CompletableFuture.delayedExecutor(LimitSeconds, TimeUnit.SECONDS).execute(() => expired.success(()))
      Future.firstCompletedOf(List(body, expired.future.map(_ => fail(s"not done within $LimitSeconds s"))))

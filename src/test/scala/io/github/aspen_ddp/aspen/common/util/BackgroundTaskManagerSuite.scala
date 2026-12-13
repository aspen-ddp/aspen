package io.github.aspen_ddp.aspen.common.util

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*

class BackgroundTaskManagerSuite extends AnyFunSuite with Matchers:

  test("a task scheduled before shutdown and not yet due never runs once the manager is shut down"):
    val bg = new BackgroundTaskManager(ExecutionContext.parasitic)
    val ran = new AtomicBoolean(false)
    // Due long after the test: however slowly the test runs, the shutdown comes first
    bg.schedule(1.hour)(ran.set(true))
    // Terminated: the timer thread has exited with the task dropped, so nothing is left that could run it
    bg.shutdown(10.seconds) should be(true)
    ran.get should be(false)

  test("a schedule after shutdown is dropped"):
    val bg = new BackgroundTaskManager(ExecutionContext.parasitic)
    bg.shutdown(Duration.Zero)
    val ran = new AtomicBoolean(false)
    bg.schedule(Duration.Zero)(ran.set(true)) should be(BackgroundTaskManager.ShutdownTask)
    bg.schedulePeriodic(10.millis)(ran.set(true)) should be(BackgroundTaskManager.ShutdownTask)
    ran.get should be(false)

package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.duration.*

/** The order of a host's end-of-transfer metadata updates */
class TransferUpdateQueueSuite extends AnyFunSuite with Matchers:

  private val storeA = StoreId(PoolId(new UUID(5, 5)), 0)
  private val storeB = StoreId(PoolId(new UUID(5, 5)), 1)
  private val storeC = StoreId(PoolId(new UUID(6, 6)), 0)
  private val boot = StoreId(PoolId.BootstrapPoolId, 0)

  private final class Fixture:
    val queue = new TransferUpdateQueue(5.seconds, 60.seconds)
    var now = 0L
    var held = Map[StoreId, UUID]()
    var started = Vector[StoreId]()

    def add(storeId: StoreId, run: => Unit = ()): UUID =
      val attempt = UUID.randomUUID()
      held += storeId -> attempt
      queue.add(storeId, attempt, now): () =>
        started :+= storeId
        run
      start()
      attempt

    def start(): Unit = queue.startDue(now)((storeId, attempt) => held.get(storeId).contains(attempt))

    def end(storeId: StoreId, attempt: UUID): Unit =
      queue.ended(storeId, attempt)
      start()

  test("updates run one at a time, in the order of arrival"):
    val f = new Fixture
    val first = f.add(storeA)
    val second = f.add(storeB)
    f.add(storeC)
    f.started shouldBe Vector(storeA)
    f.end(storeA, first)
    f.started shouldBe Vector(storeA, storeB)
    f.end(storeB, second)
    f.started shouldBe Vector(storeA, storeB, storeC)

  test("a bootstrap-pool store goes before the others that wait"):
    val f = new Fixture
    val first = f.add(storeA)
    f.add(storeB)
    f.add(boot)
    f.end(storeA, first)
    f.started shouldBe Vector(storeA, boot)

  test("a bootstrap-pool store waits for a running update for 5 s at most, and another store for 60 s"):
    val f = new Fixture
    f.add(storeA)
    f.add(boot)
    f.add(storeB)
    f.now = 4_999_999_999L
    f.start()
    f.started shouldBe Vector(storeA)
    f.now = 5_000_000_000L
    f.start()
    f.started shouldBe Vector(storeA, boot)
    f.now = 59_999_999_999L
    f.start()
    f.started shouldBe Vector(storeA, boot)
    f.now = 60_000_000_000L
    f.start()
    f.started shouldBe Vector(storeA, boot, storeB)

  test("the next store waits for every running update"):
    val f = new Fixture
    val first = f.add(storeA)
    val second = f.add(boot)
    f.add(storeB)
    f.now = 5_000_000_000L
    f.start()
    f.end(storeA, first)
    f.started shouldBe Vector(storeA, boot)
    f.end(boot, second)
    f.started shouldBe Vector(storeA, boot, storeB)

  test("an attempt dropped while it waits never runs, and a new one of its store runs once"):
    val f = new Fixture
    val first = f.add(storeA)
    f.add(storeB)
    f.held -= storeB
    f.start()
    f.add(storeB)
    f.end(storeA, first)
    f.started shouldBe Vector(storeA, storeB)

  test("a new attempt of a store replaces the one that waits"):
    val f = new Fixture
    val first = f.add(storeA)
    f.add(storeB)
    val second = f.add(storeB)
    f.end(storeA, first)
    f.end(storeB, second)
    f.started shouldBe Vector(storeA, storeB)

  test("an update that throws as it starts has ended"):
    val f = new Fixture
    f.add(storeA, throw new Exception("simulated"))
    f.add(storeB)
    f.started shouldBe Vector(storeA, storeB)

  test("the end of an update that is not running changes nothing"):
    val f = new Fixture
    f.add(storeA)
    f.add(storeB)
    f.end(storeA, UUID.randomUUID())
    f.started shouldBe Vector(storeA)

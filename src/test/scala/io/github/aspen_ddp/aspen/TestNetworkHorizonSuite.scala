package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.client.{TestTransactions, Transaction, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.network.{TxAccept, TxMessage}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, TransactionHorizon, TransactionId}

import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS, SECONDS}

/** TestNetwork's horizon helpers: the cutoff past which held Accepts no longer resolve their transaction
  * (TestNetwork.acceptCutoff), and the option that drives heartbeat (HostOptions.driveHeartbeat), so a stalled
  * transaction ends as it would in production. A short horizon and heartbeat keep each test to seconds
  */
class TestNetworkHorizonSuite extends IntegrationTestSuite with org.scalatest.ParallelTestExecution:

  private val horizon: FiniteDuration = Duration(2, SECONDS)

  private val drivenTest = "with driveHeartbeat, a transaction whose Accepts never arrive ends Unknown at the " +
    "client's give-up"

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    val base = TestNetwork.HostOptions(heartbeatPeriod = Duration(100, MILLISECONDS), transactionHorizon = horizon)
    if name == drivenTest then base.copy(driveHeartbeat = Some(Duration(50, MILLISECONDS))) else base

  private val testKey = Key(Array[Byte](9))

  /** A KeyValue object holding `contents`, linked from the radicle */
  private def allocate(contents: Map[Key, Value] = Map()): Future[KeyValueObjectPointer] =
    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
    val rk = Key(Array[Byte](0x49))
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(rk)), List(Insert(rk, Array[Byte](1))))
    for
      pool <- client.getStoragePool(Radicle.poolId)
      kp <- pool.allocator.allocateKeyValueObject(contents)
      _ <- tx.commit()
    yield kp

  /** A transaction inserting `testKey` into `kp` under DoesNotExist */
  private def insertKey(kp: KeyValueObjectPointer): Transaction =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    tx.update(kp, None, None, List(KeyValueUpdate.DoesNotExist(testKey)), List(Insert(testKey, Array[Byte](1))))
    tx

  /** Holds every TxAccept of `txid` until `release` */
  private final class Hold(txid: () => TransactionId):
    private val lock = new Object
    private var held = List.empty[TxMessage]
    private var holding = true
    net.dropTxMessage = m => lock.synchronized:
      m match
        case a: TxAccept if holding && a.transactionId == txid() =>
          held = held :+ a
          true
        case _ => false

    def release(): Int =
      val toDeliver = lock.synchronized:
        holding = false
        held
      toDeliver.foreach(net.deliverTransactionMessage)
      toDeliver.size

  /** Drains events until `deadline` (System.nanoTime) */
  private def pumpUntil(deadline: Long): Future[Unit] =
    if System.nanoTime() >= deadline then Future.unit
    else Future { Thread.sleep(2); net.handleEvents() }.flatMap(_ => pumpUntil(deadline))

  /** Runs one aborting insert (the key exists, so every store votes abort) with its Accepts held, delivered `at` after
    * the commit starts; yields how many were delivered and whether the transaction concluded after a further second of
    * events, with no heartbeat. Abort is the only value Paxos accepts: a commit is decided by its votes, with no Accept
    */
  private def heldInsert(at: FiniteDuration): Future[(Int, Boolean)] =
    for
      kp <- allocate(Map(testKey -> Value(Array[Byte](0))))
      _ <- waitForTransactionsToComplete()
      tx = insertKey(kp)
      hold = Hold(() => tx.id)
      started = System.nanoTime()
      _ = tx.commit() // Completes only with the leader's abort
      _ <- pumpUntil(started + at.toNanos)
      delivered = hold.release()
      _ <- pumpUntil(System.nanoTime() + Duration(1, SECONDS).toNanos)
    yield
      (delivered, !net.hasTransactions)

  test("acceptCutoff is the horizon plus the stores' expiry margin"):
    // Heartbeat 100 ms: margin = MaxStartLead 2 s + txHeartbeatTimeout 500 ms + heartbeat 100 ms
    net.acceptCutoff shouldBe Duration(4600, MILLISECONDS)

  atest("held Accepts delivered before acceptCutoff resolve their transaction"):
    heldInsert(net.acceptCutoff - Duration(2, SECONDS)).map: (delivered, done) =>
      delivered shouldBe net.stores.size
      done shouldBe true

  atest("held Accepts delivered past acceptCutoff are ignored, until heartbeat expires the transaction"):
    for
      (delivered, done) <- heldInsert(net.acceptCutoff + Duration(1, SECONDS))
      // Expiry, which only heartbeat runs, decides the abort every store voted for
      _ <- {
        def loop(until: Long): Future[Unit] =
          if !net.hasTransactions then Future.unit
          else if System.nanoTime() > until then Future.failed(new AssertionError("expiry never concluded it"))
          else Future { Thread.sleep(2); net.heartbeat() }.flatMap(_ => loop(until))
        loop(System.nanoTime() + Duration(30, SECONDS).toNanos)
      }
    yield
      delivered shouldBe net.stores.size
      done shouldBe false

  atest(drivenTest):
    // The key exists, so every store votes abort, and only the leader's resolution, after its Accepts, would end the
    // client's wait. With every Accept dropped, the driven heartbeat has the client give up
    for
      kp <- allocate(Map(testKey -> Value(Array[Byte](0))))
      _ <- waitForTransactionsToComplete()
      tx = insertKey(kp)
      hold = Hold(() => tx.id)
      // Timed by the clock the client gives up by. It is shared by every suite of the run, and one that observes a later
      // timestamp moves it ahead of real time
      started = HLCTimestamp.now
      err <- within(Duration(15, SECONDS), "the commit")(tx.commit()).failed
      elapsed = Duration(HLCTimestamp.now.wallTime - started.wallTime, MILLISECONDS)
      _ = hold.release()
    yield
      err shouldBe a[TransactionOutcomeUnknown]
      elapsed should be >= TransactionHorizon.clientGiveUp(horizon)

  atest("a failed finalizer is started again after its backoff, on heartbeat, well before expiry would end it"):
    // Its committed transaction's leader keeps its outcome, so store expiry would end it only past acceptCutoff (by
    // deciding commit and finalizing it from another store). The leader's restart, a second after the failure, ends
    // it well before
    for
      kp <- allocate()
      _ <- waitForTransactionsToComplete()
      tx = insertKey(kp)
      _ = net.FinalizerFactory.failing = _.transactionId == tx.id
      started = System.nanoTime()
      _ <- tx.commit()
      _ <- pumpUntil(System.nanoTime() + Duration(200, MILLISECONDS).toNanos)
      stuck = net.hasTransactions
      _ = net.FinalizerFactory.failing = _ => false
      _ <- {
        def loop(until: Long): Future[Unit] =
          if !net.hasTransactions then Future.unit
          else if System.nanoTime() > until then
            Future.failed(new AssertionError(s"the finalizer did not run again:\n${net.transactionStatus()}"))
          else Future { Thread.sleep(10); net.heartbeat() }.flatMap(_ => loop(until))
        loop(started + net.acceptCutoff.toNanos)
      }
    yield
      stuck shouldBe true

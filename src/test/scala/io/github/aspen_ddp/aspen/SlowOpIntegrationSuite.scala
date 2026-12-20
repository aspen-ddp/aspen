package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.{TestTransactions, Transaction}
import io.github.aspen_ddp.aspen.common.{DataBuffer, Radicle}
import io.github.aspen_ddp.aspen.client.internal.SlowOpSweeper
import io.github.aspen_ddp.aspen.common.network.{ClientResponse, TransactionFinalized, TransactionResolved,
  TransactionVote, TxFinalized, TxMessage, TxPrepare, TxResolved}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Insert, Key}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.SlowOpPolicy

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, MILLISECONDS, SECONDS}
import scala.jdk.CollectionConverters.*

/** Slow-operation reports end to end: a transaction that one store never hears of is reported by the client while it
  * is stuck, naming the store that has not replied; a read behind a held lock is reported by the client and by the
  * store that parked it, both naming the lock holder; and a fast workload reports nothing */
class SlowOpIntegrationSuite extends IntegrationTestSuite:

  private val droppedStoreTest = "a transaction with one store's messages dropped is reported naming that store"
  private val heldLockTest = "a read behind a held lock is reported by the client and by the store, naming the holder"
  private val fastTest = "a fast workload produces no slow-operation lines"

  private val short = SlowOpPolicy(threshold = Duration(200, MILLISECONDS))

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    if name == heldLockTest then
      // A parked read must expire, and be reported at the next heartbeat, before the test driver's read resend
      // (every BaseReadDriver.ResendEvery) replaces it: the stores park for 20 ms and heartbeat every 10 ms. The
      // stores report a read parked for their threshold, so theirs is the park
      TestNetwork.HostOptions(clientSlowOps = short, hostSlowOps = SlowOpPolicy(threshold = Duration(20, MILLISECONDS)),
        parkedReadWait = Duration(20, MILLISECONDS), heartbeatPeriod = Duration(10, MILLISECONDS))
    else if name == fastTest then
      // Large next to the work, so only a real stall could report
      val quiet = SlowOpPolicy(threshold = Duration(5, SECONDS))
      TestNetwork.HostOptions(clientSlowOps = quiet, hostSlowOps = quiet)
    else
      TestNetwork.HostOptions(clientSlowOps = short)

  /** A Warn handler collecting every line's text into `lines` */
  private def collector(lines: ConcurrentLinkedQueue[String]) =
    scribe.handler.LogHandler(scribe.Level.Warn)(r => lines.add(r.logOutput.plainText))

  /** Completes once a logged line satisfies `p`, failing after the ordinary await bound. Pumps the hosts' heartbeats
    * meanwhile if `pump` */
  private def awaitLine(lines: ConcurrentLinkedQueue[String], pump: Boolean = false)(p: String => Boolean): Future[String] =
    val deadline = System.nanoTime() + Duration(30, SECONDS).toNanos
    def loop(): Future[String] =
      lines.asScala.find(p) match
        case Some(line) => Future.successful(line)
        case None if System.nanoTime() > deadline =>
          Future.failed(new AssertionError(s"No matching slow-operation line. Logged: ${lines.asScala.toList}"))
        case None if pump => Future { Thread.sleep(1); net.heartbeat() }.flatMap(_ => loop())
        case None => client.after(Duration(20, MILLISECONDS)).flatMap(_ => loop())
    loop()

  /** Pumps the hosts' heartbeats until `f` completes, failing after the ordinary await bound */
  private def pumpUntil[T](f: Future[T]): Future[T] =
    val deadline = System.nanoTime() + Duration(30, SECONDS).toNanos
    def loop(): Future[T] =
      if f.isCompleted then f
      else if System.nanoTime() > deadline then Future.failed(new AssertionError("Timed out pumping events"))
      else Future { Thread.sleep(1); net.heartbeat() }.flatMap(_ => loop())
    loop()

  atest(droppedStoreTest):
    val lines = new ConcurrentLinkedQueue[String]()

    val key = Key(Array[Byte](77))
    val tx = TestTransactions.replaySafe(client.newTransaction())
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))

    // Store 2 never hears of the transaction. Store 1's vote and the leader's outcome never reach the client, so it
    // keeps waiting with only store 0's vote. All of it is held, to be delivered once the line is seen
    var heldTx = List[TxMessage]()
    var heldClient = List[ClientResponse]()
    def release(): Unit =
      net.dropTxMessage = _ => false
      net.dropClientResponse = _ => false
      val (txs, responses) = synchronized:
        val held = (heldTx, heldClient)
        heldTx = Nil
        heldClient = Nil
        held
      txs.foreach(net.deliverTransactionMessage)
      responses.foreach(net.sendClientResponse)

    LogCapture.duringFuture(classOf[SlowOpSweeper].getName, collector(lines)):
      net.dropTxMessage =
        case m: TxPrepare if m.transactionId == tx.id && m.to.poolIndex == 2 =>
          synchronized { heldTx = heldTx :+ m }
          true
        case _ => false
      net.dropClientResponse =
        case m: TransactionResolved if m.transactionId == tx.id =>
          synchronized { heldClient = heldClient :+ m }
          true
        case m: TransactionFinalized if m.transactionId == tx.id =>
          synchronized { heldClient = heldClient :+ m }
          true
        case m: TransactionVote if m.transactionId == tx.id && m.fromStore.poolIndex == 1 =>
          synchronized { heldClient = heldClient :+ m }
          true
        case _ => false

      val committed = tx.commit()

      awaitLine(lines)(_.contains(tx.id.toString)).flatMap: line =>
        release()
        committed.map: _ =>
          line should include ("SLOW TX")
          line should include ("no reply: 1,2")
          line should include ("votes 0=VoteCommit@")
    .andThen(_ => release())

  atest(heldLockTest):
    val lines = new ConcurrentLinkedQueue[String]()

    val key = Key(Array[Byte](78))
    val tx = TestTransactions.replaySafe(client.newTransaction())
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))
    val holder = tx.id.uuid.toString

    // The leader's outcome of the transaction (TxResolved, TxFinalized) is held back, so no store learns it and their
    // commit votes keep its locks; the client still completes the commit from the stores' votes alone
    var held = List[TxMessage]()
    def release(): Unit =
      val toDeliver = synchronized:
        net.dropTxMessage = _ => false
        val h = held
        held = Nil
        h
      toDeliver.foreach(net.deliverTransactionMessage)

    LogCapture.duringFuture(LogCapture.Aspen, collector(lines)):
      net.dropTxMessage = m => synchronized:
        m match
          case r: TxResolved if r.transactionId == tx.id =>
            held = held :+ r
            true
          case f: TxFinalized if f.transactionId == tx.id =>
            held = held :+ f
            true
          case _ => false

      for
        _ <- pumpUntil(tx.commit())
        // A settled read waits for the lock holder: each store parks its re-read until the holder releases
        read = client.settledReader.read(radicle)
        clientLine <- awaitLine(lines, pump = true)(l => l.contains("SLOW READ") && l.contains(holder))
        storeLine <- awaitLine(lines, pump = true)(l => l.contains("Parked read") && l.contains(holder))
        _ = release()
        _ <- pumpUntil(read)
      yield
        clientLine should include ("locks=1[")
        storeLine should (include ("with its commits still locked") and include ("locked=true"))
    .andThen(_ => release())

  // Suites run in parallel in one JVM, and every TestNetwork's stores share their IDs and log through the same
  // loggers, so lines of other suites' operations (whose stores report at the default 1 s) reach this capture. Only
  // lines naming this test's own transactions or its object are this test's: an allocation and 5 overwrites of a
  // fresh object, each read back
  atest(fastTest):
    val lines = new ConcurrentLinkedQueue[String]()
    val slowLine = List("SLOW", "Stuck", "Parked read", "Late ")
    val ids = new ConcurrentLinkedQueue[String]()

    LogCapture.duringFuture(LogCapture.Aspen, collector(lines)):
      def allocate(): Future[DataObjectPointer] =
        given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())
        ids.add(tx.id.uuid.toString)
        val key = Key(Array[Byte](90))
        tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))
        for
          pool <- client.getStoragePool(Radicle.poolId)
          dp <- pool.allocator.allocateDataObject(DataBuffer(Array[Byte](0)))
          _ <- tx.commit()
        yield
          ids.add(dp.id.uuid.toString)
          dp

      def overwrite(dp: DataObjectPointer, i: Int): Future[Unit] =
        for
          before <- client.read(dp)
          _ <-
            val tx = client.newTransaction()
            ids.add(tx.id.uuid.toString)
            tx.overwrite(dp, before.revision, DataBuffer(Array[Byte](i.toByte)))
            tx.commit()
        yield ()

      for
        dp <- allocate()
        _ <- (1 to 5).foldLeft(Future.unit)((prev, i) => prev.flatMap(_ => overwrite(dp, i)))
        last <- client.read(dp)
        _ <- net.waitForTransactionsToComplete()
      yield
        last.data.getByteArray.toList shouldBe List[Byte](5)
        val own = ids.asScala.toList
        lines.asScala.filter(l => slowLine.exists(l.contains) && own.exists(l.contains)).toList shouldBe Nil

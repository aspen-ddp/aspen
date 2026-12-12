package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.client.TestTransactions
import io.github.aspen_ddp.aspen.client.internal.SlowOpSweeper
import io.github.aspen_ddp.aspen.common.network.{ClientResponse, TransactionFinalized, TransactionResolved,
  TransactionVote, TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.SlowOpPolicy

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.Future
import scala.concurrent.duration.{Duration, MILLISECONDS, SECONDS}
import scala.jdk.CollectionConverters.*

/** The client's slow-operation sweeper, end to end: a transaction that one store never hears of is reported while it
  * is stuck, naming the store that has not replied */
class SlowOpIntegrationSuite extends IntegrationTestSuite:

  override def testHostOptions: TestNetwork.HostOptions =
    TestNetwork.HostOptions(clientSlowOps = SlowOpPolicy(threshold = Duration(200, MILLISECONDS)))

  /** Completes once a logged line satisfies `p`, failing after the ordinary await bound */
  private def awaitLine(lines: ConcurrentLinkedQueue[String])(p: String => Boolean): Future[String] =
    val deadline = System.nanoTime() + Duration(30, SECONDS).toNanos
    def loop(): Future[String] =
      lines.asScala.find(p) match
        case Some(line) => Future.successful(line)
        case None if System.nanoTime() > deadline =>
          Future.failed(new AssertionError(s"No matching slow-operation line. Logged: ${lines.asScala.toList}"))
        case None => client.after(Duration(20, MILLISECONDS)).flatMap(_ => loop())
    loop()

  atest("a transaction with one store's messages dropped is reported naming that store"):
    val lines = new ConcurrentLinkedQueue[String]()
    val handler = scribe.handler.LogHandler(scribe.Level.Warn): r =>
      lines.add(r.logOutput.plainText)
    LogCapture.add(classOf[SlowOpSweeper].getName, handler)

    val key = Key(Array[Byte](77))
    val tx = TestTransactions.replaySafe(client.newTransaction())
    tx.update(radicle, None, None, List(KeyValueUpdate.DoesNotExist(key)), List(Insert(key, Array[Byte](1))))

    // Store 2 never hears of the transaction. Store 1's vote and the leader's outcome never reach the client, so it
    // keeps waiting with only store 0's vote. All of it is held, to be delivered once the line is seen
    var heldTx = List[TxMessage]()
    var heldClient = List[ClientResponse]()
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
      LogCapture.remove(classOf[SlowOpSweeper].getName, handler)
      net.dropTxMessage = _ => false
      net.dropClientResponse = _ => false
      synchronized { (heldTx, heldClient) } match
        case (txs, responses) =>
          txs.foreach(net.deliverTransactionMessage)
          responses.foreach(net.sendClientResponse)
      committed.map: _ =>
        line should include ("SLOW TX")
        line should include ("no reply: 1,2")
        line should include ("votes 0=")

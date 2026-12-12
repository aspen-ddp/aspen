package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.TransactionData
import io.github.aspen_ddp.aspen.common.network.{TransactionFinalized, TransactionResolved, TransactionVote}
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}

import io.github.aspen_ddp.aspen.common.util.SlowOp

import scala.concurrent.{ExecutionContext, Future}

class TransactionManager(val client: AspenClient,
                         defaultDriverFactory: ClientTransactionDriver.Factory) {

  private var transactions = Map[TransactionId, ClientTransactionDriver]()

  /** The transactions whose drivers have not concluded */
  private[transaction] def pending: Set[TransactionId] = synchronized { transactions.keySet }

  /** A copy of the transactions whose drivers have not concluded, taken under the lock. Callers use the drivers only
    * after it is released: shutdown holds this lock while taking driver locks, and a driver's stop() can take this
    * lock while holding its own */
  private[internal] def inFlight: Iterable[ClientTransactionDriver] = synchronized { transactions.values.toList }

  def shutdown(): Unit = synchronized {
    transactions.values.foreach(_.shutdown())
  }

  def runTransaction(
                      txd: TransactionDescription,
                      updateData: Map[StoreId, TransactionData],
                      driverFactory: Option[ClientTransactionDriver.Factory],
                      commitCalledNanos: Long = SlowOp.Unset): Future[ClientOutcome] = {
    val td = driverFactory.getOrElse(defaultDriverFactory)(client, txd, updateData)
    td.markCommitCalled(commitCalledNanos)

    synchronized {
      transactions += (txd.transactionId -> td)
    }

    // Forgotten when the driver needs no more messages: the leader's outcome (receive), or Unknown once past the
    // horizon, which no message would ever remove. A commit learned from votes keeps the driver for the leader's reply
    td.stopped.onComplete(_ => forget(txd.transactionId, td))(using ExecutionContext.parasitic)

    td.begin()

    td.result
  }

  private def forget(txid: TransactionId, td: ClientTransactionDriver): Unit = synchronized {
    if (transactions.get(txid).exists(_ eq td))
      transactions -= txid
  }

  def receive(resolved: TransactionResolved): Unit = {

    val otd = synchronized { transactions.get(resolved.transactionId) }
    otd.foreach { td =>
      td.receive(resolved)
      synchronized { transactions -= resolved.transactionId }
    }
  }
  /** Delivers to the registered driver. Commit votes may complete its result, but the driver is kept until it is
    * `stopped`, so the leader's outcome still reaches it */
  def receive(vote: TransactionVote): Unit = {
    val otd = synchronized { transactions.get(vote.transactionId) }
    otd.foreach(_.receive(vote))
  }

  def receive(finalized: TransactionFinalized): Unit = {
    val otd = synchronized { transactions.get(finalized.transactionId) }
    otd.foreach { td =>
      td.receive(finalized)
      synchronized { transactions -= finalized.transactionId }
    }
  }
}

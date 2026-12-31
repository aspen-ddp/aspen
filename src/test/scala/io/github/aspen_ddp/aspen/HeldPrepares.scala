package io.github.aspen_ddp.aspen

import io.github.aspen_ddp.aspen.common.network.{TxMessage, TxPrepare}

import scala.concurrent.{Future, Promise}

/** Holds back from the stores the prepares of the first client transaction `matches` accepts: the transaction has made
  * all its reads, and doesn't commit until `release`. Takes over `net.dropTxMessage`
  */
class HeldPrepares(net: TestNetwork)(matches: TxPrepare => Boolean):
  private var prepares: List[TxPrepare] = Nil
  private val allHeld = Promise[Unit]()

  /** Completes once the transaction has sent every store its prepare */
  val held: Future[Unit] = allHeld.future

  net.dropTxMessage = (msg: TxMessage) => msg match
    case p: TxPrepare if p.fromClient && !allHeld.isCompleted && matches(p) =>
      prepares = p :: prepares
      if prepares.size == p.txd.allDataStores.size then allHeld.success(())
      true
    case _ => false

  def release(): Unit =
    val ps = prepares.reverse
    prepares = Nil
    ps.foreach(net.deliverTransactionMessage)

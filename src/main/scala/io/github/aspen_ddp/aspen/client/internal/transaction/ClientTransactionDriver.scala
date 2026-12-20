package io.github.aspen_ddp.aspen.client.internal.transaction

import io.github.aspen_ddp.aspen.client.{AbortCause, ReadDriverClient}
import io.github.aspen_ddp.aspen.client.internal.transaction.TransactionBuilder.TransactionData
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.network.{TransactionFinalized, TransactionResolved, TransactionVote, TxPrepare}
import io.github.aspen_ddp.aspen.common.paxos.ProposalId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionDisposition}
import io.github.aspen_ddp.aspen.common.util.{SlowOp, SlowOpThrottle}
import scribe.Logging

import scala.concurrent.{Future, Promise}

/** How a client transaction driver concluded. Unknown: the transaction is past the horizon without a resolution, so it
  * may have committed or aborted and the client can no longer find out */
enum ClientOutcome:
  case Committed
  /** `cause`: from the abort votes that reached the client before the outcome */
  case Aborted(cause: AbortCause = AbortCause.Unknown)
  case Unknown

object ClientOutcome:
  def apply(committed: Boolean, abortCause: => AbortCause): ClientOutcome =
    if committed then Committed else Aborted(abortCause)

  /** The same conclusion, whatever the abort causes */
  def sameConclusion(a: ClientOutcome, b: ClientOutcome): Boolean = (a, b) match
    case (_: Aborted, _: Aborted) => true
    case _ => a == b

object ClientTransactionDriver {
  /** A store's first vote and when it arrived (nanoClock), for the slow snapshot's "how long ago" */
  final case class Vote(disposition: TransactionDisposition.Value, at: Long, stale: Boolean = false)

  type Factory = (ReadDriverClient, TransactionDescription, Map[StoreId, TransactionData]) => ClientTransactionDriver

  def noErrorRecoveryFactory(
                              client: ReadDriverClient,
                              txd: TransactionDescription,
                              updateData: Map[StoreId, TransactionData]): ClientTransactionDriver = new ClientTransactionDriver(client, txd, updateData)
}

class ClientTransactionDriver(
                               val client: ReadDriverClient,
                               val txd: TransactionDescription,
                               val updateData: Map[StoreId, TransactionData],
                               nanoClock: () => Long = System.nanoTime) extends Logging {

  // Milestones, in nanoClock time. SlowOp.Unset until reached. Written under the driver's lock: a fast transaction
  // pays only these Long writes
  private var createdNanos: Long = nanoClock()
  private var commitCalled: Long = SlowOp.Unset
  private var firstSent: Long = SlowOp.Unset
  private var firstVote: Long = SlowOp.Unset
  private var outcomeFromVotes: Long = SlowOp.Unset
  private var leaderOutcome: Long = SlowOp.Unset
  private var completedAt: Long = SlowOp.Unset
  private var throttle: SlowOpThrottle = null // Allocated on first use: fast transactions never need it

  /** When `TransactionImpl.commit` was called, SlowOp.Unset if unknown */
  def commitCalledNanos: Long = synchronized { commitCalled }

  /** Set once by `TransactionImpl`: the age of the transaction counts from its commit, not the driver's creation */
  private[transaction] def markCommitCalled(at: Long): Unit = synchronized {
    if commitCalled == SlowOp.Unset && at != SlowOp.Unset then
      commitCalled = at
  }

  private def startNanos: Long = if commitCalled == SlowOp.Unset then createdNanos else commitCalled

  /** Age from `commitCalledNanos`, else from the driver's creation */
  def ageNanos(now: Long): Long = synchronized { now - startNanos }

  /** Number of retransmits so far, for the slow snapshot */
  protected def retryCount: Int = 0

  /** Milliseconds until the client gives up on the transaction, for the slow snapshot. None if it never does */
  protected def giveUpInMillis: Option[Long] = None

  /** The report line for this transaction if it is slow and due under `client.slowOps`. None once it is completed and
    * stopped, or when not due
    */
  private[internal] def slowSnapshot(now: Long): Option[String] = synchronized {
    if result.isCompleted && stopped.isCompleted then None
    else
      if throttle == null then throttle = new SlowOpThrottle(startNanos)
      if !throttle.due(client.slowOps, now) then None
      else Some(renderSnapshot(now))
  }

  /** The snapshot text, ignoring the throttle */
  protected def renderSnapshot(now: Long): String = synchronized {
    val stores = txd.allDataStores.toList.sortBy(s => (s.poolId.uuid.toString, s.poolIndex))
    val onePool = stores.map(_.poolId).distinct.size <= 1
    def name(s: StoreId): String = if onePool then s.poolIndex.toString else s.toString
    val state =
      if result.isCompleted then "outcome known from votes; waiting for the leader"
      else if votes.isEmpty then "waiting for votes"
      else "waiting for more votes"
    val voteText = stores.flatMap(s => votes.get(s).map(v =>
      s"${name(s)}=${v.disposition}@${(now - v.at) / 1_000_000L}ms ago")).mkString(",")
    val silent = stores.filterNot(votes.contains).map(name).mkString(",")
    val leader = name(StoreId(txd.primaryObject.poolId, txd.designatedLeaderUID))
    val giveUp = giveUpInMillis.map(ms => s"${math.max(0L, ms)}ms").getOrElse("n/a")
    s"SLOW TX ${txd.transactionId} age ${(now - startNanos) / 1_000_000L}ms: $state; votes $voteText; " +
      s"no reply: $silent; retransmits $retryCount; leader $leader; give-up in $giveUp; objects ${txd.shortString}"
  }

  protected val promise: Promise[ClientOutcome] = Promise()

  private val stoppedPromise: Promise[Unit] = Promise()
  private var votes = Map[StoreId, ClientTransactionDriver.Vote]()

  def result: Future[ClientOutcome] = promise.future

  /** Completes when the driver needs no more messages: the leader's TransactionResolved/TransactionFinalized arrived,
    * or it reached Unknown. A completion from votes alone does not complete it when the driver retransmits. This
    * driver does not retransmit, so it stops together with `result` */
  def stopped: Future[Unit] = stoppedPromise.future

  /** True when the driver keeps sending after `result` completes from votes (until `stop()`) */
  protected def retransmits: Boolean = false

  protected def stop(): Unit = synchronized { stoppedPromise.trySuccess(()) }

  def begin(): Unit = sendPrepareMessages()

  def shutdown(): Unit = {}

  /** An outcome opposite to the one already reached is a split decision (P19) and is logged as an error.
    * TransactionManager keeps a driver until it is `stopped`, so a leader's abort after a completion from commit votes
    * reaches here and is logged; once stopped by the leader's outcome the driver is forgotten, and a later conflicting
    * outcome is left to the stores and their drivers to detect
    */
  protected def complete(outcome: ClientOutcome): Unit = synchronized {
    promise.future.value.flatMap(_.toOption).foreach { first =>
      if (!ClientOutcome.sameConclusion(first, outcome) && first != ClientOutcome.Unknown &&
          outcome != ClientOutcome.Unknown)
        logger.error(s"Split decision: transaction ${txd.transactionId} concluded $first, then reported $outcome")
    }
    if (!promise.isCompleted) {
      logger.trace(s"Client Transaction Completed: ${txd.transactionId}")
      HLCTimestamp.update(txd.startTimestamp)
      promise.success(outcome)
      completedAt = nanoClock()
      logIfSlow(outcome)
    }
    if (!retransmits)
      stop()
  }

  private def logIfSlow(outcome: ClientOutcome): Unit =
    val policy = client.slowOps
    val total = completedAt - startNanos
    if policy.enabled && total >= policy.threshold.toNanos && client.slowCompletions.admit() then
      val phases = SlowOp.phases(startNanos, List("send" -> firstSent, "first vote" -> firstVote,
        "outcome from votes" -> outcomeFromVotes, "leader outcome" -> leaderOutcome, "completed" -> completedAt))
      logger.warn(s"SLOW TX ${txd.transactionId} completed $outcome in ${total / 1_000_000L}ms: $phases")

  def receive(finalized: TransactionFinalized): Unit = synchronized {
    if leaderOutcome == SlowOp.Unset then leaderOutcome = nanoClock()
    complete(ClientOutcome(finalized.committed, abortCause))
    stop()
  }

  def receive(resolved: TransactionResolved): Unit = synchronized {
    if leaderOutcome == SlowOp.Unset then leaderOutcome = nanoClock()
    complete(ClientOutcome(resolved.committed, abortCause))
    stop()
  }

  /** Records the store's first vote. Commit is final once every object has `writeThreshold` commit votes; abort votes
    * never complete the driver (abort comes only from the leader's TransactionResolved/TransactionFinalized) */
  def receive(vote: TransactionVote): Unit = synchronized {
    if (vote.disposition != TransactionDisposition.Undetermined)
      votes.get(vote.fromStore) match
        case Some(first) =>
          if (first.disposition != vote.disposition)
            logger.error(s"Store ${vote.fromStore} voted ${first.disposition}, then ${vote.disposition} on " +
              s"transaction ${txd.transactionId}; ignoring the later vote")
        case None =>
          val now = nanoClock()
          votes += vote.fromStore -> ClientTransactionDriver.Vote(vote.disposition, now, vote.stale)
          if firstVote == SlowOp.Unset then firstVote = now
          if (commitCertain)
            if outcomeFromVotes == SlowOp.Unset then outcomeFromVotes = nanoClock()
            complete(ClientOutcome.Committed)
  }

  /** What the abort votes received so far say about why the transaction aborted (AbortCause) */
  protected def abortCause: AbortCause = synchronized {
    val aborts = votes.valuesIterator.filter(_.disposition == TransactionDisposition.VoteAbort).toList
    if aborts.isEmpty then AbortCause.Unknown
    else if aborts.forall(_.stale) then AbortCause.Stale
    else AbortCause.Other
  }

  /** Every referenced object has at least its pool's writeThreshold commit votes */
  protected def commitCertain: Boolean = synchronized {
    txd.allReferencedObjectsSet.forall { ptr =>
      val ida = txd.poolIDAMap(ptr.poolId)
      val commits = (0 until ida.width).count { i =>
        votes.get(StoreId(ptr.poolId, i.toByte)).exists(_.disposition == TransactionDisposition.VoteCommit)
      }
      commits >= ida.writeThreshold
    }
  }

  protected def sendPrepareMessages(): Unit = {
    val isCompleted = synchronized {
      if firstSent == SlowOp.Unset then firstSent = nanoClock()
      stopped.isCompleted
    }

    if (!isCompleted) {
      val poolId = txd.primaryObject.poolId

      val fromStore = StoreId(poolId, txd.designatedLeaderUID)

      txd.allDataStores.foreach { toStore =>

        val transactionData = updateData.getOrElse(toStore, TransactionData(Nil))

        val initialPrepare = TxPrepare(toStore, fromStore, txd, ProposalId.initialProposal(txd.designatedLeaderUID),
          transactionData.localUpdates, fromClient = true)

        client.messenger.sendTransactionMessage(initialPrepare)
      }
    }
  }
}

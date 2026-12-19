package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.client.{AspenClient, FinalizationAction, FinalizationActionFactory}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.TransactionDescription
import io.github.aspen_ddp.aspen.server
import io.github.aspen_ddp.aspen.server.network.Messenger
import io.github.aspen_ddp.aspen.server.transaction.TransactionFinalizer

import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

object RegisteredTransactionFinalizerFactory {

  /** Runs a committed transaction's finalization actions. Every action, the MissedUpdateFinalizationAction (the
    * marker) included, executes at once and in parallel (those of a limited class once their gate admits them,
    * FinalizationGates; the marker is never limited), so the stores that missed the transaction are marked for
    * repair whatever the other actions do, even while one of them retries for a long time (transaction-recovery 4.4).
    * `complete` covers all of them, and `cancel` cancels all of them.
    *
    * Invariant: a durable UnackedCommits entry implies the transaction committed, and nothing more: the other actions
    * may still be running, or may have failed, to be run again by a fresh finalizer. What implies that every action is
    * done is an acceptor having forgotten the transaction. A driver sends TxFinalized only once a finalizer's
    * `complete` has succeeded, so once every action, the marker's writes in every pool included, is done. An acceptor
    * forgets a committed transaction only on TxFinalized, or on a late outcome, which itself follows TxFinalized;
    * finding its UnackedCommits entry (Tx.unackedCommitFound) applies the update but keeps the Tx until then, and an
    * expiry Discard needs a quorum that forgot it. A late commit (TransactionDriver.resolveLate) relies on this when it
    * runs none of the actions.
    *
    * Each retry of a failed finalizer runs the marker again; its writes are idempotent.
    *
    * An action whose `execute()` throws is a failed action, like one that could not be created (`Finalizer.of`): the
    * throw never escapes the constructor, so the finalizer exists, the actions after it still execute, and the marker
    * still receives voters and commit errors and is cancelled with the others.
    *
    * The marker receives `updateCommitErrors` and `commitVoters` right after the finalizer is created, before its
    * `errorTimeout` lets it write, and keeps later updates.
    *
    * `complete` settles once every action has settled: it fails with the first failure, or succeeds if none failed. It
    * relies on every action settling (an action that gives up fails its `complete`, never leaves it pending); failing
    * earlier would let the driver cancel the marker before it writes. The driver then starts a fresh finalizer
    * (FinalizerRunner.start).
    */
  class Finalizer(val actions: List[FinalizationAction], gates: Option[FinalizationGates] = None)
                 (using ec: ExecutionContext) extends TransactionFinalizer {

    /** Set by `cancel`: an action still waiting for its gate then never executes */
    private val cancelled = new AtomicBoolean(false)

    private def run(a: FinalizationAction): Future[Try[Unit]] =
      try
        a.execute()
        a.complete.transform(t => Success(t))
      catch case NonFatal(err) => Future.successful(Failure(err))

    /** Each action's settlement: its `complete`, or the failure its `execute()` threw. An action of a limited class
      * executes once its gate admits it (FinalizationGates) and holds its place until it settles: a cancelled one keeps
      * running to its end, as every action but the marker does. One cancelled before its turn never executes and
      * settles failed; it is at-least-once, and a cancel means another finalizer runs it, or the transaction was
      * finalized
      */
    private val settled: List[Future[Try[Unit]]] = actions.map { a =>
      gates.flatMap(_.gateOf(a)) match
        case None => run(a)
        // Admitted at once, the action executes here, as an ungated one does: in the finalizer's constructor
        case Some(gate) if gate.tryAcquire() =>
          run(a).andThen(_ => gate.release())
        case Some(gate) =>
          gate.acquire().flatMap { _ =>
            val result =
              if cancelled.get then
                Future.successful(Failure(new CancellationException("cancelled before its turn")))
              else run(a)
            result.andThen(_ => gate.release())
          }
    }

    val complete: Future[Unit] =
      Future.sequence(settled).flatMap { results =>
        results.collectFirst { case Failure(err) => err } match
          case Some(err) => Future.failed(err)
          case None => Future.unit
      }

    def updateCommitErrors(commitErrors: Map[StoreId, List[ObjectId]], keptForReplay: Set[StoreId]): Unit = {
      actions.foreach(_.updateCommitErrors(commitErrors, keptForReplay))
    }

    override def commitVoters(voters: Option[Set[StoreId]], incarnations: Map[StoreId, StoreIncarnation]): Unit =
      actions.foreach(_.commitVoters(voters, incarnations))

    override def handedOffStores: Set[StoreId] = actions.flatMap(_.handedOffStores).toSet

    def debugStatus: List[(String, Boolean)] = {
      actions.map(f => (f.getClass.getSimpleName, f.complete.isCompleted))
    }

    def cancel(): Unit =
      cancelled.set(true)
      actions.foreach(_.cancel())
  }

  object Finalizer:
    /** A finalizer over actions some of which could not be created (an unknown type, or a factory that threw): each
      * such action is a failed one, so the others, the marker included, still run, and the driver's failure path
      * retries the whole finalizer with backoff, logged
      */
    def of(actions: List[Try[FinalizationAction]], gates: Option[FinalizationGates] = None)
          (using ExecutionContext): Finalizer =
      new Finalizer(actions.map {
        case Success(a) => a
        case Failure(err) => new FailedFinalizationAction(err)
      }, gates)

    /** Stands for an action that could not be created: it fails at once */
    private final class FailedFinalizationAction(err: Throwable) extends FinalizationAction:
      def complete: Future[Unit] = Future.failed(err)
      def execute(): Unit = ()
}

/** One per host: its gates limit the finalization actions running at once across all its finalizers */
class RegisteredTransactionFinalizerFactory(val client: AspenClient,
                                            val gates: FinalizationGates =
                                              new FinalizationGates(FinalizationGates.DefaultPerType))
  extends TransactionFinalizer.Factory {
  def create(txd: TransactionDescription, messenger: Messenger): TransactionFinalizer = {
    val actions = txd.finalizationActions.map { sfa =>
      Try {
        val f = client.typeRegistry.getType[FinalizationActionFactory](sfa.typeId.uuid).getOrElse(
          throw new NoSuchElementException(s"Unknown finalization action type ${sfa.typeId.uuid}"))
        f.createFinalizationAction(client, txd, sfa.data)
      }
    }

    server.RegisteredTransactionFinalizerFactory.Finalizer.of(actions, Some(gates))(using client.clientContext)
  }
}

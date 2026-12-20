package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.client.FinalizationAction
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateFinalizationAction
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation}
import io.github.aspen_ddp.aspen.server.RegisteredTransactionFinalizerFactory.Finalizer
import io.github.aspen_ddp.aspen.server.transaction.TransactionDriverSuite
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.{ExecutionContext, Future, Promise}

object RegisteredTransactionFinalizerSuite:
  /** Runs callbacks inline, so completions are observable without waiting */
  given ExecutionContext with
    def execute(runnable: Runnable): Unit = runnable.run()
    def reportFailure(cause: Throwable): Unit = throw cause

  class StubAction extends FinalizationAction:
    val done: Promise[Unit] = Promise()
    var executed = false
    var cancelled = false
    def complete: Future[Unit] = done.future
    def execute(): Unit = executed = true
    override def cancel(): Unit = cancelled = true

  private val txd =
    import TransactionDriverSuite.*
    mktxd(simpleObj, DataUpdate(simpleObj, rev, DataUpdateOperation.Overwrite) :: Nil)

  /** A real MissedUpdateFinalizationAction (so the Finalizer identifies it by type) whose execute is only recorded.
    * Its constructor touches no client state
    */
  class StubMarker extends MissedUpdateFinalizationAction(null, txd):
    val done: Promise[Unit] = Promise()
    var executed = false
    var cancelled = false
    var errors: List[Map[StoreId, List[ObjectId]]] = Nil
    var voters: List[Option[Set[StoreId]]] = Nil
    var owed: Set[StoreId] = Set()
    override def handedOffStores: Set[StoreId] = owed
    override def complete: Future[Unit] = done.future
    override def execute(): Unit = executed = true
    override def cancel(): Unit = cancelled = true
    override def updateCommitErrors(commitErrors: Map[StoreId, List[ObjectId]], keptForReplay: Set[StoreId]): Unit = errors = commitErrors :: errors
    override def commitVoters(voters: Option[Set[StoreId]], incarnations: Map[StoreId, StoreIncarnation]): Unit =
      this.voters = voters :: this.voters

class RegisteredTransactionFinalizerSuite extends AnyFunSuite with Matchers:
  import RegisteredTransactionFinalizerSuite.{*, given}

  test("the missed-update marker executes at once with the other actions, and complete waits for all") {
    val a = new StubAction
    val b = new StubAction
    val marker = new StubMarker
    val f = new Finalizer(List(a, marker, b))

    a.executed should be (true)
    b.executed should be (true)
    marker.executed should be (true)

    // Commit errors and voters given after the marker executes reach it
    val errors = Map(TransactionDriverSuite.ds0 -> List.empty[ObjectId])
    f.commitVoters(Some(Set(TransactionDriverSuite.ds0)), Map())
    f.updateCommitErrors(errors, Set())
    marker.voters should be (List(Some(Set(TransactionDriverSuite.ds0))))
    marker.errors should be (List(errors))

    marker.done.success(())
    a.done.success(())
    f.complete.isCompleted should be (false)
    b.done.success(())
    f.complete.value should be (Some(scala.util.Success(())))
  }

  // An action that never settles (one retrying through an outage) does not hold up the
  // marker, so the stores that missed the transaction are repaired meanwhile
  test("an action that never settles does not keep the marker from executing, and complete waits for it") {
    val stuck = new StubAction
    val marker = new StubMarker
    val f = new Finalizer(List(stuck, marker))

    marker.executed should be (true)
    marker.done.success(())
    f.complete.isCompleted should be (false)
  }

  test("a failed action fails complete only after the marker settles") {
    val a = new StubAction
    val b = new StubAction
    val marker = new StubMarker
    val f = new Finalizer(List(a, marker, b))

    val err = new Exception("action failed")
    b.done.failure(err)
    a.done.success(())
    f.complete.isCompleted should be (false)

    marker.done.success(())
    f.complete.value should be (Some(scala.util.Failure(err)))
  }

  test("an action that cannot be created is a failed action, and the marker still runs") {
    val a = new StubAction
    val marker = new StubMarker
    val err = new NoSuchElementException("unknown finalization action type")
    val f = Finalizer.of(List(scala.util.Success(a), scala.util.Failure(err), scala.util.Success(marker)))

    a.executed should be (true)
    marker.executed should be (true)
    a.done.success(())
    marker.done.success(())
    f.complete.value should be (Some(scala.util.Failure(err)))
  }

  test("a failed marker fails complete") {
    val a = new StubAction
    val marker = new StubMarker
    val f = new Finalizer(List(a, marker))

    a.done.success(())
    marker.executed should be (true)
    val err = new Exception("marker gave up")
    marker.done.failure(err)
    f.complete.value should be (Some(scala.util.Failure(err)))
  }

  test("cancel cancels every action, the marker included") {
    val a = new StubAction
    val marker = new StubMarker
    val f = new Finalizer(List(a, marker))

    f.cancel()
    a.cancelled should be (true)
    marker.cancelled should be (true)
  }

  test("a finalizer reports the stores its marker owes, and none without a marker") {
    val m = new StubMarker
    m.owed = Set(TransactionDriverSuite.ds0, TransactionDriverSuite.ds1)
    val f = new Finalizer(List(new StubAction, m))
    f.handedOffStores should be (m.owed)
    new Finalizer(List(new StubAction)).handedOffStores should be (Set())
  }

  // A throw from execute() must not escape the constructor: the marker before it has already scheduled its mark, and
  // a failed creation would leave it without voters or commit errors, uncancelled
  test("an action whose execute throws is a failed action: the finalizer is created and keeps the marker") {
    val marker = new StubMarker
    val err = new IllegalStateException("execute failed")
    val thrower = new StubAction:
      override def execute(): Unit = throw err
    val after = new StubAction
    val f = new Finalizer(List(marker, thrower, after))

    marker.executed should be (true)
    after.executed should be (true)

    val errors = Map(TransactionDriverSuite.ds0 -> List.empty[ObjectId])
    f.commitVoters(Some(Set(TransactionDriverSuite.ds0)), Map())
    f.updateCommitErrors(errors, Set())
    marker.voters should be (List(Some(Set(TransactionDriverSuite.ds0))))
    marker.errors should be (List(errors))

    after.done.success(())
    f.complete.isCompleted should be (false)
    marker.done.success(())
    f.complete.value should be (Some(scala.util.Failure(err)))

    f.cancel()
    marker.cancelled should be (true)
  }

  // FinalizationGates: a burst of finalizers runs at most `perType` actions of a limited class at once; the marker and
  // unlimited classes never wait
  class LimitedStub(key: Any = "p") extends StubAction:
    override def limitKey: Option[Any] = Some(key)
  class OtherStubAction extends LimitedStub

  test("actions of one class with different keys never queue behind one another") {
    val gates = new FinalizationGates(1)
    val p1 = List(new LimitedStub("pool-1"), new LimitedStub("pool-1"))
    val p2 = new LimitedStub("pool-2")
    (p1 :+ p2).foreach(a => new Finalizer(List(a), Some(gates)))
    p1.map(_.executed) should be (List(true, false))
    p2.executed should be (true)
    p1.head.done.success(())
    p1(1).executed should be (true)
  }

  class OneAtATimeStub(key: Any = "tree") extends LimitedStub(key):
    override def limitOneAtATime: Boolean = true

  test("actions limited one at a time run one per key, whatever perType is") {
    val gates = new FinalizationGates(4)
    val as = List.fill(3)(new OneAtATimeStub)
    val elsewhere = new OneAtATimeStub("other tree")
    (as :+ elsewhere).foreach(a => new Finalizer(List(a), Some(gates)))
    as.map(_.executed) should be (List(true, false, false))
    elsewhere.executed should be (true)
    as.head.done.success(())
    as.map(_.executed) should be (List(true, true, false))
    as(1).done.success(())
    as(2).executed should be (true)
  }

  test("an action of a class that does not ask for a limit is never gated") {
    val gates = new FinalizationGates(1)
    new Finalizer(List(new LimitedStub), Some(gates))
    val free = List.fill(3)(new StubAction)
    free.foreach(a => new Finalizer(List(a), Some(gates)))
    free.map(_.executed) should be (List(true, true, true))
    gates.gateOf(free.head) should be (None)
  }

  test("gates run at most perType actions of a class at once, in arrival order, each class on its own") {
    val gates = new FinalizationGates(2)
    val as = List.fill(4)(new LimitedStub)
    val other = new OtherStubAction
    val finalizers = as.map(a => new Finalizer(List(a), Some(gates))) :+ new Finalizer(List(other), Some(gates))

    as.map(_.executed) should be (List(true, true, false, false))
    other.executed should be (true)

    as(1).done.success(())
    as.map(_.executed) should be (List(true, true, true, false))
    finalizers(1).complete.isCompleted should be (true)

    as(0).done.failure(new Exception("gave up"))
    as(3).executed should be (true)
    gates.gateOf(as(0)).get.holding should be (2)

    as(2).done.success(())
    as(3).done.success(())
    other.done.success(())
    gates.gateOf(as(0)).get.holding should be (0)
    gates.gateOf(other).get.holding should be (0)
  }

  test("the marker is never gated: it executes while its finalizer's other action waits") {
    val gates = new FinalizationGates(1)
    val holder = new LimitedStub
    new Finalizer(List(holder), Some(gates))
    val waiting = new LimitedStub
    val marker = new StubMarker
    val f = new Finalizer(List(waiting, marker), Some(gates))

    marker.executed should be (true)
    waiting.executed should be (false)
    gates.gateOf(marker) should be (None)

    marker.done.success(())
    holder.done.success(())
    waiting.executed should be (true)
    waiting.done.success(())
    f.complete.value should be (Some(scala.util.Success(())))
  }

  test("an action cancelled before its turn never executes, settles failed and gives its place on") {
    val gates = new FinalizationGates(1)
    val holder = new LimitedStub
    new Finalizer(List(holder), Some(gates))
    val cancelledAction = new LimitedStub
    val f = new Finalizer(List(cancelledAction), Some(gates))
    val next = new LimitedStub
    new Finalizer(List(next), Some(gates))

    f.cancel()
    cancelledAction.cancelled should be (true)
    holder.done.success(())
    cancelledAction.executed should be (false)
    f.complete.value.exists(_.isFailure) should be (true)
    next.executed should be (true)
  }

  test("a running action that is cancelled keeps its place until it settles") {
    val gates = new FinalizationGates(1)
    val running = new LimitedStub
    val f = new Finalizer(List(running), Some(gates))
    val next = new LimitedStub
    new Finalizer(List(next), Some(gates))

    f.cancel()
    next.executed should be (false)
    running.done.success(())
    next.executed should be (true)
  }

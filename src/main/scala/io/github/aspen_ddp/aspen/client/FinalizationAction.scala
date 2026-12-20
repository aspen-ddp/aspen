package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import scribe.Logging

import scala.concurrent.Future

trait FinalizationAction extends Logging {

  def complete: Future[Unit]

  def execute(): Unit

  /** Called each time an TxCommitted message is received from a new peer. The provided map contains the
    * aggregated content from all previously-received TxCommitted messages. The list of UUIDs contains the
    * object UUIDs that could not be updated as part of the transaction due to transaction requirement
    * mismatches. Mostly likely, the object copy/slices on those stores will need to be repaired.
    *
    * Finalizers are created immediately upon reaching the threshold commit requirement. Finalizers
    * that depend on knowing which peers have successfully processed the transaction (as indicated by
    * them sending Accepted messages) may delay action for some time to receive additional notifications
    * via this callback.
    *
    * `keptForReplay` holds every store whose TxCommitted said it keeps the transaction's CRL state for a reload to
    * replay (a failed backend commit): it reported, but it still owes the transaction its replay
    */
  def updateCommitErrors(commitErrors: Map[StoreId, List[ObjectId]], keptForReplay: Set[StoreId]): Unit = ()

  /** Called once, right after creation, with the stores whose commit votes the driver counted towards a write
    * threshold of every object, or None when it learned the outcome without counting them (another driver's
    * resolution, or a recovered accepted value). `incarnations` holds the incarnation of every store the driver heard
    * from in any prepare reply, whatever `voters` is; a store absent from it never answered this driver
    */
  def commitVoters(voters: Option[Set[StoreId]], incarnations: Map[StoreId, StoreIncarnation]): Unit = ()

  /** The stores this action has handed UnackedCommits entries for to be written (the planned set), whatever the write's
    * outcome. Empty until it hands them off, and for good if `cancel` came first: from then on nothing is written. So a
    * caller that cancels and then reads this has every store that may get an entry. Once `complete` has succeeded,
    * the entries are durable
    */
  def handedOffStores: Set[StoreId] = Set()

  def debugStatus: (String, Boolean) = synchronized {
    (this.getClass.toString, complete.isCompleted)
  }

  /** Called when a TxFinalized message is received. */
  def cancel(): Unit = ()

  /** Some key when a host limits how many actions of this class and key execute at once (server.FinalizationGates),
    * the others waiting their turn; None (the default) for no limit. For an action whose transactions all update one
    * shared object and whose attempts hold much memory while they wait on it, so that a burst of them would exhaust
    * the heap. The key names what its transactions write (the pool whose tree it updates): actions of different keys
    * never queue behind one another, so one writing a higher admission tier never waits for one writing a lower, and
    * an unavailable pool holds only its own actions' places. An action may run late, after other actions of its
    * transaction or of others, at least once
    */
  def limitKey: Option[Any] = None

  /** With a limitKey: true when the actions of this class and key execute one at a time on a host, rather than up to
    * its finalization concurrency. For actions whose transactions all write one object, so that they can only commit
    * one after another: run together, all but one abort each round and back off, each further than the last, and the
    * last of a burst waits out a long backoff after the others are done (TKVL's upper-tier inserts,
    * SplitFinalizationAction). Taken from the first action of its class and key the host sees
    */
  def limitOneAtATime: Boolean = false
}

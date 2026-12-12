package io.github.aspen_ddp.aspen.client.internal

import io.github.aspen_ddp.aspen.client.WriteHold
import io.github.aspen_ddp.aspen.common.network.{AdmitWrites, ClientId, ClientRequest, OpenWriteHold, ReleaseWriteHold,
  WriteHoldOpened, WritesDrained}
import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.util.BackgroundTaskManager

import java.util.UUID
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}

object WriteHoldSession:
  /** The period at which requests are resent to the stores that have not answered them */
  val ResendPeriod: FiniteDuration = FiniteDuration(100, MILLISECONDS)

/** The client side of a write hold on `objectId` (`OpenWriteHold`, `AdmitWrites`, `ReleaseWriteHold`). Requests go to
  * every store of the pool's IDA and are resent every `ResendPeriod` to the stores that have not answered, until
  * answered or released. `start` supplies the stores, as the pool's IDA is not known until it is resolved; a release
  * before `start` stops the session before it sends anything. Modelled on `CurrentAllocationsQuery`.
  */
private[client] final class WriteHoldSession(clientId: ClientId,
                                             send: ClientRequest => Unit,
                                             tasks: BackgroundTaskManager,
                                             objectId: ObjectId,
                                             exempt: Set[TransactionId],
                                             limit: FiniteDuration,
                                             onDone: UUID => Unit) extends WriteHold:

  val holdId: UUID = UUID.randomUUID()

  private val openedPromise: Promise[Set[TransactionId]] = Promise()
  private val admitPromise: Promise[Unit] = Promise()

  private var stores: List[StoreId] = Nil
  private var needed: Int = 0
  private var started = false
  private var released = false
  private var openReplies: Map[StoreId, Set[TransactionId]] = Map()
  private var admitted: Option[Set[TransactionId]] = None
  private var drained: Set[StoreId] = Set()
  private var resend: BackgroundTaskManager.ScheduledTask = BackgroundTaskManager.NoTask

  def opened: Future[Set[TransactionId]] = openedPromise.future

  /** Begins sending to `stores`, `needed` of whose answers complete the futures */
  def start(storeIds: List[StoreId], neededAnswers: Int): Unit =
    val go = synchronized:
      if released || started then
        false
      else
        started = true
        stores = storeIds
        needed = neededAnswers
        true
    if go then
      val task = tasks.retryWithExponentialBackoff(tryNow = true, WriteHoldSession.ResendPeriod,
        WriteHoldSession.ResendPeriod)(resendUnanswered())
      synchronized:
        if released then task.cancel() else resend = task

  /** The session cannot start (its pool's IDA is unknown): both futures fail with `cause` */
  def fail(cause: Throwable): Unit =
    synchronized { released = true }
    onDone(holdId)
    openedPromise.tryFailure(cause)
    admitPromise.tryFailure(cause)

  def admit(txids: Set[TransactionId]): Future[Unit] =
    val sendNow = synchronized:
      if admitted.isDefined then
        throw new IllegalStateException(s"Write hold $holdId already admitted writers")
      admitted = Some(txids)
      started && !released
    if sendNow then
      resendUnanswered()
    admitPromise.future

  def release(): Unit =
    val targets = synchronized:
      if released then
        Nil
      else
        released = true
        resend.cancel()
        stores
    onDone(holdId)
    targets.foreach(s => send(ReleaseWriteHold(s, clientId, holdId)))

  def receive(m: WriteHoldOpened): Unit =
    val done = synchronized:
      if stores.contains(m.fromStore) then
        // Recorded even after `opened` completed: a store that answered is no longer resent the open
        val before = openReplies.size
        openReplies += m.fromStore -> m.inFlight
        if before < needed && openReplies.size >= needed then Some(openReplies.valuesIterator.flatten.toSet) else None
      else
        None
    done.foreach(openedPromise.trySuccess)

  def receive(m: WritesDrained): Unit =
    val done = synchronized:
      if stores.contains(m.fromStore) && admitted.isDefined then
        drained += m.fromStore
        drained.size >= needed
      else
        false
    if done then
      admitPromise.trySuccess(())

  /** One send round: to every store that owes an answer. Returns true once released, ending the retry loop */
  private def resendUnanswered(): Boolean =
    val (isReleased, opens, admits) = synchronized:
      (released, stores.filterNot(openReplies.contains), admitted.map(a => (stores.filterNot(drained.contains), a)))
    if !isReleased then
      opens.foreach(s => send(OpenWriteHold(s, clientId, holdId, objectId, exempt, limit.toMillis)))
      admits.foreach((waiting, a) => waiting.foreach(s => send(AdmitWrites(s, clientId, holdId, a))))
    isReleased

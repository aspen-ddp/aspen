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
import scala.concurrent.duration.{FiniteDuration, MILLISECONDS}
import scala.util.control.NonFatal

object WriteHoldSession:
  /** The period at which requests are resent to the stores that have not answered them */
  val ResendPeriod: FiniteDuration = FiniteDuration(100, MILLISECONDS)

  /** `opened` failed: fewer than the needed stores answered the open within its `openWait` */
  final case class OpenTimedOut(holdId: UUID, answered: Int, needed: Int, openWait: FiniteDuration)
    extends Exception(s"write hold $holdId: $answered of the needed $needed stores opened it within $openWait")

  /** `admit` failed at once: fewer than the needed stores count toward the drain once `drainExcluding` is left out */
  final case class TooFewDrainingStores(holdId: UUID, eligible: Int, needed: Int)
    extends Exception(s"write hold $holdId: only $eligible stores count toward its drain, $needed needed")

/** The client side of a write hold on `objectId` (`OpenWriteHold`, `AdmitWrites`, `ReleaseWriteHold`). Requests go to
  * every store of the pool's IDA and are resent every `ResendPeriod` to the stores that have not answered, until
  * answered or released. `start` supplies the stores, as the pool's IDA is not known until it is resolved; a release
  * before `start` stops the session before it sends anything. Modelled on `CurrentAllocationsQuery`.
  *
  * `opened` waits for every store until `openWait` has passed since `start`, then completes at `needed` answers (or
  * fails if fewer answered). An open reply that arrives after `admit` and names writers not yet admitted admits them
  * too: every store is sent the union, and the drain starts over. The drain counts only stores other than
  * `drainExcluding` (the behind store a repair targets: it holds no locks, so its drain says nothing).
  */
private[client] final class WriteHoldSession(clientId: ClientId,
                                             send: ClientRequest => Unit,
                                             tasks: BackgroundTaskManager,
                                             objectId: ObjectId,
                                             exempt: Set[TransactionId],
                                             limit: FiniteDuration,
                                             openWait: FiniteDuration,
                                             drainExcluding: Option[StoreId],
                                             onDone: UUID => Unit) extends WriteHold:

  val holdId: UUID = UUID.randomUUID()

  private val openedPromise: Promise[Set[TransactionId]] = Promise()
  private val admitPromise: Promise[Unit] = Promise()

  private var stores: List[StoreId] = Nil
  private var needed: Int = 0
  private var started = false
  private var released = false
  private var openWaitElapsed = false
  private var openReplies: Map[StoreId, Set[TransactionId]] = Map()
  private var admitted: Option[Set[TransactionId]] = None
  private var drained: Set[StoreId] = Set()
  private var resend: BackgroundTaskManager.ScheduledTask = BackgroundTaskManager.NoTask
  private var openTimer: BackgroundTaskManager.ScheduledTask = BackgroundTaskManager.NoTask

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
      val timer = tasks.schedule(openWait)(openWaitPassed())
      val task = tasks.retryWithExponentialBackoff(tryNow = true, WriteHoldSession.ResendPeriod,
        WriteHoldSession.ResendPeriod)(resendUnanswered())
      synchronized:
        if released then
          timer.cancel()
          task.cancel()
        else
          openTimer = timer
          resend = task
      checkDrainable()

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
    checkDrainable()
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
        openTimer.cancel()
        stores
    onDone(holdId)
    // Best effort, and one failed send must not keep the others from being sent
    targets.foreach: s =>
      try send(ReleaseWriteHold(s, clientId, holdId))
      catch case NonFatal(_) => ()

  def receive(m: WriteHoldOpened): Unit =
    val (done, admitMore) = synchronized:
      if stores.contains(m.fromStore) then
        // Recorded even after `opened` completed: a store that answered is no longer resent the open
        openReplies += m.fromStore -> m.inFlight
        val done =
          if openReplies.size == stores.size || (openWaitElapsed && openReplies.size >= needed) then
            Some(openReplies.valuesIterator.flatten.toSet)
          else
            None
        // A late reply's new writers are admitted too, at every store, and every drain is asked for again
        val admitMore = admitted match
          case Some(a) if !m.inFlight.subsetOf(a) =>
            admitted = Some(a ++ m.inFlight)
            drained = Set()
            !released
          case _ => false
        (done, admitMore)
      else
        (None, false)
    done.foreach(openedPromise.trySuccess)
    if admitMore then
      resendUnanswered()

  def receive(m: WritesDrained): Unit =
    val done = synchronized:
      if stores.contains(m.fromStore) && admitted.isDefined then
        drained += m.fromStore
        drained.count(s => !drainExcluding.contains(s)) >= needed
      else
        false
    if done then
      admitPromise.trySuccess(())

  /** `openWait` has passed: `opened` completes with the answers so far, or fails if too few answered */
  private def openWaitPassed(): Unit =
    val outcome = synchronized:
      openWaitElapsed = true
      if openReplies.size >= needed then Right(openReplies.valuesIterator.flatten.toSet)
      else Left(WriteHoldSession.OpenTimedOut(holdId, openReplies.size, needed, openWait))
    outcome match
      case Right(inFlight) => openedPromise.trySuccess(inFlight)
      case Left(err) => openedPromise.tryFailure(err)

  /** Fails the admit at once if, once started and admitted, too few stores count toward the drain */
  private def checkDrainable(): Unit =
    val failure = synchronized:
      val eligible = stores.count(s => !drainExcluding.contains(s))
      if started && admitted.isDefined && eligible < needed then
        Some(WriteHoldSession.TooFewDrainingStores(holdId, eligible, needed))
      else
        None
    failure.foreach(admitPromise.tryFailure)

  /** One send round: to every store that owes an answer. Returns true once released, ending the retry loop */
  private def resendUnanswered(): Boolean =
    val (isReleased, opens, admits) = synchronized:
      (released, stores.filterNot(openReplies.contains), admitted.map(a => (stores.filterNot(drained.contains), a)))
    if !isReleased then
      opens.foreach(s => send(OpenWriteHold(s, clientId, holdId, objectId, exempt, limit.toMillis)))
      admits.foreach((waiting, a) => waiting.foreach(s => send(AdmitWrites(s, clientId, holdId, a))))
    isReleased

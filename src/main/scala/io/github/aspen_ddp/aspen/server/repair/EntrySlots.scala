package io.github.aspen_ddp.aspen.server.repair

import scala.concurrent.{ExecutionContext, Future, Promise}

/** Bounds how many entries one walk of a scan repairs at once. Used by that walk alone, which waits for the future of
  * each call before it makes the next.
  *
  * @param limit the most entries at once
  */
private[repair] final class EntrySlots(limit: Int)(using ec: ExecutionContext):

  private var inUse = 0
  /** The caller's one wait, and how many slots may still be in use when it ends */
  private var waiting: Option[(Int, Promise[Unit])] = None

  /** Completes once a slot was free and `work` has started in it. `work` holds the slot until it settles, whatever its
    * outcome, which is not reported here
    */
  def start(work: => Future[Unit]): Future[Unit] =
    untilInUse(limit - 1).map: _ =>
      synchronized { inUse += 1 }
      Future.delegate(work).onComplete(_ => release())

  /** Completes once all work started has settled */
  def drained: Future[Unit] = untilInUse(0)

  private def untilInUse(most: Int): Future[Unit] = synchronized:
    if inUse <= most then
      Future.unit
    else
      val promise = Promise[Unit]()
      waiting = Some((most, promise))
      promise.future

  private def release(): Unit =
    val ready = synchronized:
      inUse -= 1
      waiting match
        case Some((most, promise)) if inUse <= most =>
          waiting = None
          Some(promise)
        case _ => None
    // Completed outside the lock: its callbacks may run on this thread
    ready.foreach(_.success(()))

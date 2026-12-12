package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import java.util.UUID
import scala.concurrent.Future

/** A write hold on one object, open at its stores (repair-process 8.4): the stores withhold their votes of new
  * writers of the object, so a repair proof can commit. `opened` is bounded by the hold's `openWait`; the drain is not
  * time-bounded: a caller bounds its own waits and always calls `release()`.
  */
trait WriteHold:
  def holdId: UUID

  /** The transactions the stores have in flight on the object (the union of the `inFlight` answers): once every store
    * opened the hold, or once `openWait` has passed and a write threshold of them did. Fails at `openWait` if fewer
    * answered */
  def opened: Future[Set[TransactionId]]

  /** Lets `txids` vote, and completes once a write threshold of stores, the excluded one (`drainExcluding`) not
    * counted, report the object drained. An open reply arriving later admits its new writers too and restarts the
    * drain. Fails at once if too few stores besides the excluded one exist. At most once per hold */
  def admit(txids: Set[TransactionId]): Future[Unit]

  /** Ends the hold: sends `ReleaseWriteHold` to every store, best effort, and stops all resends. Never throws */
  def release(): Unit

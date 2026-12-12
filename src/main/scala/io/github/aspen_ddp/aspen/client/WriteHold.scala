package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import java.util.UUID
import scala.concurrent.Future

/** A write hold on one object, open at its stores (repair-process 8.4): the stores withhold their votes of new
  * writers of the object, so a repair proof can commit. The futures are not time-bounded: a caller bounds its own
  * waits and always calls `release()`.
  */
trait WriteHold:
  def holdId: UUID

  /** The transactions the stores have in flight on the object (the union of `inFlight` from a write threshold of
    * stores), once a write threshold of them have opened the hold */
  def opened: Future[Set[TransactionId]]

  /** Lets `txids` vote, and completes once a write threshold of stores report them drained. At most once per hold */
  def admit(txids: Set[TransactionId]): Future[Unit]

  /** Ends the hold: sends `ReleaseWriteHold` to every store, best effort, and stops all resends */
  def release(): Unit

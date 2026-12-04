package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.store.{StoreId, StoreIncarnation}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId

import scala.util.Try

/** What a UnackedCommits lookup found: no entry, or an entry naming the incarnation of the store whose vote counted
  * (None: unknown, the driver never heard from the store, which a store holding its own commit vote applies like its
  * own incarnation). See Frontend.unackedLookupComplete
  */
enum UnackedLookupResult:
  case Absent
  case Found(incarnation: Option[StoreIncarnation])

/** Looks up a store's UnackedCommits entry for a transaction, and gives `answer` the result: Success(Absent or Found)
  * or a Failure. `answer` may be called from any thread. It belongs to the Frontend that made the lookup: it posts the
  * result to that Frontend's store executor (Frontend.post), and a store replaced since drops it, so an answer read for
  * a Frontend gone by then is never taken by its successor. `requestId` identifies the lookup within its Frontend.
  *
  * Stores have no client, so the Host supplies this (Host.unackedLookup). A recovered commit vote uses it to learn
  * that its transaction committed and was forgotten while the store was down. See Frontend.requestUnackedLookup
  */
trait UnackedCommitLookup:
  def lookup(storeId: StoreId, transactionId: TransactionId, requestId: Long,
             answer: Try[UnackedLookupResult] => Unit): Unit

object UnackedCommitLookup:
  /** For tests and stores without a host: never answers */
  val Never: UnackedCommitLookup = (_, _, _, _) => ()

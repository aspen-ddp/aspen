package io.github.aspen_ddp.aspen.server.repair

import scala.concurrent.ExecutionContext

/** What the repairs of one store share, whether of a scan's entries or of a bootstrap sweep's nodes. RepairService
  * keeps one per store across its scans, beside the store's DeferralState.
  *
  * @param deadlines bounds each step of the entry deletes
  */
final class StoreRepairState(deadlines: RepairDeadlines)(using ec: ExecutionContext):
  /** The objects being repaired */
  val claims: ObjectClaims = ObjectClaims()
  /** Deletes the store's repaired ErrorTree entries */
  val errorDeleter: EntryDeleter = EntryDeleter(deadlines)
  /** Deletes the store's repaired UnackedCommits entries */
  val unackedDeleter: EntryDeleter = EntryDeleter(deadlines)

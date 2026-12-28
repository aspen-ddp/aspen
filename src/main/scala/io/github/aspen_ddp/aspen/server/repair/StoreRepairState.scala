package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.concurrent.ConcurrentHashMap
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
  /** Where the walk of the store's ErrorTree entries is. Its `min` is below every key, and the scan starts no lower
    * than the store's own entries
    */
  val errorLap: Lap = Lap(Key.AbsoluteMinimum)
  /** The UnackedCommits entries whose objects a scan is repairing, each with that scan's part of the lap. Such an entry
    * runs on after its scan's deadline, so a later scan may reach it, and leaves it alone
    */
  val unackedUnderWay: ConcurrentHashMap[Key, Lap.Part] = ConcurrentHashMap()
  /** Where the walk of the store's UnackedCommits entries is */
  val unackedLap: Lap = Lap(Key.AbsoluteMinimum)

  /** How many of `unackedUnderWay` scans before that of `part` have started. Few enough to count each time, as no scan
    * starts any while there are StoreRepairer.MaxEntriesPerScan of them
    */
  def unackedOfEarlierScans(part: Lap.Part): Int =
    unackedUnderWay.values.stream.filter(_ ne part).count.toInt

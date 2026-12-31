package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.Key

/** What a sweep makes of one entry it found */
enum EntryVerdict:
  /** Its object was reconciled completely or proven deleted, or the entry is gone. The entry itself may remain */
  case Repaired
  /** It cannot stand for a miss from before the sweep was asked for, and repair does not act on it yet */
  case TooYoung
  /** Anything else: the sweep must come back to it */
  case Unrepaired

/** The tree an entry is in */
enum RepairTree:
  case Error, Unacked

/** How far one sweep of a store's entries has got, over as many parts as it takes (StoreRepairer.sweepPart). The sweep
  * is complete once it has walked both trees to the end and every entry it found, but for those too young, has been
  * repaired. Each sweep needs its own: a verdict holds only for the sweep whose walk found the entry.
  *
  * Remembers at most `maxUnrepaired` entries. If there are more, it cannot tell when all of them are repaired, so once
  * both walks have finished the sweep starts over.
  *
  * Safe from any thread.
  */
final class SweepProgress(maxUnrepaired: Int = 1024):

  private val laps: Map[RepairTree, Lap] = RepairTree.values.map(_ -> Lap(Key.AbsoluteMinimum)).toMap
  private var walked: Set[RepairTree] = Set()
  private var remembered: Set[(RepairTree, Key)] = Set()
  /** An unrepaired entry found no room */
  private var overflowed = false

  /** Where the sweep's walk of the tree is. Not the lap of the store's scans */
  private[repair] def lap(tree: RepairTree): Lap = laps(tree)

  /** An entry found unrepaired is settled only by `Repaired`, never by `TooYoung`: a later mark may have rewritten it,
    * and its new age says nothing of the miss it was found with. A sweep that starts over forgets this with the rest:
    * an entry rewritten by then may pass as too young (repair-process 4.6)
    */
  def record(tree: RepairTree, key: Key, verdict: EntryVerdict): Unit = synchronized:
    verdict match
      case EntryVerdict.Repaired => remembered -= (tree -> key)
      case EntryVerdict.TooYoung => ()
      case EntryVerdict.Unrepaired =>
        if remembered.size < maxUnrepaired || remembered.contains(tree -> key) then
          remembered += (tree -> key)
        else
          overflowed = true
          startOverIfOverflowed()

  /** The walk of the tree has come to its last entry, and each entry it reached has a verdict */
  def finished(tree: RepairTree): Unit = synchronized:
    walked += tree
    startOverIfOverflowed()

  def isFinished(tree: RepairTree): Boolean = synchronized(walked.contains(tree))

  /** The entries found and not repaired yet. While the sweep is overflowed, only some of them */
  def unrepaired: Set[(RepairTree, Key)] = synchronized(remembered)

  def complete: Boolean = synchronized(bothWalked && remembered.isEmpty)

  private def bothWalked: Boolean = walked.size == RepairTree.values.length

  private def startOverIfOverflowed(): Unit =
    if overflowed && bothWalked then
      overflowed = false
      walked = Set()
      remembered = Set()
      laps.values.foreach(_.finish())

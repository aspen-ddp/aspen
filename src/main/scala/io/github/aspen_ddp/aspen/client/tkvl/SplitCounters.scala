package io.github.aspen_ddp.aspen.client.tkvl

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.LongAdder

import io.github.aspen_ddp.aspen.common.objects.ObjectId

/** Counts of KV-tree node splits planned so far, by kind */
final case class SplitCounts(end: Long, balanced: Long, many: Long):
  def -(other: SplitCounts): SplitCounts = SplitCounts(end - other.end, balanced - other.balanced, many - other.many)
  def +(other: SplitCounts): SplitCounts = SplitCounts(end + other.end, balanced + other.balanced, many + other.many)

/** Process-wide counts of the splits `KeyValueListNode`'s planners choose (`planInsert`, `planRename`, `planBatch`
  * and `planRelink`, all through its `splitPlan`): `end`, a node appended past split at its end; `balanced`, a split
  * in two from `planSplit`; `many`, a `SplitMany`. They count plans, not commits: a split planned in a transaction
  * that later aborts, or a plan made and then thrown away, is counted too. For measurement (benchmarks, tests that
  * compare deltas of `snapshot`), never for decisions.
  */
object SplitCounters:
  private val endSplits = new LongAdder
  private val balancedSplits = new LongAdder
  private val manySplits = new LongAdder

  // Tests only: suites run in parallel in one process, so a test that counts its own tree's splits filters by node
  private val observers = new CopyOnWriteArrayList[(ObjectId, SplitCounts) => Unit]

  def snapshot(): SplitCounts = SplitCounts(endSplits.sum(), balancedSplits.sum(), manySplits.sum())

  private[tkvl] def countEnd(node: ObjectId): Unit =
    endSplits.increment()
    tell(node, SplitCounts(1, 0, 0))

  private[tkvl] def countBalanced(node: ObjectId): Unit =
    balancedSplits.increment()
    tell(node, SplitCounts(0, 1, 0))

  private[tkvl] def countMany(node: ObjectId): Unit =
    manySplits.increment()
    tell(node, SplitCounts(0, 0, 1))

  private def tell(node: ObjectId, one: SplitCounts): Unit =
    if !observers.isEmpty then
      observers.forEach(_(node, one))

  /** Tests only: `fn` is called with the split node's object id for each split counted until the returned
    * function is called
    */
  private[tkvl] def observe(fn: (ObjectId, SplitCounts) => Unit): () => Unit =
    observers.add(fn)
    () => { observers.remove(fn); () }

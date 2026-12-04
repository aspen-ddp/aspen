package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectReader}
import io.github.aspen_ddp.aspen.client.tkvl.{NoCache, RootManager, TierCache, TieredKeyValueList}

import scala.concurrent.Future

/** The index tree of one file, in three views: `reads` finds the content shown to a caller, `lookups` finds the segment
  * a write or truncate changes, and `writes` stages the changes of the tree.
  *
  * A truncate by another server moves nodes out of the tree (`splitTree`). A view that still leads to them shows the
  * caller old content, which is allowed. A write must not follow it: nothing it requires has changed, so it would
  * commit to what was cut off, and be lost. So `lookups` makes settled reads, and its cache holds only what they found
  * since the last `clear`. `writes` makes ordinary reads, which just after a `clear` can be from before the split that
  * caused it, and so caches none. An insert must follow a lookup of its key in `lookups`, which waits for the split.
  *
  * Otherwise cached upper tiers may be out of date, as navigation within tier 0 is consistent.
  */
class ContentTrees(client: AspenClient, rootManager: (TierCache, Option[ObjectReader]) => RootManager):

  val reads: TieredKeyValueList = new TieredKeyValueList(client, rootManager(TierCache.default(), None))

  val lookups: TieredKeyValueList =
    new TieredKeyValueList(client, rootManager(TierCache.default(), Some(client.settledReader)))

  val writes: TieredKeyValueList = new TieredKeyValueList(client, rootManager(NoCache, None))

  private val caches = List(reads, lookups).map(_.rootManager.cache)

  /** Changes on every clear */
  def generation: Long = reads.rootManager.cache.generation

  /** For a change by another server that may have split the tree */
  def clear(): Unit = caches.foreach(_.clear())

  /** Hides what is cached while `f`, the transaction of a `splitTree` of `writes`, is undecided, and clears it then. To
    * be called before the split
    */
  def suspendLookupsUntil(f: Future[?]): Unit = caches.foreach(_.suspendUntil(f))

package org.aspen_ddp.aspen.amoebafs.impl.simple

import org.aspen_ddp.aspen.client.{AspenClient, ObjectReader, PoolObjectAllocatorId}
import org.aspen_ddp.aspen.client.tkvl.{NoCache, Root, RootManager, TierCache, TieredKeyValueList}
import org.aspen_ddp.aspen.common.objects.DataObjectPointer

import scala.concurrent.Future

/** The content tree of one inode. `writes` reads with the client. `lookups` is for everything shown to a caller or
  * deciding an error: the same tree if all its nodes are in the inode's pool, and otherwise one with settled reads and
  * a cache of its own.
  *
  * A store applies a transaction's objects together, so nodes in the inode's pool are as new as the inode last read.
  * Those in another pool can be older, and would hide what another server has just changed. Upper tiers cached for
  * lookups may be out of date, as navigation within tier 0 is consistent. Only a `splitTree` breaks that: see `clear`
  * and `suspendLookupsUntil`.
  *
  * @param root the inode's root at any time: its node allocator never changes
  * @param everSplit whether `splitTree` is used on the tree. If its nodes are in another pool, `writes` then caches
  *                  none: what it reads just after a `clear` can be from before the split that caused the clear, and
  *                  would lead later inserts to nodes that moved out of the tree. No requirement catches that, as the
  *                  split does not write those nodes. An insert must follow a lookup of its key, which waits for the
  *                  split
  */
class ContentTrees(client: AspenClient,
                   inode: DataObjectPointer,
                   root: Root,
                   rootManager: (TierCache, Option[ObjectReader]) => RootManager,
                   everSplit: Boolean = false):

  private val together = ContentTrees.inInodesPool(inode, root)

  val writes: TieredKeyValueList =
    val cache = if everSplit && !together then NoCache else TierCache.default()
    new TieredKeyValueList(client, rootManager(cache, None))

  val lookups: TieredKeyValueList =
    if together then
      writes
    else
      new TieredKeyValueList(client, rootManager(TierCache.default(), Some(client.settledReader)))

  /** Changes on every clear of the write tree's cache, if it has one */
  def generation: Long = writes.rootManager.cache.generation

  /** Clears both caches. For a change by another server that may have split the tree */
  def clear(): Unit =
    writes.rootManager.cache.clear()
    lookups.rootManager.cache.clear()

  /** Hides the lookup tree's cache while `f`, the transaction of a `splitTree` of `writes`, is undecided, and clears it
    * then. `splitTree` does so for the cache of `writes` only. To be called before it
    */
  def suspendLookupsUntil(f: Future[?]): Unit =
    if lookups ne writes then
      lookups.rootManager.cache.suspendUntil(f)

object ContentTrees:
  /** Whether every tier of `root` allocates from exactly the inode's pool. A group never counts, as pools can be added
    * to it
    */
  def inInodesPool(inode: DataObjectPointer, root: Root): Boolean =
    root.nodeAllocator.tiers.forall((allocatorId, _) => allocatorId == PoolObjectAllocatorId(inode.poolId))

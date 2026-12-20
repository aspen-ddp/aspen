package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyOrdering, ObjectPointer, Value}

import scala.concurrent.{ExecutionContext, Future}

/** Delegates to `inner`, running `beforeFirstRootUpdate` once, before the first root update is staged: a competing
  * change committed between a root-changing action's read of the root and its root update
  */
class RacingRootManager(inner: RootManager, beforeFirstRootUpdate: () => Future[Unit])
                       (using ExecutionContext) extends RootManager:
  private var raced = false
  def cache: TierCache = inner.cache
  def getRoot(): Future[Root] = inner.getRoot()
  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = inner.getRootNode()
  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] = inner.getFreshRootNode()
  def readStoredRoot(): Future[Root] = inner.readStoredRoot()
  def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
    inner.createInitialNode(contents)
  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] = inner.getAllocatorForTier(tier)
  def getMaxNodeSize(tier: Int): Future[Int] = inner.getMaxNodeSize(tier)
  def prepareRootUpdate(from: RootId, newTier: Int, onewRoot: Option[ObjectPointer])
                       (using tx: Transaction): Future[Unit] =
    val before = if raced then Future.unit else
      raced = true
      beforeFirstRootUpdate()
    before.flatMap(_ => inner.prepareRootUpdate(from, newTier, onewRoot))
  def encode(): Array[Byte] = inner.encode()
  def typeId: RootManagerTypeId = inner.typeId

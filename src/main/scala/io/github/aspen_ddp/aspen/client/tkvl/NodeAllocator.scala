package io.github.aspen_ddp.aspen.client.tkvl

import java.nio.ByteBuffer
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, ObjectAllocatorId, Transaction}
import io.github.aspen_ddp.aspen.client.internal.allocation.{GroupObjectAllocator, PoolObjectAllocator}
import io.github.aspen_ddp.aspen.common.SizeLimits
import io.github.aspen_ddp.aspen.common.ida.IDA
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer}

import scala.concurrent.{ExecutionContext, Future}

object NodeAllocator:
  val encodedTierSize: Int = ObjectAllocatorId.encodedSize + 4

  def apply(client: AspenClient, bb: ByteBuffer): NodeAllocator =
    var ntiers: Int = bb.get()
    var tiers: List[(ObjectAllocatorId, Int)] = Nil

    while ntiers > 0 do
      ntiers -= 1
      val allocatorId = ObjectAllocatorId(bb)
      val maxNodeSize = bb.getInt()
      tiers = (allocatorId, maxNodeSize) :: tiers

    new NodeAllocator(client, tiers.reverse)

  /** Largest `maxNodeSize` a node of a `kind` tree stored in a pool with this IDA and slice limit may use, or
    * `None` for no limit.
    *
    * DataObject nodes are sized in object bytes, so their limit is the pool's `ida.maxObjectSize(maxSliceSize)`.
    *
    * `KeyValueListNode` sizes a node the way the store measures it: every byte it counts (the per-entry
    * revision, timestamp and varints, the IDA-encoded value slices and the node overhead) is a byte of the
    * slice each store holds. Stores admit KeyValue growth only within `ida.maxKVSliceSize(maxSliceSize)`
    * (transaction-requirements R16), so that is the limit. It is also kept at or below the matching `maxObjectSize`
    * (`ida.maxObjectSize` of that limit), which for every IDA but a single-data-shard one is the larger of the two.
    */
  def nodeSizeLimit(ida: IDA, maxSliceSize: Option[Int],
                    kind: TreeKind = TreeKind.KeyValueObjects): Option[Int] =
    kind match
      case TreeKind.KeyValueObjects => maxSliceSize.map: s =>
        val kv = ida.maxKVSliceSize(s)
        if kv < ida.minSliceSize then 0 else math.min(kv, ida.maxObjectSize(kv)).toInt
      case TreeKind.DataObjects => maxSliceSize.map(s => ida.maxObjectSize(s))

  /** Largest `maxNodeSize` a tier of a `kind` tree allocating through `allocator` may use, or `None` for no limit.
    * A pool allocator uses its pool's `nodeSizeLimit`. A group allocator uses the same computation over the group's
    * fixed slice limit and IDA, which every pool below the group meets. Any other allocator falls back to its
    * `maxObjectSize`.
    */
  def nodeSizeLimit(allocator: ObjectAllocator, kind: TreeKind): Option[Int] = allocator match
    case p: PoolObjectAllocator => nodeSizeLimit(p.pool.ida, p.pool.maxSliceSize, kind)
    case g: GroupObjectAllocator =>
      val state = g.state
      state.ida match
        case Some(ida) => nodeSizeLimit(ida, Some(SizeLimits.clampSliceSize(ida, state.maxSliceSize)), kind)
        // An AllowAll group's members may have any IDA. Any IDA's object limit is within the global cap, so that
        // bounds DataObject nodes. A KeyValue node is measured in per-store slice bytes, whose limit depends on the
        // member's IDA (RS slices are about 1/k of the object); no bound holds for every IDA, so the stores' veto
        // on KeyValue growth is the only check
        case None => kind match
          case TreeKind.DataObjects => Some(SizeLimits.MaxObjectBytes)
          case TreeKind.KeyValueObjects => None
    case a => a.maxObjectSize

  /** `preferred`, or the limit when that is smaller. For code choosing its own default node size for a pool; a
    * configured node size is never adjusted, it is checked.
    */
  def fittingNodeSize(preferred: Int, limit: Option[Int]): Int =
    limit match
      case Some(l) if l < preferred => l
      case _ => preferred

  /** Throws `NodeSizeExceedsAllocatorLimit` if `maxNodeSize` is above `limit` */
  def checkNodeSize(tier: Int, maxNodeSize: Int, limit: Option[Int]): Unit =
    limit.foreach: l =>
      if maxNodeSize > l then
        throw NodeSizeExceedsAllocatorLimit(tier, maxNodeSize, l)

  /** Allocator handed out for a tier. After the underlying allocator picks a pool for a new node, checks the
    * tier's node size against that pool's limit. A backstop: a group's limit is a floor its pools meet, so this
    * should only fail for an allocator whose reported limit overstates its pools. Pool limits never change, so a
    * node that passes stays valid. Only objects of the tree's node kind are checked; the other kind is never a
    * node of a `kind` tree.
    */
  private class TierAllocator(tier: Int, maxNodeSize: Int, kind: TreeKind, val underlying: ObjectAllocator)
    extends ObjectAllocator:
    val client: AspenClient = underlying.client
    val allocatorId: ObjectAllocatorId = underlying.allocatorId

    def maxObjectSize: Option[Int] = underlying.maxObjectSize

    protected[client] def createDataObjectPointer()(using t: Transaction): Future[DataObjectPointer] =
      checked(TreeKind.DataObjects, underlying.createDataObjectPointer())

    protected[client] def createKeyValueObjectPointer()(using t: Transaction): Future[KeyValueObjectPointer] =
      checked(TreeKind.KeyValueObjects, underlying.createKeyValueObjectPointer())

    /** `fptr`, after checking the node size against the pool it landed in when `objectKind` is the tree's kind */
    private def checked[P <: ObjectPointer](objectKind: TreeKind, fptr: Future[P]): Future[P] =
      if objectKind != kind then
        fptr
      else
        given ExecutionContext = client.clientContext
        fptr.flatMap: ptr =>
          client.getStoragePool(ptr.poolId).map: pool =>
            checkNodeSize(tier, maxNodeSize, nodeSizeLimit(pool.ida, pool.maxSliceSize, kind))
            ptr


/** Per-tier node allocation configuration for a TKVL: the allocator each tier allocates nodes from and the
  * tier's `maxNodeSize`. Tiers beyond the configured ones use the last tier's configuration.
  *
  * A tier's `maxNodeSize` may never exceed `NodeAllocator.nodeSizeLimit` of its allocator. `validate` checks every
  * configured tier and `Root.create` calls it. Decoding (`NodeAllocator.apply`, `Root.apply`) is synchronous and
  * does not check; instead `getAllocatorForTier`, which every node insert, split and allocation goes through,
  * re-checks the tier against the allocator's current limit each time and fails with
  * `NodeSizeExceedsAllocatorLimit` before anything is written.
  */
class NodeAllocator(val client:AspenClient, config: Seq[(ObjectAllocatorId, Int)]):

  val tiers: Array[(ObjectAllocatorId, Int)] = config.toArray

  def encodedSize: Int = 1 + (NodeAllocator.encodedTierSize * tiers.length)

  private def tierConfig(tier: Int): (ObjectAllocatorId, Int) =
    if tier < tiers.length then tiers(tier) else tiers.last

  /** The tier's `maxNodeSize` */
  def maxNodeSize(tier: Int): Int = tierConfig(tier)._2

  /** Looks up an allocator. Overridable for tests */
  protected def lookupAllocator(allocatorId: ObjectAllocatorId): Future[ObjectAllocator] =
    client.getAllocator(allocatorId)

  /** The tier's allocator, after checking the tier's node size against the allocator's current limit for `kind` */
  private def checkedAllocator(tier: Int, kind: TreeKind): Future[ObjectAllocator] =
    given ExecutionContext = client.clientContext
    val (allocatorId, maxNodeSize) = tierConfig(tier)
    lookupAllocator(allocatorId).map: allocator =>
      NodeAllocator.checkNodeSize(tier, maxNodeSize, NodeAllocator.nodeSizeLimit(allocator, kind))
      allocator

  /** Fails with `NodeSizeExceedsAllocatorLimit` for the first configured tier whose `maxNodeSize` is above its
    * allocator's `NodeAllocator.nodeSizeLimit` for a `kind` tree. Allocators without a limit always pass.
    */
  def validate(kind: TreeKind = TreeKind.KeyValueObjects): Future[Unit] =
    given ExecutionContext = client.clientContext
    tiers.indices.foldLeft(Future.unit): (prev, tier) =>
      prev.flatMap(_ => checkedAllocator(tier, kind).map(_ => ()))

  /** The allocator for new nodes in `tier` of a `kind` tree. Fails with `NodeSizeExceedsAllocatorLimit` if the
    * tier's node size is above the allocator's current limit, and the returned allocator fails the same way if a
    * node lands in a pool whose limit is below the node size.
    */
  def getAllocatorForTier(tier: Int, kind: TreeKind = TreeKind.KeyValueObjects): Future[ObjectAllocator] =
    given ExecutionContext = client.clientContext
    checkedAllocator(tier, kind).map: allocator =>
      new NodeAllocator.TierAllocator(tier, getMaxNodeSize(tier), kind, allocator)

  def getMaxNodeSize(tier: Int): Int = tierConfig(tier)._2

  def encodeInto(bb:ByteBuffer): Unit =
    bb.put(tiers.length.toByte)
    tiers.foreach: tier =>
      tier._1.encodeInto(bb)
      bb.putInt(tier._2)

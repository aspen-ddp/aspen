package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ObjectReader}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StoragePoolState}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

/** The metadata trees of one pool, as repair reads them (RepairReads). Writes made through them read with the client,
  * untimed, as every tree's do (RootManager.forWrites)
  */
final case class RepairTrees(allocationTree: TieredKeyValueList,
                             errorTree: TieredKeyValueList,
                             unackedCommitsTree: TieredKeyValueList)

/** The reads of repair. Each gives up after `timeout`, failing with ReadTimeout, and leaves nothing running: repair goes
  * on trying while a metadata pool cannot be read, and untimed reads would add up for as long as that lasts.
  * (A pool the client has not loaded yet is loaded untimed, once, for all callers: AspenClient.getStoragePool.)
  *
  * The trees are repair's own rather than the StoragePool's, which finalization actions and the UnackedCommits lookups
  * of recovered votes share: those rely on reads that go on until the tree is readable. A tree's cached root carries the
  * reader it was read with, so trees with different readers cannot share a cache either.
  *
  * Safe to use from any thread
  */
final class RepairReads(client: AspenClient, timeout: FiniteDuration)(using ec: ExecutionContext):

  val reader: ObjectReader = client.withReadTimeout(timeout)

  // The pointers come from here, as the client's own lookups (getStoragePoolPointer, getHostPointer) are untimed
  private val pools = tree(Radicle.pointer, Radicle.StoragePoolsTreeKey)
  private val hosts = tree(Radicle.pointer, Radicle.HostsTreeKey)

  /** Kept for good: a pool's object never moves */
  private val poolTrees = TrieMap[PoolId, RepairTrees]()

  private def tree(host: KeyValueObjectPointer, treeKey: Key): TieredKeyValueList =
    TieredKeyValueList(client, KVObjectRootManager(client, treeKey, host, readWith = Some(reader)))

  /** Fails with NoSuchElementException if `tree` does not hold `uuid` */
  private def pointer(tree: TieredKeyValueList, uuid: UUID): Future[KeyValueObjectPointer] =
    tree.get(Key(uuid)).map:
      case None => throw new NoSuchElementException(uuid.toString)
      case Some(vs) => ObjectPointer(vs.value.bytes).asInstanceOf[KeyValueObjectPointer]

  def trees(poolId: PoolId): Future[RepairTrees] = poolTrees.get(poolId) match
    case Some(trees) => Future.successful(trees)
    case None =>
      pointer(pools, poolId.uuid).map: pool =>
        poolTrees.getOrElseUpdate(poolId, RepairTrees(
          allocationTree = tree(pool, StoragePoolState.AllocationTreeKey),
          errorTree = tree(pool, StoragePoolState.ErrorTreeKey),
          unackedCommitsTree = tree(pool, StoragePoolState.UnackedCommitsTreeKey)))

  /** The pool's state object, read fresh */
  def poolObject(poolId: PoolId): Future[KeyValueObjectState] =
    pointer(pools, poolId.uuid).flatMap(reader.read(_))

  /** The host's state object, read fresh */
  def hostObject(hostId: HostId): Future[KeyValueObjectState] =
    pointer(hosts, hostId.uuid).flatMap(reader.read(_))

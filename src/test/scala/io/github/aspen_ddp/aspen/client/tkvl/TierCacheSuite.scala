package io.github.aspen_ddp.aspen.client.tkvl

import java.util.UUID

import io.github.aspen_ddp.aspen.client.ObjectReader
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyOrdering, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRefcount, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.{ExecutionContext, Future, Promise}

class TierCacheSuite extends AnyFunSuite:

  private val poolId = PoolId(new UUID(0, 5))

  private class StubNode(val pointer: ObjectPointer) extends ListNode:
    def reader: ObjectReader = throw new UnsupportedOperationException("a cache entry is never read from")
    def minimum: Key = Key.AbsoluteMinimum
    def maximum: Option[Key] = None
    def link: Option[NodeLink] = None
    def ordering: KeyOrdering = ByteArrayKeyOrdering
    def revision: ObjectRevision = ObjectRevision.Null
    def refcount: ObjectRefcount = ObjectRefcount(0, 1)
    def entries: List[(Key, Value)] = Nil
    def get(k: Key): Option[Value] = None
    def size: Int = 0
    def keyInRange(k: Key): Boolean = true

  private def stub(i: Int): StubNode =
    new StubNode(KeyValueObjectPointer(ObjectId(new UUID(1, i)), poolId))

  // No client: the cache never uses the allocator
  private val allocator = new NodeAllocator(null, Nil)

  private def rootState(tier: Int, node: Option[ListNode]): RootState =
    RootState(Root(tier, ByteArrayKeyOrdering, None, allocator), ObjectRevision.Null, node)

  test("NoCache stores nothing"):
    val n = stub(1)
    NoCache.put(1, n, NoCache.generation)
    NoCache.putRoot(rootState(1, Some(n)), NoCache.generation)
    assert(NoCache.node(1, n.pointer.id).isEmpty)
    assert(NoCache.root.isEmpty)

  test("LruTierCache ignores tier 0"):
    val c = new LruTierCache(5)
    val n = stub(1)
    c.put(0, n, c.generation)
    assert(c.node(0, n.pointer.id).isEmpty)
    c.put(1, n, c.generation)
    assert(c.node(1, n.pointer.id).contains(n))

  test("LruTierCache caches only tier >= 1 roots"):
    val c = new LruTierCache(5)
    val n = stub(1)
    c.putRoot(rootState(0, Some(n)), c.generation)
    assert(c.root.isEmpty)
    val rs = rootState(1, Some(n))
    c.putRoot(rs, c.generation)
    assert(c.root.contains(rs))
    c.putRoot(rootState(0, Some(n)), c.generation)
    assert(c.root.isEmpty)

  test("an anyRoot LruTierCache caches tier 0 and empty roots, but not a stand-in"):
    val c = new LruTierCache(5, anyRoot = true)
    val tier0 = rootState(0, Some(stub(1)))
    c.putRoot(tier0, c.generation)
    assert(c.root.contains(tier0))
    val empty = rootState(0, None)
    c.putRoot(empty, c.generation)
    assert(c.root.contains(empty))
    c.putRoot(empty.copy(cacheable = false), c.generation)
    assert(c.root.isEmpty)

  test("concurrent misses of an anyRoot LruTierCache share one read, and a clear starts a new one"):
    given ExecutionContext = ExecutionContext.parasitic
    val c = new LruTierCache(5, anyRoot = true)
    var reads = List.empty[Promise[RootState]]
    def read(): Future[RootState] =
      val p = Promise[RootState]()
      reads = p :: reads
      p.future
    val misses = List.fill(100)(RootManager.cachedRead(c, fresh = false)(read()))
    assert(reads.size == 1)
    c.clear()
    val afterClear = RootManager.cachedRead(c, fresh = false)(read())
    assert(reads.size == 2)
    val rs = rootState(0, None)
    reads.foreach(_.success(rs))
    assert(misses.forall(_.value.exists(_.toOption.contains(rs))))
    assert(afterClear.value.exists(_.toOption.contains(rs)))
    // Only the read started after the clear fills the cache
    assert(c.root.contains(rs))
    RootManager.cachedRead(c, fresh = false)(read())
    assert(reads.size == 2)

  test("misses of a default LruTierCache each read"):
    given ExecutionContext = ExecutionContext.parasitic
    val c = new LruTierCache(5)
    var reads = 0
    List.fill(3)(RootManager.cachedRead(c, fresh = false) { reads += 1; Promise[RootState]().future })
    assert(reads == 3)

  test("LruTierCache does not cache a root without a node"):
    val c = new LruTierCache(5)
    c.putRoot(rootState(1, None), c.generation)
    assert(c.root.isEmpty)

  test("LruTierCache bounds each tier"):
    val c = new LruTierCache(5)
    val nodes = (1 to 6).map(stub)
    nodes.foreach(c.put(1, _, c.generation))
    // The synchronous eviction executor has evicted one by now
    assert(nodes.count(n => c.node(1, n.pointer.id).isDefined) == 5)
    val other = stub(10)
    c.put(2, other, c.generation)
    assert(c.node(2, other.pointer.id).contains(other))

  test("stale evicts the node and the root it backs"):
    val c = new LruTierCache(5)
    val rootNode = stub(1)
    val other = stub(2)
    c.put(1, rootNode, c.generation)
    c.put(1, other, c.generation)
    c.putRoot(rootState(1, Some(rootNode)), c.generation)
    c.stale(1, other)
    assert(c.node(1, other.pointer.id).isEmpty)
    assert(c.root.isDefined)
    c.stale(1, rootNode)
    assert(c.node(1, rootNode.pointer.id).isEmpty)
    assert(c.root.isEmpty)

  test("clear empties every tier and the root"):
    val c = new LruTierCache(5)
    val a = stub(1)
    val b = stub(2)
    c.put(1, a, c.generation)
    c.put(2, b, c.generation)
    c.putRoot(rootState(2, Some(b)), c.generation)
    c.clear()
    assert(c.node(1, a.pointer.id).isEmpty)
    assert(c.node(2, b.pointer.id).isEmpty)
    assert(c.root.isEmpty)

  test("a fill whose read started before a clear is ignored"):
    val c = new LruTierCache(5)
    val n = stub(1)
    val before = c.generation
    c.clear()
    c.put(1, n, before)
    c.putRoot(rootState(1, Some(n)), before)
    assert(c.node(1, n.pointer.id).isEmpty)
    assert(c.root.isEmpty)
    c.put(1, n, c.generation)
    val rs = rootState(1, Some(n))
    c.putRoot(rs, c.generation)
    assert(c.node(1, n.pointer.id).contains(n))
    assert(c.root.contains(rs))

  test("a suspended cache misses and ignores fills until its future completes"):
    val c = new LruTierCache(5)
    val a = stub(1)
    val b = stub(2)
    c.put(1, a, c.generation)
    c.putRoot(rootState(1, Some(a)), c.generation)
    val p = Promise[Unit]()
    c.suspendUntil(p.future)
    assert(c.node(1, a.pointer.id).isEmpty)
    assert(c.root.isEmpty)
    val during = c.generation
    c.put(1, b, during)
    c.putRoot(rootState(1, Some(b)), during)
    assert(c.node(1, b.pointer.id).isEmpty)
    assert(c.root.isEmpty)
    p.success(())
    assert(c.node(1, a.pointer.id).isEmpty)
    assert(c.root.isEmpty)
    // A fill whose read started while suspended stays ignored
    c.put(1, b, during)
    assert(c.node(1, b.pointer.id).isEmpty)
    c.put(1, b, c.generation)
    val rs = rootState(1, Some(b))
    c.putRoot(rs, c.generation)
    assert(c.node(1, b.pointer.id).contains(b))
    assert(c.root.contains(rs))

package io.github.aspen_ddp.aspen.common.metadata

import io.github.aspen_ddp.aspen.client.AllocationError
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.Random

object StorageDeviceSetSelectionSuite:
  given ExecutionContext = ExecutionContext.global
  val timeout: FiniteDuration = 5.seconds

  def dev(): StorageDeviceId = StorageDeviceId(UUID.randomUUID())

  /** A level-0 set containing the given devices. */
  def leaf(devices: List[StorageDeviceId]): StorageDeviceSetState =
    StorageDeviceSetState(
      setId = StorageDeviceSetId(UUID.randomUUID()),
      name = "leaf",
      level = 0,
      parent = None,
      memberDevices = devices,
      memberSets = Nil,
      assignedPools = Nil
    )

  /** A higher-level set over the given member sets. */
  def upper(level: Int, members: List[StorageDeviceSetState]): StorageDeviceSetState =
    StorageDeviceSetState(
      setId = StorageDeviceSetId(UUID.randomUUID()),
      name = "upper",
      level = level,
      parent = None,
      memberDevices = Nil,
      memberSets = members.map(_.setId),
      assignedPools = Nil
    )

  /** Build a lookup over every supplied state. */
  def lookupFor(states: StorageDeviceSetState*): StorageDeviceSetId => Future[StorageDeviceSetState] =
    val m = states.map(s => s.setId -> s).toMap
    id => Future.successful(m(id))

  /** Lookup that fails if ever called (level-0 tests never recurse). */
  val noLookup: StorageDeviceSetId => Future[StorageDeviceSetState] =
    _ => Future.failed(new RuntimeException("lookup should not be called"))

  /** A free-space lookup backed by a fixed map. */
  def fixedLookup(free: Map[StorageDeviceId, Long]): StorageDeviceId => Future[Long] =
    id => Future.successful(free(id))

class StorageDeviceSetSelectionSuite extends AnyFunSuite with Matchers:
  import StorageDeviceSetSelectionSuite.{*, given}

  test("level 0: numStores < members yields distinct subset"):
    val devices = List.fill(5)(dev())
    val set = leaf(devices)
    val result = Await.result(set.selectDevices(3, Set.empty, noLookup, new Random(1)), timeout)
    result.length should be(3)
    result.distinct.length should be(3)
    result.toSet.subsetOf(devices.toSet) should be(true)

  test("level 0: numStores == members yields a full permutation"):
    val devices = List.fill(4)(dev())
    val set = leaf(devices)
    val result = Await.result(set.selectDevices(4, Set.empty, noLookup, new Random(2)), timeout)
    result.length should be(4)
    result.toSet should be(devices.toSet)

  test("level 0: numStores > members reuses minimally and evenly"):
    val devices = List.fill(3)(dev())
    val set = leaf(devices)
    val result = Await.result(set.selectDevices(7, Set.empty, noLookup, new Random(3)), timeout)
    result.length should be(7)
    val counts = result.groupBy(identity).view.mapValues(_.size).values.toList
    counts.max should be(3) // ceil(7/3)
    counts.min should be(2) // floor(7/3)
    counts.size should be(3) // every device used

  test("level 0: exclude is honored at numStores == 1"):
    val devices = List.fill(4)(dev())
    val set = leaf(devices)
    val excluded = devices.take(3).toSet
    val result = Await.result(set.selectDevices(1, excluded, noLookup, new Random(4)), timeout)
    result should be(List(devices(3)))

  // createPool soft-excludes a shutting-down device. On a set narrower than the IDA, the other
  // devices must take the repeats rather than the excluded one.
  test("level 0: repeats non-excluded devices before any excluded one"):
    val devices = List.fill(3)(dev())
    val set = leaf(devices)
    val excluded = devices.take(1).toSet
    val result = Await.result(set.selectDevices(5, excluded, noLookup, new Random(8)), timeout)
    result.length should be(5)
    result.toSet should be(devices.drop(1).toSet)
    result.groupBy(identity).view.mapValues(_.size).values.toList.sorted should be(List(2, 3))

  test("level 0: falls back to a duplicate when all devices are excluded"):
    val devices = List.fill(3)(dev())
    val set = leaf(devices)
    val result = Await.result(set.selectDevices(1, devices.toSet, noLookup, new Random(5)), timeout)
    result.length should be(1)
    devices should contain(result.head)

  test("level 0: identical seed produces identical results"):
    val devices = List.fill(6)(dev())
    val set = leaf(devices)
    val a = Await.result(set.selectDevices(4, Set.empty, noLookup, new Random(123)), timeout)
    val b = Await.result(set.selectDevices(4, Set.empty, noLookup, new Random(123)), timeout)
    a should be(b)

  test("numStores <= 0 returns empty list"):
    val set = leaf(List.fill(3)(dev()))
    Await.result(set.selectDevices(0, Set.empty, noLookup, new Random(6)), timeout) should be(Nil)

  test("level 0: empty member devices fails with AllocationError"):
    val set = leaf(Nil)
    assertThrows[AllocationError]:
      Await.result(set.selectDevices(2, Set.empty, noLookup, new Random(7)), timeout)

  test("level 1: distributes evenly across member sets (counts differ by <= 1)"):
    val leaves = List.fill(3)(leaf(List.fill(4)(dev())))
    val root = upper(1, leaves)
    val deviceToLeaf: Map[StorageDeviceId, StorageDeviceSetId] =
      leaves.flatMap(l => l.memberDevices.map(_ -> l.setId)).toMap

    val result = Await.result(
      root.selectDevices(7, Set.empty, lookupFor(leaves*), new Random(11)), timeout)

    result.length should be(7)
    val perLeaf = result.groupBy(deviceToLeaf).view.mapValues(_.size).values.toList
    (perLeaf.max - perLeaf.min) should be <= 1

  test("level 1: no duplicates when each member set has enough distinct devices"):
    val leaves = List.fill(3)(leaf(List.fill(4)(dev())))
    val root = upper(1, leaves)

    // numStores=6, 3 member sets => ceil(6/3)=2 visits each, each leaf has 4 devices.
    val result = Await.result(
      root.selectDevices(6, Set.empty, lookupFor(leaves*), new Random(12)), timeout)

    result.length should be(6)
    result.distinct.length should be(6)

  test("level 1: duplicates only from an exhausted member set, distribution still even"):
    val a1 = dev()
    val small = leaf(List(a1))            // only 1 device
    val big = leaf(List.fill(5)(dev()))   // plenty
    val root = upper(1, List(small, big))
    val deviceToLeaf: Map[StorageDeviceId, StorageDeviceSetId] =
      (small.memberDevices ++ big.memberDevices).map { d =>
        d -> (if d == a1 then small.setId else big.setId)
      }.toMap

    // numStores=4, 2 member sets => 2 visits each. `small` is revisited but has 1 device.
    val result = Await.result(
      root.selectDevices(4, Set.empty, lookupFor(small, big), new Random(13)), timeout)

    result.length should be(4)
    result.count(_ == a1) should be(2)        // the only possible duplicate, from `small`
    result.distinct.length should be(3)
    val perLeaf = result.groupBy(deviceToLeaf).view.mapValues(_.size).toMap
    perLeaf(small.setId) should be(2)
    perLeaf(big.setId) should be(2)

  test("level 2: chains down through nested sets to leaf devices"):
    val leavesA = List.fill(2)(leaf(List.fill(3)(dev())))
    val leavesB = List.fill(2)(leaf(List.fill(3)(dev())))
    val branchA = upper(1, leavesA)
    val branchB = upper(1, leavesB)
    val root = upper(2, List(branchA, branchB))
    val allDevices = (leavesA ++ leavesB).flatMap(_.memberDevices).toSet
    val lookup = lookupFor((leavesA ++ leavesB ++ List(branchA, branchB))*)

    val result = Await.result(root.selectDevices(4, Set.empty, lookup, new Random(14)), timeout)

    result.length should be(4)
    result.toSet.subsetOf(allDevices) should be(true)

  test("level 1: empty member sets fails with AllocationError"):
    val root = upper(1, Nil)
    assertThrows[AllocationError]:
      Await.result(root.selectDevices(2, Set.empty, noLookup, new Random(15)), timeout)

  test("rebuild: prefers a non-pool device with sufficient space"):
    val failed = dev()
    val poolDev = dev()
    val spare = dev()
    val set = leaf(List(failed, poolDev, spare))
    val lookup = fixedLookup(Map(failed -> 9999L, poolDev -> 9999L, spare -> 9999L))
    val r = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed, poolDev), noLookup, lookup, new Random(1)), timeout)
    r should be(spare)

  test("rebuild: falls back to a pool device when no non-pool device fits"):
    val failed = dev()
    val poolDev = dev()
    val spare = dev() // non-pool but too small
    val set = leaf(List(failed, poolDev, spare))
    val lookup = fixedLookup(Map(failed -> 9999L, poolDev -> 1000L, spare -> 100L))
    val r = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed, poolDev), noLookup, lookup, new Random(2)), timeout)
    r should be(poolDev)

  test("rebuild: failed device is never selected, even as a last resort"):
    val failed = dev()
    val other = dev()
    val set = leaf(List(failed, other))
    val lookup = fixedLookup(Map(failed -> 9999L, other -> 0L))
    assertThrows[AllocationError]:
      Await.result(
        set.selectRebuildDevice(500L, failed, Set(failed, other), noLookup, lookup, new Random(3)), timeout)

  test("rebuild: AllocationError when no device has sufficient space"):
    val failed = dev()
    val a = dev()
    val b = dev()
    val set = leaf(List(failed, a, b))
    val lookup = fixedLookup(Map(failed -> 9999L, a -> 100L, b -> 200L))
    assertThrows[AllocationError]:
      Await.result(
        set.selectRebuildDevice(500L, failed, Set(failed), noLookup, lookup, new Random(4)), timeout)

  test("rebuild: requiredSize 0 accepts any non-failed device with free space"):
    val failed = dev()
    val d1 = dev()
    val set = leaf(List(failed, d1))
    val lookup = fixedLookup(Map(failed -> 9999L, d1 -> 0L))
    val r = Await.result(
      set.selectRebuildDevice(0L, failed, Set(failed), noLookup, lookup, new Random(5)), timeout)
    r should be(d1)

  test("rebuild: stops reading device states once a fitting device is found"):
    val failed = dev()
    val a = dev()
    val b = dev()
    val set = leaf(List(failed, a, b))
    val queried = scala.collection.mutable.ListBuffer[StorageDeviceId]()
    val free = Map(failed -> 9999L, a -> 9999L, b -> 9999L)
    val lookup: StorageDeviceId => Future[Long] = id =>
      queried += id
      Future.successful(free(id))
    val r = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed), noLookup, lookup, new Random(6)), timeout)
    // a and b both qualify, so only the first candidate should be queried
    queried.toList.length should be(1)
    List(a, b) should contain(r)

  test("rebuild: skips a candidate whose free-space lookup fails"):
    val failed = dev()
    val bad = dev()  // non-pool, lookup fails
    val good = dev() // pool device, has space (fallback)
    val set = leaf(List(failed, bad, good))
    val lookup: StorageDeviceId => Future[Long] = id =>
      if id == bad then Future.failed(new RuntimeException("boom"))
      else Future.successful(9999L)
    val r = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed, good), noLookup, lookup, new Random(7)), timeout)
    r should be(good)

  test("rebuild: a level-1 set recurses into its member sets"):
    val target = dev()
    val leafSet = leaf(List(target))
    val upperSet = upper(1, List(leafSet))
    val free = fixedLookup(Map(target -> 9999L))
    val chosen = Await.result(
      upperSet.selectRebuildDevice(
        500L, dev(), Set.empty, lookupFor(leafSet), free, new Random(8)), timeout)
    chosen should be(target)

  test("rebuild: a level-1 set still hard-excludes the failed device"):
    val failed = dev()
    val alive = dev()
    val leafSet = leaf(List(failed, alive))
    val upperSet = upper(1, List(leafSet))
    val free = fixedLookup(Map(failed -> 9999L, alive -> 9999L))
    val chosen = Await.result(
      upperSet.selectRebuildDevice(
        500L, failed, Set(failed), lookupFor(leafSet), free, new Random(11)), timeout)
    chosen should be(alive)

  test("rebuild: a level-1 set with no room anywhere fails with AllocationError"):
    val only = dev()
    val leafSet = leaf(List(only))
    val upperSet = upper(1, List(leafSet))
    val free = fixedLookup(Map(only -> 10L))
    assertThrows[AllocationError]:
      Await.result(
        upperSet.selectRebuildDevice(
          500L, dev(), Set.empty, lookupFor(leafSet), free, new Random(12)), timeout)

  test("rebuild: empty member devices fails with AllocationError"):
    val set = leaf(Nil)
    val lookup = fixedLookup(Map.empty[StorageDeviceId, Long].withDefaultValue(9999L))
    assertThrows[AllocationError]:
      Await.result(
        set.selectRebuildDevice(0L, dev(), Set.empty, noLookup, lookup, new Random(9)), timeout)

  test("rebuild: identical seed produces identical selection"):
    val failed = dev()
    val devices = List.fill(6)(dev())
    val set = leaf(failed :: devices)
    val lookup = fixedLookup((failed :: devices).map(_ -> 9999L).toMap)
    val a = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed), noLookup, lookup, new Random(123)), timeout)
    val b = Await.result(
      set.selectRebuildDevice(500L, failed, Set(failed), noLookup, lookup, new Random(123)), timeout)
    a should be(b)

  test("selectDeviceWithSpace: level 0 prefers non-soft-excluded devices"):
    val preferredDev = dev()
    val softDev = dev()
    val set = leaf(List(softDev, preferredDev))
    val free = fixedLookup(Map(preferredDev -> 1000L, softDev -> 1000L))
    val chosen = Await.result(
      set.selectDeviceWithSpace(100L, Set.empty, Set(softDev), noLookup, free, new Random(1)),
      timeout)
    chosen should be(preferredDev)

  test("selectDeviceWithSpace: falls back to soft-excluded when preferred lack space"):
    val tightDev = dev()
    val softDev = dev()
    val set = leaf(List(tightDev, softDev))
    val free = fixedLookup(Map(tightDev -> 10L, softDev -> 1000L))
    val chosen = Await.result(
      set.selectDeviceWithSpace(100L, Set.empty, Set(softDev), noLookup, free, new Random(1)),
      timeout)
    chosen should be(softDev)

  test("selectDeviceWithSpace: never returns a hard-excluded device"):
    val banned = dev()
    val ok = dev()
    val set = leaf(List(banned, ok))
    val free = fixedLookup(Map(banned -> 1000L, ok -> 1000L))
    (0 until 20).foreach: i =>
      val chosen = Await.result(
        set.selectDeviceWithSpace(100L, Set(banned), Set.empty, noLookup, free, new Random(i)),
        timeout)
      chosen should be(ok)

  test("selectDeviceWithSpace: level 1 recurses into member sets"):
    val deepDev = dev()
    val child = leaf(List(deepDev))
    val parent = upper(1, List(child))
    val free = fixedLookup(Map(deepDev -> 1000L))
    val chosen = Await.result(
      parent.selectDeviceWithSpace(100L, Set.empty, Set.empty,
        lookupFor(child), free, new Random(1)),
      timeout)
    chosen should be(deepDev)

  test("selectDeviceWithSpace: level 1 tries the next member set when the first is exhausted"):
    val fullDev = dev()
    val roomyDev = dev()
    val childA = leaf(List(fullDev))
    val childB = leaf(List(roomyDev))
    val parent = upper(1, List(childA, childB))
    val free = fixedLookup(Map(fullDev -> 10L, roomyDev -> 1000L))
    (0 until 10).foreach: i =>
      val chosen = Await.result(
        parent.selectDeviceWithSpace(100L, Set.empty, Set.empty,
          lookupFor(childA, childB), free, new Random(i)),
        timeout)
      chosen should be(roomyDev)

  test("selectDeviceWithSpace: exhaustion fails with AllocationError"):
    val tiny = dev()
    val set = leaf(List(tiny))
    val free = fixedLookup(Map(tiny -> 10L))
    val err = intercept[AllocationError](
      Await.result(set.selectDeviceWithSpace(100L, Set.empty, Set.empty, noLookup, free,
        new Random(1)), timeout))
    err.getMessage should include("free bytes available")

  test("selectDeviceWithSpace: level 1 with no member sets fails with AllocationError"):
    val parent = upper(1, Nil)
    intercept[AllocationError](
      Await.result(parent.selectDeviceWithSpace(100L, Set.empty, Set.empty, noLookup,
        fixedLookup(Map.empty), new Random(1)), timeout))

  test("collectDevices: level 0 returns its own member devices"):
    val a = dev()
    val b = dev()
    val set = leaf(List(a, b))
    Await.result(set.collectDevices(noLookup), timeout) should be(Set(a, b))

  test("collectDevices: level 0 with no devices returns the empty set"):
    Await.result(leaf(Nil).collectDevices(noLookup), timeout) should be(Set.empty)

  test("collectDevices: level 1 unions its children"):
    val a = dev()
    val b = dev()
    val childA = leaf(List(a))
    val childB = leaf(List(b))
    val parent = upper(1, List(childA, childB))
    Await.result(parent.collectDevices(lookupFor(childA, childB)), timeout) should be(Set(a, b))

  test("collectDevices: nested levels are walked to the leaves"):
    val deep = dev()
    val shallow = dev()
    val leafDeep = leaf(List(deep))
    val leafShallow = leaf(List(shallow))
    val mid = upper(1, List(leafDeep))
    val top = upper(2, List(mid, leafShallow))
    val members = Await.result(
      top.collectDevices(lookupFor(mid, leafDeep, leafShallow)), timeout)
    members should be(Set(deep, shallow))

  test("collectDevices: a device outside the tree is not a member"):
    val inside = dev()
    val outside = dev()
    val child = leaf(List(inside))
    val parent = upper(1, List(child))
    val members = Await.result(parent.collectDevices(lookupFor(child)), timeout)
    members should contain(inside)
    members should not contain outside

  test("collectDevices: level 1 with no member sets returns the empty set"):
    Await.result(upper(1, Nil).collectDevices(noLookup), timeout) should be(Set.empty)

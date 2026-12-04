package io.github.aspen_ddp.aspen.amoebafs

import com.github.benmanes.caffeine.cache.Ticker
import io.github.aspen_ddp.aspen.amoebafs.error.{CircularAncestors, CorruptedInode, InvalidInode}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.SimpleImplementations
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future, Promise}

class DirectorySettingsCacheSuite extends AnyFunSuite with Matchers:

  private def directory(number: Long): DirectoryPointer =
    new DirectoryPointer(number, DataObjectPointer(ObjectId(new UUID(0, number)), PoolId(new UUID(1, 1))))

  private val root = directory(1)
  private val dirA = directory(2)
  private val dirB = directory(3)
  private val dirC = directory(4)
  private val sibling = directory(5)

  private def pool(n: Long): ObjectAllocatorId = PoolObjectAllocatorId(PoolId(new UUID(2, n)))
  private def group(n: Long): ObjectAllocatorId = GroupObjectAllocatorId(AllocationGroupId(new UUID(3, n)))

  /** The directories root <- dirA <- dirB <- dirC, and dirB's sibling. Everything runs on the test's thread, so a
    * walk is complete when it returns, unless a read it needs is held
    */
  private class Fixture:
    given ExecutionContext = ExecutionContext.parasitic

    private var nanos = 0L
    private val ticker = new Ticker:
      def read(): Long = nanos

    val cache = new DirectorySettingsCache(ticker)

    private var stored: Map[DirectoryPointer, (DirectorySettings, Option[DirectoryPointer])] = Map(
      root -> (DirectorySettings(), None),
      dirA -> (DirectorySettings(), Some(root)),
      dirB -> (DirectorySettings(), Some(dirA)),
      dirC -> (DirectorySettings(), Some(dirB)),
      sibling -> (DirectorySettings(), Some(dirA)))

    private var reads: List[DirectoryPointer] = Nil
    private var held: Map[DirectoryPointer, Promise[Unit]] = Map()

    def set(d: DirectoryPointer, settings: DirectorySettings): Unit = stored += d -> (settings, stored(d)._2)
    def move(d: DirectoryPointer, parent: DirectoryPointer): Unit = stored += d -> (stored(d)._1, Some(parent))
    def delete(d: DirectoryPointer): Unit = stored -= d

    def advance(d: FiniteDuration): Unit = nanos += d.toNanos

    /** Until `f` returns, reads of `d` that start do not complete. They yield the state from when they started, once
      * the returned promise is completed
      */
    def holding[T](d: DirectoryPointer)(f: => T): (T, Promise[Unit]) =
      val p = Promise[Unit]()
      held += d -> p
      try (f, p)
      finally held -= d

    private def read(d: DirectoryPointer): Future[(DirectorySettings, Option[DirectoryPointer])] =
      reads = d :: reads
      val result = stored.get(d) match
        case Some(state) => Future.successful(state)
        case None => Future.failed(InvalidInode(d.number))
      held.get(d).fold(result)(_.future.flatMap(_ => result))

    def start(d: DirectoryPointer): Future[List[(DirectoryPointer, DirectorySettings)]] = cache.chain(d)(read)

    def chain(d: DirectoryPointer): List[(DirectoryPointer, DirectorySettings)] = completed(start(d))

    def completed[T](f: Future[T]): T = f.value.getOrElse(fail("not complete")).get

    def path(d: DirectoryPointer): List[DirectoryPointer] = chain(d).map(_._1)

    /** The directories read since the last call, in order */
    def takeReads(): List[DirectoryPointer] =
      val r = reads.reverse
      reads = Nil
      r

  private val someSettings = DirectorySettings(dataAllocator = Some(pool(1)))

  test("a change sets, removes and keeps each setting on its own"):
    val before = DirectorySettings(Some(pool(1)), Some(pool(2)), Some(pool(3)), Some(new UUID(4, 4)), None)
    SettingsChange().isEmpty should be (true)
    SettingsChange().applyTo(before) should be (before)

    val change = SettingsChange(inodeAllocator = Some(Some(group(5))), dataAllocator = Some(None),
      directoryImplementation = Some(Some(new UUID(6, 6))))
    change.isEmpty should be (false)
    change.applyTo(before) should be (
      DirectorySettings(Some(group(5)), Some(pool(2)), None, Some(new UUID(4, 4)), Some(new UUID(6, 6))))

    val removal = SettingsChange(Some(None), Some(None), Some(None), Some(None), Some(None))
    removal.isEmpty should be (false)
    removal.applyTo(before) should be (DirectorySettings())

  test("the nearest directory that sets a setting wins, each setting on its own"):
    val f = new Fixture
    f.set(root, DirectorySettings(Some(pool(1)), Some(pool(2)), Some(pool(3)), Some(new UUID(4, 4)),
      Some(new UUID(5, 5))))
    f.set(dirA, DirectorySettings(directoryAllocator = Some(group(6)), dataAllocator = Some(group(7))))
    f.set(dirB, DirectorySettings(dataAllocator = Some(pool(8)), fileImplementation = Some(new UUID(9, 9))))
    f.set(dirC, DirectorySettings(directoryImplementation = Some(new UUID(10, 10))))

    EffectiveSettings(f.chain(dirC)) should be (EffectiveSettings(
      inodeAllocator = Setting(pool(1), Some(root)),
      directoryAllocator = Setting(group(6), Some(dirA)),
      dataAllocator = Setting(pool(8), Some(dirB)),
      fileImplementation = Setting(new UUID(9, 9), Some(dirB)),
      directoryImplementation = Setting(new UUID(10, 10), Some(dirC))))

  test("without an implementation setting the Simple implementations apply, with no source"):
    val f = new Fixture
    f.set(root, DirectorySettings(Some(pool(1)), Some(pool(2)), Some(pool(3))))
    EffectiveSettings(f.chain(dirC)) should be (EffectiveSettings(
      inodeAllocator = Setting(pool(1), Some(root)),
      directoryAllocator = Setting(pool(2), Some(root)),
      dataAllocator = Setting(pool(3), Some(root)),
      fileImplementation = Setting(SimpleImplementations.RegularFile.typeUUID, None),
      directoryImplementation = Setting(SimpleImplementations.Directory.typeUUID, None)))

  test("a root without one of the allocators is corrupted"):
    val all = DirectorySettings(Some(pool(1)), Some(pool(2)), Some(pool(3)))
    for incomplete <- List(all.copy(inodeAllocator = None), all.copy(directoryAllocator = None),
                           all.copy(dataAllocator = None)) do
      val f = new Fixture
      f.set(root, incomplete)
      val err = the [CorruptedInode] thrownBy EffectiveSettings(f.chain(dirC))
      err.inodeNumber should be (root.number)

  test("a second walk reads nothing, and a sibling's walk reads only the sibling"):
    val f = new Fixture
    f.path(dirB) should be (List(dirB, dirA, root))
    f.takeReads() should be (List(dirB, dirA, root))
    f.path(dirB) should be (List(dirB, dirA, root))
    f.takeReads() should be (Nil)
    f.path(sibling) should be (List(sibling, dirA, root))
    f.takeReads() should be (List(sibling))

  test("an invalidated directory is read again, and its descendants see the change without being read"):
    val f = new Fixture
    f.chain(dirC)
    f.takeReads()
    f.set(dirA, someSettings)
    f.chain(dirC)(2) should be ((dirA, DirectorySettings()))
    f.cache.invalidate(dirA.pointer.id)
    f.chain(dirC)(2) should be ((dirA, someSettings))
    f.takeReads() should be (List(dirA))

  test("entries are read again once a minute has passed, and not before"):
    val f = new Fixture
    f.chain(dirC)
    f.takeReads()
    f.advance(59.seconds)
    f.chain(dirC)
    f.takeReads() should be (Nil)
    f.advance(2.seconds)
    f.chain(dirC)
    f.takeReads() should be (List(dirC, dirB, dirA, root))

  test("a read that an invalidation overtakes is not cached"):
    val f = new Fixture
    val (walk, release) = f.holding(dirA)(f.start(dirA))
    f.set(dirA, someSettings)
    f.cache.invalidate(dirA.pointer.id)
    release.success(())
    f.completed(walk).head should be ((dirA, DirectorySettings()))
    f.takeReads() should be (List(dirA, root))
    f.chain(dirA).head should be ((dirA, someSettings))
    f.takeReads() should be (List(dirA))

  test("a walk after an invalidation does not join the read it overtook, which leaves the newer read alone"):
    val f = new Fixture
    val (older, releaseOlder) = f.holding(dirA)(f.start(dirA))
    f.set(dirA, someSettings)
    f.cache.invalidate(dirA.pointer.id)
    val (newer, releaseNewer) = f.holding(dirA)(f.start(dirA))
    f.takeReads() should be (List(dirA, dirA))

    releaseOlder.success(())
    f.completed(older).head should be ((dirA, DirectorySettings()))
    f.takeReads() should be (List(root))
    val joined = f.start(dirA)
    joined.isCompleted should be (false)

    releaseNewer.success(())
    f.completed(newer).head should be ((dirA, someSettings))
    f.completed(joined).head should be ((dirA, someSettings))
    f.chain(dirA).head should be ((dirA, someSettings))
    f.takeReads() should be (Nil)

  test("concurrent walks share one read per directory"):
    val f = new Fixture
    val ((walks, releaseA), releaseB) = f.holding(dirB):
      f.holding(dirA):
        List(f.start(dirC), f.start(dirB), f.start(sibling))
    f.takeReads() should be (List(dirC, dirB, sibling, dirA))
    releaseB.success(())
    walks.exists(_.isCompleted) should be (false)
    releaseA.success(())
    walks.map(f.completed(_).map(_._1)) should be (
      List(List(dirC, dirB, dirA, root), List(dirB, dirA, root), List(sibling, dirA, root)))
    f.takeReads() should be (List(root))

  test("a failed read is not remembered"):
    val f = new Fixture
    val (walk, release) = f.holding(dirA)(f.start(dirB))
    val failure = new Exception("transient")
    release.failure(failure)
    walk.value.get.failed.get should be theSameInstanceAs failure
    f.takeReads() should be (List(dirB, dirA))
    f.path(dirB) should be (List(dirB, dirA, root))
    f.takeReads() should be (List(dirA, root))

  test("a read that throws fails the walk and is not remembered"):
    val f = new Fixture
    val failure = new Exception("thrown")
    val walk = f.cache.chain(dirA)(_ => throw failure)
    walk.value.get.failed.get should be theSameInstanceAs failure
    f.path(dirA) should be (List(dirA, root))

  test("a walk over a deleted ancestor starts again from fresh reads"):
    val f = new Fixture
    f.chain(dirC)
    f.takeReads()
    f.move(dirB, root)
    f.set(dirB, someSettings)
    f.delete(dirA)
    f.cache.invalidate(dirA.pointer.id)
    f.chain(dirC) should be (List((dirC, DirectorySettings()), (dirB, someSettings), (root, DirectorySettings())))
    f.takeReads() should be (List(dirA, dirC, dirB))
    f.path(dirC) should be (List(dirC, dirB, root))
    f.takeReads() should be (Nil)

  test("a walk that starts again does not join a read begun before"):
    val f = new Fixture
    f.chain(dirC)
    f.delete(dirA)
    f.cache.invalidate(dirA.pointer.id)
    val (walk, releaseA) = f.holding(dirA)(f.start(dirC))
    f.cache.invalidate(dirB.pointer.id)
    val (_, releaseB) = f.holding(dirB)(f.start(dirB))
    f.move(dirB, root)
    f.takeReads()

    releaseA.success(())
    f.completed(walk).map(_._1) should be (List(dirC, dirB, root))
    f.takeReads() should be (List(dirC, dirB))

    releaseB.success(())
    f.path(dirC) should be (List(dirC, dirB, root))

  test("a walk over cached parents that form a circle starts again"):
    val f = new Fixture
    f.chain(dirB)
    f.move(dirB, root)
    f.move(dirA, dirB)
    f.cache.invalidate(dirA.pointer.id)
    f.takeReads()
    f.path(dirA) should be (List(dirA, dirB, root))
    f.takeReads() should be (List(dirA, dirA, dirB))

  test("a walk that fails twice fails, and does not loop"):
    val deleted = new Fixture
    deleted.delete(dirA)
    deleted.start(dirC).value.get.failed.get should be (InvalidInode(dirA.number))
    deleted.takeReads() should be (List(dirC, dirB, dirA, dirC, dirB, dirA))

    val circular = new Fixture
    circular.move(dirA, dirB)
    a [CircularAncestors] should be thrownBy circular.chain(dirC)
    circular.takeReads() should be (List(dirC, dirB, dirA, dirC, dirB, dirA))

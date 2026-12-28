package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker
import io.github.aspen_ddp.aspen.client.internal.transaction.MissedUpdateMarker.MissedUpdate
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRevision, ObjectType}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** From a store's abort vote to the repair of its copy, through the stores and the host of a TestNetwork. Its host has
  * no background tasks, so no tick, scan or sweep ever runs: what is repaired here is repaired as a suspect.
  */
class SuspectIntegrationSuite extends IntegrationTestSuite:

  private val withoutSuspects = "without suspect repairs a transaction over two objects with a stale copy each keeps aborting"

  override def testHostOptionsFor(name: String): TestNetwork.HostOptions =
    TestNetwork.HostOptions(suspectRepairs = name != withoutSuspects)

  /** Objects whose entries a scan would reach before those of any object allocated here */
  private val ahead: List[ObjectId] = (1 to 50).toList.map(n => ObjectId(new UUID(0, n)))

  private def allocate(): Future[DataObjectPointer] =
    client.transactUntilSuccessful: tx =>
      given Transaction = tx
      tx.replaySafe("test")
      for
        pool <- client.getStoragePool(PoolId.BootstrapPoolId)
        ptr <- PoolObjectAllocator(client, pool).allocateDataObject(DataBuffer(Array[Byte](0)))
      yield ptr

  private def overwrite(ptrs: DataObjectPointer*): Future[Unit] =
    for
      states <- Future.traverse(ptrs.toList)(client.read(_))
      tx = client.newTransaction()
      _ = states.foreach(s => tx.overwrite(s.pointer, s.revision, DataBuffer(Array[Byte](1))))
      _ <- tx.commit()
    yield ()

  /** The revision of store `i`'s own copy */
  private def heldRevision(i: Int, ptr: DataObjectPointer): ObjectRevision = net.stores(i).m(ptr.id).metadata.revision

  private def isStale(i: Int, ptr: DataObjectPointer): Boolean = heldRevision(i, ptr) != heldRevision(2, ptr)

  private def hasEntry(store: StoreId, id: ObjectId): Future[Boolean] =
    for
      pool <- client.getStoragePool(PoolId.BootstrapPoolId)
      entry <- pool.errorTree.get(MissedUpdateMarker.errorKey(store, id))
    yield entry.isDefined

  /** An object with one stale copy, on `store`, and its ErrorTree entry */
  private def staleOn(store: StoreId): Future[DataObjectPointer] =
    for
      ptr <- allocate()
      _ <- waitForTransactionsToComplete()
      _ <- net.withStoreBehind(store, ptr.id)(overwrite(ptr))
      _ <- waitForTransactionsToComplete()
      marked <- hasEntry(store, ptr.id)
    yield
      marked shouldBe true
      ptr

  /** Objects A and B, A stale on store 0 and B on store 1, each behind 50 entries of other objects */
  private def blocked(): Future[(DataObjectPointer, DataObjectPointer)] =
    for
      a <- staleOn(net.storeId0)
      b <- staleOn(net.storeId1)
      _ <- client.missedUpdateMarker.mark(
             for
               store <- List(net.storeId0, net.storeId1)
               id <- ahead
             yield MissedUpdate(store, id, Some(ObjectType.Data), Array[Byte](1), HLCTimestamp.Zero))
      _ <- waitForTransactionsToComplete()
    yield
      isStale(0, a) shouldBe true
      isStale(1, a) shouldBe false
      isStale(0, b) shouldBe false
      isStale(1, b) shouldBe true
      (a, b)

  /** How many of the entries ahead of A's and B's are still there */
  private def aheadLeft(): Future[Int] =
    Future.traverse(for { s <- List(net.storeId0, net.storeId1); id <- ahead } yield (s, id))(hasEntry(_, _))
      .map(_.count(identity))

  /** Completes once `done` holds, draining events meanwhile. The limit only ends a test that would hang */
  private def until(what: String)(done: => Boolean): Future[Unit] =
    val limit = System.nanoTime() + 100.seconds.toNanos
    def check(): Future[Unit] =
      if done then
        Future.unit
      else if System.nanoTime() > limit then
        Future(fail(s"timed out waiting for $what"))
      else
        Future(net.handleEvents()).flatMap(_ => check())
    check()

  atest(withoutSuspects):
    for
      (a, b) <- blocked()
      _ <- recoverToSucceededIf[TransactionAborted](overwrite(a, b))
      _ <- waitForTransactionsToComplete()
      // Reads of the trees, as a suspect's handling would make
      left <- aheadLeft()
      _ <- recoverToSucceededIf[TransactionAborted](overwrite(a, b))
    yield
      isStale(0, a) shouldBe true
      isStale(1, b) shouldBe true
      left shouldBe 100

  atest("an abort has the stale copies that caused it repaired at once, and the retry commits"):
    for
      (a, b) <- blocked()
      _ <- recoverToSucceededIf[TransactionAborted](overwrite(a, b))
      _ <- until("the repair of both copies")(!isStale(0, a) && !isStale(1, b))
      _ <- overwrite(a, b)
      left <- aheadLeft()
    yield
      left shouldBe 100

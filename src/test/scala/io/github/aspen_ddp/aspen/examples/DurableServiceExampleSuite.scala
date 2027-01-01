package io.github.aspen_ddp.aspen.examples

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyAlreadyExists, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.compute.{DurableService, DurableServiceFactory}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The example of UsageGuide.md ("Durable Services"), run as a normal test so the guide can never drift from a working
  * API. `createQueue` is reproduced in the guide verbatim. No host runs the service here: the example only registers it
  */
class DurableServiceExampleSuite extends IntegrationTestSuite:

  private given ExecutionContext = executionContext

  private object QueueService extends DurableServiceFactory:
    val typeUUID: UUID = UUID.fromString("0d6a5f0e-6c0b-4b57-9d0f-0c2f6a1f5e21")
    def createService(client: AspenClient, statePointer: KeyValueObjectPointer,
                      state: KeyValueObjectState): DurableService = () => ()

  private val RootKey = Key("root")
  private val ServiceStateKey = Key("service-state")

  // ---- UsageGuide.md: Durable Services (begin) ----
  // The id is chosen outside of the retried block: it is the same for every attempt
  def createQueue(root: KeyValueObjectPointer, serviceId: UUID): Future[Unit] =
    val retry = StopRetrying.collisionRetry()

    client.transactUntilSuccessfulWithRecovery(retry.onFailure): tx =>
      given Transaction = tx
      for
        // If an earlier attempt may have committed, its service is registered and the root names that service's state
        registered <- if retry.mayHaveCommitted then client.getDurableServiceState(serviceId) else Future.successful(None)
        kvos <- client.settledReader.read(root)
        stored = kvos.contents.get(ServiceStateKey).map(vs => KeyValueObjectPointer(vs.value.bytes))
        _ <-
          if registered.isDefined && registered == stored then
            Future.unit // It did commit. An empty transaction always succeeds
          else
            // Fails with KeyAlreadyExists if something else uses the id
            val initialState = Map(RootKey -> root.toArray)
            client.prepareRegisterDurableService(QueueService.typeUUID, serviceId, initialState).map: state =>
              tx.update(root, Some(kvos.revision), None, Nil, List(Insert(ServiceStateKey, state.toArray)))
      yield ()
  // ---- UsageGuide.md: Durable Services (end) ----

  /** The queue's root object, which stands for what a real application has registered under a name */
  private def newRoot(): Future[KeyValueObjectPointer] =
    for
      pool <- client.getStoragePool(Radicle.poolId)
      ptr <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("test")
        pool.allocator.allocateKeyValueObject(Map.empty)
      _ <- waitForTransactionsToComplete()
    yield ptr

  private def storedState(root: KeyValueObjectPointer): Future[Option[KeyValueObjectPointer]] =
    for
      _ <- waitForTransactionsToComplete()
      kvos <- client.read(root)
    yield kvos.contents.get(ServiceStateKey).map(vs => KeyValueObjectPointer(vs.value.bytes))

  atest("the service is created with the object that points to it"):
    val id = UUID.randomUUID()
    for
      root <- newRoot()
      _ <- createQueue(root, id)
      stored <- storedState(root)
      found <- client.getDurableServiceState(id)
      state <- client.read(found.get)
    yield
      stored shouldBe found
      KeyValueObjectPointer(state.contents(RootKey).value.bytes) shouldBe root

  atest("an attempt that committed with an unknown outcome is recognized"):
    val id = UUID.randomUUID()
    for
      root <- newRoot()
      _ = net.reportCommitAsUnknown(_.allocatingObjects.nonEmpty)
      _ <- createQueue(root, id)
      stored <- storedState(root)
      found <- client.getDurableServiceState(id)
    yield
      net.pendingUnknownCommits shouldBe 0
      stored shouldBe defined
      stored shouldBe found

  atest("an id that something else uses is refused"):
    val id = UUID.randomUUID()
    for
      root <- newRoot()
      other <- client.transact: tx =>
        client.prepareRegisterDurableService(UUID.randomUUID(), id, Map.empty)(using tx)
      _ <- waitForTransactionsToComplete()
      err <- createQueue(root, id).failed
      stored <- storedState(root)
      found <- client.getDurableServiceState(id)
    yield
      err shouldBe a[KeyAlreadyExists]
      stored shouldBe None
      found shouldBe Some(other)

  // The attempt whose outcome was unknown committed, but by the retry its service is gone and the id used by another
  atest("an id that something else uses is refused after an unknown outcome"):
    val id = UUID.randomUUID()
    def replaceService(): Future[Unit] =
      for
        _ <- waitForTransactionsToComplete()
        _ <- client.transact(tx => client.prepareUnregisterDurableService(id)(using tx))
        _ <- waitForTransactionsToComplete()
        _ <- client.transact(tx => client.prepareRegisterDurableService(UUID.randomUUID(), id, Map.empty)(using tx))
        _ <- waitForTransactionsToComplete()
      yield ()
    for
      root <- newRoot()
      _ = net.reportCommitAsUnknown(_.allocatingObjects.nonEmpty)
      _ = net.client.beforeRetry = _ => replaceService()
      err <- createQueue(root, id).failed
      _ = net.client.beforeRetry = _ => Future.unit
      stored <- storedState(root)
      found <- client.getDurableServiceState(id)
    yield
      net.pendingUnknownCommits shouldBe 0
      err shouldBe a[KeyAlreadyExists]
      stored shouldBe defined
      found shouldBe defined
      stored should not be found

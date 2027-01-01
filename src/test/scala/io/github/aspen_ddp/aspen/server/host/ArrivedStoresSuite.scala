package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.{ArrivedStoreStatusRequest, StoreArrived, TxStatusRequest, TxStatusResponse}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.Host
import io.github.aspen_ddp.aspen.server.store.backend.Backend

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}

/** A host that holds a store's arrived copy, not yet served, announces it and answers status queries for it: only when no
 *  copy of the store can join the transaction any more, and the store's transfer still stands */
class ArrivedStoresSuite extends IntegrationTestSuite with ControlFixture:

  private val store = StoreId(PoolId.BootstrapPoolId, 1)
  private val asker = StoreId(PoolId.BootstrapPoolId, 2)
  private val elsewhere = HostId(new UUID(9, 9))

  @volatile private var clock: Long = 0

  /** A host holding `store`'s copy, arrived, its metadata update held until `update` completes */
  private final case class Arrived(host: Host, dev: os.Path, service: StagedTransferService, update: Promise[Unit]):
    def arrivals: ArrivedStores = host.control.arrivedStores

    /** A query for a transaction `age` milliseconds older than the youngest the host may answer for */
    def query(age: Long = 1, to: StoreId = store): TxStatusRequest =
      TxStatusRequest(to, asker, TransactionId(UUID.randomUUID()), UUID.randomUUID(),
        HLCTimestamp((clock - arrivals.answerLimit.toMillis - age) << 16))

  private var replies = Vector[TxStatusResponse]()

  /** Runs the host until `condition`, for at most `rounds` */
  private def pump(host: Host, rounds: Int = 20)(condition: => Boolean): Future[Unit] =
    given ExecutionContext = executionContext
    if condition || rounds == 0 then Future.unit
    else
      host.testingOnlyHandleEvents()
      for
        _ <- yieldUntil(condition, 20)
        _ <- waitForTransactionsToComplete()
        _ <- pump(host, rounds - 1)(condition)
      yield ()

  /** Long enough for an answer that is due */
  private def settle(host: Host): Future[Unit] = pump(host, 6)(false)

  private def receiving(): Future[Arrived] =
    given ExecutionContext = executionContext
    clock = System.currentTimeMillis()
    val hostRoot = newHostDir()
    val dev = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val service = new StagedTransferService
    val host = newHost(hostRoot, transferService = service, adjustSeams = _.copy(wallClockMillis = () => clock))
    net.dropTxMessage =
      case r: TxStatusResponse if r.from == store =>
        replies :+= r
        true
      case _ => false
    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(store, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(host)
      _ <- pump(host)(service.startedTransfersIn == Set(store))
      _ = net.takeCapturedGossip()
    yield Arrived(host, dev, service, recorded(host).holdTransferOutcomes())

  private def phase(a: Arrived): Option[Phase] = CopyFixtures.phaseOf(a.dev, store)

  private def arrived(): Future[Arrived] =
    given ExecutionContext = executionContext
    for
      a <- receiving()
      _ = a.service.finishTransferIn(store)
      _ <- pump(a.host)(a.arrivals.ready(store))
    yield
      a.arrivals.ready(store) should be(true)
      phase(a).exists(_.isInstanceOf[Phase.Arrived]) should be(true)
      a

  private def announcements(): List[StoreArrived] = net.takeCapturedGossip().collect { case g: StoreArrived => g }

  /** The replies to queries `qs`, once every answer that is due has been given */
  private def ask(a: Arrived, qs: TxStatusRequest*): Future[Vector[TxStatusResponse]] =
    given ExecutionContext = executionContext
    replies = Vector()
    qs.foreach(a.arrivals.answer)
    settle(a.host).map(_ => replies)

  private def unknown(q: TxStatusRequest): TxStatusResponse =
    TxStatusResponse(asker, q.to, q.transactionId, q.requestUUID, None)

  atest("an arrived copy is announced on arrival and at each announce, until it goes live"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      first = announcements()
      _ = a.arrivals.announce()
      second = announcements()
      _ = a.update.success(())
      _ <- pump(a.host)(phase(a).contains(Phase.Live))
      _ = announcements()
      _ = a.arrivals.announce()
    yield
      first.map(g => (g.storeId, g.hostId)) should be(List((store, a.host.hostId)))
      second.map(g => (g.storeId, g.hostId)) should be(List((store, a.host.hostId)))
      phase(a) should be(Some(Phase.Live))
      announcements() should be(Nil)

  atest("a query for a transaction past the limit is answered once, to its asker"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query()
      answers <- ask(a, q)
    yield answers should be(Vector(unknown(q)))

  atest("a query sent to the host as a message is answered"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query()
      _ = replies = Vector()
      _ = a.host.receiveHostMessage(ArrivedStoreStatusRequest(a.host.hostId, client.clientId, q))
      _ <- settle(a.host)
    yield replies should be(Vector(unknown(q)))

  atest("a younger transaction, a store served elsewhere and one never heard of are not answered for"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      young <- ask(a, a.query(age = 0))
      others <- ask(a, a.query(to = asker), a.query(to = StoreId(PoolId(new UUID(7, 7)), 0)))
    yield
      young should be(Vector())
      others should be(Vector())

  atest("a copy whose saved state cannot be read is not answered for"):
    given ExecutionContext = executionContext
    for
      a <- receiving()
      _ = holdDevice(a.host, a.dev)
      _ = a.service.finishTransferIn(store)
      _ <- pump(a.host)(heldJobs(a.host, a.dev).contains(JobKind.Move))
      _ = passHeldJob(a.host, a.dev)
      _ <- pump(a.host)(phase(a).exists(_.isInstanceOf[Phase.Arrived]) &&
                        heldJobs(a.host, a.dev).contains(JobKind.LoadInputs))
      _ = os.remove(Backend.crlSaveFile(CopyFixtures.copyPath(a.dev, store).get))
      _ = releaseDevice(a.host, a.dev)
      _ <- settle(a.host)
      answers <- ask(a, a.query())
    yield
      phase(a).exists(_.isInstanceOf[Phase.Arrived]) should be(true)
      answers should be(Vector())

  atest("after the transfer was aborted, a host that has not heard of it does not answer"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      aborted <- client.abortStoreTransfer(store)
      _ <- waitForTransactionsToComplete()
      answers <- ask(a, a.query())
    yield
      aborted should be(true)
      phase(a).exists(_.isInstanceOf[Phase.Arrived]) should be(true)
      answers should be(Vector())

  atest("a copy of an earlier transfer of the store to the same device is not answered for"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      _ <- client.abortStoreTransfer(store)
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(store, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      answers <- ask(a, a.query())
    yield
      phase(a).exists(_.isInstanceOf[Phase.Arrived]) should be(true)
      answers should be(Vector())

  atest("a copy whose device is unloaded while its transfer is checked is not answered for"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      _ = replies = Vector()
      _ = a.arrivals.answer(a.query())
      _ = a.host.control.shutdown.unloadDevice(net.secondDeviceId)
      _ <- settle(a.host)
      unloaded = replies
      b <- ask(a, a.query())
    yield
      unloaded should be(Vector())
      b should be(Vector())

  atest("queries that arrive during a check are all answered from one later check"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      before = recorded(a.host).transferSourceReads.size
      qs = List.fill(3)(a.query())
      answers <- ask(a, qs*)
    yield
      answers.toSet should be(qs.map(unknown).toSet)
      answers.size should be(3)
      recorded(a.host).transferSourceReads.size - before should be(2)

  private def forwarded(): List[ArrivedStoreStatusRequest] =
    net.takeCapturedHostMessages().collect { case m: ArrivedStoreStatusRequest => m }

  atest("a query is also sent to the host that announced its store, for 30 s after it last did"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query(to = asker)
      _ = forwarded()
      _ = a.arrivals.ask(q)
      unheard = forwarded()
      _ = a.host.receiveStoreArrived(StoreArrived(asker, elsewhere, HLCTimestamp.now))
      _ = a.arrivals.ask(q)
      heard = forwarded()
      _ = clock += 30_000
      _ = a.arrivals.ask(q)
      last = forwarded()
      _ = clock += 1
      _ = a.arrivals.ask(q)
    yield
      unheard should be(Nil)
      heard should be(List(ArrivedStoreStatusRequest(elsewhere, client.clientId, q)))
      last.size should be(1)
      forwarded() should be(Nil)

  atest("every host that announced the store lately is asked"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query(to = asker)
      other = HostId(new UUID(8, 8))
      _ = a.host.receiveStoreArrived(StoreArrived(asker, elsewhere, HLCTimestamp.now))
      _ = a.host.receiveStoreArrived(StoreArrived(asker, other, HLCTimestamp.now))
      _ = forwarded()
      _ = a.arrivals.ask(q)
    yield forwarded().map(_.toHost).toSet should be(Set(elsewhere, other))

  // Its copy here may be of an aborted transfer that this host has not heard the end of
  atest("a store with a copy arrived here is also asked for where it was announced"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query()
      _ = a.host.receiveStoreArrived(StoreArrived(store, elsewhere, HLCTimestamp.now))
      _ = forwarded()
      _ = replies = Vector()
      _ = a.arrivals.ask(q)
      _ <- settle(a.host)
    yield
      forwarded().map(_.toHost) should be(List(elsewhere))
      replies should be(Vector(unknown(q)))

  atest("a check that does not end is given up, and later queries are answered"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      _ = recorded(a.host).hangTransferSourceReads = true
      during <- ask(a, a.query())
      _ = recorded(a.host).hangTransferSourceReads = false
      _ = scheduler(a.host).runWhere(_ == ArrivedStores.CheckLimit)
      _ <- settle(a.host)
      q = a.query()
      after <- ask(a, q)
    yield
      during should be(Vector())
      after should be(Vector(unknown(q)))

  atest("a query of a store of the same host is answered here, and sent nowhere"):
    given ExecutionContext = executionContext
    for
      a <- arrived()
      q = a.query()
      _ = forwarded()
      _ = replies = Vector()
      _ = a.arrivals.ask(q)
      _ <- settle(a.host)
    yield
      replies should be(Vector(unknown(q)))
      forwarded() should be(Nil)

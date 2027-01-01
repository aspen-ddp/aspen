package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.network.{ArrivedStoreStatusRequest, StoreArrived, TxPrepare, TxPrepareResponse, TxStatusResponse}
import io.github.aspen_ddp.aspen.server.Host

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** A store of the bootstrap pool is offline while it moves, and the metadata update that ends its move is a transaction
 *  of that same pool. Here the two stores left split their votes between that update and the one of another store that
 *  moves to the same device: each gets one vote to commit and one to abort. Neither can be decided by votes, and expiry
 *  (docs/safety/paxos-transactions.md 10.10) holds both while a store is silent. The moving store is, until its update
 *  commits: the host its copy arrived on answers for it (ArrivedStores) */
class TransferSplitVoteSuite extends IntegrationTestSuite with ControlFixture:

  private val moving = StoreId(PoolId.BootstrapPoolId, 0)
  // Of another pool, whose state is in the bootstrap pool, as that of all pools is
  private val other = StoreId(PoolId.InitialMetadataPoolId, 0)

  // Short, so that the stores' expiry of undecided transactions starts within seconds
  override def testHostOptions: TestNetwork.HostOptions =
    TestNetwork.HostOptions(heartbeatPeriod = 100.millis, recordCrl = true, recoveryDrivers = true,
      transactionHorizon = 2.seconds)

  /** Takes the moving store off the network, and delivers the prepares of the next two transactions in crossed order:
   *  the first one's reaches store 1 first, the second one's store 2. So each gets one vote to commit and one to
   *  abort */
  private final class SplitVote:
    @volatile var online = false
    private var held = Vector[TxPrepare]()
    private var crossed = false

    def transactions: Vector[TransactionId] = held.map(_.transactionId).distinct

    net.unreachableStores += moving
    net.recordTxMessage = msg => msg.from == moving && msg.isInstanceOf[TxPrepareResponse]
    net.dropClientRequest = msg => !online && msg.toStore == moving
    net.dropTxMessage = msg =>
      if !online && (msg.to == moving || msg.from == moving && !isClients(msg) && !isArrivedAnswer(msg)) then true
      else msg match
        case p: TxPrepare if p.fromClient && !crossed =>
          held :+= p
          true
        case _ => false

    private def isClients(msg: Any): Boolean = msg match
      case p: TxPrepare => p.fromClient
      case _ => false

    /** The moving store is closed, so this is its new host's */
    private def isArrivedAnswer(msg: Any): Boolean = msg.isInstanceOf[TxStatusResponse]

    /** Delivers the held prepares once those of both transactions are here */
    def deliverCrossed(): Unit =
      if !crossed && transactions.size == 2 && held.size == 4 then
        crossed = true
        val List(first, second) = transactions.toList: @unchecked
        def deliver(txid: TransactionId, index: Int): Unit =
          held.filter(p => p.transactionId == txid && p.to.poolIndex == index).foreach(net.deliverTransactionMessage)
        deliver(first, 1)
        deliver(second, 2)
        deliver(second, 1)
        deliver(first, 2)

    /** Whether the votes were split, and neither store left holds either transaction any more */
    def ended: Boolean = crossed && List(net.store1, net.store2).map(_.storeId).forall: storeId =>
      net.hostFor(storeId).control.router.loaded.get(storeId).exists: store =>
        !transactions.exists(store.frontend.transactions.contains)

    /** The split transactions that the moving store answered a prepare of */
    def votedByMoving: Set[TransactionId] =
      net.takeRecordedTxMessages().map(_.transactionId).toSet.intersect(transactions.toSet)

    /** Loads the moving store anew, as the receiving host does, and puts it on the network */
    def bringOnline(): Future[Unit] =
      given ExecutionContext = executionContext
      if online then Future.unit
      else
        online = true
        val loaded = net.moveStore(net.store0, net.newHost(), closeFirst = true)
        net.handleEvents()
        loaded.map(_ => net.unreachableStores -= moving)

  private final case class Result(endedOffline: Boolean, status: String, votes: SplitVote,
                                  completed: Set[StoreId])

  /** Moves both stores to one device with their updates' votes split, waits until both transactions ended or for longer
   *  than expiry takes, and only then brings the moving store back. The updates' retries may collide and split again, so
   *  only then can their end be awaited.
   *  `answers` = false: the hosts do not hear of the arrival. `voterOnReceiver`: one of the stores left is served by the
   *  receiving host, which gossip of its own never reaches */
  private def splitTransfers(answers: Boolean = true, voterOnReceiver: Boolean = false): Future[Result] =
    given ExecutionContext = executionContext
    val hostRoot = newHostDir()
    writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val service = new StagedTransferService
    // With a store of the test network the host is run by the network too, so by a read that outlives the test and its
    // directory, which the check would report in the next test
    val host = newHost(hostRoot, transferService = service, verifyCopyRegistry = !voterOnReceiver, adjustSeams =
      // The CRL for the store left that the test may load here directly, of a device this host does not load
      _.copy(arrivedAnswerMargin = 500.millis, transferUpdatesTogether = true, unloadedDeviceCrl = Some(net.crl)))
    val both = Set(moving, other)

    def completed: Set[StoreId] = recorded(host).transferOutcomes.keySet.toSet

    /** Delivers what the test network only captures: the announcements, and the queries sent because of them */
    def relay(): Unit =
      net.takeCapturedGossip().foreach:
        case g: StoreArrived if answers => net.hostFor(StoreId(PoolId.BootstrapPoolId, 2)).receiveStoreArrived(g)
        case _ => ()
      net.takeCapturedHostMessages().foreach:
        case m: ArrivedStoreStatusRequest => host.receiveHostMessage(m)
        case _ => ()

    /** Runs the hosts until `condition`, for at most `limit` */
    def pump(limit: FiniteDuration)(step: => Unit)(condition: => Boolean): Future[Unit] =
      val deadline = limit.fromNow
      def loop(): Future[Unit] =
        host.testingOnlyHandleEvents()
        step
        relay()
        net.heartbeat()
        if condition || deadline.isOverdue() then Future.unit
        else client.after(10.millis).flatMap(_ => loop())
      loop()

    // Not waitForTransactionsToComplete: it does not run the hosts that the moved stores are on. At the end of a test too,
    // as atest then calls it
    def settled(): Future[Unit] = pump(20.seconds)(())(!net.hasTransactions).map: _ =>
      net.hasTransactions should be(false): Unit

    for
      _ <- net.createSecondDevice()
      _ <- settled()
      _ <- client.transferStore(moving, net.secondDeviceId)
      _ <- settled()
      _ <- client.transferStore(other, net.secondDeviceId)
      _ <- settled()
      _ = checkAllNow(host)
      _ <- pump(10.seconds)(())(service.startedTransfersIn == both)
      _ = service.startedTransfersIn should be(both)
      voter = if voterOnReceiver then net.moveStore(net.store1, host, closeFirst = true) else Future.unit
      _ <- pump(10.seconds)(())(voter.isCompleted)
      _ <- voter
      votes = new SplitVote
      _ = service.finishTransferIn(moving)
      _ = service.finishTransferIn(other)
      _ <- pump(if answers then 20.seconds else 8.seconds)(votes.deliverCrossed())(votes.ended)
      endedOffline = votes.ended
      status = net.transactionStatus()
      _ = votes.transactions.size should be >= 2
      _ = votes.bringOnline()
      // The client's retries back off for seconds
      _ <- pump(60.seconds)(())(completed == both)
      _ <- settled()
    yield
      Result(endedOffline, status, votes, completed)

  atest("transfer updates that split the votes of the stores left end while the moving store is offline"):
    given ExecutionContext = executionContext
    splitTransfers().map: result =>
      withClue(s"Undecided while the moving store was offline:\n${result.status}"):
        result.endedOffline should be(true)
      result.completed should be(Set(moving, other))

  atest("they end when a store left is served by the receiving host itself"):
    given ExecutionContext = executionContext
    splitTransfers(voterOnReceiver = true).map: result =>
      withClue(s"Undecided while the moving store was offline:\n${result.status}"):
        result.endedOffline should be(true)
      result.completed should be(Set(moving, other))

  // So serving the arrived copy early would not let it decide them by its vote: it refuses what started before its load
  atest("a store loaded after the votes split votes on neither transaction, but its return ends both"):
    given ExecutionContext = executionContext
    splitTransfers(answers = false).map: result =>
      result.endedOffline should be(false)
      result.votes.votedByMoving should be(Set())
      result.completed should be(Set(moving, other))

package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.common.network.{TxPrepare, TxPrepareResponse}
import io.github.aspen_ddp.aspen.server.Host

import scala.concurrent.duration.*
import scala.concurrent.{ExecutionContext, Future}

/** A store of the bootstrap pool is offline while it moves, and the metadata update that ends its move is a transaction
 *  of that same pool. Here the two stores left split their votes between that update and the one of another store that
 *  moves to the same device: each gets one vote to commit and one to abort. Neither can be decided by votes, and expiry
 *  (docs/safety/paxos-transactions.md 10.10) holds both while a store is silent. The moving store is, until its update
 *  commits */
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
      if !online && (msg.to == moving || msg.from == moving && !isClients(msg)) then true
      else msg match
        case p: TxPrepare if p.fromClient && !crossed =>
          held :+= p
          true
        case _ => false

    private def isClients(msg: Any): Boolean = msg match
      case p: TxPrepare => p.fromClient
      case _ => false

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

  private final case class Result(completedOffline: Set[StoreId], status: String, votes: SplitVote,
                                  completed: Set[StoreId])

  /** Moves both stores to one device with their updates' votes split, waits several times as long as expiry takes, and
   *  only then brings the moving store back if its host has not done so, which also ends the test's transactions */
  private def splitTransfers(): Future[Result] =
    given ExecutionContext = executionContext
    val hostRoot = newHostDir()
    val dev = writeDevice(hostRoot, "dev0", net.secondDeviceId)
    val service = new StagedTransferService
    val host = newHost(hostRoot, transferService = service)
    val both = Set(moving, other)

    def served: Boolean = CopyFixtures.phaseOf(dev, moving).contains(Phase.Live)
    def completed: Set[StoreId] = recorded(host).transferOutcomes.keySet.toSet

    /** Runs the hosts until `condition`, for at most `limit`. Not with waitForTransactionsToComplete: these may not */
    def pump(limit: FiniteDuration)(step: => Unit)(condition: => Boolean): Future[Unit] =
      val deadline = limit.fromNow
      def loop(): Future[Unit] =
        host.testingOnlyHandleEvents()
        step
        net.heartbeat()
        if condition || deadline.isOverdue() then Future.unit
        else client.after(10.millis).flatMap(_ => loop())
      loop()

    for
      _ <- net.createSecondDevice()
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(moving, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ <- client.transferStore(other, net.secondDeviceId)
      _ <- waitForTransactionsToComplete()
      _ = checkAllNow(host)
      _ <- pump(10.seconds)(())(service.startedTransfersIn == both)
      _ = service.startedTransfersIn should be(both)
      votes = new SplitVote
      _ = service.finishTransferIn(moving)
      _ = service.finishTransferIn(other)
      _ <- pump(12.seconds){ votes.deliverCrossed(); if served then votes.bringOnline() }(completed == both)
      completedOffline = completed
      status = net.transactionStatus()
      _ = votes.transactions.size should be >= 2
      _ = votes.bringOnline()
      // The client's retries back off for seconds
      _ <- pump(60.seconds)(())(completed == both)
    yield
      Result(completedOffline, status, votes, completed)

  atest("two transfers complete though their updates split the votes of the stores left"):
    given ExecutionContext = executionContext
    splitTransfers().map: result =>
      withClue(s"Undecided while the moving store was offline:\n${result.status}"):
        result.completedOffline should be(Set(moving, other))

  // So serving the arrived copy early would not let it decide them by its vote: it refuses what started before its load
  atest("a store loaded after the votes split votes on neither transaction, but its return ends both"):
    given ExecutionContext = executionContext
    splitTransfers().map: result =>
      result.votes.votedByMoving should be(Set())
      result.completed should be(Set(moving, other))

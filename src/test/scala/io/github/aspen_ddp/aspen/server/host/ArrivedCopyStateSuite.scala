package io.github.aspen_ddp.aspen.server.host

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.network.{TxAccept, TxMessage, TxPrepare, TxStatusRequest, TxStatusResponse}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Metadata, ObjectId, ObjectRefcount, ObjectRevision, ObjectType}
import io.github.aspen_ddp.aspen.common.paxos.{PersistentState, ProposalId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, ObjectUpdate, TransactionDescription, TransactionDisposition, TransactionHorizon, TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.server.crl.{CrashRecoveryLog, StoreRecoveryState, TransactionRecoveryState}
import io.github.aspen_ddp.aspen.server.rebuild.{RebuildDisk, RebuildingStore}
import io.github.aspen_ddp.aspen.server.store.{Frontend, FrontendSuite}
import io.github.aspen_ddp.aspen.server.store.backend.{Backend, MapBackend}
import io.github.aspen_ddp.aspen.server.store.cache.HostObjectCache
import io.github.aspen_ddp.aspen.server.transaction.TransactionStatusCache
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.duration.*

/** What an arrived copy says of a transaction must be what its store would say once loaded: every case is checked against
 *  a Frontend recovered from the same saved state */
class ArrivedCopyStateSuite extends AnyFunSuite with Matchers:
  import TxStatusResponse.TxStatus

  private val storeId = StoreId(PoolId(new UUID(0, 1)), 0)
  private val asker = StoreId(storeId.poolId, 1)
  private val ida = Replication(3, 2)
  private val oid = ObjectId(new UUID(0, 2))
  private val revision = new ObjectRevision(new UUID(0, 7))
  private val pointer = DataObjectPointer(oid, storeId.poolId, Array[Byte]())
  private val txid = TransactionId(new UUID(0, 5))
  /** Past the horizon, the expiry margin and the arrival margin */
  private val start = HLCTimestamp((System.currentTimeMillis() - 60_000) << 16)
  private val later = Some(HLCTimestamp((start.wallTime + 1_000) << 16))

  private val txd = TransactionDescription(txid, start, pointer, 0,
    List(DataUpdate(pointer, revision, DataUpdateOperation.Overwrite)), Nil, None, Nil, Nil, ida,
    Map(storeId.poolId -> ida))

  private def saved(vote: TransactionDisposition.Value,
                    status: TransactionStatus.Value = TransactionStatus.Unresolved,
                    accepted: Option[ProposalId] = None): StoreRecoveryState =
    StoreRecoveryState(List(TransactionRecoveryState(storeId, txd.serialize(),
      List(ObjectUpdate(oid, DataBuffer(Array[Byte](1)))), vote, status, PersistentState(accepted, accepted))))

  private def cacheWith(entry: Option[(Boolean, Boolean)]): TransactionStatusCache =
    val cache = new TransactionStatusCache()
    entry.foreach: (committed, finalized) =>
      cache.updateStatus(txid, if committed then TransactionStatus.Committed else TransactionStatus.Aborted, finalized)
    cache

  /** The reply of the store loaded from `state`; None: it is silent */
  private def loadedStoreSays(state: ArrivedCopyState, cache: TransactionStatusCache): Option[Option[TxStatus]] =
    val backend = new MapBackend(storeId)
    backend.bootstrapAllocate(oid, ObjectType.Data, Metadata(revision, ObjectRefcount(1, 1), HLCTimestamp(1)),
      DataBuffer(new Array[Byte](0)))
    val net = new FrontendSuite.TestNet
    val frontend = new Frontend(storeId, backend, new HostObjectCache(1024 * 1024).forStore(storeId), net,
      new FrontendSuite.TestCrl, cache, acceptorSince = state.acceptorSince, deferRecovery = true)
    backend.setCompletionHandler(op => frontend.backendOperationComplete(op))
    frontend.recover(state.saved)
    net.sentTx = Nil
    frontend.receiveTransactionMessage(TxStatusRequest(storeId, asker, txid, UUID.randomUUID(), start))
    net.sentTx.collectFirst { case r: TxStatusResponse => r.status }

  private def check(state: ArrivedCopyState, expected: Option[TxStatus], cached: Option[(Boolean, Boolean)] = None): Unit =
    state.answer(txid, start, cacheWith(cached).getStatus(txid)) shouldBe expected
    loadedStoreSays(state, cacheWith(cached)) shouldBe Some(expected)

  private def status(s: TransactionStatus.Value = TransactionStatus.Unresolved, finalized: Boolean = false,
                     holds: Boolean = true, acceptedAbort: Boolean = false, votedCommit: Boolean = false,
                     amnesiac: Boolean = false): Option[TxStatus] =
    Some(TxStatus(s, finalized, late = false, holdsAcceptorState = holds, acceptedAbort, votedCommit, amnesiac))

  test("a saved commit vote is reported"):
    check(ArrivedCopyState(saved(TransactionDisposition.VoteCommit), None), status(votedCommit = true))

  test("a saved abort vote is reported as a holder that did not vote commit"):
    check(ArrivedCopyState(saved(TransactionDisposition.VoteAbort), None), status())

  test("a saved transaction without a vote that accepted abort reports the accept"):
    val accepted = Some(ProposalId.initialProposal(0.toByte))
    check(ArrivedCopyState(saved(TransactionDisposition.Undetermined, accepted = accepted), None),
      status(acceptedAbort = true))

  test("a saved outcome is reported, not finalized"):
    check(ArrivedCopyState(saved(TransactionDisposition.VoteAbort, TransactionStatus.Aborted), None),
      status(TransactionStatus.Aborted))

  test("a saved commit vote counts before the host's cached outcome of another store's"):
    ArrivedCopyState(saved(TransactionDisposition.VoteCommit), None)
      .answer(txid, start, cacheWith(Some((true, true))).getStatus(txid)) shouldBe status(votedCommit = true)

  test("the host's cached outcome of a transaction the copy does not hold is reported"):
    val none = ArrivedCopyState(StoreRecoveryState.Empty, None)
    check(none, status(TransactionStatus.Committed, finalized = true, holds = false), Some((true, true)))
    check(none, status(TransactionStatus.Aborted, holds = false), Some((false, false)))

  test("a rebuilt copy's cached outcome of a transaction from before its acceptor is also amnesiac"):
    check(ArrivedCopyState(StoreRecoveryState.Empty, later),
      status(TransactionStatus.Committed, finalized = true, amnesiac = true), Some((true, true)))

  test("an unresolved cache entry says nothing"):
    val entry = Some(TransactionStatusCache.Entry(TransactionStatus.Unresolved, finalized = false))
    ArrivedCopyState(StoreRecoveryState.Empty, None).answer(txid, start, entry) shouldBe None

  test("a rebuilt copy is amnesiac for a transaction from before its acceptor"):
    check(ArrivedCopyState(StoreRecoveryState.Empty, later), status(amnesiac = true))

  test("a transaction the copy does not hold, or holds only an applied stub for, is unknown"):
    check(ArrivedCopyState(StoreRecoveryState.Empty, None), None)
    check(ArrivedCopyState(StoreRecoveryState(Nil, Map(txid -> start)), None), None)

  /** What a store reloaded from a copy that holds T without a vote sends when T's client and a driver go on: its host's
   *  clock is 8 s, the most assumed, behind that of a host that just became able to answer for T, given `margin` */
  private def sentBySourceReloadedAfterAnswer(margin: FiniteDuration): List[TxMessage] =
    val age = ArrivedStores.answerLimit(TransactionHorizon.Horizon, 1.second, margin).toMillis + 1
    val sourceClock = start.wallTime + age - 8_000
    val backend = new MapBackend(storeId)
    backend.bootstrapAllocate(oid, ObjectType.Data, Metadata(revision, ObjectRefcount(1, 1), HLCTimestamp(1)),
      DataBuffer(new Array[Byte](0)))
    val net = new FrontendSuite.TestNet
    val crl = new FrontendSuite.TestCrl
    val frontend = new Frontend(storeId, backend, new HostObjectCache(1024 * 1024).forStore(storeId), net, crl,
      new TransactionStatusCache(wallClockMillis = () => sourceClock), wallClockMillis = () => sourceClock,
      deferRecovery = true)
    backend.setCompletionHandler(op => frontend.backendOperationComplete(op))
    frontend.recover(saved(TransactionDisposition.Undetermined))
    val proposal = ProposalId.initialProposal(1.toByte)
    frontend.receiveTransactionMessage(TxPrepare(storeId, asker, txd, proposal,
      List(ObjectUpdate(oid, DataBuffer(Array[Byte](1)))), fromClient = true))
    frontend.receiveTransactionMessage(TxAccept(storeId, asker, txid, proposal))
    net.sentTx

  test("a source whose clock is 8 s behind, reloaded after an abort, neither votes nor accepts once it was answered for"):
    sentBySourceReloadedAfterAnswer(RebuildingStore.AcceptorSinceMargin) shouldBe Nil
    // What the margin is for
    sentBySourceReloadedAfterAnswer(Duration.Zero) should not be Nil

  private def withDir(f: os.Path => Unit): Unit =
    val dir = os.temp.dir(prefix = "aspen-arrived-copy")
    try f(dir) finally os.remove.all(dir)

  test("a copy whose save file holds nothing has an empty state"):
    withDir: dir =>
      CrashRecoveryLog.saveStoreState(storeId, StoreRecoveryState.Empty, Backend.crlSaveFile(dir))
      TransferDisk.readArrivedCopy(dir, storeId) shouldBe ArrivedCopyState(StoreRecoveryState.Empty, None)

  test("a missing save file fails the read: what the store took part in is not known"):
    withDir(dir => an[Exception] should be thrownBy TransferDisk.readArrivedCopy(dir, storeId))

  test("the save file and the acceptor's start are read"):
    withDir: dir =>
      CrashRecoveryLog.saveStoreState(storeId, saved(TransactionDisposition.VoteCommit), Backend.crlSaveFile(dir))
      RebuildDisk.writeAcceptorSince(dir, start)
      val state = TransferDisk.readArrivedCopy(dir, storeId)
      state.acceptorSince shouldBe Some(start)
      state.answer(txid, start, None) shouldBe status(votedCommit = true)

  test("an invalid save file fails the read"):
    withDir: dir =>
      os.write(Backend.crlSaveFile(dir), Array[Byte](1, 2, 3))
      an[Exception] should be thrownBy TransferDisk.readArrivedCopy(dir, storeId)

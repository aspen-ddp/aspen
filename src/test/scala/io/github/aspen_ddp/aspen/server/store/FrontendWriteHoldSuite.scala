package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.network.{AdmitWrites, ClientId, OpenWriteHold, ReleaseWriteHold, TxPrepareResponse,
  TxResolved, WriteHoldOpened, WritesDrained}
import io.github.aspen_ddp.aspen.common.objects.{Metadata, ObjectRefcount, ObjectRevision, ObjectType}
import io.github.aspen_ddp.aspen.common.paxos.PersistentState
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.{DataUpdate, DataUpdateOperation, ObjectUpdate, TransactionDescription,
  TransactionDisposition, TransactionId, TransactionStatus}
import io.github.aspen_ddp.aspen.server.crl.TransactionRecoveryState
import io.github.aspen_ddp.aspen.server.store.backend.MapBackend
import io.github.aspen_ddp.aspen.server.store.cache.HostObjectCache
import io.github.aspen_ddp.aspen.server.transaction.{TransactionStatusCache, Tx}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.concurrent.duration.{Duration, SECONDS}

/** A store honours write holds (hot-object repair design, section 4.2): a writer of a held object withholds its vote,
  * with no locks and no timer, until every hold covering it ends; admitted writers pass; WritesDrained answers once no
  * transaction holds locks on the object and no commit of it is pending. One Frontend over a MapBackend, as
  * FrontendSuite's collision-wait tests use; expiry is driven with an injected clock
  */
class FrontendWriteHoldSuite extends AnyFunSuite with Matchers:
  import FrontendSuite.{TestCrl, TestNet, DeferredCommitBackend, longLoaded, mkObjectState, mkPrepare, mktxd, oid1,
    op1, rev0, storeId, txid1, txid2}

  private val holdId = new UUID(7, 1)
  private val otherHoldId = new UUID(7, 2)
  private val repairer = ClientId(new UUID(7, 3))

  /** A Frontend whose backend holds op1 at rev0 */
  private def fixture(backend: MapBackend = new MapBackend(storeId)): (Frontend, MapBackend, TestNet) =
    val net = new TestNet
    val frontend = new Frontend(storeId, backend, new HostObjectCache(1024 * 1024).forStore(storeId), net, new TestCrl,
      new TransactionStatusCache(), loadedAt = longLoaded)
    backend.setCompletionHandler(op => frontend.backendOperationComplete(op))
    val os = mkObjectState(oid1)
    backend.bootstrapAllocate(oid1, os.objectType, os.metadata, os.data)
    (frontend, backend, net)

  /** An overwrite of op1 at rev0 */
  private def write(txid: TransactionId): TransactionDescription =
    mktxd().copy(transactionId = txid, requirements = List(DataUpdate(op1, rev0, DataUpdateOperation.Overwrite)))

  /** A client prepare of `txd`, with its data */
  private def prepare(frontend: Frontend, txd: TransactionDescription): Unit =
    frontend.receiveTransactionMessage(mkPrepare(txd, fromClient = true)
      .copy(objectUpdates = List(ObjectUpdate(oid1, DataBuffer(Array[Byte](1))))))

  private def votes(net: TestNet, txid: TransactionId): List[TransactionDisposition.Value] =
    net.sentTx.collect { case r: TxPrepareResponse if r.transactionId == txid => r.disposition }

  private def open(frontend: Frontend, id: UUID = holdId, limitMillis: Long = 2000L,
                   now: Long = System.nanoTime()): Unit =
    frontend.receiveOpenWriteHold(OpenWriteHold(storeId, repairer, id, oid1, Set(), limitMillis), now)

  private def admit(frontend: Frontend, admitted: Set[TransactionId], id: UUID = holdId): Unit =
    frontend.receiveAdmitWrites(AdmitWrites(storeId, repairer, id, admitted))

  private def release(frontend: Frontend, id: UUID = holdId): Unit =
    frontend.receiveReleaseWriteHold(ReleaseWriteHold(storeId, repairer, id))

  private def opened(net: TestNet): List[WriteHoldOpened] =
    net.clientResponses.collect { case r: WriteHoldOpened => r }.toList

  private def drained(net: TestNet): List[WritesDrained] =
    net.clientResponses.collect { case r: WritesDrained => r }.toList

  private def resolve(frontend: Frontend, txid: TransactionId, committed: Boolean): Unit =
    frontend.receiveTransactionMessage(TxResolved(storeId, storeId, txid, committed, late = false, proof = false))

  private def revision(backend: MapBackend): Option[ObjectRevision] = backend.get(oid1).map(_.metadata.revision)

  test("a writer of a held object withholds its vote and commits once the hold is released"):
    val (frontend, backend, net) = fixture()
    open(frontend)
    opened(net).map(r => (r.holdId, r.fromStore, r.toClient, r.inFlight)) shouldBe List((holdId, storeId, repairer, Set()))

    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe empty
    withClue("a held Tx takes no locks: ")(frontend.transactions(txid1).holdsLocks shouldBe false)
    // A retransmitted prepare is withheld too
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe empty

    release(frontend)
    withClue("both prepares are answered, as at a collision wait's end: ")(
      votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit, TransactionDisposition.VoteCommit))
    resolve(frontend, txid1, committed = true)
    revision(backend) shouldBe Some(ObjectRevision(txid1))

  test("a held writer is never aborted by the hold wait, however long it lasts"):
    val (frontend, _, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))
    // Any time after the wait began: 10 s past a time taken after it
    val heldSince = System.nanoTime()
    frontend.transactions.values.foreach(_.checkCollisionWait(heldSince + Duration(10, SECONDS).toNanos))
    votes(net, txid1) shouldBe empty

    release(frontend)
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("open replies with the in-flight writers, and admit replies WritesDrained once they release"):
    val backend = new DeferredCommitBackend
    val (frontend, _, net) = fixture(backend)
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

    open(frontend)
    opened(net).map(_.inFlight) shouldBe List(Set(txid1))
    admit(frontend, Set(txid1))
    drained(net) shouldBe empty

    // Applied, but its backend commit is still pending: not drained
    resolve(frontend, txid1, committed = true)
    drained(net) shouldBe empty
    backend.deliverCommits()
    drained(net).map(r => (r.holdId, r.fromStore, r.toClient)) shouldBe List((holdId, storeId, repairer))

    // Once per waiter: nothing more on its own, and again for a resent admit
    backend.deliverCommits()
    drained(net).size shouldBe 1
    admit(frontend, Set(txid1))
    drained(net).size shouldBe 2

  test("an admitted held writer votes, and the hold drains once it applies"):
    val (frontend, backend, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe empty

    admit(frontend, Set(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)
    drained(net) shouldBe empty

    resolve(frontend, txid1, committed = true)
    revision(backend) shouldBe Some(ObjectRevision(txid1))
    drained(net).size shouldBe 1

  test("an admit naming other transactions leaves a held writer held"):
    val (frontend, _, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))
    admit(frontend, Set(txid2))
    votes(net, txid1) shouldBe empty
    withClue("nothing locks the object, so it is drained: ")(drained(net).size shouldBe 1)

  test("time held counts toward no collision wait: a writer that collision-waited, then was held, waits afresh"):
    val (frontend, _, net) = fixture()
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)
    // Built on txid1's write: it waits for txid1 to release its locks
    val afterTx1 = mktxd().copy(transactionId = txid2,
      requirements = List(DataUpdate(op1, ObjectRevision(txid1), DataUpdateOperation.Overwrite)))
    prepare(frontend, afterTx1)
    votes(net, txid2) shouldBe empty
    // Taken after the wait began, so every check below is decided by the injected times alone
    val start = System.nanoTime()

    // A hold opens; the collision wait expires, and the re-decided vote is held instead of voting abort
    open(frontend)
    val tx2 = frontend.transactions(txid2)
    tx2.checkCollisionWait(start + Tx.CollisionWait.toNanos)
    votes(net, txid2) shouldBe empty
    tx2.checkCollisionWait(start + 3 * Tx.CollisionWait.toNanos)
    votes(net, txid2) shouldBe empty

    // Released while txid1 still holds its locks: the collision is waited out afresh, not voted abort at once. Taken
    // before the release, so the fresh wait starts no earlier and this check is inside it however long a stall lasts
    val beforeRelease = System.nanoTime()
    release(frontend)
    votes(net, txid2) shouldBe empty
    tx2.checkCollisionWait(beforeRelease + Tx.CollisionWait.toNanos - 1)
    votes(net, txid2) shouldBe empty
    resolve(frontend, txid1, committed = true)
    votes(net, txid2) shouldBe List(TransactionDisposition.VoteCommit)

  test("a writer waits for every hold on its object"):
    val (frontend, _, net) = fixture()
    open(frontend)
    open(frontend, otherHoldId)
    prepare(frontend, write(txid1))

    release(frontend)
    votes(net, txid1) shouldBe empty
    release(frontend, otherHoldId)
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("an expired hold lets its writers vote"):
    val (frontend, _, net) = fixture()
    val t0 = 1_000_000_000L
    open(frontend, limitMillis = 2000L, now = t0)
    prepare(frontend, write(txid1))

    frontend.expireWriteHolds(t0 + Duration(2, SECONDS).toNanos - 1)
    votes(net, txid1) shouldBe empty
    frontend.expireWriteHolds(t0 + Duration(2, SECONDS).toNanos)
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("admit and release of an unknown hold are no-ops"):
    val (frontend, _, net) = fixture()
    admit(frontend, Set(txid1))
    release(frontend)
    net.clientResponses shouldBe empty
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("an open resent after release does not hold writers again"):
    val (frontend, _, net) = fixture()
    open(frontend)
    release(frontend)
    open(frontend)
    withClue("the resend is answered, so its sender stops resending: ")(opened(net).size shouldBe 2)

    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("an open resent while its hold is open answers again and changes nothing"):
    val (frontend, _, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))
    open(frontend)
    opened(net).size shouldBe 2
    release(frontend)
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("a Tx that voted before the hold opened is not held"):
    val (frontend, backend, net) = fixture()
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

    open(frontend)
    // A retransmitted prepare is answered with the vote it has
    prepare(frontend, write(txid1))
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit, TransactionDisposition.VoteCommit)
    // Its commit applies under the hold
    resolve(frontend, txid1, committed = true)
    revision(backend) shouldBe Some(ObjectRevision(txid1))

  test("a recovered Tx is never held"):
    val backend = new MapBackend(storeId)
    backend.bootstrapAllocate(oid1, ObjectType.Data, Metadata(rev0, ObjectRefcount(1, 1), HLCTimestamp(100)),
      DataBuffer(Array[Byte](1)))
    val cache = new HostObjectCache(1024 * 1024).forStore(storeId)
    // Cached, so the recovered Tx loads while the Frontend is built
    cache.insert(backend.get(oid1).get)
    val txd = write(txid1)
    val trs = TransactionRecoveryState(storeId, txd.serialize(), Nil, TransactionDisposition.Undetermined,
      TransactionStatus.Unresolved, PersistentState.initial)
    val crl = new TestCrl:
      override def getFullRecoveryState(storeId: StoreId): List[TransactionRecoveryState] = List(trs)
    val net = new TestNet
    val frontend = new Frontend(storeId, backend, cache, net, crl, new TransactionStatusCache(), loadedAt = longLoaded)
    backend.setCompletionHandler(op => frontend.backendOperationComplete(op))
    frontend.transactions(txid1).recovered shouldBe true

    open(frontend)
    // Recovered undecided, it decides on the client's retransmit, which a hold does not delay
    prepare(frontend, txd)
    votes(net, txid1) shouldBe List(TransactionDisposition.VoteCommit)

  test("fail-stop ends every hold, and its held writers stay silent as everything at a fail-stopped store does"):
    val (frontend, _, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))
    frontend.writeHeld(oid1, txid1) shouldBe true

    frontend.failStop("test")
    frontend.writeHeld(oid1, txid1) shouldBe false
    votes(net, txid1) shouldBe empty

  test("close ends every hold, and its held writers stay silent"):
    val (frontend, _, net) = fixture()
    open(frontend)
    prepare(frontend, write(txid1))

    frontend.close()
    frontend.writeHeld(oid1, txid1) shouldBe false
    votes(net, txid1) shouldBe empty

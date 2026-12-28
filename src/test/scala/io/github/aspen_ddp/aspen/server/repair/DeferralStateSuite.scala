package io.github.aspen_ddp.aspen.server.repair

import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import io.github.aspen_ddp.aspen.server.store.ReconcileResult
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class DeferralStateSuite extends AnyFunSuite with Matchers:

  import StoreRepairer.{ErrorTreeDeferrals, UnackedDeferrals}

  private val entry = errorKey(1)
  private val r1 = Some(revision(1))
  private val r2 = Some(revision(2))
  private val k0 = Key(Array[Byte](10))
  private val k1 = Key(Array[Byte](11))
  private val locked = lockedOn(k0)
  private val stale = ReconcileResult(Set(), false, stale = true)
  private val complete = ReconcileResult(Set(), false, stale = false)

  private def errorKey(n: Int): Key = StoreRepairer.errorDeferralKey(Key(Array[Byte](2, n.toByte)))
  private def revision(n: Int): ObjectRevision = ObjectRevision(TransactionId(new UUID(0, n)))
  private def lockedOn(k: Key): ReconcileResult = ReconcileResult(Set(k), false, stale = false)

  test("a narrowing is used only at the entry revision it was recorded for"):
    val deferral = DeferralState()
    deferral.record(entry, locked, r1) shouldBe 1
    deferral.deferredKeys(entry, r1) shouldBe Some(Set(k0))
    deferral.deferredKeys(entry, r2) shouldBe None
    deferral.deferredKeys(entry, None) shouldBe None
    withClue("asking at another revision changes nothing: "):
      deferral.deferredKeys(entry, r1) shouldBe Some(Set(k0))

  test("a scan's pass at an older revision than a suspect's narrows no pass at the newer one"):
    val deferral = DeferralState()
    deferral.record(entry, locked, r2) shouldBe 1
    deferral.deferredKeys(entry, r1) shouldBe None
    deferral.record(entry, lockedOn(k1), r1) shouldBe 2
    deferral.deferredKeys(entry, r2) shouldBe None
    deferral.deferredKeys(entry, r1) shouldBe Some(Set(k1))

  test("an entry deleted and written again starts with a whole pass, whatever is left of its record"):
    val deferral = DeferralState()
    deferral.record(entry, locked, r1)
    deferral.clear(entry)
    // As by a pass of the deleted entry that was still running
    deferral.record(entry, locked, r1) shouldBe 1
    deferral.deferredKeys(entry, r2) shouldBe None

  test("the narrowing left after a proof is that of the proof's pass"):
    val deferral = DeferralState()
    deferral.record(entry, ReconcileResult(Set(k0, k1), false, stale = false), r2) shouldBe 1
    deferral.afterProof(entry, lockedOn(k1), r2)
    deferral.deferredKeys(entry, r2) shouldBe Some(Set(k1))
    deferral.deferredKeys(entry, r1) shouldBe None

  test("both counts survive a rewrite of the entry"):
    val deferral = DeferralState()
    deferral.record(entry, locked, r1) shouldBe 1
    deferral.recordStale(entry, stale) shouldBe 1
    deferral.record(entry, locked, r2) shouldBe 2
    deferral.recordStale(entry, stale) shouldBe 2

  test("only an entry with something to remember has a record"):
    val deferral = DeferralState()
    deferral.seen(entry)
    deferral.record(entry, stale, r1) shouldBe 0
    deferral.record(entry, complete, r1) shouldBe 0
    deferral.recordStale(entry, complete) shouldBe 0
    deferral.afterProof(entry, locked, r1)
    deferral.size shouldBe 0
    deferral.record(entry, locked, r1)
    deferral.recordStale(entry, stale)
    deferral.record(entry, complete, r1)
    withClue("its stale count is left: ")(deferral.size shouldBe 1)
    deferral.recordStale(entry, complete)
    deferral.size shouldBe 0

  test("the end of a lap drops its tree's records not seen in it, and no others"):
    val deferral = DeferralState()
    val gone = errorKey(9)
    val unacked = StoreRepairer.unackedDeferralKey(Key(Array[Byte](2, 1)), ObjectId(new UUID(1, 1)))
    val swept = StoreRepairer.sweepDeferralKey(ObjectId(new UUID(1, 1)))
    List(entry, gone).foreach(deferral.record(_, locked, r1))
    List(unacked, swept).foreach(deferral.record(_, locked))
    deferral.endLap(ErrorTreeDeferrals)
    withClue("recorded in the lap that ended: ")(deferral.size shouldBe 4)
    deferral.seen(entry)
    deferral.endLap(ErrorTreeDeferrals)
    deferral.deferredKeys(entry, r1) shouldBe Some(Set(k0))
    deferral.deferredKeys(gone, r1) shouldBe None
    deferral.size shouldBe 3
    withClue("the other tree's laps are its own: "):
      deferral.endLap(UnackedDeferrals)
      deferral.size shouldBe 3
      deferral.endLap(UnackedDeferrals)
      deferral.deferredKeys(unacked) shouldBe None
    deferral.deferredKeys(swept) shouldBe Some(Set(k0))

  test("a stale count alone is kept and dropped like a lock deferral"):
    val deferral = DeferralState()
    deferral.recordStale(entry, stale)
    deferral.endLap(ErrorTreeDeferrals)
    deferral.staleCount(entry) shouldBe 1
    deferral.endLap(ErrorTreeDeferrals)
    deferral.staleCount(entry) shouldBe 0
    deferral.size shouldBe 0

  test("wherever in a pass laps end, what the pass records narrows only a pass at its own revision"):
    // The steps of a pass that touch the record. Two laps end before the step `at`, which drops what was there
    for at <- 0 to 4 do
      val deferral = DeferralState()
      deferral.record(entry, locked, r1)
      def step(n: Int): Unit = if n == at then (1 to 2).foreach(_ => deferral.endLap(ErrorTreeDeferrals))
      step(0)
      deferral.seen(entry)
      step(1)
      deferral.deferredKeys(entry, r1)
      step(2)
      deferral.record(entry, lockedOn(k1), r1)
      step(3)
      deferral.recordStale(entry, lockedOn(k1))
      step(4)
      withClue(s"laps ended before step $at: "):
        deferral.deferredKeys(entry, r2) shouldBe None
        deferral.deferredKeys(entry, r1) shouldBe Option.when(at < 3)(Set(k1))

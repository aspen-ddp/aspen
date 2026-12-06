package io.github.aspen_ddp.aspen.common.transaction

import java.util.UUID

import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueOperation, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.CarriedRevisions.Violation
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.{FullContentLock, KeyRevision}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CarriedRevisionsSuite extends AnyFunSuite with Matchers:

  private val dest = ObjectId(new UUID(0, 1))
  private val source = ObjectId(new UUID(0, 2))
  private val k = Key(Array[Byte](1))
  private val r = ObjectRevision(TransactionId(new UUID(0, 3)))
  private val other = ObjectRevision(TransactionId(new UUID(0, 4)))
  private val required = Some(ObjectRevision(TransactionId(new UUID(0, 5))))

  private def carry(rev: ObjectRevision): List[KeyValueOperation] = List(Insert(k, Array[Byte](7), Some(rev)))

  private def violation(ops: List[KeyValueOperation],
                        proofs: Map[(Key, ObjectRevision), Set[ObjectId]],
                        requiredRevision: Option[ObjectRevision] = required,
                        allocated: Boolean = false): Option[Violation] =
    CarriedRevisions.violation(dest, requiredRevision, allocated, ops, proofs)

  test("ops without a carried Insert pass without evaluating proofs") {
    val ops = List(Insert(k, Array[Byte](7)), Delete(Key(Array[Byte](2))))
    CarriedRevisions.violation(dest, None, false, ops, throw new AssertionError("proofs evaluated")) shouldBe None
  }

  test("only an Insert with a revision is carried") {
    CarriedRevisions.carried(Insert(k, Array[Byte](7), Some(r))) shouldBe true
    CarriedRevisions.carried(Insert(k, Array[Byte](7))) shouldBe false
    CarriedRevisions.carried(Delete(k)) shouldBe false
  }

  test("a carry in an update with neither a required revision nor an allocation is refused") {
    val proofs = CarriedRevisions.proofs(List((source, None, List(KeyRevision(k, r)))))
    violation(carry(r), proofs, requiredRevision = None) shouldBe Some(Violation.NotRevisionMoving(k))
  }

  test("a carry proven by a KeyRevision on another object passes") {
    val proofs = CarriedRevisions.proofs(List((dest, None, Nil), (source, None, List(KeyRevision(k, r)))))
    violation(carry(r), proofs) shouldBe None
  }

  test("a carry proven by a FullContentLock entry on another object passes") {
    val proofs = CarriedRevisions.proofs(List((source, Some(FullContentLock(List(KeyRevision(k, r)))), Nil)))
    violation(carry(r), proofs) shouldBe None
  }

  test("a carry proven only on its own object is refused") {
    val proofs = CarriedRevisions.proofs(List(
      (dest, Some(FullContentLock(List(KeyRevision(k, r)))), List(KeyRevision(k, r)))))
    violation(carry(r), proofs) shouldBe Some(Violation.Unproven(k, r))
  }

  test("a carry proven at a different revision is refused") {
    val proofs = CarriedRevisions.proofs(List((source, Some(FullContentLock(List(KeyRevision(k, other)))), Nil)))
    violation(carry(r), proofs) shouldBe Some(Violation.Unproven(k, r))
  }

  test("an allocated object's carry passes with a proof and no required revision") {
    val proofs = CarriedRevisions.proofs(List((source, None, List(KeyRevision(k, r)))))
    violation(carry(r), proofs, requiredRevision = None, allocated = true) shouldBe None
  }

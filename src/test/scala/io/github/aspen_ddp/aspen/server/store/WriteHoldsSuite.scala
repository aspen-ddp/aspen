package io.github.aspen_ddp.aspen.server.store

import io.github.aspen_ddp.aspen.common.objects.ObjectId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class WriteHoldsSuite extends AnyFunSuite with Matchers:

  private def u(n: Long) = new UUID(0, n)
  private val h1 = u(1)
  private val h2 = u(2)
  private val o = ObjectId(u(10))
  private val other = ObjectId(u(11))
  private val t1 = TransactionId(u(20))
  private val p1 = TransactionId(u(21))
  private val p2 = TransactionId(u(22))

  test("an open hold holds every transaction it neither admits nor exempts"):
    val w = WriteHolds()
    w.open(h1, o, Set(p1), 10)
    w.holds(o, t1) should be (true)
    w.holds(o, p1) should be (false)
    w.holds(other, t1) should be (false)

  test("admitted transactions pass, and admit of an unknown hold returns None"):
    val w = WriteHolds()
    w.open(h1, o, Set(p1), 10)
    w.admit(h1, Set(t1)) should be (Some(o))
    w.holds(o, t1) should be (false)
    w.admit(h2, Set(t1)) should be (None)

  test("a writer waits for every hold on the object; a proof exempt in one passes all"):
    val w = WriteHolds()
    w.open(h1, o, Set(p1), 10)
    w.open(h2, o, Set(p2), 10)
    w.admit(h1, Set(t1))
    w.holds(o, t1) should be (true)
    w.holds(o, p1) should be (false)
    w.holds(o, p2) should be (false)

  test("release and expire end holds and report their objects"):
    val w = WriteHolds()
    w.open(h1, o, Set(), 10)
    w.release(h1) should be (Some(o))
    w.release(h1) should be (None)
    w.isEmpty should be (true)
    w.open(h1, o, Set(), 10)
    w.expire(9) should be (Set.empty)
    w.isEmpty should be (false)
    w.expire(10) should be (Set(o))
    w.isEmpty should be (true)
    w.holds(o, t1) should be (false)

  test("releasing one of two holds keeps the object held"):
    val w = WriteHolds()
    w.open(h1, o, Set(), 10)
    w.open(h2, o, Set(), 10)
    w.release(h1)
    w.heldObjects should be (Set(o))
    w.holds(o, t1) should be (true)

  test("reopening a known hold changes nothing"):
    val w = WriteHolds()
    w.open(h1, o, Set(p1), 10)
    w.admit(h1, Set(t1))
    w.open(h1, o, Set(p2), 20)
    w.holds(o, t1) should be (false)
    w.holds(o, p1) should be (false)
    w.holds(o, p2) should be (true)
    w.expire(10) should be (Set(o))

  test("clear ends every hold"):
    val w = WriteHolds()
    w.open(h1, o, Set(), 10)
    w.open(h2, other, Set(), 10)
    w.clear() should be (Set(o, other))
    w.isEmpty should be (true)
    w.heldObjects should be (Set.empty)

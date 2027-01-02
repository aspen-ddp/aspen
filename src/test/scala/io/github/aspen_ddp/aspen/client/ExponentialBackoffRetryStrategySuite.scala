package io.github.aspen_ddp.aspen.client

import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.{TransactionDescription, TransactionId}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class ExponentialBackoffRetryStrategySuite extends AnyFunSuite with Matchers:

  private val poolId = PoolId(new UUID(0, 5))
  private val ida = Replication(3, 2)
  private val txd = TransactionDescription(TransactionId(UUID.randomUUID()), HLCTimestamp(100),
    DataObjectPointer(ObjectId(new UUID(0, 1)), poolId, Array[Byte]()), 0, Nil, Nil, None, Nil, Nil, ida,
    Map(poolId -> ida))

  // The window is computed without the client
  private val strategy = new ExponentialBackoffRetryStrategy(null, backoffLimit = 60000, initialRetryDelay = 16,
    staleBackoffLimit = 256)

  test("the window doubles with each failure up to backoffLimit"):
    val other = TransactionAborted(txd, AbortCause.Other)
    strategy.window(1, other) should be(32)
    strategy.window(4, other) should be(256)
    strategy.window(20, other) should be(60000)
    strategy.window(20, TransactionAborted(txd)) should be(60000)
    strategy.window(20, new Exception("not an abort")) should be(60000)

  test("after a stale abort the window grows only to staleBackoffLimit"):
    val stale = TransactionAborted(txd, AbortCause.Stale)
    strategy.window(1, stale) should be(32)
    strategy.window(4, stale) should be(256)
    strategy.window(20, stale) should be(256)

  test("a later failure of another kind grows the window past the stale cap again"):
    strategy.window(10, TransactionAborted(txd, AbortCause.Stale)) should be(256)
    strategy.window(11, TransactionAborted(txd, AbortCause.Other)) should be(32768)

  test("the backoff is a random delay within the window"):
    val stale = TransactionAborted(txd, AbortCause.Stale)
    val delays = List.fill(1000)(strategy.backoff(20, stale).toMillis)
    delays.foreach(_ should (be >= 0L and be < 256L))
    delays.distinct.size should be > 1

package io.github.aspen_ddp.aspen.client.internal.read

import java.util.UUID

import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, ObjectStateEqualitySuite}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectId, ObjectRefcount, ObjectRevision, Value}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

object SnapshotMatchSuite:
  import ObjectStateEqualitySuite.{pool, r1}

  val kvPtr: KeyValueObjectPointer = KeyValueObjectPointer(ObjectId(new UUID(2, 1)), pool)
  val t1: HLCTimestamp = HLCTimestamp(10)
  val t2: HLCTimestamp = HLCTimestamp(20)

  def kv(contents: Map[Key, ValueState], revision: ObjectRevision = r1,
         refcount: ObjectRefcount = ObjectRefcount(0, 1)): KeyValueObjectState =
    new KeyValueObjectState(kvPtr, revision, refcount, t1, t1, Replication(3, 2), None, None, None, None, contents)

  def vs(revision: ObjectRevision, timestamp: HLCTimestamp, byte: Int = 1): ValueState =
    ValueState(Value(Array[Byte](byte.toByte)), revision, timestamp)

class SnapshotMatchSuite extends AnyFunSuite with Matchers:
  import ObjectStateEqualitySuite.{data, metadata, r1, r2}
  import SnapshotMatchSuite.*
  import SnapshotMatch.matches

  private val ka = Key("a")
  private val kb = Key("b")

  test("data candidate matches metadata with same revision and refcount") {
    matches(data(revision = r1, refcount = ObjectRefcount(1, 1)),
            metadata(revision = r1, refcount = ObjectRefcount(1, 1))) shouldBe true
  }

  test("data revision change does not match") {
    matches(data(revision = r1), metadata(revision = r2)) shouldBe false
  }

  test("refcount change does not match") {
    matches(data(refcount = ObjectRefcount(1, 1)), metadata(refcount = ObjectRefcount(2, 1))) shouldBe false
  }

  test("metadata candidate matches metadata") {
    matches(metadata(), metadata()) shouldBe true
  }

  test("kv identical contents match") {
    matches(kv(Map(ka -> vs(r1, t1, 1))), kv(Map(ka -> vs(r1, t1, 2)))) shouldBe true
  }

  test("kv key timestamp change does not match") {
    matches(kv(Map(ka -> vs(r1, t1))), kv(Map(ka -> vs(r1, t2)))) shouldBe false
  }

  test("kv key revision change does not match") {
    matches(kv(Map(ka -> vs(r1, t1))), kv(Map(ka -> vs(r2, t1)))) shouldBe false
  }

  test("kv key appears or disappears does not match") {
    matches(kv(Map(ka -> vs(r1, t1))), kv(Map(ka -> vs(r1, t1), kb -> vs(r1, t1)))) shouldBe false
    matches(kv(Map(ka -> vs(r1, t1), kb -> vs(r1, t1))), kv(Map(ka -> vs(r1, t1)))) shouldBe false
  }

  test("kv object revision change does not match") {
    matches(kv(Map(ka -> vs(r1, t1)), revision = r1), kv(Map(ka -> vs(r1, t1)), revision = r2)) shouldBe false
  }

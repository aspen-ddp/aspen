package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.*

import scala.concurrent.Future

class KeyValueListNodeSplitAtSuite extends IntegrationTestSuite {

  def createNode(contents: Map[Key, Value],
                 minimum: Key = Key.AbsoluteMinimum,
                 tail: Option[KeyValueListPointer] = None)(using tx: Transaction): Future[KeyValueListNode] = {
    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      contentStates = contents.map((k, v) => k -> ValueState(v, tx.revision, HLCTimestamp.now))

      lptr <- alloc.allocateKeyValueObject(
        contents,
        if minimum == Key.AbsoluteMinimum then None else Some(minimum),
        None,
        None,
        tail.map(p => Value(p.toArray)))
    } yield new KeyValueListNode(
      client,
      pool.ida,
      lptr,
      ByteArrayKeyOrdering,
      minimum,
      tx.revision,
      ObjectRefcount(0,1),
      contentStates,
      tail)
  }

  def createKey(byte: Byte): Key = Key(Array(byte))
  def createValue(byte: Byte): Value = Value(Array(byte))

  atest("splitAt - basic split with keys on both sides") {
    val key1 = createKey(1)
    val key2 = createKey(2)
    val key3 = createKey(3)
    val key4 = createKey(4)

    val value1 = createValue(10)
    val value2 = createValue(20)
    val value3 = createValue(30)
    val value4 = createValue(40)

    val contents = Map(key1 -> value1, key2 -> value2, key3 -> value3, key4 -> value4)
    val splitAtKey = createKey(3)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      // Read the original node (should now contain only keys < splitAtKey)
      originalState <- client.read(node.pointer)

      // Read the new left node
      leftState <- client.read(newLeftPtr.pointer)

      // Read the new right node by reading the left node's right pointer
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should have keys 1, 2 and no maximum
      originalState.contents.size should be (2)
      originalState.contents should contain key (key1)
      originalState.contents should contain key (key2)
      originalState.contents should not contain key (key3)
      originalState.contents should not contain key (key4)
      originalState.maximum should be (None)
      originalState.right should be (None)

      // Right node should have keys 3, 4
      rightState.contents.size should be (2)
      rightState.contents should contain key (key3)
      rightState.contents should contain key (key4)
      rightState.minimum should be (Some(splitAtKey))

      // Left node should be empty in this case
      leftState.contents.size should be (0)
      leftState.minimum should be (None)
      leftState.maximum should be (Some(splitAtKey))
      leftState.right.isDefined should be (true)
    }
  }

  atest("splitAt - inclusive basic split with keys on both sides") {
    val key1 = createKey(1)
    val key2 = createKey(2)
    val key3 = createKey(3)
    val key4 = createKey(4)

    val value1 = createValue(10)
    val value2 = createValue(20)
    val value3 = createValue(30)
    val value4 = createValue(40)

    val contents = Map(key1 -> value1, key2 -> value2, key3 -> value3, key4 -> value4)
    val splitAtKey = createKey(3)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, true, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      // Read the original node (should now contain only keys < splitAtKey)
      originalState <- client.read(node.pointer)

      // Read the new left node
      leftState <- client.read(newLeftPtr.pointer)

      // Read the new right node by reading the left node's right pointer
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should have keys 1, 2 and no maximum
      originalState.contents.size should be(3)
      originalState.contents should contain key (key1)
      originalState.contents should contain key (key2)
      originalState.contents should contain key (key3)
      originalState.contents should not contain key(key4)
      originalState.maximum should be (None)
      originalState.right should be(None)

      // Right node should have keys 3, 4
      rightState.contents.size should be(1)
      rightState.contents should contain key (key4)
      rightState.minimum should be(Some(splitAtKey))

      // Left node should be empty in this case
      leftState.contents.size should be(0)
      leftState.minimum should be(None)
      leftState.maximum should be(Some(splitAtKey))
      leftState.right.isDefined should be(true)
    }
  }

  atest("splitAt - all keys go to right side") {
    val key3 = createKey(3)
    val key4 = createKey(4)
    val key5 = createKey(5)

    val value3 = createValue(30)
    val value4 = createValue(40)
    val value5 = createValue(50)

    val contents = Map(key3 -> value3, key4 -> value4, key5 -> value5)
    val splitAtKey = createKey(2) // All keys are >= 2

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should be empty
      originalState.contents.size should be (0)
      originalState.maximum should be (None)
      originalState.right should be (None)

      // Right node should have all keys
      rightState.contents.size should be (3)
      rightState.contents should contain key (key3)
      rightState.contents should contain key (key4)
      rightState.contents should contain key (key5)

      // Left node should be empty
      leftState.contents.size should be (0)
    }
  }

  atest("splitAt - all keys go to left side") {
    val key1 = createKey(1)
    val key2 = createKey(2)
    val key3 = createKey(3)

    val value1 = createValue(10)
    val value2 = createValue(20)
    val value3 = createValue(30)

    val contents = Map(key1 -> value1, key2 -> value2, key3 -> value3)
    val splitAtKey = createKey(5) // All keys are < 5

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should have all keys
      originalState.contents.size should be (3)
      originalState.contents should contain key (key1)
      originalState.contents should contain key (key2)
      originalState.contents should contain key (key3)
      originalState.maximum should be (None)

      // Right node should be empty
      rightState.contents.size should be (0)
      rightState.minimum should be (Some(splitAtKey))

      // Left node should be empty
      leftState.contents.size should be (0)
    }
  }

  atest("splitAt - with down pointer") {
    val key2 = createKey(2)
    val key4 = createKey(4)

    val value2 = createValue(20)
    val value4 = createValue(40)

    val contents = Map(key2 -> value2, key4 -> value4)
    val splitAtKey = createKey(3)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()

      downContents = Map(createKey(10) -> createValue(100))
      downPtr <- alloc.allocateKeyValueObject(downContents)(using tx2)

      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, Some(downPtr), alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should have key2 only
      originalState.contents.size should be (1)
      originalState.contents should contain key (key2)
      originalState.maximum should be (None)

      // Right node should have key4
      rightState.contents.size should be (1)
      rightState.contents should contain key (key4)

      // Left node should have the down pointer as AbsoluteMinimum key
      leftState.contents.size should be (1)
      leftState.contents should contain key (Key.AbsoluteMinimum)
      leftState.contents(Key.AbsoluteMinimum).value.bytes should equal (downPtr.toArray)
    }
  }

  atest("splitAt - empty node") {
    val contents = Map.empty[Key, Value]
    val splitAtKey = createKey(3)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // All nodes should be empty
      originalState.contents.size should be (0)
      rightState.contents.size should be (0)
      leftState.contents.size should be (0)

      originalState.maximum should be (None)
      rightState.minimum should be (Some(splitAtKey))
    }
  }

  atest("splitAt - single key exactly at split point") {
    val key3 = createKey(3)
    val value3 = createValue(30)

    val contents = Map(key3 -> value3)
    val splitAtKey = createKey(3)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should be empty (key3 >= splitAtKey)
      originalState.contents.size should be (0)
      originalState.maximum should be (None)

      // Right node should have the single key
      rightState.contents.size should be (1)
      rightState.contents should contain key (key3)

      // Left node should be empty
      leftState.contents.size should be (0)
    }
  }

  atest("splitAt - node with existing tail pointer") {
    val key1 = createKey(1)
    val key2 = createKey(2)
    val value1 = createValue(10)
    val value2 = createValue(20)

    val tailKey = createKey(10)
    val tailValue = createValue(100)

    for {
      // Create tail and main nodes in first transaction
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      tailContents <- Future.successful(Map(tailKey -> tailValue))
      tailNode <- createNode(tailContents, tailKey)(using tx1)
      tailPtr = KeyValueListPointer(tailKey, tailNode.pointer)

      contents = Map(key1 -> value1, key2 -> value2)
      node <- createNode(contents, tail = Some(tailPtr))(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      splitAtKey = createKey(2)
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original node should have key1 only
      originalState.contents.size should be (1)
      originalState.contents should contain key (key1)
      originalState.maximum should be (None)
      originalState.right should be (None)

      // Right node should have key2 and preserve the tail pointer
      rightState.contents.size should be (1)
      rightState.contents should contain key (key2)
      rightState.right.isDefined should be (true)
      rightState.right.get.bytes should equal (tailPtr.toArray)

      // Left node should point to right node
      leftState.right.isDefined should be (true)
    }
  }

  atest("splitAt - require splitAtKey > AbsoluteMinimum") {
    val contents = Map(createKey(1) -> createValue(10))

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()

      result <- node.splitAt(ByteArrayKeyOrdering, Key.AbsoluteMinimum, false, None, alloc)(using tx2).recover {
        case _: IllegalArgumentException => "IllegalArgumentException caught"
        case other => throw other
      }

    } yield {
      result should be ("IllegalArgumentException caught")
    }
  }

  atest("splitAt - preserves value data integrity") {
    val key1 = createKey(1)
    val key3 = createKey(3)
    val key5 = createKey(5)

    // Use distinct values to verify data integrity
    val value1 = Value(Array[Byte](1, 2, 3, 4, 5))
    val value3 = Value(Array[Byte](10, 20, 30))
    val value5 = Value(Array[Byte](50, 60))

    val contents = Map(key1 -> value1, key3 -> value3, key5 -> value5)
    val splitAtKey = createKey(4)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Verify original node has correct values
      originalState.contents.size should be (2)
      originalState.contents(key1).value.bytes should equal (value1.bytes)
      originalState.contents(key3).value.bytes should equal (value3.bytes)

      // Verify right node has correct values
      rightState.contents.size should be (1)
      rightState.contents(key5).value.bytes should equal (value5.bytes)
    }
  }

  atest("splitAt - large number of keys") {
    val numKeys = 20
    val contents = (1 to numKeys).map { i =>
      createKey(i.toByte) -> createValue((i * 10).toByte)
    }.toMap

    val splitAtKey = createKey(10)

    for {
      _ <- Future.unit
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      node <- createNode(contents)(using tx1)
      _ <- tx1.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      node <- node.refresh()

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx2 = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, splitAtKey, false, None, alloc)(using tx2)
      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      originalState <- client.read(node.pointer)
      leftState <- client.read(newLeftPtr.pointer)
      rightPtr = KeyValueListPointer(leftState.right.get.bytes)
      rightState <- client.read(rightPtr.pointer)

    } yield {
      // Original should have keys 1-9
      originalState.contents.size should be (9)
      (1 to 9).foreach { i =>
        originalState.contents should contain key createKey(i.toByte)
      }

      // Right should have keys 10-20
      rightState.contents.size should be (11)
      val rightAssertions = (10 to 20).map { i =>
        rightState.contents should contain key createKey(i.toByte)
      }
      rightAssertions.last
    }
  }

  /** `node` as if its entries were written 250 ms from now, by the wall clock: a move must still commit after them.
    * Relative to the wall clock, not their timestamps, so that the JVM-wide HLC this ratchets never leads the hosts'
    * clocks by more than that (stores do not join a transaction that starts more than MaxStartLead ahead)
    */
  def aheadOf(node: KeyValueListNode): KeyValueListNode =
    val ahead = HLCTimestamp((System.currentTimeMillis() + 250) << 16)
    new KeyValueListNode(node.reader, node.ida, node.pointer, node.ordering, node.minimum, node.revision,
      node.refcount, node.contents.map((k, vs) => k -> vs.copy(timestamp = ahead)), node.tail, node.storedMaximum)

  /** The `moved` entries of `after` kept their revisions from `before` and took the moving transaction's timestamp,
    * `committed`, which is later than the one each had before
    */
  def checkMoved(before: KeyValueListNode,
                 after: KeyValueObjectState,
                 moved: Set[Key],
                 committed: HLCTimestamp): Unit =
    moved.foreach { k =>
      after.contents(k).revision should be (before.contents(k).revision)
      after.contents(k).timestamp should be (committed)
      assert(committed > before.contents(k).timestamp)
    }

  def rightOf(kvos: KeyValueObjectState): KeyValueObjectPointer =
    KeyValueListPointer(kvos.right.get.bytes).pointer

  def createNodeCommitted(contents: Map[Key, Value]): Future[KeyValueListNode] =
    val tx = TestTransactions.replaySafe(client.newTransaction())
    for {
      node <- createNode(contents)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    } yield node

  atest("a move commits at a timestamp later than every carried entry's") {
    val contents = (1 to 4).map(i => createKey(i.toByte) -> Value(new Array[Byte](80))).toMap
    val noPrepare: (Key, KeyValueObjectPointer) => Future[Unit] = (_, _) => Future.unit

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      // A split: inserting key 5 moves the upper keys to a new node
      splitNode <- createNodeCommitted(contents)
      splitNode <- splitNode.refresh().map(aheadOf)
      tx1 = client.newTransaction()
      _ <- splitNode.insert(createKey(5), Value(new Array[Byte](80)), 400, alloc)(using tx1)
      splitTs <- tx1.commit()
      _ <- waitForTransactionsToComplete()
      splitLeft <- client.read(splitNode.pointer)
      splitRight <- client.read(rightOf(splitLeft))

      // A join: emptying left absorbs right
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      right <- createNode(Map(createKey(5) -> createValue(5), createKey(6) -> createValue(6)), createKey(5))(using tx2)
      left <- createNode(Map(createKey(1) -> createValue(1)),
        tail = Some(KeyValueListPointer(createKey(5), right.pointer)))(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()
      left <- left.refresh()
      right <- right.refresh().map(aheadOf)
      tx3 = client.newTransaction()
      _ <- KeyValueListNode.applyBatch(left, List(BatchOp.Remove(createKey(1))), 4096, alloc, Some(right), noPrepare,
        noPrepare)(using tx3)
      joinTs <- tx3.commit()
      _ <- waitForTransactionsToComplete()
      joined <- client.read(left.pointer)

      // splitAt
      atNode <- createNodeCommitted(contents)
      atNode <- atNode.refresh().map(aheadOf)
      tx4 = client.newTransaction()
      newLeftPtr <- atNode.splitAt(ByteArrayKeyOrdering, createKey(3), false, None, alloc)(using tx4)
      atTs <- tx4.commit()
      _ <- waitForTransactionsToComplete()
      atLeft <- client.read(newLeftPtr.pointer)
      atRight <- client.read(rightOf(atLeft))
    } yield {
      val splitMoved = splitRight.contents.keySet - createKey(5)
      assert(splitMoved.nonEmpty)
      checkMoved(splitNode, splitRight, splitMoved, splitTs)
      joined.contents.keySet should be (right.contents.keySet)
      checkMoved(right, joined, right.contents.keySet, joinTs)
      checkMoved(atNode, atRight, Set(createKey(3), createKey(4)), atTs)
      succeed
    }
  }

  atest("splitAt carries the moved keys' revisions") {
    val contents = (1 to 6).map(i => createKey(i.toByte) -> createValue(i.toByte)).toMap

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      node <- createNodeCommitted(contents)
      node <- node.refresh()
      tx = client.newTransaction()
      newLeftPtr <- node.splitAt(ByteArrayKeyOrdering, createKey(4), true, None, pool.allocator)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      leftState <- client.read(newLeftPtr.pointer)
      rightState <- client.read(rightOf(leftState))
    } yield {
      rightState.contents.keySet should be (Set(createKey(5), createKey(6)))
      rightState.contents.foreach { (k, vs) =>
        vs.revision should be (node.contents(k).revision)
      }
      succeed
    }
  }
}
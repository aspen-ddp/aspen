package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.client.{TestTransactions, TransactionAborted}

import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.objects.*

import scala.concurrent.Future
import scala.util.Random

class TieredKeyValueListSplitTreeSuite extends TreeKindSuiteBase {

  // Only the node split tests at the end use the shared tree helpers, on KeyValue-object trees
  def nodeSize(kind: TreeKind): Int = 1024

  def createKey(byte: Byte): Key = Key(Array(byte))
  def createValue(byte: Byte): Value = Value(Array(byte))

  atest("splitTree - simple single key case") {
    val treeKey = createKey(0)
    val key1 = createKey(1)
    val value1 = createValue(10)
    val splitAtKey = createKey(5)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Now split the tree
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      // Test access to original tree
      originalValue <- tree.get(key1)

    } yield {
      // Original tree should have the key since 1 < 5
      originalValue.isDefined should be (true)
      originalValue.get.value.bytes(0) should be (10)
    }
  }

  atest("splitTree - key should move to new tree") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(10)  // This key is >= splitAtKey
    val value1 = createValue(100)
    val splitAtKey = createKey(5)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Now split the tree
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      /*
      setTx = client.newTransaction()
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using setTx)
      _ <- setTx.commit()
      _ <- waitForTransactionsToComplete()
       */

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Test access to original tree - should be empty now
      originalValue <- tree.get(key1)

      newValue <- newTree.get(key1)

    } yield {
      // Original tree should NOT have the key since 10 >= 5 (moved to new tree)
      originalValue should be (None)

      newValue.isDefined should be(true)
      newValue.get.value.bytes(0) should be(100)
    }
  }

  atest("splitTree - multiple keys distributed correctly") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(1)
    val key2 = createKey(3)
    val key3 = createKey(7)
    val key4 = createKey(9)
    val value1 = createValue(10)
    val value2 = createValue(30)
    val value3 = createValue(70)
    val value4 = createValue(90)
    val splitAtKey = createKey(5)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Insert additional keys
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key2, value2)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()

      tx3 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key3, value3)(using tx3)
      _ <- tx3.commit()
      _ <- waitForTransactionsToComplete()

      tx4 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key4, value4)(using tx4)
      _ <- tx4.commit()
      _ <- waitForTransactionsToComplete()

      // Now split the tree at key 5
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Test access to original tree - should have keys 1,3
      originalValue1 <- tree.get(key1)
      originalValue2 <- tree.get(key2)
      originalValue3 <- tree.get(key3)
      originalValue4 <- tree.get(key4)

      // Test access to new tree - should have keys 7,9
      newValue1 <- newTree.get(key1)
      newValue2 <- newTree.get(key2)
      newValue3 <- newTree.get(key3)
      newValue4 <- newTree.get(key4)

    } yield {
      // Original tree should have keys < 5 (keys 1, 3)
      originalValue1.isDefined should be (true)
      originalValue1.get.value.bytes(0) should be (10)

      originalValue2.isDefined should be (true)
      originalValue2.get.value.bytes(0) should be (30)

      // Original tree should NOT have keys >= 5 (keys 7, 9)
      originalValue3 should be (None)
      originalValue4 should be (None)

      // New tree should NOT have keys < 5 (keys 1, 3)
      newValue1 should be (None)
      newValue2 should be (None)

      // New tree should have keys >= 5 (keys 7, 9)
      newValue3.isDefined should be (true)
      newValue3.get.value.bytes(0) should be (70)

      newValue4.isDefined should be (true)
      newValue4.get.value.bytes(0) should be (90)
    }
  }

  atest("splitTree - split at exact key") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(1)
    val key5 = createKey(5)
    val key7 = createKey(7)
    val value1 = createValue(10)
    val value5 = createValue(50)
    val value7 = createValue(70)
    val splitAtKey = createKey(5)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Insert additional keys
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key5, value5)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()

      tx3 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key7, value7)(using tx3)
      _ <- tx3.commit()
      _ <- waitForTransactionsToComplete()

      // Now split the tree at key 5 (exact match)
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Test access to original tree
      originalValue1 <- tree.get(key1)
      originalValue5 <- tree.get(key5)
      originalValue7 <- tree.get(key7)

      // Test access to new tree
      newValue1 <- newTree.get(key1)
      newValue5 <- newTree.get(key5)
      newValue7 <- newTree.get(key7)

    } yield {
      // Original tree should have keys < 5 (key 1)
      originalValue1.isDefined should be (true)
      originalValue1.get.value.bytes(0) should be (10)

      // Original tree should NOT have keys >= 5 (keys 5, 7)
      originalValue5 should be (None)
      originalValue7 should be (None)

      // New tree should NOT have keys < 5 (key 1)
      newValue1 should be (None)

      // New tree should have keys >= 5 (keys 5, 7)
      newValue5.isDefined should be (true)
      newValue5.get.value.bytes(0) should be (50)

      newValue7.isDefined should be (true)
      newValue7.get.value.bytes(0) should be (70)
    }
  }

  atest("splitTree - empty tree after split") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(10)
    val value1 = createValue(100)
    val splitAtKey = createKey(5)  // All keys > splitAtKey

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Now split the tree
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Test access to original tree - should be empty
      originalValue <- tree.get(key1)
      nonExistentValue <- tree.get(createKey(1))

      // Test access to new tree - should have the key
      newValue <- newTree.get(key1)

    } yield {
      // Original tree should be empty since all keys moved to new tree
      originalValue should be (None)
      nonExistentValue should be (None)

      // New tree should have the key that was moved
      newValue.isDefined should be (true)
      newValue.get.value.bytes(0) should be (100)
    }
  }

  atest("splitTree - all keys remain in original tree") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(1)
    val key2 = createKey(3)
    val value1 = createValue(10)
    val value2 = createValue(30)
    val splitAtKey = createKey(10)  // All keys < splitAtKey

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Insert additional key
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key2, value2)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()

      // Now split the tree
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Test access to original tree - should have all keys
      originalValue1 <- tree.get(key1)
      originalValue2 <- tree.get(key2)

      // Test access to new tree - should be empty
      newValue1 <- newTree.get(key1)
      newValue2 <- newTree.get(key2)

    } yield {
      // Original tree should have all keys since they're all < splitAtKey
      originalValue1.isDefined should be (true)
      originalValue1.get.value.bytes(0) should be (10)

      originalValue2.isDefined should be (true)
      originalValue2.get.value.bytes(0) should be (30)

      // New tree should be empty since no keys >= splitAtKey
      newValue1 should be (None)
      newValue2 should be (None)
    }
  }

  atest("splitTree - returns valid pointer") {
    val treeKey = createKey(0)
    val key1 = createKey(1)
    val value1 = createValue(10)
    val splitAtKey = createKey(5)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Now split the tree
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

    } yield {
      // The new root pointer should be a valid KeyValueObjectPointer
      newRoot.orootObject.get should not be null
      // The ID should be valid (non-null UUID)
      newRoot.orootObject.get.id.uuid.toString should not be empty
      succeed
    }
  }

  atest("splitTree - empty tree from split can be used") {
    val treeKey = createKey(0)
    val newTreeKey = createKey(1)
    val key1 = createKey(1)
    val key2 = createKey(3)
    val value1 = createValue(10)
    val value2 = createValue(30)
    val splitAtKey = createKey(10)  // All keys < splitAtKey (new tree will be empty)

    for {
      ikvos <- client.read(radicle)
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx0 = TestTransactions.replaySafe(client.newTransaction())
      ptr <- alloc.allocateKeyValueObject()(using tx0)
      _ = tx0.exclusiveLockRevision(radicle, ikvos.revision)
      _ <- tx0.commit()
      _ <- waitForTransactionsToComplete()

      nodeAllocator = new SinglePoolNodeAllocator(client, Radicle.poolId)
      tx1 = TestTransactions.replaySafe(client.newTransaction())
      froot <- KVObjectRootManager.createNewTree(client, ptr, treeKey, ByteArrayKeyOrdering, nodeAllocator, Map(key1 -> value1))(using tx1)

      _ <- tx1.commit()
      _ <- waitForTransactionsToComplete()

      root <- froot
      tree <- root.getTree()

      // Insert additional key
      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- tree.set(key2, value2)(using tx2)
      _ <- tx2.commit()
      _ <- waitForTransactionsToComplete()

      // Now split the tree (creating empty new tree)
      splitTx = client.newTransaction()
      newRoot <- tree.splitTree(splitAtKey)(using splitTx)
      fnewTreeRoot = KVObjectRootManager.setNewRoot(client, ptr, newTreeKey, newRoot)(using splitTx)
      _ <- splitTx.commit()
      _ <- waitForTransactionsToComplete()

      newTreeRoot <- fnewTreeRoot
      newTree <- newTreeRoot.getTree()

      // Verify new tree is empty
      newValue1 <- newTree.get(key1)
      newValue2 <- newTree.get(key2)

      // Now add a key to the new tree to verify it's functional
      newKey = createKey(15)
      newValueToAdd = createValue(150.toByte)
      tx3 = TestTransactions.replaySafe(client.newTransaction())
      _ <- newTree.set(newKey, newValueToAdd)(using tx3)
      _ <- tx3.commit()
      _ <- waitForTransactionsToComplete()

      // Verify the key was added successfully
      addedValue <- newTree.get(newKey)

    } yield {
      // New tree should initially be empty
      newValue1 should be (None)
      newValue2 should be (None)

      // New tree should be able to accept new keys
      addedValue.isDefined should be (true)
      addedValue.get.value.bytes(0) should be (150.toByte)
    }
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Node splits of rising keys (KeyValue-object trees). Keys 1000 to 1199 encode in two bytes each, with the 40 byte
  // values of the other tree suites, in nodes of 1024 bytes.

  private val risingKeys: List[Key] = (1000 until 1200).toList.map(i => Key(i))
  private val risingValue: Value = Value(Array.fill[Byte](40)(7))

  /** Inserts `k` in a transaction of its own, retrying its aborts */
  private def insertRetrying(tree: Tree, k: Key, attempts: Int = 100): Future[Unit] =
    inTransaction(tx => tree.set(k, risingValue)(using tx)).recoverWith {
      case _: TransactionAborted if attempts > 1 => insertRetrying(tree, k, attempts - 1)
    }

  /** Every key reads back, the walk returns them in order, and every node below the top tier is indexed */
  private def checkTree(tree: Tree, rm: RootManager, ks: List[Key]): Future[List[ListNode]] =
    for {
      _ <- waitForTransactionsToComplete()
      values <- Future.sequence(ks.map(tree.get))
      entries <- tree.entries()
      tiers <- allTiers(TreeKind.KeyValueObjects, rm)
    } yield {
      assert(values.forall(_.contains(risingValue.bytes.toList)))
      assert(entries.map(_._1) == ks.sortWith((a, b) => ordering.compare(a, b) < 0))
      assert(unindexedNodes(tiers).isEmpty)
      tiers.last
    }

  /** The nodes below the top tier that no entry of the tier above names */
  private def unindexedNodes(tiers: List[List[ListNode]]): List[ListNode] =
    tiers.sliding(2).toList.flatMap {
      case List(upper, lower) =>
        val named = upper.flatMap(_.entries.map((_, v) => ObjectPointer(v.bytes).id)).toSet
        lower.filterNot(n => named.contains(n.pointer.id))
      case _ => Nil
    }

  /** The result of `f` and the splits planned while it ran of nodes of the tree `rm` holds once it completes. Suites
    * running in parallel plan splits too, which `SplitCounters.snapshot` would count. Nothing here deletes, so every
    * node split is still in the tree
    */
  private def ownSplits[T](rm: RootManager)(f: => Future[T]): Future[(T, SplitCounts)] = {
    val seen = new java.util.concurrent.ConcurrentLinkedQueue[(ObjectId, SplitCounts)]
    val stop = SplitCounters.observe((id, one) => seen.add(id -> one))
    val result = f
    result.onComplete(_ => stop())
    for {
      t <- result
      tiers <- allTiers(TreeKind.KeyValueObjects, rm)
    } yield {
      val nodes = tiers.flatten.map(_.pointer.id).toSet
      val counts = seen.toArray(Array.empty[(ObjectId, SplitCounts)]).iterator.filter((id, _) => nodes.contains(id))
        .map(_._2).foldLeft(SplitCounts(0, 0, 0))(_ + _)
      (t, counts)
    }
  }

  atest("rising inserts one at a time fill every leaf but the last") {
    for {
      (tree, rm) <- newTree(TreeKind.KeyValueObjects)
      (leaves, own) <- ownSplits(rm) {
        risingKeys.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => insertRetrying(tree, k)))
          .flatMap(_ => checkTree(tree, rm, risingKeys))
      }
    } yield {
      val counts = leaves.map(_.entries.size)
      assert(counts.head >= 10)
      // A leaf whose maximum and right pointer did not fit gave one or two of its keys to the next
      assert(counts.init.forall(c => c <= counts.head && c >= counts.head - 2))
      assert(leaves.size <= math.ceil(risingKeys.size.toDouble / (counts.head - 2)).toInt + 1)
    }
  }

  atest("random inserts rarely split at the end") {
    val shuffled = new Random(0x5eed).shuffle(risingKeys)
    for {
      (tree, rm) <- newTree(TreeKind.KeyValueObjects)
      (leaves, own) <- ownSplits(rm) {
        shuffled.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => insertRetrying(tree, k)))
          .flatMap(_ => checkTree(tree, rm, risingKeys))
      }
    } yield {
      assert(own.end + own.balanced > 0)
      assert(own.end * 10 <= own.end + own.balanced)
    }
  }

  atest("keys arriving descending into the gap above a full leaf split it balanced") {
    // Rising keys 100 apart fill leaves by end splits; then keys descending into the gap above the last full leaf
    // (below the next leaf's minimum, so they land in it), as late arrivals do
    val rising = (0 until 50).toList.map(i => Key(10000 + 100 * i))
    for {
      (tree, rm) <- newTree(TreeKind.KeyValueObjects)
      _ <- rising.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => insertRetrying(tree, k)))
      before <- checkTree(tree, rm, rising)
      gapTop = before(before.size - 1).minimum
      late = (1 to 30).toList.map(i => Key(BigInt(gapTop.bytes).toInt - i))
      _ <- late.foldLeft(Future.unit)((prev, k) => prev.flatMap(_ => insertRetrying(tree, k)))
      leaves <- checkTree(tree, rm, rising ++ late)
    } yield {
      val first = before.head.entries.size
      val all = rising.size + late.size
      assert(leaves.size <= all / first * 2 + 2)
      assert(leaves.count(_.entries.size == 1) <= 2)
    }
  }

  atest("concurrent rising inserts keep every key") {
    val writers = 8
    // Writer w inserts the w-th of every `writers` rising keys, in order, while the others insert theirs
    def writer(w: Int, tree: Tree): Future[Unit] =
      risingKeys.drop(w).grouped(writers).map(_.head).foldLeft(Future.unit) { (prev, k) =>
        prev.flatMap(_ => insertRetrying(tree, k))
      }
    for {
      (tree, rm) <- newTree(TreeKind.KeyValueObjects)
      (leaves, own) <- ownSplits(rm) {
        Future.sequence((0 until writers).map(writer(_, tree))).flatMap(_ => checkTree(tree, rm, risingKeys))
      }
    } yield {
      println(s"concurrent rising inserts: ${leaves.size} leaves, splits $own")
      succeed
    }
  }
}
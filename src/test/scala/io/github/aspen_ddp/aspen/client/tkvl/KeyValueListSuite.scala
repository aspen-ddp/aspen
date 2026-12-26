package io.github.aspen_ddp.aspen.client.tkvl

import io.github.aspen_ddp.aspen.PinAudit
import io.github.aspen_ddp.aspen.client.TestTransactions

import io.github.aspen_ddp.aspen.IntegrationTestSuite
import io.github.aspen_ddp.aspen.client.{InterceptingReader, InvalidObject, ObjectState, StopRetrying, Transaction}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectPointer,
  ObjectRefcount, Value}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.HLCTimestamp

import scala.concurrent.Future
import scala.language.implicitConversions

class KeyValueListSuite extends IntegrationTestSuite {

  atest("Insert into empty list") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    given tx: Transaction = TestTransactions.replaySafe(client.newTransaction())

    for {
      ikvos <- client.read(radicle)

      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      //lptr <- alloc.allocateKeyValueObject(ObjectRevisionGuard(radicle, ikvos.revision), Map(), None, None, None)
      lptr <- alloc.allocateKeyValueObject()

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)

      _ <- tx.commit().map(_=>())

      lst <- lst.refresh()

      v <- lst.fetch(key)

    } yield {
      v.isEmpty should be (false)
      val vs = v.get
      vs.value.bytes.length should be (1)
      vs.value.bytes(0) should be (2)
    }
  }

  atest("Insert into empty non empty list") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    val key2 = Key(Array[Byte](0))
    val value2 = Value(Array[Byte](5))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)(using tx)

      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key2, value2, 100, alloc)(using tx2)

      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      v <- lst.fetch(key2)

    } yield {
      v.isEmpty should be (false)
      val vs = v.get
      vs.value.bytes.length should be (1)
      vs.value.bytes(0) should be (5)
    }
  }

  atest("Delete content with KVPair function") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    val key2 = Key(Array[Byte](0))
    val value2 = Value(Array[Byte](5))

    var deletedKeys: Set[Key] = Set()

    def deleteKVPair(key: Key, value: ValueState): Future[Unit] =
      deletedKeys = deletedKeys + key
      Future.unit

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)(using tx)

      _ <- tx.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key2, value2, 100, alloc)(using tx2)

      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      _ <- KeyValueListNode.deleteContents(client,
        KeyValueListPointer(Key.AbsoluteMinimum, lst.pointer),
        lst.ordering,
        Some(deleteKVPair))

      lst <- lst.refresh()

      v1 <- lst.fetch(key)
      v2 <- lst.fetch(key2)

    } yield {
      lst.contents.isEmpty should be (true)
      v1.isEmpty should be(true)
      v2.isEmpty should be(true)
      deletedKeys should be (Set(key, key2))
    }
  }

  atest("Delete content propagates deleteKVPair failure") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    case class PreconditionFailed() extends Exception

    def deleteKVPair(key: Key, value: ValueState): Future[Unit] =
      Future.failed(PreconditionFailed())

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)(using tx)

      _ <- tx.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      result <- KeyValueListNode.deleteContents(client,
        KeyValueListPointer(Key.AbsoluteMinimum, lst.pointer),
        lst.ordering,
        Some(deleteKVPair)).failed

      lst <- lst.refresh()

    } yield {
      result shouldBe a [PreconditionFailed]
      lst.contents.contains(key) should be (true)
    }
  }

  atest("Delete content oneshot") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    val key2 = Key(Array[Byte](0))
    val value2 = Value(Array[Byte](5))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)(using tx)

      _ <- tx.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key2, value2, 100, alloc)(using tx2)

      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      _ <- KeyValueListNode.deleteContents(client,
        KeyValueListPointer(Key.AbsoluteMinimum, lst.pointer),
        lst.ordering,
        None)

      lst <- lst.refresh()

      v1 <- lst.fetch(key)
      v2 <- lst.fetch(key2)

    } yield {
      lst.contents.isEmpty should be(true)
      v1.isEmpty should be(true)
      v2.isEmpty should be(true)
    }
  }

  atest("split") {
    val key = Key(Array[Byte](1))
    val value = Value(new Array[Byte](60))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(new Array[Byte](60))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 170, alloc)(using tx)

      _ <- tx.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst1 <- lst.refresh()

      tx2 = client.newTransaction()
      _ <- lst1.insert(key2, value2, 170, alloc)(using tx2)

      _ <- tx2.commit().map(_ => ())
      _ <- waitForTransactionsToComplete()

      lst2 <- lst.refresh()

      v <- lst1.fetch(key)
      v2 <- lst2.fetch(key2)

    } yield {
      v.isEmpty should be(false)
      v2.isEmpty should be(false)
      lst1.tail.isEmpty should be (true)
      lst2.tail.isEmpty should be (false)
    }
  }

  atest("Delete list") {
    val key = Key(Array[Byte](1))
    val value = Value(new Array[Byte](60))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(new Array[Byte](60))

    var deletedKeys = Set[Key]()

    def deleteKV(key: Key, vs: ValueState): Future[Unit] =
      deletedKeys = deletedKeys + key
      Future.unit

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 170, alloc)(using tx)
      _ <- tx.commit()

      lst1 <- lst.refresh()

      tx2 = client.newTransaction()
      _ <- lst1.insert(key2, value2, 170, alloc)(using tx2)
      _ <- tx2.commit()

      lst2 <- lst.refresh()

      _ <- KeyValueListNode.deleteList(client,
        KeyValueListPointer(Key.AbsoluteMinimum, lptr),
        ByteArrayKeyOrdering,
        Some(deleteKV))
      
      oroot <- client.readOptional(lptr)
      otail <- client.readOptional(lst2.tail.get.pointer)

    } yield {
      deletedKeys should be(Set(key, key2))
      oroot.isEmpty should be (true)
      otail.isEmpty should be (true)
    }
  }

  atest("Delete list deletes the entries of a node in groups, each in parallel and with one transaction") {
    val n = 40
    val active = new java.util.concurrent.atomic.AtomicInteger(0)
    val mostActive = new java.util.concurrent.atomic.AtomicInteger(0)
    val deleted = new java.util.concurrent.ConcurrentLinkedQueue[Key]()

    def deleteKV(key: Key, vs: ValueState): Future[Unit] =
      mostActive.accumulateAndGet(active.incrementAndGet(), math.max)
      // Completes only once everything else started with it has started
      client.read(radicle).map: _ =>
        active.decrementAndGet()
        deleted.add(key)
        ()

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      tx = TestTransactions.replaySafe(client.newTransaction())
      entries = (1 to n).map(i => Key(Array[Byte](i.toByte)) -> Value(Array[Byte](1))).toMap
      lptr <- pool.allocator.allocateKeyValueObject(entries)(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      audit = new PinAudit(client)
      _ <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, lptr), ByteArrayKeyOrdering,
        Some(deleteKV))
      _ = audit.stop()
      oroot <- client.readOptional(lptr)
    } yield {
      oroot.isEmpty should be (true)
      deleted.size should be (n)
      deleted.toArray.toSet should be (entries.keySet)
      mostActive.get should be (KeyValueListNode.DeleteGroupSize)
      // Three groups, and the node itself
      audit.touching(lptr).size should be (4)
    }
  }

  atest("Delete list keeps root linked to remaining nodes") {
    val key = Key(Array[Byte](1))
    val key2 = Key(Array[Byte](2))
    val key3 = Key(Array[Byte](3))
    val value = Value(new Array[Byte](60))

    var lptr: KeyValueObjectPointer = null
    var rootRightWhenDeletingKey3: Option[KeyValueListPointer] = None

    // By the time key3's node is being emptied, key2's node has been deleted
    // and unlinked. The root must point at key3's node, not the deleted one
    def deleteKV(k: Key, vs: ValueState): Future[Unit] =
      if k == key3 then
        client.read(lptr).map: kvos =>
          rootRightWhenDeletingKey3 = kvos.right.map(v => KeyValueListPointer(v.bytes))
      else
        Future.unit

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      ptr <- alloc.allocateKeyValueObject()(using tx)
      _ = lptr = ptr

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)

      _ <- lst.insert(key, value, 170, alloc)(using tx)
      _ <- tx.commit()

      lst1 <- lst.refresh()
      tx2 = client.newTransaction()
      _ <- lst1.insert(key2, value, 170, alloc)(using tx2)
      _ <- tx2.commit()

      lst2 <- lst.refresh()
      node2 <- lst2.fetchContainingNode(key3)
      tx3 = client.newTransaction()
      _ <- node2.insert(key3, value, 170, alloc)(using tx3)
      _ <- tx3.commit()

      node2 <- node2.refresh()

      _ <- KeyValueListNode.deleteList(client,
        KeyValueListPointer(Key.AbsoluteMinimum, lptr),
        ByteArrayKeyOrdering,
        Some(deleteKV))

    } yield {
      node2.tail.isEmpty should be (false)
      rootRightWhenDeletingKey3.map(_.pointer.id) should be (node2.tail.map(_.pointer.id))
    }
  }

  /** A list of three nodes, holding keys 1, 2 and 3 one per node: the head's pointer and every node's */
  private def threeNodeList(): Future[(KeyValueObjectPointer, List[KeyValueObjectPointer])] =
    val value = Value(new Array[Byte](60))
    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      tx = TestTransactions.replaySafe(client.newTransaction())
      lptr <- alloc.allocateKeyValueObject()(using tx)
      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0, 1), Map(), None)
      _ <- lst.insert(Key(Array[Byte](1)), value, 170, alloc)(using tx)
      _ <- tx.commit()
      lst1 <- lst.refresh()
      tx2 = client.newTransaction()
      _ <- lst1.insert(Key(Array[Byte](2)), value, 170, alloc)(using tx2)
      _ <- tx2.commit()
      lst2 <- lst.refresh()
      node2 <- lst2.fetchContainingNode(Key(Array[Byte](3)))
      tx3 = client.newTransaction()
      _ <- node2.insert(Key(Array[Byte](3)), value, 170, alloc)(using tx3)
      _ <- tx3.commit()
      node2 <- node2.refresh()
    } yield {
      (lptr, List(lptr, node2.pointer, node2.tail.get.pointer))
    }

  /** A reader whose reads of `ptr` fail with `err` while `failing` says so (consulted once per read) */
  private def failingReads(ptr: ObjectPointer, err: => Throwable, failing: () => Boolean): InterceptingReader =
    InterceptingReader(client, p => if p == ptr && failing() then Some(Future.failed[ObjectState](err)) else None)

  atest("Delete list retries a node read that fails without proving deletion, rather than leaking the nodes past it") {
    val reads = new java.util.concurrent.atomic.AtomicInteger(0)
    for {
      (lptr, nodes) <- threeNodeList()
      middle = nodes(1)
      reader = failingReads(middle, new InvalidObject(middle, provesDeletion = false),
        () => reads.incrementAndGet() <= 2)
      _ <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, lptr), ByteArrayKeyOrdering,
        None, Some(reader))
      remaining <- Future.sequence(nodes.map(n => client.readOptional(n)))
    } yield {
      reads.get should be > 2
      remaining.forall(_.isEmpty) should be (true)
    }
  }

  atest("Delete list fails, rather than looping, when the head links to a node proven deleted") {
    for {
      (lptr, nodes) <- threeNodeList()
      middle = nodes(1)
      reader = failingReads(middle, new InvalidObject(middle, provesDeletion = true), () => true)
      err <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, lptr),
        ByteArrayKeyOrdering, None, Some(reader)).failed
    } yield {
      err shouldBe an [IllegalStateException]
    }
  }

  atest("Delete list fails when a callback for an entry past the head stops retrying") {
    val stop = new Exception("stop")
    def deleteKV(k: Key, vs: ValueState): Future[Unit] =
      if k == Key(Array[Byte](3)) then Future.failed(StopRetrying(stop)) else Future.unit
    for {
      (lptr, _) <- threeNodeList()
      err <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, lptr),
        ByteArrayKeyOrdering, Some(deleteKV)).failed
    } yield {
      err should be theSameInstanceAs stop
    }
  }

  /** Deletes the list from `lptr` on, splitting the node `splitting` by an insert of `newKey` while the callback for the
    * entry `during` runs. Returns the keys handed to the callback and the node the split added.
    */
  private def deleteListSplitting(lptr: KeyValueObjectPointer,
                                  splitting: KeyValueListPointer,
                                  during: Key,
                                  newKey: Key): Future[(Set[Key], KeyValueObjectPointer)] =
    var visited = Set[Key]()
    var added: Option[KeyValueObjectPointer] = None

    def readSplitting(): Future[KeyValueListNode] =
      client.read(splitting.pointer).map(KeyValueListNode(client, splitting, ByteArrayKeyOrdering, _))

    def split(): Future[Unit] =
      val tx = client.newTransaction()
      for {
        pool <- client.getStoragePool(Radicle.poolId)
        node <- readSplitting()
        _ = node.tail.isEmpty should be (true)
        _ <- node.insert(newKey, Value(new Array[Byte](60)), 170, pool.allocator)(using tx)
        _ <- tx.commit()
        after <- readSplitting()
      } yield
        added = Some(after.tail.get.pointer)

    def deleteKV(k: Key, vs: ValueState): Future[Unit] =
      visited = visited + k
      if k == during && added.isEmpty then split() else Future.unit

    KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum, lptr), ByteArrayKeyOrdering,
      Some(deleteKV)).map(_ => (visited, added.get))

  // The walk of the nodes right of the head finds none left, and only then does the head split: deleting the head
  // without looking at its link again would leak the new node
  atest("Delete list deletes the node a split of the head adds after the nodes right of it were deleted") {
    val key1 = Key(Array[Byte](1))
    val newKey = Key(Array[Byte](9))
    for {
      (lptr, nodes) <- threeNodeList()
      (visited, added) <- deleteListSplitting(lptr, KeyValueListPointer(Key.AbsoluteMinimum, lptr), key1, newKey)
      remaining <- Future.sequence((added :: nodes).map(n => client.readOptional(n)))
    } yield {
      visited should contain (newKey)
      remaining.forall(_.isEmpty) should be (true)
    }
  }

  // The link the head takes over must be the one the deleted node has at its deletion, not the one it had before it
  // was emptied
  atest("Delete list deletes the node a split of a node right of the head adds while that node is emptied") {
    val key3 = Key(Array[Byte](3))
    val newKey = Key(Array[Byte](9))
    for {
      (lptr, nodes) <- threeNodeList()
      (visited, added) <- deleteListSplitting(lptr, KeyValueListPointer(key3, nodes.last), key3, newKey)
      remaining <- Future.sequence((added :: nodes).map(n => client.readOptional(n)))
    } yield {
      visited should contain (newKey)
      remaining.forall(_.isEmpty) should be (true)
    }
  }

  atest("End split") {
    val key = Key(Array[Byte](1))
    val value = Value(Array.fill[Byte](100)(2))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(Array.fill[Byte](100)(5))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 210, alloc)(using tx)

      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = client.newTransaction()
      _ <- lst.insert(key2, value2, 210, alloc)(using tx2)

      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      v <- lst.fetch(key2)

    } yield {
      v.isEmpty should be (false)
      val vs = v.get
      vs.value.bytes.length should be (100)
      vs.value.bytes(0) should be (5)
    }
  }

  atest("Push out split") {
    val key = Key(Array[Byte](2))
    val value = Value(Array.fill[Byte](100)(2))

    val key2 = Key(Array[Byte](0))
    val value2 = Value(Array.fill[Byte](100)(5))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 210, alloc)(using tx)

      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = client.newTransaction()
      _ <- lst.insert(key2, value2, 210, alloc)(using tx2)

      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      v <- lst.fetch(key)

    } yield {
      v.isEmpty should be (false)
      val vs = v.get
      vs.value.bytes.length should be (100)
      vs.value.bytes(0) should be (2)
    }
  }

  atest("Multiple push out split") {
    val key = Key(Array[Byte](5))
    val value = Value(Array.fill[Byte](40)(2))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(Array.fill[Byte](40)(5))

    val key3 = Key(Array[Byte](0))
    val value3 = Value(Array.fill[Byte](1)(5))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 150, alloc)(using tx)

      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key2, value2, 150, alloc)(using tx2)

      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      tx3 = client.newTransaction()
      _ <- lst.insert(key3, value3, 150, alloc)(using tx3)

      _ <- tx3.commit().map(_=>())
      _ <- waitForTransactionsToComplete()

      lst <- lst.refresh()

      v <- lst.fetch(key)

    } yield {
      v.isEmpty should be (false)
      val vs = v.get
      vs.value.bytes.length should be (40)
      vs.value.bytes(0) should be (2)
    }
  }

  atest("Join on delete to empty node") {
    val key = Key(Array[Byte](1))
    val value = Value(Array.fill[Byte](100)(2))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(Array.fill[Byte](100)(5))

    val key3 = Key(Array[Byte](3))
    val value3 = Value(Array.fill[Byte](20)(6))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 210, alloc)(using tx)
      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      tx2 = client.newTransaction()
      _ <- lst.insert(key2, value2, 210, alloc)(using tx2)
      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      tx3 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key3, value3, 210, alloc)(using tx3)
      _ <- tx3.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      preNuc <- client.read(lptr)

      tx4 = client.newTransaction()
      _ <- lst.delete(key)(using tx4)
      _ <- tx4.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      postNuc <- client.read(lptr)

      v <- lst.fetch(key)
      v2 <- lst.fetch(key2)
      v3 <- lst.fetch(key3)

    } yield {
      v.isEmpty should be (true)

      v2.isEmpty should be (false)
      val vs2 = v2.get
      vs2.value.bytes.length should be (100)
      vs2.value.bytes(0) should be (5)

      v3.isEmpty should be (false)
      val vs3 = v3.get
      vs3.value.bytes.length should be (20)
      vs3.value.bytes(0) should be (6)

      preNuc.right.isEmpty should be (false)
      postNuc.right.isEmpty should be (true)

    }
  }

  atest("Simple Delete") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    val key2 = Key(Array[Byte](2))
    val value2 = Value(Array[Byte](5))

    val key3 = Key(Array[Byte](3))
    val value3 = Value(Array[Byte](6))

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator

      tx = TestTransactions.replaySafe(client.newTransaction())

      lptr <- alloc.allocateKeyValueObject()(using tx)

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum, tx.revision,
        ObjectRefcount(0,1), Map(), None)

      _ <- lst.insert(key, value, 100, alloc)(using tx)
      _ <- tx.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      tx2 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.insert(key2, value2, 100, alloc)(using tx2)
      _ <- tx2.commit().map(_=>())
      _ <- waitForTransactionsToComplete()
      lst <- lst.refresh()

      tx3 = TestTransactions.replaySafe(client.newTransaction())
      _ <- lst.delete(key)(using tx3)
      _ <- tx3.commit().map(_=>())
      lst <- lst.refresh()

      v <- lst.fetch(key)
      v2 <- lst.fetch(key2)

    } yield {
      v.isEmpty should be (true)

      v2.isEmpty should be (false)
      val vs2 = v2.get
      vs2.value.bytes.length should be (1)
      vs2.value.bytes(0) should be (5)
    }
  }

  atest("insert with requireDoesNotExist fails when the key is already present") {
    val key = Key(Array[Byte](1))
    val value = Value(Array[Byte](2))

    given tx: Transaction = client.newTransaction()

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      lptr <- alloc.allocateKeyValueObject()

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum,
        tx.revision, ObjectRefcount(0, 1),
        Map(key -> ValueState(value, tx.revision, HLCTimestamp.now)), None)

      err <- lst.insert(key, value, 100, alloc, requirement = PutRequirement.MustNotExist).failed
      txErr <- tx.result.failed
    } yield {
      // The insert must unwind rather than fall through to the split path, which would
      // allocate a node for a transaction that can never commit.
      err shouldBe a[KeyAlreadyExists]
      txErr shouldBe a[KeyAlreadyExists]
    }
  }

  atest("insert with requireDoesNotExist fails without allocating when a split would be needed") {
    val key = Key(Array[Byte](1))
    // Use a large value to force the split path. With maxNodeSize=100 and overhead,
    // available space is ~92 bytes. A 40-byte value means newPairSize + currentSize >= maxSize.
    val largeValue = Value(Array.fill[Byte](40)(2))

    given tx: Transaction = client.newTransaction()

    for {
      pool <- client.getStoragePool(Radicle.poolId)
      alloc = pool.allocator
      lptr <- alloc.allocateKeyValueObject()

      lst = new KeyValueListNode(client, pool.ida, lptr, ByteArrayKeyOrdering, Key.AbsoluteMinimum,
        tx.revision, ObjectRefcount(0, 1),
        Map(key -> ValueState(largeValue, tx.revision, HLCTimestamp.now)), None)

      err <- lst.insert(key, largeValue, 100, alloc, requirement = PutRequirement.MustNotExist).failed
      txErr <- tx.result.failed
    } yield {
      // The insert must unwind before reaching the split path that would allocate.
      // With the large value, the split branch would be taken if abortAndThrow didn't unwind.
      err shouldBe a[KeyAlreadyExists]
      txErr shouldBe a[KeyAlreadyExists]
    }
  }
}

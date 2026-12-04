package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import io.github.aspen_ddp.aspen.client.{InterceptingReader, ObjectState, ReadTimeout, TestTransactions}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, KeyValueListPointer, NoCache, RootManager, TieredKeyValueList}
import io.github.aspen_ddp.aspen.amoebafs.{DirectoryKey, InodePointer}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer, Value}

import scala.concurrent.Future

/** The root managers of directory and file content trees read a tree as empty only when its root node is proven
  * deleted and the inode still names it. A transient failure of the root node read fails the read: reading it as an
  * empty tree would let rmdir delete a non-empty directory, or a create orphan the existing tree.
  */
class SimpleRootManagerReadSuite extends FilesSystemTestSuite:

  /** A reader that fails every full read of `rootNode` with ReadTimeout */
  private def timingOut(rootNode: ObjectPointer): InterceptingReader =
    InterceptingReader(client, p =>
      if p == rootNode then Some(Future.failed[ObjectState](new ReadTimeout(p))) else None)

  /** The root directory's inode, after creating a file in it so that its tree has a root node */
  private def populatedRootDirectory(): Future[DataObjectPointer] =
    for
      fs <- bootstrap()
      rootDir <- fs.loadRoot()
      _ <- rootDir.createFile("foo", mode = 0, uid = 1, gid = 2)
    yield
      rootDir.pointer.pointer

  private def rootNodeOf(rm: RootManager): Future[ObjectPointer] =
    rm.getRoot().map(_.orootObject.get)

  atest("a directory whose root node read times out is neither empty nor missing its entries"):
    for
      inode <- populatedRootDirectory()
      rootNode <- rootNodeOf(new SimpleDirectoryRootManager(client, inode))
      rm = new SimpleDirectoryRootManager(client, inode, NoCache, Some(timingOut(rootNode)))
      tree = new TieredKeyValueList(client, rm)
      // What SimpleDirectory.isEmpty and getEntry do
      emptyErr <- tree.foldLeft(true)((s, t) => s && t.isEmpty).failed
      entryErr <- tree.get(DirectoryKey.entryKey("foo")).failed
    yield
      emptyErr shouldBe a [ReadTimeout]
      entryErr shouldBe a [ReadTimeout]

  atest("a file whose root node read times out fails the root read"):
    for
      inode <- populatedRootDirectory()
      dirRm = new SimpleDirectoryRootManager(client, inode)
      // The created file's inode, then a content tree for it with one entry
      ofoo <- new TieredKeyValueList(client, dirRm).get(DirectoryKey.entryKey("foo"))
      filePtr = InodePointer(ofoo.get.value.bytes).pointer
      fileRm = new SimpleFileRootManager(client, filePtr)
      tx = TestTransactions.replaySafe(client.newTransaction())
      _ <- new TieredKeyValueList(client, fileRm).set(Key(1), Value(Array[Byte](1)))(using tx)
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      rootNode <- rootNodeOf(fileRm)
      err <- new SimpleFileRootManager(client, filePtr, NoCache, Some(timingOut(rootNode))).getFreshRootNode().failed
    yield
      err shouldBe a [ReadTimeout]

  atest("a directory whose root node was deleted while the inode still names it reads as empty"):
    for
      inode <- populatedRootDirectory()
      rm = new SimpleDirectoryRootManager(client, inode, NoCache)
      root <- rm.getRoot()
      // The state of a deleteTree that removed the nodes but not yet updated the root
      _ <- KeyValueListNode.deleteList(client, KeyValueListPointer(Key.AbsoluteMinimum,
        root.orootObject.get.asInstanceOf[KeyValueObjectPointer]), root.ordering, None)
      (tier, _, onode) <- rm.getFreshRootNode()
      empty <- new TieredKeyValueList(client, rm).foldLeft(true)((s, t) => s && t.isEmpty)
    yield
      assert(tier == 0)
      assert(onode.isEmpty)
      assert(empty)

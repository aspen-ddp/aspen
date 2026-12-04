package io.github.aspen_ddp.aspen.amoebafs.nfs

import io.github.aspen_ddp.aspen.amoebafs.{Directory, DirectoryInode, DirectoryKey, DirectoryPointer, InodePointer}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.{FilesSystemTestSuite, SimpleDirectory, SimpleImplementations}
import io.github.aspen_ddp.aspen.client.{TestTransactions, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{Root, SinglePoolNodeAllocator, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{Key, Value}

import java.nio.ByteBuffer
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.jdk.CollectionConverters.*

/** READDIR over a directory tree held in cookie order (DirectoryKey): each call walks the tree from its cookie */
class AmoebaNFSReaddirSuite extends FilesSystemTestSuite:

  /** Runs a blocking VFS call off the filesystem's threads */
  private def nfs[T](fn: => T): Future[T] = Future(blocking(fn))(using ExecutionContext.global)

  /** A directory under the root whose tree has small nodes, so a few dozen entries span several tier-0 nodes */
  private def smallNodeDirectory(): Future[Directory] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      dptr <- client.transact { tx =>
        given Transaction = tx
        for
          pool <- client.getStoragePool(root.pointer.pointer.poolId)
          tree = Root(0, DirectoryKey.ordering, None, new SinglePoolNodeAllocator(client, pool.poolId, 1024))
          inode = DirectoryInode.init(SimpleImplementations.Directory.typeUUID, 0x1ed, 1, 2, Some(root.pointer), None,
            tree)
          dptr <- root.prepareCreateInode("d", inode)
        yield dptr
      }
      d <- f.loadDirectory(dptr.asInstanceOf[DirectoryPointer])
    yield
      d

  private def fill(d: Directory, names: List[String]): Future[Unit] = names match
    case Nil => Future.unit
    case n :: rest => d.createFile(n, mode = 0, uid = 1, gid = 2).flatMap(_ => fill(d, rest))

  private def names(n: Int): List[String] = (0 until n).map(i => f"file-$i%03d-${"x" * 40}").toList

  /** READDIR as nfs4j drives it: pages of at most `pageSize` entries, each continuing from the previous page's last
    * cookie. `between` runs before each continuation.
    */
  private def readdir(d: Directory, pageSize: Int)
                     (between: Int => Future[Unit] = _ => Future.unit): Future[List[(Long, String)]] =
    def page(after: Long, n: Int, acc: List[(Long, String)]): Future[List[(Long, String)]] =
      for
        _ <- if n == 0 then Future.unit else between(n)
        batch <- d.listAfter(after, pageSize)
        seen = acc ++ batch.map((c, name, _) => (c, name))
        all <- if batch.size < pageSize then Future.successful(seen) else page(batch.last._1, n + 1, seen)
      yield all
    page(0, 0, Nil)

  atest("Cookies are positive, unique, increasing and below nfs4j's cookie offset limit"):
    val ns = names(40)
    for
      d <- smallNodeDirectory()
      _ <- fill(d, ns)
      listed <- d.listAfter(0, Int.MaxValue)
    yield
      listed.map(_._2).toSet should be (ns.toSet)
      listed.foreach(e => e._1 should (be > 0L and be < (1L << 62)))
      listed.map(_._1).sliding(2).foreach { case List(a, b) => a should be < b; case _ => }
      listed.map(_._1) should be (ns.map(DirectoryKey.groupCookie).sorted)

  atest("A paged listing returns every entry exactly once, reading from each page's cookie on"):
    val ns = names(40)
    for
      d <- smallNodeDirectory()
      _ <- fill(d, ns)
      listed <- readdir(d, pageSize = 7)()
      all <- d.listAfter(0, Int.MaxValue)
    yield
      listed should be (all.map((c, n, _) => (c, n)))

  atest("A paged listing neither skips nor repeats entries present throughout while others change"):
    val ns = names(40)
    val removed = ns.slice(3, 6) ++ ns.slice(30, 32)
    for
      d <- smallNodeDirectory()
      _ <- fill(d, ns)
      before <- d.listAfter(0, Int.MaxValue)
      listed <- readdir(d, pageSize = 7) { n =>
        if n == 2 then
          for
            _ <- Future.sequence(removed.map(r => d.delete(r).flatten))
            _ <- fill(d, List("new-a", "new-b", "new-c"))
          yield ()
        else Future.unit
      }
      after <- d.listAfter(0, Int.MaxValue)
    yield
      listed.map(_._2).distinct should be (listed.map(_._2))
      ns.filterNot(removed.contains).foreach(n => listed.map(_._2) should contain (n))
      // An entry keeps its cookie while others come and go
      val cookies = before.map((c, n, _) => n -> c).toMap
      after.filter(e => cookies.contains(e._2)).map((c, n, _) => c -> cookies(n)).foreach((c, was) => c should be (was))
      after.map(_._2).toSet should be (ns.filterNot(removed.contains).toSet ++ Set("new-a", "new-b", "new-c"))

  atest("Names sharing a group get consecutive cookies in name order, and a listing resumes inside the group"):
    val group = 77L << DirectoryKey.IndexBits
    def collidingKey(name: String): Key =
      val nb = name.getBytes("UTF-8")
      Key(ByteBuffer.allocate(8 + nb.length).putLong(group).put(nb).array())
    for
      d <- smallNodeDirectory()
      fptr <- d.createFile("target", mode = 0, uid = 1, gid = 2)
      tree = d.asInstanceOf[SimpleDirectory].tree
      _ <- client.transact { t =>
        given tx: Transaction = TestTransactions.replaySafe(t)
        val inserts = List("c", "a", "b").map(n => TKVLInsert(collidingKey(n), Value(fptr.toArray), requireDoesNotExist = true))
        tree.prepareUpdates(inserts, Nil)
      }
      _ <- waitForTransactionsToComplete()
      all <- d.listAfter(0, Int.MaxValue)
      first <- d.listAfter(0, 2)
      rest <- d.listAfter(group, 10)
      tail <- d.listAfter(group | 1, 10)
    yield
      all.filter(_._1 >> DirectoryKey.IndexBits == 77).map((c, n, _) => (c, n)) should be
        (List((group, "a"), (group | 1, "b"), (group | 2, "c")))
      first.map(_._2) should be (List("a", "b"))
      rest.map(_._2).take(2) should be (List("b", "c"))
      tail.map(_._2).head should be ("c")

  atest("NFS READDIR pages through a directory by cookie"):
    val ns = names(40)
    for
      d <- smallNodeDirectory()
      _ <- fill(d, ns)
      vfs = new AmoebaNFS(fs, fs.executionContext, readdirBatchSize = 5)
      dino = AmoebaNFS.long2inode(d.inodeNumber)
      // The whole listing, then the rest after its 12th entry, as a continuation READDIR reads it
      whole <- nfs { vfs.list(dino, null, 0L).iterator().asScala.map(e => (e.getCookie, e.getName)).toList }
      rest <- nfs { vfs.list(dino, null, whole(11)._1).iterator().asScala.map(_.getName).toList }
    yield
      whole.map(_._2).sorted should be (ns.sorted)
      rest should be (whole.drop(12).map(_._2))

package org.aspen_ddp.aspen.amoebafs.nfs

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class AmoebaNFSReaddirSuite extends AnyFunSuite with Matchers:

  private def names(n: Int): List[String] = (0 until n).map(i => s"file-$i").toList

  private def cookies(ns: List[String]): List[(Long, String)] =
    AmoebaNFS.cookieEntries(ns.map(_ -> ())).map((c, n, _) => (c, n))

  /** READDIR as nfs4j drives it: each call returns at most `pageSize` entries with cookies above the last one seen.
    * `between` may change the directory before each continuation call.
    */
  private def readdir(initial: List[String], pageSize: Int)
                     (between: (Int, List[String]) => List[String] = (_, d) => d): List[String] =
    var dir = initial
    var cookie = 0L
    var seen = List.empty[String]
    var page = 0
    var done = false
    while !done do
      val batch = cookies(dir).filter(_._1 > cookie).take(pageSize)
      seen = seen ++ batch.map(_._2)
      if batch.size < pageSize then
        done = true
      else
        cookie = batch.last._1
        page += 1
        dir = between(page, dir)
    seen

  test("Cookies are positive, unique, increasing and independent of input order"):
    val ns = names(500)
    val cs = cookies(ns)
    cs.map(_._2).toSet should be (ns.toSet)
    cs.foreach(_._1 should be > 0L)
    cs.map(_._1).sliding(2).foreach { case List(a, b) => a should be < b; case _ => }
    cookies(ns.reverse) should be (cs)

  test("Cookies leave room for nfs4j's cookie offset"):
    cookies(names(500)).foreach(_._1 should be < (Long.MaxValue - 3))

  test("An entry's cookie does not change when other entries are inserted or removed"):
    val before = cookies(names(100)).map(_.swap).toMap
    val after = cookies(names(100).drop(30) ++ List("x", "y", "z")).map(_.swap).toMap
    names(100).drop(30).foreach(n => after(n) should be (before(n)))

  test("A paged listing returns every entry exactly once"):
    val ns = names(97)
    val listed = readdir(ns, pageSize = 10)()
    listed.sorted should be (ns.sorted)

  test("A paged listing neither skips nor repeats entries present throughout while others change"):
    val ns = names(97)
    val removed = Set("file-3", "file-50", "file-90")
    val listed = readdir(ns, pageSize = 10) { (page, dir) =>
      if page == 2 then dir.filterNot(removed) ++ List("new-a", "new-b") else dir
    }
    listed.distinct should be (listed)
    ns.filterNot(removed).foreach(n => listed should contain (n))

  test("Colliding hashes get distinct cookies, and every entry is listed"):
    val ns = List("c", "a", "b")
    val cs = AmoebaNFS.cookieEntries(ns.map(_ -> ()), _ => 42L).map((c, n, _) => (c, n))
    cs should be (List((42L, "a"), (43L, "b"), (44L, "c")))

  test("A colliding cookie that runs into the next hash moves that entry along too"):
    val hash = Map("a" -> 5L, "b" -> 5L, "c" -> 6L, "d" -> 9L)
    val cs = AmoebaNFS.cookieEntries(hash.keys.toList.map(_ -> ()), hash).map((c, n, _) => (c, n))
    cs should be (List((5L, "a"), (6L, "b"), (7L, "c"), (9L, "d")))

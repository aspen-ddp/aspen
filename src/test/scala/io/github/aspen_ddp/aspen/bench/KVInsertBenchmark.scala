package io.github.aspen_ddp.aspen.bench

import java.util.UUID
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, SinglePoolNodeAllocator, SplitCounters, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.IDABenchmark.{fmt, sink}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate.KeyRevision
import io.github.aspen_ddp.aspen.server.host.StoreThreadPool

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.Random
import scala.util.control.NonFatal

/** Where the time of one TKVL insert goes, through an in-process TestNetwork configured as KVGetBenchmark's
  * (janusgraph's InProcessAspenProvider), from one caller thread. Replication(3, 2).
  *
  * Rows (latency percentiles over single operations):
  *  - insert: `tree.set` of a fresh random key, then `commit`, timed as `prepare` (the descent, the full read of the
  *    tier-0 node and planning) and `commit` (the transaction's protocol and the stores' writes). The tree grows as
  *    it runs, so the inserts include the splits they cause (counted)
  *  - insert-paused-5ms: the same with 5 ms (untimed) between inserts, so the stores have applied the previous
  *    insert before the next one reads its node
  *  - read-full / readKeys: `client.read` of one tier-0 node, and `client.readKeys` of one of its keys (controls)
  *  - overwrite-small / overwrite-node: a transaction rewriting one key of a standalone KV object under its
  *    `KeyRevision`, with no read and no tree: the commit floor, for an object of a few entries and for one the size
  *    of a full tier-0 node (shows whether store-side cost grows with the object)
  *
  * The tree starts with `Entries` entries of 16-byte keys and 40-byte values in `nodeSize` nodes (argument, KiB;
  * default 64), inserted by batches.
  *
  * Run with: sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVInsertBenchmark 64'
  * Add `crl=<dir>` for on-disk CRLs, one per store (PerStoreDiskCrl), on a real disk (not tmpfs): without it the CRL
  * is TestCRL, whose saves complete at once, so CRL write latency is not measured.
  * Each phase prints its wall-clock start, to cut a JFR recording to it. Argument `quick` for smoke checks. Pin the
  * JVM (`taskset -c 0-3 sbt ...`): unpinned latencies on a desktop are bimodal from CPU clock scaling (see
  * docs/superpowers/specs/2026-12-05-kv-read-path-performance-design.md). When cutting a JFR recording, print it with
  * `jfr print --stack-depth 400`: the default depth of 5 frames hides which caller did the work.
  *
  * The stores run on MapBackend, so a KeyValue update's full-slice backend write (`UpdateForm.Full`) costs memory
  * only here; it is not measured.
  */
object KVInsertBenchmark:

  private val Entries = 2400
  private val Timeout = 30.seconds

  private def await[A](f: Future[A]): A = Await.result(f, Timeout)

  private var retries = 0

  private def retry[A](attempt: => Future[A]): A =
    def loop(n: Int): A =
      try await(attempt)
      catch case _: TransactionAborted if n < 10 =>
        retries += 1
        Thread.sleep(Random.nextInt(4 << n))
        loop(n + 1)
    loop(1)

  private def daemonFactory(prefix: String): ThreadFactory =
    val n = new AtomicInteger()
    r =>
      val t = new Thread(r, s"$prefix-${n.incrementAndGet()}")
      t.setDaemon(true)
      t

  /** With `crl`, every store writes its own SimpleCRL on disk under it (PerStoreDiskCrl); else the no-op TestCRL */
  private def network(crl: Option[os.Path]): TestNetwork =
    scribe.Logger.root.clearHandlers().withHandler(minimumLevel = Some(scribe.Level.Warn)).replace()
    val ec = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(8, daemonFactory("kvins-ec")))
    val net = new TestNetwork(ec, ida = Replication(3, 2),
      threading = _ => new StoreThreadPool(maxThreads = 3),
      hostOptions = TestNetwork.HostOptions(clientStatusCache = true, crl = crl.map(new PerStoreDiskCrl(_))))
    val heartbeat = Executors.newSingleThreadScheduledExecutor(daemonFactory("kvins-heartbeat"))
    heartbeat.scheduleWithFixedDelay(() =>
      try net.heartbeat()
      catch case NonFatal(e) => scribe.error("Heartbeat failed", e)
    , 1, 1, TimeUnit.SECONDS)
    net

  private val rnd = new Random(42)

  private def rbytes(n: Int): Array[Byte] =
    val a = new Array[Byte](n)
    rnd.nextBytes(a)
    a

  /** A new KV object of the bootstrap pool holding `content`, registered so its pointer is stored */
  private def allocate(client: AspenClient, content: Map[Key, Value]): KeyValueObjectPointer =
    given ExecutionContext = client.clientContext
    retry:
      val tx = client.newTransaction()
      for
        pool <- client.getStoragePool(Radicle.poolId)
        ptr <- pool.allocator.allocateKeyValueObject(content)(using tx)
        _ <- client.prepareRegisterObject(UUID.randomUUID(), ptr)(using tx)
        _ <- tx.commit()
      yield ptr

  private def buildTree(client: AspenClient, treeKey: Key, nodeSize: Int): TieredKeyValueList =
    given ExecutionContext = client.clientContext
    val host = allocate(client, Map())
    retry:
      val tx = client.newTransaction()
      tx.replaySafe("benchmark setup: the tree key's DoesNotExist guards the creation")
      for
        froot <- KVObjectRootManager.createNewTree(client, host, treeKey, ByteArrayKeyOrdering,
          new SinglePoolNodeAllocator(client, Radicle.poolId, nodeSize), Map())(using tx)
        _ <- tx.commit()
        _ <- froot
      yield ()
    val tree = await(new KVObjectRootManager(client, treeKey, host).getTree())
    Vector.fill(Entries)(Key(rbytes(16))).grouped(200).foreach: keys =>
      retry:
        val tx = client.newTransaction()
        tx.replaySafe("benchmark setup: fresh random keys, written once")
        tree.prepareUpdates(keys.toList.map(k => TKVLInsert(k, Value(rbytes(40)))), Nil)(using tx)
          .flatMap(_ => tx.commit())
    tree

  /** Percentiles of `ns`, sorted in place */
  private def pct(ns: Array[Double]): String =
    java.util.Arrays.sort(ns)
    val n = ns.length
    def p(q: Double) = fmt(ns(math.min(n - 1, (q * n).toInt)))
    s"p10 ${p(0.1)} p50 ${p(0.5)} p90 ${p(0.9)} p99 ${p(0.99)} max ${fmt(ns(n - 1))}"

  private def phase(name: String): Unit = println(s"phase $name ${java.time.LocalTime.now()}")

  def main(args: Array[String]): Unit =
    try run(args)
    catch case e: Throwable =>
      e.printStackTrace()
      System.exit(1)
    System.exit(0)

  private def run(args: Array[String]): Unit =
    val quick = args.contains("quick")
    val nodeSize = args.find(_.forall(_.isDigit)).map(_.toInt * 1024).getOrElse(64 * 1024)
    val n = if quick then 200 else 2000
    // crl=<dir>: on-disk CRLs, one per store, under a fresh directory inside <dir> (not tmpfs, for real DSYNC writes)
    val crlRoot = args.collectFirst { case a if a.startsWith("crl=") => os.Path(a.drop(4)) / s"kvins-${UUID.randomUUID()}" }
    crlRoot.foreach(d => println(s"CRLs on disk under $d"))
    val net = network(crlRoot)
    val client = net.client
    given ExecutionContext = client.clientContext

    val setupStart = System.nanoTime()
    val tree = buildTree(client, Key(Array[Byte](1)), nodeSize)
    println(s"node size ${nodeSize / 1024} KiB, $Entries entries, setup ${(System.nanoTime() - setupStart) / 1000000} ms, " +
      s"JVM ${System.getProperty("java.version")}")

    // Warm up the insert path
    phase("warmup")
    for _ <- 0 until (if quick then 100 else 1500) do
      val k = Key(rbytes(16))
      retry:
        val tx = client.newTransaction()
        tx.replaySafe("benchmark: fresh random key")
        tree.set(k, Value(rbytes(40)))(using tx).flatMap(_ => tx.commit())

    val results = scala.collection.mutable.ArrayBuffer[String]()

    /** `n` inserts of fresh keys, prepare and commit timed separately, `pauseMs` between them (untimed) */
    def inserts(stage: String, pauseMs: Int): Unit =
      phase(stage)
      val splits0 = SplitCounters.snapshot()
      val prep = new Array[Double](n)
      val comm = new Array[Double](n)
      val total = new Array[Double](n)
      var aborts = 0
      for i <- 0 until n do
        if pauseMs > 0 then Thread.sleep(pauseMs)
        val k = Key(rbytes(16))
        val v = Value(rbytes(40))
        var done = false
        while !done do
          val tx = client.newTransaction()
          tx.replaySafe("benchmark: fresh random key")
          val t0 = System.nanoTime()
          await(tree.set(k, v)(using tx))
          val t1 = System.nanoTime()
          try
            await(tx.commit())
            val t2 = System.nanoTime()
            prep(i) = (t1 - t0).toDouble
            comm(i) = (t2 - t1).toDouble
            total(i) = (t2 - t0).toDouble
            done = true
          catch case _: TransactionAborted => aborts += 1
      val splits = SplitCounters.snapshot() - splits0
      results += s"$stage (n=$n, $aborts aborted, splits planned $splits)\n" +
        s"  total   ${pct(total)}\n  prepare ${pct(prep)}\n  commit  ${pct(comm)}"

    inserts("insert", 0)
    inserts("insert-paused-5ms", 5)

    // Controls: a full read and a one-key read of a current tier-0 node
    val tier0 = scala.collection.mutable.ArrayBuffer[KeyValueObjectPointer]()
    await(tree.foreachNode((tier, ptr) => { if tier == 0 then tier0.synchronized(tier0 += ptr); Future.unit }))
    val nodePtr = tier0(tier0.size / 2)
    val nodeKeys = await(client.read(nodePtr)).contents.keySet
    val anyKey = nodeKeys.head
    phase("read-full")
    val readFull = Array.fill(n) { val t0 = System.nanoTime(); sink += await(client.read(nodePtr)).contents.size; (System.nanoTime() - t0).toDouble }
    phase("readKeys")
    val readKeys = Array.fill(n) { val t0 = System.nanoTime(); sink += await(client.readKeys(nodePtr, List(anyKey))).contents.size; (System.nanoTime() - t0).toDouble }

    // Controls: rewrite one key of a standalone object under its revision, no read, no tree
    def overwrite(stage: String, entries: Int): Array[Double] =
      val key = Key(rbytes(16))
      val content = Map(key -> Value(rbytes(40))) ++ (1 until entries).map(_ => Key(rbytes(16)) -> Value(rbytes(40)))
      val ptr = allocate(client, content)
      var rev = await(client.read(ptr)).contents(key).revision
      phase(stage)
      var aborted = 0
      val r = Array.fill(n) {
        var t = 0.0
        while t == 0.0 do
          val tx = client.newTransaction()
          tx.update(ptr, None, None, List(KeyRevision(key, rev)), List(Insert(key, rbytes(40))))
          val t0 = System.nanoTime()
          try
            await(tx.commit())
            t = (System.nanoTime() - t0).toDouble
            rev = ObjectRevision(tx.id)
          catch case _: TransactionAborted =>
            aborted += 1
            rev = await(client.settledReader.read(ptr)).contents(key).revision
        t
      }
      println(s"$stage: $aborted aborted (a store had not applied the previous write)")
      r
    val small = overwrite("overwrite-small", 4)
    val big = overwrite("overwrite-node", nodeKeys.size)

    phase("end")
    println(s"tier-0 node used by the controls: ${nodeKeys.size} entries, ${tier0.size} tier-0 nodes")
    results.foreach(println)
    println(s"read-full        ${pct(readFull)}")
    println(s"readKeys         ${pct(readKeys)}")
    println(s"overwrite-small  ${pct(small)}")
    println(s"overwrite-node   ${pct(big)}")
    crlRoot.foreach(d => os.remove.all(d))
    println(s"sink $sink, setup retries $retries")

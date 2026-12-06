package io.github.aspen_ddp.aspen.bench

import java.util.UUID
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import io.github.aspen_ddp.aspen.TestNetwork
import io.github.aspen_ddp.aspen.client.{AspenClient, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, SinglePoolNodeAllocator, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.ida.IDABenchmark.{fmt, sink}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.server.host.StoreThreadPool

import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.Random
import scala.util.control.NonFatal

/** End-to-end timing of a TKVL `get` through an in-process TestNetwork configured as janusgraph's
  * InProcessAspenProvider is (StoreThreadPool(maxThreads = 3) host, clientStatusCache, heartbeat every second, a fixed
  * thread pool as the client's ExecutionContext), from one caller thread.
  *
  * Rows (ns/op, median of 7 trials and their spread):
  *  - get-full: tree.get(random existing key). Upper tiers come from the tree's cache, the tier-0 node is read whole
  *  - read-full: client.read of one fixed tier-0 node, without the tree descent
  *  - get-readKeys: client.readKeys(that node, List(key)), a partial read of one key of it
  * Then percentiles of 4,000 single get-full and get-readKeys latencies, which the medians hide: on a machine whose
  * cores scale their clock with load, get-full is bimodal (see the spec's Findings).
  *
  * The tree holds `Entries` entries of KVReadBenchmark's `small` shape (16-byte key, 40-byte value) in 64 KiB nodes,
  * so its root is at tier >= 1 and every get descends to tier 0, as janusgraph's do.
  *
  * Run with: sbt 'set Test / run / fork := true' 'Test/runMain io.github.aspen_ddp.aspen.bench.KVGetBenchmark rep'
  * First argument: rep (Replication(3,2)), rs (ReedSolomon(5,3,4)) or rars (RandomAccessReedSolomon(5,3,4)).
  * Argument `quick` runs KVReadBenchmark's quick trials, for smoke checks. Each phase prints its wall-clock start, to
  * cut a JFR recording to it. Environment variable KVDUMP=<dir> writes each latency phase's ops (start in epoch ms,
  * duration in ns) to <dir>/<ida>-<stage>.txt.
  */
object KVGetBenchmark:

  private val Entries = 2400
  private val NodeSize = 64 * 1024
  private val Timeout = 10.seconds

  private def idaFor(name: String): IDA = name match
    case "rep" => Replication(3, 2)
    case "rs" => ReedSolomon(5, 3, 4)
    case "rars" => RandomAccessReedSolomon(5, 3, 4)
    case other => throw new IllegalArgumentException(s"Unknown IDA $other: expected rep, rs or rars")

  private def await[A](f: Future[A]): A = Await.result(f, Timeout)

  private var retries = 0

  /** `attempt`'s result, running it again (up to 10 times) when its transaction aborts */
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

  /** InProcessAspenProvider's network, with `ida` for the bootstrap pool */
  private def network(ida: IDA): TestNetwork =
    // Aspen logs every object read at INFO; janusgraph's provider raises the level to Warn as well
    scribe.Logger.root.clearHandlers().withHandler(minimumLevel = Some(scribe.Level.Warn)).replace()
    val ec = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(8, daemonFactory("kvget-ec")))
    val net = new TestNetwork(ec, ida = ida,
      threading = _ => new StoreThreadPool(maxThreads = 3),
      hostOptions = TestNetwork.HostOptions(clientStatusCache = true))
    val heartbeat = Executors.newSingleThreadScheduledExecutor(daemonFactory("kvget-heartbeat"))
    heartbeat.scheduleWithFixedDelay(() =>
      try net.heartbeat()
      catch case NonFatal(e) => scribe.error("Heartbeat failed", e)
    , 1, 1, TimeUnit.SECONDS)
    net

  /** Creates a tree in a new KV object of the bootstrap pool and fills it, one awaited transaction per entry.
    * Returns the tree's host object and the keys
    */
  private def buildTree(client: AspenClient, treeKey: Key): (KeyValueObjectPointer, Vector[Key]) =
    given ExecutionContext = client.clientContext
    val rnd = new Random(42)
    def rbytes(n: Int) =
      val a = new Array[Byte](n)
      rnd.nextBytes(a)
      a

    // Janusgraph's GraphTree.open: the host object allocated and registered (the registry insert pins it), then the
    // tree's root created in it. Setup transactions that abort (e.g. on the bootstrap's own writes) are tried again
    val host = retry:
      val tx = client.newTransaction()
      for
        pool <- client.getStoragePool(Radicle.poolId)
        ptr <- pool.allocator.allocateKeyValueObject()(using tx)
        _ <- client.prepareRegisterObject(UUID.randomUUID(), ptr)(using tx)
        _ <- tx.commit()
      yield ptr

    retry:
      val tx = client.newTransaction()
      tx.replaySafe("benchmark setup: the tree key's DoesNotExist guards the creation")
      for
        froot <- KVObjectRootManager.createNewTree(client, host, treeKey, ByteArrayKeyOrdering,
          new SinglePoolNodeAllocator(client, Radicle.poolId, NodeSize), Map())(using tx)
        _ <- tx.commit()
        _ <- froot
      yield ()

    val tree = await(new KVObjectRootManager(client, treeKey, host).getTree())
    val keys = Vector.fill(Entries)(Key(rbytes(16)))
    keys.foreach: k =>
      val value = Value(rbytes(40))
      retry:
        val tx = client.newTransaction()
        tx.replaySafe("benchmark setup: fresh random keys, written once")
        tree.set(k, value)(using tx).flatMap(_ => tx.commit())
    (host, keys)

  /** The tree's root tier, read fresh (no cache shared with the timed tree) */
  private def rootTier(client: AspenClient, host: KeyValueObjectPointer, treeKey: Key): Int =
    await(new KVObjectRootManager(client, treeKey, host).getRoot()).tier

  /** The tier-0 node holding `key`, found by descending the upper tiers' entries (minimum -> encoded pointer) */
  private def tier0Pointer(client: AspenClient, host: KeyValueObjectPointer, treeKey: Key,
                           key: Key): KeyValueObjectPointer =
    val (tier, _, oroot) = await(new KVObjectRootManager(client, treeKey, host).getRootNode())
    def child(entries: List[(Key, Value)]): KeyValueObjectPointer =
      val (_, v) = entries.filter((k, _) => ByteArrayKeyOrdering.compare(k, key) <= 0)
        .maxBy(_._1)(using (a, b) => ByteArrayKeyOrdering.compare(a, b))
      ObjectPointer(v.bytes).asInstanceOf[KeyValueObjectPointer]
    var ptr = child(oroot.get.entries)
    var t = tier - 1
    while t > 0 do
      val kvos = await(client.read(ptr))
      ptr = child(kvos.contents.iterator.map((k, vs) => k -> vs.value).toList)
      t -= 1
    ptr

  /** Concurrent throughput: N caller threads (4 and 8) issue tree.get on random keys for a fixed time. Prints gets/s,
    * median of 7 trials and their spread (max-min). Run with argument `conc`; pin the JVM with taskset to measure a
    * CPU-bound deployment.
    */
  private def concurrent(idaName: String, tree: TieredKeyValueList, keys: Vector[Key], quick: Boolean,
                         phase: String => Unit): Unit =
    val trialNanos = if quick then 300_000_000L else 2_000_000_000L
    val nTrials = if quick then 3 else 7
    def burst(callers: Int, nanos: Long): Double =
      val ops = new java.util.concurrent.atomic.AtomicLong()
      val end = System.nanoTime() + nanos
      val threads = (0 until callers).map: i =>
        val body: Runnable = () =>
          val r = new Random(100 + i)
          var n = 0L
          while System.nanoTime() < end do
            sink += await(tree.get(keys(r.nextInt(keys.size)))).get.value.bytes.length
            n += 1
          ops.addAndGet(n)
        val t = new Thread(body, s"kvget-caller-$i")
        t.setDaemon(true)
        t.start()
        t
      threads.foreach(_.join())
      ops.get * 1e9 / nanos
    for callers <- List(4, 8) do
      phase(s"conc-$callers")
      burst(callers, if quick then 500_000_000L else 3_000_000_000L)
      val t = Array.fill(nTrials)(burst(callers, trialNanos)).sorted
      println(f"$idaName%-5s conc-$callers%-3s gets/s median ${t(t.length / 2)}%10.0f   spread ${t.last - t.head}%10.0f   " +
        s"trials ${t.map(x => f"$x%.0f").mkString(" ")}")
    println(s"sink $sink")

  def main(args: Array[String]): Unit =
    // The host's control thread is not a daemon; Aspen is crash-only, so the benchmark ends the JVM itself
    try run(args)
    catch case e: Throwable =>
      e.printStackTrace()
      System.exit(1)
    System.exit(0)

  private def run(args: Array[String]): Unit =
    val idaName = args.headOption.getOrElse("rep")
    val ida = idaFor(idaName)
    val quick = args.contains("quick")
    val net = network(ida)
    val client = net.client
    val treeKey = Key(Array[Byte](1))

    val setupStart = System.nanoTime()
    val (host, keys) = buildTree(client, treeKey)
    // Splits raise the root's tier in finalization actions, after the commits the setup awaited
    val deadline = System.nanoTime() + 30.seconds.toNanos
    while rootTier(client, host, treeKey) < 1 && System.nanoTime() < deadline do
      Thread.sleep(50)
    val tier = rootTier(client, host, treeKey)
    assert(tier >= 1, s"root tier $tier: lookups would not descend to tier 0")
    val setupMillis = (System.nanoTime() - setupStart) / 1_000_000
    println(s"$idaName $ida: ${keys.size} entries, root tier $tier, setup $setupMillis ms " +
      s"($retries aborted setup transactions retried), JVM ${System.getProperty("java.version")}")

    val tree: TieredKeyValueList = await(new KVObjectRootManager(client, treeKey, host).getTree())
    val rnd = new Random(7)
    keys.foreach(k => assert(await(tree.get(k)).isDefined, "a written key is missing"))

    val key = keys(keys.size / 2)
    val nodeUUID = await(tree.getContainingNode(key)).get.nodeUUID
    val node = tier0Pointer(client, host, treeKey, key)
    assert(node.id.uuid == nodeUUID, s"descent found ${node.id.uuid}, getContainingNode $nodeUUID")
    val full = await(client.read(node))
    val partial = await(client.readKeys(node, List(key)))
    assert(partial.contents.keySet == Set(key), s"readKeys returned ${partial.contents.size} keys")
    println(s"tier-0 node ${node.id.uuid}: ${full.contents.size} entries")

    // Wall-clock phase boundaries, to cut a JFR recording to one phase
    def phase(name: String): Unit = println(s"phase $name ${java.time.LocalTime.now()}")
    if args.contains("conc") then
      concurrent(idaName, tree, keys, quick, phase)
      return
    def stat(name: String)(op: () => Any): (Double, Double) =
      phase(name)
      val t = KVReadBenchmark.trials(quick, warmupNanos = 3_000_000_000L, trialNanos = 1_000_000_000L)(op)
      (t(t.length / 2), t.last - t.head)
    def row(stage: String, s: (Double, Double)): Unit =
      println(f"$idaName%-5s $stage%-13s ${fmt(s._1)}%12s   spread ${fmt(s._2)}%12s")

    val getFull = stat("get-full"): () =>
      sink += await(tree.get(keys(rnd.nextInt(keys.size)))).get.value.bytes.length
      1
    val readFull = stat("read-full"): () =>
      sink += await(client.read(node)).contents.size
      1
    val readKeys = stat("get-readKeys"): () =>
      sink += await(client.readKeys(node, List(key))).contents.size
      1

    /** Percentiles of single-op latencies, which the trial medians hide */
    def latencies(stage: String, n: Int)(op: () => Any): Unit =
      phase(s"latency-$stage")
      val wall = new Array[Long](n)
      val ns = new Array[Double](n)
      for j <- 0 until n do
        wall(j) = System.currentTimeMillis()
        val t0 = System.nanoTime()
        op()
        ns(j) = (System.nanoTime() - t0).toDouble
      sys.env.get("KVDUMP").foreach(d => os.write.over(os.Path(d) / s"$idaName-$stage.txt",
        ns.indices.map(j => s"${wall(j)} ${ns(j).toLong}").mkString("\n")))
      java.util.Arrays.sort(ns)
      def p(q: Double) = fmt(ns(math.min(n - 1, (q * n).toInt)))
      println(s"$idaName latency $stage (n=$n): min ${fmt(ns(0))} p10 ${p(0.1)} p50 ${p(0.5)} p90 ${p(0.9)} " +
        s"p99 ${p(0.99)} max ${fmt(ns(n - 1))}")
    latencies("get-full", if quick then 200 else 4000): () =>
      sink += await(tree.get(keys(rnd.nextInt(keys.size)))).get.value.bytes.length
    latencies("get-readKeys", if quick then 200 else 4000): () =>
      sink += await(client.readKeys(node, List(key))).contents.size

    phase("end")
    println(f"${"ida"}%-5s ${"stage"}%-13s ${"median/op"}%12s   spread (max-min)")
    row("get-full", getFull)
    row("read-full", readFull)
    row("get-readKeys", readKeys)
    println(s"sink $sink")

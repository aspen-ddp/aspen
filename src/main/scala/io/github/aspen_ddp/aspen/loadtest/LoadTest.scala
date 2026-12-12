package io.github.aspen_ddp.aspen.loadtest

import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState, KeyValueObjectState, SnapshotRead, StoragePool, Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ClientSession, Command, CommandLineProgram, CommandSupport, ProgramArgs}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.util.DaemonThreads
import scopt.OptionDef
import scribe.Logging

import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{ConcurrentHashMap, Executors, ThreadLocalRandom, TimeUnit}
import scala.collection.mutable
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.jdk.CollectionConverters.*
import scala.language.implicitConversions
import scala.util.{Failure, Success, Try}

case class LoadArgs(mode: String = "",
                    client: ClientArgs = ClientArgs(),
                    pool: String = "load-pool",
                    durationSeconds: Int = 60,
                    concurrency: Int = 16,
                    hotObjects: Int = 4,
                    dataSize: Int = 1024,
                    slowMillis: Long = 1000,
                    hangSeconds: Int = 30,
                    reportSeconds: Int = 10,
                    mix: String = "") extends ProgramArgs[LoadArgs]:
  def withMode(m: String): LoadArgs = copy(mode = m)
  def withClient(c: ClientArgs): LoadArgs = copy(client = c)

/** Drives a running Aspen system with a mix of reads and transactions and reports slow and hung operations.
  *
  * Every operation is tracked while in flight. One slower than --slow-ms is logged as `LOADTEST SLOW` (once while still
  * running, and again with its outcome when it finishes); one older than --hang-seconds is logged as `LOADTEST HUNG`.
  * Lines name the transaction id or object id, so they can be matched against the client's own `SLOW TX` /
  * `SLOW READ` lines and the hosts' logs. Every --report-seconds a table of per-operation throughput and latency is
  * logged, and a final one when the run ends.
  *
  * Each worker owns one DataObject and one KeyValueObject, so its writes do not collide with other workers'. The `hot`
  * operation instead overwrites one of a few shared objects, so it measures contention and its aborts are expected.
  *
  * Exit status: 0 when every operation finished, 2 when any was still running at the end (hung), 3 when any failed
  * with something other than an abort.
  */
object LoadTest extends CommandLineProgram[LoadArgs]("aspen-load-test") with Logging:

  def emptyArgs: LoadArgs = LoadArgs()

  val DefaultMix: Map[String, Int] = Map(
    "read-data" -> 25, "read-kv" -> 20, "overwrite" -> 15, "kv-update" -> 15, "multi" -> 10, "alloc-delete" -> 5,
    "hot" -> 5, "snapshot" -> 5)

  def Commands: List[Command[LoadArgs]] = List(
    Command("run", "Drives the system with a mix of reads and transactions", runArgs, run))

  private def runArgs(p: ArgParser): List[OptionDef[?, LoadArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      opt[String]("pool").text("Pool to allocate the test objects in (default load-pool)").
        action((x, c) => c.copy(pool = x)),
      opt[Int]("duration").text("Seconds to run (default 60)").action((x, c) => c.copy(durationSeconds = x)),
      opt[Int]("concurrency").text("Concurrent workers (default 16)").action((x, c) => c.copy(concurrency = x)),
      opt[Int]("hot-objects").text("Shared objects the hot operation contends on (default 4)").
        action((x, c) => c.copy(hotObjects = x)),
      opt[Int]("data-size").text("Bytes written per data overwrite (default 1024)").
        action((x, c) => c.copy(dataSize = x)),
      opt[Long]("slow-ms").text("Operations slower than this are reported (default 1000)").
        action((x, c) => c.copy(slowMillis = x)),
      opt[Int]("hang-seconds").text("Operations older than this are reported as hung (default 30)").
        action((x, c) => c.copy(hangSeconds = x)),
      opt[Int]("report-seconds").text("Seconds between progress reports (default 10)").
        action((x, c) => c.copy(reportSeconds = x)),
      opt[String]("mix").valueName("<op=weight,...>").
        text(s"Operation weights (default ${DefaultMix.toList.sorted.map((k, v) => s"$k=$v").mkString(",")})").
        validate(x => parseMix(x).map(_ => ())).
        action((x, c) => c.copy(mix = x)),
    )

  def parseMix(s: String): Either[String, Map[String, Int]] =
    val entries = s.split(",").toList.filter(_.nonEmpty).map(_.split("=", 2))
    entries.foldLeft[Either[String, Map[String, Int]]](Right(Map())):
      case (Right(m), Array(k, v)) if DefaultMix.contains(k) && v.toIntOption.exists(_ >= 0) => Right(m + (k -> v.toInt))
      case (Right(_), e) => Left(s"bad mix entry ${e.mkString("=")}; operations are ${DefaultMix.keys.toList.sorted.mkString(", ")}")
      case (l, _) => l

  // ------------------------------------------------------------------------------------------------------------------

  final class InFlight(val id: Long, val kind: String, val start: Long):
    @volatile var detail: String = ""
    @volatile var reportedSlow: Boolean = false
    @volatile var reportedHung: Boolean = false

  final class KindStats:
    val latenciesNanos: mutable.ArrayBuffer[Long] = mutable.ArrayBuffer()
    var intervalStart: Int = 0
    var ok, aborted, failed, slow: Long = 0
    var intervalOk, intervalAborted, intervalFailed, intervalSlow: Long = 0

  final class Tracker(slowNanos: Long, hangNanos: Long):
    private val ids = AtomicLong()
    val inFlight: ConcurrentHashMap[Long, InFlight] = ConcurrentHashMap()
    val stats: mutable.Map[String, KindStats] = mutable.TreeMap()
    val hungSeen = AtomicLong()
    private val unexpectedAborts = AtomicLong()
    val staleReads = AtomicLong()

    def track[T](kind: String)(body: InFlight => Future[T])(using ExecutionContext): Future[T] =
      val op = InFlight(ids.incrementAndGet(), kind, System.nanoTime())
      inFlight.put(op.id, op)
      val f = try body(op) catch case t: Throwable => Future.failed(t)
      f.onComplete: result =>
        val took = System.nanoTime() - op.start
        inFlight.remove(op.id)
        val outcome = result match
          case Success(_) => "ok"
          case Failure(_: TransactionAborted) => "aborted"
          case Failure(e) => s"failed: $e"
        if took > slowNanos then
          logger.warn(s"LOADTEST SLOW done op=${op.kind} took=${took / 1000000}ms outcome=$outcome ${op.detail}")
        else if outcome.startsWith("failed") then
          logger.warn(s"LOADTEST FAILED op=${op.kind} took=${took / 1000000}ms $outcome ${op.detail}")
        else if outcome == "aborted" && op.kind != "hot" && unexpectedAborts.incrementAndGet() <= 20 then
          // Only the hot operation shares objects with other workers, so any other abort is worth a look
          logger.warn(s"LOADTEST ABORT op=${op.kind} took=${took / 1000000}ms ${op.detail}")
        stats.synchronized:
          val s = stats.getOrElseUpdate(kind, KindStats())
          s.latenciesNanos += took
          if took > slowNanos then
            s.slow += 1
            s.intervalSlow += 1
          result match
            case Success(_) => s.ok += 1; s.intervalOk += 1
            case Failure(_: TransactionAborted) => s.aborted += 1; s.intervalAborted += 1
            case Failure(_) => s.failed += 1; s.intervalFailed += 1
      f

    /** Reports in-flight operations crossing the slow and hang thresholds, once each */
    def sweep(): Unit =
      val now = System.nanoTime()
      inFlight.values.asScala.foreach: op =>
        val age = now - op.start
        if age > hangNanos && !op.reportedHung then
          op.reportedHung = true
          hungSeen.incrementAndGet()
          logger.error(s"LOADTEST HUNG op=${op.kind} age=${age / 1000000}ms ${op.detail}")
        else if age > slowNanos && !op.reportedSlow then
          op.reportedSlow = true
          logger.warn(s"LOADTEST SLOW in-flight op=${op.kind} age=${age / 1000000}ms ${op.detail}")

    private def pct(sorted: Array[Long], p: Double): String =
      if sorted.isEmpty then "-"
      else f"${sorted(math.min(sorted.length - 1, (p * sorted.length).toInt)) / 1e6}%.1f"

    /** One table of per-kind counts and latency percentiles in ms, for the interval or for the whole run */
    def report(title: String, seconds: Double, interval: Boolean): String =
      val sb = new StringBuilder
      sb.append(s"LOADTEST REPORT $title\n")
      sb.append(f"  ${"op"}%-13s ${"ok/s"}%8s ${"ok"}%8s ${"abort"}%6s ${"fail"}%5s ${"slow"}%5s ${"p50"}%8s ${"p90"}%8s ${"p99"}%8s ${"max"}%9s\n")
      stats.synchronized:
        stats.foreach: (kind, s) =>
          val lat = (if interval then s.latenciesNanos.drop(s.intervalStart) else s.latenciesNanos).toArray
          java.util.Arrays.sort(lat)
          val (ok, ab, fl, sl) =
            if interval then (s.intervalOk, s.intervalAborted, s.intervalFailed, s.intervalSlow)
            else (s.ok, s.aborted, s.failed, s.slow)
          sb.append(f"  $kind%-13s ${ok / seconds}%8.1f $ok%8d $ab%6d $fl%5d $sl%5d ${pct(lat, 0.5)}%8s ${pct(lat, 0.9)}%8s ${pct(lat, 0.99)}%8s ${pct(lat, 1.0)}%9s\n")
          if interval then
            s.intervalStart = s.latenciesNanos.length
            s.intervalOk = 0; s.intervalAborted = 0; s.intervalFailed = 0; s.intervalSlow = 0
      val oldest = inFlight.values.asScala.map(op => System.nanoTime() - op.start).maxOption.getOrElse(0L)
      sb.append(s"  in-flight=${inFlight.size} oldest=${oldest / 1000000}ms")
      sb.toString

  // ------------------------------------------------------------------------------------------------------------------

  /** A worker's own objects. Only the worker writes them, so the revisions of its last commits are what its next reads
    * must return: anything older is a stale read (`checkFresh`) */
  final case class Owned(index: Int, kv: KeyValueObjectPointer, data: DataObjectPointer):
    @volatile var dataRevision: Option[ObjectRevision] = None
    @volatile var kvRevision: Option[ObjectRevision] = None

  private class Workload(client: AspenClient, pool: StoragePool, args: LoadArgs, tracker: Tracker,
                         owned: Vector[Owned], hot: Vector[DataObjectPointer])(using ec: ExecutionContext):

    private val allData = owned.map(_.data) ++ hot
    private val allKv = owned.map(_.kv)

    private def rnd = ThreadLocalRandom.current()
    private def payload(n: Int): Array[Byte] =
      val a = new Array[Byte](n)
      rnd.nextBytes(a)
      a

    private val staleReads = AtomicLong()

    private def commit(tx: Transaction, op: InFlight, what: String): Future[Unit] =
      op.detail = s"tx=${tx.id} $what"
      tx.commit().map(_ => ())

    /** Commits and records the new revisions of the worker's objects the transaction wrote */
    private def commitOwned(tx: Transaction, op: InFlight, what: String, w: Owned, data: Boolean, kv: Boolean): Future[Unit] =
      commit(tx, op, what).map: _ =>
        if data then w.dataRevision = Some(tx.revision)
        if kv then w.kvRevision = Some(tx.revision)

    /** Logs a read of the worker's own object that misses the worker's own last commit to it */
    private def checkFresh(op: InFlight, what: String, expected: Option[ObjectRevision], got: ObjectRevision): Unit =
      if expected.exists(_ != got) then
        tracker.staleReads.incrementAndGet()
        if staleReads.incrementAndGet() <= 20 then
          logger.warn(s"LOADTEST STALE-READ op=${op.kind} $what: read revision ${got.lastUpdateTxUUID}, but this worker " +
            s"committed ${expected.get.lastUpdateTxUUID}")

    def run(kind: String, w: Owned): Future[Unit] = tracker.track(kind): op =>
      kind match
        case "read-data" =>
          val p = allData(rnd.nextInt(allData.size))
          op.detail = s"object=${p.id}"
          client.read(p).map(_ => ())

        case "read-kv" =>
          val p = allKv(rnd.nextInt(allKv.size))
          op.detail = s"object=${p.id}"
          client.read(p).map(_ => ())

        case "overwrite" =>
          op.detail = s"object=${w.data.id} (reading)"
          client.read(w.data).flatMap: s =>
            checkFresh(op, s"object=${w.data.id}", w.dataRevision, s.revision)
            val tx = client.newTransaction()
            tx.overwrite(w.data, s.revision, payload(args.dataSize))
            commitOwned(tx, op, s"object=${w.data.id}", w, data = true, kv = false)

        case "kv-update" =>
          op.detail = s"object=${w.kv.id} (reading)"
          client.read(w.kv).flatMap: s =>
            checkFresh(op, s"object=${w.kv.id}", w.kvRevision, s.revision)
            val tx = client.newTransaction()
            tx.update(w.kv, Some(s.revision), None, Nil, List(Insert(Key(s"k${rnd.nextInt(32)}"), payload(64))))
            commitOwned(tx, op, s"object=${w.kv.id}", w, data = false, kv = true)

        case "multi" =>
          op.detail = s"objects=${w.data.id},${w.kv.id} (reading)"
          client.read(w.data).zip(client.read(w.kv)).flatMap: (d, k) =>
            checkFresh(op, s"object=${w.data.id}", w.dataRevision, d.revision)
            checkFresh(op, s"object=${w.kv.id}", w.kvRevision, k.revision)
            val tx = client.newTransaction()
            tx.overwrite(w.data, d.revision, payload(args.dataSize))
            tx.update(w.kv, Some(k.revision), None, Nil, List(Insert(Key(s"m${rnd.nextInt(8)}"), payload(64))))
            commitOwned(tx, op, s"objects=${w.data.id},${w.kv.id}", w, data = true, kv = true)

        case "alloc-delete" =>
          op.detail = s"object=${w.kv.id} (reading)"
          client.read(w.kv).flatMap: s =>
            checkFresh(op, s"object=${w.kv.id}", w.kvRevision, s.revision)
            val allocated = s.contents.keys.filter(k => new String(k.bytes).startsWith("a-")).toList
            if allocated.size >= 4 then
              val key = allocated(rnd.nextInt(allocated.size))
              val ptr = DataObjectPointer(s.contents(key).value.bytes)
              op.detail = s"object=${w.kv.id} deleting=${ptr.id} (reading)"
              client.read(ptr).flatMap: d =>
                val tx = client.newTransaction()
                tx.update(w.kv, Some(s.revision), None, List(KeyValueUpdate.KeyRevision(key, s.contents(key).revision)),
                  List(Delete(key)))
                tx.setRefcount(ptr, d.refcount, d.refcount.setCount(0))
                commitOwned(tx, op, s"object=${w.kv.id} deleting=${ptr.id}", w, data = false, kv = true)
            else
              val tx = client.newTransaction()
              given Transaction = tx
              op.detail = s"tx=${tx.id} object=${w.kv.id} (allocating)"
              pool.allocator.allocateDataObject(payload(args.dataSize)).flatMap: ptr =>
                val key = Key(s"a-${UUID.randomUUID()}")
                tx.update(w.kv, Some(s.revision), None, List(KeyValueUpdate.DoesNotExist(key)),
                  List(Insert(key, ptr.toArray)))
                commitOwned(tx, op, s"object=${w.kv.id} allocating=${ptr.id}", w, data = false, kv = true)

        case "hot" =>
          val p = hot(rnd.nextInt(hot.size))
          op.detail = s"object=${p.id} (reading)"
          client.read(p).flatMap: s =>
            val tx = client.newTransaction()
            tx.overwrite(p, s.revision, payload(64))
            commit(tx, op, s"object=${p.id}")

        case "snapshot" =>
          val d = allData(rnd.nextInt(allData.size))
          val k = allKv(rnd.nextInt(allKv.size))
          op.detail = s"objects=${d.id},${k.id}"
          client.readSnapshot(Seq(SnapshotRead.Data(d), SnapshotRead.KeyValue(k))).map(_ => ())

  // ------------------------------------------------------------------------------------------------------------------

  private def setup(client: AspenClient, pool: StoragePool, args: LoadArgs)
                   (using ec: ExecutionContext): (Vector[Owned], Vector[DataObjectPointer]) =
    // Sequential and retried: every one registers its root in the shared object registry, so they collide
    def createOwned(i: Int): Future[Owned] = client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        data <- pool.allocator.allocateDataObject(new Array[Byte](args.dataSize))
        kv <- pool.allocator.allocateKeyValueObject(Map(Key("data") -> Value(data.toArray)))
        _ <- client.prepareRegisterObject(UUID.randomUUID(), kv)
      yield Owned(i, kv, data)

    def createHot(): Future[Vector[DataObjectPointer]] = client.transactUntilSuccessful: tx =>
      given Transaction = tx
      for
        hot <- Future.sequence((0 until args.hotObjects).map(_ => pool.allocator.allocateDataObject(new Array[Byte](64))))
        index <- pool.allocator.allocateKeyValueObject(
                   hot.zipWithIndex.map((p, i) => Key(s"hot$i") -> Value(p.toArray)).toMap)
        _ <- client.prepareRegisterObject(UUID.randomUUID(), index)
      yield hot.toVector

    val owned = (0 until args.concurrency).map(i => Await.result(createOwned(i), 120.seconds)).toVector
    val hot = Await.result(createHot(), 120.seconds)
    (owned, hot)

  def run(args: LoadArgs): Int =
    CommandSupport.configureLogging()
    val mix = if args.mix.isEmpty then DefaultMix else parseMix(args.mix).toOption.get
    val weighted = mix.toVector.filter(_._2 > 0).flatMap((k, w) => Vector.fill(w)(k))
    require(weighted.nonEmpty, "every operation weight is zero")

    val (client, network, _) = ClientSession.createAspenClient(args.session)
    network.startIoThread(client)
    given ec: ExecutionContext = client.clientContext

    val poolId = Await.result(client.getStoragePoolId(args.pool), 60.seconds)
    val pool = Await.result(client.getStoragePool(poolId), 60.seconds)

    val setupStart = System.nanoTime()
    val (owned, hot) = setup(client, pool, args)
    logger.info(s"LOADTEST setup: ${owned.size} workers, ${hot.size} hot objects in pool ${args.pool} " +
      s"(${(System.nanoTime() - setupStart) / 1000000}ms)")

    val tracker = Tracker(args.slowMillis * 1000000, args.hangSeconds.toLong * 1000000000)
    val workload = Workload(client, pool, args, tracker, owned, hot)
    val stopping = AtomicBoolean(false)

    val sched = Executors.newSingleThreadScheduledExecutor(DaemonThreads.factory("load-test-monitor"))
    sched.scheduleAtFixedRate(() => tracker.sweep(), 1, 1, TimeUnit.SECONDS)
    var lastReport = System.nanoTime()
    sched.scheduleAtFixedRate(() =>
      val now = System.nanoTime()
      logger.info(tracker.report("interval", (now - lastReport) / 1e9, interval = true))
      lastReport = now
    , args.reportSeconds, args.reportSeconds, TimeUnit.SECONDS)

    def worker(w: Owned): Future[Unit] =
      if stopping.get then Future.unit
      else
        val kind = weighted(ThreadLocalRandom.current().nextInt(weighted.size))
        workload.run(kind, w).transformWith(_ => worker(w))

    val start = System.nanoTime()
    val done = Future.sequence(owned.map(w => Future.delegate(worker(w))))
    Try(Await.ready(done, args.durationSeconds.seconds))
    stopping.set(true)
    // Let the operations in flight finish, but no longer than an operation may take before it counts as hung
    val drained = Try(Await.ready(done, (args.hangSeconds + 5).seconds)).isSuccess
    val elapsed = (System.nanoTime() - start) / 1e9
    sched.shutdownNow()

    tracker.sweep()
    logger.info(tracker.report(f"final ($elapsed%.0fs)", elapsed, interval = false))
    val failed = tracker.stats.synchronized(tracker.stats.values.map(_.failed).sum)
    val stillRunning = tracker.inFlight.values.asScala.toList.sortBy(_.start)
    stillRunning.foreach: op =>
      logger.error(s"LOADTEST HUNG at exit op=${op.kind} age=${(System.nanoTime() - op.start) / 1000000}ms ${op.detail}")
    logger.info(s"LOADTEST RESULT hung=${tracker.hungSeen.get} still-running=${stillRunning.size} failed=$failed " +
      s"stale-reads=${tracker.staleReads.get}")
    if !drained || stillRunning.nonEmpty || tracker.hungSeen.get > 0 then 2
    else if failed > 0 then 3
    else 0

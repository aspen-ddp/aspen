package io.github.aspen_ddp.aspen.amoebadisk.cmdline

import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.cmdline.CommandLineProgramTests
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.amoebadisk.{DiskAccess, DiskGeometry, DiskInfo, DiskSettings, WriteCache}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.TcmuEvent
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.sys.{Linux, SysError}

import java.util.UUID
import scala.collection.mutable
import scala.concurrent.Future

class MainSuite extends CommandLineProgramTests:

  programTests(Main)

  test("the commands are serve, create, list, grow, delete, set-write-cache and set-access"):
    Main.Commands.map(_.name) shouldBe List("serve", "create", "list", "grow", "delete", "set-write-cache",
      "set-access")

  test("formatDiskInfo renders one line for a disk"):
    val id = UUID.fromString("3f1ca5f7-74be-405d-aa48-739fc23651a4")
    val pool = PoolId(new UUID(2, 0))
    val info = DiskInfo("disk1", id,
      new KeyValueObjectPointer(ObjectId(new UUID(1, 1)), pool, new Array[Byte](40)),
      new DataObjectPointer(ObjectId(new UUID(1, 2)), pool, new Array[Byte](40)),
      DiskGeometry(107374182400L, 4096, 65536),
      PoolObjectAllocatorId(pool),
      DiskSettings())
    Main.formatDiskInfo(info) shouldBe s"disk1  100.0 GiB  block 4096  object 65536  write-through  single  $id"
    Main.formatDiskInfo(info.copy(settings = DiskSettings(WriteCache.WriteBack, DiskAccess.Single))) should
      include ("write-back  single")

  test("create requires --group and no longer takes --pool"):
    val group = parseClientCommand(Main, "create", "d", "1G", "--group", "g").getOrElse(fail("--group did not parse"))
    group.diskName shouldBe "d"
    group.diskSize shouldBe 1073741824L
    group.diskGroupName shouldBe "g"
    parseClientCommand(Main, "create", "d", "1G", "--pool", "p") shouldBe None
    parseClientCommand(Main, "create", "d", "1G", "--pool", "p", "--group", "g") shouldBe None
    parseClientCommand(Main, "create", "d", "1G") shouldBe None

  test("create takes --write-cache and --access, defaulting to write-through and single"):
    val dflt = parseClientCommand(Main, "create", "d", "1G", "--group", "g").getOrElse(fail("create did not parse"))
    dflt.writeCache shouldBe WriteCache.WriteThrough
    dflt.access shouldBe DiskAccess.Single
    val both = parseClientCommand(Main, "create", "d", "1G", "--group", "g", "--write-cache", "write-back",
      "--access", "single").getOrElse(fail("create did not parse"))
    both.writeCache shouldBe WriteCache.WriteBack
    both.access shouldBe DiskAccess.Single
    parseClientCommand(Main, "create", "d", "1G", "--group", "g", "--access", "alua")
      .getOrElse(fail("create did not parse")).access shouldBe DiskAccess.Alua
    parseClientCommand(Main, "create", "d", "1G", "--group", "g", "--write-cache", "fast") shouldBe None
    parseClientCommand(Main, "create", "d", "1G", "--group", "g", "--access", "many") shouldBe None

  test("create rejects an alua write-back disk while parsing"):
    parseClientCommand(Main, "create", "d", "1G", "--group", "g", "--write-cache", "write-back",
      "--access", "alua") shouldBe None

  test("set-write-cache and set-access take a disk and a value"):
    val wc = parseClientCommand(Main, "set-write-cache", "d", "write-back").getOrElse(fail("did not parse"))
    wc.mode shouldBe "set-write-cache"
    wc.diskName shouldBe "d"
    wc.writeCache shouldBe WriteCache.WriteBack
    val ac = parseClientCommand(Main, "set-access", "d", "alua").getOrElse(fail("did not parse"))
    ac.diskName shouldBe "d"
    ac.access shouldBe DiskAccess.Alua
    parseClientCommand(Main, "set-write-cache", "d", "alua") shouldBe None
    parseClientCommand(Main, "set-access", "d", "write-back") shouldBe None
    parseClientCommand(Main, "set-access", "d") shouldBe None

  test("serve parses --network-cache-dir and no longer takes --socket"):
    val parsed = parseClientCommand(Main, "serve", "--network-cache-dir", "/tmp/nc")
      .getOrElse(fail("serve did not parse"))
    parsed.mode shouldBe "serve"
    parsed.client.networkCacheDir shouldBe Some(os.Path("/tmp/nc"))
    parseClientCommand(Main, "serve").getOrElse(fail("serve did not parse")).client.networkCacheDir shouldBe None
    parseClientCommand(Main, "serve", "--socket", "/tmp/x/v.sock") shouldBe None

  test("serve is described as serving the kernel's TCMU target"):
    Main.Commands.find(_.name == "serve").map(_.description) shouldBe
      Some("Serves virtual disks to the Linux kernel's TCMU target (requires root)")

  //--- serve netlink loop ------------------------------------------------------------------

  private val added = TcmuEvent.Added("aspen/d", 3, 7)
  private val removed = TcmuEvent.Removed("aspen/d", 3, 8)

  /** Runs the loop on this thread over `steps`; it ends when they run out (an InterruptedException is fatal). */
  private def runLoop(steps: List[() => List[Either[String, TcmuEvent]]],
                      onEvent: TcmuEvent => Future[Int] = _ => Future.successful(0),
                      reply: (TcmuEvent, Int) => Unit = (_, _) => (),
                      log: scribe.Logger = scribe.Logger.root): List[Long] =
    val remaining = mutable.Queue.from(steps)
    val pauses = mutable.ListBuffer[Long]()
    val receive = () =>
      if remaining.isEmpty then throw InterruptedException("done") else remaining.dequeue()()
    // parasitic: each reply is sent on the thread that completes the event's Future
    an[InterruptedException] should be thrownBy
      Main.tcmuEventLoop(receive, onEvent, reply, ms => pauses += ms, log)(using scala.concurrent.ExecutionContext.parasitic)
    pauses.toList

  test("tcmuEventLoop replies to each event with its onEvent status and drops parse failures"):
    val replies = java.util.concurrent.ConcurrentLinkedQueue[(TcmuEvent, Int)]()
    val slow = scala.concurrent.Promise[Int]()
    runLoop(List(() => List(Left("garbled"), Right(added)), () => List(Right(removed))),
      onEvent = {
        case `added` => slow.future
        case _ => Future.successful(-2)
      },
      reply = (e, s) => replies.add((e, s)))
    // The slow add does not hold up the remove
    replies.toArray.toList shouldBe List((removed, -2))
    slow.success(0)
    replies.toArray.toList shouldBe List((removed, -2), (added, 0))

  test("tcmuEventLoop replies -EIO when onEvent fails or throws"):
    val replies = java.util.concurrent.ConcurrentLinkedQueue[(TcmuEvent, Int)]()
    runLoop(List(() => List(Right(added), Right(removed))),
      onEvent = {
        case `added` => Future.failed(RuntimeException("boom"))
        case _ => throw RuntimeException("thrown")
      },
      reply = (e, s) => replies.add((e, s)))
    replies.toArray.toList shouldBe List((added, -Linux.EIO), (removed, -Linux.EIO))

  test("tcmuEventLoop keeps going when a reply fails"):
    val replies = java.util.concurrent.ConcurrentLinkedQueue[TcmuEvent]()
    runLoop(List(() => List(Right(added)), () => List(Right(removed))),
      reply = (e, _) =>
        replies.add(e)
        if e == added then throw SysError("send", Linux.EIO, "I/O error"))
    replies.toArray.toList shouldBe List(added, removed)

  test("tcmuEventLoop logs the first receive failure of a run, every 100th, and the recovery"):
    val lines = java.util.concurrent.ConcurrentLinkedQueue[(scribe.Level, String)]()
    // Its own orphan logger: replacing the root logger would race other suites doing the same
    val log = scribe.Logger().orphan().withHandler(minimumLevel = Some(scribe.Level.Info), writer =
      new scribe.writer.Writer:
        def write(r: scribe.LogRecord, output: scribe.output.LogOutput, format: scribe.output.format.OutputFormat): Unit =
          lines.add((r.level, output.plainText)): Unit
    )
    val failing = () => throw SysError("recv", 105, "No buffer space available")
    val ok = () => List.empty[Either[String, TcmuEvent]]
    runLoop(List.fill(250)(failing) ++ List(ok, failing), log = log)
    val got = lines.toArray(Array.empty[(scribe.Level, String)]).toList
    got.map(_._1) shouldBe List(scribe.Level.Error, scribe.Level.Error, scribe.Level.Error, scribe.Level.Warn,
      scribe.Level.Error)
    got(1)._2 should include ("100 consecutive")
    got(3)._2 should include ("250")

  test("tcmuEventLoop backs off on receive failures, doubling to 1 s, and resets after a success"):
    val failing = () => throw SysError("recv", 105, "No buffer space available")
    val ok = () => List.empty[Either[String, TcmuEvent]]
    runLoop(List.fill(12)(failing) ++ List(ok, failing, failing)) shouldBe
      List(1L, 2L, 4L, 8L, 16L, 32L, 64L, 128L, 256L, 512L, 1000L, 1000L, 1L, 2L)

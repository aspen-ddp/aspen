package io.github.aspen_ddp.aspen.amoebadisk.cmdline

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocator}
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, Command, CommandLineProgram, GroupNotFound}
import io.github.aspen_ddp.aspen.cmdline.ClientSession.createAspenClient
import io.github.aspen_ddp.aspen.cmdline.CommandSupport.{awaitAndReport, configureLogging, formatBytes, parseByteSize}
import io.github.aspen_ddp.aspen.amoebadisk.{AmoebaDiskError, DiskAccess, DiskCatalog, DiskHandle, DiskInfo, DiskSettings,
  WriteCache}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.{LinuxTcmuKernel, TcmuEvent, TcmuNetlink, TcmuService}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.dbus.{HandlerLogic, TcmuDbusService}
import io.github.aspen_ddp.aspen.amoebadisk.tcmu.sys.{Libc, Linux}
import scopt.OptionDef

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.{Duration, HOURS}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Success}
import scala.util.control.NonFatal

/** The `amoeba-disk` command line program */
object Main extends CommandLineProgram[AmoebaDiskArgs]("amoeba-disk"):

  def emptyArgs: AmoebaDiskArgs = AmoebaDiskArgs()

  private def serveArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      networkCacheDirOption(p,
        "Directory in which to cache network lookups across restarts. It must not be shared by two processes")
    )

  private def sizeArg(p: ArgParser, name: String, text: String): OptionDef[?, AmoebaDiskArgs] =
    import p.*
    arg[String](name).text(text).
      validate(x => parseByteSize(x).fold(failure, _ => success)).
      action((x, c) => c.copy(diskSize = parseByteSize(x).getOrElse(0L)))

  private def diskNameArg(p: ArgParser, text: String): OptionDef[?, AmoebaDiskArgs] =
    import p.*
    arg[String]("<disk-name>").text(text).
      action((x, c) => c.copy(diskName = x)).
      validate(x => if x.nonEmpty then success else failure("Disk name must not be empty"))

  private def createArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the new virtual disk"),
      sizeArg(p, "<size>", "Disk size in bytes, with an optional K, M, G or T binary suffix"),
      opt[String]("group").required().valueName("<group-name>").
        text("Allocation group to allocate the disk's objects in; it must have a maximum slice size").
        action((x, c) => c.copy(diskGroupName = x)),
      opt[Int]("block-size").text("Logical block size, 512 or 4096 (default 4096)").
        validate(x => if x == 512 || x == 4096 then success else failure("Block size must be 512 or 4096")).
        action((x, c) => c.copy(diskBlockSize = x)),
      writeCacheOpt(p),
      accessOpt(p),
      checkConfig(c => DiskSettings(c.writeCache, c.access).invalid.fold(success)(failure)),
    )

  private val writeCacheLabels = WriteCache.values.map(_.label).mkString(", ")
  private val accessLabels = DiskAccess.values.map(_.label).mkString(", ")

  private def oneOf(parsed: Option[?], what: String, labels: String): Either[String, Unit] =
    if parsed.isDefined then Right(()) else Left(s"$what must be one of: $labels")

  private def writeCacheOpt(p: ArgParser): OptionDef[?, AmoebaDiskArgs] =
    import p.*
    opt[String]("write-cache").valueName("<mode>").
      text(s"When a write completes: $writeCacheLabels (default write-through)").
      validate(x => oneOf(WriteCache.parse(x), "Write cache", writeCacheLabels)).
      action((x, c) => c.copy(writeCache = WriteCache.parse(x).get))

  private def accessOpt(p: ArgParser): OptionDef[?, AmoebaDiskArgs] =
    import p.*
    opt[String]("access").valueName("<mode>").
      text(s"How hosts share the disk: $accessLabels (default single)").
      validate(x => oneOf(DiskAccess.parse(x), "Access", accessLabels)).
      action((x, c) => c.copy(access = DiskAccess.parse(x).get))

  private def setWriteCacheArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk"),
      arg[String]("<mode>").text(s"One of: $writeCacheLabels").
        validate(x => oneOf(WriteCache.parse(x), "Write cache", writeCacheLabels)).
        action((x, c) => c.copy(writeCache = WriteCache.parse(x).get)),
    )

  private def setAccessArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk"),
      arg[String]("<mode>").text(s"One of: $accessLabels").
        validate(x => oneOf(DiskAccess.parse(x), "Access", accessLabels)).
        action((x, c) => c.copy(access = DiskAccess.parse(x).get)),
    )

  private def growArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk to grow"),
      sizeArg(p, "<new-size>", "New disk size in bytes, with an optional K, M, G or T binary suffix"),
    )

  private def deleteArgs(p: ArgParser): List[OptionDef[?, AmoebaDiskArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk to delete"),
    )

  val Commands: List[Command[AmoebaDiskArgs]] = List(
    Command("serve", "Serves virtual disks to the Linux kernel's TCMU target (requires root)", serveArgs,
      c => run_amoeba_disk_server(c.session, c.client.networkCacheDir)),
    Command("create", "Creates a new virtual disk", createArgs,
      c => create_disk(c.session, c.diskName, c.diskGroupName, c.diskSize, c.diskBlockSize,
        DiskSettings(c.writeCache, c.access))),
    Command("list", "Lists all virtual disks", configOnlyArgs,
      c => list_disks(c.session)),
    Command("grow", "Grows a virtual disk", growArgs,
      c => grow_disk(c.session, c.diskName, c.diskSize)),
    Command("delete", "Deletes a virtual disk and all of its data", deleteArgs,
      c => delete_disk(c.session, c.diskName)),
    Command("set-write-cache", "Sets when a virtual disk's writes complete: write-through or write-back",
      setWriteCacheArgs, c => set_write_cache(c.session, c.diskName, c.writeCache)),
    Command("set-access", "Sets whether a virtual disk is served by one host or several: single or alua",
      setAccessArgs, c => set_access(c.session, c.diskName, c.access)),
  )

  /** Translates the known disk failures into messages; None for anything else */
  private def diskErrorMessage(cause: Throwable): Option[String] = cause match
    case AmoebaDiskError.DiskAlreadyExists(n) => Some(s"a disk named '$n' already exists")
    case AmoebaDiskError.DiskNotFound(n) => Some(s"disk '$n' not found")
    case AmoebaDiskError.InvalidGeometry(reason) => Some(reason)
    case AmoebaDiskError.InvalidRequest(reason) => Some(reason)
    case _ => None

  /** Allocates the disk's objects, block map included, in the named allocation group */
  def create_disk(session: ClientSession,
                  diskName: String,
                  groupName: String,
                  size: Long,
                  blockSize: Int,
                  settings: DiskSettings = DiskSettings()): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val allocator: Future[ObjectAllocator] =
      client.getAllocationGroupId(groupName).recoverWith:
        case _: NoSuchElementException => Future.failed(GroupNotFound(groupName))
      .flatMap(groupId => client.getAllocator(GroupObjectAllocatorId(groupId)))

    val f = for
      alloc <- allocator
      info <- DiskCatalog.create(client, diskName, alloc, size, blockSize, settings)
    yield info

    awaitAndReport(f):
      case Success(info) => println(s"Created disk ${formatDiskInfo(info)}")
      case Failure(e: GroupNotFound) => println(s"Error: allocation group '${e.name}' not found")
      case Failure(err) =>
        println(s"Error: ${diskErrorMessage(err).getOrElse(s"creating disk failed: ${err.getMessage}")}")

  def list_disks(session: ClientSession): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    awaitAndReport(DiskCatalog.list(client)):
      case Success(disks) =>
        if disks.isEmpty then println("No Disks found")
        else disks.foreach(d => println(formatDiskInfo(d)))
      case Failure(err) => println(s"Error listing disks: ${err.getMessage}")

  def grow_disk(session: ClientSession, diskName: String, newSize: Long): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    awaitAndReport(DiskCatalog.grow(client, diskName, newSize)):
      case Success(info) => println(s"Grew disk ${formatDiskInfo(info)}")
      case Failure(err) =>
        println(s"Error: ${diskErrorMessage(err).getOrElse(s"growing disk failed: ${err.getMessage}")}")

  private val TakesEffect = "Takes effect once each server of this disk is restarted, or its backstore re-added. " +
    "Then log in again or rescan on the initiator."

  def set_write_cache(session: ClientSession, diskName: String, mode: WriteCache): Int =
    change_settings(session, diskName, _.copy(writeCache = mode), Nil)

  def set_access(session: ClientSession, diskName: String, mode: DiskAccess): Int =
    val advice = mode match
      case DiskAccess.Alua =>
        "Restart the server already serving this disk before adding it on a second host: until then it may " +
          "acknowledge writes from memory."
      case DiskAccess.Single =>
        "Stop every other host's server of this disk first: one still in alua mode can take the disk back."
    change_settings(session, diskName, _.copy(access = mode), List(advice))

  private def change_settings(session: ClientSession, diskName: String, change: DiskSettings => DiskSettings,
                              advice: List[String]): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    awaitAndReport(DiskCatalog.changeSettings(client, diskName, change)):
      case Success(info) =>
        println(s"Changed disk ${formatDiskInfo(info)}")
        (TakesEffect :: advice).foreach(println)
      case Failure(err) =>
        println(s"Error: ${diskErrorMessage(err).getOrElse(s"changing disk settings failed: ${err.getMessage}")}")

  def delete_disk(session: ClientSession, diskName: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    // Deleting walks every block of the disk, which can take far longer than the other commands
    awaitAndReport(DiskCatalog.delete(client, diskName), Duration(1, HOURS)):
      case Success(_) => println(s"Deleted disk '$diskName'")
      case Failure(err) =>
        println(s"Error: ${diskErrorMessage(err).getOrElse(s"deleting disk failed: ${err.getMessage}")}")

  def run_amoeba_disk_server(session: ClientSession, onetworkCacheDir: Option[os.Path] = None): Int = {
    if Libc.geteuid() != 0 then
      println("Error: amoeba-disk serve must run as root")
      return 1

    configureLogging()

    def report(err: Throwable): Int =
      println(s"Error: ${Option(err.getMessage).getOrElse(err.toString)}")
      1

    val (client, network, radicle) = createAspenClient(session, onetworkCacheDir)

    network.startIoThread(client)

    val netlink =
      try TcmuNetlink.open()
      catch case NonFatal(err) => return report(err)

    // Held for the life of the process; the connection keeps the exported objects alive
    val dbus =
      try TcmuDbusService.start(HandlerLogic(HandlerLogic.diskExistsIn(client)))
      catch
        case NonFatal(err) =>
          try netlink.close() catch case NonFatal(_) => ()
          return report(err)

    val service = TcmuService(LinuxTcmuKernel(), DiskHandle.open(client, _))

    // startupScan logs each device it could not serve
    Await.ready(service.startupScan(), Duration.Inf).value.foreach:
      case Failure(err) => scribe.error(s"tcmu: startup scan failed: $err")
      case Success(_) => ()
    val served = service.devices.toList.sortBy(_._1).map((minor, disk) => s"uio$minor (disk $disk)")
    scribe.info(s"tcmu: startup scan done; serving ${served.size} existing device(s): ${served.mkString(", ")}")

    Thread.ofPlatform().name("tcmu-netlink").daemon(true).start: () =>
      try tcmuEventLoop(() => netlink.receive(), service.onEvent, netlink.reply)
      catch
        case t: Throwable =>
          scribe.error(s"tcmu: the netlink thread died; device add, remove and reconfig are no longer served: $t")
          throw t

    println("Serving virtual disks through TCMU")

    // Runs indefinitely: blocking the main thread keeps the process alive.
    Thread.currentThread.join()

    0 // unreachable
  }

  /** The `amoeba-disk serve` netlink loop: never returns, except by a fatal exception from one of its arguments.
    *
    * Each event is handed to `onEvent` and its status is replied when the Future completes, so a slow add does not
    * hold up other events. A failed `onEvent` replies `-EIO`. A `receive` failure (e.g. ENOBUFS when the kernel's
    * multicast queue overflowed) is retried after `pause`ing 1 ms, doubling to 1 s while it keeps failing. The first
    * failure of a run and every 100th after it are logged, and so is the recovery.
    */
  private[cmdline] def tcmuEventLoop(receive: () => List[Either[String, TcmuEvent]],
                                     onEvent: TcmuEvent => Future[Int],
                                     reply: (TcmuEvent, Int) => Unit,
                                     pause: Long => Unit = Thread.sleep,
                                     log: scribe.Logger = scribe.Logger.root)(using ExecutionContext): Nothing =
    def send(event: TcmuEvent, status: Int): Unit =
      try reply(event, status)
      catch case NonFatal(e) => log.error(s"tcmu: replying $status to $event failed: $e")

    var backoffMs = 0L
    var failures = 0L
    while true do
      val received =
        try Some(receive())
        catch
          case NonFatal(e) =>
            failures += 1
            backoffMs = if backoffMs == 0 then 1 else (backoffMs * 2).min(1000)
            if failures == 1 then
              log.error(s"tcmu: netlink receive failed (retrying with backoff): $e")
            else if failures % 100 == 0 then
              log.error(s"tcmu: netlink receive still failing after $failures consecutive failures: $e")
            pause(backoffMs)
            None
      received.foreach: messages =>
        if failures > 0 then
          log.warn(s"tcmu: netlink receive recovered after $failures failure(s)")
        backoffMs = 0
        failures = 0
        messages.foreach:
          case Left(reason) => log.warn(s"tcmu: dropped an unparseable netlink message: $reason")
          case Right(event) =>
            val status =
              try onEvent(event)
              catch case NonFatal(e) => Future.failed(e)
            status.onComplete:
              case Success(s) => send(event, s)
              case Failure(e) =>
                log.error(s"tcmu: $event failed: $e")
                send(event, -Linux.EIO)
    throw IllegalStateException("unreachable")

  /** One line describing a disk */
  private[cmdline] def formatDiskInfo(d: DiskInfo): String =
    val g = d.geometry
    s"${d.name}  ${formatBytes(g.size)}  block ${g.logicalBlockSize}  object ${g.blockObjectSize}  " +
      s"${d.settings.writeCache.label}  ${d.settings.access.label}  ${d.diskId}"

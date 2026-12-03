package org.aspen_ddp.aspen.cmdline

import org.aspen_ddp.aspen.AspenError
import org.aspen_ddp.aspen.amoebafs.FileSystem
import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleFileSystem
import org.aspen_ddp.aspen.amoebafs.nfs.{AmoebaNFS, AmoebaNFSOperationExecutor}
import org.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import org.aspen_ddp.aspen.client.internal.SimpleAspenClient
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.client.tkvl.KeyValueListNode
import org.aspen_ddp.aspen.client.*
import org.aspen_ddp.aspen.common.eventlog.{Event, EventLogEntry, EventLogReader}
import org.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import org.aspen_ddp.aspen.common.metadata.*
import org.aspen_ddp.aspen.common.config.{BootstrapConfig, ClientConfig}
import org.aspen_ddp.aspen.common.rebalancing.{RebalancingDurableService, StartResult, TransferStarter}
import io.netty.handler.codec.quic.Quic
import org.aspen_ddp.aspen.common.network.implementations.quic.{QuicConfig, QuicNet, TlsCredentials}
import org.aspen_ddp.aspen.common.network.*
import org.aspen_ddp.aspen.common.network.tls.{CertificateAuthority, Pem, SecretFile}
import org.aspen_ddp.aspen.common.objects.*
import org.aspen_ddp.aspen.common.pool.PoolId
import org.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import org.aspen_ddp.aspen.common.store.StoreId
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import org.aspen_ddp.aspen.common.transaction.KeyValueUpdate.DoesNotExist
import org.aspen_ddp.aspen.common.util.{BackgroundTaskManager, DaemonThreads, YamlFormat, atomicWrite}
import org.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp, Radicle}
import org.aspen_ddp.aspen.server.crl.{AdmissionTier, CrashRecoveryLog, CrashRecoveryLogFactory}
import org.aspen_ddp.aspen.server.crl.simple.SimpleCRL
import org.aspen_ddp.aspen.server.store.Bootstrap
import org.aspen_ddp.aspen.server.DeviceMarkers
import org.aspen_ddp.aspen.server.host.{CopyLayout, DeviceIo, HealthProbe, StoreThreadPool}
import org.aspen_ddp.aspen.vdisk.{DiskCatalog, DiskHandle, DiskInfo, VDiskError}
import org.aspen_ddp.aspen.vdisk.tcmu.{LinuxTcmuKernel, TcmuEvent, TcmuNetlink, TcmuService}
import org.aspen_ddp.aspen.vdisk.tcmu.dbus.{HandlerLogic, TcmuDbusService}
import org.aspen_ddp.aspen.vdisk.tcmu.sys.{Libc, Linux}
import org.aspen_ddp.aspen.server.store.backend.{Backend, BackendConfig, DefaultBackendOpener, FsifConfig, RocksDBConfig, StoreCreation}
import org.aspen_ddp.aspen.server.store.backend.rocksdb.RocksDBBackend
import org.aspen_ddp.aspen.server.store.cache.{HostObjectCache, ObjectCache}
import org.aspen_ddp.aspen.server.transaction.SimpleTransactionDriver
import org.aspen_ddp.aspen.server.transfer.StoreTransferManager
import org.aspen_ddp.aspen.server.*
import org.dcache.nfs.ExportFile
import org.dcache.nfs.v4.xdr.nfs4_prot
import org.dcache.nfs.v4.NFSServerV41
import org.dcache.oncrpc4j.rpc.{OncRpcProgram, OncRpcSvcBuilder}
import org.yaml.snakeyaml.error.YAMLException
import scopt.OptionDef
import scribe.Logging
import scribe.format.{FormatterInterpolator, classNameSimple, dateFull, line, mdc, messages, methodName}

import java.io.StringReader
import java.nio.charset.StandardCharsets
import java.nio.file.FileAlreadyExistsException
import java.nio.{ByteBuffer, ByteOrder}
import java.util.UUID
import java.util.concurrent.{Executors, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.{DAYS, Duration, FiniteDuration, HOURS, MILLISECONDS, MINUTES, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal
import scala.language.implicitConversions


object Main {

  // Default listening ports for a newly created host. Shared by every subcommand that
  // creates one so the ports a host is given do not depend on which command created it.
  val DefaultDataPort: Int = 4750
  val DefaultHttpPort: Int = 4751
  val DefaultStoreTransferPort: Int = 4752

  // How often a running host rescans for storage devices it has not yet loaded. run_host()
  // gives this to the Host it creates, and create-storage-device quotes it when telling the
  // user how long an un-notified host may take to pick up a new device, so the two cannot
  // drift.
  val CheckStorageDevicesPeriod: Duration = Duration(1, HOURS)
  /** How many NFS operations the amoebafs server runs at once. Each blocks its thread for its whole Aspen I/O, so the
    * library's default of two per CPU would let a few slow ones hold up the rest, lease renewals included. */
  val NfsWorkerThreads: Int = 256

  /** How long transfer-store waits for the hosts' online state before giving up on the safety check. */
  val LivenessTimeout: Duration = Duration(10, SECONDS)

  // How long a terminating command waits for outbound messages to leave the network plugin, and
  // how long the plugin's transport is then given to put them on the wire before the process
  // exits. Both apply whichever NetworkPlugin --network selected.
  val NotificationDrainTimeout: Duration = Duration(5, SECONDS)
  val NotificationSendLinger: Duration = Duration(1, SECONDS)

  // event-log waits this much past the read's own timeout, which fails the read first (with a message, not a trace)
  val EventLogAwaitMargin: FiniteDuration = FiniteDuration(10, SECONDS)

  // Set by createNetwork so main can drain outbound messages before System.exit. Plain rather
  // than volatile because it is thread-confined: every command builds its network by a direct
  // call on the main thread, and main reads it back on that same thread. A command that built
  // one from a callback would need this made volatile, or the drain would see None and skip.
  private var onetwork: Option[NetworkPlugin] = None

  case class Args(mode:String="",
                  hostDirectory:os.Path=null,
                  clientConfigFile:os.Path=null,
                  bootstrapHost:Option[ClientConfig.BootstrapEndpoint]=None,
                  hostName:String="",
                  storeName:String="",
                  force:Boolean=false,
                  deviceId:String="",
                  deviceName:String="",
                  address:String="",
                  host:String="",
                  port:Int=0,
                  dataPort:Int=DefaultDataPort,
                  httpPort:Int=DefaultHttpPort,
                  storeTransferPort:Int=DefaultStoreTransferPort,
                  newPoolName: String="",
                  idaType: String="",
                  width:Int=0,
                  readThreshold:Int=0,
                  writeThreshold:Int=0,
                  cellSize:Int=RandomAccessReedSolomon.DefaultCellSize,
                  deviceSetName:String="",
                  maximumStoreSize:Long=0L,
                  maxSliceSize:Option[Int]=None,
                  backend:String="rocksdb",
                  maxObjectSize:Option[Int]=None,
                  segmentCount:Option[Int]=None,
                  allowAnyIda:Boolean=false,
                  newGroupMetadata:Boolean=false,
                  metadataGroup:Option[String]=None,
                  setId:String="",
                  newSetName:String="",
                  newSetLevel:Int=0,
                  parentSetName:String="",
                  newGroupName:String="",
                  poolName:String="",
                  srcGroupName:String="",
                  newGroupLevel:Int=0,
                  entityRef:String="",
                  fsName:String="",
                  diskName:String="",
                  diskSize:Long=0L,
                  diskBlockSize:Int=4096,
                  diskGroupName:String="",
                  rebalancePeriod:Option[String]=None,
                  rebalancePeriodUnit:Option[String]=None,
                  eventSince:Option[HLCTimestamp]=None,
                  eventUntil:Option[HLCTimestamp]=None,
                  eventType:Option[UUID]=None,
                  eventLimit:Option[Int]=None,
                  eventTimeout:FiniteDuration=EventLogReader.DefaultReadTimeout,
                  observerFactory:String="",
                  observerConfigFile:Option[os.Path]=None,
                  networkCacheDir:Option[os.Path]=None,
                  exportsFile:Option[os.Path]=None,
                  loadJars:Option[String]=None,
                  storeThreads:Option[Int]=None,
                  deviceIoThreads:Int=DeviceIo.Config().dataThreads,
                  deviceReadBound:Int=DeviceIo.Config().readBound,
                  deviceProbeInterval:Int=HealthProbe.Config().interval.toSeconds.toInt,
                  deviceHangThreshold:Int=HealthProbe.Config().hangThreshold.toSeconds.toInt,
                  outputClientConfig:Option[os.Path]=None)

  class ConfigError(msg: String) extends AspenError(msg)

  /** The `host` command's device I/O configuration, from its `--device-*` flags */
  def deviceIoConfig(cfg: Args): DeviceIo.Config =
    DeviceIo.Config(dataThreads = cfg.deviceIoThreads, readBound = cfg.deviceReadBound,
      probe = HealthProbe.Config(interval = Duration(cfg.deviceProbeInterval, SECONDS),
        hangThreshold = Duration(cfg.deviceHangThreshold, SECONDS)))

  private case class GroupNotFound(name: String) extends Exception(s"allocation group '$name' not found")

  private case class HostNotFound(hostname: String)
    extends Exception(s"host '$hostname' not found")

  private case class EntityNotFound(kind: String, ref: String)
    extends Exception(s"$kind '$ref' not found")

  class NetworkBridge extends MessageHandler with Logging {
    var oclient: Option[AspenClient] = None
    var ohost: Option[Host] = None

    def onClientResponseReceived(msg: ClientResponse): Unit =
      //logger.trace(s"**** Recieved ClientResponse: $msg. $oclient")
      oclient.foreach(_.receiveClientResponse(msg))
    def onClientRequestReceived(msg: ClientRequest): Unit =
      ohost.foreach(_.receiveClientRequest(msg))
    def onTransactionMessageReceived(msg: TxMessage): Unit =
      ohost.foreach(_.receiveTransactionMessage(msg))
    def onHostMessageReceived(msg: HostMessage): Unit =
      ohost.foreach(_.receiveHostMessage(msg))
  }

  /** One line per record, the same on the terminal and in a log file. */
  val logFormat: scribe.format.Formatter = formatter"$dateFull $classNameSimple.$methodName:$line $messages$mdc"

  /** Logs to the terminal and, when `logFile` is given, also appends to that file. */
  def configureLogging(logFile: Option[os.Path] = None): Unit =
    val terminal = scribe.Logger.root
      .clearHandlers()
      .withHandler(formatter = logFormat, minimumLevel = Some(scribe.Level.Trace))
    logFile.fold(terminal)(f => terminal.withHandler(formatter = logFormat, writer = LogFileWriter(f),
        minimumLevel = Some(scribe.Level.Trace)))
      .replace()

  /** Appends each record's plain text (no terminal colors) to `file`, creating it and its directory if needed.
   *  Every record is flushed: a crash-only host is stopped with kill -9, which would lose anything buffered.
   */
  final class LogFileWriter(file: os.Path) extends scribe.writer.Writer:
    os.makeDir.all(file / os.up)
    private val out = java.io.PrintWriter(java.io.OutputStreamWriter(
      java.io.FileOutputStream(file.toIO, true), java.nio.charset.StandardCharsets.UTF_8))

    def write(record: scribe.LogRecord, output: scribe.output.LogOutput,
              outputFormat: scribe.output.format.OutputFormat): Unit = synchronized:
      out.println(output.plainText)
      out.flush()

    override def dispose(): Unit = synchronized(out.close())

  /** Logs an exception that would otherwise reach only stderr, and so not the host log. */
  def logUncaughtExceptions(log: scribe.Logger): Thread.UncaughtExceptionHandler =
    (thread, err) => log.error(s"Uncaught exception on thread ${thread.getName}", err)

  /** Awaits `f` and then runs `report` on the calling thread.
   *
   * Reporting on this thread rather than in an onComplete callback matters because all of
   * Aspen's worker threads are daemon threads: as soon as a command returns, the process
   * exits and anything still queued on the client's ExecutionContext is lost.
   *
   * Returns the process exit code: 0 if the future succeeded, 1 if it failed.
   */
  private def awaitAndReport[T](f: Future[T], timeout: Duration = Duration(30, SECONDS))
                               (report: Try[T] => Unit): Int =
    val result = Await.ready(f, timeout).value.get
    report(result)
    if result.isSuccess then 0 else 1

  /** Gives outbound messages a chance to leave the process before it exits.
   *
   *  CheckStorageDevice nudges are why this exists: a command that sends one and then exits
   *  would otherwise abandon it, costing the receiving host up to CheckStorageDevicesPeriod.
   *  Commands that sent nothing pass through without waiting, and bootstrap -- which builds no
   *  network at all -- skips it entirely.
   *
   *  Never affects the exit code. A timeout means messages may still be held, which is a
   *  latency report rather than a command failure: the receiving host's periodic check remains
   *  the correctness guarantee.
   *
   *  run_host() blocks in joinIoThread and run_amoebafs() in Thread.currentThread.join(); neither
   *  reaches here.
   */
  private def drainAndShutdown(): Unit =
    onetwork.foreach: net =>
      // Nothing here may change the exit code, and the network plugin's shutdown() may race
      // its own IO threads' use of the connections it closes, so swallow whatever comes back:
      // the command's result is already decided and the process is on its way out.
      try
        if !net.awaitPendingMessagesSent(NotificationDrainTimeout) then
          println("Could not confirm all notifications left this process. Affected hosts will " +
                  s"act on their next periodic check, within $CheckStorageDevicesPeriod.")
        net.shutdown(NotificationSendLinger)
      catch
        case _: Throwable => ()

  /** Maps a command failure the CLI reports as a one-line message onto that message.
   *
   *  Deliberately partial, and deliberately not NonFatal: anything outside this set is a bug,
   *  and a bug should reach the user as a stack trace rather than as a tidy sentence. What is
   *  in the set is the set of ways a user can get it wrong -- a config that does not parse, a
   *  config that parses but does not validate, an argument naming something that is not there,
   *  a storage system that does not answer, a client config whose cached bootstrap hosts are
   *  all unreachable or belong to another system.
   *
   *  YAMLException is the SnakeYAML side of a bad config: ScannerException for a tab indent,
   *  ParserException for an unclosed flow sequence, ComposerException for an undefined alias.
   *  None of them is a FormatError, which covers only Aspen's own validation, so without this
   *  clause a truncated config unwinds out of main and skips both drainAndShutdown and the
   *  explicit exit.
   *
   *  Extracted from main's catch so the mapping is reachable from a test; main itself is not.
   */
  private[cmdline] def commandErrorMessage: PartialFunction[Throwable, String] =
    case e: YamlFormat.FormatError   => s"Error loading config file: $e"
    case e: YAMLException            => s"Error parsing config file: $e"
    case e: ConfigError              => s"Error: ${e.getMessage}"
    case e: UserJarLoader.LoadError  => s"Error: ${e.getMessage}"
    case _: TimeoutException         => "Error: operation timed out waiting for the storage system to respond"
    case e: IllegalArgumentException => s"Error: ${e.getMessage}"
    case e: BootstrapFetcher.NoReachableHosts => "Error: " + e.getMessage
    case e: BootstrapFetcher.SystemIdMismatch => "Error: " + e.getMessage

  val Version: String = "0.1"

  /** The flag that asks for help. See helpRequest. */
  private val HelpFlag = "--help"

  private type ArgParser = scopt.OptionParser[Args]

  // Relative path arguments are resolved against the directory the user invoked the CLI from
  private given scopt.Read[os.Path] = scopt.Read.reads(os.Path(_, os.pwd))

  /** One subcommand of the CLI.
   *
   *  Commands, below, is the single source of truth for the command set: buildParser
   *  generates the parser's cmd() entries from it and helpRequest generates every line of
   *  --help output from it. Neither the parser nor the help can list a command the other
   *  does not, and a command cannot be added without a description.
   *
   *  `children` takes the parser to attach to rather than returning ready-made OptionDefs
   *  because scopt records the owning parser on each one. buildParser and the throwaway
   *  parser commandUsage renders from therefore each need their own instances -- the same
   *  reason portOptions is a def.
   */
  case class Command(name: String,
                     description: String,
                     children: ArgParser => List[OptionDef[?, Args]])

  // Every argument builder below is a def over the parser for the reason given above. Each
  // opens with "import p.*" to bring scopt's arg/opt builders and its success/failure
  // results into scope, which is what lets these read the same as they did when they were
  // written inline in the parser body.

  /** The client config file, named identically by every command that reaches a running
   *  system. Only bootstrap and host do not: bootstrap has no system to reach yet, and host
   *  reads the bootstrap config from its own directory so MetadataManager can keep it up to date.
   */
  private def clientConfigArg(p: ArgParser): OptionDef[os.Path, Args] =
    import p.*
    arg[os.Path]("<client-config-file>").text("Client configuration file (aspen-client-config.yaml)").
      action((x, c) => c.copy(clientConfigFile = x)).
      validate(x => if (os.exists(x)) success else failure(s"Config file does not exist: $x"))

  /** Accompanies clientConfigArg on every command that takes it. Lets the user reach a system
   *  whose cached bootstrap hosts have all moved or gone.
   */
  private def bootstrapHostOption(p: ArgParser): OptionDef[String, Args] =
    import p.*
    opt[String]("bootstrap-host").valueName("<host[:port]>").
      text(s"Host to fetch the bootstrap config from, tried before the cached hosts (default port: $DefaultHttpPort)").
      validate(x => ClientConfig.BootstrapEndpoint.parse(x, DefaultHttpPort).map(_ => ())).
      action((x, c) => c.copy(bootstrapHost = ClientConfig.BootstrapEndpoint.parse(x, DefaultHttpPort).toOption))

  /** The listening ports of a host being created. Shared by every subcommand that creates
   *  one so the ports a host is given do not depend on which command created it.
   */
  private def portOptions(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*

    val validPort = (n: Int) =>
      if n >= 1 && n <= 65535 then success else failure(s"Port must be between 1 and 65535: $n")

    List(
      opt[Int]("data-port").valueName("<port>").
        text(s"Port for client/store data traffic (default: $DefaultDataPort)").
        validate(validPort).
        action((x, c) => c.copy(dataPort = x)),

      opt[Int]("http-port").valueName("<port>").
        text(s"Port for the HTTP bootstrap endpoint (default: $DefaultHttpPort)").
        validate(validPort).
        action((x, c) => c.copy(httpPort = x)),

      opt[Int]("store-transfer-port").valueName("<port>").
        text(s"Port for store transfers (default: $DefaultStoreTransferPort)").
        validate(validPort).
        action((x, c) => c.copy(storeTransferPort = x)),
    )

  /** Shared by the <ida-type> arguments of bootstrap and create-pool. */
  private val validateIdaType: String => Either[String, Unit] = x =>
    val xl = x.toLowerCase
    if xl == "replication" || xl == "reed-solomon" || xl == "random-access-reed-solomon" then
      Right(())
    else
      Left("IDA type must be Replication, Reed-Solomon, or Random-Access-Reed-Solomon")

  /** Row cell size for random-access-reed-solomon pools; ignored by the other IDA types. */
  private def cellSizeOption(p: ArgParser): OptionDef[?, Args] =
    import p.*
    opt[Int]("cell-size").valueName("<bytes>").
      text(s"Cell size for random-access-reed-solomon (default: ${RandomAccessReedSolomon.DefaultCellSize})").
      validate(x =>
        if x >= RandomAccessReedSolomon.TrailerSize && x <= RandomAccessReedSolomon.MaxCellSize then success
        else failure(s"--cell-size must be between ${RandomAccessReedSolomon.TrailerSize} and ${RandomAccessReedSolomon.MaxCellSize} bytes, got $x")).
      action((x, c) => c.copy(cellSize = x))

  /** Slice size limit for a new pool or allocation group. Omitted means no limit. */
  private def maxSliceSizeOption(p: ArgParser): OptionDef[?, Args] =
    import p.*
    opt[Int]("max-slice-size").valueName("<bytes>").
      text("Largest slice, in bytes, any store holds for one object; fixed at creation (default: unlimited)").
      validate(x =>
        if x > 0 then success
        else failure(s"--max-slice-size must be positive, got $x")).
      action((x, c) => c.copy(maxSliceSize = Some(x)))

  /** Shared by every argument that names an entity by UUID. The message varies because the
   *  entity does; what it rejects does not.
   */
  private def validateUUID(failureMessage: String): String => Either[String, Unit] = x =>
    try
      UUID.fromString(x)
      Right(())
    catch
      case _: Throwable => Left(failureMessage)

  // A single trailing slash on <device-name> is tolerated and stripped: tab-completing
  // inside storage-devices/ yields "dev0/". Shared by that argument's action and validate
  // so the stored name cannot drift from the one that was validated.
  private val stripTrailingSlash = (s: String) => s.stripSuffix("/")

  /** The <host-directory> of bootstrap and add-host, both of which create it if it is missing. */
  private def hostDirectoryToCreateArg(p: ArgParser): OptionDef[os.Path, Args] =
    p.arg[os.Path]("<host-directory>").text("Directory to initialize as the new host's root").
      action((x, c) => c.copy(hostDirectory = x)).
      validate { x =>
        if !os.exists(x) || os.isDir(x) then
          p.success
        else
          p.failure(s"Not a directory: $x")
      }

  private def hostNameArg(p: ArgParser, text: String): OptionDef[String, Args] =
    p.arg[String]("<hostname>").text(text).
      action((x, c) => c.copy(hostName = x)).
      validate(x => if x.trim.nonEmpty then p.success else p.failure("Host name must not be empty"))

  private def bootstrapArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      // Like add-host's <host-directory>, it need not exist: bootstrap creates it. One that
      // already holds a host is caught in bootstrap() itself.
      hostDirectoryToCreateArg(p),

      hostNameArg(p, "Name for the bootstrap host"),

      opt[os.Path]("output-client-config").valueName("<file>").
        text(s"File to write the client config to (default: ${ClientConfig.configFilename} in the current directory)").
        action((x, c) => c.copy(outputClientConfig = Some(x))).
        validate(x => if os.isDir(x) then failure(s"Is a directory: $x") else success),

      arg[String]("<address>").
        text("IP address or DNS name other hosts use to reach this bootstrap host").
        action((x, c) => c.copy(address = x)).
        validate(x => validateHostAddress(x).fold(success)(failure)),

      arg[String]("<ida-type>").text("IDA type. Must be Replication, Reed-Solomon, or Random-Access-Reed-Solomon").
        action((x, c) => c.copy(idaType = x.toLowerCase())).
        validate(validateIdaType),

      arg[Int]("<read-threshold>").text("Minimum number of slices/replicas that must be read to reconstruct an object").
        action((x, c) => c.copy(readThreshold = x)),

      arg[Int]("<write-threshold>").text("Minimum number of slices/replicas that must be written to successfully write an object").
        action((x, c) => c.copy(writeThreshold = x)),

      arg[Int]("<width>").text("Number of hosts holding slices/replicas").
        action((x, c) => c.copy(width = x)),

      cellSizeOption(p),
    ) ::: portOptions(p)

  private def hostArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      // No bootstrap config argument: the host reads it from its own directory so that
      // MetadataManager can keep the file up to date as the bootstrap pool moves.
      arg[os.Path]("<host-directory>").text("Host Directory").
        action( (x, c) => c.copy(hostDirectory=x)).
        validate( x => if (os.exists(x)) success else failure(s"Host directory does not exist: $x")),

      opt[String]("load-jars").valueName("<version>").
        text(s"Load user type factories from the jars in <host-directory>/${UserJarLoader.JarsDirName}/<version>. " +
             "<version> may be a symlink, such as 'latest'").
        action((x, c) => c.copy(loadJars = Some(x))).
        validate(x =>
          if x.isEmpty || x.contains('/') || x == "." || x == ".." then
            failure(s"--load-jars must name a directory directly under <host-directory>/${UserJarLoader.JarsDirName}")
          else
            success),

      opt[Int]("store-threads").valueName("<n>").
        text("The number of store threads; stores are spread over them by count " +
             "(default: a quarter of the CPUs, at most 4)").
        action((x, c) => c.copy(storeThreads = Some(x))).
        validate(x => if x >= 1 then success else failure("--store-threads must be at least 1")),

      opt[Int]("device-io-threads").valueName("<n>").
        text("The number of data I/O threads each storage device gets, for its stores' reads and writes " +
             s"(default: ${DeviceIo.Config().dataThreads})").
        action((x, c) => c.copy(deviceIoThreads = x)).
        validate(x => if x >= 1 then success else failure("--device-io-threads must be at least 1")),

      opt[Int]("device-read-bound").valueName("<n>").
        text("The most backend reads a storage device may have outstanding before its stores drop new client reads " +
             s"unanswered (default: ${DeviceIo.Config().readBound})").
        action((x, c) => c.copy(deviceReadBound = x)).
        validate(x => if x >= 1 then success else failure("--device-read-bound must be at least 1")),

      opt[Int]("device-probe-interval").valueName("<seconds>").
        text("Seconds between a storage device's health probes, each a 4 KiB write and sync " +
             s"(default: ${HealthProbe.Config().interval.toSeconds})").
        action((x, c) => c.copy(deviceProbeInterval = x)).
        validate(x => if x >= 1 then success else failure("--device-probe-interval must be at least 1")),

      opt[Int]("device-hang-threshold").valueName("<seconds>").
        text("Seconds a storage device's health probe may stay unanswered before the device is judged Hung " +
             s"(default: ${HealthProbe.Config().hangThreshold.toSeconds})").
        action((x, c) => c.copy(deviceHangThreshold = x)).
        validate(x => if x >= 1 then success else failure("--device-hang-threshold must be at least 1"))
    )

  private def amoebafsArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      p.opt[os.Path]("network-cache-dir").valueName("<dir>").
        text("Directory in which to cache network lookups across restarts. It must not be shared by two AmoebaFS processes").
        action((x, c) => c.copy(networkCacheDir = Some(x))),

      p.opt[os.Path]("exports").valueName("<file>").
        text(s"NFS export table in exports(5) syntax, as nfs4j parses it. Default: ${AmoebaFSDefaultExports.trim}").
        action((x, c) => c.copy(exportsFile = Some(x))),

      arg[String]("<filesystem-name>").text("Name of the filesystem to serve. It must already exist; create one with create-filesystem").
        action( (x, c) => c.copy(fsName=x)).
        validate( x => if (x.nonEmpty) success else failure("Filesystem name must not be empty"))
    )

  private def vdiskServerArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      p.opt[os.Path]("network-cache-dir").valueName("<dir>").
        text("Directory in which to cache network lookups across restarts. It must not be shared by two processes").
        action((x, c) => c.copy(networkCacheDir = Some(x)))
    )

  private def createPoolArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    poolArgs(p) :+
      opt[String]("metadata-group").valueName("<group-name>").
        text("Metadata allocation group that supplies the pool's metadata trees (default: the system default group)").
        action((x, c) => c.copy(metadataGroup = Some(x)))

  /** create-metadata-pool takes everything create-pool does except --metadata-group */
  private def createMetadataPoolArgs(p: ArgParser): List[OptionDef[?, Args]] =
    poolArgs(p)

  private def poolArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<pool-name>").text("Name of the new Pool").
        action((x, c) => c.copy(newPoolName = x)),

      arg[String]("<ida-type>").text("IDA type. Must be Replication, Reed-Solomon, or Random-Access-Reed-Solomon").
        action((x, c) => c.copy(idaType = x.toLowerCase())).
        validate(validateIdaType),

      arg[Int]("<width>").text("Total number of slices/replicas").
        action((x, c) => c.copy(width = x)),

      arg[Int]("<read-threshold>").text("Minimum number of slices/replicas that must be read to reconstruct an object").
        action((x, c) => c.copy(readThreshold = x)),

      arg[Int]("<write-threshold>").text("Minimum number of slices/replicas that must be written to successfully write an object").
        action((x, c) => c.copy(writeThreshold = x)),

      arg[String]("<device-set-name>").text("Name of the storage device set that will host the pool's stores").
        action((x, c) => c.copy(deviceSetName = x)),

      cellSizeOption(p),

      maxSliceSizeOption(p),

      opt[String]("backend").valueName("rocksdb|fsif").
        text("Store backend (default: rocksdb)").
        validate(x =>
          if x == "rocksdb" || x == "fsif" then success
          else failure(s"--backend must be rocksdb or fsif, got $x")).
        action((x, c) => c.copy(backend = x)),

      opt[Int]("max-object-size").valueName("<bytes>").
        text("Largest object an fsif pool holds; sizes its segments (required with --backend fsif)").
        validate(x =>
          if x > 0 then success
          else failure(s"--max-object-size must be positive, got $x")).
        action((x, c) => c.copy(maxObjectSize = Some(x))),

      opt[Int]("segment-count").valueName("<n>").
        text("Objects each store of an fsif pool can hold (required with --backend fsif)").
        validate(x =>
          if x > 0 then success
          else failure(s"--segment-count must be positive, got $x")).
        action((x, c) => c.copy(segmentCount = Some(x))),

      arg[Long]("<maximum-store-size>").optional().text("Maximum per-store size in bytes (0 = default/unbounded)").
        action((x, c) => c.copy(maximumStoreSize = x)),
    )

  private def createDeviceSetArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<name>").text("Name of the new storage device set").
        action((x, c) => c.copy(newSetName = x)),

      arg[Int]("<level>").text("Hierarchy level (0 = set of physical devices, 1+ = set of sets)").
        action((x, c) => c.copy(newSetLevel = x)).
        validate(x => if (x >= 0) success else failure("Level must be >= 0")),

      arg[String]("[parent-set-name]").optional().text("Optional name of the parent device set to link into").
        action((x, c) => c.copy(parentSetName = x)),
    )

  private def createAllocationGroupArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<name>").text("Name of the new allocation group").
        action((x, c) => c.copy(newGroupName = x)),

      arg[Int]("<level>").text("Hierarchy level (0 = group of pools, 1+ = group of groups)").
        action((x, c) => c.copy(newGroupLevel = x)).
        validate(x => if (x >= 0) success else failure("Level must be >= 0")),

      // Optional only so that --allow-any-ida can omit them; checkConfig requires all four otherwise
      arg[String]("[ida-type]").optional().text("IDA every member must equal. Replication, Reed-Solomon, or Random-Access-Reed-Solomon").
        action((x, c) => c.copy(idaType = x.toLowerCase())).
        validate(validateIdaType),

      arg[Int]("[width]").optional().text("Total number of slices/replicas").
        action((x, c) => c.copy(width = x)),

      arg[Int]("[read-threshold]").optional().text("Minimum number of slices/replicas that must be read to reconstruct an object").
        action((x, c) => c.copy(readThreshold = x)),

      arg[Int]("[write-threshold]").optional().text("Minimum number of slices/replicas that must be written to successfully write an object").
        action((x, c) => c.copy(writeThreshold = x)),

      cellSizeOption(p),

      opt[Unit]("allow-any-ida").text("Accept members with any IDA instead of requiring the IDA given above").
        action((_, c) => c.copy(allowAnyIda = true)),

      maxSliceSizeOption(p),

      opt[Unit]("metadata").text("Make this a metadata group: only metadata pools and metadata groups may join it").
        action((_, c) => c.copy(newGroupMetadata = true)),
    )

  private def createFilesystemArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<filesystem-name>").text("Name of the new filesystem").
        action((x, c) => c.copy(fsName = x)).
        validate(x => if (x.nonEmpty) success else failure("Filesystem name must not be empty")),

      arg[String]("<pool-name>").text("Name of the storage pool to allocate the filesystem in").
        action((x, c) => c.copy(poolName = x)),
    )

  private def sizeArg(p: ArgParser, name: String, text: String): OptionDef[?, Args] =
    import p.*
    arg[String](name).text(text).
      validate(x => parseByteSize(x).fold(failure, _ => success)).
      action((x, c) => c.copy(diskSize = parseByteSize(x).getOrElse(0L)))

  private def diskNameArg(p: ArgParser, text: String): OptionDef[?, Args] =
    import p.*
    arg[String]("<disk-name>").text(text).
      action((x, c) => c.copy(diskName = x)).
      validate(x => if x.nonEmpty then success else failure("Disk name must not be empty"))

  private def createDiskArgs(p: ArgParser): List[OptionDef[?, Args]] =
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
    )

  private def growDiskArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk to grow"),
      sizeArg(p, "<new-size>", "New disk size in bytes, with an optional K, M, G or T binary suffix"),
    )

  private def deleteDiskArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),
      diskNameArg(p, "Name of the virtual disk to delete"),
    )

  private def addPoolToGroupArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<pool-name>").text("Name of the pool to add").
        action((x, c) => c.copy(poolName = x)),

      arg[String]("<group-name>").text("Name of the allocation group").
        action((x, c) => c.copy(newGroupName = x)),
    )

  private def addGroupToGroupArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<source-group-name>").text("Name of the source (lower-level) allocation group").
        action((x, c) => c.copy(srcGroupName = x)),

      arg[String]("<destination-group-name>").text("Name of the destination allocation group (level must be strictly greater than the source)").
        action((x, c) => c.copy(newGroupName = x)),
    )

  private def moveDeviceToSetArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<device-uuid>").text("UUID of the storage device to move").
        action((x, c) => c.copy(deviceId = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),

      arg[String]("<set-name-or-uuid>").text("Name or UUID of the target level-0 device set").
        action((x, c) => c.copy(deviceSetName = x)),
    )

  private def failStorageDeviceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<device-uuid>").text("UUID of the storage device to declare failed").
        action((x, c) => c.copy(deviceId = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),
    )

  private def addHostArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      // add-host needs it to reach the running system, and leaves a copy of the bootstrap
      // config it fetches in <host-directory> for the host command.
      clientConfigArg(p),
      bootstrapHostOption(p),

      // Unlike the <host-directory> of host and create-storage-device, this one is not
      // required to exist: add-host creates it. An already-initialized directory is
      // caught by the host-config check in HostManager.createHost.
      hostDirectoryToCreateArg(p),

      hostNameArg(p, "Name for the new host. Must not already be in use"),

      arg[String]("<address>").
        text("IP address or DNS name other hosts use to reach this host").
        action((x, c) => c.copy(address = x)).
        validate(x => validateHostAddress(x).fold(success)(failure)),
    ) ::: portOptions(p)

  private def createStorageDeviceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[os.Path]("<host-directory>").text("Host Directory").
        action((x, c) => c.copy(hostDirectory = x)).
        validate(x => if (os.exists(x)) success else failure(s"Host directory does not exist: $x")),

      arg[String]("<device-name>").text(s"Name of the already-provisioned device directory under <host-directory>/${StorageDeviceManager.StorageDevicesDirName}").
        action((x, c) => c.copy(deviceName = stripTrailingSlash(x))).
        validate { x =>
          val n = stripTrailingSlash(x)
          if n.nonEmpty && !n.contains("/") && n != "." && n != ".." then success
          else failure(s"Device name must be the bare name of a directory under <host-directory>/${StorageDeviceManager.StorageDevicesDirName}")
        },

      arg[String]("<set-name-or-uuid>").text("Name or UUID of the target level-0 device set").
        action((x, c) => c.copy(deviceSetName = x)),
    )

  private def transferStoreArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<store-identifier>").text("Data Store Identifier. Format is \"pool-uuid:storeNumber\"").
        action((x, c) => c.copy(storeName = x)).
        validate { x =>
          val arr = x.split(":")
          if (arr.length == 2) {
            try {
              UUID.fromString(arr(0))
              Integer.parseInt(arr(1))
              success
            } catch {
              case _: Throwable => failure("Store name must match the format \"pool-uuid:storeNumber\"")
            }
          }
          else failure("Store name must match the format \"pool-uuid:storeNumber\"")
        },

      p.opt[Unit]("force").
        text("Transfer without checking that it is safe. The pool may be left below its redundancy floor").
        action((_, c) => c.copy(force = true)),

      arg[String]("<target-storage-device-id>").text("UUID of the storage device to receive the store").
        action((x, c) => c.copy(host = x)).
        validate(validateUUID("Target storage device id must be a valid UUID")),
    )

  private def acceptRebuildLossArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<store-identifier>").text("Data Store Identifier. Format is \"pool-uuid:storeNumber\"").
        action((x, c) => c.copy(storeName = x)).
        validate { x =>
          val arr = x.split(":")
          if arr.length == 2 && scala.util.Try { UUID.fromString(arr(0)); Integer.parseInt(arr(1)) }.isSuccess then
            success
          else
            failure("Store name must match the format \"pool-uuid:storeNumber\"")
        },
    )

  private def rebalanceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<storage-device-set-id>").text("UUID of the storage device set to rebalance").
        action((x, c) => c.copy(setId = x)).
        validate(validateUUID("Storage device set id must be a valid UUID")),
    )

  private def systemRebalancePeriodArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<period>").optional().
        text("Interval between automatic rebalance sweeps, or \"disabled\". " +
             "Omit to display the current period").
        action((x, c) => c.copy(rebalancePeriod = Some(x))),

      arg[String]("<unit>").optional().text("minutes, hours, or days").
        action((x, c) => c.copy(rebalancePeriodUnit = Some(x))),
    )

  private def eventLogArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      opt[String]("since").valueName("<time>").
        text("Earliest entry to show, an ISO-8601 instant such as 2026-11-27T20:14:03Z").
        validate(x => parseEventTime(x).map(_ => ())).
        action((x, c) => c.copy(eventSince = parseEventTime(x).toOption.map(eventTimeToHLC))),

      opt[String]("until").valueName("<time>").
        text("Latest entry to show, an ISO-8601 instant such as 2026-11-27T20:14:03Z").
        validate(x => parseEventTime(x).map(_ => ())).
        action((x, c) => c.copy(eventUntil = parseEventTime(x).toOption.map(eventTimeToHLCUpperBound))),

      opt[String]("type").valueName("<uuid>").
        text("Show only entries of this event type. The filter is applied after reading, so the whole range is read").
        validate(validateUUID("Event type must be a valid UUID")).
        action((x, c) => c.copy(eventType = Some(UUID.fromString(x)))),

      opt[Int]("limit").valueName("<N>").text("Show at most N entries").
        validate(x => if x > 0 then success else failure("--limit must be positive")).
        action((x, c) => c.copy(eventLimit = Some(x))),

      opt[Int]("timeout").valueName("<seconds>").
        text(s"Give up reading after this many seconds (default ${EventLogReader.DefaultReadTimeout.toSeconds}). " +
             "The log is unreadable while a store holding an undecided transaction on it is unreachable").
        validate(x => if x > 0 then success else failure("--timeout must be positive")).
        action((x, c) => c.copy(eventTimeout = FiniteDuration(x, SECONDS))),
    )

  private def eventLogObserverArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<factory-uuid>").text("UUID of the EventObserverFactory type").
        action((x, c) => c.copy(observerFactory = x)).
        validate(validateUUID("Observer factory id must be a valid UUID")),

      opt[os.Path]("config-file").valueName("<path>").
        text("File holding the observer's configuration bytes (default: empty)").
        validate(x => if os.isFile(x) then success else failure(s"Config file does not exist: $x")).
        action((x, c) => c.copy(observerConfigFile = Some(x))),
    )

  private def migratePoolArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<pool-name-or-uuid>").text("Name or UUID of the pool to migrate").
        action((x, c) => c.copy(poolName = x)),

      arg[String]("<set-name-or-uuid>").text("Name or UUID of the target device set").
        action((x, c) => c.copy(deviceSetName = x)),
    )

  /** The list-* commands, which take nothing beyond the config file. */
  private def configOnlyArgs(p: ArgParser): List[OptionDef[?, Args]] =
    List(clientConfigArg(p), bootstrapHostOption(p))

  private def listDevicesArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<hostname>").text("Name of the host whose devices to list").
        action((x, c) => c.copy(hostName = x)),
    )

  /** The show-* commands other than show-device, which differ only in what they call the
   *  entity they are given.
   */
  private def showArgs(entityName: String)(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<name-or-uuid>").text(entityName).
        action((x, c) => c.copy(entityRef = x)),
    )

  private def showDeviceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<uuid>").text("Storage device UUID").
        action((x, c) => c.copy(entityRef = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),
    )

  /** The full command set, in the order it is presented to the user.
   *
   *  Each command's handler is dispatched on a mode string equal to its name -- see the
   *  match in main -- so buildParser derives the action rather than storing it here.
   */
  val Commands: List[Command] = List(
    Command("bootstrap", "Bootstrap a new Aspen system", bootstrapArgs),

    // OBSOLETE: the "debug" command is defunct and needs rework before it can be
    // re-enabled. run_debug_code is retained for reference but is not reachable.
    //Command("debug", "Runs debugging code", configOnlyArgs),

    Command("host", "Starts an Aspen Storage Host, logging to the terminal and <host-directory>/logs/host.log", hostArgs),
    Command("amoebafs", "Launches an AmoebaFS NFS server", amoebafsArgs),
    Command("create-pool", "Creates a new storage pool", createPoolArgs),
    Command("create-metadata-pool", "Creates a new storage pool that holds other pools' metadata", createMetadataPoolArgs),
    Command("create-device-set", "Creates a new storage device set", createDeviceSetArgs),
    Command("create-allocation-group", "Creates a new allocation group", createAllocationGroupArgs),
    Command("create-filesystem", "Creates a new AmoebaFS filesystem", createFilesystemArgs),
    Command("vdisk-server", "Serves virtual disks to the Linux kernel's TCMU target (requires root)", vdiskServerArgs),
    Command("create-disk", "Creates a new virtual disk", createDiskArgs),
    Command("list-disks", "Lists all virtual disks", configOnlyArgs),
    Command("grow-disk", "Grows a virtual disk", growDiskArgs),
    Command("delete-disk", "Deletes a virtual disk and all of its data", deleteDiskArgs),
    Command("add-pool-to-group", "Adds a storage pool to an allocation group", addPoolToGroupArgs),
    Command("add-group-to-group", "Nests one allocation group inside another", addGroupToGroupArgs),
    Command("move-device-to-set", "Moves a storage device into a different level-0 device set", moveDeviceToSetArgs),
    Command("fail-storage-device", "Declares a physically failed storage device dead and rebuilds its stores elsewhere", failStorageDeviceArgs),
    Command("shutdown-device", "Shuts down a storage device so that its disk may be moved to another host", failStorageDeviceArgs),
    Command("restart-device", "Returns a shut down storage device to service", failStorageDeviceArgs),
    Command("add-host", "Registers a new host and initializes its root directory", addHostArgs),
    Command("create-storage-device", "Registers a new storage device on a host", createStorageDeviceArgs),
    Command("transfer-store", "Transfers a store to a different storage device", transferStoreArgs),
    Command("accept-rebuild-loss", "Lets a store's rebuild finish without the objects its pool cannot supply, recording each in the ErrorTree", acceptRebuildLossArgs),
    Command("rebalance", "Rebalances a level-0 storage device set", rebalanceArgs),
    Command("system-rebalance-period", "Displays or sets the automatic rebalancing period", systemRebalancePeriodArgs),
    Command("event-log", "Displays the system event log", eventLogArgs),
    Command("event-log-observers", "Lists the system event log's observers", configOnlyArgs),
    Command("event-log-add-observer", "Adds an observer to the system event log", eventLogObserverArgs),
    Command("event-log-remove-observer", "Removes an observer from the system event log", eventLogObserverArgs),
    Command("migrate-pool", "Migrates a storage pool to a different storage device set", migratePoolArgs),
    Command("list-pools", "Lists all storage pools", configOnlyArgs),
    Command("list-hosts", "Lists all hosts", configOnlyArgs),
    Command("list-allocation-groups", "Lists all allocation groups", configOnlyArgs),
    Command("list-device-sets", "Lists all storage device sets", configOnlyArgs),
    Command("list-filesystems", "Lists all AmoebaFS filesystems", configOnlyArgs),
    Command("list-devices", "Lists all storage devices for a host", listDevicesArgs),
    Command("show-host", "Displays the full state of a host", showArgs("Host name or UUID")),
    Command("show-device", "Displays the full state of a storage device", showDeviceArgs),
    Command("show-pool", "Displays the full state of a storage pool", showArgs("Pool name or UUID")),
    Command("show-device-set", "Displays the full state of a storage device set", showArgs("Device set name or UUID")),
    Command("show-allocation-group", "Displays the full state of an allocation group", showArgs("Allocation group name or UUID")),
  )

  private[cmdline] def buildParser: ArgParser = new scopt.OptionParser[Args]("aspen") {
    head("aspen", Version)

    // Never fires: helpRequest intercepts --help before parse() is called, because scopt's
    // help option can only print the whole usage text -- its action is fixed to the full
    // render no matter where the option is declared. It is declared anyway because scopt
    // only ends a parse error with "Try --help for more information." when a help option
    // exists. Drop it and every usage error dumps the usage text instead.
    help("help").text("Prints this usage text")

    Commands.foreach: command =>
      cmd(command.name).text(command.description).
        action((_, c) => c.copy(mode = command.name)).
        children(command.children(this)*)

    checkConfig { c =>
      if c.mode == "" then
        failure("Invalid command")
      else if Set(c.dataPort, c.httpPort, c.storeTransferPort).size != 3 then
        failure("data-port, http-port, and store-transfer-port must all be different")
      else if c.mode == "create-allocation-group" then
        validateGroupIda(c)
      else if c.mode == "create-pool" || c.mode == "create-metadata-pool" then
        validatePoolBackend(c)
      else if c.mode == "system-rebalance-period" then
        // Validated here rather than in the handler so a malformed period is a usage error,
        // reported before any client or network is built.
        parseRebalancePeriod(c.rebalancePeriod, c.rebalancePeriodUnit) match
          case Left(msg) => failure(msg)
          case Right(_) => success
      else
        success
    }
  }

  /** Renders the help for a single command.
   *
   *  The command's arguments are handed to a throwaway parser holding nothing else, so scopt
   *  renders them as that parser's own top-level arguments: the two-column layout the CLI
   *  has always produced, minus the other twenty-seven commands. Reusing scopt's renderer
   *  rather than formatting here is what keeps this identical in style to the usage text
   *  scopt still prints of its own accord.
   */
  private[cmdline] def commandUsage(command: Command): String =
    val p = new scopt.OptionParser[Args](s"aspen ${command.name}") {
      head("aspen", Version)
      // The trailing newline separates the description from the argument list below it.
      note(command.description + "\n")
      command.children(this)
      help("help").text("Prints this usage text")
    }
    p.usage

  /** Renders the command list shown for a bare --help.
   *
   *  Deliberately not scopt's rendering, which expands every command's arguments inline and
   *  runs to well over a hundred lines. The details now have somewhere better to live.
   */
  private[cmdline] def topLevelHelp: String =
    val column = (HelpFlag.length :: Commands.map(_.name.length)).max + 2
    def row(left: String, right: String): String = s"  ${left.padTo(column, ' ')}$right"

    (s"aspen $Version" ::
     "Usage: aspen <command> [options] <args>..." ::
     "" ::
     row(HelpFlag, "Prints this usage text") ::
     "" ::
     "Commands:" ::
     Commands.map(c => row(c.name, c.description)) :::
     "" ::
     s"Run 'aspen <command> $HelpFlag' for command-specific help." :: Nil).mkString("\n")

  /** The help text `args` asks for, or None if they are not a help request.
   *
   *  Handled here rather than in the parser because scopt's help option cannot be made
   *  command-specific: see the comment on the one buildParser declares.
   *
   *  Only the leading token selects a command, so "aspen show-pool --help" is show-pool's
   *  help however many arguments follow. Everything else falls back to the command list,
   *  which is the useful answer both to a bare --help and to a name that is not a command.
   */
  private[cmdline] def helpRequest(args: Seq[String]): Option[String] =
    if !args.contains(HelpFlag) then
      None
    else
      Some(args.headOption.flatMap(name => Commands.find(_.name == name)) match
        case Some(command) => commandUsage(command)
        case None => topLevelHelp)

  def main(args: Array[String]): Unit = {
    // Before the parser, and before anything is started: a help request builds no client and
    // no network, so there is nothing for drainAndShutdown() to do on the way out.
    helpRequest(args.toSeq).foreach: text =>
      println(text)
      System.exit(0)

    val parser = buildParser

    val exitCode = parser.parse(args, Args()) match
      case Some(cfg) =>
        // A def so that only the commands that reach a running system fetch the bootstrap config.
        def session: ClientSession =
          openClientSession(cfg.clientConfigFile, cfg.bootstrapHost)

        try
          //println(s"Config file: $config")
          cfg.mode match
            case "bootstrap" => bootstrap(createIDA(cfg), cfg.hostDirectory, cfg.hostName, cfg.address,
                                          cfg.dataPort, cfg.httpPort, cfg.storeTransferPort,
                                          cfg.outputClientConfig.getOrElse(os.pwd / ClientConfig.configFilename))
            case "host" => run_host(cfg.hostDirectory, cfg.loadJars, cfg.storeThreads, deviceIoConfig(cfg))
            case "amoebafs" => run_amoebafs(session, cfg.fsName, cfg.networkCacheDir, cfg.exportsFile)
            case "vdisk-server" => run_vdisk_server(session, cfg.networkCacheDir)
            // OBSOLETE: see the commented-out "debug" parser entry above.
            //case "debug" => run_debug_code(session)
            case "create-pool" =>
              val ida = createIDA(cfg)
              create_pool(session, cfg.newPoolName, ida, cfg.deviceSetName, cfg.maximumStoreSize,
                cfg.maxSliceSize, poolBackendConfig(cfg, ida), cfg.metadataGroup)
            case "create-metadata-pool" =>
              val ida = createIDA(cfg)
              create_pool(session, cfg.newPoolName, ida, cfg.deviceSetName, cfg.maximumStoreSize,
                cfg.maxSliceSize, poolBackendConfig(cfg, ida), metadataPool = true)
            case "create-device-set" => create_device_set(session, cfg.newSetName, cfg.newSetLevel, cfg.parentSetName)
            case "create-allocation-group" =>
              val (policy, ida) =
                if cfg.allowAnyIda then (IDAPolicy.AllowAll, None)
                else (IDAPolicy.ExactMatch, Some(createIDA(cfg)))
              create_allocation_group(session, cfg.newGroupName, cfg.newGroupLevel, cfg.maxSliceSize, policy, ida,
                                      cfg.newGroupMetadata)
            case "create-filesystem" => create_filesystem(session, cfg.fsName, cfg.poolName)
            case "create-disk" =>
              create_disk(session, cfg.diskName, cfg.diskGroupName, cfg.diskSize, cfg.diskBlockSize)
            case "list-disks" => list_disks(session)
            case "grow-disk" => grow_disk(session, cfg.diskName, cfg.diskSize)
            case "delete-disk" => delete_disk(session, cfg.diskName)
            case "add-pool-to-group" => add_pool_to_group(session, cfg.poolName, cfg.newGroupName)
            case "add-group-to-group" => add_group_to_group(session, cfg.srcGroupName, cfg.newGroupName)
            case "move-device-to-set" => move_device_to_set(session, cfg.deviceId, cfg.deviceSetName)
            case "fail-storage-device" => fail_storage_device(session, cfg.deviceId)
            case "shutdown-device" => shutdown_device(session, cfg.deviceId)
            case "restart-device" => restart_device(session, cfg.deviceId)
            case "add-host" => add_host(session,
                                        cfg.hostDirectory, cfg.hostName, cfg.address,
                                        cfg.dataPort, cfg.httpPort, cfg.storeTransferPort)
            case "create-storage-device" => create_storage_device(session,
                                                                  cfg.hostDirectory, cfg.deviceName,
                                                                  cfg.deviceSetName)
            case "transfer-store" => transfer_store(session, cfg.storeName, cfg.host, cfg.force)
            case "accept-rebuild-loss" => accept_rebuild_loss(session, cfg.storeName)
            case "rebalance" => rebalance(session, cfg.setId)
            case "system-rebalance-period" =>
              systemRebalancePeriod(session, cfg.rebalancePeriod, cfg.rebalancePeriodUnit)
            case "event-log" =>
              event_log(session, cfg.eventSince, cfg.eventUntil, cfg.eventType, cfg.eventLimit, cfg.eventTimeout)
            case "event-log-observers" => event_log_observers(session)
            case "event-log-add-observer" =>
              event_log_observer_change(session, cfg.observerFactory, cfg.observerConfigFile, add = true)
            case "event-log-remove-observer" =>
              event_log_observer_change(session, cfg.observerFactory, cfg.observerConfigFile, add = false)
            case "migrate-pool" => migrate_pool(session, cfg.poolName, cfg.deviceSetName)
            case "list-pools"             => list_entries(session, "Storage Pools",     _.listStoragePools(),      _.uuid)
            case "list-hosts"             => list_entries(session, "Hosts",             _.listHosts(),             _.uuid)
            case "list-allocation-groups" => list_entries(session, "Allocation Groups", _.listAllocationGroups(),  _.uuid)
            case "list-device-sets"       => list_entries(session, "Device Sets",       _.listStorageDeviceSets(), _.uuid)
            case "list-filesystems"       => list_entries(session, "Filesystems",
                                                          _.listRegisteredIds(FileSystem.RegistryNamespace), identity)
            case "list-devices"           => list_devices(session, cfg.hostName)
            case "show-host"              => show_host(session, cfg.entityRef)
            case "show-device"            => show_device(session, cfg.entityRef)
            case "show-pool"              => show_pool(session, cfg.entityRef)
            case "show-device-set"        => show_device_set(session, cfg.entityRef)
            case "show-allocation-group"  => show_allocation_group(session, cfg.entityRef)
        catch
          // Rethrowing from applyOrElse's default is what keeps an unrecognized exception
          // loud. It still unwinds out of main and still skips the drain, which is the right
          // trade for a bug: the stack trace is the point.
          case e: Throwable =>
            println(commandErrorMessage.applyOrElse(e, (t: Throwable) => throw t))
            1

      // scopt has already printed the usage message
      case None => 1

    // All of Aspen's threads are daemon threads, so the process would exit here anyway.
    // The explicit exit is what carries the status code out to the shell. The drain first is
    // what keeps a nudge sent moments ago from dying with the process.
    drainAndShutdown()
    System.exit(exitCode)
  }

  /** --max-object-size and --segment-count go with --backend fsif, which requires both. Metadata pools can't use
   *  FSIF: the allocation strategy keeps its bitmap in the pool's own metadata group.
   */
  private[cmdline] def validatePoolBackend(c: Args): Either[String, Unit] =
    if c.backend == "fsif" then
      if c.maxObjectSize.isEmpty || c.segmentCount.isEmpty then
        Left("--backend fsif requires --max-object-size and --segment-count")
      else if c.mode == "create-metadata-pool" then
        Left("--backend fsif is not supported for metadata pools")
      else
        Right(())
    else if c.maxObjectSize.nonEmpty || c.segmentCount.nonEmpty then
      Left("--max-object-size and --segment-count apply only to --backend fsif")
    else
      Right(())

  /** The create-pool backend: FSIF segments are sized from the pool's IDA (FsifConfig.forObjectSize) */
  private[cmdline] def poolBackendConfig(c: Args, ida: IDA): BackendConfig =
    if c.backend == "fsif" then
      FsifConfig.forObjectSize(ida, c.maxObjectSize.get, c.segmentCount.get)
    else
      RocksDBConfig()

  /** A group needs either the four IDA arguments or --allow-any-ida, never both. Reported as a usage error. */
  private def validateGroupIda(c: Args): Either[String, Unit] =
    val gaveIda = c.idaType.nonEmpty || c.width != 0 || c.readThreshold != 0 || c.writeThreshold != 0
    if c.allowAnyIda && gaveIda then
      Left("--allow-any-ida cannot be combined with IDA arguments")
    else if c.allowAnyIda then
      Right(())
    else if c.idaType.isEmpty || c.width == 0 || c.readThreshold == 0 || c.writeThreshold == 0 then
      Left("<ida-type> <width> <read-threshold> <write-threshold> are required unless --allow-any-ida is given")
    else
      try
        createIDA(c)
        Right(())
      catch
        case e: IllegalArgumentException => Left(e.getMessage)

  def createIDA(args: Args): IDA =
    require(args.width >= args.readThreshold && args.width >= args.writeThreshold,
      "read and write thresholds may not exceed the width")
    require(args.readThreshold <= args.writeThreshold, "the write threshold must be at least the read threshold")
    require(args.idaType == "replication" || args.readThreshold >= args.width / 2 + 1,
      s"the read threshold must be a majority: at least ${args.width / 2 + 1}")
    args.idaType match
      case "replication" => Replication(args.width, args.writeThreshold)
      case "reed-solomon" => ReedSolomon(args.width, args.readThreshold, args.writeThreshold)
      case "random-access-reed-solomon" =>
        RandomAccessReedSolomon(args.width, args.readThreshold, args.writeThreshold, args.cellSize)
      case _ => throw new Exception(s"Invalid IDA type: ${args.idaType}")

  /** QUIC settings for a host (`ohost` defined) or a client command. A client command gets a single event loop. */
  def quicConfigFor(ohost: Option[(HostId, Int)]): QuicConfig =
    if ohost.isEmpty then
      QuicConfig(eventLoopThreads = 1)
    else
      QuicConfig()

  /** Fails with a ConfigError when native QUIC cannot load on this platform */
  def requireQuic(available: Boolean, cause: => Throwable): Unit =
    if !available then
      throw ConfigError(s"QUIC is not available on this platform ($cause)")

  def createNetwork(bootstrapConfig: BootstrapConfig.Config,
                    onRefresh: (String, BootstrapConfig.Config) => Unit,
                    ohost: Option[(HostId, Int)],
                    oclientId: Option[ClientId],
                    tls: TlsCredentials,
                    ohostDir: Option[os.Path] = None,
                    onetworkCacheDir: Option[os.Path] = None): (NetworkBridge, NetworkPlugin) = {
    val b = new NetworkBridge

    val heartbeatPeriod = Duration(10, SECONDS)
    val cache: NetworkCache = (ohostDir, onetworkCacheDir) match
      case (Some(hostDir), _) =>
        NetworkCache.open(NetworkCache.directoryFor(hostDir), bootstrapConfig.aspenSystemId)
      case (None, Some(dir)) =>
        NetworkCache.open(dir, bootstrapConfig.aspenSystemId)
      case (None, None) => NetworkCache.NoCache
    requireQuic(Quic.isAvailable, Quic.unavailabilityCause())
    val net: NetworkPlugin = new QuicNet(bootstrapConfig, onRefresh, oclientId, ohost, heartbeatPeriod, b, tls,
      quicConfigFor(ohost),
      storeAvailabilityCacheFile = ohostDir.map(StoreAvailabilityTracker.cacheFile),
      networkCache = cache)
    onetwork = Some(net)
    (b, net)
  }

  /** What a client command starts from: its client config and the bootstrap config fetched
   *  with it. `clientConfig` is the config as last written, cached host list included.
   */
  case class ClientSession(clientConfigFile: os.Path,
                           clientConfig: ClientConfig.Config,
                           bootstrapYaml: String,
                           bootstrapConfig: BootstrapConfig.Config)

  /** Loads the client config, fetches the bootstrap config, and refreshes the cached bootstrap
   *  hosts from it. A cache that cannot be written is a warning, not a failure: the fetched
   *  config is just as usable.
   */
  def openClientSession(clientConfigFile: os.Path,
                        bootstrapHost: Option[ClientConfig.BootstrapEndpoint]): ClientSession =
    val clientConfig =
      try ClientConfig.load(clientConfigFile)
      catch
        case e: java.io.IOException =>
          throw ConfigError(s"Cannot read client config $clientConfigFile: ${e.getMessage}")
    val fetched = BootstrapFetcher.fetch(clientConfig, bootstrapHost)
    val current = refreshCachedHosts(clientConfigFile, clientConfig, fetched.config)
    ClientSession(clientConfigFile, current, fetched.yaml, fetched.config)

  /** Returns the client config as last written: `current` unless this call wrote a new one. */
  private def refreshCachedHosts(clientConfigFile: os.Path,
                                 current: ClientConfig.Config,
                                 fetched: BootstrapConfig.Config): ClientConfig.Config =
    ClientConfig.updateCachedHosts(clientConfigFile, current, fetched) match
      case ClientConfig.CacheUpdate.Unchanged => current
      case ClientConfig.CacheUpdate.Updated =>
        current.copy(bootstrapHosts = ClientConfig.endpointsOf(fetched))
      case ClientConfig.CacheUpdate.Failed(t) =>
        Console.err.println(
          s"Warning: could not update cached bootstrap hosts in $clientConfigFile: ${t.getMessage}")
        current

  /** Builds the client every client command uses. Bootstrap configs the network refreshes while
   *  the client runs -- amoebafs runs indefinitely -- keep the cached host list current too.
   */
  def createAspenClient(session: ClientSession,
                        onetworkCacheDir: Option[os.Path] = None,
                        userTypeFactories: List[RegisteredTypeFactory] = Nil): (AspenClient, NetworkPlugin, KeyValueObjectPointer) =
    // Compared against what was last written rather than what the session started with, so a
    // host set that moves and then moves back is written both times. Refreshes are serialized
    // on the reference so two cannot both compare against the same stale config.
    val latest = AtomicReference(session.clientConfig)

    val onRefresh: (String, BootstrapConfig.Config) => Unit = (_, fetched) =>
      latest.synchronized:
        latest.set(refreshCachedHosts(session.clientConfigFile, latest.get, fetched))

    val tls = TlsCredentials.fromPem(session.bootstrapConfig.caCertificate,
                                     session.clientConfig.credentials.certificate,
                                     session.clientConfig.credentials.privateKey)

    createAspenClient(session.bootstrapConfig, onRefresh, tls, None, onetworkCacheDir, userTypeFactories)

  def createAspenClient(bootstrapConfig: BootstrapConfig.Config,
                        onRefresh: (String, BootstrapConfig.Config) => Unit,
                        tls: TlsCredentials,
                        onnet: Option[(NetworkBridge, NetworkPlugin)],
                        onetworkCacheDir: Option[os.Path],
                        userTypeFactories: List[RegisteredTypeFactory]): (AspenClient, NetworkPlugin, KeyValueObjectPointer) = {

    val (networkBridge, nnet) = onnet.getOrElse(createNetwork(bootstrapConfig, onRefresh, None, None, tls, None, onetworkCacheDir))

    val txStatusCacheDuration = Duration(10, SECONDS)
    // A dropped read request or reply costs this long. A retry asks every store again, so it can't be so short that
    // ordinary reads under load repeat
    val initialReadDelay = Duration(2, SECONDS)
    val maxReadDelay = Duration(6, SECONDS)
    val txRetransmitDelay = Duration(1, SECONDS)
    val allocationRetransmitDelay = Duration(5, SECONDS)

    val sched = Executors.newScheduledThreadPool(3, DaemonThreads.factory("aspen-client"))
    val ec: ExecutionContext = ExecutionContext.fromExecutorService(sched)

    // Supplied offline because the bootstrap pool's own configuration object cannot be read
    // without it. See SimpleAspenClient.resolveIda.
    val bootstrapIda = bootstrapConfig.bootstrapIDA

    val ret = (new SimpleAspenClient(nnet.clientMessenger, nnet.clientId, ec, Radicle.pointer,
      bootstrapIda,
      txStatusCacheDuration,
      initialReadDelay,
      maxReadDelay,
      txRetransmitDelay,
      allocationRetransmitDelay,
      userTypeFactories),  nnet, Radicle.pointer)

    networkBridge.oclient = Some(ret._1)

    ret
  }

  def create_filesystem(session: ClientSession,
                        fsName: String,
                        poolName: String): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      poolId <- client.getStoragePoolId(poolName)
      pool <- client.getStoragePool(poolId)
      allocator = new PoolObjectAllocator(client, pool)
      (fsId, _) <- SimpleFileSystem.create(client, allocator, fsName)
    yield fsId

    // Translate the known failure modes into human-readable messages. Unlike create-pool,
    // SimpleFileSystem.create makes a single transaction attempt with no retry strategy, so
    // KeyAlreadyExists arrives unwrapped straight from the registry's prepareRegister.
    def reportError(cause: Throwable): Unit = cause match
      case _: KeyAlreadyExists =>
        println(s"Error: a filesystem named '$fsName' already exists")
      // getStoragePoolId throws this when the name is not registered.
      case _: NoSuchElementException =>
        println(s"Error: storage pool '$poolName' not found")
      case e =>
        println(s"Error creating filesystem: ${e.getMessage}")

    awaitAndReport(f):
      case Success(fsId) =>
        println("******************************************")
        println(s"* New Filesystem Created: $fsId")
        println("******************************************")
      case Failure(err) => reportError(err)
  }

  /** Translates the known disk failures into messages; None for anything else */
  private def diskErrorMessage(cause: Throwable): Option[String] = cause match
    case VDiskError.DiskAlreadyExists(n) => Some(s"a disk named '$n' already exists")
    case VDiskError.DiskNotFound(n) => Some(s"disk '$n' not found")
    case VDiskError.InvalidGeometry(reason) => Some(reason)
    case _ => None

  /** Allocates the disk's objects, block map included, in the named allocation group */
  def create_disk(session: ClientSession,
                  diskName: String,
                  groupName: String,
                  size: Long,
                  blockSize: Int): Int =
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
      info <- DiskCatalog.create(client, diskName, alloc, size, blockSize)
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

  /** OBSOLETE: not reachable from the CLI. Retained for reference; needs rework. */
  def run_debug_code(session: ClientSession): Unit = {
    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    def randomContent: Array[Byte] =
      val arr = new Array[Byte](16)
      val r = UUID.randomUUID()
      val bb = ByteBuffer.wrap(arr)
      bb.order(ByteOrder.BIG_ENDIAN)
      bb.putLong(r.getMostSignificantBits)
      bb.putLong(r.getLeastSignificantBits)
      arr

    def allocObject(ovalue: Option[ValueState],
                    kvos: KeyValueObjectState,
                    alloc: ObjectAllocator): Future[DataObjectPointer] = ovalue match
      case Some(v) =>
        println("------------- Using existing object -------------")
        Future.successful(ObjectPointer(v.value.bytes).asInstanceOf[DataObjectPointer])
      case None =>
        println("------------- Allocating new Object ------------")
        val tx = client.newTransaction()
        val key = Key(100)
        for
          ptr <- alloc.allocateDataObject(randomContent)(using tx)
          _ = tx.update(kvos.pointer, None, None, DoesNotExist(key) :: Nil, Insert(key, ptr.toArray) :: Nil)
          _ <- tx.commit()
        yield
            ptr


    println("------------ Reading Radicle ---------------")
    for
      kvos <- client.read(radicle)
      _ = println("------------ Getting Storage Pool---------------")
      pool <- client.getStoragePool(kvos.pointer.poolId)
      alloc = pool.allocator
      _ = println("------------ Allocating Data Object ---------------")
      key = Key(100)
      dptr <- allocObject(kvos.contents.get(key), kvos, alloc)

      _ = println("------------ Reading Object r---------------")
      os <- client.read(dptr)

      tx = client.newTransaction()
      _ = tx.overwrite(dptr, os.revision, DataBuffer(randomContent))
      _ = println("------------ Committing random update ---------------")
      _ <- tx.commit()
    yield
      ()
  }

  def run_vdisk_server(session: ClientSession, onetworkCacheDir: Option[os.Path] = None): Int = {
    if Libc.geteuid() != 0 then
      println("Error: vdisk-server must run as root")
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

    // Runs indefinitely, like amoebafs: blocking the main thread keeps the process alive.
    Thread.currentThread.join()

    0 // unreachable
  }

  /** The vdisk-server netlink loop: never returns, except by a fatal exception from one of its arguments.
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

  /** The amoebafs export table without --exports. The filesystem's root directory is created 0755 root:root, so root
    * is not squashed: client root administers the top level (creating home directories, chown) as on a local
    * filesystem. nfs4j's PseudoFs enforces Unix permissions for every other user.
    */
  final val AmoebaFSDefaultExports = "/ *(rw,no_root_squash)\n"

  def run_amoebafs(session: ClientSession, fsName: String, onetworkCacheDir: Option[os.Path] = None,
                   oexportsFile: Option[os.Path] = None): Int = {
    val exports = oexportsFile match
      case None => AmoebaFSDefaultExports
      case Some(path) =>
        try os.read(path)
        catch case err: Exception =>
          println(s"Error reading exports file $path: ${err.getMessage}")
          return 1

    configureLogging()

    val (client, network, radicle) = createAspenClient(session, onetworkCacheDir,
      org.aspen_ddp.aspen.amoebafs.impl.StaticTypeRegistry.factories)

    network.startIoThread(client)

    // Load only. Creating a filesystem is an explicit act -- create-filesystem -- so that a
    // typo in the name serves an empty new filesystem instead of the one that was wanted.
    //
    // awaitAndReport isn't usable here: this path has to keep the loaded filesystem rather
    // than just report on it, and it never returns to the caller once the server is up.
    val fs = Await.ready(SimpleFileSystem.load(client, fsName, 3),
                         Duration(10000, MILLISECONDS)).value.get match
      case Success(fs) => fs
      case Failure(_: NoSuchElementException) =>
        println(s"Error: filesystem '$fsName' not found")
        return 1
      case Failure(err) =>
        println(s"Error loading filesystem '$fsName': ${err.getMessage}")
        return 1

    val sched = Executors.newScheduledThreadPool(10)
    val ec = ExecutionContext.fromExecutorService(sched)

    val vfs = new AmoebaNFS(fs, ec)

    // NFSv4 only: v4 clients connect to port 2049 directly, so nothing is published to rpcbind. NFSv3 is not
    // served; AmoebaNFS relies on the v4 server's handling of "." and ".." in READDIR and of entry names.
    val nfsSvc = new OncRpcSvcBuilder().
      withPort(2049).
      withTCP.
      withWorkerThreadIoStrategy.
      withWorkerThreadPoolSize(NfsWorkerThreads).
      build

    val exportFile = new ExportFile(new StringReader(exports))

    val nfs4 = new NFSServerV41.Builder().
      withExportTable(exportFile).
      withVfs(vfs).
      //withOperationFactory(new MDSOperationFactory).
      withOperationExecutor(new AmoebaNFSOperationExecutor(vfs)).
      build

    nfsSvc.register(new OncRpcProgram(nfs4_prot.NFS4_PROGRAM, nfs4_prot.NFS_V4), nfs4)
    nfsSvc.start()

    println("AmoebaFS NFS server started...")

    // The NFS server is meant to run indefinitely. Blocking the main thread is what keeps
    // the process alive; every worker thread in the system is a daemon thread.
    Thread.currentThread.join()

    0 // unreachable
  }



  /** A host started by startHost.
   *
   *  `stop` exists for tests that run a host in-process and must not leak its threads, stores, or
   *  ports into the next test. Production never calls it: Aspen is crash-only, and run_host blocks
   *  until the process is killed.
   */
  final case class RunningHost(host: Host, network: NetworkPlugin, client: AspenClient)
                              (stopAction: () => Unit):
    def stop(): Unit = stopAction()

  /** Where the `host` command appends its log, as well as printing it. */
  def hostLogFile(hostDir: os.Path): os.Path = hostDir / "logs" / "host.log"

  /** Starts the `host` command: blocks forever once the host is running. */
  def run_host(hostDir: os.Path, loadJars: Option[String], storeThreads: Option[Int],
               ioConfig: DeviceIo.Config = DeviceIo.Config()): Int = {
    configureLogging(Some(hostLogFile(hostDir)))
    Thread.setDefaultUncaughtExceptionHandler(logUncaughtExceptions(scribe.Logger.root))

    val h = startHost(hostDir, loadJars, storeThreads, ioConfig)

    // The storage host is meant to run indefinitely. Blocking the main thread on the IO
    // thread is what keeps the process alive; the IO thread itself is a daemon thread.
    h.network.joinIoThread()

    0 // unreachable
  }

  /** Everything run_host does short of blocking: loads the host directory's configs, builds the
   *  network and the host's client, starts the bootstrap HTTP server, and starts the host.
   *
   *  Logging is left alone so an in-process caller (a test) keeps its own configuration;
   *  run_host configures it first.
   *
   *  `loadJars` names the version directory under `<host-dir>/jars` whose user type factories the
   *  host's client is given. They are loaded before anything else is started so a bad jar fails fast.
   *
   *  `storeThreads` caps the host's store threads (StoreThreadPool's `maxThreads`); by default one per CPU.
   */
  def startHost(hostDir: os.Path,
                loadJars: Option[String] = None,
                storeThreads: Option[Int] = None,
                ioConfig: DeviceIo.Config = DeviceIo.Config()): RunningHost = {

    val userTypeFactories = loadJars.map(UserJarLoader.load(hostDir, _)).getOrElse(Nil)

    val sched = Executors.newScheduledThreadPool(3)
    val ec = ExecutionContext.fromExecutorService(sched)
    given ExecutionContext = ec

    val cfgFile = hostDir / HostConfig.configFilename

    if ! os.exists(cfgFile) then
      throw Exception(s"Host config file not found: $cfgFile")

    val hostCfg = HostConfig.loadHostConfig(cfgFile)

    // Must precede the opening of any store
    RocksDBBackend.configureResources(hostCfg.rocksdb.resourceConfig)

    val bsCfgFile = hostDir / BootstrapConfig.configFilename

    if ! os.exists(bsCfgFile) then
      throw Exception(s"Bootstrap config file not found: $bsCfgFile")

    val bootstrapCfg = BootstrapConfig.loadBootstrapConfig(bsCfgFile)

    // Keeps the host directory's copy current, so a restart starts from the refreshed placements.
    // A failed write is logged by the MetadataManager, which calls this.
    val onBootstrapConfigRefreshed: (String, BootstrapConfig.Config) => Unit = (yaml, _) =>
      atomicWrite(bsCfgFile, yaml)
      scribe.info(s"Updated bootstrap config written to $bsCfgFile")

    // One CRL per storage device. A dead CRL thread fails only its own device, which the host unloads until it
    // restarts (DeviceShutdown.crlFailed), so it does not halt the host. The CRL last opened on each device is remembered so RunningHost.stop can shut
    // down its threads. One per path: a device is loaded again only once its previous CRL has shut down
    // (LocalDevices.closingCrls), so the new one replaces it. Shutdown is idempotent, so one already shut down at an
    // unload is harmless here.
    val openedCrls = AtomicReference[Map[os.Path, CrashRecoveryLog]](Map())
    val crlFactory = new CrashRecoveryLogFactory:
      def openCRL(devicePath: os.Path, config: StorageDeviceConfig, holdsStores: Boolean): CrashRecoveryLog =
        val crl = SimpleCRL.DeviceFactory(t =>
          scribe.error(s"The CRL thread of storage device ${config.storageDeviceId} at $devicePath died. " +
                       s"The device is unloaded until the host restarts", t)
        ).openCRL(devicePath, config, holdsStores)
        openedCrls.updateAndGet(_ + (devicePath -> crl))
        crl

      def createCRL(devicePath: os.Path, config: StorageDeviceConfig, dir: os.Path): Unit =
        SimpleCRL.DeviceFactory().createCRL(devicePath, config, dir)

    val tls = TlsCredentials.fromPem(bootstrapCfg.caCertificate, hostCfg.tlsCertificate, hostCfg.tlsPrivateKey)

    val objectCacheFactory: (StoreId, ExecutionContext) => ObjectCache =
      new HostObjectCache(hostCfg.objectCacheBytes).forStore

    val (networkBridge, nnet) = createNetwork(bootstrapCfg, onBootstrapConfigRefreshed,
                                              Some((hostCfg.hostId, hostCfg.dataPort)), None, tls,
                                              Some(hostDir))

    val (client, network, _) = createAspenClient(bootstrapCfg, onBootstrapConfigRefreshed, tls,
                                                 Some((networkBridge, nnet)), None, userTypeFactories)

    networkBridge.oclient = Some(client)

    val txFinalizerFactory = new RegisteredTransactionFinalizerFactory(client)
    val txHeartbeatPeriod = Duration(1, SECONDS)
    val txRetryDelay = Duration(100, MILLISECONDS) //
    val txRetryCap = Duration(3, SECONDS)
    //val allocHeartbeatPeriod   = Duration(3, SECONDS)
    //val allocTimeout           = Duration(4, SECONDS)
    //val allocStatusQueryPeriod = Duration(1, SECONDS)

    val nodeNet = nnet.serverMessenger

    val host = new Host(
      client,
      hostCfg.hostId,
      bootstrapCfg.aspenSystemId,
      hostDir,
      ec,
      new StoreThreadPool(storeThreads.getOrElse(StoreThreadPool.DefaultThreads), ioConfig = ioConfig),
      objectCacheFactory,
      nodeNet,
      new BackgroundTaskManager(ec),
      crlFactory,
      txFinalizerFactory,
      SimpleTransactionDriver.factory(txRetryDelay, txRetryCap),
      txHeartbeatPeriod,
      CheckStorageDevicesPeriod,
      new StoreTransferManager(hostCfg.storeTransferPort, tls)
    ) with SimpleDriverRecoveryMixin

    networkBridge.ohost = Some(host)

    network.startIoThread(client)

    // Serve the bootstrap config to new hosts and clients. A BindException here propagates
    // and ends the command, which is preferable to running a host that cannot be bootstrapped from.
    val httpServer = new BootstrapHttpServer(hostCfg.httpPort,
                                             () => client.getBootstrapConfig(),
                                             () => os.read(bsCfgFile))
    httpServer.start()

    host.start()

    // Not awaited: a failed check retries in the background and must never keep the host down.
    host.reconcileEndpoint(hostCfg.address, hostCfg.dataPort, hostCfg.httpPort, hostCfg.storeTransferPort)

    // Test-only teardown, in dependency order: stop traffic, close the stores while the host's
    // event loop and the CRL can still service the close, then stop the threads they ran on.
    // Each step is attempted even if an earlier one failed.
    def stop(): Unit =
      def step(body: => Unit): Unit =
        try body
        catch case t: Throwable => scribe.warn(s"RunningHost.stop: $t")
      val timeout = Duration(30, SECONDS)
      step(network.shutdown(Duration.Zero))
      step(httpServer.stop())
      step(Await.result(Future.sequence(host.getStoreIds.map(host.closeStore)), timeout))
      step(Await.result(host.shutdown(), timeout))
      openedCrls.get.valuesIterator.foreach(crl => step(crl.shutdown()))
      step(client.shutdown())
      step(client.clientContext match
        case es: java.util.concurrent.ExecutorService => es.shutdownNow()
        case _ => ())
      step(sched.shutdownNow())

    RunningHost(host, network, client)(() => stop())
  }

  def bootstrap(bootstrapIda: IDA,
                hostDirectory: os.Path, // created if it does not already exist
                hostName: String,
                address: String, // advertised to other hosts; never bound to
                dataPort: Int,
                httpPort: Int,
                storeTransferPort: Int,
                clientConfigFile: os.Path,
                // The bootstrap device's crl-max-file-size-mb; None takes the capacity default (CrlSizingDefaults).
                // One store transaction holds at most half a stream (CrashRecoveryLog.maxTransactionBytes)
                crlFileSizeMb: Option[Int] = None): Int = {

    if isUnreachableAddress(address) then
      println(s"Warning: '$address' is not reachable from other machines. Hosts added to this " +
              "system later will not be able to connect to the bootstrap host.")

    val clientConfigDir = clientConfigFile / os.up
    val clientConfigDirDesc =
      if clientConfigDir == os.pwd then s"the current working directory $clientConfigDir"
      else s"the directory $clientConfigDir"

    // Every check runs before anything is created, so a refused bootstrap leaves nothing behind.
    if !os.isDir(clientConfigDir) then
      throw ConfigError(s"bootstrap must create $clientConfigFile but $clientConfigDirDesc does not exist")

    if !java.nio.file.Files.isWritable(clientConfigDir.toNIO) then
      throw ConfigError(s"bootstrap must create $clientConfigFile but $clientConfigDirDesc cannot be written to")

    // Another system's client config, whose credentials would be lost if overwritten
    if os.exists(clientConfigFile) then
      throw ConfigError(s"$clientConfigFile already exists")

    if os.exists(hostDirectory / HostConfig.configFilename) then
      throw ConfigError(s"$hostDirectory already contains ${HostConfig.configFilename}. " +
                        "It has already been initialized as a host root directory.")

    val storageDevicesDir = hostDirectory / StorageDeviceManager.StorageDevicesDirName
    val bootstrapDevDir = storageDevicesDir / "bootstrap-device"

    if os.exists(bootstrapDevDir) then
      throw ConfigError(s"$bootstrapDevDir already exists")

    val sched = Executors.newScheduledThreadPool(1)
    val ec = ExecutionContext.fromExecutorService(sched)
    given ExecutionContext = ec

    os.makeDir.all(bootstrapDevDir)

    val aspenSystemId = UUID.randomUUID()

    val ca = CertificateAuthority.create(aspenSystemId)

    // The host id is minted first because the certificate's subject is the host id
    val bootstrapHostId = HostId(UUID.randomUUID())
    val tlsKeyPair = CertificateAuthority.generateKeyPair()
    val tlsCert = ca.signCertificate(bootstrapHostId.uuid, tlsKeyPair.getPublic)

    val hostConfig = HostConfig(
      bootstrapHostId,
      aspenSystemId,
      hostName,
      address,
      dataPort,
      httpPort,
      storeTransferPort,
      Pem.encodeCertificate(tlsCert),
      Pem.encodePrivateKey(tlsKeyPair.getPrivate)
    )

    SecretFile.write(
      hostDirectory / HostConfig.configFilename,
      hostConfig.yamlConfig.getBytes(StandardCharsets.UTF_8)
    )

    val storageDevConfig = StorageDeviceConfig(StorageDeviceId(UUID.randomUUID()), aspenSystemId,
      crlFileSizeMb = crlFileSizeMb)

    os.write(bootstrapDevDir / StorageDeviceConfig.configFilename, storageDevConfig.yamlConfig)
    DeviceMarkers.writeOwningHost(bootstrapDevDir, bootstrapHostId)
    CrashRecoveryLog.createDeviceCrlDir(bootstrapDevDir)
    // The CRL is created before any store: a device holding stores whose CRL has no stream files has lost it
    // (CrlMissing)
    SimpleCRL.DeviceFactory().openCRL(bootstrapDevDir, storageDevConfig, holdsStores = false).shutdown()

    val bootstrapIo = new org.aspen_ddp.aspen.server.host.ThreadedDeviceIo(bootstrapDevDir,
      org.aspen_ddp.aspen.server.host.DeviceIo.Config())
    val bootstrapStores =
      for
        poolIndex <- 0 until bootstrapIda.width
      yield

        val storeId = StoreId(PoolId.BootstrapPoolId, poolIndex.toByte)
        // A fresh Live copy, live/<storeId.directoryName>.<copyId> (CopyLayout.copyName), as every create makes
        val storeRoot = CopyLayout.freshLivePath(bootstrapDevDir, storeId)
        val storeConfig = StoreConfig(storeId, StoreConfig.RocksDB(None), None, bootstrapIda, AdmissionTier.Bootstrap)

        println(s"Creating data store $storeId. Path $storeRoot")
        DefaultBackendOpener.createStore(storeConfig, storeRoot, bootstrapDevDir / StoreCreation.CreatingDirectory)
        new RocksDBBackend(storeRoot, storeId, bootstrapIo)

    // The initial metadata pool's stores start empty: created here, opened by the host
    val metadataStoreIds =
      for
        poolIndex <- 0 until bootstrapIda.width
      yield
        val storeId = StoreId(PoolId.InitialMetadataPoolId, poolIndex.toByte)
        // A fresh Live copy, live/<storeId.directoryName>.<copyId> (CopyLayout.copyName), as every create makes
        val storeRoot = CopyLayout.freshLivePath(bootstrapDevDir, storeId)
        val storeConfig = StoreConfig(storeId, StoreConfig.RocksDB(None), None, bootstrapIda, AdmissionTier.Metadata)

        println(s"Creating data store $storeId. Path $storeRoot")
        DefaultBackendOpener.createStore(storeConfig, storeRoot, bootstrapDevDir / StoreCreation.CreatingDirectory)
        storeId

    val bootstrapStorageDevice = StorageDeviceState(
      storageDevConfig.storageDeviceId,
      hostConfig.hostId,
      0L,
      0L,
      (bootstrapStores.map(_.storeId) ++ metadataStoreIds).map(storeId =>
        storeId -> StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None)
      ).toMap,
      StorageDeviceSetId.BootstrapStorageDeviceSetId
    )

    val bootstrapHost = HostState(
      hostConfig.hostId,
      hostName,
      address,
      hostConfig.dataPort,
      hostConfig.httpPort,
      hostConfig.storeTransferPort,
      Set(storageDevConfig.storageDeviceId)
    )

    // The bootstrap config lives with the host it describes rather than being handed to the
    // host process on the command line: MetadataManager rewrites this file in place as the
    // bootstrap pool moves.
    SecretFile.write(
      hostDirectory / BootstrapConfig.configFilename,
      BootstrapConfig.generateBootstrapConfig(
        aspenSystemId = aspenSystemId,
        ida = bootstrapIda,
        hostStates = List(bootstrapHost),
        storeMap = bootstrapStores.map(backend => backend.storeId -> hostConfig.hostId).toList,
        caCertificate = Pem.encodeCertificate(ca.certificate)
      ).getBytes(StandardCharsets.UTF_8)
    )

    val radicle = Bootstrap.initialize(
      aspenSystemId,
      bootstrapIda,
      bootstrapHost,
      bootstrapStorageDevice,
      bootstrapStores.toList,
      ca)

    // Every other command starts from this file, fetching the bootstrap config from the hosts
    // it caches. It holds the client's private key and is written owner-only.
    ClientConfig.write(clientConfigFile, ClientConfig.Config(
      aspenSystemId,
      ClientConfig.ClientCredentials.generate(ca),
      List(ClientConfig.BootstrapEndpoint(address, httpPort))))
    println(s"Client configuration written to $clientConfigFile")

    // Print yaml representation of Radicle Pointer
    println("# Aspen Radicle Pointer Definition")
    println("radicle:")
    println(s"    uuid:      ${radicle.id}")
    println(s"    pool-uuid: ${radicle.poolId}")

    // Released so a host started in this same process (as the tests do) can open them.
    Await.result(Future.sequence(bootstrapStores.map(_.close())), Duration(30, SECONDS))
    bootstrapIo.close()
    sched.shutdownNow()

    0
  }

  def create_pool(session: ClientSession,
                  poolName: String,
                  ida: IDA,
                  deviceSetName: String,
                  maximumStoreSize: Long,
                  maxSliceSize: Option[Int] = None,
                  backendConfig: BackendConfig = RocksDBConfig(),
                  metadataGroupName: Option[String] = None,
                  metadataPool: Boolean = false): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      setId <- client.getStorageDeviceSetId(deviceSetName)
      // A missing group name must not be mistaken for a missing device set below
      groupId <- metadataGroupName match
        case None => Future.successful(None)
        case Some(g) => client.getAllocationGroupId(g).map(Some(_)).recoverWith:
          case _: NoSuchElementException => Future.failed(GroupNotFound(g))
      poolId <-
        if metadataPool then
          client.createNewMetadataPool(poolName, ida, maxSliceSize, backendConfig, setId, maximumStoreSize)
        else
          client.createNewStoragePool(poolName, ida, maxSliceSize, backendConfig, setId, maximumStoreSize, groupId)
    yield poolId

    // Translate the known failure modes into human-readable messages. The client's retry
    // strategy unwraps StopRetrying, so the future fails with the underlying cause.
    def reportError(cause: Throwable): Unit = cause match
      // KeyAlreadyExists is how a taken name arrives from the registry's transactional
      // registration path; DuplicateRegistration comes only from Registry.register.
      case _: KeyAlreadyExists =>
        println(s"Error: a storage pool named '$poolName' already exists")
      // getStorageDeviceSetId throws this when the name is not registered.
      case e: GroupNotFound =>
        println(s"Error: allocation group '${e.name}' not found")
      case _: AspenClient.NotAMetadataGroup =>
        println(s"Error: allocation group '${metadataGroupName.getOrElse("")}' is not a metadata group")
      case _: NoSuchElementException =>
        println(s"Error: device set '$deviceSetName' not found")
      case e =>
        println(s"Error creating storage pool: ${e.getMessage}")

    awaitAndReport(f):
      case Success(poolId) =>
        println("******************************************")
        println(s"* New Pool Created: ${poolId.uuid}")
        println("******************************************")
      case Failure(err) => reportError(err)
  }

  def create_device_set(session: ClientSession,
                        name: String,
                        level: Int,
                        parentSetName: String): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    // Resolve the optional parent set name to an id before creating the new set. An empty
    // parentSetName means "no parent" (a top-level set).
    val fParent: Future[Option[StorageDeviceSetId]] =
      if parentSetName.isEmpty then
        Future.successful(None)
      else
        client.getStorageDeviceSetId(parentSetName).map(Some(_))

    val f = for
      parentOpt <- fParent
      setId <- client.createStorageDeviceSet(name, level, parentOpt)
    yield setId

    // Translate the known failure modes into human-readable messages. The client's retry
    // strategy unwraps StopRetrying, so the future fails with the underlying cause.
    def reportError(cause: Throwable): Unit = cause match
      // KeyAlreadyExists is how a taken name arrives from the registry's transactional
      // registration path; DuplicateRegistration comes only from Registry.register.
      case _: KeyAlreadyExists =>
        println(s"Error: a device set named '$name' already exists")
      case _: NoSuchElementException =>
        println(s"Error: parent device set '$parentSetName' not found")
      case e: AspenClient.InvalidDeviceSetLevel =>
        println(s"Error: ${e.getMessage}")
      case e =>
        println(s"Error creating device set: ${e.getMessage}")

    awaitAndReport(f):
      case Success(setId) =>
        println("******************************************")
        println(s"* New Device Set Created: ${setId.uuid}")
        println("******************************************")
      case Failure(err) => reportError(err)
  }

  def create_allocation_group(session: ClientSession,
                              name: String,
                              level: Int,
                              maxSliceSize: Option[Int] = None,
                              idaPolicy: IDAPolicy = IDAPolicy.ExactMatch,
                              ida: Option[IDA] = None,
                              isMetadataGroup: Boolean = false): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = client.createAllocationGroup(name, level, maxSliceSize, idaPolicy, ida, isMetadataGroup)

    // Translate the known failure mode into human-readable messages. The client's retry
    // strategy unwraps StopRetrying, so the future fails with the underlying cause.
    def reportError(cause: Throwable): Unit = cause match
      // KeyAlreadyExists is how a taken name arrives from the registry's transactional
      // registration path; DuplicateRegistration comes only from Registry.register.
      case _: KeyAlreadyExists =>
        println(s"Error: an allocation group named '$name' already exists")
      case e =>
        println(s"Error creating allocation group: ${e.getMessage}")

    awaitAndReport(f):
      case Success(groupId) =>
        println("******************************************")
        println(s"* New Allocation Group Created: ${groupId.uuid}")
        println("******************************************")
      case Failure(err) => reportError(err)
  }

  def add_pool_to_group(session: ClientSession,
                        poolName: String,
                        groupName: String): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = client.addPoolToGroup(poolName, groupName)

    // getStoragePoolId / getAllocationGroupId throw NoSuchElementException when a
    // name is not registered; translate that into a precise message.
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: pool '$poolName' or allocation group '$groupName' not found")
      case e =>
        println(s"Error adding pool to group: ${e.getMessage}")

    awaitAndReport(f):
      case Success(_) =>
        println(s"Pool '$poolName' added to allocation group '$groupName'")
      case Failure(err) => reportError(err)
  }

  def add_group_to_group(session: ClientSession,
                         sourceGroupName: String,
                         destGroupName: String): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = client.addGroupToGroup(sourceGroupName, destGroupName)

    // getAllocationGroupId throws NoSuchElementException when a name is not registered;
    // addGroup throws AllocationGroupState.InvalidLevel when the destination level is not
    // strictly greater than the source level. Translate both into precise messages.
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: allocation group '$sourceGroupName' or '$destGroupName' not found")
      case _: AllocationGroupState.InvalidLevel =>
        println(s"Error: destination group '$destGroupName' must have a higher level than source group '$sourceGroupName'")
      case e =>
        println(s"Error adding group to group: ${e.getMessage}")

    awaitAndReport(f):
      case Success(_) =>
        println(s"Allocation group '$sourceGroupName' added to allocation group '$destGroupName'")
      case Failure(err) => reportError(err)
  }

  def move_device_to_set(session: ClientSession,
                         deviceIdStr: String,
                         setRef: String): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val deviceId = StorageDeviceId(UUID.fromString(deviceIdStr))

    val f = for
      targetSetId <- resolveRef(setRef, StorageDeviceSetId(_), client.getStorageDeviceSetId)
      _           <- client.moveDeviceToSet(deviceId, targetSetId)
    yield ()

    // getStorageDevicePointer / getStorageDeviceSetPointer / getStorageDeviceSetId throw
    // NoSuchElementException for unknown ids/names; moveDevice throws NotLevelZero when the
    // target set is not level 0. Translate both into precise messages.
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: device '$deviceIdStr' or set '$setRef' not found")
      case _: StorageDeviceSetState.NotLevelZero =>
        println(s"Error: target set '$setRef' must be a level-0 (tier-0) set")
      case e =>
        println(s"Error moving device to set: ${e.getMessage}")

    awaitAndReport(f):
      case Success(_) =>
        println(s"Device '$deviceIdStr' moved to set '$setRef'")
      case Failure(err) => reportError(err)
  }

  def fail_storage_device(session: ClientSession,
                          deviceIdStr: String): Int = {

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val deviceId = StorageDeviceId(UUID.fromString(deviceIdStr))

    val f = client.failStorageDevice(deviceId)

    // getStorageDevicePointer throws NoSuchElementException for an unknown id;
    // failStorageDevice throws DeviceAlreadyFailed when the device already carries a tombstone.
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: storage device '$deviceIdStr' not found")
      case _: AspenClient.DeviceAlreadyFailed =>
        println(s"Error: storage device '$deviceIdStr' has already been declared failed")
      case e =>
        println(s"Error failing storage device: ${e.getMessage}")

    awaitAndReport(f):
      case Success(_) =>
        println(s"Storage device '$deviceIdStr' declared failed.")
        println("Its stores have been marked for rebuild onto live devices; hosts reconstruct")
        println("the lost slices from the rest of each pool. The tombstone is one-way.")
        println("Watch the marks with:")
        println(s"  show-device <client-config-file> $deviceIdStr")
      case Failure(err) => reportError(err)
  }

  def accept_rebuild_loss(session: ClientSession, storeName: String): Int = {

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val storeId = StoreId(storeName)

    awaitAndReport(client.acceptRebuildLoss(storeId)):
      case Success(_) =>
        println(s"Store $storeName may finish its rebuild without the objects its pool cannot supply.")
        println("Each is recorded in the pool's ErrorTree, so repair restores it if it becomes readable again.")
        println("Warning: once the rebuilt store is Active, every older copy of it (in a device's pending-delete")
        println("directory) is deleted, including any slices of those objects it holds. Copy it aside first to keep it.")
      case Failure(_: AspenClient.StoreNotRebuilding) =>
        println(s"Error: store $storeName is not being rebuilt")
      case Failure(err) =>
        println(s"Error accepting the rebuild loss of store $storeName: ${err.getMessage}")
  }

  private def changeDeviceStatus(session: ClientSession,
                                 deviceIdStr: String,
                                 verb: String,
                                 change: (AspenClient, StorageDeviceId) => Future[Unit])
                                (onSuccess: StorageDeviceState => Unit): Int = {

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val deviceId = StorageDeviceId(UUID.fromString(deviceIdStr))

    val f = change(client, deviceId).flatMap(_ => client.getStorageDeviceState(deviceId))

    // getStorageDevicePointer throws NoSuchElementException for an unknown id
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: storage device '$deviceIdStr' not found")
      case _: AspenClient.DeviceFailed =>
        println(s"Error: storage device '$deviceIdStr' has been declared failed")
      case e: AspenClient.ShutdownWouldBreakPool =>
        println(s"Error: refusing to shut down storage device '$deviceIdStr': pool ${e.poolId.uuid} would be left")
        println("with fewer stores on operational devices than its write threshold, and could no longer be written.")
        println("Transfer some of its stores off this device, or restart other shut-down devices, first.")
      case e =>
        println(s"Error trying to $verb storage device: ${e.getMessage}")

    awaitAndReport(f):
      case Success(state) =>
        println(s"Storage device '$deviceIdStr' status: ${state.status}")
        onSuccess(state)
        println("Watch progress with:")
        println(s"  show-device <client-config-file> $deviceIdStr")
        println("The command is idempotent. If the status does not progress, run it again.")
      case Failure(err) => reportError(err)
  }

  def shutdown_device(session: ClientSession,
                      deviceIdStr: String): Int =
    changeDeviceStatus(session, deviceIdStr, "shut down", _.shutdownStorageDevice(_)): _ =>
      println("The host closes the device's stores, then the status becomes Shutdown.")
      println("The disk may be removed once the status reads Shutdown.")

  def restart_device(session: ClientSession,
                     deviceIdStr: String): Int =
    changeDeviceStatus(session, deviceIdStr, "restart", _.restartStorageDevice(_)): _ =>
      println("The host reopens the device's stores and the status becomes Operational.")

  def migrate_pool(session: ClientSession,
                   poolRef: String,
                   setRef: String): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      poolId      <- resolveRef(poolRef, PoolId(_), client.getStoragePoolId)
      targetSetId <- resolveRef(setRef, StorageDeviceSetId(_), client.getStorageDeviceSetId)
      _           <- client.migratePoolToSet(poolId, targetSetId)
    yield ()

    // getStoragePoolId / getStorageDeviceSetId / getStoragePoolPointer /
    // getStorageDeviceSetPointer all throw NoSuchElementException for unknown names and ids.
    def reportError(cause: Throwable): Unit = cause match
      case _: NoSuchElementException =>
        println(s"Error: pool '$poolRef' or set '$setRef' not found")
      case e =>
        println(s"Error starting pool migration: ${e.getMessage}")

    awaitAndReport(f):
      case Success(_) =>
        println(s"Migration of pool '$poolRef' to set '$setRef' started. " +
          s"Track progress with: show-pool $poolRef")
      case Failure(err) => reportError(err)

  def add_host(session: ClientSession,
               hostDirectory: os.Path,
               hostName: String,
               address: String,
               dataPort: Int,
               httpPort: Int,
               storeTransferPort: Int): Int = {

    configureLogging()

    if isUnreachableAddress(address) then
      println(s"Warning: '$address' is not reachable from other machines. Other hosts in this " +
              "system will not be able to connect to this one.")

    val hostDir = hostDirectory

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = HostManager.createHost(
      client, hostDir, session.bootstrapYaml, session.bootstrapConfig.aspenSystemId,
      hostName, address, dataPort, httpPort, storeTransferPort)

    def reportError(cause: Throwable): Unit = cause match
      case e: HostManager.HostAlreadyConfigured =>
        println(s"Error: ${e.directory} already contains ${HostConfig.configFilename}")
        println("It has already been initialized as a host root directory.")
      case e: HostManager.DirectorySetupFailed =>
        println(s"Error: could not prepare host directory ${e.directory}: ${e.getCause.getMessage}")
        println("No host was registered.")
      case e: HostManager.CertificateCreationFailed =>
        println(s"Error: could not create a TLS certificate for the new host: ${e.getCause.getMessage}")
        println("No host was registered. Re-run this command to try again.")
      // KeyAlreadyExists is how a taken name arrives from the registry's transactional
      // registration path; DuplicateRegistration comes only from Registry.register.
      case _: KeyAlreadyExists =>
        println(s"Error: a host named '$hostName' is already registered")
        println(s"$hostDir was prepared but no host was registered. Re-run with an unused name.")
      case e: HostManager.ConfigWriteFailed =>
        println(s"Error: host ${e.hostId.uuid} was registered but writing ${e.configFile} failed: ${e.getCause.getMessage}")
        println(s"Host '$hostName' exists in the system, but $hostDir is incomplete and the host")
        println("cannot be started until it is finished. Re-running this command will not fix it:")
        println(s"the name '$hostName' is now taken, so a second run fails. Instead, create")
        println(s"${e.configFile} with exactly these contents:")
        println("WARNING: the contents below include the host's TLS private key. Do not paste them")
        println("into logs or tickets, and create the file with owner-only permissions (chmod 600).")
        print(e.hostConfig.yamlConfig)
      case e =>
        println(s"Error adding host: ${e.getMessage}")

    awaitAndReport(f):
      case Success(hostId) =>
        println(s"Created host '$hostName' (${hostId.uuid}) at $hostDir")
        // A host with no storage devices is registered but has nothing to serve, so name the
        // next step rather than leaving the operator with a host that silently does nothing.
        println("It owns no storage devices yet. Add one with create-storage-device, then start")
        println(s"the host with:  host $hostDir")
      case Failure(err) => reportError(err)
  }

  def create_storage_device(session: ClientSession,
                            hostDirectory: os.Path,
                            deviceName: String,
                            setRef: String): Int = {

    configureLogging()

    val hostConfigFile = hostDirectory / HostConfig.configFilename

    if !os.isFile(hostConfigFile) then
      println(s"Error: host configuration file not found: $hostConfigFile")
      1
    else
      val hostCfg = HostConfig.loadHostConfig(hostConfigFile)

      // The device directory is required to sit at a fixed location, so the CLI takes the
      // bare name. The <device-name> validator already rejects everything path-shaped, so
      // this always resolves to a direct child; StorageDeviceManager's containment check is
      // a second line of defence for its non-CLI callers rather than the mechanism here.
      val deviceDirectory = StorageDeviceManager.deviceDirectory(hostDirectory, deviceName)

      val (client, network, radicle) = createAspenClient(session)

      network.startIoThread(client)

      given ExecutionContext = client.clientContext

      val f = for
        setId    <- resolveRef(setRef, StorageDeviceSetId(_), client.getStorageDeviceSetId)
        deviceId <- StorageDeviceManager.createStorageDevice(
                      client, hostCfg, hostDirectory, deviceDirectory,
                      setId, session.bootstrapConfig.aspenSystemId)
      yield deviceId

      def reportError(cause: Throwable): Unit = cause match
        case e: StorageDeviceManager.WrongAspenSystem =>
          println(s"Error: host config belongs to Aspen system ${e.found}, not ${e.expected}")
        case e: StorageDeviceManager.DeviceDirectoryNotUnderHost =>
          println(s"Error: ${e.directory} must be a direct child of ${e.expectedParent}")
        case e: StorageDeviceManager.DeviceDirectoryNotFound =>
          println(s"Error: storage device directory does not exist: ${e.directory}")
          println("The directory must be provisioned before this command is run.")
        case e: StorageDeviceManager.DeviceAlreadyConfigured =>
          println(s"Error: ${e.directory} already contains ${StorageDeviceConfig.configFilename}")
        // Both ConfigWriteFailed arms leave a committed registration with no directory behind
        // it. There is no device-removal command or client API, so the only executable remedy
        // is to move the orphan out of the set: while it remains in the set's memberDevices,
        // StorageDeviceSetState.selectFromDevices may hand it to createNewStoragePool, placing
        // a store on a device no host will load (Host.tryLoadDevice needs the config
        // file). move-device-to-set removes it from the source set, so a level-0 quarantine set
        // that is assigned no pools takes it out of circulation.
        case e: StorageDeviceManager.ConfigWriteFailed if e.getCause.isInstanceOf[FileAlreadyExistsException] =>
          println(s"Error: ${e.configFile} was created by another caller while device ${e.storageDeviceId.uuid} was being registered.")
          println("Do NOT write that file by hand -- it belongs to another device.")
          println(s"Device ${e.storageDeviceId.uuid} owns no directory and cannot be used, but remains a member of set '$setRef'")
          println("and may be selected for pool placement. Quarantine it with:")
          println(s"  move-device-to-set ${e.storageDeviceId.uuid} <quarantine-level-0-set>")
        case e: StorageDeviceManager.ConfigWriteFailed =>
          println(s"Error: device ${e.storageDeviceId.uuid} was registered but writing ${e.configFile} failed: ${e.getCause.getMessage}")
          // The rollback at StorageDeviceManager's write site is best-effort (a failed delete
          // is swallowed), so a surviving file may be either ours -- partial or empty, and
          // safe to replace -- or a newer registration's, if the delete succeeded and another
          // caller then claimed the directory. The device id inside it is the discriminator.
          println(s"Check whether ${e.configFile} exists. If it exists and does not name device")
          println(s"${e.storageDeviceId.uuid}, it belongs to another device: leave it alone.")
          println("Otherwise create or replace it with exactly these contents:")
          print(StorageDeviceConfig(e.storageDeviceId, session.bootstrapConfig.aspenSystemId).yamlConfig)
          println(s"If you do not, device ${e.storageDeviceId.uuid} remains a member of set '$setRef' with no")
          println("directory and may be selected for pool placement. Quarantine it with:")
          println(s"  move-device-to-set ${e.storageDeviceId.uuid} <quarantine-level-0-set>")
        case _: StorageDeviceSetState.NotLevelZero =>
          println(s"Error: device set '$setRef' must be a level-0 (tier-0) set")
        case _: NoSuchElementException =>
          println(s"Error: host '${hostCfg.name}' (${hostCfg.hostId.uuid}) or device set '$setRef' not found")
        case e =>
          println(s"Error creating storage device: ${e.getMessage}")

      awaitAndReport(f):
        case Success(deviceId) =>
          println(s"Created storage device ${deviceId.uuid} at $deviceDirectory")
          // Best-effort nudge so the host loads the device now rather than on its next periodic
          // storage-device check. Losing it costs at most one check period and is never a
          // requirement, so nothing here may fail the command. main's drainAndShutdown is what
          // gives the message its chance to leave the process.
          client.sendHostMessage(CheckStorageDevice(hostCfg.hostId, client.clientId, deviceId))
          // A dealer socket accepts a send whether or not the peer is up, so a registered but
          // unreachable host reaches here too. Promise nothing beyond the handoff and name
          // both fallbacks.
          println(s"A running host should load the device shortly, or within " +
                  s"$CheckStorageDevicesPeriod if the notification is lost. A host that is " +
                  "down loads the device when it next starts.")
        case Failure(err) => reportError(err)
  }

  def transfer_store(session: ClientSession,
                     storeName: String,
                     targetDeviceIdStr: String,
                     force: Boolean = false): Int = {

    configureLogging()

    val (client, network, radicle) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val storeId = StoreId(storeName)
    val targetDeviceId = StorageDeviceId(UUID.fromString(targetDeviceIdStr))

    // Validate the pool and target device exist before attempting the transfer. Each
    // lookup is recovered individually so we can report precisely which argument is
    // invalid rather than failing with an opaque error.
    def lookupPoolState: Future[Either[String, StoragePoolState]] =
      client.getStoragePoolState(storeId.poolId)
        .map(Right(_))
        .recover:
          case _: Throwable => Left(f"Storage pool ${storeId.poolId.uuid} not found")

    def lookupTargetDevice: Future[Either[String, StorageDeviceState]] =
      client.getStorageDeviceState(targetDeviceId)
        .map(Right(_))
        .recover:
          case _: Throwable => Left(f"Target storage device ${targetDeviceIdStr} not found")

    // The same admission rule every automatic initiator uses. It needs to know which hosts are
    // online, which a client only learns from a relay host after it starts, so wait for that
    // rather than checking against an empty answer.
    def awaitLiveness: Future[Boolean] =
      val timedOut = Promise[Boolean]()
      client.backgroundTaskManager.schedule(LivenessTimeout)(timedOut.trySuccess(false))
      Future.firstCompletedOf(List(client.hostLivenessReady.map(_ => true), timedOut.future))

    def safeStart: Future[Either[String, Unit]] =
      awaitLiveness.flatMap:
        case false =>
          Future.successful(Left(
            "Could not determine which hosts are online. Retry, or use --force to skip the safety check"))
        case true =>
          TransferStarter.start(client, storeId, targetDeviceId).map:
            case StartResult.Started => Right(())
            case StartResult.Rejected => Left(
              "The transfer is not safe right now: the store is not Active, the destination host is " +
              "offline, or moving it would take the pool below its redundancy floor. " +
              "Use --force to transfer anyway")
            // --force is not suggested: it skips this check, but the store still would not fit
            case StartResult.NoRoom => Left(
              "The target device does not have room for the store beside the stores it is already receiving. " +
              "Choose another device")
            case StartResult.RolledBack => Left(
              "A competing transfer took the pool to its redundancy floor, so this transfer was " +
              "rolled back. Retry later, or use --force to transfer anyway")

    // transferStore atomically writes the store TransferringOut in its current
    // device's entry and TransferringIn in the target device's, then nudges the destination
    // host with a CheckStorageDevice message so it begins the transfer immediately
    // rather than waiting for its next device-state poll.
    //
    // Left carries a pre-flight validation failure; Right means the transfer was
    // successfully initiated. The whole chain is a single future so it can be awaited --
    // returning before it completes would let the process exit before the transfer is
    // ever requested.
    val f: Future[Either[String, Unit]] = for
      ePoolState   <- lookupPoolState
      eDeviceState <- lookupTargetDevice
      result       <- (ePoolState, eDeviceState) match
                        case (Left(msg), _) => Future.successful(Left(msg))
                        case (_, Left(msg)) => Future.successful(Left(msg))
                        case (Right(poolState), Right(_)) =>
                          if storeId.poolIndex < 0 || storeId.poolIndex >= poolState.stores.length then
                            Future.successful(Left(
                              f"Invalid store index ${storeId.poolIndex} for pool " +
                              f"${storeId.poolId.uuid} (pool has ${poolState.stores.length} stores)"))
                          else
                            val sourceDeviceId = poolState.stores(storeId.poolIndex).storageDeviceId
                            if sourceDeviceId == targetDeviceId then
                              Future.successful(Left(
                                f"Source and destination devices are the same " +
                                f"(${targetDeviceIdStr}); nothing to transfer"))
                            else
                              client.getStorageDeviceState(sourceDeviceId).flatMap: source =>
                                val rebuilding = source.stores.get(storeId)
                                  .exists(_.status == StorageDeviceState.StoreStatus.Rebuilding)
                                if rebuilding then
                                  // Nothing is served from a store being rebuilt, so moving it cannot take the pool
                                  // below its redundancy floor: its rebuild starts afresh on the target
                                  // (rebuild-process 4.2)
                                  println(s"Store $storeName is being rebuilt: re-placing its rebuild on the target")
                                  client.replaceRebuild(storeId, targetDeviceId).map(Right(_))
                                else if force then
                                  // An operator override. It skips TransferSafety and the post-start
                                  // rollback, so it can leave the pool below its redundancy floor.
                                  println("--force given: the transfer is not being checked for safety")
                                  client.transferStore(storeId, targetDeviceId).map(Right(_))
                                else
                                  safeStart
    yield result

    Await.ready(f, Duration(30, SECONDS)).value.get match
      case Success(Right(_)) =>
        println(f"Store Transfer Initiated: Store: ${storeName} -> Device: ${targetDeviceIdStr}")
        0
      case Success(Left(msg)) =>
        println(f"Store Transfer Failed: $msg")
        1
      case Failure(err) =>
        println(f"Store Transfer Failed: ${err.getMessage}")
        1
  }

  def rebalance(session: ClientSession, setIdStr: String): Int =
    configureLogging()

    val (client, network, radicle) = createAspenClient(session)
    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val setId = StorageDeviceSetId(UUID.fromString(setIdStr))

    val f = RebalancingDurableService.rebalanceStorageDeviceSet(client, setId)

    awaitAndReport(f):
      case Success(_) =>
        println(s"Rebalance enrolled for storage device set $setIdStr")
      case Failure(err) =>
        println(s"Rebalance failed to enroll: ${err.getMessage}")

  private val EventTimeFormat: java.time.format.DateTimeFormatter =
    java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(java.time.ZoneOffset.UTC)

  /** An ISO-8601 instant given to --since or --until */
  private[cmdline] def parseEventTime(s: String): Either[String, java.time.Instant] =
    try Right(java.time.Instant.parse(s))
    catch
      case _: java.time.format.DateTimeParseException =>
        Left(s"'$s' is not an ISO-8601 instant such as 2026-11-27T20:14:03Z")

  /** The smallest HLC timestamp of the instant's millisecond */
  private[cmdline] def eventTimeToHLC(t: java.time.Instant): HLCTimestamp =
    HLCTimestamp(t.toEpochMilli << 16)

  /** The largest HLC timestamp of the instant's millisecond, so that an inclusive upper bound covers all of it */
  private[cmdline] def eventTimeToHLCUpperBound(t: java.time.Instant): HLCTimestamp =
    HLCTimestamp((t.toEpochMilli << 16) | 0xFFFFL)

  /** The event log line of `e`: instant, type name (or UUID), description. `decoded` is None when the type has no
   *  registered EventFactory, `name` None when it has no registered factory name. */
  private[cmdline] def formatEventLine(e: EventLogEntry, decoded: Option[Event], name: Option[String]): String =
    val when = EventTimeFormat.format(java.time.Instant.ofEpochMilli(e.timestamp.wallTime))
    decoded match
      case None => s"$when  ${e.typeUUID} (no factory, ${e.data.length} bytes)"
      case Some(ev) =>
        val d = ev.describe
        s"$when  ${name.getOrElse(e.typeUUID.toString)}  ${if d.isEmpty then s"${e.data.length} bytes" else d}"

  /** Prints the system event log. The type filter is applied here, so the limit is applied after it. */
  def event_log(session: ClientSession,
                since: Option[HLCTimestamp],
                until: Option[HLCTimestamp],
                eventType: Option[UUID],
                limit: Option[Int],
                timeout: FiniteDuration = EventLogReader.DefaultReadTimeout): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val from = since.getOrElse(EventLogReader.Earliest)
    val f = eventType match
      case None => client.readSystemEvents(from, until, limit, timeout)
      case Some(t) =>
        client.readSystemEvents(from, until, None, timeout).map: entries =>
          val matching = entries.filter(_.typeUUID == t)
          limit.fold(matching)(matching.take)

    // The read fails by itself at its timeout; the margin only keeps Await from beating it to it
    awaitAndReport(f, timeout + EventLogAwaitMargin):
      case Success(entries) =>
        entries.foreach: e =>
          val name = client.typeRegistry.getType[RegisteredTypeFactory](e.typeUUID)
            .map(_.getClass.getSimpleName.stripSuffix("$"))
          println(formatEventLine(e, client.decodeSystemEvent(e), name))
      case Failure(err) =>
        println(s"Could not read the event log: ${err.getMessage}")

  def event_log_observers(session: ClientSession): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)

    awaitAndReport(client.listSystemEventObservers()):
      case Success(observers) =>
        if observers.isEmpty then
          println("No event log observers")
        else
          observers.foreach(o => println(s"${o.factoryType}  config: ${o.config.length} bytes"))
      case Failure(err) =>
        println(s"Could not list the event log observers: ${err.getMessage}")

  def event_log_observer_change(session: ClientSession,
                                factoryStr: String,
                                configFile: Option[os.Path],
                                add: Boolean): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)

    val factory = UUID.fromString(factoryStr)
    val config = configFile.map(os.read.bytes).getOrElse(Array.empty[Byte])

    val f = if add then client.addSystemEventObserver(factory, config)
            else client.removeSystemEventObserver(factory, config)

    awaitAndReport(f):
      case Success(_) =>
        println(s"Event log observer $factory ${if add then "added" else "removed"}")
      case Failure(err) =>
        println(s"Could not ${if add then "add" else "remove"} the event log observer: ${err.getMessage}")

  /** Display the automatic rebalancing period, or set it. checkConfig has already rejected a
   *  malformed period, so the Left branch here is belt and braces. */
  def systemRebalancePeriod(session: ClientSession,
                            period: Option[String],
                            unit: Option[String]): Int =
    configureLogging()

    val (client, network, radicle) = createAspenClient(session)
    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    parseRebalancePeriod(period, unit) match
      case Left(msg) =>
        println(s"Invalid period: $msg")
        1

      case Right(None) =>
        awaitAndReport(RebalancingDurableService.getAutoRebalanceStatus(client)):
          case Success((current, lastSweep)) =>
            println(formatRebalanceStatus(current, lastSweep))
          case Failure(err) =>
            println(s"Could not read the rebalance period: ${err.getMessage}")

      case Right(Some(d)) =>
        awaitAndReport(RebalancingDurableService.setAutoRebalancePeriod(client, d)):
          case Success(_) =>
            println(s"Automatic rebalancing period set to ${formatRebalancePeriod(d)}")
          case Failure(err) =>
            println(s"Could not set the rebalance period: ${err.getMessage}")

  /** Resolve a user-supplied entity reference that may be either a UUID or a name.
   *  If `ref` parses as a UUID it is wrapped via `byUuid`; otherwise it is looked up
   *  by name via `byName`. */
  private[cmdline] def resolveRef[A](ref: String,
                                     byUuid: UUID => A,
                                     byName: String => Future[A]): Future[A] =
    try
      val uuid = UUID.fromString(ref)
      Future.successful(byUuid(uuid))
    catch
      case _: IllegalArgumentException => byName(ref)

  /** Resolve a related entity's display name, best-effort. Any failure (missing
   *  reference, read error) yields None so a `show` command still succeeds using the
   *  raw UUID as a fallback. */
  private def optName[A](f: Future[A])(name: A => String)
                        (using ExecutionContext): Future[Option[String]] =
    f.map(a => Some(name(a))).recover { case _ => None }

  private[cmdline] def formatHostState(s: HostState): String =
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Host: ${s.name}"
    lines += s"  UUID:                ${s.hostId.uuid}"
    lines += s"  Address:             ${s.address}"
    lines += s"  Data Port:           ${s.dataPort}"
    lines += s"  HTTP Port:           ${s.httpPort}"
    lines += s"  Store Transfer Port: ${s.storeTransferPort}"
    if s.storageDevices.isEmpty then
      lines += "  Storage Devices:     none"
    else
      lines += "  Storage Devices:"
      s.storageDevices.toList.map(_.uuid.toString).sorted.foreach: d =>
        lines += s"    $d"
    lines.mkString("\n")

  /** Validates the advertised address of a host being created. Returns None if the address is
   *  usable, or Some(message) explaining why it is not.
   *
   *  This is the host component of the endpoints QuicNet dials, so anything that would
   *  corrupt it is rejected here rather than surfacing later as an unexplained connect failure. Nothing is resolved: a system may
   *  well be bootstrapped before its DNS entry exists.
   */
  private[cmdline] def validateHostAddress(address: String): Option[String] =
    val colons = address.count(_ == ':')
    if address.trim.isEmpty then
      Some("Address must not be empty")
    else if address.exists(_.isWhitespace) then
      Some("Address must not contain whitespace")
    else if address.contains("://") then
      Some("Address must not include a URI scheme; pass just the host (e.g. 10.0.0.5)")
    else if address.startsWith("[") && address.endsWith("]") && colons > 0 then
      None // bracketed IPv6 literal
    else if colons == 1 then
      Some("Address must not include a port; use --data-port/--http-port/--store-transfer-port")
    else if colons > 1 then
      Some("IPv6 literals must be bracketed, e.g. [fd00::5]")
    else
      None

  /** True for addresses no other machine can reach: loopback and the bind wildcard.
   *
   *  Not an error -- a single-machine demo system is a legitimate use -- but worth saying out
   *  loud, since an unreachable address is invisible until the second host fails to connect.
   */
  private[cmdline] def isUnreachableAddress(address: String): Boolean =
    val a = address.toLowerCase
    a == "localhost" || a.startsWith("127.") || a == "::1" || a == "[::1]" ||
      a == "0.0.0.0" || a == "[::]"

  /** Parse a byte count with an optional K, M, G or T binary suffix */
  private[cmdline] def parseByteSize(s: String): Either[String, Long] =
    val t = s.trim
    val (digits, shift) = t.lastOption.map(_.toUpper) match
      case Some('K') => (t.init, 10)
      case Some('M') => (t.init, 20)
      case Some('G') => (t.init, 30)
      case Some('T') => (t.init, 40)
      case _ => (t, 0)
    if digits.isEmpty || !digits.forall(_.isDigit) then
      Left(s"Invalid size '$s': expected a byte count with an optional K, M, G or T suffix")
    else
      Try(digits.toLong).toOption.filter(n => n <= (Long.MaxValue >> shift)).map(_ << shift) match
        case Some(v) => Right(v)
        case None => Left(s"Size '$s' is too large")

  /** One line describing a disk */
  private[cmdline] def formatDiskInfo(d: DiskInfo): String =
    val g = d.geometry
    s"${d.name}  ${formatBytes(g.size)}  block ${g.logicalBlockSize}  object ${g.blockObjectSize}  ${d.diskId}"

  /** Format a byte count using binary units (powers of 1024). Sub-KiB values are
   *  rendered as whole bytes; larger values use one decimal place and the largest
   *  unit that keeps the value >= 1.0. */
  private[cmdline] def formatBytes(n: Long): String =
    val units = Array("KiB", "MiB", "GiB", "TiB", "PiB")
    if n < 1024L then
      s"$n B"
    else
      var value = n.toDouble / 1024.0
      var idx = 0
      while value >= 1024.0 && idx < units.length - 1 do
        value /= 1024.0
        idx += 1
      f"$value%.1f ${units(idx)}"

  /** Parse the period arguments of `system-rebalance-period`.
   *
   *  `Right(None)` means no period was supplied: the display form. `Right(Some(d))` is the
   *  period to set, where zero disables automatic rebalancing. `Left` carries a message fit
   *  to show the user.
   *
   *  A missing period with a present unit cannot occur -- scopt fills positional arguments in
   *  order -- and is treated as the display form rather than given its own error. */
  private[cmdline] def parseRebalancePeriod(period: Option[String],
                                            unit: Option[String]): Either[String, Option[Duration]] =
    (period, unit) match
      case (None, _) =>
        Right(None)

      case (Some(p), _) if p.equalsIgnoreCase("disabled") =>
        if unit.isDefined then Left("'disabled' takes no unit")
        else Right(Some(Duration.Zero))

      case (Some(_), None) =>
        Left("a unit is required: minutes, hours, or days")

      case (Some(p), Some(u)) =>
        for
          count <- p.toLongOption.toRight("period must be a whole number")
          _ <- if count < 0 then Left("period must not be negative") else Right(())
          timeUnit <- u.toLowerCase match
                        case "minute" | "minutes" => Right(MINUTES)
                        case "hour" | "hours" => Right(HOURS)
                        case "day" | "days" => Right(DAYS)
                        case other => Left(s"unknown unit '$other': expected minutes, hours, or days")
          _ <- checkDurationRange(count, timeUnit)
        yield Some(Duration(count, timeUnit))

  /** Duration(count, unit) throws IllegalArgumentException if the result exceeds ~292 years
   *  (2^63-1 nanoseconds). Check the range before constructing the Duration. */
  private def checkDurationRange(count: Long, unit: java.util.concurrent.TimeUnit): Either[String, Unit] =
    val maxDays = 106751L
    val exceedsLimit = unit match
      case DAYS => count > maxDays
      case HOURS => count > maxDays * 24
      case MINUTES => count > maxDays * 24 * 60
      case _ => false
    if exceedsLimit then Left(s"period is too large (maximum ~292 years)")
    else Right(())

  /** Render an automatic rebalancing period using the largest unit that divides it evenly.
   *  A display helper in the mould of formatBytes. */
  private[cmdline] def formatRebalancePeriod(d: Duration): String =
    val minutes = d.toMinutes
    if minutes == 0 then "disabled"
    else if minutes % (60 * 24) == 0 then pluralUnits(minutes / (60 * 24), "day")
    else if minutes % 60 == 0 then pluralUnits(minutes / 60, "hour")
    else pluralUnits(minutes, "minute")

  private def pluralUnits(n: Long, unit: String): String =
    if n == 1 then s"$n $unit" else s"$n ${unit}s"

  /** Render a wall-clock millisecond value in the local time zone. */
  private[cmdline] def formatWallTime(millis: Long): String =
    java.time.Instant.ofEpochMilli(millis)
      .atZone(java.time.ZoneId.systemDefault())
      .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))

  /** The display form of `system-rebalance-period`. The next-sweep line is omitted when
   *  automatic rebalancing is disabled, because there is no next sweep to report. */
  private[cmdline] def formatRebalanceStatus(period: Duration, lastSweep: HLCTimestamp): String =
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Automatic rebalancing period: ${formatRebalancePeriod(period)}"
    if lastSweep == HLCTimestamp.Zero then
      lines += "Last sweep:                   never"
      if period > Duration.Zero then
        lines += "Next sweep due:               next poll"
    else
      lines += s"Last sweep:                   ${formatWallTime(lastSweep.wallTime)}"
      if period > Duration.Zero then
        lines += s"Next sweep due:               ${formatWallTime(lastSweep.wallTime + period.toMillis)}"
    lines.mkString("\n")

  private[cmdline] def formatDeviceState(s: StorageDeviceState,
                                         hostName: Option[String],
                                         setName: Option[String]): String =
    val host = hostName.getOrElse(s.hostId.uuid.toString)
    val set  = setName.getOrElse(s.storageDeviceSet.uuid.toString)
    val pct  = if s.totalSize > 0 then s.currentUsage.toDouble / s.totalSize * 100.0 else 0.0
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Storage Device: ${s.storageDeviceId.uuid}"
    lines += s"  Status:     ${s.status}"
    lines += (s.health match
      case StorageDeviceState.HealthStatus.Healthy => "  Health:     Healthy"
      case StorageDeviceState.HealthStatus.Hung =>
        s"  Health:     Hung since ${formatWallTime(s.healthSince.wallTime)} (${s.healthEvidence})")
    lines += s"  Host:       $host (${s.hostId.uuid})"
    lines += s"  Device Set: $set (${s.storageDeviceSet.uuid})"
    lines += f"  Usage:      ${formatBytes(s.currentUsage)} / ${formatBytes(s.totalSize)} ($pct%.1f%%)"
    if s.stores.isEmpty then
      lines += "  Stores:     none"
    else
      lines += "  Stores:"
      s.stores.toList.sortBy(_._1.toString).foreach: (storeId, entry) =>
        val xfer = entry.transferDevice.map(d => s" -> ${d.uuid}").getOrElse("")
        lines += s"    $storeId  ${entry.status}$xfer"
    lines.mkString("\n")

  private[cmdline] def formatPoolState(s: StoragePoolState, setName: Option[String]): String =
    val set = setName.getOrElse(s.storageDeviceSet.uuid.toString)
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Pool: ${s.name}"
    lines += s"  UUID:         ${s.poolId.uuid}"
    lines += s"  IDA:          ${s.ida}"
    lines += s"  Max Slice Sz: ${s.maxSliceSize.map(_.toString).getOrElse("unbounded")}"
    lines += s"  Max Obj Size: ${s.maxObjectSize.map(_.toString).getOrElse("unbounded")}"
    lines += s"  Meta Pool:    ${if s.isMetadataPool then "yes" else "no"}"
    lines += s"  Device Set:   $set (${s.storageDeviceSet.uuid})"
    s.migration.foreach: m =>
      lines += s"  Migration:    ${m.status} -> ${m.targetSet.uuid}"
    lines += s"  Usage:        ${formatBytes(s.currentUsage)}"
    lines += s"  Max Store Sz: ${if s.maximumStoreSize == 0 then "unbounded" else formatBytes(s.maximumStoreSize)}"
    if s.allocationGroups.isEmpty then
      lines += "  Alloc Groups: none"
    else
      lines += "  Alloc Groups:"
      s.allocationGroups.foreach: g =>
        lines += s"    $g"
    if s.stores.isEmpty then
      lines += "  Stores:       none"
    else
      lines += "  Stores:"
      s.stores.zipWithIndex.foreach: (entry, i) =>
        lines += s"    [$i] host ${entry.hostId.uuid}  device ${entry.storageDeviceId.uuid}"
    lines.mkString("\n")

  private[cmdline] def formatDeviceSetState(s: StorageDeviceSetState,
                                            parentName: Option[String]): String =
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Device Set: ${s.name}"
    lines += s"  UUID:     ${s.setId.uuid}"
    lines += s"  Level:    ${s.level}"
    val parent = s.parent match
      case None    => "none"
      case Some(p) => s"${parentName.getOrElse(p.uuid.toString)} (${p.uuid})"
    lines += s"  Parent:   $parent"
    if s.memberDevices.isEmpty then
      lines += "  Member Devices: none"
    else
      lines += "  Member Devices:"
      s.memberDevices.foreach(d => lines += s"    ${d.uuid}")
    if s.memberSets.isEmpty then
      lines += "  Member Sets:    none"
    else
      lines += "  Member Sets:"
      s.memberSets.foreach(m => lines += s"    ${m.uuid}")
    if s.assignedPools.isEmpty then
      lines += "  Assigned Pools: none"
    else
      lines += "  Assigned Pools:"
      s.assignedPools.foreach(p => lines += s"    ${p.uuid}")
    lines += s"  Pending Transfers: ${s.pendingTransfers.length}"
    lines.mkString("\n")

  private[cmdline] def formatAllocationGroupState(s: AllocationGroupState): String =
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Allocation Group: ${s.name}"
    lines += s"  UUID:  ${s.groupId.uuid}"
    lines += s"  Level: ${s.level}"
    lines += s"  IDA Policy: ${s.idaPolicy}"
    lines += s"  IDA: ${s.ida.map(_.toString).getOrElse("any")}"
    lines += s"  Metadata group: ${if s.isMetadataGroup then "yes" else "no"}"
    lines += s"  Usage: ${formatBytes(s.currentUsage)} / ${formatBytes(s.maximumSize)}"
    lines += s"  Max Slice Size:  ${s.maxSliceSize.map(_.toString).getOrElse("unbounded")}"
    lines += s"  Max Object Size: ${s.maxObjectSize.map(_.toString).getOrElse("unbounded")}"
    if s.members.isEmpty then
      lines += "  Members: none"
    else
      lines += "  Members:"
      s.members.foreach: m =>
        lines += s"    ${m.memberType} ${m.uuid}  ${formatBytes(m.currentUsage)} / ${formatBytes(m.maximumSize)}"
    if s.parentGroups.isEmpty then
      lines += "  Parent Groups: none"
    else
      lines += "  Parent Groups:"
      s.parentGroups.foreach(p => lines += s"    ${p.uuid}")
    lines.mkString("\n")

  def list_devices(session: ClientSession, hostname: String): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    // Resolve the host first. A NoSuchElementException during host resolution means the
    // hostname the user supplied does not exist; map it to a distinct error so a later
    // missing device/set (corrupted metadata) is not mislabeled as "host not found".
    val fHostState: Future[HostState] =
      (for
        hostId    <- client.getHostId(hostname)
        hostState <- client.getHostState(hostId)
      yield hostState).recoverWith:
        case _: NoSuchElementException => Future.failed(HostNotFound(hostname))

    // Fetch each device's state, then resolve the (deduplicated) set ids to names for display.
    val f = for
      hostState <- fHostState
      devStates <- Future.sequence(hostState.storageDevices.toList.map(client.getStorageDeviceState))
      setIds     = devStates.map(_.storageDeviceSet).distinct
      setStates <- Future.sequence(setIds.map(client.getStorageDeviceSetState))
      setNameMap = setStates.map(s => s.setId -> s.name).toMap
    yield
      devStates.map { ds =>
        val setName  = setNameMap.getOrElse(ds.storageDeviceSet, ds.storageDeviceSet.uuid.toString)
        val capacity = formatBytes(ds.totalSize)
        val pct      = if ds.totalSize > 0 then ds.currentUsage.toDouble / ds.totalSize * 100.0 else 0.0
        (ds.storageDeviceId.uuid.toString, setName, capacity, pct)
      }.sortBy(_._1)

    awaitAndReport(f):
      case Success(devices) =>
        if devices.isEmpty then
          println(s"No devices found for host '$hostname'")
        else
          val setWidth = devices.map(_._2.length).max
          val capWidth = devices.map(_._3.length).max
          println(s"Devices for host '$hostname'")
          devices.foreach { (uuid, setName, capacity, pct) =>
            val paddedCap = " " * (capWidth - capacity.length) + capacity
            println(f"  $uuid  ${setName.padTo(setWidth, ' ')}  $paddedCap  $pct%5.1f%%")
          }
      case Failure(_: HostNotFound) =>
        println(s"Error: host '$hostname' not found")
      case Failure(err) =>
        println(s"Error listing devices: ${err.getMessage}")

  def show_host(session: ClientSession, ref: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f =
      (for
        hostId    <- resolveRef(ref, HostId(_), client.getHostId)
        hostState <- client.getHostState(hostId)
      yield formatHostState(hostState)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("host", ref))

    awaitAndReport(f):
      case Success(text)                => println(text)
      case Failure(e: EntityNotFound)   => println(s"Error: ${e.getMessage}")
      case Failure(err)                 => println(s"Error showing host: ${err.getMessage}")

  def show_device(session: ClientSession, uuidStr: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val deviceId = StorageDeviceId(UUID.fromString(uuidStr))

    val f =
      (for
        dev      <- client.getStorageDeviceState(deviceId)
        hostName <- optName(client.getHostState(dev.hostId))(_.name)
        setName  <- optName(client.getStorageDeviceSetState(dev.storageDeviceSet))(_.name)
      yield formatDeviceState(dev, hostName, setName)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("storage device", uuidStr))

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing storage device: ${err.getMessage}")

  def show_pool(session: ClientSession, ref: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f =
      (for
        poolId  <- resolveRef(ref, PoolId(_), client.getStoragePoolId)
        pool    <- client.getStoragePoolState(poolId)
        setName <- optName(client.getStorageDeviceSetState(pool.storageDeviceSet))(_.name)
      yield formatPoolState(pool, setName)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("pool", ref))

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing pool: ${err.getMessage}")

  def show_device_set(session: ClientSession, ref: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f =
      (for
        setId <- resolveRef(ref, StorageDeviceSetId(_), client.getStorageDeviceSetId)
        set   <- client.getStorageDeviceSetState(setId)
        parentName <- set.parent match
          case None    => Future.successful(None)
          case Some(p) => optName(client.getStorageDeviceSetState(p))(_.name)
      yield formatDeviceSetState(set, parentName)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("device set", ref))

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing device set: ${err.getMessage}")

  def show_allocation_group(session: ClientSession, ref: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f =
      (for
        groupId <- resolveRef(ref, AllocationGroupId(_), client.getAllocationGroupId)
        group   <- client.getAllocationGroupState(groupId)
      yield formatAllocationGroupState(group)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("allocation group", ref))

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing allocation group: ${err.getMessage}")

  def list_entries[A](session: ClientSession,
                      title: String,
                      fetch: AspenClient => Future[List[(String, A)]],
                      idToUuid: A => UUID): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = fetch(client)

    awaitAndReport(f):
      case Success(entries) =>
        if entries.isEmpty then
          println(s"No $title found")
        else
          // Sort by name explicitly for a deterministic listing order, independent
          // of the underlying registry's iteration order.
          val sorted = entries.sortBy(_._1)
          val width = sorted.map(_._1.length).max
          println(title)
          sorted.foreach { (name, id) => println(s"  ${name.padTo(width, ' ')}  ${idToUuid(id)}") }
      case Failure(err) =>
        println(s"Error listing ${title.toLowerCase}: ${err.getMessage}")

}

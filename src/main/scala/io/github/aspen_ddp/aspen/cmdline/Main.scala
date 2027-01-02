package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.client.internal.allocation.FsifIndexPartition
import io.github.aspen_ddp.aspen.client.*
import io.github.aspen_ddp.aspen.common.eventlog.{Event, EventLogEntry, EventLogReader}
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, IDA, ReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.metadata.*
import io.github.aspen_ddp.aspen.common.config.{BootstrapConfig, ClientConfig}
import io.github.aspen_ddp.aspen.common.rebalancing.{RebalancingDurableService, StartResult, TransferStarter}
import io.netty.handler.codec.quic.Quic
import io.github.aspen_ddp.aspen.common.network.implementations.quic.{QuicConfig, QuicNet, TlsCredentials}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.network.tls.{CertificateAuthority, Pem, SecretFile}
import io.github.aspen_ddp.aspen.common.objects.*
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, GcPauseListener, PauseDetector, atomicWrite}
import io.github.aspen_ddp.aspen.common.{HLCTimestamp, Radicle, SizeLimits}
import io.github.aspen_ddp.aspen.server.crl.{AdmissionTier, CrashRecoveryLog, CrashRecoveryLogFactory}
import io.github.aspen_ddp.aspen.server.crl.simple.SimpleCRL
import io.github.aspen_ddp.aspen.server.store.Bootstrap
import io.github.aspen_ddp.aspen.server.DeviceMarkers
import io.github.aspen_ddp.aspen.server.host.{CopyLayout, DeviceIo, HealthProbe, StoreThreadPool}
import io.github.aspen_ddp.aspen.server.store.backend.{BackendConfig, DefaultBackendOpener, FsifConfig, RocksDBConfig, StoreCreation}
import io.github.aspen_ddp.aspen.server.store.backend.rocksdb.RocksDBBackend
import io.github.aspen_ddp.aspen.server.store.cache.{HostObjectCache, ObjectCache}
import io.github.aspen_ddp.aspen.server.transaction.SimpleTransactionDriver
import io.github.aspen_ddp.aspen.server.transfer.StoreTransferManager
import io.github.aspen_ddp.aspen.server.*
import scopt.OptionDef

import java.nio.charset.StandardCharsets
import java.nio.file.FileAlreadyExistsException
import java.util.UUID
import java.util.concurrent.{Executors, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.{DAYS, Duration, FiniteDuration, HOURS, MILLISECONDS, MINUTES, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.util.{Failure, Success, Try}


import ClientSession.createAspenClient
import CommandSupport.*

object Main extends CommandLineProgram[AspenArgs]("aspen") {

  type Args = AspenArgs
  val Args = AspenArgs

  def emptyArgs: AspenArgs = AspenArgs()

  // Default listening ports for a newly created host. Shared by every subcommand that
  // creates one so the ports a host is given do not depend on which command created it.
  val DefaultDataPort: Int = 4750
  val DefaultStoreTransferPort: Int = 4752

  // How often a running host rescans for storage devices it has not yet loaded. run_host()
  // gives this to the Host it creates, and create-storage-device quotes it when telling the
  // user how long an un-notified host may take to pick up a new device, so the two cannot
  // drift.
  val CheckStorageDevicesPeriod: Duration = Duration(1, HOURS)

  /** How long create-pool waits to read the new pool's name */
  private val PoolNameTimeout: Duration = Duration(5, SECONDS)

  /** How long transfer-store waits for the hosts' online state before giving up on the safety check. */
  val LivenessTimeout: Duration = Duration(10, SECONDS)

  /** How long transfer-store waits for the pool's other stores to be repaired before it gives up */
  private val RepairWait: FiniteDuration = FiniteDuration(2, MINUTES)

  // event-log waits this much past the read's own timeout, which fails the read first (with a message, not a trace)
  val EventLogAwaitMargin: FiniteDuration = FiniteDuration(10, SECONDS)

  /** The `host` command's device I/O configuration, from its `--device-*` flags */
  def deviceIoConfig(cfg: Args): DeviceIo.Config =
    DeviceIo.Config(dataThreads = cfg.deviceIoThreads, readBound = cfg.deviceReadBound,
      probe = HealthProbe.Config(interval = Duration(cfg.deviceProbeInterval, SECONDS),
        hangThreshold = Duration(cfg.deviceHangThreshold, SECONDS)))

  private case class HostNotFound(hostname: String)
    extends Exception(s"host '$hostname' not found")

  private case class EntityNotFound(kind: String, ref: String)
    extends Exception(s"$kind '$ref' not found")

  /** Hands received messages to the host as well as to its client */
  class HostNetworkBridge extends NetworkBridge:
    var ohost: Option[Host] = None

    override def onClientRequestReceived(msg: ClientRequest): Unit =
      ohost.foreach(_.receiveClientRequest(msg))
    override def onTransactionMessageReceived(msg: TxMessage): Unit =
      ohost.foreach(_.receiveTransactionMessage(msg))
    override def onHostMessageReceived(msg: HostMessage): Unit =
      ohost.foreach(_.receiveHostMessage(msg))
    override def onStoreArrived(msg: StoreArrived): Unit =
      ohost.foreach(_.receiveStoreArrived(msg))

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

  // Every argument builder below is a def over the parser for the reason given on Command. Each
  // opens with "import p.*" to bring scopt's arg/opt builders and its success/failure
  // results into scope, which is what lets these read the same as they did when they were
  // written inline in the parser body.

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

  /** Shared by the <ida-type> arguments of bootstrap, create-pool-group and create-allocation-group. */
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

  /** Slice size limit for a new pool group or allocation group. Omitted means no limit. */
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

      opt[String]("system").valueName("<name>").
        text(s"Save the client config as the named system <name>, which client commands select with --system " +
             s"or ${ClientConfigLocator.SystemEnv} (written to ${ClientConfigLocator.systemsDir(sys.env)})").
        action((x, c) => c.copy(outputSystem = Some(x))).
        validate(x => ClientConfigLocator.validateSystemName(x)),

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

  private def createPoolGroupArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<name>").text("Name of the new pool group. Its pools are named <name>-<number>").
        action((x, c) => c.copy(newPoolGroupName = x)),

      arg[String]("<ida-type>").text("IDA type. Must be Replication, Reed-Solomon, or Random-Access-Reed-Solomon").
        action((x, c) => c.copy(idaType = x.toLowerCase())).
        validate(validateIdaType),

      arg[Int]("<width>").text("Total number of slices/replicas").
        action((x, c) => c.copy(width = x)),

      arg[Int]("<read-threshold>").text("Minimum number of slices/replicas that must be read to reconstruct an object").
        action((x, c) => c.copy(readThreshold = x)),

      arg[Int]("<write-threshold>").text("Minimum number of slices/replicas that must be written to successfully write an object").
        action((x, c) => c.copy(writeThreshold = x)),

      arg[String]("<device-set>").text("Name or UUID of the storage device set that will host the pools' stores").
        action((x, c) => c.copy(deviceSetName = x)),

      opt[String]("purpose").valueName("<text>").required().
        text("What the pools of this pool group are for (required)").
        validate(x => if x.isBlank then failure("--purpose must not be blank") else success).
        action((x, c) => c.copy(purpose = x)),

      opt[String]("allocation-group").valueName("<name>").unbounded().
        text("Name or UUID of an allocation group that every pool of this pool group joins. May be repeated").
        action((x, c) => c.copy(allocationGroupRefs = c.allocationGroupRefs :+ x)),

      opt[Unit]("metadata").
        text("The pools are metadata pools: they hold other pools' metadata and join only metadata allocation groups").
        action((_, c) => c.copy(metadataPools = true)),

      opt[String]("metadata-group").valueName("<group-name>").
        text("Name or UUID of the metadata allocation group that supplies the pools' metadata trees " +
          "(default: the system's default one)").
        action((x, c) => c.copy(metadataGroup = Some(x))),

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

      opt[Int]("allocation-bitmaps").valueName("<n>").
        text(s"Objects the allocation bitmap of an fsif pool is split over, 1 to ${FsifIndexPartition.MaxBitmaps} " +
          s"(default ${FsifIndexPartition.DefaultBitmaps}). More let more allocations and deletions run side by side").
        validate(x =>
          if x >= 1 && x <= FsifIndexPartition.MaxBitmaps then success
          else failure(s"--allocation-bitmaps must be 1 to ${FsifIndexPartition.MaxBitmaps}, got $x")).
        action((x, c) => c.copy(allocationBitmaps = Some(x))),

      arg[Long]("<maximum-store-size>").optional().text("Maximum per-store size in bytes (0 = default/unbounded)").
        action((x, c) => c.copy(maximumStoreSize = x)),
    )

  private def poolGroupArg(p: ArgParser): OptionDef[String, Args] =
    p.arg[String]("<pool-group>").text("Name or UUID of the pool group").
      action((x, c) => c.copy(poolGroupRef = x))

  /** create-pool */
  private def createPoolArgs(p: ArgParser): List[OptionDef[?, Args]] =
    clientArgs(p) :+ poolGroupArg(p)

  /** assign-pool-group and unassign-pool-group */
  private def poolGroupAssignmentArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      poolGroupArg(p),

      arg[String]("<allocation-group>").text("Name or UUID of the allocation group").
        action((x, c) => c.copy(allocationGroupRef = x)),
    )

  private def movePoolGroupToSetArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      poolGroupArg(p),

      arg[String]("<device-set>").text("Name or UUID of the target storage device set").
        action((x, c) => c.copy(deviceSetName = x)),
    )

  private def setPoolGroupPurposeArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      poolGroupArg(p),

      arg[String]("<text>").text("What the pools of this pool group are for").
        validate(x => if x.isBlank then failure("The purpose must not be blank") else success).
        action((x, c) => c.copy(purpose = x)),
    )

  private def createDeviceSetArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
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

  private def addGroupToGroupArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<source-group-name>").text("Name of the source (lower-level) allocation group").
        action((x, c) => c.copy(srcGroupName = x)),

      arg[String]("<destination-group-name>").text("Name of the destination allocation group (level must be strictly greater than the source)").
        action((x, c) => c.copy(newGroupName = x)),
    )

  private def moveDeviceToSetArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<device-uuid>").text("UUID of the storage device to move").
        action((x, c) => c.copy(deviceId = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),

      arg[String]("<set-name-or-uuid>").text("Name or UUID of the target level-0 device set").
        action((x, c) => c.copy(deviceSetName = x)),
    )

  private def failStorageDeviceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<device-uuid>").text("UUID of the storage device to declare failed").
        action((x, c) => c.copy(deviceId = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),
    )

  private def addHostArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    // add-host needs the client config to reach the running system, and leaves a copy of the
    // bootstrap config it fetches in <host-directory> for the host command.
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
      arg[String]("<storage-device-set-id>").text("UUID of the storage device set to rebalance").
        action((x, c) => c.copy(setId = x)).
        validate(validateUUID("Storage device set id must be a valid UUID")),
    )

  private def systemRebalancePeriodArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<period>").optional().
        text("Interval between automatic rebalance sweeps, or \"disabled\". " +
             "Omit to display the current period").
        action((x, c) => c.copy(rebalancePeriod = Some(x))),

      arg[String]("<unit>").optional().text("minutes, hours, or days").
        action((x, c) => c.copy(rebalancePeriodUnit = Some(x))),
    )

  private def eventLogArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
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
    clientArgs(p) ::: List(
      arg[String]("<factory-uuid>").text("UUID of the EventObserverFactory type").
        action((x, c) => c.copy(observerFactory = x)).
        validate(validateUUID("Observer factory id must be a valid UUID")),

      opt[os.Path]("config-file").valueName("<path>").
        text("File holding the observer's configuration bytes (default: empty)").
        validate(x => if os.isFile(x) then success else failure(s"Config file does not exist: $x")).
        action((x, c) => c.copy(observerConfigFile = Some(x))),
    )

  /** The list-* commands, which take nothing beyond the config file. */
  private def listDevicesArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<hostname>").text("Name of the host whose devices to list").
        action((x, c) => c.copy(hostName = x)),
    )

  /** The show-* commands other than show-device, which differ only in what they call the
   *  entity they are given.
   */
  private def showArgs(entityName: String)(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<name-or-uuid>").text(entityName).
        action((x, c) => c.copy(entityRef = x)),
    )

  private def showDeviceArgs(p: ArgParser): List[OptionDef[?, Args]] =
    import p.*
    clientArgs(p) ::: List(
      arg[String]("<uuid>").text("Storage device UUID").
        action((x, c) => c.copy(entityRef = x)).
        validate(validateUUID("Storage device id must be a valid UUID")),
    )

  /** The full command set, in the order it is presented to the user.
   *
   *  Handlers take the session by calling c.session, so that only the commands that reach a
   *  running system fetch the bootstrap config.
   */
  val Commands: List[Command[AspenArgs]] = List(
    Command("bootstrap", "Bootstrap a new Aspen system", bootstrapArgs,
      c => bootstrap(createIDA(c), c.hostDirectory, c.hostName, c.address, c.dataPort, c.httpPort, c.storeTransferPort,
                     bootstrapClientConfigFile(c))),
    Command("host", "Starts an Aspen Storage Host, logging to the terminal and <host-directory>/logs/host.log", hostArgs,
      c => run_host(c.hostDirectory, c.loadJars, c.storeThreads, deviceIoConfig(c))),
    Command("create-pool-group", "Creates a pool group: the settings shared by every pool created in it",
      createPoolGroupArgs,
      c =>
        val ida = createIDA(c)
        create_pool_group(c.session, c.newPoolGroupName, c.purpose, ida, c.deviceSetName, c.maximumStoreSize,
          c.maxSliceSize, poolBackendConfig(c, ida), c.metadataGroup, c.allocationGroupRefs, c.metadataPools,
          c.allocationBitmaps)),
    Command("create-pool", "Creates the next pool of a pool group, with the pool group's settings and assignments",
      createPoolArgs,
      c => create_pool(c.session, c.poolGroupRef)),
    Command("assign-pool-group", "Assigns a pool group to an allocation group: all its pools join it",
      poolGroupAssignmentArgs,
      c => assign_pool_group(c.session, c.poolGroupRef, c.allocationGroupRef, assign = true)),
    Command("unassign-pool-group", "Removes a pool group, and so its pools, from an allocation group",
      poolGroupAssignmentArgs,
      c => assign_pool_group(c.session, c.poolGroupRef, c.allocationGroupRef, assign = false)),
    Command("move-pool-group-to-set", "Moves a pool group and its pools to another storage device set",
      movePoolGroupToSetArgs,
      c => move_pool_group_to_set(c.session, c.poolGroupRef, c.deviceSetName)),
    Command("set-pool-group-purpose", "Changes what a pool group says its pools are for", setPoolGroupPurposeArgs,
      c => set_pool_group_purpose(c.session, c.poolGroupRef, c.purpose)),
    Command("create-device-set", "Creates a new storage device set", createDeviceSetArgs,
      c => create_device_set(c.session, c.newSetName, c.newSetLevel, c.parentSetName)),
    Command("create-allocation-group", "Creates a new allocation group", createAllocationGroupArgs,
      c =>
        val (policy, ida) =
          if c.allowAnyIda then (IDAPolicy.AllowAll, None)
          else (IDAPolicy.ExactMatch, Some(createIDA(c)))
        create_allocation_group(c.session, c.newGroupName, c.newGroupLevel, c.maxSliceSize, policy, ida,
                                c.newGroupMetadata)),
    Command("add-group-to-group", "Nests one allocation group inside another", addGroupToGroupArgs,
      c => add_group_to_group(c.session, c.srcGroupName, c.newGroupName)),
    Command("move-device-to-set", "Moves a storage device into a different level-0 device set", moveDeviceToSetArgs,
      c => move_device_to_set(c.session, c.deviceId, c.deviceSetName)),
    Command("fail-storage-device", "Declares a physically failed storage device dead and rebuilds its stores elsewhere", failStorageDeviceArgs,
      c => fail_storage_device(c.session, c.deviceId)),
    Command("shutdown-device", "Shuts down a storage device so that its disk may be moved to another host", failStorageDeviceArgs,
      c => shutdown_device(c.session, c.deviceId)),
    Command("restart-device", "Returns a shut down storage device to service", failStorageDeviceArgs,
      c => restart_device(c.session, c.deviceId)),
    Command("add-host", "Registers a new host and initializes its root directory", addHostArgs,
      c => add_host(c.session, c.hostDirectory, c.hostName, c.address, c.dataPort, c.httpPort, c.storeTransferPort)),
    Command("create-storage-device", "Registers a new storage device on a host", createStorageDeviceArgs,
      c => create_storage_device(c.session, c.hostDirectory, c.deviceName, c.deviceSetName)),
    Command("transfer-store", "Transfers a store to a different storage device", transferStoreArgs,
      c => transfer_store(c.session, c.storeName, c.host, c.force)),
    Command("accept-rebuild-loss", "Lets a store's rebuild finish without the objects its pool cannot supply, recording each in the ErrorTree", acceptRebuildLossArgs,
      c => accept_rebuild_loss(c.session, c.storeName)),
    Command("rebalance", "Rebalances a level-0 storage device set", rebalanceArgs,
      c => rebalance(c.session, c.setId)),
    Command("system-rebalance-period", "Displays or sets the automatic rebalancing period", systemRebalancePeriodArgs,
      c => systemRebalancePeriod(c.session, c.rebalancePeriod, c.rebalancePeriodUnit)),
    Command("event-log", "Displays the system event log", eventLogArgs,
      c => event_log(c.session, c.eventSince, c.eventUntil, c.eventType, c.eventLimit, c.eventTimeout)),
    Command("event-log-observers", "Lists the system event log's observers", clientArgs,
      c => event_log_observers(c.session)),
    Command("event-log-add-observer", "Adds an observer to the system event log", eventLogObserverArgs,
      c => event_log_observer_change(c.session, c.observerFactory, c.observerConfigFile, add = true)),
    Command("event-log-remove-observer", "Removes an observer from the system event log", eventLogObserverArgs,
      c => event_log_observer_change(c.session, c.observerFactory, c.observerConfigFile, add = false)),
    Command("list-pool-groups", "Lists all pool groups with their purposes", clientArgs,
      c => list_pool_groups(c.session)),
    Command("list-pools", "Lists all storage pools", clientArgs,
      c => list_entries(c.session, "Storage Pools", _.listStoragePools(), _.uuid)),
    Command("list-hosts", "Lists all hosts", clientArgs,
      c => list_entries(c.session, "Hosts", _.listHosts(), _.uuid)),
    Command("list-allocation-groups", "Lists all allocation groups", clientArgs,
      c => list_entries(c.session, "Allocation Groups", _.listAllocationGroups(), _.uuid)),
    Command("list-device-sets", "Lists all storage device sets", clientArgs,
      c => list_entries(c.session, "Device Sets", _.listStorageDeviceSets(), _.uuid)),
    Command("list-devices", "Lists all storage devices for a host", listDevicesArgs,
      c => list_devices(c.session, c.hostName)),
    Command("show-host", "Displays the full state of a host", showArgs("Host name or UUID"),
      c => show_host(c.session, c.entityRef)),
    Command("show-device", "Displays the full state of a storage device", showDeviceArgs,
      c => show_device(c.session, c.entityRef)),
    Command("show-pool", "Displays the full state of a storage pool", showArgs("Pool name or UUID"),
      c => show_pool(c.session, c.entityRef)),
    Command("show-pool-group", "Displays a pool group and how far its pools have caught up with it",
      showArgs("Pool group name or UUID"),
      c => show_pool_group(c.session, c.entityRef)),
    Command("show-device-set", "Displays the full state of a storage device set", showArgs("Device set name or UUID"),
      c => show_device_set(c.session, c.entityRef)),
    Command("show-allocation-group", "Displays the full state of an allocation group", showArgs("Allocation group name or UUID"),
      c => show_allocation_group(c.session, c.entityRef)),
  )

  /** Where bootstrap writes the client config. The systems directory is created for a named
   *  system: bootstrap requires only that the config's directory exist, and nothing else makes
   *  that one.
   */
  private[cmdline] def bootstrapClientConfigFile(c: AspenArgs, env: Map[String, String] = sys.env): os.Path =
    (c.outputClientConfig, c.outputSystem) match
      case (Some(file), _) => file
      case (None, Some(name)) =>
        val file = ClientConfigLocator.systemFile(env, name)
        os.makeDir.all(file / os.up)
        file
      case (None, None) => os.pwd / ClientConfig.configFilename

  override protected def checkArgs(c: AspenArgs): Either[String, Unit] =
    if Set(c.dataPort, c.httpPort, c.storeTransferPort).size != 3 then
      Left("data-port, http-port, and store-transfer-port must all be different")
    else if c.outputClientConfig.isDefined && c.outputSystem.isDefined then
      Left("--output-client-config and --system both say where to write the client config; pass only one")
    else if c.mode == "create-allocation-group" then
      validateGroupIda(c)
    else if c.mode == "create-pool-group" then
      validatePoolGroup(c)
    else if c.mode == "system-rebalance-period" then
      // Validated here rather than in the handler so a malformed period is a usage error,
      // reported before any client or network is built.
      parseRebalancePeriod(c.rebalancePeriod, c.rebalancePeriodUnit).map(_ => ())
    else
      Right(())

  override def commandErrorMessage: PartialFunction[Throwable, String] =
    val jarErrors: PartialFunction[Throwable, String] =
      case e: UserJarLoader.LoadError => s"Error: ${e.getMessage}"
    jarErrors.orElse(super.commandErrorMessage)

  override protected def unconfirmedMessage: String =
    "Could not confirm all notifications left this process. Affected hosts will " +
    s"act on their next periodic check, within $CheckStorageDevicesPeriod."

  /** --max-object-size and --segment-count go with --backend fsif, which requires both and takes
   *  --allocation-bitmaps. Metadata pools can't use FSIF: the allocation strategy keeps its bitmaps in the pool's own
   *  metadata group.
   */
  private[cmdline] def validatePoolBackend(c: Args): Either[String, Unit] =
    if c.backend == "fsif" then
      if c.maxObjectSize.isEmpty || c.segmentCount.isEmpty then
        Left("--backend fsif requires --max-object-size and --segment-count")
      else if c.metadataPools then
        Left("--backend fsif is not supported for metadata pools")
      else
        Right(())
    else if c.maxObjectSize.nonEmpty || c.segmentCount.nonEmpty || c.allocationBitmaps.nonEmpty then
      Left("--max-object-size, --segment-count and --allocation-bitmaps apply only to --backend fsif")
    else
      Right(())

  private def validatePoolGroup(c: Args): Either[String, Unit] =
    if c.metadataPools && c.metadataGroup.nonEmpty then
      Left("--metadata-group does not apply with --metadata: metadata pools keep their trees in the bootstrap pool")
    else
      validatePoolBackend(c)

  /** The create-pool-group backend: FSIF segments are sized from the pool's IDA (FsifConfig.forObjectSize) */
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

  /** The network of a running host: it listens on `dataPort`, keeps its caches in the host directory and, unlike a
   *  client command, gets the default number of event loops.
   */
  private def createHostNetwork(bootstrapConfig: BootstrapConfig.Config,
                                onRefresh: (String, BootstrapConfig.Config) => Unit,
                                hostId: HostId,
                                dataPort: Int,
                                tls: TlsCredentials,
                                hostDir: os.Path): (HostNetworkBridge, NetworkPlugin) =
    val bridge = new HostNetworkBridge
    val cache = NetworkCache.open(NetworkCache.directoryFor(hostDir), bootstrapConfig.aspenSystemId)
    ClientSession.requireQuic(Quic.isAvailable, Quic.unavailabilityCause())
    val net = new QuicNet(bootstrapConfig, onRefresh, None, Some((hostId, dataPort)), ClientSession.HeartbeatPeriod,
      bridge, tls, QuicConfig(),
      storeAvailabilityCacheFile = Some(StoreAvailabilityTracker.cacheFile(hostDir)),
      networkCache = cache)
    (bridge, net)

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
    configureLogging(Some(LogFileWriter(hostLogFile(hostDir))))
    Thread.setDefaultUncaughtExceptionHandler(logUncaughtExceptions(scribe.Logger.root))

    val h = startHost(hostDir, loadJars, storeThreads, ioConfig)

    val slowOps = GlobalOptions.current.slowOps
    PauseDetector.ensureStarted(slowOps)
    GcPauseListener.ensureInstalled(slowOps)
    h.host.startLagProbes(slowOps, h.network.ioExecutors)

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

    val (networkBridge, nnet) = createHostNetwork(bootstrapCfg, onBootstrapConfigRefreshed,
                                                  hostCfg.hostId, hostCfg.dataPort, tls, hostDir)

    val (client, network, _) = createAspenClient(bootstrapCfg, networkBridge, nnet, userTypeFactories)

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
      new StoreTransferManager(hostCfg.storeTransferPort, tls),
      slowOps = GlobalOptions.current.slowOps
    ) with SimpleDriverRecoveryMixin

    networkBridge.ohost = Some(host)

    network.startIoThread(client)

    // Serve the bootstrap config to new hosts and clients. A BindException here propagates
    // and ends the command, which is preferable to running a host that cannot be bootstrapped from.
    val httpServer = new BootstrapHttpServer(hostCfg.httpPort,
                                             () => client.getBootstrapConfig(),
                                             () => os.read(bsCfgFile),
                                             joinsTransactions = () => host.joinsNewTransactions())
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

  /** How client commands find the config bootstrap just wrote */
  private def clientConfigSelectionHint(clientConfigFile: os.Path): String =
    val systemsDir = ClientConfigLocator.systemsDir(sys.env)
    if clientConfigFile / os.up == systemsDir && clientConfigFile.ext == "yaml" then
      val name = clientConfigFile.baseName
      s"Client commands use it when given --system $name, or with ${ClientConfigLocator.SystemEnv}=$name set."
    else if clientConfigFile.last == ClientConfig.configFilename then
      s"Client commands run from ${clientConfigFile / os.up} or below find it on their own; " +
        s"elsewhere pass --config $clientConfigFile or set ${ClientConfigLocator.ConfigEnv}."
    else
      s"Client commands use it when given --config $clientConfigFile, or with ${ClientConfigLocator.ConfigEnv} set to it."

  def bootstrap(bootstrapIda: IDA,
                hostDirectory: os.Path, // created if it does not already exist
                hostName: String,
                address: String, // advertised to other hosts; never bound to
                dataPort: Int,
                httpPort: Int,
                storeTransferPort: Int,
                clientConfigFile: os.Path,
                // The bootstrap device's crl-max-file-size-mb; None takes the capacity default (CrlSizingDefaults). A value
                // below CrlSizingDefaults.MinStreamBytes (65 MiB at least) is refused.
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

    val bootstrapIo = new io.github.aspen_ddp.aspen.server.host.ThreadedDeviceIo(bootstrapDevDir,
      io.github.aspen_ddp.aspen.server.host.DeviceIo.Config())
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
    println(clientConfigSelectionHint(clientConfigFile))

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

  /** Fails with `EntityNotFound` in place of the `NoSuchElementException` of a lookup that finds nothing */
  private def found[A](kind: String, ref: String)(f: Future[A])(using ExecutionContext): Future[A] =
    f.recoverWith:
      case _: NoSuchElementException => Future.failed(EntityNotFound(kind, ref))

  private def findPoolGroup(client: AspenClient, ref: String)(using ExecutionContext): Future[StoragePoolGroupState] =
    found("pool group", ref):
      resolveRef(ref, StoragePoolGroupId(_), client.getStoragePoolGroupId).flatMap(client.getStoragePoolGroupState)

  private def findAllocationGroup(client: AspenClient, ref: String)
                                 (using ExecutionContext): Future[AllocationGroupState] =
    found("allocation group", ref):
      resolveRef(ref, AllocationGroupId(_), client.getAllocationGroupId).flatMap(client.getAllocationGroupState)

  private def findDeviceSet(client: AspenClient, ref: String)(using ExecutionContext): Future[StorageDeviceSetState] =
    found("device set", ref):
      resolveRef(ref, StorageDeviceSetId(_), client.getStorageDeviceSetId).flatMap(client.getStorageDeviceSetState)

  /** The message for an allocation group that would not accept the pools of a pool group, if `cause` says so.
    * `allocationGroups` are those asked for: the error doesn't say which of them refused.
    */
  private[cmdline] def membershipError(cause: Throwable, poolGroup: String, allocationGroups: List[String]): Option[String] =
    val reason = cause match
      case e: AllocationGroupState.MemberIDAMismatch =>
        def shown(ida: Option[IDA]) = ida.fold("none")(formatIda)
        Some(s"its IDA ${shown(e.memberIda)} is not the required ${shown(e.groupIda)}")
      case e: AllocationGroupState.MemberLimitIncompatible =>
        Some(s"its pools' maxSliceSize is ${e.memberLimit.getOrElse("unlimited")}, the allocation group's is " +
          s"${e.groupLimit.getOrElse("unlimited")}")
      case e: AllocationGroupState.MetadataMembershipMismatch =>
        Some(
          if e.memberIsMetadata then "a metadata pool group can only be assigned to metadata allocation groups"
          else "only a metadata pool group can be assigned to a metadata allocation group")
      case _ => None
    reason.map: why =>
      val refusing = allocationGroups match
        case List(one) => s"allocation group '$one' does not accept"
        case several => s"one of the allocation groups ${several.mkString("'", "', '", "'")} does not accept"
      s"Error: $refusing pool group '$poolGroup': $why"

  def create_pool_group(session: ClientSession,
                        name: String,
                        purpose: String,
                        ida: IDA,
                        deviceSetRef: String,
                        maximumStoreSize: Long,
                        maxSliceSize: Option[Int] = None,
                        backendConfig: BackendConfig = RocksDBConfig(),
                        metadataGroupRef: Option[String] = None,
                        allocationGroupRefs: List[String] = Nil,
                        metadataPools: Boolean = false,
                        allocationBitmaps: Option[Int] = None): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      set <- findDeviceSet(client, deviceSetRef)
      metadataGroup <- metadataGroupRef match
        case None => Future.successful(None)
        case Some(ref) => findAllocationGroup(client, ref).map(g => Some(g.groupId))
      allocationGroups <- Future.sequence(allocationGroupRefs.map(findAllocationGroup(client, _)))
      groupId <- client.createStoragePoolGroup(name, purpose, ida, maxSliceSize, backendConfig, set.setId,
        maximumStoreSize, metadataPools, metadataGroup, allocationBitmaps, allocationGroups.map(_.groupId))
    yield groupId

    def reportError(cause: Throwable): Unit = membershipError(cause, name, allocationGroupRefs) match
      case Some(message) => println(message)
      case None => cause match
        case _: KeyAlreadyExists => println(s"Error: a pool group named '$name' already exists")
        case e: EntityNotFound => println(s"Error: ${e.getMessage}")
        case _: AspenClient.NotAMetadataGroup =>
          println(s"Error: allocation group '${metadataGroupRef.getOrElse("(default)")}' is not a metadata group")
        case e => println(s"Error creating pool group: ${failureReason(e)}")

    awaitAndReport(f):
      case Success(groupId) =>
        println("******************************************")
        println(s"* New Pool Group Created: ${groupId.uuid}")
        println("******************************************")
        println(s"Create its pools with: create-pool $name")
      case Failure(err) => reportError(err)

  private[cmdline] def createPoolErrorMessage(cause: Throwable, poolGroup: String): String = cause match
    case e: EntityNotFound => s"Error: ${e.getMessage}"
    case e: AspenClient.BootstrapPoolGroupIsFull => s"Error: ${e.getMessage}"
    case _: KeyAlreadyExists =>
      s"Error: pool group '$poolGroup' can't create a pool: the name of its next pool is already taken"
    case e => s"Error creating storage pool: ${failureReason(e)}"

  /** What an error says, or its kind if it has no message, as many of the client's don't */
  private[cmdline] def failureReason(cause: Throwable): String =
    Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName)

  /** A new pool's name, or None if it can't be read within `limit` */
  private[cmdline] def nameWithin(read: Future[String], limit: Duration): Option[String] =
    Try(Await.result(read, limit)).toOption

  def create_pool(session: ClientSession, poolGroupRef: String): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      group <- findPoolGroup(client, poolGroupRef)
      poolId <- client.createStoragePool(group.groupId)
    yield poolId

    awaitAndReport(f):
      case Success(poolId) =>
        // Best effort: the pool exists now, so its id is printed and the command succeeds whether or not its name
        // can be read back
        val name = nameWithin(client.getStoragePoolState(poolId).map(_.name), PoolNameTimeout)
        println("******************************************")
        println(s"* New Pool Created: ${name.getOrElse("(name unavailable)")} ${poolId.uuid}")
        println("******************************************")
      case Failure(e) => println(createPoolErrorMessage(e, poolGroupRef))

  def assign_pool_group(session: ClientSession,
                        poolGroupRef: String,
                        allocationGroupRef: String,
                        assign: Boolean): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      group <- findPoolGroup(client, poolGroupRef)
      target <- findAllocationGroup(client, allocationGroupRef)
      _ <-
        if assign then client.assignPoolGroup(group.groupId, target.groupId)
        else client.unassignPoolGroup(group.groupId, target.groupId)
    yield (group.name, target.name)

    awaitAndReport(f):
      case Success((groupName, targetName)) =>
        if assign then
          println(s"Pool group '$groupName' is assigned to allocation group '$targetName'. New pools join it at " +
            "once; existing pools are added in the background.")
        else
          println(s"Pool group '$groupName' is no longer assigned to allocation group '$targetName'. Existing pools " +
            "are removed from it in the background.")
        println(s"Track progress with: show-pool-group $groupName")
      case Failure(err) =>
        membershipError(err, poolGroupRef, List(allocationGroupRef)) match
          case Some(message) => println(message)
          case None => err match
            case e: EntityNotFound => println(s"Error: ${e.getMessage}")
            case e =>
              println(s"Error ${if assign then "assigning" else "unassigning"} pool group: ${failureReason(e)}")

  def move_pool_group_to_set(session: ClientSession, poolGroupRef: String, setRef: String): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      group <- findPoolGroup(client, poolGroupRef)
      set <- findDeviceSet(client, setRef)
      _ <- client.movePoolGroupToSet(group.groupId, set.setId)
    yield (group.name, set.name)

    awaitAndReport(f):
      case Success((groupName, setName)) =>
        println(s"Pool group '$groupName' is assigned to device set '$setName'. New pools are placed there at once; " +
          "existing pools are moved in the background, one at a time.")
        println(s"Track progress with: show-pool-group $groupName")
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(e) => println(s"Error moving pool group: ${failureReason(e)}")

  def set_pool_group_purpose(session: ClientSession, poolGroupRef: String, purpose: String): Int =

    configureLogging()

    val (client, network, _) = createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = for
      group <- findPoolGroup(client, poolGroupRef)
      _ <- client.setStoragePoolGroupPurpose(group.groupId, purpose)
    yield group.name

    awaitAndReport(f):
      case Success(groupName) => println(s"Purpose of pool group '$groupName' changed")
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(e) => println(s"Error changing the purpose of pool group '$poolGroupRef': ${failureReason(e)}")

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
        println(s"  aspen show-device $deviceIdStr")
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
        println(s"  aspen show-device $deviceIdStr")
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
        // StorageDeviceSetState.selectFromDevices may hand it to createStoragePool, placing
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

  /** What became of `transfer`, or why that is not known within `limit` */
  private[cmdline] def awaitTransfer(transfer: Future[Either[String, Unit]], limit: Duration): Either[String, Unit] =
    try
      Await.ready(transfer, limit).value.get match
        case Success(result) => result
        case Failure(err) => Left(err.getMessage)
    catch
      case _: TimeoutException => Left(
        s"Not finished within $limit. The transfer may still have been started: check the target device with show-device")

  /** Why transfer-store did not start the transfer, or None if it did */
  private[cmdline] def transferRefusal(result: StartResult): Option[String] = result match
    case StartResult.Started => None
    case StartResult.Rejected => Some(
      "The transfer is not safe right now: the store is not Active, the destination host is " +
      "offline, moving it would take the pool below its redundancy floor, or the pool's state could not be read. " +
      "Use --force to transfer anyway")
    case StartResult.CatchingUp(behind) => Some(
      "The transfer is not safe right now: these stores of the pool may still be missing updates, as their repair has " +
      s"not finished or their host does not answer: ${behind.toList.sortBy(_.poolIndex).mkString(", ")}. " +
      "Retry later, or use --force to transfer anyway")
    // --force is not suggested: it skips this check, but the store still would not fit
    case StartResult.NoRoom => Some(
      "The target device does not have room for the store beside the stores it is already receiving. " +
      "Choose another device")
    case StartResult.RolledBack => Some(
      "A competing transfer took the pool to its redundancy floor, so this transfer was " +
      "rolled back. Retry later, or use --force to transfer anyway")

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
          TransferStarter.startWhenSwept(client, storeId, targetDeviceId, limit = RepairWait, onWait = () =>
            println("Waiting for the pool's other stores to be repaired (up to about 2 minutes)..."))
          .map(result => transferRefusal(result).toLeft(()))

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

    // Beside RepairWait: LivenessTimeout, one more recheck, and the first and last attempts, which may each wait
    // TransferStarter.CatchingUpReadTimeout
    val limit = if force then Duration(30, SECONDS) else Duration(2, MINUTES) + RepairWait

    awaitTransfer(f, limit) match
      case Right(_) =>
        println(f"Store Transfer Initiated: Store: ${storeName} -> Device: ${targetDeviceIdStr}")
        0
      case Left(msg) =>
        println(f"Store Transfer Failed: $msg")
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

  /** A pool group and how far its pools have caught up with it. Pure: everything shown comes from the arguments.
    *
    * @param pools the states of the group's pools, in the group's order
    * @param allocationGroupNames names of the allocation groups; one that is missing is shown by its UUID
    * @param setNames names of the device sets; likewise
    * @param stillIn for a migrating pool, the sets outside the pool group's that its stores are in. A migrating pool's
    *                state names only the set it is moving to
    */
  private[cmdline] def formatPoolGroupState(group: StoragePoolGroupState,
                                            pools: List[StoragePoolState],
                                            allocationGroupNames: Map[AllocationGroupId, String],
                                            setNames: Map[StorageDeviceSetId, String],
                                            stillIn: Map[PoolId, List[StorageDeviceSetId]] = Map.empty): String =
    def setName(id: StorageDeviceSetId): String = setNames.getOrElse(id, id.uuid.toString)
    def field(label: String, value: String): String = s"  ${s"$label:".padTo(19, ' ')}$value"

    val target = setName(group.storageDeviceSet)

    def migrating(pool: StoragePoolState): Boolean =
      pool.migration.exists(_.status == StoragePoolState.MigrationStatus.InProgress)

    def moved(pool: StoragePoolState): Boolean =
      !migrating(pool) && pool.storageDeviceSet == group.storageDeviceSet

    def location(pool: StoragePoolState): String =
      if moved(pool) then
        target
      else
        val from =
          if migrating(pool) then stillIn.getOrElse(pool.poolId, Nil)
          else List(pool.storageDeviceSet)
        (from.filter(_ != group.storageDeviceSet).map(setName) :+ s"moving to $target").mkString(", ")

    // The allocation groups assigned, then those some pool is still in although they no longer are
    val removing = pools.flatMap(_.allocationGroups).distinct.map(AllocationGroupId(_)).
      filterNot(group.allocationGroups.contains)
    val allocationGroups = (group.allocationGroups ::: removing).map: id =>
      val members = pools.count(_.allocationGroups.contains(id.uuid))
      val progress =
        if pools.isEmpty then ""
        else if removing.contains(id) then s"being removed, $members of ${pools.size} pools still in it"
        else s"$members of ${pools.size} pools added"
      (allocationGroupNames.getOrElse(id, id.uuid.toString), progress)

    val movedProgress = if pools.isEmpty then "" else s"${pools.count(moved)} of ${pools.size} pools moved"
    val width = (17 :: target.length :: allocationGroups.map(_._1.length)).max + 1
    def row(name: String, progress: String): String =
      if progress.isEmpty then name else name.padTo(width, ' ') + progress

    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Pool Group: ${group.name}"
    lines += field("Purpose", group.purpose)
    lines += field("IDA", formatIda(group.ida))
    lines += field("Backend", group.backendConfig match
      case c: FsifConfig => s"${c.backendName}, ${c.segmentCount} segments"
      case c => c.backendName)
    group.maxSliceSize.foreach(n => lines += field("Max Slice Size", n.toString))
    lines += field("Max Store Size",
      if group.maximumStoreSize == 0 then "unbounded" else formatBytes(group.maximumStoreSize))
    lines += field("Metadata Group", group.metadataGroup match
      case Some(id) => allocationGroupNames.getOrElse(id, id.uuid.toString)
      case None if group.isMetadataPool => "none (holds metadata pools)"
      case None => "none")
    lines += field("Device Set", row(target, movedProgress))
    if allocationGroups.isEmpty then
      lines += field("Allocation Groups", "none")
    else
      allocationGroups.zipWithIndex.foreach:
        case ((name, progress), 0) => lines += field("Allocation Groups", row(name, progress))
        case ((name, progress), _) => lines += " " * 21 + row(name, progress)
    lines += field("Pool Updates", if group.updateTask.isDefined then "running" else "not running")
    if pools.isEmpty then
      lines += field("Pools", "none")
    else
      lines += "  Pools:"
      val nameWidth = (16 :: pools.map(_.name.length)).max + 1
      pools.foreach(p => lines += s"    ${p.name.padTo(nameWidth, ' ')}${location(p)}")
    lines.mkString("\n")

  /** As the arguments of create-pool-group give it: width, read threshold, write threshold. A cell size is shown only
    * if it isn't the default
    */
  private def formatIda(ida: IDA): String =
    val (name, cellSize) = ida match
      case _: Replication => ("Replication", None)
      case _: ReedSolomon => ("ReedSolomon", None)
      case r: RandomAccessReedSolomon =>
        ("RandomAccessReedSolomon", Some(r.cellSize).filter(_ != RandomAccessReedSolomon.DefaultCellSize))
    s"$name ${ida.width}/${ida.consistentRestoreThreshold}/${ida.writeThreshold}" +
      cellSize.fold("")(n => s", cell size $n")

  /** "name (uuid)", or the UUID alone if the name is not known */
  private def formatPoolGroupRef(id: StoragePoolGroupId, names: Map[StoragePoolGroupId, String]): String =
    names.get(id).fold(id.uuid.toString)(name => s"$name (${id.uuid})")

  private[cmdline] def formatPoolState(s: StoragePoolState,
                                       setName: Option[String],
                                       poolGroupNames: Map[StoragePoolGroupId, String] = Map.empty): String =
    val set = setName.getOrElse(s.storageDeviceSet.uuid.toString)
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Pool: ${s.name}"
    lines += s"  UUID:         ${s.poolId.uuid}"
    lines += s"  Pool Group:   ${formatPoolGroupRef(s.poolGroup, poolGroupNames)}"
    lines += s"  IDA:          ${s.ida}"
    lines += s"  Max Slice Sz: ${s.maxSliceSize.map(_.toString).getOrElse("none declared")}"
    lines += s"  Max Obj Size: ${s.maxObjectSize.getOrElse(SizeLimits.MaxObjectBytes)}"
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
                                            parentName: Option[String],
                                            poolGroupNames: Map[StoragePoolGroupId, String] = Map.empty): String =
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
    if s.poolGroups.isEmpty then
      lines += "  Pool Groups:    none"
    else
      lines += "  Pool Groups:"
      s.poolGroups.foreach(g => lines += s"    ${formatPoolGroupRef(g, poolGroupNames)}")
    if s.assignedPools.isEmpty then
      lines += "  Assigned Pools: none"
    else
      lines += "  Assigned Pools:"
      s.assignedPools.foreach(p => lines += s"    ${p.uuid}")
    lines += s"  Pending Transfers: ${s.pendingTransfers.length}"
    lines.mkString("\n")

  private[cmdline] def formatAllocationGroupState(s: AllocationGroupState,
      poolGroupNames: Map[StoragePoolGroupId, String] = Map.empty): String =
    val lines = scala.collection.mutable.ListBuffer[String]()
    lines += s"Allocation Group: ${s.name}"
    lines += s"  UUID:  ${s.groupId.uuid}"
    lines += s"  Level: ${s.level}"
    lines += s"  IDA Policy: ${s.idaPolicy}"
    lines += s"  IDA: ${s.ida.map(_.toString).getOrElse("any")}"
    lines += s"  Metadata group: ${if s.isMetadataGroup then "yes" else "no"}"
    lines += s"  Usage: ${formatBytes(s.currentUsage)} / ${formatBytes(s.maximumSize)}"
    lines += s"  Max Slice Size:  ${s.maxSliceSize.map(_.toString).getOrElse("none declared")}"
    lines += s"  Max Object Size: ${s.maxObjectSize.getOrElse(SizeLimits.MaxObjectBytes)}"
    if s.poolGroups.isEmpty then
      lines += "  Pool Groups: none"
    else
      lines += "  Pool Groups:"
      s.poolGroups.foreach(g => lines += s"    ${formatPoolGroupRef(g, poolGroupNames)}")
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

  /** The names of pool groups, leaving out any that can't be read */
  private def poolGroupNames(client: AspenClient, ids: List[StoragePoolGroupId])
                            (using ExecutionContext): Future[Map[StoragePoolGroupId, String]] =
    Future.sequence(ids.map(id => optName(client.getStoragePoolGroupState(id))(_.name).map(_.map(id -> _)))).
      map(_.flatten.toMap)

  /** The device sets outside `target`, its pool group's set, that hold some of `pool`'s stores, as a migrating pool's
    * do. `target` need not be the pool's own set: the group may have moved again since the pool's migration started.
    * Best effort: a device or set that can't be read is left out
    *
    * @param device,set read a device and a device set
    */
  private[cmdline] def setsStillHolding(pool: StoragePoolState,
                                        target: StorageDeviceSetId,
                                        device: StorageDeviceId => Future[StorageDeviceState],
                                        set: StorageDeviceSetId => Future[StorageDeviceSetState])
                                       (using ExecutionContext): Future[List[StorageDeviceSetId]] =
    def within(setId: StorageDeviceSetId): Future[Boolean] =
      if setId == target then
        Future.successful(true)
      else
        set(setId).flatMap(_.parent.fold(Future.successful(false))(within))

    // The set of one store's device, if it is outside the target
    def outside(entry: StoragePoolState.StoreEntry): Future[Option[StorageDeviceSetId]] =
      (for
        state <- device(entry.storageDeviceId)
        inside <- within(state.storageDeviceSet)
      yield Option.unless(inside)(state.storageDeviceSet)).recover { case _ => None }

    Future.sequence(pool.stores.toList.map(outside)).map(_.flatten.distinct)

  def list_pool_groups(session: ClientSession): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f = client.listStoragePoolGroups().flatMap: entries =>
      Future.sequence(entries.sortBy(_._1).map((_, id) => client.getStoragePoolGroupState(id)))

    awaitAndReport(f):
      case Success(Nil) => println("No Pool Groups found")
      case Success(groups) =>
        val width = groups.map(_.name.length).max
        println("Pool Groups")
        groups.foreach(g => println(s"  ${g.name.padTo(width, ' ')}  ${g.groupId.uuid}  ${g.purpose}"))
      case Failure(err) => println(s"Error listing pool groups: ${failureReason(err)}")

  def show_pool_group(session: ClientSession, ref: String): Int =
    configureLogging()
    val (client, network, _) = createAspenClient(session)
    network.startIoThread(client)
    given ExecutionContext = client.clientContext

    val f = for
      group <- findPoolGroup(client, ref)
      pools <- Future.sequence(group.pools.map(client.getStoragePoolState))
      migrating = pools.filter(_.migration.exists(_.status == StoragePoolState.MigrationStatus.InProgress))
      stillIn <- Future.sequence(migrating.map: p =>
        setsStillHolding(p, group.storageDeviceSet, client.getStorageDeviceState, client.getStorageDeviceSetState).
          map(p.poolId -> _))
      allocationGroupIds = (group.allocationGroups ++ group.metadataGroup ++
        pools.flatMap(_.allocationGroups).map(AllocationGroupId(_))).distinct
      allocationGroupNames <- Future.sequence(allocationGroupIds.map: id =>
        optName(client.getAllocationGroupState(id))(_.name).map(_.map(id -> _)))
      setIds = (group.storageDeviceSet :: pools.map(_.storageDeviceSet) ::: stillIn.flatMap(_._2)).distinct
      setNames <- Future.sequence(setIds.map: id =>
        optName(client.getStorageDeviceSetState(id))(_.name).map(_.map(id -> _)))
    yield formatPoolGroupState(group, pools, allocationGroupNames.flatten.toMap, setNames.flatten.toMap, stillIn.toMap)

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing pool group: ${failureReason(err)}")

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
        groupNames <- poolGroupNames(client, List(pool.poolGroup))
      yield formatPoolState(pool, setName, groupNames)).recoverWith:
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
        groupNames <- poolGroupNames(client, set.poolGroups)
      yield formatDeviceSetState(set, parentName, groupNames)).recoverWith:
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
        groupNames <- poolGroupNames(client, group.poolGroups)
      yield formatAllocationGroupState(group, groupNames)).recoverWith:
        case _: NoSuchElementException => Future.failed(EntityNotFound("allocation group", ref))

    awaitAndReport(f):
      case Success(text)              => println(text)
      case Failure(e: EntityNotFound) => println(s"Error: ${e.getMessage}")
      case Failure(err)               => println(s"Error showing allocation group: ${err.getMessage}")

}

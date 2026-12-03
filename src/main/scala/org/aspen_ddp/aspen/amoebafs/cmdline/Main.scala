package org.aspen_ddp.aspen.amoebafs.cmdline

import org.aspen_ddp.aspen.amoebafs.FileSystem
import org.aspen_ddp.aspen.amoebafs.impl.StaticTypeRegistry
import org.aspen_ddp.aspen.amoebafs.impl.simple.SimpleFileSystem
import org.aspen_ddp.aspen.amoebafs.nfs.{AmoebaNFS, AmoebaNFSOperationExecutor}
import org.aspen_ddp.aspen.client.internal.allocation.PoolObjectAllocator
import org.aspen_ddp.aspen.cmdline.{ClientSession, Command, CommandLineProgram}
import org.aspen_ddp.aspen.cmdline.ClientSession.createAspenClient
import org.aspen_ddp.aspen.cmdline.CommandSupport.{awaitAndReport, configureLogging, list_entries}
import org.aspen_ddp.aspen.common.objects.KeyAlreadyExists
import org.dcache.nfs.ExportFile
import org.dcache.nfs.v4.NFSServerV41
import org.dcache.nfs.v4.xdr.nfs4_prot
import org.dcache.oncrpc4j.rpc.{OncRpcProgram, OncRpcSvcBuilder}
import scopt.OptionDef

import java.io.StringReader
import java.util.concurrent.Executors
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{Await, ExecutionContext}
import scala.util.{Failure, Success}

/** The `amoebafs` command line program */
object Main extends CommandLineProgram[AmoebafsArgs]("amoebafs"):

  def emptyArgs: AmoebafsArgs = AmoebafsArgs()

  /** How many NFS operations the amoebafs server runs at once. Each blocks its thread for its whole Aspen I/O, so the
    * library's default of two per CPU would let a few slow ones hold up the rest, lease renewals included. */
  val NfsWorkerThreads: Int = 256

  private def serveArgs(p: ArgParser): List[OptionDef[?, AmoebafsArgs]] =
    import p.*
    List(
      clientConfigArg(p),
      bootstrapHostOption(p),

      networkCacheDirOption(p,
        "Directory in which to cache network lookups across restarts. It must not be shared by two AmoebaFS processes"),

      p.opt[os.Path]("exports").valueName("<file>").
        text(s"NFS export table in exports(5) syntax, as nfs4j parses it. Default: ${AmoebaFSDefaultExports.trim}").
        action((x, c) => c.copy(exportsFile = Some(x))),

      arg[String]("<filesystem-name>").text("Name of the filesystem to serve. It must already exist; create one with amoebafs create").
        action( (x, c) => c.copy(fsName=x)).
        validate( x => if (x.nonEmpty) success else failure("Filesystem name must not be empty"))
    )

  private def createArgs(p: ArgParser): List[OptionDef[?, AmoebafsArgs]] =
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

  val Commands: List[Command[AmoebafsArgs]] = List(
    Command("serve", "Launches an AmoebaFS NFS server", serveArgs,
      c => run_amoebafs(c.session, c.fsName, c.client.networkCacheDir, c.exportsFile)),
    Command("create", "Creates a new AmoebaFS filesystem", createArgs,
      c => create_filesystem(c.session, c.fsName, c.poolName)),
    Command("list", "Lists all AmoebaFS filesystems", configOnlyArgs,
      c => list_entries(c.session, "Filesystems", _.listRegisteredIds(FileSystem.RegistryNamespace), identity)),
  )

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
      StaticTypeRegistry.factories)

    network.startIoThread(client)

    // Load only. Creating a filesystem is an explicit act -- amoebafs create -- so that a
    // typo in the name serves an empty new filesystem instead of the one that was wanted.
    //
    // awaitAndReport isn't usable here: this path has to keep the loaded filesystem rather
    // than just report on it, and it never returns to the caller once the server is up.
    val fs = Await.ready(SimpleFileSystem.load(client, fsName),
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

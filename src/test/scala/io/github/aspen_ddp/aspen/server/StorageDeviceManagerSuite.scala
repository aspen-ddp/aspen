package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestTLS}
import io.github.aspen_ddp.aspen.common.metadata.{HostId, StorageDeviceSetId}

import java.io.{IOException, OutputStream}
import java.net.URI
import java.nio.ByteBuffer
import java.nio.channels.SeekableByteChannel
import java.nio.file.attribute.*
import java.nio.file.spi.FileSystemProvider
import java.nio.file.*
import java.util.UUID
import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}

class StorageDeviceManagerSuite extends IntegrationTestSuite:

  private val systemId = UUID.fromString("22222222-2222-2222-2222-222222222222")
  private val bootstrapSet = StorageDeviceSetId.BootstrapStorageDeviceSetId

  /** Temp trees created by the current test, removed by subFixtureTeardown. */
  private val tempRoots = mutable.ListBuffer[os.Path]()

  /** Creates a tracked temp directory that teardown will remove. */
  private def newTempDir(prefix: String): os.Path =
    val dir = os.temp.dir(prefix = prefix, deleteOnExit = false)
    tempRoots += dir
    dir

  override def subFixtureTeardown(): Unit =
    tempRoots.foreach(deleteTree)
    tempRoots.clear()

  /** Removes a tree. Symlinks are unlinked rather than followed, and owner write/execute is
   *  restored first so the read-only device directory left by the ConfigWriteFailed test can
   *  still be removed. */
  private def deleteTree(root: os.Path): Unit =
    try
      os.walk(root, includeTarget = true).filter(os.isDir(_, followLinks = false)).foreach: dir =>
        os.perms.set(dir, os.perms(dir) + PosixFilePermission.OWNER_WRITE + PosixFilePermission.OWNER_EXECUTE)
      os.remove.all(root)
    catch
      case _: Throwable => ()

  private val (tlsCert, tlsKey) = TestTLS.credentials(HostId.BootstrapHostId.uuid)

  /** A HostConfig for the TestNetwork's bootstrap host. Only hostId and aspenSystemId
   *  are consulted by createStorageDevice; the rest is filler. */
  private def hostConfig(sysId: UUID = systemId) = HostConfig(
    HostId.BootstrapHostId,
    sysId,
    "testhost",
    "localhost",
    1234,
    1235,
    1236,
    tlsCert,
    tlsKey)

  /** Creates `<tmp>/host/storage-devices` and returns the host directory. */
  private def newHostDir(): os.Path =
    val base = newTempDir("aspen-sdm-test")
    val hostDir = base / "host"
    os.makeDir.all(hostDir / StorageDeviceManager.StorageDevicesDirName)
    hostDir

  atest("deviceDirectory resolves <host-dir>/storage-devices/<name>"):
    Future.successful(
      StorageDeviceManager.deviceDirectory(os.Path("/srv/aspen/node_a"), "dev2") should be(
        os.Path("/srv/aspen/node_a/storage-devices/dev2")))

  atest("rejects a host config from a different Aspen system"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    recoverToSucceededIf[StorageDeviceManager.WrongAspenSystem](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(UUID.randomUUID()), hostDir, dir, bootstrapSet, systemId))

  atest("rejects a device directory that is a grandchild of storage-devices"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "foo/bar")
    os.makeDir.all(dir)
    recoverToSucceededIf[StorageDeviceManager.DeviceDirectoryNotUnderHost](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("rejects a device name that escapes upward"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "..")
    recoverToSucceededIf[StorageDeviceManager.DeviceDirectoryNotUnderHost](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("rejects a device name that escapes past the filesystem root"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, List.fill(hostDir.segmentCount + 3)("..").mkString("/"))
    dir should be(os.root)
    recoverToSucceededIf[StorageDeviceManager.DeviceDirectoryNotUnderHost](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("rejects an absolute device name"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val elsewhere = newTempDir("aspen-elsewhere")
    val dir = StorageDeviceManager.deviceDirectory(hostDir, elsewhere.toString)
    recoverToSucceededIf[StorageDeviceManager.DeviceDirectoryNotUnderHost](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("rejects a device directory that does not exist"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "nope")
    recoverToSucceededIf[StorageDeviceManager.DeviceDirectoryNotFound](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("rejects a device directory that already holds a device config"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    os.write(dir / StorageDeviceConfig.configFilename, "storage-device-id: x\n")
    recoverToSucceededIf[StorageDeviceManager.DeviceAlreadyConfigured](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))

  atest("creates the device and writes its config into a plain directory"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    for
      deviceId <- StorageDeviceManager.createStorageDevice(
                    client, hostConfig(), hostDir, dir, bootstrapSet, systemId)
      _        <- waitForTransactionsToComplete()
      ds       <- client.getStorageDeviceState(deviceId)
    yield
      val written = dir / StorageDeviceConfig.configFilename
      os.isFile(written) should be(true)
      val cfg = StorageDeviceConfig.loadStorageDeviceConfig(written)
      cfg.storageDeviceId should be(deviceId)
      DeviceMarkers.readOwningHost(dir) should be(Some(hostConfig().hostId))
      // A device is created with its CRL directory, or its first stores would be taken to have lost it
      os.isDir(io.github.aspen_ddp.aspen.server.crl.CrashRecoveryLog.deviceCrlDir(dir)) should be(true)
      cfg.aspenSystemId should be(systemId)
      ds.hostId should be(HostId.BootstrapHostId)
      ds.storageDeviceSet should be(bootstrapSet)

  atest("accepts a symlink under storage-devices and writes the config through it"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val elsewhere = newTempDir("aspen-real-device")
    val link = hostDir / StorageDeviceManager.StorageDevicesDirName / "dev2"
    os.symlink(link, elsewhere)
    for
      deviceId <- StorageDeviceManager.createStorageDevice(
                    client, hostConfig(), hostDir, link, bootstrapSet, systemId)
      _        <- waitForTransactionsToComplete()
    yield
      val written = elsewhere / StorageDeviceConfig.configFilename
      os.isFile(written) should be(true)
      StorageDeviceConfig.loadStorageDeviceConfig(written).storageDeviceId should be(deviceId)

  atest("reports ConfigWriteFailed, naming the device, when the write fails"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    os.perms.set(dir, "r-xr-xr-x")
    // A process running as root can still write to a read-only directory.
    assume(!dir.toIO.canWrite)
    recoverToExceptionIf[StorageDeviceManager.ConfigWriteFailed](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))
      .flatMap: err =>
        err.getMessage should include(err.storageDeviceId.uuid.toString)
        // The device really was registered -- that is what makes the id actionable.
        waitForTransactionsToComplete().flatMap: _ =>
          client.getStorageDeviceState(err.storageDeviceId).map: ds =>
            ds.hostId should be(HostId.BootstrapHostId)

  atest("removes the config file it created when the write itself fails"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    val configFile = dir / StorageDeviceConfig.configFilename
    // Only the two paths handed to createStorageDevice live on the failing filesystem;
    // every assertion below is made against the real one.
    val fs = FailAfterCreateFileSystem()
    recoverToExceptionIf[StorageDeviceManager.ConfigWriteFailed](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), fs.wrap(hostDir), fs.wrap(dir), bootstrapSet, systemId))
      .map: err =>
        // Both halves are needed. The first two show the failure really was the injected
        // mid-write one, with the file already created -- a failure at open would leave
        // nothing to roll back and make the last assertion pass for the wrong reason.
        fs.created should be(List(configFile))
        err.getCause.getMessage should be(FailAfterCreateFileSystem.InjectedWriteFailure)
        os.exists(configFile) should be(false)

  atest("does not remove a config that appeared during the transaction"):
    given ExecutionContext = executionContext
    val hostDir = newHostDir()
    val dir = StorageDeviceManager.deviceDirectory(hostDir, "dev2")
    os.makeDir.all(dir)
    // os.exists follows symlinks so the guard sees no config; os.write creates the file
    // exclusively, which fails on the link itself -- the same arm a lost race takes.
    val cfg = dir / StorageDeviceConfig.configFilename
    os.symlink(cfg, dir / "no-such-target")
    recoverToExceptionIf[StorageDeviceManager.ConfigWriteFailed](
      StorageDeviceManager.createStorageDevice(
        client, hostConfig(), hostDir, dir, bootstrapSet, systemId))
      .map: err =>
        err.getCause shouldBe a[FileAlreadyExistsException]
        os.exists(cfg, followLinks = false) should be(true)


/** A filesystem identical to the default one except that a write to a freshly created file
 *  fails after the file exists: newByteChannel performs the real create, honouring the
 *  caller's open options, then hands back a channel that throws on the first write.
 *
 *  This scaffolding exists because nothing on a real filesystem reaches that arm here. A
 *  read-only directory fails at open, before any file exists, so the rollback has nothing
 *  to remove; a directory or a symlink occupying the config path is either rejected by the
 *  os.exists guard or fails at open with FileAlreadyExists, which is the one arm that
 *  deliberately does not delete.
 */
private class FailAfterCreateFileSystem extends FileSystem:
  private val delegate = FileSystems.getDefault
  private val prov = FailAfterCreateProvider(this)

  /** Real paths this filesystem created before failing the write, in creation order. */
  var created: List[os.Path] = Nil

  /** Presents `p` to the code under test as a path belonging to this filesystem. */
  def wrap(p: os.Path): os.Path = os.Path(wrapNIO(p.toNIO))

  private def wrapNIO(p: Path): Path = WrappedPath(this, p)

  override def provider(): FileSystemProvider = prov
  override def close(): Unit = ()
  override def isOpen(): Boolean = true
  override def isReadOnly(): Boolean = false
  override def getSeparator(): String = delegate.getSeparator
  override def getRootDirectories(): java.lang.Iterable[Path] = throw new UnsupportedOperationException
  override def getFileStores(): java.lang.Iterable[FileStore] = throw new UnsupportedOperationException
  override def supportedFileAttributeViews(): java.util.Set[String] = delegate.supportedFileAttributeViews()
  override def getPath(first: String, more: String*): Path = wrapNIO(delegate.getPath(first, more*))
  override def getPathMatcher(syntaxAndPattern: String): PathMatcher = throw new UnsupportedOperationException
  override def getUserPrincipalLookupService(): UserPrincipalLookupService = throw new UnsupportedOperationException
  override def newWatchService(): WatchService = throw new UnsupportedOperationException


private object FailAfterCreateFileSystem:
  /** Message carried by the injected failure, so a test can tell it from any other error. */
  val InjectedWriteFailure = "injected write failure"

  def unwrap(p: Path): Path = p match
    case w: WrappedPath => w.real
    case other => other


/** Delegates everything to the default provider except the create-then-write seam. */
private class FailAfterCreateProvider(fs: FailAfterCreateFileSystem) extends FileSystemProvider:
  import FailAfterCreateFileSystem.unwrap

  private def delegate = FileSystems.getDefault.provider()

  override def newByteChannel(path: Path,
                              options: java.util.Set[? <: OpenOption],
                              attrs: FileAttribute[?]*): SeekableByteChannel =
    val real = unwrap(path)
    // A real create with the caller's options, so CREATE_NEW still means CREATE_NEW, and
    // what survives a swallowed rollback is an empty file rather than a fabricated one.
    Files.newByteChannel(real, options, attrs*).close()
    fs.created = fs.created :+ os.Path(real)
    new SeekableByteChannel:
      override def write(src: ByteBuffer): Int =
        throw new IOException(FailAfterCreateFileSystem.InjectedWriteFailure)
      override def read(dst: ByteBuffer): Int = throw new UnsupportedOperationException("read")
      override def position(): Long = 0
      override def position(newPosition: Long): SeekableByteChannel = this
      override def size(): Long = 0
      override def truncate(size: Long): SeekableByteChannel = this
      override def isOpen(): Boolean = true
      override def close(): Unit = ()

  // os.write routes through newByteChannel above. Anything arriving here is a different
  // write path and must fail loudly rather than pass for the injected failure.
  override def newOutputStream(path: Path, options: OpenOption*): OutputStream =
    throw new UnsupportedOperationException("newOutputStream")

  override def getScheme(): String = "fail-after-create"
  override def newFileSystem(uri: URI, env: java.util.Map[String, ?]): FileSystem =
    throw new UnsupportedOperationException
  override def getFileSystem(uri: URI): FileSystem = fs
  override def getPath(uri: URI): Path = throw new UnsupportedOperationException
  override def newDirectoryStream(dir: Path, filter: DirectoryStream.Filter[? >: Path]): DirectoryStream[Path] =
    throw new UnsupportedOperationException
  override def createDirectory(dir: Path, attrs: FileAttribute[?]*): Unit =
    Files.createDirectory(unwrap(dir), attrs*)
  override def delete(path: Path): Unit = Files.delete(unwrap(path))
  override def copy(source: Path, target: Path, options: CopyOption*): Unit =
    throw new UnsupportedOperationException
  override def move(source: Path, target: Path, options: CopyOption*): Unit =
    throw new UnsupportedOperationException
  override def isSameFile(a: Path, b: Path): Boolean = Files.isSameFile(unwrap(a), unwrap(b))
  override def isHidden(path: Path): Boolean = Files.isHidden(unwrap(path))
  override def getFileStore(path: Path): FileStore = Files.getFileStore(unwrap(path))
  override def checkAccess(path: Path, modes: AccessMode*): Unit =
    delegate.checkAccess(unwrap(path), modes*)
  override def getFileAttributeView[V <: FileAttributeView](path: Path, tpe: Class[V], options: LinkOption*): V =
    Files.getFileAttributeView(unwrap(path), tpe, options*)
  override def readAttributes[A <: BasicFileAttributes](path: Path, tpe: Class[A], options: LinkOption*): A =
    Files.readAttributes(unwrap(path), tpe, options*)
  override def readAttributes(path: Path, attributes: String, options: LinkOption*): java.util.Map[String, Object] =
    Files.readAttributes(unwrap(path), attributes, options*)
  override def setAttribute(path: Path, attribute: String, value: Object, options: LinkOption*): Unit =
    throw new UnsupportedOperationException


/** A Path that delegates to `real` but reports `fs` as its filesystem, so every
 *  filesystem call the code under test makes routes through fs's provider. */
private class WrappedPath(fs: FailAfterCreateFileSystem, val real: Path) extends Path:
  import FailAfterCreateFileSystem.unwrap

  private def rewrap(p: Path): Path = if p == null then null else WrappedPath(fs, p)

  override def getFileSystem(): FileSystem = fs
  override def isAbsolute(): Boolean = real.isAbsolute
  override def getRoot(): Path = rewrap(real.getRoot)
  override def getFileName(): Path = rewrap(real.getFileName)
  override def getParent(): Path = rewrap(real.getParent)
  override def getNameCount(): Int = real.getNameCount
  override def getName(index: Int): Path = rewrap(real.getName(index))
  override def subpath(begin: Int, end: Int): Path = rewrap(real.subpath(begin, end))
  override def startsWith(other: Path): Boolean = real.startsWith(unwrap(other))
  override def endsWith(other: Path): Boolean = real.endsWith(unwrap(other))
  override def normalize(): Path = rewrap(real.normalize)
  override def resolve(other: Path): Path = rewrap(real.resolve(unwrap(other)))
  override def relativize(other: Path): Path = rewrap(real.relativize(unwrap(other)))
  override def toUri(): URI = real.toUri
  override def toAbsolutePath(): Path = rewrap(real.toAbsolutePath)
  override def toRealPath(options: LinkOption*): Path = rewrap(real.toRealPath(options*))
  override def register(watcher: WatchService,
                        events: Array[WatchEvent.Kind[?]],
                        modifiers: WatchEvent.Modifier*): WatchKey =
    throw new UnsupportedOperationException
  override def compareTo(other: Path): Int = real.compareTo(unwrap(other))

  override def equals(other: Any): Boolean = other match
    case w: WrappedPath => real == w.real
    case _ => false
  override def hashCode(): Int = real.hashCode
  override def toString: String = real.toString

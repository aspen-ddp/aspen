package io.github.aspen_ddp.aspen.amoebafs.cmdline

import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.{FilesSystemTestSuite, SimpleFileSystem, SimpleImplementations}
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.cmdline.ConfigError
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.metadata.IDAPolicy
import io.github.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID
import scala.concurrent.Future

class SettingsCommandsSuite extends FilesSystemTestSuite:
  import SettingsCommands.*

  private val metadataPool: ObjectAllocatorId = PoolObjectAllocatorId(PoolId.InitialMetadataPoolId)
  private val metadataGroup: ObjectAllocatorId = GroupObjectAllocatorId(AllocationGroupId.DefaultMetadataGroupId)
  private val metadataPoolName = PoolId.InitialMetadataPoolName
  private val metadataGroupName = AllocationGroupId.DefaultMetadataGroupName

  private val fileUUID = SimpleImplementations.RegularFile.typeUUID
  private val directoryUUID = SimpleImplementations.Directory.typeUUID

  /** A new filesystem with the directories /foo/bar/baz, the file /foo/file, and the symlink /foo/link to /foo/bar */
  private def populated(): Future[FileSystem] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      foo <- mkdir(root, "foo")
      bar <- mkdir(foo, "bar")
      _ <- mkdir(bar, "baz")
      _ <- foo.createFile("file", mode = 0, uid = 1, gid = 2)
      _ <- foo.createSymlink("link", mode = 0, uid = 1, gid = 2, link = "bar")
    yield
      f

  private def mkdir(parent: Directory, name: String): Future[Directory] =
    parent.createDirectory(name, mode = 0, uid = 1, gid = 2).flatMap(parent.fs.loadDirectory)

  private def directory(names: String*): Future[Directory] =
    names.foldLeft(fs.loadRoot()): (fdir, name) =>
      for
        dir <- fdir
        pointer <- dir.lookup(name)
        found <- fs.loadDirectory(pointer.get.asInstanceOf[DirectoryPointer])
      yield
        found

  private def settings(names: String*): Future[DirectorySettings] =
    directory(names*).flatMap(_.getInode()).map(_._1.settings)

  /** The message of `f`'s failure, which must be one line for the user */
  private def refusal(f: => Future[Any]): Future[String] =
    f.failed.map: err =>
      err shouldBe a [ConfigError]
      err.getMessage should not include "\n"
      err.getMessage

  private def group(name: String): Future[ObjectAllocatorId] =
    client.createAllocationGroup(name, level = 0, idaPolicy = IDAPolicy.AllowAll).map(GroupObjectAllocatorId(_))

  atest("an allocator is named by the name or UUID of a pool or group"):
    val expected = List(
      metadataPoolName -> metadataPool,
      metadataPool.uuid.toString -> metadataPool,
      metadataGroupName -> metadataGroup,
      metadataGroup.uuid.toString -> metadataGroup)
    for
      found <- Future.traverse(expected)((ref, _) => allocatorChange(client, Some(ref)))
      absent <- allocatorChange(client, None)
      _ <- populated()
      _ <- setAllocators(fs, "/foo", Some(metadataPoolName), Some(metadataGroupName), Some(metadataPool.uuid.toString))
      set <- settings("foo")
    yield
      found should be (expected.map((_, id) => Some(Some(id))))
      absent should be (None)
      set should be (DirectorySettings(Some(metadataPool), Some(metadataGroup), Some(metadataPool)))

  atest("a name that a pool and a group share is refused, and either UUID works"):
    for
      shared <- group(metadataPoolName)
      err <- refusal(allocatorChange(client, Some(metadataPoolName)))
      byGroup <- allocatorChange(client, Some(shared.uuid.toString))
      byPool <- allocatorChange(client, Some(metadataPool.uuid.toString))
    yield
      err should include (metadataPoolName)
      err should include ("UUID")
      byGroup should be (Some(Some(shared)))
      byPool should be (Some(Some(metadataPool)))

  atest("an unknown name or UUID is refused"):
    val unknown = List("no-such", new UUID(1, 2).toString, "")
    for
      errs <- Future.traverse(unknown)(ref => refusal(allocatorChange(client, Some(ref))))
    yield
      errs.zip(unknown).foreach((err, ref) => err should include (s"'$ref'"))
      succeed

  atest("none removes a setting, even if an allocator is named none"):
    for
      _ <- populated()
      named <- group("none")
      _ <- setAllocators(fs, "/foo", Some(named.uuid.toString), Some(metadataPoolName), None)
      set <- settings("foo")
      _ <- setAllocators(fs, "/foo", Some("none"), None, None)
      removed <- settings("foo")
      _ <- setImplementations(fs, "/foo", Some("simple"), Some("simple"))
      _ <- setImplementations(fs, "/foo", None, Some("none"))
      implementations <- settings("foo")
    yield
      set should be (DirectorySettings(Some(named), Some(metadataPool)))
      removed should be (DirectorySettings(directoryAllocator = Some(metadataPool)))
      implementations should be (removed.copy(fileImplementation = Some(fileUUID)))

  atest("none is refused for the allocators of /"):
    for
      _ <- populated()
      before <- settings()
      err <- refusal(setAllocators(fs, "/", Some(metadataPoolName), None, Some("none")))
      after <- settings()
      _ <- setImplementations(fs, "/", Some("none"), None)
    yield
      err should include ("'none'")
      err should include ("another allocator")
      after should be (before)

  atest("a path may end in a slash, and / is the root"):
    for
      _ <- populated()
      _ <- setAllocators(fs, "/foo/bar/", Some(metadataPoolName), None, None)
      _ <- setAllocators(fs, "/", None, Some(metadataPoolName), None)
      bar <- settings("foo", "bar")
      root <- settings()
      shown <- showAllocators(fs, "/foo/bar/")
    yield
      bar should be (DirectorySettings(inodeAllocator = Some(metadataPool)))
      val bootstrapPool = PoolObjectAllocatorId(radicle.poolId)
      root should be (DirectorySettings(Some(bootstrapPool), Some(metadataPool), Some(bootstrapPool)))
      shown.linesIterator.next() should endWith ("  set on /foo/bar")

  atest("a path is refused if it is relative, or has . or .., a missing component or a file in the middle"):
    val refused = List(
      "" -> "absolute",
      "foo" -> "absolute",
      "/foo/./bar" -> "'.'",
      "/foo/.." -> "'..'",
      "/foo/missing" -> "/foo/missing does not exist",
      "/missing/bar" -> "/missing does not exist",
      "/foo/file/bar" -> "/foo/file is not a directory",
      "/foo/link/baz" -> "/foo/link is a symlink")
    for
      _ <- populated()
      errs <- Future.traverse(refused): (path, _) =>
        Future.traverse(List(
          () => setAllocators(fs, path, Some(metadataPoolName), None, None),
          () => setImplementations(fs, path, Some("simple"), None),
          () => showAllocators(fs, path),
          () => showImplementations(fs, path)))(command => refusal(command()))
    yield
      for
        ((_, expected), messages) <- refused.zip(errs)
        message <- messages
      do
        message should include (expected)
      succeed

  atest("settings can only be set on a directory"):
    for
      _ <- populated()
      file <- refusal(setAllocators(fs, "/foo/file", Some(metadataPoolName), None, None))
      link <- refusal(setAllocators(fs, "/foo/link", Some(metadataPoolName), None, None))
      fileImplementation <- refusal(setImplementations(fs, "/foo/file", Some("simple"), None))
      linkImplementation <- refusal(setImplementations(fs, "/foo/link", Some("simple"), None))
      bar <- settings("foo", "bar")
    yield
      file should include ("/foo/file is not a directory")
      link should include ("/foo/link is a symlink")
      fileImplementation should be (file)
      linkImplementation should be (link)
      bar should be (DirectorySettings())

  atest("a refused option leaves the others unset"):
    for
      _ <- populated()
      _ <- group("any")
      unknown <- refusal(setAllocators(fs, "/foo", Some(metadataPoolName), Some("no-such"), None))
      unsuitable <- refusal(setAllocators(fs, "/foo", Some(metadataPoolName), None, Some("any")))
      unregistered <- refusal(setImplementations(fs, "/foo", Some("simple"), Some(fileUUID.toString)))
      set <- settings("foo")
    yield
      unknown should include ("'no-such'")
      unsuitable should include ("'any'")
      unregistered should include (fileUUID.toString)
      set should be (DirectorySettings())

  atest("implementations are named simple or by UUID, and must be registered for the file type"):
    val unregistered = new UUID(1, 2).toString
    for
      _ <- populated()
      _ <- setImplementations(fs, "/foo", Some("simple"), Some(directoryUUID.toString))
      set <- settings("foo")
      missing <- refusal(setImplementations(fs, "/foo", Some(unregistered), None))
      otherType <- refusal(setImplementations(fs, "/foo", Some(directoryUUID.toString), None))
      unknown <- refusal(setImplementations(fs, "/foo", Some("complex"), None))
      // UUID.fromString accepts it
      short <- refusal(setImplementations(fs, "/foo", Some("1-2-3-4-5"), None))
      after <- settings("foo")
    yield
      implementationChange(None, FileType.File) should be (None)
      implementationChange(Some("none"), FileType.File) should be (Some(None))
      implementationChange(Some("simple"), FileType.File) should be (Some(Some(fileUUID)))
      implementationChange(Some("simple"), FileType.Directory) should be (Some(Some(directoryUUID)))
      set should be (
        DirectorySettings(fileImplementation = Some(fileUUID), directoryImplementation = Some(directoryUUID)))
      missing should include (unregistered)
      otherType should include (directoryUUID.toString)
      unknown should include ("'complex'")
      short should include ("'1-2-3-4-5'")
      after should be (set)

  atest("show-allocator shows where each setting comes from"):
    for
      _ <- populated()
      nvme <- servedPool("nvme")
      archive <- client.createAllocationGroup("archive-hdd", level = 0, ida = Some(net.ida))
      _ <- setAllocators(fs, "/foo/bar", Some("nvme"), Some("nvme"), None)
      _ <- setAllocators(fs, "/", None, None, Some("archive-hdd"))
      below <- showAllocators(fs, "/foo/bar/baz")
      on <- showAllocators(fs, "/foo/bar")
      above <- showAllocators(fs, "/foo")
    yield
      val default = s"pool   aspen-bootstrap  ${radicle.poolId.uuid}  set on /"
      below should be (
        s"""Inode:      pool   nvme         ${nvme.uuid}  set on /foo/bar
           |Directory:  pool   nvme         ${nvme.uuid}  set on /foo/bar
           |Data:       group  archive-hdd  ${archive.uuid}  set on /""".stripMargin)
      on should be (below)
      above should be (
        s"""Inode:      $default
           |Directory:  $default
           |Data:       group  archive-hdd      ${archive.uuid}  set on /""".stripMargin)

  atest("show-allocator of a file shows what the file uses"):
    for
      _ <- populated()
      nvme <- servedPool("nvme")
      _ <- setAllocators(fs, "/foo", Some("nvme"), Some(metadataGroupName), Some(metadataPoolName))
      foo <- directory("foo")
      _ <- foo.createFile("placed", mode = 0, uid = 1, gid = 2)
      _ <- foo.createFIFO("fifo", mode = 0, uid = 1, gid = 2)
      _ <- setAllocators(fs, "/foo", Some("none"), Some("none"), Some("none"))
      placed <- showAllocators(fs, "/foo/placed")
      fifo <- showAllocators(fs, "/foo/fifo")
      link <- showAllocators(fs, "/foo/link")
    yield
      val width = metadataGroupName.length.max(metadataPoolName.length)
      placed should be (
        s"""Inode:  pool   ${"nvme".padTo(width, ' ')}  ${nvme.uuid}
           |Index:  group  ${metadataGroupName.padTo(width, ' ')}  ${metadataGroup.uuid}
           |Data:   pool   ${metadataPoolName.padTo(width, ' ')}  ${metadataPool.uuid}""".stripMargin)
      fifo should be (s"Inode:  pool  nvme  ${nvme.uuid}")
      link should be (s"Inode:  pool  aspen-bootstrap  ${radicle.poolId.uuid}")

  atest("show-implementation shows a directory's settings and a file's implementation"):
    val unregistered = new UUID(1, 2)
    for
      _ <- populated()
      _ <- setImplementations(fs, "/foo", Some("simple"), None)
      bar <- showImplementations(fs, "/foo/bar")
      file <- showImplementations(fs, "/foo/file")
      link <- showImplementations(fs, "/foo/link")
      // As another server could have set it, which has an implementation that this one lacks
      foo <- directory("foo")
      (inode, revision) <- foo.getInode()
      _ <- client.transact: tx =>
        val changed = inode.setSettings(DirectorySettings(fileImplementation = Some(unregistered)))
        Future.successful(tx.overwrite(foo.pointer.pointer, revision, changed.toDataBuffer))
      _ = fs.settingsCache.invalidate(foo.pointer.pointer.id)
      unknown <- showImplementations(fs, "/foo")
    yield
      bar should be (
        s"""File:       simple  $fileUUID  set on /foo
           |Directory:  simple  $directoryUUID  filesystem default""".stripMargin)
      file should be (s"Implementation:  simple  $fileUUID")
      link should be (s"Implementation:  simple  ${SimpleImplementations.Symlink.typeUUID}")
      unknown should be (
        s"""File:       -       $unregistered  set on /foo
           |Directory:  simple  $directoryUUID  filesystem default""".stripMargin)

  atest("a setting from a directory that is not on the path is not shown"):
    for
      _ <- populated()
      _ <- setAllocators(fs, "/foo", Some(metadataPoolName), None, None)
      _ <- showAllocators(fs, "/foo/bar")
      second <- SimpleFileSystem.load(client, "test-fs")
      root <- second.loadRoot()
      pointer <- root.lookup("foo")
      foo <- second.loadDirectory(pointer.get.asInstanceOf[DirectoryPointer])
      _ <- Directory.move(foo, "bar", root, "moved")
      // This server still has the old parent of the directory in its cache
      err <- refusal(showAllocators(fs, "/moved"))
    yield
      err should include ("again")

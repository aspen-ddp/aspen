package io.github.aspen_ddp.aspen.amoebafs.cmdline

import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.amoebafs.error.{InvalidInode, RootNeedsAllocator, UnknownAllocator, UnsuitableDataAllocator,
  UnusableImplementation}
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.SimpleImplementations
import io.github.aspen_ddp.aspen.client.{AspenClient, GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.cmdline.ConfigError

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** What the commands for directory settings do, without the printing. What the user got wrong fails with a ConfigError.
  *
  * Paths are absolute within the filesystem. Symlinks are not followed, and "." and ".." are refused, so the directory
  * that a setting comes from is always on the path given.
  */
object SettingsCommands:

  /** Removes a setting, whatever is named so */
  private val Remove = "none"

  /** The name of the default implementation of each file type */
  private val Simple = "simple"

  /** @param passed the paths of the directories from the root to `pointer`, itself included, by inode number */
  private case class Located(path: String, pointer: InodePointer, passed: Map[Long, String]):

    def directory: DirectoryPointer = pointer match
      case dptr: DirectoryPointer => dptr
      case _: SymlinkPointer => throw ConfigError(s"$path is a symlink, which is not followed")
      case _ => throw ConfigError(s"$path is not a directory")

    /** Where `setting` comes from. The directory can be missing from the path only if one was moved meanwhile */
    def source(setting: Setting[?]): String = setting.source match
      case None => "filesystem default"
      case Some(dptr) => passed.get(dptr.number) match
        case Some(at) => s"set on $at"
        case None => throw movedMeanwhile(path)

  private def movedMeanwhile(path: String): ConfigError =
    ConfigError(s"A directory on the path $path was moved or deleted meanwhile. Try again")

  /** Runs `command` on what is at `path` */
  private def at[T](fs: FileSystem, path: String)(command: Located => Future[T]): Future[T] =
    given ExecutionContext = fs.executionContext

    def descend(from: Located, names: List[String]): Future[Located] = names match
      case Nil => Future.successful(from)
      case name :: below =>
        for
          dir <- fs.loadDirectory(from.directory)
          opointer <- dir.lookup(name)
          childPath = s"${from.path.stripSuffix("/")}/$name"
          pointer = opointer.getOrElse(throw ConfigError(s"$childPath does not exist"))
          found <- descend(Located(childPath, pointer, from.passed + (pointer.number -> childPath)), below)
        yield
          found

    val names = path.split('/').toList.filter(_.nonEmpty)
    if !path.startsWith("/") then
      Future.failed(ConfigError(s"'$path' is not an absolute path within the filesystem"))
    else if names.exists(n => n == "." || n == "..") then
      Future.failed(ConfigError(s"'$path' contains '.' or '..', which are not accepted"))
    else
      fs.loadRoot()
        .flatMap(root => descend(Located("/", root.pointer, Map(root.pointer.number -> "/")), names))
        .flatMap(command)
        .recover:
          case _: InvalidInode => throw movedMeanwhile(path)

  /** The names and ids of all storage pools and allocation groups */
  private def allocators(client: AspenClient): Future[List[(String, ObjectAllocatorId)]] =
    given ExecutionContext = client.clientContext
    for
      pools <- client.listStoragePools()
      groups <- client.listAllocationGroups()
    yield
      pools.map((name, id) => (name, PoolObjectAllocatorId(id))) ++
        groups.map((name, id) => (name, GroupObjectAllocatorId(id)))

  /** The storage pool or allocation group with this name or UUID */
  def allocatorId(client: AspenClient, nameOrUUID: String): Future[ObjectAllocatorId] =
    given ExecutionContext = client.clientContext
    allocators(client).map: all =>
      val byUUID = all.filter((_, id) => id.uuid.toString.equalsIgnoreCase(nameOrUUID))
      val found = if byUUID.nonEmpty then byUUID else all.filter((name, _) => name == nameOrUUID)
      found match
        case List((_, id)) => id
        case Nil => throw ConfigError(s"No storage pool or allocation group has the name or UUID '$nameOrUUID'")
        case _ => throw ConfigError(
          s"Both a storage pool and an allocation group are named '$nameOrUUID'. Give the UUID of one")

  /** The change of an allocator setting that `ref` asks for: the name or UUID of a storage pool or allocation group, or
    * "none" to remove the setting, which is Some(None)
    */
  def allocatorChange(client: AspenClient, ref: Option[String]): Future[Option[Option[ObjectAllocatorId]]] =
    given ExecutionContext = client.clientContext
    ref match
      case None => Future.successful(None)
      case Some(Remove) => Future.successful(Some(None))
      case Some(nameOrUUID) => allocatorId(client, nameOrUUID).map(id => Some(Some(id)))

  private[cmdline] def unsuitableForData(group: String): String =
    s"Allocation group '$group' cannot hold file data, as it has no fixed IDA"

  /** The change of an implementation setting that `ref` asks for: "simple" or a type UUID, or "none" to remove the
    * setting, which is Some(None). Does not check that the UUID is registered
    */
  def implementationChange(ref: Option[String], fileType: FileType.Value): Option[Option[UUID]] =
    ref.map:
      case Remove => None
      case Simple => Some(SimpleImplementations.of(fileType).typeUUID)
      case text =>
        // fromString also accepts shorter forms
        val ouuid = Try(UUID.fromString(text)).toOption.filter(_.toString.equalsIgnoreCase(text))
        Some(ouuid.getOrElse(throw ConfigError(s"'$text' is neither '$Simple', '$Remove' nor a type UUID")))

  /** Makes all the changes given, or none */
  def setAllocators(fs: FileSystem, path: String, inode: Option[String], directory: Option[String],
                    data: Option[String]): Future[Unit] =
    given ExecutionContext = fs.executionContext
    at(fs, path): located =>
      for
        dir <- fs.loadDirectory(located.directory)
        inodeChange <- allocatorChange(fs.client, inode)
        directoryChange <- allocatorChange(fs.client, directory)
        dataChange <- allocatorChange(fs.client, data)
        _ <- dir.changeSettings(SettingsChange(inodeChange, directoryChange, dataChange))
      yield
        ()
    .recover:
      case _: RootNeedsAllocator =>
        throw ConfigError("The allocators of / cannot be removed with 'none', as it has no parent directory. Give " +
          "another allocator instead")
      case UnknownAllocator(id) =>
        throw ConfigError(s"No storage pool or allocation group has the UUID '${id.uuid}'")
      case _: UnsuitableDataAllocator =>
        throw ConfigError(unsuitableForData(data.mkString))

  /** Makes all the changes given, or none */
  def setImplementations(fs: FileSystem, path: String, file: Option[String],
                         directory: Option[String]): Future[Unit] =
    given ExecutionContext = fs.executionContext
    at(fs, path): located =>
      for
        dir <- fs.loadDirectory(located.directory)
        change = SettingsChange(
          fileImplementation = implementationChange(file, FileType.File),
          directoryImplementation = implementationChange(directory, FileType.Directory))
        _ <- dir.changeSettings(change)
      yield
        ()
    .recover:
      case UnusableImplementation(typeUUID, fileType) =>
        val files = if fileType == FileType.Directory then "directories" else "files"
        throw ConfigError(s"No implementation of $files has the type UUID '$typeUUID'")

  /** The allocators of what is created in the directory at `path`, or those that the file there uses */
  def showAllocators(fs: FileSystem, path: String): Future[String] =
    given ExecutionContext = fs.executionContext
    at(fs, path): located =>
      allocators(fs.client).flatMap: all =>
        val names = all.map(_.swap).toMap

        def row(label: String, id: ObjectAllocatorId): List[String] =
          val kind = id match
            case _: PoolObjectAllocatorId => "pool"
            case _: GroupObjectAllocatorId => "group"
          List(label, kind, names.getOrElse(id, "-"), id.uuid.toString)

        def settingRow(label: String, setting: Setting[ObjectAllocatorId]): List[String] =
          row(label, setting.value) :+ located.source(setting)

        val inodeRow = row("Inode:", PoolObjectAllocatorId(located.pointer.pointer.poolId))

        located.pointer match
          case dptr: DirectoryPointer =>
            fs.effectiveSettings(dptr).map: settings =>
              table(
                settingRow("Inode:", settings.inodeAllocator),
                settingRow("Directory:", settings.directoryAllocator),
                settingRow("Data:", settings.dataAllocator))
          case _ =>
            fs.readInode(located.pointer).map:
              case (inode: FileInode, _, _) =>
                val (indexAllocator, _) = inode.contents.nodeAllocator.tiers.head
                table(inodeRow, row("Index:", indexAllocator), row("Data:", inode.dataAllocator))
              case _ => table(inodeRow)

  /** The implementations of what is created in the directory at `path`, or that of the file there */
  def showImplementations(fs: FileSystem, path: String): Future[String] =
    given ExecutionContext = fs.executionContext

    def row(label: String, typeUUID: UUID, fileType: FileType.Value): List[String] =
      val name = if typeUUID == SimpleImplementations.of(fileType).typeUUID then Simple else "-"
      List(label, name, typeUUID.toString)

    at(fs, path): located =>
      def settingRow(label: String, setting: Setting[UUID], fileType: FileType.Value): List[String] =
        row(label, setting.value, fileType) :+ located.source(setting)

      located.pointer match
        case dptr: DirectoryPointer =>
          fs.effectiveSettings(dptr).map: settings =>
            table(
              settingRow("File:", settings.fileImplementation, FileType.File),
              settingRow("Directory:", settings.directoryImplementation, FileType.Directory))
        case pointer =>
          fs.readInode(pointer).map: (inode, _, _) =>
            table(row("Implementation:", inode.typeUUID, inode.fileType))

  /** One line per row, with each column but the last padded to its longest value */
  private def table(rows: List[String]*): String =
    val widths = rows.map(_.init.map(_.length)).transpose.map(_.max)
    rows.map: row =>
      (row.init.zip(widths).map((value, width) => value.padTo(width, ' ')) :+ row.last).mkString("  ")
    .mkString("\n")

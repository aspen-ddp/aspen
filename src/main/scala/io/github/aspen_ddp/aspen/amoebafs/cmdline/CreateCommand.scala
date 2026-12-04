package io.github.aspen_ddp.aspen.amoebafs.cmdline

import io.github.aspen_ddp.aspen.amoebafs.error.UnsuitableDataAllocator
import io.github.aspen_ddp.aspen.amoebafs.impl.simple.SimpleFileSystem
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator}
import io.github.aspen_ddp.aspen.cmdline.ConfigError
import io.github.aspen_ddp.aspen.common.objects.KeyAlreadyExists

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

object CreateCommand:

  /** Creates the filesystem `fsName` and yields its UUID. The allocators are names or UUIDs of storage pools or
    * allocation groups. Those not given are `allocator`. What the user got wrong fails with a ConfigError
    */
  def create(client: AspenClient, fsName: String, allocator: String, inode: Option[String],
             directory: Option[String], data: Option[String]): Future[UUID] =
    given ExecutionContext = client.clientContext

    def find(nameOrUUID: String): Future[ObjectAllocator] =
      SettingsCommands.allocatorId(client, nameOrUUID).flatMap(client.getAllocator)

    def findOptional(nameOrUUID: Option[String]): Future[Option[ObjectAllocator]] =
      Future.traverse(nameOrUUID.toList)(find).map(_.headOption)

    val fcreated = for
      main <- find(allocator)
      inodeAllocator <- findOptional(inode)
      directoryAllocator <- findOptional(directory)
      dataAllocator <- findOptional(data)
      (fsId, _) <- SimpleFileSystem.create(client, main, fsName, inodeAllocator, directoryAllocator, dataAllocator)
    yield
      fsId

    fcreated.recover:
      case _: KeyAlreadyExists => throw ConfigError(s"A filesystem named '$fsName' already exists")
      case _: UnsuitableDataAllocator =>
        val refused = SettingsCommands.unsuitableForData(data.getOrElse(allocator))
        throw ConfigError(if data.isEmpty then s"$refused. Name another allocator for it with --data" else refused)

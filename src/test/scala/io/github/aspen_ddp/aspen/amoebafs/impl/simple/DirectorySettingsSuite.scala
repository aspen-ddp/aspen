package io.github.aspen_ddp.aspen.amoebafs.impl.simple

import com.github.benmanes.caffeine.cache.Ticker
import io.github.aspen_ddp.aspen.amoebafs.*
import io.github.aspen_ddp.aspen.amoebafs.error.{RootNeedsAllocator, UnknownAllocator, UnsuitableDataAllocator,
  UnusableImplementation}
import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.metadata.IDAPolicy
import io.github.aspen_ddp.aspen.common.network.{ClientGossip, TxMessage, TxPrepare}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.*

/** Changes of directories' settings, and how this and other servers come to follow them */
class DirectorySettingsSuite extends FilesSystemTestSuite:

  private val metadataPool: ObjectAllocatorId = PoolObjectAllocatorId(PoolId.InitialMetadataPoolId)

  private def defaultPool: ObjectAllocatorId = PoolObjectAllocatorId(radicle.poolId)

  private val inodesToMetadataPool = SettingsChange(inodeAllocator = Some(Some(metadataPool)))

  /** A new filesystem, its root, and the directory /a/b */
  private def directories(): Future[(FileSystem, Directory, Directory, Directory)] =
    for
      f <- bootstrap()
      _ = fs = f
      root <- f.loadRoot()
      a <- createDirectory(root, "a")
      b <- createDirectory(a, "b")
    yield
      (f, root, a, b)

  private def createDirectory(parent: Directory, name: String): Future[Directory] =
    parent.createDirectory(name, mode = 0, uid = 1, gid = 2).flatMap(parent.fs.loadDirectory)

  /** Pointers have no equality of their own */
  private def found[T](setting: Setting[T]): (T, Option[Long]) = (setting.value, setting.source.map(_.number))

  /** The allocator of new inodes in `directory` as `f` sees it, and the number of the directory that sets it */
  private def inodeAllocator(f: FileSystem, directory: Directory): Future[(ObjectAllocatorId, Option[Long])] =
    f.effectiveSettings(directory.pointer).map(s => found(s.inodeAllocator))

  private def storedInode(directory: Directory): Future[DirectoryInode] =
    directory.fs.readInode(directory.pointer, settled = true).map(_._1.asInstanceOf[DirectoryInode])

  atest("a change applies to the directory and everything below it, and removing it chains up again"):
    for
      (f, root, a, b) <- directories()
      groupId <- client.createAllocationGroup("group", level = 0, idaPolicy = IDAPolicy.AllowAll)
      group = GroupObjectAllocatorId(groupId)
      before <- inodeAllocator(f, b)
      _ <- a.changeSettings(inodesToMetadataPool)
      above <- inodeAllocator(f, root)
      on <- inodeAllocator(f, a)
      below <- inodeAllocator(f, b)
      _ <- b.changeSettings(SettingsChange(inodeAllocator = Some(Some(group))))
      nearest <- inodeAllocator(f, b)
      _ <- b.changeSettings(SettingsChange(inodeAllocator = Some(None)))
      chained <- inodeAllocator(f, b)
      _ <- a.changeSettings(SettingsChange(inodeAllocator = Some(None)))
      after <- inodeAllocator(f, b)
    yield
      before should be ((defaultPool, Some(1L)))
      above should be ((defaultPool, Some(1L)))
      on should be ((metadataPool, Some(a.pointer.number)))
      below should be ((metadataPool, Some(a.pointer.number)))
      nearest should be ((group, Some(b.pointer.number)))
      chained should be ((metadataPool, Some(a.pointer.number)))
      after should be ((defaultPool, Some(1L)))

  atest("a change keeps the settings it does not name, and updates the ctime"):
    val file = SimpleImplementations.RegularFile.typeUUID
    val directory = SimpleImplementations.Directory.typeUUID
    for
      (f, _, a, b) <- directories()
      _ <- a.changeSettings(SettingsChange(Some(Some(metadataPool)), Some(Some(metadataPool)),
        Some(Some(metadataPool)), Some(Some(file)), Some(Some(directory))))
      all <- storedInode(a)
      effective <- f.effectiveSettings(b.pointer)
      _ <- a.setCtime(Timespec(1, 0))
      _ <- a.changeSettings(SettingsChange(dataAllocator = Some(Some(defaultPool)), fileImplementation = Some(None)))
      changed <- storedInode(a)
    yield
      all.settings should be (
        DirectorySettings(Some(metadataPool), Some(metadataPool), Some(metadataPool), Some(file), Some(directory)))
      found(effective.directoryAllocator) should be ((metadataPool, Some(a.pointer.number)))
      found(effective.dataAllocator) should be ((metadataPool, Some(a.pointer.number)))
      found(effective.fileImplementation) should be ((file, Some(a.pointer.number)))
      found(effective.directoryImplementation) should be ((directory, Some(a.pointer.number)))
      changed.settings should be (
        DirectorySettings(Some(metadataPool), Some(metadataPool), Some(defaultPool), None, Some(directory)))
      changed.ctime.seconds should be > 1L
      changed.mtime should be (all.mtime)
      changed.oparent.map(_.number) should be (all.oparent.map(_.number))

  atest("an allocator of the root can be replaced but not removed"):
    for
      (_, root, a, _) <- directories()
      before <- storedInode(root)
      errs <- Future.traverse(List(
        SettingsChange(inodeAllocator = Some(None)),
        SettingsChange(directoryAllocator = Some(None)),
        SettingsChange(dataAllocator = Some(None)),
        inodesToMetadataPool.copy(dataAllocator = Some(None))))(root.changeSettings(_).failed)
      refused <- storedInode(root)
      _ <- root.changeSettings(inodesToMetadataPool)
      _ <- root.changeSettings(SettingsChange(fileImplementation = Some(None), directoryImplementation = Some(None)))
      replaced <- storedInode(root)
      _ <- a.changeSettings(SettingsChange(Some(None), Some(None), Some(None)))
    yield
      errs.toSet should be (Set(RootNeedsAllocator()))
      refused.settings should be (before.settings)
      refused.ctime should be (before.ctime)
      replaced.settings should be (before.settings.copy(inodeAllocator = Some(metadataPool)))

  atest("two servers changing different settings at once both succeed"):
    for
      (_, _, a, _) <- directories()
      second <- SimpleFileSystem.load(client, "test-fs")
      theirs <- second.loadDirectory(a.pointer)
      _ <- Future.sequence(List(
        a.changeSettings(inodesToMetadataPool),
        theirs.changeSettings(SettingsChange(dataAllocator = Some(Some(metadataPool))))))
      inode <- storedInode(a)
    yield
      inode.settings should be (
        DirectorySettings(inodeAllocator = Some(metadataPool), dataAllocator = Some(metadataPool)))

  atest("a refused change changes nothing"):
    val missing = PoolObjectAllocatorId(PoolId(new UUID(1, 2)))
    val unregistered = new UUID(3, 4)
    val symlink = SimpleImplementations.Symlink.typeUUID
    val file = SimpleImplementations.RegularFile.typeUUID
    for
      (f, _, a, _) <- directories()
      groupId <- client.createAllocationGroup("any", level = 0, idaPolicy = IDAPolicy.AllowAll)
      group = GroupObjectAllocatorId(groupId)
      _ <- waitForTransactionsToComplete()
      (_, _, before) <- f.readInode(a.pointer, settled = true)
      refused = List(
        inodesToMetadataPool.copy(directoryAllocator = Some(Some(missing))) -> UnknownAllocator(missing),
        inodesToMetadataPool.copy(dataAllocator = Some(Some(missing))) -> UnknownAllocator(missing),
        SettingsChange(inodeAllocator = Some(Some(missing)), dataAllocator = Some(Some(metadataPool))) ->
          UnknownAllocator(missing),
        inodesToMetadataPool.copy(dataAllocator = Some(Some(group))) -> UnsuitableDataAllocator(group),
        inodesToMetadataPool.copy(fileImplementation = Some(Some(unregistered))) ->
          UnusableImplementation(unregistered, FileType.File),
        inodesToMetadataPool.copy(fileImplementation = Some(Some(symlink))) ->
          UnusableImplementation(symlink, FileType.File),
        inodesToMetadataPool.copy(directoryImplementation = Some(Some(file))) ->
          UnusableImplementation(file, FileType.Directory))
      errs <- Future.traverse(refused)((change, _) => a.changeSettings(change).failed)
      (_, _, after) <- f.readInode(a.pointer, settled = true)
    yield
      errs should be (refused.map(_._2))
      after should be (before)
      net.takeCapturedClientGossip() should be (Nil)

  atest("an empty change writes nothing"):
    for
      (f, _, a, _) <- directories()
      (_, _, before) <- f.readInode(a.pointer, settled = true)
      _ <- a.changeSettings(SettingsChange())
      (_, _, after) <- f.readInode(a.pointer, settled = true)
    yield
      after should be (before)
      net.takeCapturedClientGossip() should be (Nil)

  atest("another server follows a change when its gossip arrives"):
    for
      (f, _, a, b) <- directories()
      second <- SimpleFileSystem.load(client, "test-fs")
      cached <- inodeAllocator(second, b)
      _ <- a.changeSettings(inodesToMetadataPool)
      unaware <- inodeAllocator(second, b)
      _ = client.receiveClientGossip(ClientGossip(UUID.randomUUID(), SettingsGossip.MessageType,
        SettingsGossip.encode(f.uuid, a.pointer.pointer.id)))
      // Runs after the listener: the client's ExecutionContext is the test's, which runs everything in order
      _ <- Future.unit.flatMap(_ => Future(()))
      told <- inodeAllocator(second, b)
    yield
      cached should be ((defaultPool, Some(1L)))
      unaware should be ((defaultPool, Some(1L)))
      told should be ((metadataPool, Some(a.pointer.number)))

  atest("another server follows a change without gossip once its entries expire"):
    @volatile var nanos = 0L
    val ticker = new Ticker:
      def read(): Long = nanos
    for
      (f, _, a, b) <- directories()
      base <- SimpleFileSystem.load(client, "test-fs")
      fsRoot <- client.getRegisteredKeyValueObject(f.uuid)
      kvos <- client.read(fsRoot)
      second = new SimpleFileSystem(client, kvos, base.taskExecutor, settingsTicker = ticker)
      _ <- inodeAllocator(second, b)
      _ <- a.changeSettings(inodesToMetadataPool)
      _ = nanos += 59.seconds.toNanos
      unaware <- inodeAllocator(second, b)
      _ = nanos += 2.seconds.toNanos
      expired <- inodeAllocator(second, b)
    yield
      unaware should be ((defaultPool, Some(1L)))
      expired should be ((metadataPool, Some(a.pointer.number)))

  atest("a change sends one gossip message, after it has committed"):
    @volatile var held = List[TxMessage]()
    def untilHeld(deadline: Deadline): Future[Unit] =
      if held.nonEmpty || deadline.isOverdue() then
        Future.unit
      else
        client.after(1.milli).flatMap(_ => untilHeld(deadline))
    for
      (f, _, a, _) <- directories()
      _ <- waitForTransactionsToComplete()
      _ = net.dropTxMessage =
        case m: TxPrepare =>
          held = held :+ m
          true
        case _ => false
      fchanged = a.changeSettings(inodesToMetadataPool)
      _ <- untilHeld(10.seconds.fromNow)
      prepared = held
      early = net.takeCapturedClientGossip()
      _ = net.dropTxMessage = _ => false
      _ = prepared.foreach(net.deliverTransactionMessage)
      _ <- fchanged
      sent = net.takeCapturedClientGossip()
    yield
      prepared should not be empty
      early should be (Nil)
      sent.map(_.messageType) should be (List(SettingsGossip.MessageType))
      SettingsGossip.decode(sent.head.data) should be (Some((f.uuid, a.pointer.pointer.id)))

  atest("a change that committed with its outcome unknown is followed at once, and sends one gossip message"):
    for
      (f, _, a, b) <- directories()
      _ <- inodeAllocator(f, b)
      _ = net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == a.pointer.pointer.id))
      _ <- a.changeSettings(inodesToMetadataPool)
      changed <- inodeAllocator(f, b)
    yield
      net.pendingUnknownCommits should be (0)
      changed should be ((metadataPool, Some(a.pointer.number)))
      net.takeCapturedClientGossip().size should be (1)

  for unknown <- List(false, true) do
    val outcome = if unknown then ", also if the move's outcome was unknown" else ""
    atest(s"a moved directory inherits from its new parent at once on the server that moved it$outcome"):
      for
        (f, root, a, b) <- directories()
        c <- createDirectory(root, "c")
        below <- createDirectory(b, "below")
        _ <- a.changeSettings(inodesToMetadataPool)
        _ = net.takeCapturedClientGossip()
        before <- inodeAllocator(f, below)
        _ = if unknown then
          net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == a.pointer.pointer.id))
        _ <- Directory.move(a, "b", c, "moved")
        after <- inodeAllocator(f, below)
      yield
        net.pendingUnknownCommits should be (0)
        before should be ((metadataPool, Some(a.pointer.number)))
        after should be ((defaultPool, Some(1L)))
        net.takeCapturedClientGossip() should be (Nil)

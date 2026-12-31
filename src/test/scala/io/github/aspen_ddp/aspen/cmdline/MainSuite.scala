package io.github.aspen_ddp.aspen.cmdline

import java.io.OutputStream
import io.github.aspen_ddp.aspen.client.BootstrapFetcher
import io.github.aspen_ddp.aspen.common.metadata.*
import io.github.aspen_ddp.aspen.common.config.{BootstrapConfig, ClientConfig}
import io.github.aspen_ddp.aspen.common.config.ClientConfig.BootstrapEndpoint
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.rebalancing.StartResult
import io.github.aspen_ddp.aspen.common.ida.{RandomAccessReedSolomon, Replication}
import io.github.aspen_ddp.aspen.common.util.YamlFormat
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists}
import io.github.aspen_ddp.aspen.common.network.tls.{CertificateVerifier, Pem}
import io.github.aspen_ddp.aspen.server.crl.AdmissionTier
import io.github.aspen_ddp.aspen.server.{HostConfig, StorageDeviceManager, StoreConfig, UserJarLoader}
import io.github.aspen_ddp.aspen.server.store.backend.{FsifConfig, RocksDBConfig}
import org.yaml.snakeyaml.parser.ParserException


import java.util.UUID
import java.util.concurrent.TimeoutException
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.concurrent.duration.{DAYS, Duration, DurationInt, HOURS, MILLISECONDS, MINUTES, SECONDS}

class MainSuite extends CommandLineProgramTests:

  programTests(Main, Set("bootstrap", "host"))

  test("resolveRef parses a UUID string and dispatches to byUuid"):
    val u = UUID.fromString("3f1ca5f7-74be-405d-aa48-739fc23651a4")
    var nameCalled = false
    val f = Main.resolveRef[String](
      u.toString,
      uuid => s"uuid:$uuid",
      _ => { nameCalled = true; Future.successful("name") })
    Await.result(f, Duration(1, SECONDS)) shouldBe s"uuid:$u"
    nameCalled shouldBe false

  test("resolveRef falls back to byName for a non-UUID string"):
    val f = Main.resolveRef[String](
      "mypool",
      uuid => s"uuid:$uuid",
      n => Future.successful(s"name:$n"))
    Await.result(f, Duration(1, SECONDS)) shouldBe "name:mypool"

  test("transfer-store names the stores that were not repaired in time, and offers --force"):
    val poolId = PoolId(UUID.randomUUID())
    val message = Main.transferRefusal(StartResult.CatchingUp(Set(StoreId(poolId, 2), StoreId(poolId, 1)))).get
    message should include (s"${StoreId(poolId, 1)}, ${StoreId(poolId, 2)}")
    message should include ("--force")
    Main.transferRefusal(StartResult.Started) shouldBe None

  test("transfer-store says so when it does not finish in time"):
    val Left(message) = Main.awaitTransfer(Future.never, Duration(1, MILLISECONDS)): @unchecked
    message should include ("may still have been started")
    Main.awaitTransfer(Future.successful(Right(())), Duration(1, SECONDS)) shouldBe Right(())
    Main.awaitTransfer(Future.failed(new Exception("broken")), Duration(1, SECONDS)) shouldBe Left("broken")

  test("formatHostState renders identity, ports, and device list"):
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val s = HostState(hostId, "node_a", "127.0.0.1", 4750, 4751, 4752, Set(devId))
    val out = Main.formatHostState(s)
    out should include ("Host: node_a")
    out should include ("11111111-1111-1111-1111-111111111111")
    out should include ("127.0.0.1")
    out should include ("4750")
    out should include ("22222222-2222-2222-2222-222222222222")

  test("formatHostState shows 'none' when there are no devices"):
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val s = HostState(hostId, "node_a", "127.0.0.1", 4750, 4751, 4752, Set.empty)
    Main.formatHostState(s) should include ("Storage Devices:     none")

  test("formatDeviceState renders identity, resolved names, usage, and stores"):
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val storeId = StoreId(PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444")), 0.toByte)
    val stores = Map(storeId ->
      StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Active, None))
    val s = StorageDeviceState(devId, hostId, 512L, 2048L, stores, setId)
    val out = Main.formatDeviceState(s, Some("node_a"), Some("fast-nvme"))
    out should include ("Storage Device: 22222222-2222-2222-2222-222222222222")
    out should include ("node_a")
    out should include ("fast-nvme")
    out should include ("Active")
    out should include (storeId.toString)

  test("formatDeviceState renders device status and Offline stores"):
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val storeId = StoreId(PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444")), 0.toByte)
    val stores = Map(storeId ->
      StorageDeviceState.StoreEntry(StorageDeviceState.StoreStatus.Offline, None))
    val s = StorageDeviceState(devId, hostId, 0L, 0L, stores, setId,
      StorageDeviceState.DeviceStatus.ShuttingDown)
    val out = Main.formatDeviceState(s, None, None)
    out should include ("  Status:     ShuttingDown")
    out should include (s"$storeId  Offline")

  test("formatDeviceState renders health"):
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val plain = StorageDeviceState(devId, hostId, 0L, 0L, Map.empty, setId)
    Main.formatDeviceState(plain, None, None) should include ("  Health:     Healthy")
    val hung = plain.copy(health = StorageDeviceState.HealthStatus.Hung,
      healthSince = HLCTimestamp(1700000000000L << 16),
      healthEvidence = "probe in flight 3m12s")
    val out = Main.formatDeviceState(hung, None, None)
    out should include ("  Health:     Hung since ")
    out should include ("probe in flight 3m12s")

  test("formatDeviceState falls back to raw UUIDs when names are None"):
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val s = StorageDeviceState(devId, hostId, 0L, 0L, Map.empty, setId)
    val out = Main.formatDeviceState(s, None, None)
    out should include ("11111111-1111-1111-1111-111111111111")
    out should include ("33333333-3333-3333-3333-333333333333")
    out should include ("Stores:     none")

  test("formatPoolState renders identity, IDA, device set, and stores"):
    val poolId = PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444"))
    val hostId = HostId(UUID.fromString("11111111-1111-1111-1111-111111111111"))
    val devId  = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val stores = Array(StoragePoolState.StoreEntry(hostId, devId))
    val s = StoragePoolState(poolId, "mypool", Replication(3, 2), None, stores,
      RocksDBConfig(), setId, fileContentId, currentUsage = 1024L, maximumStoreSize = 0L, allocationGroups = Nil)
    val out = Main.formatPoolState(s, Some("fast-nvme"))
    out should include ("Pool: mypool")
    out should include ("44444444-4444-4444-4444-444444444444")
    out should include ("Replication")
    out should include ("fast-nvme")
    out should include ("[0]")
    out should include ("22222222-2222-2222-2222-222222222222")

  test("formatPoolState falls back to set UUID and shows 'none' lists"):
    val poolId = PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val s = StoragePoolState(poolId, "mypool", Replication(3, 2), None, Array.empty,
      RocksDBConfig(), setId, fileContentId)
    val out = Main.formatPoolState(s, None)
    out should include ("33333333-3333-3333-3333-333333333333")
    out should include ("Alloc Groups: none")
    out should include ("Stores:       none")

  test("formatDeviceSetState renders identity, parent name, and members"):
    val setId    = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val parentId = StorageDeviceSetId(UUID.fromString("55555555-5555-5555-5555-555555555555"))
    val devId    = StorageDeviceId(UUID.fromString("22222222-2222-2222-2222-222222222222"))
    val s = StorageDeviceSetState(setId, "fast-nvme", 0, Some(parentId),
      List(devId), Nil, Nil)
    val out = Main.formatDeviceSetState(s, Some("root-set"))
    out should include ("Device Set: fast-nvme")
    out should include ("33333333-3333-3333-3333-333333333333")
    out should include ("Level:    0")
    out should include ("root-set")
    out should include ("22222222-2222-2222-2222-222222222222")

  test("formatDeviceSetState shows 'none' parent and empty member lists"):
    val setId = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val s = StorageDeviceSetState(setId, "root-set", 1, None, Nil, Nil, Nil)
    val out = Main.formatDeviceSetState(s, None)
    out should include ("Parent:   none")
    out should include ("Member Devices: none")
    out should include ("Member Sets:    none")
    out should include ("Assigned Pools: none")
    out should include ("Pending Transfers: 0")

  test("formatAllocationGroupState renders identity, usage, and members"):
    val groupId = AllocationGroupId(UUID.fromString("66666666-6666-6666-6666-666666666666"))
    val member = AllocationGroupState.Member(
      AllocationGroupState.MemberType.Pool,
      UUID.fromString("44444444-4444-4444-4444-444444444444"),
      1024L, 4096L)
    val s = AllocationGroupState(groupId, 0, "gold", List(member), Nil)
    val out = Main.formatAllocationGroupState(s)
    out should include ("Allocation Group: gold")
    out should include ("66666666-6666-6666-6666-666666666666")
    out should include ("Level: 0")
    out should include ("Pool")
    out should include ("44444444-4444-4444-4444-444444444444")

  test("formatAllocationGroupState shows 'none' for empty members and parents"):
    val groupId = AllocationGroupId(UUID.fromString("66666666-6666-6666-6666-666666666666"))
    val s = AllocationGroupState(groupId, 1, "platinum", Nil, Nil)
    val out = Main.formatAllocationGroupState(s)
    out should include ("Members: none")
    out should include ("Parent Groups: none")

  test("formatAllocationGroupState renders the IDA policy and ida"):
    val groupId = AllocationGroupId(UUID.fromString("66666666-6666-6666-6666-666666666666"))
    val exact = AllocationGroupState(groupId, 0, "gold", Nil, Nil,
      idaPolicy = IDAPolicy.ExactMatch, ida = Some(Replication(3, 2)))
    val exactOut = Main.formatAllocationGroupState(exact)
    exactOut should include ("IDA Policy: ExactMatch")
    exactOut should include (s"IDA: ${Replication(3, 2)}")
    val any = Main.formatAllocationGroupState(AllocationGroupState(groupId, 0, "any", Nil, Nil))
    any should include ("IDA Policy: AllowAll")
    any should include ("IDA: any")

  test("formatAllocationGroupState reports whether the group is a metadata group"):
    val groupId = AllocationGroupId(UUID.fromString("66666666-6666-6666-6666-666666666666"))
    Main.formatAllocationGroupState(AllocationGroupState(groupId, 0, "meta", Nil, Nil, isMetadataGroup = true)) should
      include ("Metadata group: yes")
    Main.formatAllocationGroupState(AllocationGroupState(groupId, 0, "gold", Nil, Nil)) should
      include ("Metadata group: no")

  test("formatPoolState reports whether the pool is a metadata pool"):
    val poolId = PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val meta = StoragePoolState(poolId, "mypool", Replication(3, 2), None, Array.empty,
      RocksDBConfig(), setId, fileContentId, isMetadataPool = true)
    Main.formatPoolState(meta, None) should include ("Meta Pool:    yes")
    val plain = StoragePoolState(poolId, "mypool", Replication(3, 2), None, Array.empty,
      RocksDBConfig(), setId, fileContentId)
    Main.formatPoolState(plain, None) should include ("Meta Pool:    no")

  private val settingArgs = Seq("mygroup", "Replication", "3", "2", "2", "myset")
  private val groupArgs = settingArgs ++ Seq("--purpose", "Test objects")

  private def parseCmd(cmd: String, args: String*): Option[Main.Args] = parseClientCommand(Main, cmd, args*)

  //--- Pool groups -----------------------------------------------------------------------

  private def uuid(n: Int): UUID = UUID.fromString(f"00000000-0000-0000-0000-$n%012d")

  private val oldSet = StorageDeviceSetId(uuid(2024))
  private val newSet = StorageDeviceSetId(uuid(2026))
  private val appFiles = AllocationGroupId(uuid(1))
  private val metadataTrees = AllocationGroupId(uuid(2))
  private val fileContentId = StoragePoolGroupId(uuid(3))

  private val setNames = Map(oldSet -> "hdd-2024", newSet -> "hdd-2026")
  private val allocationGroupNames = Map(
    appFiles -> "app-files", metadataTrees -> "aspen-default-storage-pool-metadata")

  private val fileContent = StoragePoolGroupState(fileContentId, "file-content",
    "Contents of user files. Large objects, appended to", RandomAccessReedSolomon(16, 10, 12), None,
    FsifConfig(4096, 200000), maximumStoreSize = 0L, isMetadataPool = false, Some(metadataTrees),
    allocationBitmaps = 25, newSet, List(appFiles), List(1, 2, 3).map(n => PoolId(uuid(100 + n))),
    nextSequence = 4, updateTask = Some(UUID.randomUUID()))

  private def fileContentPool(n: Int, set: StorageDeviceSetId = newSet,
                              allocationGroups: List[AllocationGroupId] = List(appFiles),
                              migration: Option[StoragePoolState.Migration] = None): StoragePoolState =
    StoragePoolState(PoolId(uuid(100 + n)), s"file-content-$n", fileContent.ida, None, Array.empty,
      fileContent.backendConfig, set, fileContentId, allocationGroups = allocationGroups.map(_.uuid),
      migration = migration)

  private def showFileContent(pools: List[StoragePoolState], group: StoragePoolGroupState = fileContent,
                              stillIn: Map[PoolId, List[StorageDeviceSetId]] = Map.empty): String =
    Main.formatPoolGroupState(group, pools, allocationGroupNames, setNames, stillIn)

  private def moving(status: StoragePoolState.MigrationStatus) = Some(StoragePoolState.Migration(newSet, status, UUID.randomUUID()))

  test("formatPoolGroupState matches the documented sample format"):
    showFileContent(List(fileContentPool(1), fileContentPool(2), fileContentPool(3, set = oldSet))) shouldBe
      """Pool Group: file-content
        |  Purpose:           Contents of user files. Large objects, appended to
        |  IDA:               RandomAccessReedSolomon 16/10/12
        |  Backend:           fsif, 200000 segments
        |  Max Store Size:    unbounded
        |  Metadata Group:    aspen-default-storage-pool-metadata
        |  Device Set:        hdd-2026          2 of 3 pools moved
        |  Allocation Groups: app-files         3 of 3 pools added
        |  Pool Updates:      running
        |  Pools:
        |    file-content-1   hdd-2026
        |    file-content-2   hdd-2026
        |    file-content-3   hdd-2024, moving to hdd-2026""".stripMargin

  test("formatPoolGroupState does not count a migrating pool as moved, and names the sets its stores are still in"):
    val pools = List(
      fileContentPool(1, migration = moving(StoragePoolState.MigrationStatus.Complete)),
      fileContentPool(2, migration = moving(StoragePoolState.MigrationStatus.InProgress)),
      fileContentPool(3, migration = moving(StoragePoolState.MigrationStatus.InProgress)))
    val out = showFileContent(pools, stillIn = Map(pools(1).poolId -> List(oldSet)))
    out should include ("1 of 3 pools moved")
    out should include ("file-content-1   hdd-2026\n")
    out should include ("file-content-2   hdd-2024, moving to hdd-2026\n")
    out should endWith ("file-content-3   moving to hdd-2026")

  test("formatPoolGroupState counts the pools in each allocation group and shows removals still to be made"):
    val group = fileContent.copy(allocationGroups = List(appFiles, metadataTrees))
    val pools = List(fileContentPool(1), fileContentPool(2, allocationGroups = Nil), fileContentPool(3))
    val out = showFileContent(pools, group)
    // A long name widens the column for every row
    out should include (s"  Allocation Groups: ${"app-files".padTo(36, ' ')}2 of 3 pools added\n")
    out should include (s"\n${" " * 21}aspen-default-storage-pool-metadata 0 of 3 pools added\n")

    val unassigned = showFileContent(pools, fileContent.copy(allocationGroups = Nil))
    unassigned should include ("  Allocation Groups: app-files         being removed, 2 of 3 pools still in it\n")

  test("formatPoolGroupState shows that nothing is updating pools that still differ"):
    val pools = List(fileContentPool(1), fileContentPool(2, set = oldSet))
    showFileContent(pools, fileContent.copy(updateTask = None)) should include ("\n  Pool Updates:      not running\n")

  test("formatPoolGroupState says a group with no pools has none"):
    val out = showFileContent(Nil, fileContent.copy(pools = Nil))
    out should include ("  Device Set:        hdd-2026\n")
    out should include ("  Allocation Groups: app-files\n")
    out should endWith ("  Pools:             none")
    out should not include "0 of 0"
    showFileContent(Nil, fileContent.copy(pools = Nil, allocationGroups = Nil)) should
      include ("  Allocation Groups: none\n")

  test("formatPoolGroupState renders the settings the sample does not have"):
    val out = showFileContent(Nil, fileContent.copy(pools = Nil, ida = Replication(3, 2),
      backendConfig = RocksDBConfig(), maxSliceSize = Some(8192), maximumStoreSize = 2048L,
      isMetadataPool = true, metadataGroup = None))
    out should include ("  IDA:               Replication 3/2/2\n")
    out should include ("  Backend:           rocksdb\n")
    out should include ("  Max Slice Size:    8192\n")
    out should include ("  Max Store Size:    2.0 KiB\n")
    out should include ("  Metadata Group:    none (holds metadata pools)\n")

  test("the pool, allocation group and device set displays name their pool groups"):
    val names = Map(fileContentId -> "file-content")
    Main.formatPoolState(fileContentPool(1), None, names) should include (s"Pool Group:   file-content (${uuid(3)})")
    Main.formatPoolState(fileContentPool(1), None) should include (s"Pool Group:   ${uuid(3)}")
    val allocationGroup = AllocationGroupState(appFiles, 0, "app-files", Nil, Nil, poolGroups = List(fileContentId))
    Main.formatAllocationGroupState(allocationGroup, names) should include (s"Pool Groups:\n    file-content (${uuid(3)})")
    Main.formatAllocationGroupState(allocationGroup.copy(poolGroups = Nil), names) should include ("Pool Groups: none")
    val set = StorageDeviceSetState(newSet, "hdd-2026", 0, None, Nil, Nil, Nil, poolGroups = List(fileContentId))
    Main.formatDeviceSetState(set, None, names) should include (s"Pool Groups:\n    file-content (${uuid(3)})")
    Main.formatDeviceSetState(set.copy(poolGroups = Nil), None, names) should include ("Pool Groups:    none")

  //--- Where a migrating pool's stores are ------------------------------------------------

  private val setA = StorageDeviceSetId(uuid(10))
  private val setB = StorageDeviceSetId(uuid(11))
  private val setC = StorageDeviceSetId(uuid(12))
  private val levelOne = StorageDeviceSetId(uuid(13))
  private val childOfLevelOne = StorageDeviceSetId(uuid(14))

  private val deviceSets = List(
    StorageDeviceSetState(setA, "a", 0, None, Nil, Nil, Nil),
    StorageDeviceSetState(setB, "b", 0, None, Nil, Nil, Nil),
    StorageDeviceSetState(setC, "c", 0, None, Nil, Nil, Nil),
    StorageDeviceSetState(levelOne, "level-one", 1, None, Nil, List(childOfLevelOne), Nil),
    StorageDeviceSetState(childOfLevelOne, "child", 0, Some(levelOne), Nil, Nil, Nil)
  ).map(s => s.setId -> s).toMap

  /** The sets reported for a migrating pool on `poolSet` whose stores are on devices of `storeSets`, when its pool
    * group is on `target`. A store on `None` has a device that can't be read
    */
  private def stillHolding(poolSet: StorageDeviceSetId, target: StorageDeviceSetId,
                           storeSets: Option[StorageDeviceSetId]*): List[StorageDeviceSetId] =
    val hostId = HostId(uuid(20))
    val devices = storeSets.zipWithIndex.map((set, i) => StorageDeviceId(uuid(30 + i)) -> set).toList
    val pool = fileContentPool(1, set = poolSet, migration = moving(StoragePoolState.MigrationStatus.InProgress)).
      copy(stores = devices.map((id, _) => StoragePoolState.StoreEntry(hostId, id)).toArray)
    val byId = devices.toMap
    def device(id: StorageDeviceId) = byId(id) match
      case Some(set) => Future.successful(StorageDeviceState(id, hostId, 0L, 0L, Map.empty, set))
      case None => Future.failed(java.util.NoSuchElementException(s"no device $id"))
    Await.result(
      Main.setsStillHolding(pool, target, device, id => Future.successful(deviceSets(id)))(using ExecutionContext.parasitic),
      Duration(1, SECONDS))

  test("setsStillHolding names the level 0 sets outside the pool group's"):
    stillHolding(setB, setB, Some(setA), Some(setB), Some(setA)) shouldBe List(setA)
    stillHolding(setB, setB, Some(setB), Some(setB)) shouldBe Nil

  test("setsStillHolding counts the devices of a level 1 set's child sets as inside it"):
    stillHolding(levelOne, levelOne, Some(childOfLevelOne), Some(setA), Some(childOfLevelOne)) shouldBe List(setA)

  test("setsStillHolding leaves out only the device it can't read"):
    stillHolding(setB, setB, Some(setA), None, Some(setB)) shouldBe List(setA)

  test("setsStillHolding compares with the pool group's set when the group has moved again"):
    // Moving from a to b when the group was sent on to c, and when it was sent back to a
    stillHolding(setB, setC, Some(setA), Some(setB), Some(setB)) shouldBe List(setA, setB)
    stillHolding(setB, setA, Some(setA), Some(setB), Some(setB)) shouldBe List(setB)

  //--- Failure messages -------------------------------------------------------------------

  test("create-pool says when the name of the next pool is taken"):
    Main.createPoolErrorMessage(new KeyAlreadyExists(Key("x")), "file-content") shouldBe
      "Error: pool group 'file-content' can't create a pool: the name of its next pool is already taken"

  test("a failure without a message is described by its kind, never as null"):
    Main.failureReason(new KeyAlreadyExists(Key("x"))) shouldBe "KeyAlreadyExists"
    Main.failureReason(RuntimeException("disk on fire")) shouldBe "disk on fire"
    Main.createPoolErrorMessage(RuntimeException(), "file-content") shouldBe
      "Error creating storage pool: RuntimeException"

  test("reading a new pool's name gives up after its limit, so the pool's id can still be printed"):
    Main.nameWithin(Promise[String]().future, Duration(10, MILLISECONDS)) shouldBe None
    Main.nameWithin(Future.failed(RuntimeException("unreadable")), Duration(1, SECONDS)) shouldBe None
    Main.nameWithin(Future.successful("file-content-1"), Duration(1, SECONDS)) shouldBe Some("file-content-1")

  test("membershipError explains each way an allocation group refuses a pool group"):
    def explain(cause: Throwable, groups: String*) = Main.membershipError(cause, "file-content", groups.toList)
    val id = uuid(3)
    explain(AllocationGroupState.MemberIDAMismatch(id, Some(Replication(5, 4)), Some(Replication(3, 2))), "gold") shouldBe
      Some("Error: allocation group 'gold' does not accept pool group 'file-content': " +
        "its IDA Replication 5/3/4 is not the required Replication 3/2/2")
    explain(AllocationGroupState.MemberLimitIncompatible(id, None, Some(4096)), "gold") shouldBe
      Some("Error: allocation group 'gold' does not accept pool group 'file-content': " +
        "its pools' maxSliceSize is unlimited, the allocation group's is 4096")
    explain(AllocationGroupState.MetadataMembershipMismatch(id, true, false), "gold", "silver") shouldBe
      Some("Error: one of the allocation groups 'gold', 'silver' does not accept pool group 'file-content': " +
        "a metadata pool group can only be assigned to metadata allocation groups")
    explain(AllocationGroupState.MetadataMembershipMismatch(id, false, true), "trees").get should include(
      "only a metadata pool group can be assigned to a metadata allocation group")
    explain(RuntimeException("other"), "gold") shouldBe None

  test("event-log parses its options as HLC bounds, a type and a limit"):
    val bare = parseCmd("event-log").getOrElse(fail("event-log did not parse"))
    bare.mode shouldBe "event-log"
    bare.eventSince shouldBe None
    val a = parseCmd("event-log", "--since", "2026-11-27T20:14:03.112Z", "--until", "2026-11-27T20:15:00Z",
      "--type", "367b01ad-b822-4827-8603-97fb0308abd6", "--limit", "5").getOrElse(fail("options did not parse"))
    val since = java.time.Instant.parse("2026-11-27T20:14:03.112Z").toEpochMilli
    a.eventSince shouldBe Some(HLCTimestamp(since << 16))
    a.eventUntil shouldBe Some(HLCTimestamp((java.time.Instant.parse("2026-11-27T20:15:00Z").toEpochMilli << 16) | 0xFFFFL))
    a.eventType shouldBe Some(UUID.fromString("367b01ad-b822-4827-8603-97fb0308abd6"))
    a.eventLimit shouldBe Some(5)
    parseCmd("event-log", "--since", "yesterday") shouldBe None
    parseCmd("event-log", "--until", "2026-11-27") shouldBe None
    parseCmd("event-log", "--type", "not-a-uuid") shouldBe None
    parseCmd("event-log", "--limit", "0") shouldBe None

  test("event-log takes a read timeout in seconds, 60 by default"):
    import scala.concurrent.duration.DurationInt
    parseCmd("event-log").getOrElse(fail("event-log did not parse")).eventTimeout shouldBe 60.seconds
    parseCmd("event-log", "--timeout", "5").getOrElse(fail("--timeout did not parse")).eventTimeout shouldBe 5.seconds
    parseCmd("event-log", "--timeout", "0") shouldBe None
    parseCmd("event-log", "--timeout", "soon") shouldBe None

  test("event-log-observers and the add/remove commands parse their arguments"):
    parseCmd("event-log-observers").map(_.mode) shouldBe Some("event-log-observers")
    val id = "367b01ad-b822-4827-8603-97fb0308abd6"
    withTempDir("observer-config"): dir =>
      val cfg = emptyFile(dir / "observer.cfg")
      for cmd <- Seq("event-log-add-observer", "event-log-remove-observer") do
        val a = parseCmd(cmd, id).getOrElse(fail(s"$cmd did not parse"))
        a.observerFactory shouldBe id
        a.observerConfigFile shouldBe None
        parseCmd(cmd, id, "--config-file", cfg).flatMap(_.observerConfigFile) shouldBe Some(os.Path(cfg))
        parseCmd(cmd, "not-a-uuid") shouldBe None
        parseCmd(cmd) shouldBe None
        parseCmd(cmd, id, "--config-file", (dir / "missing").toString) shouldBe None

  test("formatEventLine matches the documented sample format"):
    import io.github.aspen_ddp.aspen.common.eventlog.{DropReason, DroppedEvent, Event, EventLogEntry}
    val ts = HLCTimestamp(java.time.Instant.parse("2026-11-27T20:14:05.870Z").toEpochMilli << 16)
    val dropped = DroppedEvent(ts, UUID.fromString("c3d4c3d4-0000-0000-0000-000000000000"),
      DropReason.ExceededMaximumLogEntrySize)
    val droppedEntry = DroppedEvent.entryFor(EventLogEntry(ts, dropped.droppedType, Array.empty),
      DropReason.ExceededMaximumLogEntrySize)
    Main.formatEventLine(droppedEntry, Some(dropped), Some("DroppedEvent")) shouldBe
      "2026-11-27T20:14:05.870Z  DroppedEvent  type=c3d4c3d4-0000-0000-0000-000000000000 " +
        "reason=exceeded maximum log entry size"

    val typeId = UUID.fromString("a1b2a1b2-0000-0000-0000-000000000000")
    val plain = new Event:
      def timestamp = ts
      def typeUUID = typeId
    val entry = EventLogEntry(ts, typeId, new Array[Byte](7))
    Main.formatEventLine(entry, Some(plain), Some("Thing")) shouldBe "2026-11-27T20:14:05.870Z  Thing  7 bytes"
    Main.formatEventLine(entry, Some(plain), None) shouldBe s"2026-11-27T20:14:05.870Z  $typeId  7 bytes"

    val unknown = EventLogEntry(HLCTimestamp(java.time.Instant.parse("2026-11-27T20:14:06.001Z").toEpochMilli << 16),
      typeId, new Array[Byte](312))
    Main.formatEventLine(unknown, None, None) shouldBe s"2026-11-27T20:14:06.001Z  $typeId (no factory, 312 bytes)"

  test("an uncaught exception reaches the host log"):
    withTempDir("host-log-uncaught"): dir =>
      val file = Main.hostLogFile(dir)
      val writer = Main.LogFileWriter(file)
      val log = scribe.Logger().orphan().withHandler(formatter = CommandSupport.logFormat, writer = writer,
        minimumLevel = Some(scribe.Level.Info))
      val thread = new Thread("doomed-thread"):
        override def run(): Unit = throw RuntimeException("thread failure")
      thread.setUncaughtExceptionHandler(Main.logUncaughtExceptions(log))
      thread.start()
      thread.join()
      writer.dispose()
      os.read(file) should include ("doomed-thread")
      os.read(file) should include ("thread failure")

  test("the host log goes to <host-dir>/logs/host.log as plain text, appended across restarts"):
    withTempDir("host-log"): dir =>
      val file = Main.hostLogFile(dir)
      file shouldBe dir / "logs" / "host.log"
      def logTo(msg: String): Unit =
        val writer = Main.LogFileWriter(file)
        // Its own orphan logger: replacing the root logger would race other suites doing the same
        val log = scribe.Logger().orphan().withHandler(formatter = CommandSupport.logFormat, writer = writer,
          minimumLevel = Some(scribe.Level.Info))
        log.info(msg)
        log.debug("below the minimum level")
        writer.dispose()
      logTo("first run")
      logTo("second run")
      val lines = os.read.lines(file)
      lines.size shouldBe 2
      lines(0) should include ("first run")
      lines(1) should include ("second run")
      os.read(file) should not include ("\u001b[")

  test("create-pool-group takes the pool settings, a purpose, allocation groups and --metadata"):
    val parsed = parseCmd("create-pool-group", (groupArgs ++ Seq("4096", "--max-slice-size", "8192",
      "--allocation-group", "gold", "--allocation-group", "silver", "--metadata"))*)
      .getOrElse(fail("create-pool-group did not parse"))
    parsed.mode shouldBe "create-pool-group"
    parsed.newPoolGroupName shouldBe "mygroup"
    parsed.deviceSetName shouldBe "myset"
    parsed.maximumStoreSize shouldBe 4096L
    parsed.maxSliceSize shouldBe Some(8192)
    parsed.purpose shouldBe "Test objects"
    parsed.allocationGroupRefs shouldBe List("gold", "silver")
    parsed.metadataPools shouldBe true

    val plain = parseCmd("create-pool-group", groupArgs*).getOrElse(fail("create-pool-group did not parse"))
    plain.allocationGroupRefs shouldBe Nil
    plain.metadataPools shouldBe false
    plain.metadataGroup shouldBe None

  test("create-pool-group requires a purpose that is not blank"):
    parseCmd("create-pool-group", settingArgs*) shouldBe None
    parseCmd("create-pool-group", (settingArgs ++ Seq("--purpose", ""))*) shouldBe None
    parseCmd("create-pool-group", (settingArgs ++ Seq("--purpose", "  "))*) shouldBe None

  test("create-pool-group --metadata-group stores the group name, and not with --metadata"):
    val named = parseCmd("create-pool-group", (groupArgs ++ Seq("--metadata-group", "gold"))*)
      .getOrElse(fail("create-pool-group did not parse"))
    named.metadataGroup shouldBe Some("gold")
    parseCmd("create-pool-group", (groupArgs ++ Seq("--metadata-group", "gold", "--metadata"))*) shouldBe None

  test("create-pool takes a pool group and nothing else"):
    val parsed = parseCmd("create-pool", "mygroup").getOrElse(fail("create-pool did not parse"))
    parsed.mode shouldBe "create-pool"
    parsed.poolGroupRef shouldBe "mygroup"
    parseCmd("create-pool", settingArgs*) shouldBe None

  test("the single-pool commands are gone"):
    val names = Main.Commands.map(_.name)
    for cmd <- List("create-metadata-pool", "add-pool-to-group", "migrate-pool") do
      names should not contain cmd

  test("the pool group commands parse their arguments"):
    def parsed(cmd: String, args: String*) = parseCmd(cmd, args*).getOrElse(fail(s"$cmd did not parse"))
    for cmd <- List("assign-pool-group", "unassign-pool-group") do
      val c = parsed(cmd, "mygroup", "gold")
      c.poolGroupRef shouldBe "mygroup"
      c.allocationGroupRef shouldBe "gold"
    val moved = parsed("move-pool-group-to-set", "mygroup", "myset")
    moved.poolGroupRef shouldBe "mygroup"
    moved.deviceSetName shouldBe "myset"
    val purposed = parsed("set-pool-group-purpose", "mygroup", "New purpose")
    purposed.poolGroupRef shouldBe "mygroup"
    purposed.purpose shouldBe "New purpose"
    parseCmd("set-pool-group-purpose", "mygroup", " ") shouldBe None
    parsed("list-pool-groups").mode shouldBe "list-pool-groups"
    parsed("show-pool-group", "mygroup").entityRef shouldBe "mygroup"

  test("create-allocation-group --metadata sets the flag"):
    val flagged = parseGroup("g", "0", "replication", "3", "2", "2", "--metadata").getOrElse(fail("did not parse"))
    flagged.newGroupMetadata shouldBe true
    val plain = parseGroup("g", "0", "replication", "3", "2", "2").getOrElse(fail("did not parse"))
    plain.newGroupMetadata shouldBe false

  private def parseGroup(args: String*): Option[Main.Args] =
    withTempDir("parse-group"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("create-allocation-group", "--config", cfgs) ++ args, Main.Args())

  test("create-allocation-group takes the create-pool-group IDA arguments"):
    val parsed = parseGroup("g", "0", "Random-Access-Reed-Solomon", "5", "3", "4", "--cell-size", "128")
      .getOrElse(fail("create-allocation-group did not parse"))
    parsed.newGroupName shouldBe "g"
    parsed.newGroupLevel shouldBe 0
    parsed.allowAnyIda shouldBe false
    Main.createIDA(parsed) shouldBe RandomAccessReedSolomon(5, 3, 4, 128)

  test("create-allocation-group --allow-any-ida needs no IDA arguments"):
    val parsed = parseGroup("g", "1", "--allow-any-ida").getOrElse(fail("did not parse"))
    parsed.allowAnyIda shouldBe true
    parsed.idaType shouldBe ""

  test("create-allocation-group requires an IDA or --allow-any-ida, never both"):
    parseGroup("g", "0") shouldBe None
    parseGroup("g", "0", "replication", "3", "2", "2", "--allow-any-ida") shouldBe None

  test("create-allocation-group rejects incomplete or invalid IDA arguments"):
    parseGroup("g", "0", "replication") shouldBe None
    parseGroup("g", "0", "replication", "3", "2") shouldBe None
    parseGroup("g", "0", "bogus", "3", "2", "2") shouldBe None
    parseGroup("g", "0", "reed-solomon", "5", "2", "4") shouldBe None  // read threshold not a majority

  for cmd <- List("shutdown-device", "restart-device") do
    test(s"$cmd parses a device UUID"):
      withTempDir("parse-device"): dir =>
        val cfgs = emptyFile(dir / "bootstrap.yaml")
        val id = UUID.randomUUID().toString
        val parsed = Main.buildParser.parse(Seq(cmd, "--config", cfgs, id), Main.Args())
          .getOrElse(fail(s"$cmd did not parse"))
        parsed.deviceId shouldBe id

  // The host command reads both files out of the host directory rather than taking the
  // bootstrap config on the command line, so bootstrap must leave both of them behind.
  test("bootstrap writes host and bootstrap config files into the host directory"):
    withTempDir("aspen-bootstrap"): tmp =>
      // The directory and the name are independent, as they are for add-host
      val hostDir = tmp / "srv" / "aspen-host"
      val stdout = java.io.ByteArrayOutputStream()
      val result = Console.withOut(stdout):
        Main.bootstrap(Replication(3, 2), hostDir, "node a: #1", "10.0.0.5", 4750, 4751, 4752,
                       tmp / "aspen-client-config.yaml")
      result shouldBe 0
      stdout.toString should include ("# Aspen Radicle Pointer Definition")

      // Both files hold private keys, so neither may be readable by anyone but the owner.
      val ownerOnly = os.PermSet.fromString("rw-------")
      os.perms(hostDir / HostConfig.configFilename) shouldBe ownerOnly
      os.perms(hostDir / BootstrapConfig.configFilename) shouldBe ownerOnly

      val hostCfg = HostConfig.loadHostConfig(
        hostDir / HostConfig.configFilename)

      val bsCfg = BootstrapConfig.loadBootstrapConfig(
        hostDir / BootstrapConfig.configFilename)

      bsCfg.aspenSystemId shouldBe hostCfg.aspenSystemId
      bsCfg.bootstrapIDA shouldBe Replication(3, 2)
      bsCfg.hosts.map(_.hostId) shouldBe List(hostCfg.hostId)

      val bsHost = bsCfg.hosts.head
      hostCfg.name shouldBe "node a: #1"
      bsHost.name shouldBe "node a: #1"
      bsHost.dataPort shouldBe hostCfg.dataPort
      bsHost.httpPort shouldBe hostCfg.httpPort
      bsHost.storeTransferPort shouldBe hostCfg.storeTransferPort
      bsHost.stores shouldBe (0 until 3).map(i => StoreId(PoolId.BootstrapPoolId, i.toByte)).toList

      // The supplied address is written into both files from separate literals. Asserting the
      // value rather than just that the two agree is what catches only one of them being wired up.
      hostCfg.address shouldBe "10.0.0.5"
      bsHost.address shouldBe "10.0.0.5"

      val ca = Pem.decodeCertificate(bsCfg.caCertificate)
      CertificateVerifier.verify(Pem.decodeCertificate(hostCfg.tlsCertificate), ca) shouldBe hostCfg.hostId.uuid
      ca.getSubjectX500Principal.getName should include (bsCfg.aspenSystemId.toString)

  test("bootstrap creates the initial metadata pool's store directories"):
    withTempDir("aspen-bootstrap"): tmp =>
      val hostDir = tmp / "host"
      val result = Console.withOut(java.io.ByteArrayOutputStream()):
        Main.bootstrap(Replication(3, 2), hostDir, "bootstrap-host", "10.0.0.5", 4750, 4751, 4752,
                       tmp / "aspen-client-config.yaml")
      result shouldBe 0
      val devDir = hostDir / StorageDeviceManager.StorageDevicesDirName / "bootstrap-device"
      for i <- 0 until 3 do
        val storeId = StoreId(PoolId.InitialMetadataPoolId, i.toByte)
        val cfg = StoreConfig.loadStoreConfig(liveCopy(devDir, storeId) / StoreConfig.configFilename)
        cfg.storeId shouldBe storeId
        // Its admission lane reserves room for its marker batches above data traffic (CrlAdmission, crash-recovery-log
        // 6)
        cfg.admissionTier shouldBe AdmissionTier.Metadata
        val bootstrapId = StoreId(PoolId.BootstrapPoolId, i.toByte)
        StoreConfig.loadStoreConfig(liveCopy(devDir, bootstrapId) / StoreConfig.configFilename)
          .admissionTier shouldBe AdmissionTier.Bootstrap

  test("bootstrap creates its stores under live"):
    withTempDir("aspen-bootstrap"): tmp =>
      val hostDir = tmp / "host"
      val result = Console.withOut(java.io.ByteArrayOutputStream()):
        Main.bootstrap(Replication(3, 2), hostDir, "bootstrap-host", "10.0.0.5", 4750, 4751, 4752,
                       tmp / "aspen-client-config.yaml")
      result shouldBe 0
      val devDir = hostDir / StorageDeviceManager.StorageDevicesDirName / "bootstrap-device"
      val listing = io.github.aspen_ddp.aspen.server.host.CopyLayoutDisk.list(devDir)
      val expected = (0 until 3).flatMap(i =>
        List(StoreId(PoolId.BootstrapPoolId, i.toByte), StoreId(PoolId.InitialMetadataPoolId, i.toByte))).toSet
      listing.copies.map(_.storeId).toSet shouldBe expected
      listing.copies.size shouldBe expected.size
      listing.copies.foreach: f =>
        f.phase shouldBe io.github.aspen_ddp.aspen.server.host.Phase.Live
        (f.path / os.up) shouldBe devDir / io.github.aspen_ddp.aspen.server.host.CopyLayout.LiveDirectory
        StoreConfig.loadStoreConfig(f.path / StoreConfig.configFilename).storeId shouldBe f.storeId
      listing.strays shouldBe Nil
      // Nothing is left at a flat store path
      expected.foreach(s => os.exists(devDir / s.directoryName) shouldBe false)

  test("bootstrap writes an owner-only client config caching the bootstrap host"):
    withTempDir("aspen-bootstrap"): tmp =>
      val stdout = java.io.ByteArrayOutputStream()
      Console.withOut(stdout):
        Main.bootstrap(Replication(3, 2), tmp / "bootstrap-host", "bootstrap-host", "10.0.0.5",
                       4750, 4751, 4752, tmp / "aspen-client-config.yaml") shouldBe 0

      val clientCfgFile = tmp / "aspen-client-config.yaml"
      os.exists(clientCfgFile) shouldBe true
      os.perms(clientCfgFile) shouldBe
        os.PermSet.fromString("rw-------")
      stdout.toString should include (s"Client configuration written to $clientCfgFile")

      val hostDir = tmp / "bootstrap-host"
      val hostCfg = HostConfig.loadHostConfig(hostDir / HostConfig.configFilename)
      val bsCfg = BootstrapConfig.loadBootstrapConfig(hostDir / BootstrapConfig.configFilename)

      val clientCfg = ClientConfig.load(clientCfgFile)
      clientCfg.bootstrapHosts shouldBe List(BootstrapEndpoint("10.0.0.5", 4751))
      clientCfg.aspenSystemId shouldBe hostCfg.aspenSystemId

      val ca = Pem.decodeCertificate(bsCfg.caCertificate)
      noException should be thrownBy
        CertificateVerifier.verify(Pem.decodeCertificate(clientCfg.credentials.certificate), ca)

  /** The one Live copy of `storeId` on the device at `devDir` */
  private def liveCopy(devDir: os.Path, storeId: StoreId): os.Path =
    val List(f) = io.github.aspen_ddp.aspen.server.host.CopyLayoutDisk.list(devDir).copies.filter(_.storeId == storeId): @unchecked
    f.path

  private def bootstrapInto(hostDir: os.Path, clientCfgDir: os.Path): Int =
    Main.bootstrap(Replication(3, 2), hostDir, "bootstrap-host", "10.0.0.5", 4750, 4751, 4752,
                   clientCfgDir / "aspen-client-config.yaml")

  test("bootstrap refuses an unwritable client config directory before creating the host"):
    withTempDir("aspen-bootstrap"): tmp =>
      val dir = tmp / "ro"
      os.makeDir(dir, os.PermSet.fromString("r-xr-xr-x"))
      try
        val e = intercept[ConfigError](bootstrapInto(tmp / "host", dir))
        Main.commandErrorMessage(e) shouldBe
          s"Error: bootstrap must create ${dir / "aspen-client-config.yaml"} but the directory " +
          s"$dir cannot be written to"
        os.exists(tmp / "host") shouldBe false
      finally
        os.perms.set(dir, os.PermSet.fromString("rwxr-xr-x"))

  test("bootstrap refuses a client config whose directory does not exist"):
    withTempDir("aspen-bootstrap"): tmp =>
      val e = intercept[ConfigError](bootstrapInto(tmp / "host", tmp / "missing"))
      e.getMessage should include (s"the directory ${tmp / "missing"} does not exist")
      os.exists(tmp / "host") shouldBe false

  test("bootstrap writes the client config to any named file"):
    withTempDir("aspen-bootstrap"): tmp =>
      val cfgFile = tmp / "my-system.yaml"
      Console.withOut(java.io.ByteArrayOutputStream()):
        Main.bootstrap(Replication(3, 2), tmp / "host", "bootstrap-host", "10.0.0.5", 4750, 4751, 4752,
                       cfgFile) shouldBe 0
      ClientConfig.load(cfgFile).bootstrapHosts shouldBe List(BootstrapEndpoint("10.0.0.5", 4751))
      os.exists(tmp / "aspen-client-config.yaml") shouldBe false

  test("bootstrap refuses to overwrite an existing client config"):
    withTempDir("aspen-bootstrap"): tmp =>
      os.write(tmp / "aspen-client-config.yaml", "existing")
      val e = intercept[ConfigError](bootstrapInto(tmp / "host", tmp))
      e.getMessage should include (s"${tmp / "aspen-client-config.yaml"} already exists")
      os.read(tmp / "aspen-client-config.yaml") shouldBe "existing"
      os.exists(tmp / "host") shouldBe false

  test("bootstrap accepts an existing empty host directory but not an initialized one"):
    withTempDir("aspen-bootstrap"): tmp =>
      val hostDir = tmp / "host"
      os.makeDir(hostDir)
      Console.withOut(java.io.ByteArrayOutputStream()):
        bootstrapInto(hostDir, tmp) shouldBe 0
      os.remove(tmp / "aspen-client-config.yaml")

      val e = intercept[ConfigError](bootstrapInto(hostDir, tmp))
      e.getMessage should include (s"$hostDir already contains ${HostConfig.configFilename}")
      os.exists(tmp / "aspen-client-config.yaml") shouldBe false

  test("validateHostAddress accepts IPv4, DNS names, and bracketed IPv6"):
    Main.validateHostAddress("10.0.0.5") shouldBe None
    Main.validateHostAddress("node-a.example.com") shouldBe None
    Main.validateHostAddress("[fd00::5]") shouldBe None
    Main.validateHostAddress("127.0.0.1") shouldBe None

  test("validateHostAddress rejects empty and whitespace-bearing addresses"):
    Main.validateHostAddress("") shouldBe Some("Address must not be empty")
    Main.validateHostAddress("   ") shouldBe Some("Address must not be empty")
    Main.validateHostAddress("node a") shouldBe Some("Address must not contain whitespace")

  test("validateHostAddress rejects a URI scheme"):
    Main.validateHostAddress("tcp://10.0.0.5") shouldBe
      Some("Address must not include a URI scheme; pass just the host (e.g. 10.0.0.5)")

  test("validateHostAddress rejects an embedded port"):
    Main.validateHostAddress("10.0.0.5:4750") shouldBe
      Some("Address must not include a port; use --data-port/--http-port/--store-transfer-port")

  test("validateHostAddress rejects an unbracketed IPv6 literal"):
    Main.validateHostAddress("fd00::5") shouldBe
      Some("IPv6 literals must be bracketed, e.g. [fd00::5]")

  test("isUnreachableAddress flags loopback and the bind wildcard"):
    Main.isUnreachableAddress("localhost") shouldBe true
    Main.isUnreachableAddress("LocalHost") shouldBe true
    Main.isUnreachableAddress("127.0.0.1") shouldBe true
    Main.isUnreachableAddress("127.1.2.3") shouldBe true
    Main.isUnreachableAddress("[::1]") shouldBe true
    Main.isUnreachableAddress("::1") shouldBe true
    Main.isUnreachableAddress("0.0.0.0") shouldBe true
    Main.isUnreachableAddress("[::]") shouldBe true

  test("isUnreachableAddress passes routable addresses"):
    Main.isUnreachableAddress("10.0.0.5") shouldBe false
    Main.isUnreachableAddress("node-a.example.com") shouldBe false
    Main.isUnreachableAddress("[fd00::5]") shouldBe false

  test("commandErrorMessage reports a config that parses but does not validate"):
    Main.commandErrorMessage(new YamlFormat.FormatError("Object Required")) should
      include("Error loading config file")

  test("commandErrorMessage reports a config that does not parse"):
    // Taken from a real SnakeYAML failure rather than a hand-built exception, so this breaks
    // if the hierarchy the clause matches on ever shifts. Malformed YAML raises none of the
    // four types the catch originally listed, which is what let it escape main entirely.
    val yamlEx = intercept[ParserException]:
      BootstrapConfig.parseBootstrapConfig("bootstrap-hosts: [unclosed\n")

    Main.commandErrorMessage(yamlEx) should include("Error parsing config file")

  test("commandErrorMessage reports the remaining expected command failures"):
    Main.commandErrorMessage(new ConfigError("no such pool")) should include("no such pool")
    Main.commandErrorMessage(new TimeoutException()) should include("timed out")
    Main.commandErrorMessage(new IllegalArgumentException("bad width")) should include("bad width")

  test("commandErrorMessage reports unreachable cached hosts"):
    val e = new BootstrapFetcher.NoReachableHosts(List(BootstrapEndpoint("h", 1) -> "refused"))
    Main.commandErrorMessage(e) should include("No cached hosts could be reached")
    Main.commandErrorMessage(e) should startWith("Error: ")

  test("commandErrorMessage reports a bootstrap config for another Aspen system"):
    val e = new BootstrapFetcher.SystemIdMismatch(BootstrapEndpoint("h", 1), new UUID(0, 1), new UUID(0, 2))
    Main.commandErrorMessage(e) shouldBe "Error: " + e.getMessage

  test("commandErrorMessage leaves an unexpected exception unhandled"):
    // The clause set is the set of ways a user can get it wrong. Anything else is a bug and
    // must stay loud, so widening this to NonFatal is what this assertion is here to catch.
    Main.commandErrorMessage.isDefinedAt(new RuntimeException("boom")) shouldBe false
    Main.commandErrorMessage.isDefinedAt(new NullPointerException()) shouldBe false

  test("formatPoolState renders migration status when a migration is recorded"):
    val poolId = PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val target = StorageDeviceSetId(UUID.fromString("66666666-6666-6666-6666-666666666666"))
    val s = StoragePoolState(poolId, "mypool", Replication(3, 2), None, Array.empty,
      RocksDBConfig(), setId, fileContentId,
      migration = Some(StoragePoolState.Migration(
        target, StoragePoolState.MigrationStatus.InProgress, UUID.randomUUID())))
    val out = Main.formatPoolState(s, Some("fast-nvme"))
    out should include ("Migration:")
    out should include ("InProgress")
    out should include ("66666666-6666-6666-6666-666666666666")

  test("formatPoolState omits the migration line when there is no migration"):
    val poolId = PoolId(UUID.fromString("44444444-4444-4444-4444-444444444444"))
    val setId  = StorageDeviceSetId(UUID.fromString("33333333-3333-3333-3333-333333333333"))
    val s = StoragePoolState(poolId, "mypool", Replication(3, 2), None, Array.empty,
      RocksDBConfig(), setId, fileContentId)
    Main.formatPoolState(s, None) should not include "Migration:"

  test("parseRebalancePeriod returns the display form when no period is given"):
    Main.parseRebalancePeriod(None, None) shouldBe Right(None)

  test("parseRebalancePeriod accepts each unit in singular and plural form"):
    Main.parseRebalancePeriod(Some("20"), Some("minutes")) shouldBe Right(Some(Duration(20, MINUTES)))
    Main.parseRebalancePeriod(Some("1"), Some("minute")) shouldBe Right(Some(Duration(1, MINUTES)))
    Main.parseRebalancePeriod(Some("4"), Some("hours")) shouldBe Right(Some(Duration(4, HOURS)))
    Main.parseRebalancePeriod(Some("1"), Some("hour")) shouldBe Right(Some(Duration(1, HOURS)))
    Main.parseRebalancePeriod(Some("7"), Some("days")) shouldBe Right(Some(Duration(7, DAYS)))
    Main.parseRebalancePeriod(Some("1"), Some("day")) shouldBe Right(Some(Duration(1, DAYS)))

  test("parseRebalancePeriod is case-insensitive about units"):
    Main.parseRebalancePeriod(Some("4"), Some("HOURS")) shouldBe Right(Some(Duration(4, HOURS)))

  test("parseRebalancePeriod maps 'disabled' to a zero period"):
    Main.parseRebalancePeriod(Some("disabled"), None) shouldBe Right(Some(Duration.Zero))

  test("parseRebalancePeriod accepts an explicit zero"):
    Main.parseRebalancePeriod(Some("0"), Some("hours")) shouldBe Right(Some(Duration.Zero))

  test("parseRebalancePeriod rejects 'disabled' with a unit"):
    Main.parseRebalancePeriod(Some("disabled"), Some("hours")) shouldBe Left("'disabled' takes no unit")

  test("parseRebalancePeriod rejects a count with no unit"):
    Main.parseRebalancePeriod(Some("4"), None) shouldBe
      Left("a unit is required: minutes, hours, or days")

  test("parseRebalancePeriod rejects an unknown unit"):
    Main.parseRebalancePeriod(Some("4"), Some("weeks")) shouldBe
      Left("unknown unit 'weeks': expected minutes, hours, or days")

  test("parseRebalancePeriod rejects a non-numeric count"):
    Main.parseRebalancePeriod(Some("soon"), Some("hours")) shouldBe
      Left("period must be a whole number")

  test("parseRebalancePeriod rejects a negative count"):
    Main.parseRebalancePeriod(Some("-1"), Some("hours")) shouldBe Left("period must not be negative")

  test("parseRebalancePeriod rejects a count that exceeds Duration's range"):
    Main.parseRebalancePeriod(Some("999999999999999"), Some("days")) shouldBe
      Left("period is too large (maximum ~292 years)")

  test("formatRebalancePeriod renders zero as disabled"):
    Main.formatRebalancePeriod(Duration.Zero) shouldBe "disabled"

  test("formatRebalancePeriod selects the largest unit that divides evenly"):
    Main.formatRebalancePeriod(Duration(20, MINUTES)) shouldBe "20 minutes"
    Main.formatRebalancePeriod(Duration(240, MINUTES)) shouldBe "4 hours"
    Main.formatRebalancePeriod(Duration(7, DAYS)) shouldBe "7 days"
    Main.formatRebalancePeriod(Duration(90, MINUTES)) shouldBe "90 minutes"

  test("formatRebalancePeriod uses singular units for one"):
    Main.formatRebalancePeriod(Duration(1, MINUTES)) shouldBe "1 minute"
    Main.formatRebalancePeriod(Duration(1, HOURS)) shouldBe "1 hour"
    Main.formatRebalancePeriod(Duration(1, DAYS)) shouldBe "1 day"

  test("formatRebalanceStatus reports 'never' and the next poll before the first sweep"):
    val out = Main.formatRebalanceStatus(Duration(8, HOURS), HLCTimestamp.Zero)
    out should include("Automatic rebalancing period: 8 hours")
    out should include("Last sweep:                   never")
    out should include("Next sweep due:               next poll")

  test("formatRebalanceStatus omits the next sweep when disabled"):
    val out = Main.formatRebalanceStatus(Duration.Zero, HLCTimestamp.Zero)
    out should include("Automatic rebalancing period: disabled")
    out should not include "Next sweep due"

  test("formatRebalanceStatus reports both times once a sweep has run"):
    val out = Main.formatRebalanceStatus(Duration(8, HOURS), HLCTimestamp.now)
    out should include("Last sweep:")
    out should include("Next sweep due:")
    out should not include "never"

  test("formatWallTime renders a fixed epoch millisecond value"):
    // Asserted on shape rather than an exact string: the helper renders in the local zone.
    Main.formatWallTime(1_756_742_400_000L) should fullyMatch regex
      """\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}"""

  //--- Help ------------------------------------------------------------------------------

  test("a command's help lists that command's own arguments and options"):
    val help = Main.helpRequest(Seq("bootstrap", "--help")).get
    help should include("<host-directory>")
    help should include("<hostname>")
    help should include("<write-threshold>")
    help should include("--data-port")
    help should include("Port for client/store data traffic (default: 4750)")

  test("command help is offered for an optional trailing argument"):
    Main.helpRequest(Seq("create-pool-group", "--help")).get should include("<maximum-store-size>")

  test("top-level help omits the individual commands' arguments"):
    // The reason the top level was compacted: it used to render every argument of every
    // command inline, which ran to 148 lines.
    val help = Main.helpRequest(Seq("--help")).get
    help should not include "<target-directory>"
    help should not include "--data-port"

  test("--help after a command's arguments is still a help request"):
    Main.helpRequest(Seq("show-pool", "mypool", "--help")).get should
      include("Usage: aspen show-pool")

  test("arguments without --help are not a help request"):
    Main.helpRequest(Seq("create-pool")) shouldBe None
    Main.helpRequest(Seq("show-pool", "mypool")) shouldBe None
    Main.helpRequest(Seq.empty) shouldBe None

  //--- Parser ----------------------------------------------------------------------------
  //
  // The parser is generated from Main.Commands, so these guard the generation: that each
  // command still sets its own mode, that positional arguments still bind in declared
  // order, and that the shared port options still reach the commands that take them.

  test("an unparseable path argument is a usage error"):
    Console.withErr(new java.io.ByteArrayOutputStream):
      Main.buildParser.parse(Seq("list-pools", "--config", "bad\u0000path"), Main.Args()) shouldBe None

  test("a command sets the mode its handler is dispatched on"):
    withTempDir("parse-mode"): dir =>
      val cfg = emptyFile(dir / "bootstrap.yaml")
      Main.buildParser.parse(Seq("list-pools", "--config", cfg), Main.Args()).map(_.mode) shouldBe
        Some("list-pools")
      Main.buildParser.parse(Seq("show-pool", "--config", cfg, "mypool"), Main.Args()).map(_.mode) shouldBe
        Some("show-pool")

  test("positional arguments bind in their declared order"):
    withTempDir("parse-order"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      val cfg = os.Path(cfgs)
      val parsed = Main.buildParser.parse(
        Seq("create-pool-group", "--config", cfgs, "mygroup", "Replication", "3", "2", "2", "myset", "4096",
          "--purpose", "p"),
        Main.Args()).getOrElse(fail("create-pool-group did not parse"))

      parsed.newPoolGroupName shouldBe "mygroup"
      parsed.idaType shouldBe "replication"
      parsed.width shouldBe 3
      parsed.readThreshold shouldBe 2
      parsed.writeThreshold shouldBe 2
      parsed.deviceSetName shouldBe "myset"
      parsed.maximumStoreSize shouldBe 4096L

  test("create-pool-group --backend fsif sizes its segments from the IDA and requires both sizing options"):
    withTempDir("parse-fsif"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      def parse(extra: String*) = Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(
          Seq("create-pool-group", "--config", cfgs) ++ groupArgs ++ extra, Main.Args())

      val rocks = parse().getOrElse(fail("create-pool-group did not parse"))
      Main.poolBackendConfig(rocks, Main.createIDA(rocks)) shouldBe RocksDBConfig()

      val fsif = rocks.copy(backend = "fsif", maxObjectSize = Some(4096), segmentCount = Some(100))
      Main.validatePoolBackend(fsif) shouldBe Right(())
      Main.poolBackendConfig(fsif, Main.createIDA(fsif)) shouldBe FsifConfig.forObjectSize(Replication(3, 2), 4096, 100)
      Main.validatePoolBackend(fsif.copy(maxObjectSize = None)).isLeft shouldBe true
      Main.validatePoolBackend(fsif.copy(segmentCount = None)).isLeft shouldBe true

      parse("--backend", "fsif") shouldBe None
      parse("--backend", "fsif", "--max-object-size", "4096") shouldBe None
      parse("--backend", "fsif", "--segment-count", "100") shouldBe None
      parse("--segment-count", "100") shouldBe None
      parse("--backend", "lmdb") shouldBe None
      parse("--backend", "fsif", "--max-object-size", "0", "--segment-count", "100") shouldBe None

  test("create-pool-group --allocation-bitmaps takes 1 to 256, with --backend fsif only"):
    val fsif = groupArgs ++ Seq("--backend", "fsif", "--max-object-size", "4096", "--segment-count", "100")
    def bitmaps(args: Seq[String]) = parseCmd("create-pool-group", args*).map(_.allocationBitmaps)
    bitmaps(fsif) shouldBe Some(None)
    bitmaps(fsif ++ Seq("--allocation-bitmaps", "10")) shouldBe Some(Some(10))
    bitmaps(fsif ++ Seq("--allocation-bitmaps", "256")) shouldBe Some(Some(256))
    bitmaps(fsif ++ Seq("--allocation-bitmaps", "0")) shouldBe None
    bitmaps(fsif ++ Seq("--allocation-bitmaps", "257")) shouldBe None
    bitmaps(groupArgs ++ Seq("--allocation-bitmaps", "10")) shouldBe None

  test("create-pool-group accepts --backend fsif"):
    withTempDir("parse-fsif-accepted"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      val parsed = Main.buildParser.parse(Seq("create-pool-group", "--config", cfgs) ++ groupArgs ++ Seq(
        "--backend", "fsif", "--max-object-size", "4096", "--segment-count", "100"), Main.Args())
      parsed.map(_.backend) shouldBe Some("fsif")

  test("create-pool-group --metadata refuses --backend fsif"):
    withTempDir("parse-fsif-metadata-refused"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      val err = new java.io.ByteArrayOutputStream()
      val parsed = Console.withErr(err):
        Main.buildParser.parse(Seq("create-pool-group", "--config", cfgs) ++ groupArgs ++ Seq("--metadata",
          "--backend", "fsif", "--max-object-size", "4096", "--segment-count", "100"), Main.Args())
      parsed shouldBe None
      err.toString should include("--backend fsif is not supported for metadata pools")

  test("host --load-jars names a version directory under <host-directory>/jars"):
    withTempDir("parse-load-jars"): dir =>
      def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("host", dir.toString) ++ args, Main.Args())
      parse().map(_.loadJars) shouldBe Some(None)
      parse("--load-jars=latest").map(_.loadJars) shouldBe Some(Some("latest"))
      parse("--load-jars", "1.2.0").map(_.loadJars) shouldBe Some(Some("1.2.0"))
      parse("--load-jars=../elsewhere") shouldBe None
      parse("--load-jars=..") shouldBe None
      parse("--load-jars=") shouldBe None

  test("host --store-threads caps the store threads at a positive count"):
    withTempDir("parse-store-threads"): dir =>
      def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("host", dir.toString) ++ args, Main.Args())
      parse().map(_.storeThreads) shouldBe Some(None)
      parse("--store-threads=2").map(_.storeThreads) shouldBe Some(Some(2))
      parse("--store-threads", "1").map(_.storeThreads) shouldBe Some(Some(1))
      parse("--store-threads=0") shouldBe None
      parse("--store-threads=two") shouldBe None

  test("host --device-io-threads and --device-read-bound take positive counts, defaulting to 4 and 4096"):
    withTempDir("parse-device-io"): dir =>
      def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("host", dir.toString) ++ args, Main.Args())
      parse().map(c => (c.deviceIoThreads, c.deviceReadBound)) shouldBe Some((io.github.aspen_ddp.aspen.server.host.DeviceIo.defaultDataThreads, 4096))
      parse("--device-io-threads=2", "--device-read-bound=10").map(c => (c.deviceIoThreads, c.deviceReadBound)) shouldBe
        Some((2, 10))
      parse("--device-io-threads=0") shouldBe None
      parse("--device-read-bound=0") shouldBe None

  test("host --device-probe-interval and --device-hang-threshold take positive seconds, defaulting to 90 and 120"):
    withTempDir("parse-device-health"): dir =>
      def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("host", dir.toString) ++ args, Main.Args())
      parse().map(c => (c.deviceProbeInterval, c.deviceHangThreshold)) shouldBe Some((90, 120))
      parse("--device-probe-interval", "45", "--device-hang-threshold", "300")
        .map(c => Main.deviceIoConfig(c).probe) shouldBe
        Some(io.github.aspen_ddp.aspen.server.host.HealthProbe.Config(interval = 45.seconds, hangThreshold = 300.seconds))
      parse("--device-probe-interval=0") shouldBe None
      parse("--device-hang-threshold=0") shouldBe None

  test("startHost loads user jars before starting anything and reports a failure clearly"):
    withTempDir("start-host-jars"): dir =>
      // No host config exists, so reaching the LoadError shows the jars are loaded first
      val e = intercept[UserJarLoader.LoadError](Main.startHost(dir, Some("v1")))
      Main.commandErrorMessage(e) shouldBe s"Error: Jar directory does not exist: ${dir / "jars" / "v1"}"

  test("createIDA builds RandomAccessReedSolomon with the requested cell size"):
    val parsed = Main.buildParser.parse(
      Seq("bootstrap", "/tmp/target", "bootstrap-host", "10.0.0.1", "random-access-reed-solomon", "3", "4", "5",
          "--cell-size", "4096"),
      Main.Args()).getOrElse(fail("bootstrap did not parse"))
    Main.createIDA(parsed) shouldBe RandomAccessReedSolomon(5, 3, 4, 4096)
    Main.createIDA(parsed.copy(cellSize = 16)) shouldBe RandomAccessReedSolomon(5, 3, 4)

  test("validateIdaType accepts random-access-reed-solomon"):
    withTempDir("parse-ida"): dir =>
      val cfgs = emptyFile(dir / "bootstrap.yaml")
      val parsed = Main.buildParser.parse(
        Seq("create-pool-group", "--config", cfgs, "mygroup", "Random-Access-Reed-Solomon", "5", "3", "4", "myset", "--cell-size", "128",
          "--purpose", "p"),
        Main.Args()).getOrElse(fail("create-pool-group did not parse"))
      parsed.idaType shouldBe "random-access-reed-solomon"
      parsed.cellSize shouldBe 128
      Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(
          Seq("create-pool-group", "--config", cfgs, "mygroup", "bogus", "5", "3", "4", "myset", "--purpose", "p"),
          Main.Args()) shouldBe None

  test("--cell-size below 8 is rejected"):
    def parse(size: String) = Console.withErr(OutputStream.nullOutputStream()):
      Main.buildParser.parse(
        Seq("bootstrap", "/tmp/target", "bootstrap-host", "10.0.0.1", "random-access-reed-solomon", "3", "4", "5", "--cell-size", size),
        Main.Args())
    parse("7") shouldBe None
    parse("0") shouldBe None
    parse("-1") shouldBe None
    parse("8").map(_.cellSize) shouldBe Some(8)

  test("bootstrap takes a host directory and a required hostname"):
    def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
      Main.buildParser.parse(Seq("bootstrap") ++ args, Main.Args())
    val parsed = parse("/srv/h", "node-a", "10.0.0.1", "replication", "2", "2", "3").
      getOrElse(fail("bootstrap did not parse"))
    parsed.hostDirectory shouldBe os.Path("/srv/h")
    parsed.hostName shouldBe "node-a"
    parsed.outputClientConfig shouldBe None
    parse("/srv/h", "node-a", "10.0.0.1", "replication", "2", "2", "3",
          "--output-client-config", "/srv/cfg.yaml").flatMap(_.outputClientConfig) shouldBe
      Some(os.Path("/srv/cfg.yaml"))
    parse("/srv/h", "node-a", "10.0.0.1", "replication", "2", "2", "3",
          "--output-client-config", "/tmp") shouldBe None
    parse("/srv/h", " ", "10.0.0.1", "replication", "2", "2", "3") shouldBe None
    parse("/srv/h", "10.0.0.1", "replication", "2", "2", "3") shouldBe None

  test("bootstrap --system saves the client config in the systems directory"):
    def parse(args: String*) = Console.withErr(OutputStream.nullOutputStream()):
      Main.buildParser.parse(Seq("bootstrap", "/srv/h", "node-a", "10.0.0.1", "replication", "2", "2", "3") ++ args,
                             Main.Args())
    val parsed = parse("--system", "prod").getOrElse(fail("bootstrap --system did not parse"))
    parsed.outputSystem shouldBe Some("prod")
    parse("--system", "prod", "--output-client-config", "/srv/cfg.yaml") shouldBe None
    parse("--system", "../prod") shouldBe None

    withTempDir("bootstrap-system"): dir =>
      val env = Map("XDG_CONFIG_HOME" -> dir.toString)
      val file = Main.bootstrapClientConfigFile(parsed, env)
      file shouldBe dir / "aspen" / "systems" / "prod.yaml"
      os.isDir(file / os.up) shouldBe true
      Main.bootstrapClientConfigFile(Main.Args(), env) shouldBe os.pwd / "aspen-client-config.yaml"

  test("the shared port options reach a command that takes them"):
    withTempDir("parse-ports"): dir =>
      val parsed = Main.buildParser.parse(
        Seq("bootstrap", (dir / "target").toString, "bootstrap-host", "10.0.0.1", "Replication", "2", "2", "3",
            "--data-port", "5000", "--http-port", "5001", "--store-transfer-port", "5002"),
        Main.Args()).getOrElse(fail("bootstrap did not parse"))

      parsed.dataPort shouldBe 5000
      parsed.httpPort shouldBe 5001
      parsed.storeTransferPort shouldBe 5002

  test("client commands take a client config and --bootstrap-host"):
    withTempDir("parse-bshost"): dir =>
      val cfg = emptyFile(dir / "aspen-client-config.yaml")
      val parsed = Main.buildParser.parse(
        Seq("list-pools", "--config", cfg, "--bootstrap-host", "[fd00::5]:4800"), Main.Args()).
        getOrElse(fail("list-pools did not parse"))
      parsed.client.configFile shouldBe Some(os.Path(cfg))
      parsed.client.bootstrapHost shouldBe Some(BootstrapEndpoint("[fd00::5]", 4800))

      // The default port is the HTTP port a host is created with.
      Main.buildParser.parse(Seq("show-pool", "--config", cfg, "mypool", "--bootstrap-host", "node-a"),
        Main.Args()).flatMap(_.client.bootstrapHost) shouldBe Some(BootstrapEndpoint("node-a", CommandSupport.DefaultHttpPort))

      val help = Main.helpRequest(Seq("list-pools", "--help")).get
      help should include("--config <file>")
      help should include("--system <name>")
      help should include("Host to fetch the bootstrap config from, tried before the cached hosts (default port: 4751)")

  test("--config and --system together are a usage error"):
    withTempDir("parse-config-system"): dir =>
      val cfg = emptyFile(dir / "aspen-client-config.yaml")
      Console.withErr(OutputStream.nullOutputStream()):
        Main.buildParser.parse(Seq("list-pools", "--config", cfg, "--system", "prod"), Main.Args()) shouldBe None
        Main.buildParser.parse(Seq("list-pools", "--system", "prod"), Main.Args()).
          map(_.client.system) shouldBe Some(Some("prod"))
        Main.buildParser.parse(Seq("list-pools", "-c", cfg), Main.Args()).
          map(_.client.configFile) shouldBe Some(Some(os.Path(cfg)))

  test("--bootstrap-host with a bad port is a usage error"):
    withTempDir("parse-bshost-bad"): dir =>
      val cfg = emptyFile(dir / "aspen-client-config.yaml")
      val sink = new java.io.ByteArrayOutputStream
      val parsed = Console.withErr(sink):
        Main.buildParser.parse(Seq("list-pools", "--config", cfg, "--bootstrap-host", "node-a:abc"), Main.Args())
      parsed shouldBe None
      sink.toString should include("port must be an integer")

  test("a command's validation still rejects a bad argument"):
    withTempDir("parse-reject"): dir =>
      val cfg = emptyFile(dir / "bootstrap.yaml")
      // scopt reports the rejection on stderr; swallowed so a passing run stays quiet.
      val sink = new java.io.ByteArrayOutputStream
      val parsed = Console.withErr(sink):
        Main.buildParser.parse(Seq("show-device", "--config", cfg, "not-a-uuid"), Main.Args())

      parsed shouldBe None
      sink.toString should include("Storage device id must be a valid UUID")


package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.util.YamlFormat.*
import io.github.aspen_ddp.aspen.server.HostConfig
import io.github.aspen_ddp.aspen.server.store.backend.rocksdb.RocksDBBackend

import java.util.UUID

/*
host-id: 00000000-0000-0000-0000-000000000000
aspen-system-id: 00000000-0000-0000-0000-000000000000
name: "bootstrap-host"
address: 127.0.0.1
data-port: 4750
http-port: 4751
store-transfer-port: 4752
object-cache-mb: 8192         # optional. Shared by all stores on the host. default: 25% of the JVM's max heap
finalization-concurrency: 16  # optional. Finalization actions of one type running at once on the host. default: 16
rocksdb:                      # optional, as is each entry. Shared by all RocksDB stores on the host
  memory-mb: 4096             # default: 25% of physical RAM
  write-buffer-mb: 1024       # default: 25% of memory-mb
tls-certificate: |
  -----BEGIN CERTIFICATE-----
  ...
  -----END CERTIFICATE-----
tls-private-key: |
  -----BEGIN PRIVATE KEY-----
  ...
  -----END PRIVATE KEY-----
*/
case class HostConfig(hostId: HostId,
                      aspenSystemId: UUID,
                      name: String,
                      address: String,
                      dataPort: Int,
                      httpPort: Int,
                      storeTransferPort: Int,
                      tlsCertificate: String,
                      tlsPrivateKey: String,
                      rocksdb: HostConfig.RocksDBResources = HostConfig.RocksDBResources(),
                      objectCacheMb: Option[Int] = None,
                      finalizationConcurrency: Option[Int] = None):

  /** Capacity of the object cache shared by all stores on the host */
  def objectCacheBytes: Long = objectCacheMb match
    case Some(mb) => mb.toLong * 1024 * 1024
    case None => (Runtime.getRuntime.maxMemory * HostConfig.DefaultObjectCacheFraction).toLong

  /** The finalization actions of one type that may run at once on the host (FinalizationGates) */
  def finalizationPerType: Int = finalizationConcurrency.getOrElse(FinalizationGates.DefaultPerType)

  def yamlConfig: String =
    val base = s"""host-id: ${hostId.uuid}
       |aspen-system-id: $aspenSystemId
       |name: ${yamlQuote(name)}
       |address: $address
       |data-port: $dataPort
       |http-port: $httpPort
       |store-transfer-port: $storeTransferPort
       |""".stripMargin

    val rocksdbCfg =
      val entries = List(
        rocksdb.memoryMb.map(v => s"  memory-mb: $v\n"),
        rocksdb.writeBufferMb.map(v => s"  write-buffer-mb: $v\n")).flatten
      if entries.isEmpty then
        ""
      else
        "rocksdb:\n" + entries.mkString

    val objectCacheCfg = objectCacheMb.map(v => s"object-cache-mb: $v\n").getOrElse("")
    val finalizationCfg = finalizationConcurrency.map(v => s"finalization-concurrency: $v\n").getOrElse("")

    base + objectCacheCfg + finalizationCfg + rocksdbCfg +
      yamlBlockScalar("tls-certificate", tlsCertificate) +
      yamlBlockScalar("tls-private-key", tlsPrivateKey)


object HostConfig extends YObject[HostConfig]:

  val configFilename = "aspen-host-config.yaml"

  /** Share of the JVM's maximum heap given to the object cache when the host config does not specify it. The cache
    * lives on the heap: a share of physical RAM overflows a heap smaller than four times it, as several hosts on one
    * machine, or one with a small -Xmx, have
    */
  val DefaultObjectCacheFraction = 0.25

  /** Host-wide RocksDB limits. Unspecified values are derived from the machine. See RocksDBBackend.ResourceConfig */
  case class RocksDBResources(memoryMb: Option[Int] = None,
                              writeBufferMb: Option[Int] = None):
    def resourceConfig: RocksDBBackend.ResourceConfig = RocksDBBackend.ResourceConfig.resolve(
      memoryMb.map(_.toLong * 1024 * 1024),
      writeBufferMb.map(_.toLong * 1024 * 1024))

  object RocksDBResources extends YObject[RocksDBResources]:
    val memoryMb: Optional[Int]             = Optional("memory-mb", YInt)
    val writeBufferMb: Optional[Int]        = Optional("write-buffer-mb", YInt)
    val attrs: List[Attr] = memoryMb :: writeBufferMb :: Nil

    def create(o: Object): RocksDBResources = RocksDBResources(
      memoryMb.get(o),
      writeBufferMb.get(o))

  val hostId: Required[HostId]         = Required("host-id", HostId.YHostId)
  val aspenSystemId: Required[UUID]    = Required("aspen-system-id", YUUID)
  val name: Required[String]           = Required("name", YString)
  val address: Required[String]        = Required("address", YString)
  val dataPort: Required[Int]          = Required("data-port", YInt)
  val httpPort: Required[Int]           = Required("http-port", YInt)
  val storeTransferPort: Required[Int] = Required("store-transfer-port", YInt)

  val tlsCertificate: Required[String] = Required("tls-certificate", YString)
  val tlsPrivateKey: Required[String]  = Required("tls-private-key", YString)
  val rocksdb: Optional[RocksDBResources] = Optional("rocksdb", RocksDBResources)
  val objectCacheMb: Optional[Int]     = Optional("object-cache-mb", YInt)
  val finalizationConcurrency: Optional[Int] = Optional("finalization-concurrency", YInt)

  val attrs: List[Attr] = List(
    hostId,
    aspenSystemId,
    name,
    address,
    dataPort,
    httpPort,
    storeTransferPort,
    tlsCertificate,
    tlsPrivateKey,
    rocksdb,
    objectCacheMb,
    finalizationConcurrency
  )

  def create(o: Object): HostConfig = HostConfig(
    hostId.get(o),
    aspenSystemId.get(o),
    name.get(o),
    address.get(o),
    dataPort.get(o),
    httpPort.get(o),
    storeTransferPort.get(o),
    tlsCertificate.get(o),
    tlsPrivateKey.get(o),
    rocksdb.get(o).getOrElse(RocksDBResources()),
    objectCacheMb.get(o),
    finalizationConcurrency.get(o).map { n =>
      require(n > 0, s"finalization-concurrency must be positive, not $n")
      n
    }
  )

  def loadHostConfig(file: os.Path): HostConfig =
    create(loadYamlFile(file))

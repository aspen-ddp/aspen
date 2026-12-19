package io.github.aspen_ddp.aspen.server

import io.github.aspen_ddp.aspen.TestTLS
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.tls.{CertificateVerifier, Pem}
import io.github.aspen_ddp.aspen.common.util.YamlFormat.FormatError
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class HostConfigSuite extends AnyFunSuite with Matchers:

  private val zero = UUID.fromString("00000000-0000-0000-0000-000000000000")

  private val hostUuid = UUID.fromString("11111111-1111-1111-1111-111111111111")
  private val (sampleCert, sampleKey) = TestTLS.credentials(hostUuid)

  private val sample = HostConfig(
    HostId(hostUuid),
    UUID.fromString("22222222-2222-2222-2222-222222222222"),
    "node_a",
    "127.0.0.1",
    4750,
    4751,
    4752,
    sampleCert,
    sampleKey)

  test("configFilename is aspen-host-config.yaml"):
    HostConfig.configFilename should be("aspen-host-config.yaml")

  test("yamlConfig uses the host-id key and a bare UUID"):
    sample.yamlConfig should include("host-id: 11111111-1111-1111-1111-111111111111")
    sample.yamlConfig should not include "hostState"

  test("loadHostConfig round-trips yamlConfig"):
    val f = os.temp(prefix = "aspen-host-config", suffix = ".yaml")
    try
      os.write.over(f, sample.yamlConfig)
      HostConfig.loadHostConfig(f) should be(sample)
    finally
      os.remove(f)

  // Host names are arbitrary user input, so they must survive YAML's special characters
  test("loadHostConfig round-trips a name that needs YAML quoting"):
    val f = os.temp(prefix = "aspen-host-config-name", suffix = ".yaml")
    try
      for name <- List("web: 1", "#a", "\"quoted\"", "back\\slash", "[x]", "true", "42") do
        val cfg = sample.copy(name = name)
        os.write.over(f, cfg.yamlConfig)
        withClue(s"name '$name': "):
          HostConfig.loadHostConfig(f) should be(cfg)
    finally
      os.remove(f)

  test("round trip preserves the TLS certificate and private key exactly"):
    val f = os.temp(prefix = "aspen-host-config-tls", suffix = ".yaml")
    try
      os.write.over(f, sample.yamlConfig)
      val loaded = HostConfig.loadHostConfig(f)
      loaded.tlsCertificate shouldBe sample.tlsCertificate
      loaded.tlsPrivateKey shouldBe sample.tlsPrivateKey
      CertificateVerifier.verify(Pem.decodeCertificate(loaded.tlsCertificate), TestTLS.ca.certificate) shouldBe sample.hostId.uuid
    finally
      os.remove(f)

  test("loadHostConfig rejects a config without tls-certificate"):
    val yaml = sample.yamlConfig
    val start = yaml.indexOf("tls-certificate: |")
    val end = yaml.indexOf("tls-private-key:")
    val f = os.temp(prefix = "aspen-host-config-notls", suffix = ".yaml")
    try
      os.write.over(f, (yaml.substring(0, start) + yaml.substring(end)))
      a [FormatError] should be thrownBy HostConfig.loadHostConfig(f)
    finally
      os.remove(f)

  test("doc-comment example config parses correctly"):
    val docExampleYaml = """host-id: 00000000-0000-0000-0000-000000000000
aspen-system-id: 00000000-0000-0000-0000-000000000000
name: "bootstrap-host"
address: 127.0.0.1
data-port: 4750
http-port: 4751
store-transfer-port: 4752
tls-certificate: |
  -----BEGIN CERTIFICATE-----
  AAAA
  -----END CERTIFICATE-----
tls-private-key: |
  -----BEGIN PRIVATE KEY-----
  BBBB
  -----END PRIVATE KEY-----
"""

    val f = os.temp(prefix = "aspen-host-docexample", suffix = ".yaml")
    try
      os.write.over(f, docExampleYaml)
      val cfg = HostConfig.loadHostConfig(f)

      cfg.hostId should be(HostId(zero))
      cfg.aspenSystemId should be(zero)
      cfg.name should be("bootstrap-host")
      cfg.address should be("127.0.0.1")
      cfg.dataPort should be(4750)
      cfg.httpPort should be(4751)
      cfg.storeTransferPort should be(4752)

      cfg.tlsCertificate should be("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
      cfg.tlsPrivateKey should be("-----BEGIN PRIVATE KEY-----\nBBBB\n-----END PRIVATE KEY-----\n")

      cfg.yamlConfig should be(docExampleYaml)
    finally
      os.remove(f)

  test("rocksdb resource limits round-trip, including partially specified ones"):
    val full = sample.copy(rocksdb = HostConfig.RocksDBResources(Some(4096), Some(1024)))
    val partial = sample.copy(rocksdb = HostConfig.RocksDBResources(writeBufferMb = Some(6)))
    for cfg <- List(full, partial) do
      val f = os.temp(prefix = "aspen-host-config-rocksdb", suffix = ".yaml")
      try
        os.write.over(f, cfg.yamlConfig)
        HostConfig.loadHostConfig(f) should be(cfg)
      finally
        os.remove(f)

  test("rocksdb section is omitted when no limits are set"):
    sample.yamlConfig should not include "rocksdb:"

  test("rocksdb resource limits convert megabytes to bytes and default the rest"):
    val rc = HostConfig.RocksDBResources(memoryMb = Some(4096)).resourceConfig
    rc.memoryBytes should be(4096L * 1024 * 1024)
    rc.writeBufferBytes should be(1024L * 1024 * 1024)

  test("object cache size round-trips and converts megabytes to bytes"):
    val cfg = sample.copy(objectCacheMb = Some(2048))
    cfg.objectCacheBytes should be(2048L * 1024 * 1024)
    val f = os.temp(prefix = "aspen-host-config-objcache", suffix = ".yaml")
    try
      os.write.over(f, cfg.yamlConfig)
      HostConfig.loadHostConfig(f) should be(cfg)
    finally
      os.remove(f)

  test("finalization concurrency defaults to FinalizationGates.DefaultPerType and round-trips through the yaml"):
    sample.finalizationPerType should be(FinalizationGates.DefaultPerType)
    sample.yamlConfig should not include "finalization-concurrency"
    val cfg = sample.copy(finalizationConcurrency = Some(4))
    cfg.yamlConfig should include("finalization-concurrency: 4\n")
    HostConfig.create(io.github.aspen_ddp.aspen.common.util.YamlFormat.loadYamlString(cfg.yamlConfig)).finalizationPerType should be(4)

  test("object cache defaults to a quarter of the JVM's maximum heap and is omitted from the yaml"):
    sample.yamlConfig should not include "object-cache-mb"
    sample.objectCacheBytes should be((Runtime.getRuntime.maxMemory * 0.25).toLong)

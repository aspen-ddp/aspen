package io.github.aspen_ddp.aspen.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import io.github.aspen_ddp.aspen.TestTLS
import io.github.aspen_ddp.aspen.common.config.{BootstrapConfig, ClientConfig}
import io.github.aspen_ddp.aspen.common.config.ClientConfig.BootstrapEndpoint
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.metadata.{HostId, HostState}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.store.StoreId
import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon
import io.github.aspen_ddp.aspen.server.BootstrapHttpServer

import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

class ClientSessionSuite extends AnyFunSuite with Matchers:

  /** Temp trees created by the current test, removed by withTempDir. */
  private def withTempDir[T](prefix: String)(fn: os.Path => T): T =
    val dir = os.temp.dir(prefix = prefix, deleteOnExit = false)
    try
      fn(dir)
    finally
      os.remove.all(dir)

  test("a client remembers its commits for as long as the hosts do"):
    ClientSession.TxStatusCacheDuration should be >=
      TransactionHorizon.statusCacheDuration(TransactionHorizon.Horizon, 1.second)

  test("client commands use one event loop"):
    ClientSession.ClientQuicConfig.eventLoopThreads shouldBe 1

  test("requireQuic reports unavailable QUIC as a ConfigError"):
    noException should be thrownBy ClientSession.requireQuic(true, fail("cause must not be evaluated"))
    val e = intercept[ConfigError](ClientSession.requireQuic(false, new UnsatisfiedLinkError("no quiche")))
    e.getMessage should include("QUIC is not available")
    e.getMessage should include("no quiche")

  test("ClientSession.open warns but succeeds when the client config is read-only"):
    withTempDir("aspen-session"): dir =>
      val systemId = UUID.randomUUID()
      val hs = HostState(HostId(UUID.randomUUID()), "node_0", "served-host", 4750, 4751, 4752, Set())
      val yaml = BootstrapConfig.generateBootstrapConfig(
        systemId, Replication(1, 1), List(hs),
        List(StoreId(PoolId.BootstrapPoolId, 0.toByte) -> hs.hostId), TestTLS.caCertificatePem)

      val server = new BootstrapHttpServer(0, () => Future.successful(yaml), () => yaml)
      server.start()
      val cfgDir = dir / "client"
      os.makeDir.all(cfgDir)
      val cfgFile = cfgDir / ClientConfig.configFilename
      try
        // The cached list names only the server, so the fetched list ("served-host") differs
        // and the session tries to rewrite the file.
        ClientConfig.write(cfgFile, ClientConfig.Config(systemId, TestTLS.client,
          List(BootstrapEndpoint("127.0.0.1", server.boundPort))))
        os.perms.set(cfgDir, "r-x------")

        val stderr = java.io.ByteArrayOutputStream()
        val session = Console.withErr(stderr):
          ClientSession.open(cfgFile, None)

        session.bootstrapConfig.aspenSystemId shouldBe systemId
        session.bootstrapYaml shouldBe yaml
        session.clientConfigFile shouldBe cfgFile
        stderr.toString should include(s"Warning: could not update cached bootstrap hosts in $cfgFile")
        ClientConfig.load(cfgFile).bootstrapHosts shouldBe List(BootstrapEndpoint("127.0.0.1", server.boundPort))
      finally
        server.stop()
        os.perms.set(cfgDir, "rwx------")

  test("ClientSession.open reports an unreadable client config as a ConfigError"):
    withTempDir("aspen-session-unreadable"): dir =>
      val cfgFile = dir / ClientConfig.configFilename
      os.write.over(cfgFile, "placeholder")
      try
        os.perms.set(cfgFile, "---------")
        assume(!cfgFile.toIO.canRead, "process can read a mode 000 file (running as root?)")
        val e = intercept[ConfigError]:
          ClientSession.open(cfgFile, None)
        e.getMessage should include(cfgFile.toString)
        e.getMessage should include("Cannot read client config")
      finally
        os.perms.set(cfgFile, "rw-------")

  test("the wait for system task announcements is bounded and never throws"):
    import scala.concurrent.{Future, Promise}
    import scala.concurrent.duration.DurationInt
    ClientSession.awaitAnnounced(Future.unit, 1.second) should be(true)
    ClientSession.awaitAnnounced(Future.failed(new Exception("test")), 1.second) should be(true)
    ClientSession.awaitAnnounced(Promise[Unit]().future, 10.millis) should be(false)

package io.github.aspen_ddp.aspen.cmdline

import io.netty.handler.codec.quic.Quic
import io.github.aspen_ddp.aspen.client.*
import io.github.aspen_ddp.aspen.client.internal.SimpleAspenClient
import io.github.aspen_ddp.aspen.common.Radicle
import io.github.aspen_ddp.aspen.common.config.{BootstrapConfig, ClientConfig}
import io.github.aspen_ddp.aspen.common.network.*
import io.github.aspen_ddp.aspen.common.network.implementations.quic.{QuicConfig, QuicNet, TlsCredentials}
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, DaemonThreads, ExecutorLagProbe, GcPauseListener, PauseDetector}
import io.github.aspen_ddp.aspen.common.util.SlowOpPolicy
import scribe.Logging

import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.{Duration, FiniteDuration, SECONDS}
import scala.util.Try

/** Hands received client responses, host responses, gossip and client messages to the client. Messages for a server are
  * dropped: see aspen's HostNetworkBridge.
  */
class NetworkBridge extends MessageHandler with Logging {
  var oclient: Option[AspenClient] = None

  def onClientResponseReceived(msg: ClientResponse): Unit =
    //logger.trace(s"**** Recieved ClientResponse: $msg. $oclient")
    oclient.foreach(_.receiveClientResponse(msg))
  def onClientRequestReceived(msg: ClientRequest): Unit = ()
  def onTransactionMessageReceived(msg: TxMessage): Unit = ()
  def onHostMessageReceived(msg: HostMessage): Unit = ()
  override def onHostResponseReceived(msg: HostResponse): Unit =
    oclient.foreach(_.receiveHostResponse(msg))
  def onClientGossipReceived(msg: ClientGossip): Unit =
    oclient.foreach(_.receiveClientGossip(msg))
  override def onClientMessageReceived(msg: ClientMessage): Unit =
    oclient.foreach(_.receiveClientMessage(msg))
}

/** What a client command starts from: its client config and the bootstrap config fetched
 *  with it. `clientConfig` is the config as last written, cached host list included.
 */
case class ClientSession(clientConfigFile: os.Path,
                         clientConfig: ClientConfig.Config,
                         bootstrapYaml: String,
                         bootstrapConfig: BootstrapConfig.Config)

object ClientSession:

  // How long a terminating command waits for outbound messages to leave the network plugin, and
  // how long the plugin's transport is then given to put them on the wire before the process
  // exits. Both apply whichever NetworkPlugin --network selected.
  val NotificationDrainTimeout: Duration = Duration(5, SECONDS)
  val NotificationSendLinger: Duration = Duration(1, SECONDS)

  /** Client commands get by on a single event loop */
  val ClientQuicConfig: QuicConfig = QuicConfig(eventLoopThreads = 1)

  val HeartbeatPeriod: Duration = Duration(10, SECONDS)

  /** How long a client's reads wait for the stores to apply a transaction it knows committed, as hosts remember one.
    * AmoebaFS relies on it to see its own changes: a transaction whose leader died is applied only once another store
    * has noticed
    */
  val TxStatusCacheDuration: FiniteDuration = FiniteDuration(30, SECONDS)

  // Set by createClientNetwork so main can drain outbound messages before System.exit. Plain rather
  // than volatile because it is thread-confined: every command builds its network by a direct
  // call on the main thread, and main reads it back on that same thread. A command that built
  // one from a callback would need this made volatile, or the drain would see None and skip.
  private var onetwork: Option[NetworkPlugin] = None

  // The client on that network, likewise
  private var oclient: Option[AspenClient] = None

  /** Loads the client config, fetches the bootstrap config, and refreshes the cached bootstrap
   *  hosts from it. A cache that cannot be written is a warning, not a failure: the fetched
   *  config is just as usable.
   */
  def open(clientConfigFile: os.Path,
           bootstrapHost: Option[ClientConfig.BootstrapEndpoint]): ClientSession =
    val clientConfig =
      try ClientConfig.load(clientConfigFile)
      catch
        case e: java.io.IOException =>
          throw ConfigError(s"Cannot read client config $clientConfigFile: ${e.getMessage}")
    val fetched = BootstrapFetcher.fetch(clientConfig, bootstrapHost)
    val current = refreshCachedHosts(clientConfigFile, clientConfig, fetched.config)
    ClientSession(clientConfigFile, current, fetched.yaml, fetched.config)

  /** Returns the client config as last written: `current` unless this call wrote a new one. */
  private def refreshCachedHosts(clientConfigFile: os.Path,
                                 current: ClientConfig.Config,
                                 fetched: BootstrapConfig.Config): ClientConfig.Config =
    ClientConfig.updateCachedHosts(clientConfigFile, current, fetched) match
      case ClientConfig.CacheUpdate.Unchanged => current
      case ClientConfig.CacheUpdate.Updated =>
        current.copy(bootstrapHosts = ClientConfig.endpointsOf(fetched))
      case ClientConfig.CacheUpdate.Failed(t) =>
        Console.err.println(
          s"Warning: could not update cached bootstrap hosts in $clientConfigFile: ${t.getMessage}")
        current

  /** Fails with a ConfigError when native QUIC cannot load on this platform */
  def requireQuic(available: Boolean, cause: => Throwable): Unit =
    if !available then
      throw ConfigError(s"QUIC is not available on this platform ($cause)")

  private def createClientNetwork(bootstrapConfig: BootstrapConfig.Config,
                                  onRefresh: (String, BootstrapConfig.Config) => Unit,
                                  tls: TlsCredentials,
                                  onetworkCacheDir: Option[os.Path],
                                  clientListen: Option[ClientListenConfig]): (NetworkBridge, NetworkPlugin) =
    val bridge = new NetworkBridge
    val cache: NetworkCache = onetworkCacheDir match
      case Some(dir) => NetworkCache.open(dir, bootstrapConfig.aspenSystemId)
      case None => NetworkCache.NoCache
    requireQuic(Quic.isAvailable, Quic.unavailabilityCause())
    val net = new QuicNet(bootstrapConfig, onRefresh, None, None, HeartbeatPeriod, bridge, tls, ClientQuicConfig,
      networkCache = cache, clientListen = clientListen)
    onetwork = Some(net)
    (bridge, net)

  /** Builds the client every client command uses. Bootstrap configs the network refreshes while
   *  the client runs -- amoebafs runs indefinitely -- keep the cached host list current too.
   *
   *  With `clientListen` the client listens for messages from other clients (`AspenClient.sendClientMessage`) and has a
   *  `clientEndpoint`. A java.net.BindException reports a port already in use.
   */
  def createAspenClient(session: ClientSession,
                        onetworkCacheDir: Option[os.Path] = None,
                        userTypeFactories: List[RegisteredTypeFactory] = Nil,
                        clientListen: Option[ClientListenConfig] = None)
      : (AspenClient, NetworkPlugin, KeyValueObjectPointer) =
    // Compared against what was last written rather than what the session started with, so a
    // host set that moves and then moves back is written both times. Refreshes are serialized
    // on the reference so two cannot both compare against the same stale config.
    val latest = AtomicReference(session.clientConfig)

    val onRefresh: (String, BootstrapConfig.Config) => Unit = (_, fetched) =>
      latest.synchronized:
        latest.set(refreshCachedHosts(session.clientConfigFile, latest.get, fetched))

    val tls = TlsCredentials.fromPem(session.bootstrapConfig.caCertificate,
                                     session.clientConfig.credentials.certificate,
                                     session.clientConfig.credentials.privateKey)

    val (bridge, network) = createClientNetwork(session.bootstrapConfig, onRefresh, tls, onetworkCacheDir, clientListen)
    val built = buildClient(session.bootstrapConfig, bridge, network, userTypeFactories, startStallDetectors = true)
    oclient = Some(built._1)
    built

  /** Builds a client on an existing network and connects `bridge` to it. Hosts use this with their own network. */
  def createAspenClient(bootstrapConfig: BootstrapConfig.Config,
                        bridge: NetworkBridge,
                        network: NetworkPlugin,
                        userTypeFactories: List[RegisteredTypeFactory]): (AspenClient, NetworkPlugin, KeyValueObjectPointer) =
    buildClient(bootstrapConfig, bridge, network, userTypeFactories, startStallDetectors = false)

  private def buildClient(bootstrapConfig: BootstrapConfig.Config,
                          bridge: NetworkBridge,
                          network: NetworkPlugin,
                          userTypeFactories: List[RegisteredTypeFactory],
                          startStallDetectors: Boolean): (AspenClient, NetworkPlugin, KeyValueObjectPointer) = {

    // A dropped read request or reply costs this long. A retry asks every store again, so it can't be so short that
    // ordinary reads under load repeat
    val initialReadDelay = Duration(2, SECONDS)
    val maxReadDelay = Duration(6, SECONDS)
    val txRetransmitDelay = Duration(1, SECONDS)
    val allocationRetransmitDelay = Duration(5, SECONDS)

    val sched = Executors.newScheduledThreadPool(3, DaemonThreads.factory("aspen-client"))
    val ec: ExecutionContext = ExecutionContext.fromExecutorService(sched)

    // Supplied offline because the bootstrap pool's own configuration object cannot be read
    // without it. See SimpleAspenClient.resolveIda.
    val bootstrapIda = bootstrapConfig.bootstrapIDA

    val ret = (new SimpleAspenClient(network.clientMessenger, network.clientId, ec, Radicle.pointer,
      bootstrapIda,
      TxStatusCacheDuration,
      initialReadDelay,
      maxReadDelay,
      txRetransmitDelay,
      allocationRetransmitDelay,
      userTypeFactories,
      GlobalOptions.current.slowOps),  network, Radicle.pointer)

    bridge.oclient = Some(ret._1)

    // Client commands only: a host passes false and starts its own (Main.run_host)
    if startStallDetectors then
      startClientStallDetectors(GlobalOptions.current.slowOps, ret._1.backgroundTaskManager, ec, network)

    ret
  }

  /** The JVM detectors, plus periodic lag probes of the client's executor and of the network's IO threads
    * (NetworkPlugin.ioExecutors), on the client's BackgroundTaskManager: a queued probe means the client's callbacks,
    * or its sends and receives, wait. Nothing starts when the policy is disabled. */
  private def startClientStallDetectors(policy: SlowOpPolicy,
                                        btm: BackgroundTaskManager,
                                        ec: ExecutionContext,
                                        network: NetworkPlugin): Unit =
    if policy.enabled then
      PauseDetector.ensureStarted(policy)
      GcPauseListener.ensureInstalled(policy)
      val probes = ExecutorLagProbe.forPolicy("client executor", ec.execute(_), policy) ::
        network.ioExecutors.toList.map((name, executor) => ExecutorLagProbe.forPolicy(name, executor, policy))
      // On the client's BackgroundTaskManager, so client.shutdown() stops it
      btm.schedulePeriodic(policy.sweepPeriod):
        probes.foreach(_.probe())

  /** Gives outbound messages a chance to leave the process before it exits.
   *
   *  aspen's CheckStorageDevice nudges are why this exists: a command that sends one and then
   *  exits would otherwise abandon it, costing the receiving host up to its periodic check.
   *  The same goes for the message that announces a new system task, which the client sends only
   *  after it has looked up the service's host, possibly after the command got its result.
   *  Commands that sent nothing pass through without waiting, and one that builds no client
   *  network at all (bootstrap) skips it entirely.
   *
   *  Never affects the exit code. A timeout means messages may still be held, which is a
   *  latency report rather than a command failure: the receiving host's periodic check remains
   *  the correctness guarantee.
   *
   *  Servers block forever and never reach here.
   *
   *  `unconfirmedMessage` is printed when messages may still be held.
   */
  private[cmdline] def drainAndShutdown(unconfirmedMessage: => String): Unit =
    onetwork.foreach: net =>
      // Nothing here may change the exit code, and the network plugin's shutdown() may race
      // its own IO threads' use of the connections it closes, so swallow whatever comes back:
      // the command's result is already decided and the process is on its way out.
      try
        val announced = oclient.forall(c => awaitAnnounced(c.systemTasksAnnounced, NotificationDrainTimeout))
        val sent = net.awaitPendingMessagesSent(NotificationDrainTimeout)
        if !announced || !sent then
          println(unconfirmedMessage)
        net.shutdown(NotificationSendLinger)
      catch
        case _: Throwable => ()

  /** Whether `announced` completed within `limit`. Never throws */
  private[cmdline] def awaitAnnounced(announced: Future[Unit], limit: Duration): Boolean =
    Try(Await.ready(announced, limit)).isSuccess

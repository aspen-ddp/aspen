package io.github.aspen_ddp.aspen.server

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.github.aspen_ddp.aspen.common.util.DaemonThreads
import scribe.Logging

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.util.concurrent.Executors
import scala.annotation.tailrec
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.util.control.NonFatal

/** Serves the current bootstrap config yaml at GET /bootstrap.
 *
 *  The primary source (the Radicle copy) is preferred. If it fails or does not answer within
 *  primaryTimeout the on-disk fallback is used so the endpoint stays available even when the
 *  system is degraded.
 *
 *  A host that has just started does not answer until `joinsTransactions` holds (Host.joinsNewTransactions): a client
 *  that began a transaction earlier would have it refused for good by the host's stores (Frontend.forgetFloorMillis)
 *  and learn nothing until it gave up past the horizon. A request waits for it up to startWait, then gets a 503, on
 *  which a client tries its next host. Once startLimit has passed since `start()` the config is served regardless, so
 *  a store that never finishes opening (a hung device) cannot keep the endpoint down.
 */
class BootstrapHttpServer(port: Int,
                          primary: () => Future[String],
                          fallback: () => String,
                          primaryTimeout: Duration = Duration(2, SECONDS),
                          joinsTransactions: () => Future[Boolean] = () => Future.successful(true),
                          // With primaryTimeout, within BootstrapFetcher's timeout
                          startWait: FiniteDuration = FiniteDuration(3, SECONDS),
                          startLimit: FiniteDuration = FiniteDuration(60, SECONDS)) extends Logging:

  private val executor = Executors.newFixedThreadPool(4, DaemonThreads.factory("bootstrap-http"))
  private var server: HttpServer = null
  @volatile private var startedNanos = 0L

  /** joinsTransactions held once, or startLimit passed: never asked again */
  @volatile private var open = false

  /** Binds 0.0.0.0:port. Throws java.net.BindException if the port is taken. */
  def start(): Unit =
    // The handler pool is daemon but the JDK's HTTP-Dispatcher thread is not. That is harmless:
    // run_host never returns and main always exits via System.exit.
    val s = HttpServer.create(new InetSocketAddress(port), 0)
    s.createContext("/", ex => handle(ex))
    s.setExecutor(executor)
    startedNanos = System.nanoTime()
    s.start()
    server = s

  def boundPort: Int = server.getAddress.getPort

  def stop(): Unit =
    if server != null then
      server.stop(0)
    executor.shutdownNow()

  private def respond(ex: HttpExchange, status: Int, body: String, contentType: String): Unit =
    val bytes = body.getBytes(StandardCharsets.UTF_8)
    ex.getResponseHeaders.set("Content-Type", contentType)
    ex.sendResponseHeaders(status, if bytes.isEmpty then -1 else bytes.length)
    if bytes.nonEmpty then
      ex.getResponseBody.write(bytes)
    ex.close()

  /** Waits up to startWait for the host's stores to join new transactions. False if they still do not */
  private def awaitOpen(): Boolean =
    val giveUp = System.nanoTime() + startWait.toNanos

    def joins(): Boolean =
      try Await.result(joinsTransactions(), (giveUp - System.nanoTime()).max(0L).nanos)
      catch case NonFatal(_) => false

    @tailrec
    def loop(): Boolean =
      if open then
        true
      else if System.nanoTime() - startedNanos >= startLimit.toNanos then
        logger.warn(s"The host's stores still do not all join new transactions $startLimit after its start. Serving " +
                    "the bootstrap config regardless")
        open = true
        true
      else if joins() then
        open = true
        true
      else if System.nanoTime() >= giveUp then
        false
      else
        Thread.sleep(BootstrapHttpServer.StartPollMillis)
        loop()

    loop()

  private def handle(ex: HttpExchange): Unit =
    try
      if ex.getRequestURI.getPath != "/bootstrap" then
        respond(ex, 404, "", "text/plain; charset=utf-8")
      else if ex.getRequestMethod != "GET" then
        respond(ex, 405, "", "text/plain; charset=utf-8")
      else if !awaitOpen() then
        respond(ex, 503, "The host is starting: its stores do not take part in new transactions yet",
          "text/plain; charset=utf-8")
      else
        // A primary read that times out keeps running in the background. Acceptable: clients
        // fetch only at startup.
        val content: Option[String] =
          try Some(Await.result(primary(), primaryTimeout))
          catch
            case NonFatal(t) =>
              logger.warn(s"Bootstrap config read from the Radicle failed; using the on-disk copy: $t")
              try Some(fallback())
              catch
                case NonFatal(t2) =>
                  logger.error(s"Bootstrap config on-disk fallback failed: $t2")
                  None
        content match
          case Some(yaml) => respond(ex, 200, yaml, "application/yaml; charset=utf-8")
          case None => respond(ex, 503, "Bootstrap config unavailable", "text/plain; charset=utf-8")
    catch
      case NonFatal(t) =>
        logger.warn(s"Error handling bootstrap request: $t")
        ex.close()

object BootstrapHttpServer:
  /** How often a waiting request asks again whether the host's stores join new transactions */
  private val StartPollMillis = 50L

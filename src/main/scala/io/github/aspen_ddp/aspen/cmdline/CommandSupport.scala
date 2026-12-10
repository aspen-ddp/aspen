package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.AspenError
import io.github.aspen_ddp.aspen.client.{AspenClient, GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import scribe.format.{FormatterInterpolator, classNameSimple, dateFull, line, mdc, messages, methodName}

import java.util.UUID
import scala.concurrent.duration.{Duration, SECONDS}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A problem with a command's configuration or arguments, reported to the user as a one-line message */
class ConfigError(msg: String) extends AspenError(msg)

case class GroupNotFound(name: String) extends Exception(s"allocation group '$name' not found")

/** Helpers for the commands of any program built on CommandLineProgram. */
object CommandSupport:

  /** Default port of a host's HTTP bootstrap endpoint */
  val DefaultHttpPort: Int = 4751

  /** One line per record, the same on the terminal and in a log file. */
  val logFormat: scribe.format.Formatter = formatter"$dateFull $classNameSimple.$methodName:$line $messages$mdc"

  /** Logs to the terminal and, when `extra` is given, also to that writer. */
  def configureLogging(extra: Option[scribe.writer.Writer] = None): Unit =
    val terminal = scribe.Logger.root
      .clearHandlers()
      .withHandler(formatter = logFormat, minimumLevel = Some(scribe.Level.Trace))
    extra.fold(terminal)(w => terminal.withHandler(formatter = logFormat, writer = w,
        minimumLevel = Some(scribe.Level.Trace)))
      .replace()

  /** Awaits `f` and then runs `report` on the calling thread.
   *
   * Reporting on this thread rather than in an onComplete callback matters because all of
   * Aspen's worker threads are daemon threads: as soon as a command returns, the process
   * exits and anything still queued on the client's ExecutionContext is lost.
   *
   * Returns the process exit code: 0 if the future succeeded, 1 if it failed.
   */
  def awaitAndReport[T](f: Future[T], timeout: Duration = Duration(30, SECONDS))
                       (report: Try[T] => Unit): Int =
    val result = Await.ready(f, timeout).value.get
    report(result)
    if result.isSuccess then 0 else 1

  def list_entries[A](session: ClientSession,
                      title: String,
                      fetch: AspenClient => Future[List[(String, A)]],
                      idToUuid: A => UUID): Int =

    configureLogging()

    val (client, network, _) = ClientSession.createAspenClient(session)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    val f = fetch(client)

    awaitAndReport(f):
      case Success(entries) =>
        if entries.isEmpty then
          println(s"No $title found")
        else
          // Sort by name explicitly for a deterministic listing order, independent
          // of the underlying registry's iteration order.
          val sorted = entries.sortBy(_._1)
          val width = sorted.map(_._1.length).max
          println(title)
          sorted.foreach { (name, id) => println(s"  ${name.padTo(width, ' ')}  ${idToUuid(id)}") }
      case Failure(err) =>
        println(s"Error listing ${title.toLowerCase}: ${err.getMessage}")

  /** The names and ids of all storage pools and allocation groups */
  def allocators(client: AspenClient): Future[List[(String, ObjectAllocatorId)]] =
    given ExecutionContext = client.clientContext
    for
      pools <- client.listStoragePools()
      groups <- client.listAllocationGroups()
    yield
      pools.map((name, id) => (name, PoolObjectAllocatorId(id): ObjectAllocatorId)) ++
        groups.map((name, id) => (name, GroupObjectAllocatorId(id): ObjectAllocatorId))

  /** The storage pool or allocation group with this name or UUID. A UUID, in any case, is matched before a name. Fails
    * with a ConfigError when none matches, or when a pool and a group share the name
    */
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

  /** Parse a byte count with an optional K, M, G or T binary suffix */
  def parseByteSize(s: String): Either[String, Long] =
    val t = s.trim
    val (digits, shift) = t.lastOption.map(_.toUpper) match
      case Some('K') => (t.init, 10)
      case Some('M') => (t.init, 20)
      case Some('G') => (t.init, 30)
      case Some('T') => (t.init, 40)
      case _ => (t, 0)
    if digits.isEmpty || !digits.forall(_.isDigit) then
      Left(s"Invalid size '$s': expected a byte count with an optional K, M, G or T suffix")
    else
      Try(digits.toLong).toOption.filter(n => n <= (Long.MaxValue >> shift)).map(_ << shift) match
        case Some(v) => Right(v)
        case None => Left(s"Size '$s' is too large")

  /** Format a byte count using binary units (powers of 1024). Sub-KiB values are
   *  rendered as whole bytes; larger values use one decimal place and the largest
   *  unit that keeps the value >= 1.0. */
  def formatBytes(n: Long): String =
    val units = Array("KiB", "MiB", "GiB", "TiB", "PiB")
    if n < 1024L then
      s"$n B"
    else
      var value = n.toDouble / 1024.0
      var idx = 0
      while value >= 1024.0 && idx < units.length - 1 do
        value /= 1024.0
        idx += 1
      f"$value%.1f ${units(idx)}"

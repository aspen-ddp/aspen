package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.client.BootstrapFetcher
import io.github.aspen_ddp.aspen.common.config.ClientConfig
import io.github.aspen_ddp.aspen.common.util.YamlFormat
import org.yaml.snakeyaml.error.YAMLException
import scopt.OptionDef

import java.util.concurrent.TimeoutException

import CommandSupport.DefaultHttpPort

/** The options every client command takes */
case class ClientArgs(configFile: Option[os.Path] = None,
                      system: Option[String] = None,
                      bootstrapHost: Option[ClientConfig.BootstrapEndpoint] = None,
                      networkCacheDir: Option[os.Path] = None)

/** What CommandLineProgram needs from a program's options class, a case class holding every command's options */
trait ProgramArgs[A <: ProgramArgs[A]]:
  /** Name of the command being run */
  def mode: String
  def client: ClientArgs
  def withMode(mode: String): A
  def withClient(client: ClientArgs): A

  /** Fetches the bootstrap config, so only commands that reach a running system may call this.
   *  A config the user did not name on the command line is named on stderr, so that which
   *  system a command reaches is never a surprise.
   */
  def session: ClientSession =
    val located = ClientConfigLocator.locate(client)
    if located.implicitly then
      Console.err.println(s"Using client config ${located.file} (${located.source})")
    ClientSession.open(located.file, client.bootstrapHost)

/** One subcommand of a program.
 *
 *  `children` takes the parser to attach to rather than returning ready-made OptionDefs
 *  because scopt records the owning parser on each one. buildParser and the throwaway
 *  parser commandUsage renders from therefore each need their own instances -- the same
 *  reason every argument builder is a def.
 *
 *  `run` executes the command and returns the process exit code.
 */
case class Command[A](name: String,
                      description: String,
                      children: scopt.OptionParser[A] => List[OptionDef[?, A]],
                      run: A => Int)

/** A command line program made of subcommands, run by its inherited `main`.
 *
 *  Commands is the single source of truth for the command set: buildParser generates the
 *  parser's cmd() entries from it, helpRequest generates every line of --help output from it,
 *  and execute finds the handler in it. Neither the parser nor the help can list a command the
 *  other does not, and a command cannot be added without a description or a handler.
 */
abstract class CommandLineProgram[A <: ProgramArgs[A]](val programName: String):

  type ArgParser = scopt.OptionParser[A]

  val Version: String = "0.1"

  /** The flag that asks for help. See helpRequest. */
  private val HelpFlag = "--help"

  /** The options before any argument is parsed */
  def emptyArgs: A

  /** The full command set, in the order it is presented to the user */
  def Commands: List[Command[A]]

  /** Checks that span several options. A failure is a usage error. */
  protected def checkArgs(args: A): Either[String, Unit] = Right(())

  /** Printed when a finished command's outbound messages may not have been sent */
  protected def unconfirmedMessage: String = "Could not confirm that all messages left this process."

  // Relative path arguments are resolved against the directory the user invoked the CLI from
  protected given osPathRead: scopt.Read[os.Path] = scopt.Read.reads(os.Path(_, os.pwd))

  /** Maps a command failure the CLI reports as a one-line message onto that message.
   *
   *  Deliberately partial, and deliberately not NonFatal: anything outside this set is a bug,
   *  and a bug should reach the user as a stack trace rather than as a tidy sentence. What is
   *  in the set is the set of ways a user can get it wrong -- a config that does not parse, a
   *  config that parses but does not validate, an argument naming something that is not there,
   *  a storage system that does not answer, a client config whose cached bootstrap hosts are
   *  all unreachable or belong to another system.
   *
   *  YAMLException is the SnakeYAML side of a bad config: ScannerException for a tab indent,
   *  ParserException for an unclosed flow sequence, ComposerException for an undefined alias.
   *  None of them is a FormatError, which covers only Aspen's own validation, so without this
   *  clause a truncated config unwinds out of main and skips both drainAndShutdown and the
   *  explicit exit.
   *
   *  Extracted from main's catch so the mapping is reachable from a test; main itself is not.
   */
  def commandErrorMessage: PartialFunction[Throwable, String] =
    case e: YamlFormat.FormatError   => s"Error loading config file: $e"
    case e: YAMLException            => s"Error parsing config file: $e"
    case e: ConfigError              => s"Error: ${e.getMessage}"
    case _: TimeoutException         => "Error: operation timed out waiting for the storage system to respond"
    case e: IllegalArgumentException => s"Error: ${e.getMessage}"
    case e: BootstrapFetcher.NoReachableHosts => "Error: " + e.getMessage
    case e: BootstrapFetcher.SystemIdMismatch => "Error: " + e.getMessage

  /** The options every command that reaches a running system takes, so all of them find their
   *  system the same way: see ClientConfigLocator. Only aspen's bootstrap and host take none:
   *  bootstrap has no system to reach yet, and host reads the bootstrap config from its own
   *  directory so MetadataManager can keep it up to date.
   *
   *  --bootstrap-host lets the user reach a system whose cached bootstrap hosts have all moved
   *  or gone.
   */
  protected def clientArgs(p: ArgParser): List[OptionDef[?, A]] =
    import p.*
    List(
      opt[os.Path]('c', "config").valueName("<file>").
        text(s"Client configuration file (default: $$${ClientConfigLocator.ConfigEnv}, " +
             s"else ${ClientConfig.configFilename} in the current directory or a parent)").
        action((x, c) => c.withClient(c.client.copy(configFile = Some(x)))).
        validate(x => if os.isFile(x) then success else failure(s"Config file does not exist: $x")),

      opt[String]("system").valueName("<name>").
        text(s"Named system whose client config to use (default: $$${ClientConfigLocator.SystemEnv})").
        action((x, c) => c.withClient(c.client.copy(system = Some(x)))).
        validate(x => ClientConfigLocator.validateSystemName(x)),

      opt[String]("bootstrap-host").valueName("<host[:port]>").
        text(s"Host to fetch the bootstrap config from, tried before the cached hosts (default port: $DefaultHttpPort)").
        validate(x => ClientConfig.BootstrapEndpoint.parse(x, DefaultHttpPort).map(_ => ())).
        action((x, c) => c.withClient(c.client.copy(
          bootstrapHost = ClientConfig.BootstrapEndpoint.parse(x, DefaultHttpPort).toOption))))

  /** `text` is the option's help, which says what must not share the directory */
  protected def networkCacheDirOption(p: ArgParser, text: String): OptionDef[os.Path, A] =
    p.opt[os.Path]("network-cache-dir").valueName("<dir>").
      text(text).
      action((x, c) => c.withClient(c.client.copy(networkCacheDir = Some(x))))

  def buildParser: ArgParser = new scopt.OptionParser[A](programName) {
    head(programName, Version)

    // Never fires: helpRequest intercepts --help before parse() is called, because scopt's
    // help option can only print the whole usage text -- its action is fixed to the full
    // render no matter where the option is declared. It is declared anyway because scopt
    // only ends a parse error with "Try --help for more information." when a help option
    // exists. Drop it and every usage error dumps the usage text instead.
    help("help").text("Prints this usage text")

    Commands.foreach: command =>
      cmd(command.name).text(command.description).
        action((_, c) => c.withMode(command.name)).
        children(command.children(this)*)

    checkConfig: c =>
      if c.mode == "" then
        failure("Invalid command")
      else if c.client.configFile.isDefined && c.client.system.isDefined then
        failure("--config and --system both name the client config; pass only one")
      else
        checkArgs(c)
  }

  /** Renders the help for a single command.
   *
   *  The command's arguments are handed to a throwaway parser holding nothing else, so scopt
   *  renders them as that parser's own top-level arguments: the two-column layout the CLI
   *  has always produced, minus the other commands. Reusing scopt's renderer
   *  rather than formatting here is what keeps this identical in style to the usage text
   *  scopt still prints of its own accord.
   */
  def commandUsage(command: Command[A]): String =
    val p = new scopt.OptionParser[A](s"$programName ${command.name}") {
      head(programName, Version)
      // The trailing newline separates the description from the argument list below it.
      note(command.description + "\n")
      command.children(this)
      help("help").text("Prints this usage text")
    }
    p.usage

  /** Renders the command list shown for a bare --help.
   *
   *  Deliberately not scopt's rendering, which expands every command's arguments inline and
   *  runs to well over a hundred lines. The details now have somewhere better to live.
   */
  def topLevelHelp: String =
    val column = (HelpFlag.length :: Commands.map(_.name.length)).max + 2
    def row(left: String, right: String): String = s"  ${left.padTo(column, ' ')}$right"

    (s"$programName $Version" ::
     s"Usage: $programName <command> [options] <args>..." ::
     "" ::
     row(HelpFlag, "Prints this usage text") ::
     "" ::
     "Global options, accepted anywhere on the command line:" ::
     GlobalOptions.helpLines.map(row) :::
     "" ::
     "Commands:" ::
     Commands.map(c => row(c.name, c.description)) :::
     "" ::
     s"Run '$programName <command> $HelpFlag' for command-specific help." :: Nil).mkString("\n")

  /** The help text `args` asks for, or None if they are not a help request.
   *
   *  Handled here rather than in the parser because scopt's help option cannot be made
   *  command-specific: see the comment on the one buildParser declares.
   *
   *  Only the leading token selects a command, so "aspen show-pool --help" is show-pool's
   *  help however many arguments follow. Everything else falls back to the command list,
   *  which is the useful answer both to a bare --help and to a name that is not a command.
   */
  def helpRequest(args: Seq[String]): Option[String] =
    if !args.contains(HelpFlag) then
      None
    else
      Some(args.headOption.flatMap(name => Commands.find(_.name == name)) match
        case Some(command) => commandUsage(command)
        case None => topLevelHelp)

  /** Runs the command line and returns its exit code, without draining the network or exiting */
  def execute(allArgs: Seq[String]): Int =
    GlobalOptions.extract(allArgs) match
      case Left(msg) =>
        println(s"Error: $msg")
        1
      case Right((options, args)) =>
        GlobalOptions.current = options
        executeCommand(args)

  private def executeCommand(args: Seq[String]): Int =
    // Before the parser, and before anything is started: a help request builds no client and
    // no network.
    helpRequest(args) match
      case Some(text) =>
        println(text)
        0
      case None =>
        buildParser.parse(args, emptyArgs) match
          case Some(cfg) =>
            try
              // The parser sets the mode only from this same table
              Commands.find(_.name == cfg.mode).get.run(cfg)
            catch
              // Rethrowing from applyOrElse's default is what keeps an unrecognized exception
              // loud. It still unwinds out of main and still skips the drain, which is the right
              // trade for a bug: the stack trace is the point.
              case e: Throwable =>
                println(commandErrorMessage.applyOrElse(e, (t: Throwable) => throw t))
                1

          // scopt has already printed the usage message
          case None => 1

  def main(args: Array[String]): Unit =
    val exitCode = execute(args.toSeq)

    // All of Aspen's threads are daemon threads, so the process would exit here anyway.
    // The explicit exit is what carries the status code out to the shell. The drain first is
    // what keeps a message sent moments ago from dying with the process.
    ClientSession.drainAndShutdown(unconfirmedMessage)
    System.exit(exitCode)

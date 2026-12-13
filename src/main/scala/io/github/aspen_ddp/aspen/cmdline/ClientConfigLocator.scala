package io.github.aspen_ddp.aspen.cmdline

import io.github.aspen_ddp.aspen.common.config.ClientConfig

/** Finds the client config a client command uses, so that the user names it only when the
 *  default would be wrong. The first of these that applies wins:
 *
 *    1. `--config <file>` or `--system <name>` (the parser rejects both together)
 *    2. `ASPEN_CLIENT_CONFIG=<file>` or `ASPEN_SYSTEM=<name>` (both set is an error)
 *    3. `aspen-client-config.yaml` in the current directory or the nearest parent holding one,
 *       which must belong to the user (or, under sudo, to the user who ran sudo)
 *
 *  A system name is a file `<name>.yaml` in `systemsDir`, which `aspen bootstrap --system`
 *  writes. There is deliberately no persistent "current system": a setting that outlives the
 *  shell it was made in is how a command meant for a test system reaches production. The
 *  environment variables last only as long as the shell, and the directory search ties the
 *  choice to where the user is standing.
 */
object ClientConfigLocator:

  val ConfigEnv = "ASPEN_CLIENT_CONFIG"
  val SystemEnv = "ASPEN_SYSTEM"

  /** A located config file, and how it was chosen. `implicitly` is true when the user did not
   *  name it on the command line, which is when the CLI says which file it is using.
   */
  case class Located(file: os.Path, source: String, implicitly: Boolean)

  /** `$XDG_CONFIG_HOME/aspen/systems`, or `~/.config/aspen/systems` */
  def systemsDir(env: Map[String, String]): os.Path =
    val base = env.get("XDG_CONFIG_HOME").filter(_.nonEmpty) match
      case Some(dir) => os.Path(dir, os.pwd)
      case None => os.home / ".config"
    base / "aspen" / "systems"

  /** Fails when `name` could not be a file name in the systems directory */
  def validateSystemName(name: String): Either[String, Unit] =
    if name.isEmpty then Left("System name must not be empty")
    else if name.startsWith(".") || name.exists(c => c == '/' || c == '\\' || c.isWhitespace) then
      Left(s"Invalid system name '$name': it may not start with '.' or contain '/', '\\' or whitespace")
    else Right(())

  def systemFile(env: Map[String, String], name: String): os.Path = systemsDir(env) / s"$name.yaml"

  /** The names of the configured systems, sorted */
  def systemNames(env: Map[String, String]): List[String] =
    val dir = systemsDir(env)
    if !os.isDir(dir) then Nil
    else os.list(dir).filter(p => os.isFile(p) && p.ext == "yaml").map(_.baseName).sorted.toList

  /** Locates the config `client` selects, throwing a ConfigError when there is none */
  def locate(client: ClientArgs,
             env: Map[String, String] = sys.env,
             cwd: os.Path = os.pwd): Located =
    def nonEmpty(key: String) = env.get(key).filter(_.nonEmpty)

    (client.configFile, client.system) match
      case (Some(file), _) => Located(file, "--config", implicitly = false)
      case (None, Some(name)) => Located(namedSystem(env, name, s"--system $name"), s"--system $name", implicitly = false)
      case (None, None) =>
        (nonEmpty(ConfigEnv), nonEmpty(SystemEnv)) match
          case (Some(_), Some(_)) =>
            throw ConfigError(s"Both $ConfigEnv and $SystemEnv are set; unset one of them")
          case (Some(file), None) =>
            val path = os.Path(file, cwd)
            if !os.isFile(path) then
              throw ConfigError(s"$ConfigEnv names $path, which does not exist")
            Located(path, s"$ConfigEnv=$file", implicitly = true)
          case (None, Some(name)) =>
            validateSystemName(name).left.foreach(msg => throw ConfigError(s"$SystemEnv: $msg"))
            Located(namedSystem(env, name, s"$SystemEnv=$name"), s"$SystemEnv=$name", implicitly = true)
          case (None, None) =>
            search(cwd) match
              case Some(path) =>
                requireOwnedByUser(path, env)
                Located(path, s"found in ${path / os.up}", implicitly = true)
              case None => throw ConfigError(notFoundMessage(env))

  private def namedSystem(env: Map[String, String], name: String, from: String): os.Path =
    val file = systemFile(env, name)
    if !os.isFile(file) then
      val known = systemNames(env)
      val listing = if known.isEmpty then s"no systems are configured in ${systemsDir(env)}"
                    else s"configured systems: ${known.mkString(", ")}"
      throw ConfigError(s"$from: no system named '$name' ($listing)")
    file

  /** The nearest `aspen-client-config.yaml` at or above `dir` */
  private def search(dir: os.Path): Option[os.Path] =
    val here = dir / ClientConfig.configFilename
    if os.isFile(here) then Some(here)
    else if dir == os.root then None
    else search(dir / os.up)

  /** A config found by searching could have been left in a shared parent such as /tmp by
   *  another user, pointing this user's commands, and credentials, at their system. One the
   *  user names explicitly is their own choice. Under sudo, root accepts the invoking user's
   *  own config, as git does for its safe.directory check, so `sudo amoeba-disk serve` works
   *  from the directory holding it.
   */
  private def requireOwnedByUser(path: os.Path, env: Map[String, String]): Unit =
    val owner = os.owner(path).getName
    val user = System.getProperty("user.name")
    if !trustedOwner(owner, user, env) then
      throw ConfigError(s"Found $path, but it is owned by $owner rather than $user. Pass --config to use it anyway")

  private[cmdline] def trustedOwner(owner: String, user: String, env: Map[String, String]): Boolean =
    owner == user || (user == "root" && env.get("SUDO_USER").contains(owner))

  private def notFoundMessage(env: Map[String, String]): String =
    val known = systemNames(env)
    val systems = if known.isEmpty then "" else s" Configured systems: ${known.mkString(", ")}."
    s"No client config found. Pass --config <file> or --system <name>, set $ConfigEnv or $SystemEnv, " +
      s"or run from a directory holding ${ClientConfig.configFilename}.$systems"

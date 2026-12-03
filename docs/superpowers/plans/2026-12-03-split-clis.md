# Separate CLIs for AmoebaFS and vdisk: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Split the AmoebaFS and vdisk commands out of `aspen` into `amoebafs` and `vdisk` programs built on a shared
command-line toolkit.

**Architecture:** The reusable parts of `cmdline/Main.scala` become a toolkit in package `cmdline`: a generic
`CommandLineProgram[A]`, client session setup and small helpers. `aspen`, `amoebafs` and `vdisk` are each an object
extending `CommandLineProgram` with their own options class and command table. One launcher script picks the main
class from the name it was invoked by.

**Tech Stack:** Scala 3.7.3, scopt 4.1.0, scribe, os-lib, ScalaTest, bash.

**Spec:** `docs/superpowers/specs/2026-12-03-split-clis-design.md`

## Global Constraints

- Package root is `org.aspen_ddp.aspen`: `src/main/scala/org/aspen_ddp/aspen/` (MAIN below) and
  `src/test/scala/org/aspen_ddp/aspen/` (TEST below).
- Arguments, options, defaults, output and exit codes are unchanged. Only text that names a command changes.
- No compatibility aliases for the old commands.
- Toolkit files import nothing from `server`, `amoebafs` or `vdisk`.
- `amoebafs` and `vdisk` import nothing from `server`, `cmdline.Main`, `cmdline.AspenArgs` or each other. They import
  toolkit names individually: `import org.aspen_ddp.aspen.cmdline.*` would also bring in `aspen`'s `Main`.
- Moved code keeps its comments. Rewrite a comment only where the move makes it untrue.
- Scala 3 quiet syntax, indented if/then/else, os-lib for files, lines up to 120 characters.
- Commit on `main`. Full test run: `timeout 80 sbt test` (compile first, so that compilation is not in the 80 s).
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. A link of another name to a program (`~/bin/vd -> vdisk`) runs that program, not `aspen`. (Task 5)
2. Arguments with spaces, relative paths and a failing exit status pass through the launcher unchanged. (Task 5)
3. A command runs its own handler: handlers now sit in the table instead of a `match`. (Task 2)
4. An unexpected exception from a handler still surfaces as a stack trace, not a tidy one-line error. (Task 2)
5. The e2e and `local/` scripts find a running vdisk server by its command line. A stale pattern fails silently and
   leaves the old server running. (Task 5)

## File Structure

| File | Responsibility |
|---|---|
| `MAIN/cmdline/CommandSupport.scala` | logging setup, awaiting and reporting, listing, byte sizes, shared errors |
| `MAIN/cmdline/ClientSession.scala` | client config, bootstrap fetch, client network and `AspenClient` creation, drain |
| `MAIN/cmdline/CommandLineProgram.scala` | options contract, `Command`, parser, help, error mapping, `main` |
| `MAIN/cmdline/AspenArgs.scala` | `aspen`'s options class |
| `MAIN/cmdline/Main.scala` | `aspen`'s command table and handlers, host startup |
| `MAIN/{amoebafs,vdisk}/cmdline/{AmoebafsArgs,VdiskArgs}.scala`, `.../Main.scala` | each program's options, commands and handlers |
| `TEST/cmdline/CommandLineProgramTests.scala` | trait of help and parser tests that every program's suite mixes in |

The options classes are top level, not nested in `Main`, because `object Main extends CommandLineProgram[Main.Args]`
would be a cyclic reference.

---

### Task 1: Extract the shared helpers and the client session

**Files:**
- Create: `MAIN/cmdline/CommandSupport.scala`, `MAIN/cmdline/ClientSession.scala`
- Modify: `MAIN/cmdline/Main.scala`, `TEST/common/network/implementations/quic/QuicEndToEndSuite.scala:95-96`
- Test: create `TEST/cmdline/CommandSupportSuite.scala` and `TEST/cmdline/ClientSessionSuite.scala`; modify
  `TEST/cmdline/MainSuite.scala`

**Interfaces:**
- Produces, in `CommandSupport.scala`:
  ```scala
  class ConfigError(msg: String) extends AspenError(msg)
  case class GroupNotFound(name: String) extends Exception(s"allocation group '$name' not found")

  object CommandSupport:
    val DefaultHttpPort: Int   // 4751
    val logFormat: scribe.format.Formatter
    def configureLogging(extra: Option[scribe.writer.Writer] = None): Unit
    def awaitAndReport[T](f: Future[T], timeout: Duration = Duration(30, SECONDS))(report: Try[T] => Unit): Int
    def list_entries[A](session: ClientSession, title: String,
                        fetch: AspenClient => Future[List[(String, A)]], idToUuid: A => UUID): Int
    def parseByteSize(s: String): Either[String, Long]
    def formatBytes(n: Long): String
  ```
- Produces, in `ClientSession.scala`:
  ```scala
  class NetworkBridge extends MessageHandler with Logging   // oclient only; the three server callbacks do nothing

  case class ClientSession(clientConfigFile: os.Path, clientConfig: ClientConfig.Config,
                           bootstrapYaml: String, bootstrapConfig: BootstrapConfig.Config)

  object ClientSession:
    val ClientQuicConfig: QuicConfig   // QuicConfig(eventLoopThreads = 1)
    val HeartbeatPeriod: Duration      // 10 s, used by the client and host networks
    def open(clientConfigFile: os.Path, bootstrapHost: Option[ClientConfig.BootstrapEndpoint]): ClientSession
    def requireQuic(available: Boolean, cause: => Throwable): Unit
    def createAspenClient(session: ClientSession, onetworkCacheDir: Option[os.Path] = None,
                          userTypeFactories: List[RegisteredTypeFactory] = Nil)
        : (AspenClient, NetworkPlugin, KeyValueObjectPointer)
    def createAspenClient(bootstrapConfig: BootstrapConfig.Config, bridge: NetworkBridge, network: NetworkPlugin,
                          userTypeFactories: List[RegisteredTypeFactory])
        : (AspenClient, NetworkPlugin, KeyValueObjectPointer)
    private[cmdline] def drainAndShutdown(unconfirmedMessage: => String): Unit
  ```
- Produces, in `Main`: `class HostNetworkBridge extends NetworkBridge` (adds `ohost` and overrides the server
  callbacks) and `private def createHostNetwork(bootstrapConfig, onRefresh, hostId: HostId, dataPort: Int, tls,
  hostDir: os.Path): (HostNetworkBridge, NetworkPlugin)`.

- [ ] **Step 1: Move the tests first.** Move these from `MainSuite`, retargeted to the new objects:
  - To `CommandSupportSuite`: the `formatBytes` and `parseByteSize` tests.
  - To `ClientSessionSuite`: the `requireQuic` test (now expecting `ConfigError`) and the two `openClientSession`
    tests (now `ClientSession.open`).

  Replace the `quicConfigFor` test with:
  ```scala
  test("client commands use one event loop"):
    ClientSession.ClientQuicConfig.eventLoopThreads shouldBe 1
  ```
  In `QuicEndToEndSuite`, call `ClientSession.open` and `ClientSession.createAspenClient`.

- [ ] **Step 2:** Run `sbt 'testOnly *CommandSupportSuite *ClientSessionSuite'`. Expected: compile errors for the
  missing objects.

- [ ] **Step 3: Move the code** out of `Main.scala` into the two files. These points are not a straight move:
  - `configureLogging` takes the extra writer rather than a file. `LogFileWriter`, `hostLogFile` and
    `logUncaughtExceptions` stay in `Main`, and `run_host` passes `Some(LogFileWriter(hostLogFile(hostDir)))`. Update
    the host log test's call to match.
  - `createNetwork` splits in two. The client half is private in `ClientSession`: `ClientQuicConfig`, and
    `NetworkCache.open(dir, systemId)` or `NoCache`. The host half is `createHostNetwork`: `QuicConfig()`, the
    host-directory network cache and the store availability cache file. Both call `requireQuic` first. Delete
    `quicConfigFor`.
  - The `onetwork` variable moves to `ClientSession` and is set only by the client half. `run_host` never drains.
  - The text of the drain warning becomes `drainAndShutdown`'s parameter. `Main` passes the current text, which quotes
    `CheckStorageDevicesPeriod`.
  - The wrapper `createAspenClient(session, ...)` keeps its `latest` synchronization as it is.

- [ ] **Step 4:** Run `sbt 'testOnly *CommandSupportSuite *ClientSessionSuite *cmdline.MainSuite *QuicEndToEndSuite'`.
  Expected: all pass.

- [ ] **Step 5: Commit** as `cmdline: extract the shared helpers and the client session from Main`.

---

### Task 2: `CommandLineProgram`, with `aspen` built on it

**Files:**
- Create: `MAIN/cmdline/CommandLineProgram.scala`, `MAIN/cmdline/AspenArgs.scala`
- Modify: `MAIN/cmdline/Main.scala`
- Test: create `TEST/cmdline/CommandLineProgramTests.scala` and `TEST/cmdline/CommandLineProgramSuite.scala`; modify
  `TEST/cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: Task 1's `ClientSession`, `CommandSupport`, `ConfigError`.
- Produces, in `CommandLineProgram.scala`:
  ```scala
  /** The options every client command takes */
  case class ClientArgs(configFile: os.Path = null,
                        bootstrapHost: Option[ClientConfig.BootstrapEndpoint] = None,
                        networkCacheDir: Option[os.Path] = None)

  /** What the toolkit needs from a program's options class */
  trait ProgramArgs[A <: ProgramArgs[A]]:
    def mode: String
    def client: ClientArgs
    def withMode(mode: String): A
    def withClient(client: ClientArgs): A
    def session: ClientSession = ClientSession.open(client.configFile, client.bootstrapHost)

  case class Command[A](name: String, description: String,
                        children: scopt.OptionParser[A] => List[OptionDef[?, A]],
                        run: A => Int)

  abstract class CommandLineProgram[A <: ProgramArgs[A]](val programName: String):
    type ArgParser = scopt.OptionParser[A]
    val Version: String   // "0.1"
    def emptyArgs: A
    def Commands: List[Command[A]]
    protected def checkArgs(args: A): Either[String, Unit] = Right(())
    protected def unconfirmedMessage: String = "Could not confirm that all messages left this process."
    def commandErrorMessage: PartialFunction[Throwable, String]

    protected given osPathRead: scopt.Read[os.Path]
    protected def clientConfigArg(p: ArgParser): OptionDef[os.Path, A]
    protected def bootstrapHostOption(p: ArgParser): OptionDef[String, A]
    protected def networkCacheDirOption(p: ArgParser, text: String): OptionDef[os.Path, A]
    protected def configOnlyArgs(p: ArgParser): List[OptionDef[?, A]]

    def buildParser: ArgParser
    def commandUsage(command: Command[A]): String
    def topLevelHelp: String
    def helpRequest(args: Seq[String]): Option[String]
    /** Runs the command line and returns its exit code, without draining or exiting */
    def execute(args: Seq[String]): Int
    def main(args: Array[String]): Unit   // execute, drainAndShutdown(unconfirmedMessage), System.exit
  ```
- Produces, in `AspenArgs.scala`: `case class AspenArgs(...) extends ProgramArgs[AspenArgs]`. It has today's `Args`
  fields, except that `clientConfigFile`, `bootstrapHost` and `networkCacheDir` become `client: ClientArgs`.
- Produces: `object Main extends CommandLineProgram[AspenArgs]("aspen")`, with `type Args = AspenArgs` and
  `val Args = AspenArgs`, so existing handlers and tests keep reading `Main.Args()`.

- [ ] **Step 1: Write the shared test trait.** `CommandLineProgramTests` is a trait on `AnyFunSuite with Matchers`:
  ```scala
  def programTests[A <: ProgramArgs[A]](program: CommandLineProgram[A], withoutClientConfig: Set[String] = Set.empty): Unit
  ```
  It registers these tests from `MainSuite`, with `aspen` replaced by `program.programName`:
  - every command's help names that command in its usage line
  - a command's help describes only that command
  - top-level help lists every command with its description
  - top-level help points at the per-command help
  - an unrecognized command falls back to the top-level help
  - command names are unique
  - every command but `withoutClientConfig` takes `--bootstrap-host`

  Remove those seven from `MainSuite`, mix the trait in, and call `programTests(Main, Set("bootstrap", "host"))`. Put
  `withTempDir` and `emptyFile` in the trait too, as `protected`.

- [ ] **Step 2: Write `CommandLineProgramSuite`** against a toy program `demo` with commands `one` (returns 0) and
  `two` (returns 7), each recording that it ran, plus `known` (throws `ConfigError("bad")`) and `bug` (throws
  `IllegalStateException("bug")`). None takes arguments. Capture stdout and stderr with `Console.withOut` and
  `Console.withErr`.
  ```scala
  test("execute runs the named command's own handler and returns its exit code"):
    demo.execute(Seq("two")) shouldBe 7
    demo.ran shouldBe List("two")

  test("execute answers --help without running the command"):
    demo.execute(Seq("one", "--help")) shouldBe 0
    demo.ran shouldBe empty

  test("execute reports no command and an unknown command as usage errors"):
    demo.execute(Seq.empty) shouldBe 1
    demo.execute(Seq("bogus")) shouldBe 1

  test("execute reports an expected failure as one line"):
    // stdout is exactly "Error: bad"
    demo.execute(Seq("known")) shouldBe 1

  test("execute lets an unexpected exception through"):
    intercept[IllegalStateException](demo.execute(Seq("bug"))).getMessage shouldBe "bug"
  ```
  Use a fresh `demo` in each test.

- [ ] **Step 3:** Run `sbt 'testOnly *CommandLineProgramSuite'`. Expected: compile errors for the missing types.

- [ ] **Step 4: Implement `CommandLineProgram`** by moving the parser, help, error mapping and `main` code from `Main`:
  - The base `commandErrorMessage` has every current case except `UserJarLoader.LoadError`. `Main` overrides it as that
    case `orElse super.commandErrorMessage`.
  - `buildParser`'s `checkConfig` fails with `Invalid command` on an empty mode, then applies `checkArgs`. `Main`
    overrides `checkArgs` with the port, group IDA, pool backend and rebalance period checks, in their current order.
  - `execute` finds the handler with `Commands.find(_.name == cfg.mode)`.
  - `Main` overrides `unconfirmedMessage` with the text Task 1 passes to `drainAndShutdown`.

- [ ] **Step 5: Move each `case` of `main`'s `match` into its `Command`'s `run`,** for example
  `Command("show-pool", "Displays the full state of a storage pool", showArgs("Pool name or UUID"),
  c => show_pool(c.session, c.entityRef))`. Build IDAs inside `run`, where they are built today. Delete the `match`.
  Delete the obsolete `debug` entry's comments and `run_debug_code`: nothing can reach it. The AmoebaFS and vdisk
  commands stay in `aspen` for now.

- [ ] **Step 6:** In `MainSuite`, change `clientConfigFile`, `bootstrapHost` and `networkCacheDir` to `client.configFile`,
  `client.bootstrapHost` and `client.networkCacheDir` where the options are read, and `Main.DefaultHttpPort` to
  `CommandSupport.DefaultHttpPort`. Run `sbt 'testOnly *cmdline*'`. Expected: all pass.

- [ ] **Step 7:** Check that help is unchanged. In a worktree of the commit before this task, save `./aspen --help` and
  `./aspen <command> --help` for every command, and compare with the same output now. Expected: no
  differences. Run `./aspen list-pools /nonexistent; echo $?`. Expected: `Config file does not exist` and `1`.

- [ ] **Step 8: Commit** as `cmdline: CommandLineProgram; each command carries its handler`.

---

### Task 3: The `amoebafs` program

**Files:**
- Create: `MAIN/amoebafs/cmdline/AmoebafsArgs.scala`, `MAIN/amoebafs/cmdline/Main.scala`
- Modify: `MAIN/cmdline/Main.scala`, `MAIN/cmdline/AspenArgs.scala`
- Test: create `TEST/amoebafs/cmdline/MainSuite.scala`; modify `TEST/cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: Task 1's and Task 2's toolkit; `CommandLineProgramTests.programTests`.
- Produces: `case class AmoebafsArgs(mode: String = "", client: ClientArgs = ClientArgs(), fsName: String = "",
  poolName: String = "", exportsFile: Option[os.Path] = None) extends ProgramArgs[AmoebafsArgs]` and
  `object Main extends CommandLineProgram[AmoebafsArgs]("amoebafs")` in package `org.aspen_ddp.aspen.amoebafs.cmdline`.

- [ ] **Step 1: Write the failing suite:**
  ```scala
  programTests(Main)

  test("the commands are serve, create and list"):
    Main.Commands.map(_.name) shouldBe List("serve", "create", "list")

  test("serve takes a filesystem name, an export table and a network cache directory"):
    // parse: serve <cfg> --exports /tmp/e --network-cache-dir /tmp/nc myfs
    parsed.fsName shouldBe "myfs"
    parsed.exportsFile shouldBe Some(os.Path("/tmp/e"))
    parsed.client.networkCacheDir shouldBe Some(os.Path("/tmp/nc"))

  test("create takes a filesystem name and a pool name"):
    // parse: create <cfg> myfs mypool
    parsed.fsName shouldBe "myfs"
    parsed.poolName shouldBe "mypool"
  ```
  In `TEST/cmdline/MainSuite.scala` add:
  ```scala
  test("aspen no longer takes the AmoebaFS commands"):
    Main.Commands.map(_.name).toSet.intersect(Set("amoebafs", "create-filesystem", "list-filesystems")) shouldBe empty
    parseCmd("list-filesystems") shouldBe None
  ```

- [ ] **Step 2:** Run `sbt 'testOnly *amoebafs.cmdline.MainSuite *aspen.cmdline.MainSuite'`. Expected: compile error.

- [ ] **Step 3: Move** `amoebafsArgs`, `createFilesystemArgs`, `run_amoebafs`, `create_filesystem`, the
  `list-filesystems` handler, `NfsWorkerThreads` and `AmoebaFSDefaultExports` to the new `Main`. Keep the descriptions.
  The `<filesystem-name>` help text now ends `create one with amoebafs create`. Remove `exportsFile` and `fsName` from
  `AspenArgs` (`poolName` is still used there), and the imports `aspen` no longer needs.

- [ ] **Step 4:** Run Step 2's command. Expected: all pass.

- [ ] **Step 5: Commit** as `amoebafs: its own CLI program`.

---

### Task 4: The `vdisk` program and the boundary test

**Files:**
- Create: `MAIN/vdisk/cmdline/VdiskArgs.scala`, `MAIN/vdisk/cmdline/Main.scala`
- Modify: `MAIN/cmdline/Main.scala`, `MAIN/cmdline/AspenArgs.scala`
- Test: create `TEST/vdisk/cmdline/MainSuite.scala` and `TEST/cmdline/ProgramBoundarySuite.scala`; modify
  `TEST/cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: as Task 3.
- Produces: `case class VdiskArgs(mode: String = "", client: ClientArgs = ClientArgs(), diskName: String = "",
  diskSize: Long = 0L, diskBlockSize: Int = 4096, diskGroupName: String = "") extends ProgramArgs[VdiskArgs]` and
  `object Main extends CommandLineProgram[VdiskArgs]("vdisk")` in package `org.aspen_ddp.aspen.vdisk.cmdline`.
  `formatDiskInfo` and `tcmuEventLoop` stay `private[cmdline]`, which now means this package.

- [ ] **Step 1: Write the failing suite.** Move `formatDiskInfo`, the five `tcmuEventLoop` tests with their helpers, and
  the `create-disk` and `vdisk-server` parsing and description tests from `TEST/cmdline/MainSuite.scala`. Rename the
  commands in them to `create` and `serve`. Check which shared helpers the two host-log tests between them use before
  moving any, since those tests stay. Add:
  ```scala
  programTests(Main)

  test("the commands are serve, create, list, grow and delete"):
    Main.Commands.map(_.name) shouldBe List("serve", "create", "list", "grow", "delete")
  ```
  In `TEST/cmdline/MainSuite.scala` add:
  ```scala
  test("aspen no longer takes the vdisk commands"):
    Main.Commands.map(_.name).toSet.intersect(
      Set("vdisk-server", "create-disk", "list-disks", "grow-disk", "delete-disk")) shouldBe empty
    parseCmd("list-disks") shouldBe None
  ```

- [ ] **Step 2: Write `ProgramBoundarySuite`,** modelled on `TEST/server/FileStatUsageSuite.scala` (walk the sources,
  skip comments, report `file:line: text`). One test per row, each asserting that the uses are empty:

  | Files under MAIN | Forbidden (regex) |
  |---|---|
  | `cmdline/`, except `Main.scala` and `AspenArgs.scala` | `\baspen\.(server\|amoebafs\|vdisk)\b` |
  | `amoebafs/` | `\baspen\.(server\|vdisk)\b`, `\baspen\.cmdline\.(\*\|Main\b\|AspenArgs\b)` |
  | `vdisk/` | `\baspen\.(server\|amoebafs)\b`, `\baspen\.cmdline\.(\*\|Main\b\|AspenArgs\b)` |
  | everything else, and `cmdline/Main.scala` and `AspenArgs.scala` | `\baspen\.(amoebafs\|vdisk)\b` |

  Each test also asserts that it found at least one file.

- [ ] **Step 3:** Run `sbt 'testOnly *vdisk.cmdline.MainSuite *aspen.cmdline.*'`. Expected: compile error.

- [ ] **Step 4: Move** `vdiskServerArgs`, `sizeArg`, `diskNameArg`, the create, grow and delete argument builders,
  `diskErrorMessage`, `create_disk`, `list_disks`, `grow_disk`, `delete_disk`, `run_vdisk_server`, `tcmuEventLoop` and
  `formatDiskInfo` to the new `Main`. Keep the descriptions. The root check prints
  `Error: vdisk serve must run as root`. Remove the disk fields from `AspenArgs` and unused imports from `aspen`'s `Main`.

- [ ] **Step 5:** Run Step 3's command. Expected: all pass. Then temporarily add
  `import org.aspen_ddp.aspen.server.Host` to `MAIN/vdisk/cmdline/Main.scala` and run `sbt 'testOnly *ProgramBoundarySuite'`.
  Expected: the `vdisk/` test fails naming that line. Remove the import.

- [ ] **Step 6: Commit** as `vdisk: its own CLI program; a test keeps the programs apart`.

---

### Task 5: Launcher, scripts and documentation

**Files:**
- Modify: `aspen`; create symlinks `amoebafs -> aspen` and `vdisk -> aspen` at the repository root
- Create: `TEST/cmdline/LauncherSuite.scala`
- Modify: `scripts/vdisk-e2e/{common,setup,grow,teardown}.sh`, `scripts/vdisk-e2e/README.md`
- Modify: `README.md`, `UsageGuide.md`, `docs/vdisk-tcmu-setup.md`, `docs/host-threading-measurement.md`, `Notes.txt`,
  `MAIN/vdisk/CLAUDE.md`, `MAIN/vdisk/DESIGN.md`, `CLAUDE.md` (the `cmdline` development rule), `Todo.txt`
- Modify: text naming an old command in `MAIN/vdisk/tcmu/Cfgstring.scala`, `.../TcmuService.scala`,
  `.../dbus/TcmuDbusService.scala`, `TEST/vdisk/tcmu/{TcmuServiceSuite,TcmuDbusServiceSuite}.scala`,
  `TEST/client/internal/read/BaseReadDriverSuite.scala`, `deploy/dbus/org.kernel.TCMUService1.conf`
- Modify, untracked: `local/setup`, `local/boot-serve`, `local/boot-serve-2t`, `local/boot-serve-4t`,
  `local/boot-serve-main`

**Interfaces:**
- Consumes: main classes `org.aspen_ddp.aspen.cmdline.Main`, `org.aspen_ddp.aspen.amoebafs.cmdline.Main` and
  `org.aspen_ddp.aspen.vdisk.cmdline.Main`.

- [ ] **Step 1: Write `LauncherSuite`,** which never runs sbt or a real JVM. Each test builds a temporary directory:
  - `repo/aspen`: a copy of `os.pwd / "aspen"`, executable
  - `repo/amoebafs` and `repo/vdisk`: relative symlinks to `aspen`
  - `repo/target/aspen-classpath`: contains the path of `repo/classes`, an existing directory
  - `jdk/bin/java`: an executable bash script that prints `$PWD`, then each argument on its own line, then exits with
    `${FAKE_RC:-0}`

  It runs the launcher with `JAVA_HOME=jdk` and reads the main class as the argument after the `-cp` value.
  ```scala
  test("each name runs its own program")               // aspen, amoebafs, vdisk
  test("a link of another name runs the program it points to")
    // bin/vd -> repo/vdisk: vdisk's Main.  bin/other -> repo/aspen: aspen's Main.
    // bin/vdisk -> repo/aspen: vdisk's Main
  test("arguments, the working directory and the exit status pass through")
    // run from another directory with args "a b" and "rel/path" and FAKE_RC=7: both args intact, PWD kept, exit 7
  test("the repository's amoebafs and vdisk are links to aspen")
    os.readLink(os.pwd / "vdisk") shouldBe os.rel / "aspen"      // and amoebafs
  ```

- [ ] **Step 2:** Run `sbt 'testOnly *LauncherSuite'`. Expected: every test fails, because the script always runs
  `aspen`'s `Main` and the repository links do not exist.

- [ ] **Step 3: Change the launcher.** Check the name of every path in the chain, including the first and the last:
  ```bash
  # The first name in the chain that is a program's decides which one runs; any other name runs aspen.
  program=""
  note_program() {
    case "${1##*/}" in
      amoebafs|vdisk) program="${program:-${1##*/}}" ;;
    esac
  }
  ```
  Call it on `$src` before the loop and after each `readlink`, then set `program="${program:-aspen}"`. Map `aspen`,
  `amoebafs` and `vdisk` to the main classes above. Use `$program:` as the prefix of the script's own messages. The cache
  file stays `target/aspen-classpath`. Update the header comment. Create the links with `ln -s aspen amoebafs` and
  `ln -s aspen vdisk`.

- [ ] **Step 4:** Run `sbt 'testOnly *LauncherSuite'`. Expected: all pass. Then, with the real build, run
  `./aspen --help`, `./amoebafs --help` and `./vdisk serve --help`. Expected: each names its own program and commands.

- [ ] **Step 5: Update the e2e scripts.** In `common.sh`, replace `ASPEN="${ASPEN:-$REPO/aspen}"` with
  `VDISK="${VDISK:-$REPO/vdisk}"` and start the server with `"$VDISK" serve`. Set
  `SERVER_PATTERN='org\.aspen_ddp\.aspen\.vdisk\.cmdline\.Main serve'`. `server_config` returns the argument after an
  adjacent `org.aspen_ddp.aspen.vdisk.cmdline.Main` and `serve`, because `serve` alone is too common a word. `grow.sh`
  runs `"$VDISK" grow`. `ASPEN_FIRST` and the log file name keep their names. Check:
  - `bash -n scripts/vdisk-e2e/*.sh` prints nothing.
  - `grep -rnw ASPEN scripts/vdisk-e2e` prints nothing.
  - Without root, start a stand-in whose argument list ends with the same three words the real server's has:
    `python3 -c 'import time; time.sleep(60)' org.aspen_ddp.aspen.vdisk.cmdline.Main serve /tmp/cfg &`.
    `pgrep -f "$SERVER_PATTERN"` finds it, and `server_config <pid>` prints `/tmp/cfg`. Kill it afterwards.

- [ ] **Step 6: Update `local/`.** `setup` runs `../vdisk create`. The four `boot-serve*` scripts' `pkill` pattern
  becomes `org\.aspen_ddp\.aspen\.vdisk\.cmdline\.Main serve`. Do not run them.

- [ ] **Step 7: Update the text.** Use the spec's command table for invocations. Where `vdisk-server` names the daemon in
  prose, messages and comments, write `vdisk serve`; `/var/log/aspen-vdisk-server.log` stays. In
  `docs/host-threading-measurement.md`, change the setup instructions but not the record of past runs. `DESIGN.md`'s file
  and test tables point to `vdisk/cmdline/Main.scala` and `vdisk/cmdline/MainSuite`. `CLAUDE.md`'s `cmdline` rule adds:
  "`aspen`, `amoebafs` and `vdisk` are separate programs on the `cmdline` toolkit (`CommandLineProgram`);
  `ProgramBoundarySuite` enforces what each may import". Delete the first item from `Todo.txt`.

  Check:
  ```bash
  git grep -nE 'vdisk-server|(create|grow|delete)-disk\b|list-disks|create-filesystem|list-filesystems|aspen amoebafs' \
    -- . ':!docs/superpowers'
  ```
  Expected: only the log file name, past runs in `host-threading-measurement.md`, `Backlog.txt`, and the tests that
  `aspen` no longer takes the old commands.

- [ ] **Step 8:** Run `sbt Test/compile`, then `timeout 80 sbt test`. Expected: all pass.

- [ ] **Step 9: Commit** as `amoebafs and vdisk launchers; scripts and docs use the new commands`.

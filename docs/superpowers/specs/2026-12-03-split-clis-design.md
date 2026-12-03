# Separate CLIs for AmoebaFS and vdisk

## Intent

`aspen` currently carries the AmoebaFS and vdisk commands beside system administration. Both projects will move to
their own repositories, so each gets its own CLI now, built only on what an outside project could get from Aspen.

**Goals**
- Three programs, `aspen`, `amoebafs` and `vdisk`, that behave alike: help, client config, `--bootstrap-host`, error
  messages, exit codes, drain on exit.
- Moving a project out later moves its directory, CLI included, without untangling any code.

**Non-goals**
- sbt subprojects, or the repository move itself.
- New commands. `set-allocator` and `show-allocator` are a later Todo item and will go in `amoebafs`.
- Renaming vdisk to amoeba_disk (Backlog).
- Compatibility aliases: the old commands disappear from `aspen`.

**Anti-goal:** a split in name only, where the AmoebaFS or vdisk CLI still reaches into `cmdline.Main` or `server`.

## Approaches

- **A. Shared toolkit, three programs (chosen).** Each program has its own options class and command table. Costs a
  refactor of `Main.scala`, but nothing is left to untangle when a project moves.
- **B. One `Main`, filtered by invoked name.** Smallest change, but options and handlers stay tangled, so A would
  still be needed before either project could move.
- **C. A plus sbt subprojects now.** The compiler enforces the boundaries, but the build, shared test helpers and
  launcher classpath must be restructured. It can follow A without redoing anything.

## Commands

| Old | New |
|---|---|
| `aspen amoebafs <config> <fs>` | `amoebafs serve <config> <fs>` |
| `aspen create-filesystem` | `amoebafs create` |
| `aspen list-filesystems` | `amoebafs list` |
| `aspen vdisk-server` | `vdisk serve` |
| `aspen create-disk` | `vdisk create` |
| `aspen list-disks` | `vdisk list` |
| `aspen grow-disk` | `vdisk grow` |
| `aspen delete-disk` | `vdisk delete` |

Arguments, options, defaults, output and exit codes are unchanged. Only text that names a command changes.

## Code structure

Packages are relative to `org.aspen_ddp.aspen`.

**`cmdline`, shared toolkit.** New files beside `Main.scala`, public, importing nothing from `server`, `amoebafs` or
`vdisk`:
- The program skeleton, generic in the options class: program name, command table, parser construction, top-level and
  per-command help, `main` with error mapping, drain and exit. Each `Command` carries its handler, which replaces the
  `match` on mode strings.
- The client arguments every program takes (`<client-config-file>`, `--bootstrap-host`, `--network-cache-dir`).
- `ClientSession`, `openClientSession`, client and client-side network creation, `configureLogging`, `awaitAndReport`,
  `list_entries`, `parseByteSize`, `formatBytes`, `ConfigError`, the "allocation group not found" error, and
  `DefaultHttpPort`.

**`cmdline.Main`, the `aspen` program.** Keeps its class name (the launcher and `capture-job.sh` use it). It keeps
everything host-side:
- the half of `NetworkBridge` and `createNetwork` that serves a `Host`
- the host log file
- the `UserJarLoader.LoadError` message, added to the shared error mapping
- the drain warning's mention of the hosts' periodic device check, since only `aspen` sends those notifications

**`amoebafs.cmdline.Main` and `vdisk.cmdline.Main`.** Each has its own options class, command table and handlers,
moved from `cmdline.Main`. The NFS server constants go with AmoebaFS; `tcmuEventLoop` and `formatDiskInfo` go with
vdisk. They may use `cmdline`'s toolkit, `client` and `common`, but not `cmdline.Main`, `server` or each other.

## Launcher

`amoebafs` and `vdisk` are checked-in relative symlinks to the `aspen` script at the repository root. The script picks
the main class by name while it walks its symlink chain. The first name in the chain that is `amoebafs` or `vdisk`
wins, so a link of any name to `vdisk` still runs `vdisk`. Anything else runs `aspen`. The launcher's own messages use
the chosen program's name. The classpath cache stays shared.

## Other files

- Docs: `README.md`, `UsageGuide.md`, `docs/vdisk-tcmu-setup.md`, `docs/host-threading-measurement.md`, and
  `vdisk/CLAUDE.md` and `vdisk/DESIGN.md`. Dated specs and plans are history and stay as they are.
- `scripts/vdisk-e2e/*`: use the `vdisk` launcher, including wherever a script finds the server by its command line.
- Comments and messages in the source and D-Bus policy that name an old command.
- The untracked scripts in `local/` that use a moved command.
- `Todo.txt`: remove the item.

## Testing

- The help and parser checks in `MainSuite` (unique names, help names its own command, `--bootstrap-host` everywhere
  it applies) run against all three command tables.
- The AmoebaFS and vdisk tests in `MainSuite` move to a suite beside each new `Main`.
- A test checks that `aspen` no longer accepts the moved commands.
- A test checks the import rules above by scanning the sources, since one sbt project can't enforce them.
- The launcher is checked by running `--help` directly, through each symlink, and through a differently named link to
  each, from another directory.
- The full suite passes. The `vdisk-e2e` scripts need root and a running system, so they get a syntax check only,
  unless you run them.

## Left to the builder

File and type names within the toolkit, and the order of the refactoring steps.

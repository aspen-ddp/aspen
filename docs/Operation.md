# Operating Aspen Deployments

This guide explains how to set up an Aspen system, grow it, and keep it healthy.

There are a lot of concepts to cover, and meeting them all at once can be a little overwhelming. None of them is
particularly complex on its own, though, and they fit together in a simple way. Start with
[The Big Picture](#the-big-picture), which introduces each part of the system in a few sentences. Don't worry about
remembering it all. The rest of the guide takes the parts one at a time. Each section starts with what the part is and
how it fits in, and then goes into the details, which you can skip until you need them.

Everything is managed with one command line program, `aspen`. Like Git, it has a subcommand for each operation, such as
`aspen list-hosts`. This guide covers the important ones. `aspen <command> --help` describes any of them in detail.

## The Big Picture

Aspen stores data on many drives in many machines, and presents them to applications as one system. This is how the
main parts fit together, with the names used as examples in this guide:

```
 Your application
        │  asks for new objects from
        ▼
 Allocation group     app-files
        │  picks a pool for each new object
        ▼
 Storage pools        file-content-1, file-content-2, ...      ◄── all created from one
        │  are made of DataStores, which are placed on             pool group, file-content
        ▼
 Device set           hdd
        │  is a named group of
        ▼
 Storage devices      one drive each
        │  are attached to
        ▼
 Hosts                the Aspen server processes
```

The physical parts are at the bottom: machines and drives. The parts above them decide how the data is protected and
where it goes. We'll start at the bottom and work upwards.

### Hosts and storage devices: the hardware

A **host** is an Aspen server process, normally one per machine. A **storage device** is one drive that belongs to a
host. Together, they provide the system's storage and do its work. To make the system larger, you add more of them.

More: [Running a Host](#running-a-host), [Adding a Host](#adding-a-host),
[Adding a Storage Device](#adding-a-storage-device)

### Device sets: which drives to use

A **storage device set** is a named group of drives, such as `ssd` or `hdd`. Drives differ in speed, size and location,
and sets are how you tell Aspen which ones to use for what. Data is assigned to a set rather than to individual drives.
Aspen keeps the drives in a set evenly filled, so a drive you add to a set gradually takes its share of the data.

More: [Storage Device Sets](#storage-device-sets)

### Storage pools: where data is stored

Everything stored in Aspen is an **object**, a piece of data of up to 8 MiB. Applications build larger things, such as
files and databases, out of many objects. A **storage pool** is where objects are kept, and it protects them against
failures.

A pool is divided into a fixed number of **DataStores**. Each holds its own copy or piece of every object in the pool.
Aspen puts each one on a different drive, and on a different host, where it can. If a drive is lost, the pool's other
DataStores still have what is needed, and Aspen can rebuild the missing one from them. DataStores aren't tied to a
drive. Aspen can move them while the system is running, which is what makes it possible to add and replace hardware.

**You will have many pools, not one.** DataStores are easiest to move and to spread evenly if they are small compared
to the drives, so you add more pools as your data grows instead of making one pool larger.

More: [Storage Pools and Pool Groups](#storage-pools-and-pool-groups)

### IDAs: how data is protected

Each pool has an **IDA** (Information Dispersal Algorithm), which decides how an object is spread over the pool's
DataStores. There are two basic choices:

* **Replication** keeps a full copy of the object in every DataStore. It is simple and fast but takes the most space.
* **Erasure coding** (Reed-Solomon) splits the object into pieces and adds some extra ones, so that it can be rebuilt
  when some pieces are missing. It takes much less space.

An IDA comes with three numbers. For erasure coding with a width of 16, a read threshold of 10 and a write threshold of
12:

* **Width, 16:** the pool has 16 DataStores, and each object is stored as 16 pieces.
* **Read threshold, 10:** any 10 pieces are enough to read the object. It takes 16/10 = 1.6 times its size on disk.
* **Write threshold, 12:** a write succeeds once 12 DataStores have accepted it, so writes continue with four offline.

More: the [IDA guide](IDA.md)

### Pool groups: settings for pools

A **pool group** is a template for pools. It holds the IDA, the device set and all other settings. Since you'll be adding
pools for as long as the system grows, you choose the settings once, and then create each pool with a command that needs
only the name of the pool group. Later changes, such as moving to new drives, are also made to the whole pool group at
once.

More: [Creating a Pool Group](#creating-a-pool-group), [Creating Pools](#creating-pools)

### Allocation groups: where new objects go

An **allocation group** is a named group of pools that an application puts its new objects in. Aspen picks one of the
pools for each object and favors the emptier ones. The application knows only the name of the allocation group, so you
can add pools without changing or restarting it.

Pool groups and allocation groups sound alike, but they answer different questions. The pool group is for you, the
operator: *how are these pools set up?* The allocation group is for the application: *where do I put this new object?*
You connect the two by assigning a pool group to an allocation group, and all of its pools then become available there.

More: [Allocation Groups](#allocation-groups)

### Aspen's own pools: how the system keeps track of itself

Aspen stores its own records in pools too. Two are created along with the system:

* The **bootstrap pool**, `aspen-bootstrap`, describes the system itself: its hosts, devices, pools and so on.
* The first **metadata pool**, `aspen-metadata-1`, keeps track of what is in the other pools. Aspen needs this to repair
  and rebuild them.

You rarely have to deal with them, but everything else depends on them, and both start out on a single drive. **Spread
them over more drives and hosts early on**, by adding devices to the device set named `bootstrap`.

More: [Metadata Pools](#metadata-pools)

### The client config: how programs connect

The **client config**, `aspen-client-config.yaml`, is a small file that lets a program connect to the system. It says
where to find some of the hosts, and holds the key that grants access. The `aspen` command needs it, and so does every
application. Keep it as safe as a password.

More: [The Client Config and the Bootstrap Config](#the-client-config-and-the-bootstrap-config)

### Following an object through the system

To see the parts working together, suppose an application stores a piece of a file, using the names in the diagram and
the 16/10/12 erasure coding from above:

1. The application asks the allocation group `app-files` for a new object. Aspen picks one of its pools, say
   `file-content-2`.
2. The object is encoded as 16 pieces, and each one is sent to the host that currently has the DataStore it belongs to.
3. Once 12 of the DataStores have accepted their piece, the object is safely stored. If some were offline, Aspen gives
   them their pieces in the background after they return.
4. The application gets a pointer to the object, which says which pool it is in. To read it later, the application
   follows the pointer straight to the pool and needs any 10 of the pieces. The allocation group is no longer involved.

### Setting up and growing a system

Setting up a system follows the same path. You [bootstrap](#bootstrapping-an-aspen-system) it on one host, add hosts and
drives, and then create a device set, an allocation group, a pool group and its first pool. After that, most changes take
one or two commands:

| When | Do this |
|---|---|
| The pools are filling up | [Create another pool](#creating-pools) in the pool group |
| The drives are filling up | [Add drives](#adding-a-storage-device) to the device set, and [hosts](#adding-a-host) to hold them if needed |
| You want to move to new hardware or another site | [Move the pool group](#moving-a-pool-group-to-other-devices) to another device set |
| A host goes down | Restart it. It catches up on its own |
| A drive is dead | [Declare it failed](#failed-and-hung-devices). Aspen rebuilds its data on other drives |

That is the whole system in outline. The rest of this guide fills in the details.

## Bootstrapping an Aspen System

Bootstrapping creates a new Aspen system. You do it once, on one machine, and the result is a small but complete system
with a single host. Everything else is added to it later, while it is running.

It is done with the `bootstrap` command. The most important choice is the IDA of the `aspen-bootstrap` pool, which will
contain the metadata needed to bring up the system:

```shell
aspen bootstrap [options] <host-directory> <hostname> <address> <ida-type> <read-threshold> <write-threshold> <width>
```

Aspen deployments always start with three things:
1. A single host, named by the `<hostname>` argument
2. A single storage device identified by a random UUID
3. A single storage device set named `bootstrap`

`<host-directory>` and `<hostname>` work exactly as they do for `add-host`. The host directory is
the new host's root directory. It is created if it does not exist, and an existing one must not
already hold an `aspen-host-config.yaml`. The host name can be anything and does not have to match
the directory name. The examples in this guide use `bootstrap-host`. Once `bootstrap` finishes,
this host is no different from any other, so on a machine that will stay in the system
long-term, choose the name you would give it with `add-host`.

The storage device is created inside the host directory. All the DataStore instances backing the
`aspen-bootstrap` pool are initially stored on the single storage device. So are those of a second
pool with the same IDA, `aspen-metadata-1`, which keeps track of the content of the
pools you create later (see [Metadata Pools](#metadata-pools)). This is the basis from
which the deployment will grow. To expand the system, add new hosts and new storage devices.

The `<address>` argument is needed to facilitate the expansion of the system. It is combined with the host's
`http-port` (default 4751, `--http-port`) to form the first entry in the client config's list of bootstrap hosts. The
`<ida-type> <read-threshold> <write-threshold> <width>` arguments define the IDA of the bootstrap storage pool. More
information on this can be found below in [Storage Pools and Pool Groups](#storage-pools-and-pool-groups). A good
general-purpose choice would be a read-threshold of 10, a write-threshold of 12, and a width of 16.

To add a new host, copy `aspen-client-config.yaml` (see below) to the
machine to be added and invoke the `aspen add-host` command. The CLI fetches the current bootstrap
config from one of the hosts listed in the client config and connects to the running Aspen system.
Nothing needs to be running on the new machine yet. It'll then create the metadata for the new host
inside the Aspen system and set up the local directories and files to support the new host.

Once a new host is added, `aspen create-storage-device` can be used to add storage devices.
When a device is created, the storage device set it belongs to must be specified. Adding
devices to the `bootstrap` device set allows the DataStores backing the `aspen-bootstrap`
pool to be spread across additional devices. The rebalancing algorithm will try to
ensure that at most one DataStore per pool is stored on a single storage device or host
machine. It will only double-up on devices and hosts if insufficient devices or hosts are
available.

Systems bootstrapped by earlier versions are not supported: a fresh bootstrap is required.

## The Client Config and the Bootstrap Config

These two files let programs find and connect to the system. The **client config** is the one you work with: a small
file that you copy to each machine that uses Aspen. The **bootstrap config** says where the DataStores of the
`aspen-bootstrap` pool currently are, which is where a client starts reading. Aspen maintains it, and clients fetch it
from a host by themselves, so you normally never touch it.

Every client command (everything except `bootstrap` and `host`, including those of applications such as `amoebafs` and
`amoebadisk`) starts from an `aspen-client-config.yaml` file. `bootstrap` writes it with owner-only (0600) permissions to the
current working directory, to the file named by `--output-client-config <file>`, or, given
`--system <name>`, to the named system's file (see "Selecting a system" below). Before creating
anything, it checks that the file's directory exists and is writable and that the file does not
already exist. It contains:

- `aspen-system-id`: the system the client belongs to
- `certificate` and `private-key`: the client's TLS identity. The QUIC network plugin (see
  Networking below) presents them on every connection.
- `bootstrap-hosts`: a list of `address:port` entries for hosts to fetch the bootstrap config from.
  Initially this is only the bootstrap host.

Because it holds a private key, the client config must be treated as a secret: anyone who obtains
it can act as the CLI. To use Aspen from another machine, copy the same file there. All clients
currently share this one identity; minting per-client certificates is future work. The certificate's
UUID identifies the client to network plugins that use TLS; it is not the client id. Each CLI
process, including `amoebafs`, connects under its own randomly generated client id.

A client tries the cached hosts in order. `--bootstrap-host <host[:port]>` (default port 4751)
puts one more host at the front of the list, which is useful when every cached host is gone. If no
host answers, the command fails with "No cached hosts could be reached" and lists each attempt. A
config fetched from a different `aspen-system-id` is a hard error. When the fetched set of hosts
differs from the cache, the client config is rewritten if it is writable; otherwise a warning is
printed to stderr. Long-running `amoebafs serve` and `amoebadisk serve` processes update the cache
whenever they refresh.

The `aspen-bootstrap-config.yaml` file is **not** static. Each host maintains a writeable copy in
its root host directory and updates it as the DataStores backing the `aspen-bootstrap` pool are
migrated throughout the system. Every host serves the current copy over plain HTTP on its
`http-port` (default 4751, `--http-port`): `GET /bootstrap` returns the Radicle copy, falling back
to the host's on-disk copy if the Radicle cannot be read within two seconds, and responds 503 if
both fail. (The Radicle is the object at the root of all system metadata.) A host that has just started
holds the request until its stores are loaded and take part in new transactions, usually two to three
seconds, and responds 503 if that takes longer than three seconds; a command then tries the next host,
or fails and can be run again. After 60 seconds it answers regardless. This endpoint is
unauthenticated, which is an accepted risk for now.

### Selecting a system

One machine can administer several Aspen systems, each with its own client config. This section explains how a command
decides which one to use. If you have only one system, run your commands from the directory that holds its client config,
and you can skip the rest.

A client command uses the first of these that applies:

1. `--config <file>` (or `-c <file>`), or `--system <name>`. Passing both is a usage error.
2. The `ASPEN_CLIENT_CONFIG=<file>` or `ASPEN_SYSTEM=<name>` environment variable. Setting both is
   an error.
3. `aspen-client-config.yaml` in the current directory, or in the nearest parent directory that
   holds one. A file found this way must be owned by the user running the command (under `sudo`, by
   the user who ran `sudo`), so that a config left in a shared directory such as `/tmp` cannot
   redirect another user's commands. `sudo` drops the environment variables by default.

A system name refers to `$XDG_CONFIG_HOME/aspen/systems/<name>.yaml` (by default
`~/.config/aspen/systems/<name>.yaml`). `aspen bootstrap --system <name>` writes the client config
there, and a config obtained another way can simply be copied there. When the config was not named on
the command line, the command prints the file it is using and why to stderr.

There is deliberately no persistent "current system" setting. One that outlives the shell it was set
in makes it too easy to run a command meant for a test system against production. The environment
variables last only as long as the shell, and the directory search depends on where you are.

The same rules apply to the client commands of applications built on Aspen, such as `amoebafs` and
`amoebadisk`.

## Networking

Hosts and clients talk to each other over encrypted connections, and each side proves its identity with a certificate.
Aspen creates and manages the certificates. Your part is to make sure the machines can reach each other, and that their
clocks are synchronized.

Hosts and clients communicate with Netty QUIC over UDP on each host's `data-port`. Every connection
is mutual TLS against the Aspen CA: hosts present the certificate in their host config, clients the
one in the client config.

Bootstrapping creates the Aspen certificate authority (CA). Each host's config file
(`aspen-host-config.yaml`) contains that host's TLS certificate and private key, signed by the CA.
The bootstrap yaml holds only the CA certificate. The client key is not stored in the bootstrap
yaml, in the host directories, or in the Radicle.

**Synchronize the clocks of every machine** that runs a host or a client, using NTP or similar. Aspen
bounds the lifetime of each transaction to 20 seconds by comparing the start time chosen by the client with
the clocks of the hosts. Hosts ignore a transaction that starts more than 2 seconds in their future until their
clocks catch up, and refuse one that appears to be more than 20 seconds old. A machine whose clock is off by more
than a second or two therefore sees slow or failing transactions. See "The Transaction Horizon" in
[Architecture](Architecture.md#the-transaction-horizon).

Operations do not fail when hosts are unreachable. By default, reads wait for as long as it takes, so a command or
application that appears to be stuck is usually waiting for a pool that has too few DataStores online.

## Operation

A newly bootstrapped system has one host, one device and only the pools Aspen needs for itself. This section walks
through the everyday tasks of growing it into one that can store your data: running hosts, adding hosts and storage
devices, organizing devices into sets, and creating the allocation groups and pools your application stores its data
in. The examples build a small system step by step. They assume the client config written by `bootstrap` has been
copied to `~/aspen/aspen-client-config.yaml` on every machine you run commands from, and that commands are run from
`~/aspen`, where client commands find it on their own (see "Selecting a system" above).

Most commands print the UUID of whatever they create. Names are usually more convenient, and most
commands accept either. The `list-*` and `show-*` commands are useful for checking your work as you go:

```shell
aspen list-hosts 
aspen show-host bootstrap-host
aspen list-devices bootstrap-host
aspen list-device-sets 
aspen list-pool-groups 
aspen list-pools 
aspen list-allocation-groups 
```

### Running a Host

A host is a long-running server process that serves the DataStores on the storage devices it owns. A system is made up of
its hosts: clients send their reads and writes to them, and they do all of the background work, such as repairs.

Start a host by pointing `aspen host` at its host directory:

```shell
aspen host /srv/aspen/bootstrap-host
```

The host runs in the foreground until the process is killed. Run it under whatever supervises your
long-running services (systemd, a container runtime, etc.) and have that restart it if it exits.
It logs to the terminal and to `logs/host.log` in the host directory.

Aspen is deliberately "crash-only": there is no clean shutdown. Stopping a host means killing the
process, and restarting it is the normal recovery path. Nothing is lost by doing so, because every
committed transaction is already on disk. While the host is down, its DataStores are merely offline. Once it
returns, Aspen finds the updates they missed and repairs them in the background. No data is moved or rebuilt
because of an offline host, no matter how long it is gone.

The defaults should suit most hosts, but a few options are available for tuning:

| Option | Default | Meaning |
|---|---|---|
| `--store-threads <n>` | A quarter of the CPUs, at most 4 | Threads that process transactions and reads. The host's DataStores are spread over them |
| `--device-io-threads <n>` | 4 | Threads each storage device gets for its reads and writes |
| `--device-read-bound <n>` | 4096 | Reads that may be outstanding on a device before it ignores new ones. Clients then use the pool's other DataStores |
| `--device-probe-interval <seconds>` | 90 | Time between health probes of a device |
| `--device-hang-threshold <seconds>` | 120 | How long a probe may go unanswered before the device is reported as Hung |

#### Hosts and your application's code

Most of the work an application does happens in the application itself, but some of it can run inside the hosts. If yours
makes use of that, the hosts need its code. Otherwise, you can skip this section.

If your application defines its own FinalizationActions, DurableTasks, or DurableServices, every host
needs that code too. The hosts are the ones that run it:

* **FinalizationActions** run on the hosts that store the objects a transaction changed.
* **DurableTasks** are handed to a randomly chosen host to run.
* **DurableServices** run on whichever host claims them (only hosts that have their code do), and move to
  another host if that one goes away.

Because any host may be asked to run any of these, **every host in the system must load the same
application jars**. A host that is missing them cannot run your types.

Package your types as described in "Loading Your Types into Hosts" in the
[Usage Guide](UsageGuide.md). Then place the jars in a version directory under each host directory and
start the host with `--load-jars`:

```
/srv/aspen/bootstrap-host/jars/
    1.0.0/myapp-assembly-1.0.0.jar
    latest -> 1.0.0
```

```shell
aspen host /srv/aspen/bootstrap-host --load-jars=latest
```

Using a `latest` symlink keeps the startup command the same across releases. To roll out a new
version of your application:

1. Copy the new jars to `jars/<new-version>/` on every host.
2. Repoint the symlink on each host: `ln -sfn 1.1.0 /srv/aspen/bootstrap-host/jars/latest`
3. Restart the hosts. Jars are only read at startup.

If a jar cannot be loaded, the host refuses to start and prints the reason. Typical reasons are a
missing dependency, a missing `META-INF/services` registration, or two types sharing a UUID.

### Adding a Host

Adding a host makes another machine part of the system. It gives you a place to attach more drives, and lets Aspen spread
each pool over more machines, so that losing one of them matters less.

To add a machine to the system, copy the client config to it and run `add-host` **on the new machine**.
It registers the host in the system and sets up its host directory locally:

```shell
aspen add-host /srv/aspen/host-b host-b 10.0.0.12
```

The arguments are:

* `<host-directory>`: where the new host's files will live. It is created if it does not exist.
* `<hostname>`: a unique name for the host.
* `<address>`: the IP address or DNS name other hosts and clients use to reach this machine.
  It must be reachable from the other machines. `127.0.0.1` only works if everything runs on one machine.

The host listens on three ports, which default to 4750 (data), 4751 (HTTP bootstrap endpoint), and 4752
(store transfers). Use `--data-port`, `--http-port`, and `--store-transfer-port` to change them, for
example when running several hosts on one machine for testing:

```shell
aspen add-host /srv/aspen/host-c host-c 10.0.0.12 \
    --data-port 5750 --http-port 5751 --store-transfer-port 5752
```

Then start it:

```shell
aspen host /srv/aspen/host-b --load-jars=latest
```

The host directory holds the host's TLS private key in `aspen-host-config.yaml`, so keep it readable
only by the account that runs the host.

Note that a new host will have no storage devices when it first starts. Instructions on how to add
them may be found below.

### Storage Device Sets

A storage device set is a named group of storage devices. Sets let you decide where each storage pool
keeps its data. A pool is placed on a set and spreads its DataStores across that set's devices.

Sets are usually organized by the kind of storage, by location, or by both. For example:

* `ssd`: the fast NVMe drives, for the upper tiers of B-trees and other hot data
* `hdd`: the large, slow drives, for bulk data

Sets have a **level**:

* **Level 0** sets contain storage devices directly. Every device belongs to exactly one level-0 set.
  Level-0 sets are also where automatic rebalancing happens: Aspen moves DataStores between the devices
  in a level-0 set to keep their usage even.
* **Level 1 and above** contain other sets of a lower level. A pool placed on a higher-level set spreads
  its DataStores across all the sets inside it. For example, a level-1 set `us-hdd` that contains
  `sacramento-hdd`, `austin-hdd`, and `boston-hdd` lets one pool keep a copy of its data at each site.

`bootstrap` creates one level-0 set named `bootstrap`, which holds the bootstrap device. Create a set
with `create-device-set <name> <level> [parent-set-name]`:

```shell
# Two level-0 sets for devices
aspen create-device-set ssd 0
aspen create-device-set hdd 0

# A level-1 set, then level-0 sets created directly inside it
aspen create-device-set us-hdd 1
aspen create-device-set sacramento-hdd 0 us-hdd
aspen create-device-set austin-hdd 0 us-hdd
```

A parent set must have a higher level than the sets placed inside it. Create the sets before the devices
that go into them. A device that is in the wrong set can be moved later with `move-device-to-set`.

### Adding a Storage Device

A storage device is one physical drive (or volume) owned by a host. It is where DataStores, and so all data, are
physically kept. Each one belongs to a device set, which decides which pools may use it.

Aspen treats each device as a single
unit that either works or has failed entirely, so give it a whole drive rather than a folder shared with
other things.

Each device is a directory directly inside the host directory's `storage-devices/` folder. Normally that
directory is the drive's mount point. Prepare it first, then register it **on the host's machine** with
`create-storage-device <host-directory> <device-name> <set-name>`:

```shell
# Mount the drive where Aspen expects to find it
sudo mkdir -p /srv/aspen/host-b/storage-devices/nvme0
sudo mount /dev/nvme0n1 /srv/aspen/host-b/storage-devices/nvme0
sudo chown aspen: /srv/aspen/host-b/storage-devices/nvme0

# Register it as a member of the "ssd" set
aspen create-storage-device /srv/aspen/host-b nvme0 ssd
```

The directory must already exist and must not already belong to a device. The set must be a level-0 set.
A running host picks up the new device right away, and in any case within about 10 seconds, without a
restart. A host loads only the devices it owns: a device directory recording another host as its owner
is logged once and left alone, never claimed. Each device is identified by a UUID, which the command
prints and `list-devices` shows.

A new device starts out empty. Rebalancing fills it over time: it runs automatically every 8 hours by
default, and new pools created on the set will also place stores on it. To spread existing data onto
the new devices right away, rebalance the set. The command takes the set's UUID, which
`list-device-sets` shows:

```shell
aspen list-device-sets 
aspen rebalance 4b0c1d8e-5f8a-4d44-9a43-1f7e2c3b9d10
```

Adding devices to the `bootstrap` set lets the DataStores of the `aspen-bootstrap` pool, which holds the
system's own metadata, spread out across machines. Do this early, so the system's metadata does not
depend on the single bootstrap device. The same goes for the initial metadata pool, which is placed on
the `bootstrap` set too.

Aspen reserves some space on each device for logs. The largest is the Crash Recovery Log, which holds the
transactions in progress. It starts at about 0.2% of the device's capacity (at least 256 MiB) and may grow to about 1%
(at least 1.25 GiB) under heavy load. Its settings, and those of the journal shared by the device's `fsif` stores, can be
changed in the `aspen-storage-device-config.yaml` file in the device's directory. The sizes apply only when the logs
are created, which a running host does as soon as it finds the device. To change them, register the device while its
host is stopped and edit the file before starting the host again.

### Storage Pools and Pool Groups

A storage pool is where objects are actually stored. It is made up of DataStores on different drives, which together
protect each object against failures. A pool group holds the settings that a number of pools have in common, and is what
you create pools from.

A pool's DataStores should be small compared to the devices that hold
them, so a system needs many pools, and more of them as it grows. Pools that hold the same kind of data
should all have the same settings.

The pool group takes care of that. You enter the settings once, when you create the pool group, and then create
pools in it with a command that needs nothing but its name. A pool group also records what its pools are for, which
allocation groups they belong to, and which devices they are on. Every pool belongs to exactly one pool group, and
stays in it for good.

The usual order for setting up storage for an application is:

1. Create a storage device set and add devices to it, as described above.
2. Create an [allocation group](#allocation-groups), which is what the application allocates its objects from.
3. [Create a pool group](#creating-a-pool-group) on the device set, assigned to the allocation group.
4. [Create the first pool](#creating-pools) in it.

When more room is needed, months later perhaps, only step 4 is repeated.

A pool group decides the following for all of its pools:

* **An IDA**, which decides how each object is protected against data loss:
  * `replication`: every DataStore holds a full copy of each object. Simple and fast, but uses the most space.
  * `reed-solomon`: erasure coding. Each object is split into pieces plus parity, so it survives lost
    stores while using much less space than replication.
  * `random-access-reed-solomon`: erasure coding laid out so that objects can be appended to, read in
    ranges, and partially rewritten efficiently. Good for large, growing data such as file contents.
* **A width**: the number of DataStores in the pool. The pool spreads its DataStores across the
  devices of its set, one per device where possible.
* **A read threshold**: how many DataStores must be read to obtain an object. For erasure coding, this is the
  number of pieces each object is split into. It must be a majority of the width. An object that is held by
  fewer DataStores than this is lost. For replication it is always a majority of the width, since that many must
  agree on which copy is current. The argument is ignored but still required, and it may not exceed the
  write threshold.
* **A write threshold**: how many DataStores must accept a write for it to succeed. It must be at least
  the read threshold, and for replication at least a majority of the width. The gap between the write
  threshold and the width is how many DataStores can be unavailable while writes keep working. The gap
  between the read threshold and the write threshold is how many more can be lost for good without losing
  the most recent writes.
* **A storage device set**: where the pools' DataStores live.
* **A backend**: how the DataStores keep the objects on disk. `rocksdb` is the default and suits most pools.
  `fsif` is meant for large numbers of similarly sized data objects. See [FSIF Pools](#fsif-pools).

Choosing the right IDA requires a good understanding of the [IDAs](IDA.md) and the
application's design. The chosen IDA doesn't have to be ideally matched to the initial runtime
environment. Everything will work just fine on the bootstrap host with a single storage device.
If in doubt, a good general-purpose IDA is ReedSolomon with a read-threshold of 10, a write-threshold 
of 12, and a width of 16.

Note that the IDA choice needs to be guided by a blend of application design choices and operational
environment considerations. Just because the chosen IDA provides random-access-reed-solomon, an
application won't automatically be able to take advantage of the random-access capabilities of the
pool unless it is designed to do so. And, conversely, using a random-access-reed-solomon IDA for
pools that will host large numbers of small objects, and KeyValue objects in particular, will almost
always be a mistake. Make sure to read the [IDA guide](IDA.md) to understand the tradeoffs involved.

Whatever the settings, no object may exceed 8 MiB, and no transaction may send more than 32 MiB to a single DataStore.
Clients reject transactions over either cap when building them (see "Object Size Limits" in the
[Usage Guide](UsageGuide.md)). Both caps come from the current implementation and could be raised in the future;
they are not limits of the system's design.

### Allocation Groups

An allocation group is a named group of pools that an application allocates its new objects from. It stands between the
application and the pools, so that you can add pools without the application having to know.

An application can also allocate new objects directly from a pool, but pools fill up and a single pool limits
how far the data can spread. With an allocation group, Aspen picks a pool inside the group for each new object. Emptier pools get proportionally
more of the new objects. This gives you room to grow: when the group is getting full,
[create another pool](#creating-pools). The application keeps allocating from the same group name and never
needs to know.

Like device sets, groups have a **level**:

* **Level 0** groups contain storage pools. The pools join by way of their pool group, which is assigned to the
  allocation group.
* **Level 1 and above** contain other groups of a lower level. For example, a level-1 group could combine
  a level-0 group of pools in each data center.

A group is normally created with an IDA, and only pools and groups with exactly that IDA (the same type,
width, and thresholds) may join it. This stops a pool with weaker protection from being added by
mistake. The command is `create-allocation-group <name> <level> <ida-type> <width> <read-threshold>
<write-threshold>`, with the IDA arguments in the same order as `create-pool-group`:

```shell
# A group for the erasure-coded index pools
aspen create-allocation-group app-index 0 reed-solomon 16 10 12
```

Options:

* `--allow-any-ida` creates a group that accepts members with any IDA. The IDA arguments are left out:

  ```shell
  aspen create-allocation-group scratch 0 --allow-any-ida
  ```

* `--max-slice-size <bytes>` gives the group an object size limit. Members with no limit, or with a limit
  at least this large, may join, so every member can hold any object the group accepts. A group without a
  limit accepts only members without one. It requires an IDA, so it cannot be combined with
  `--allow-any-ida`. Groups for `fsif` pools need it, as those pools always have a limit:

  ```shell
  aspen create-allocation-group app-files 0 random-access-reed-solomon 16 10 12 \
      --max-slice-size 524288
  ```

* `--metadata` creates a metadata group (see [Metadata Pools](#metadata-pools)).
* `--cell-size <bytes>` is used with `random-access-reed-solomon`, as for `create-pool-group`.

The group's IDA, policy, and size limit are fixed when it is created.

Groups are nested with `add-group-to-group <source-group> <destination-group>`. The destination must have a higher
level than the source:

```shell
aspen create-allocation-group app-index-global 1 reed-solomon 16 10 12
aspen add-group-to-group app-index app-index-global
```

Applications allocate from a group by looking up its id and asking the client for its allocator:

```scala
for
  groupId   <- client.getAllocationGroupId("app-index")
  allocator <- client.getAllocator(GroupObjectAllocatorId(groupId))
yield allocator
```

### Creating a Pool Group

Creating a pool group is where you make the decisions described in
[Storage Pools and Pool Groups](#storage-pools-and-pool-groups): how the data is protected, which devices it is kept on,
and which allocation group it is for. It doesn't create any pools yet.

The command is `create-pool-group <name> <ida-type> <width> <read-threshold> <write-threshold> <device-set>
[maximum-store-size]`. Here `app-index` is the allocation group created above:

```shell
# Erasure coded across 16 SSDs: any 10 pieces rebuild an object, writes need 12
aspen create-pool-group index-content reed-solomon 16 10 12 ssd \
    --purpose "Search index of the app" --allocation-group app-index

# Five full copies on the HDD set: writes need 4, so a new object survives the loss of one of those
aspen create-pool-group app-settings replication 5 3 4 hdd \
    --purpose "Settings and user accounts"

# Appendable, range-readable bulk data, with a soft 100 GiB per-store size limit
aspen create-pool-group app-bulk random-access-reed-solomon 16 10 12 hdd 107374182400 \
    --purpose "Uploaded videos"
```

Options:

* `--purpose <text>` says what the pools are for. It is required, so that whoever runs the system later can tell. Change
  it with `set-pool-group-purpose <pool-group> <text>`.
* `--allocation-group <name>` assigns the pool group to an allocation group. It may be repeated, and can also be done
  later (see [Assigning a Pool Group](#assigning-a-pool-group-to-an-allocation-group)).
* `--max-slice-size <bytes>` caps how much of any one object a single DataStore holds, which in turn
  caps the object size the pools accept (see "Object Size Limits" in the [Usage Guide](UsageGuide.md)).
* `--cell-size <bytes>` sets the row cell size for `random-access-reed-solomon` (default 16).
* `--metadata` makes the pools metadata pools, and `--metadata-group <group-name>` chooses the metadata group that keeps
  track of ordinary pools' content. See [Metadata Pools](#metadata-pools).
* `--backend`, `--max-object-size`, `--segment-count` and `--allocation-bitmaps` select and size the backend. See
  [FSIF Pools](#fsif-pools).

**The settings are fixed when the pool group is created.** Only its purpose, its allocation groups and its device set
can be changed afterwards. To use other settings, see [Using Different Settings](#using-different-settings). A pool
group can't be renamed or deleted.

`bootstrap` creates two pool groups for the pools it creates: `aspen-bootstrap`, which can never have a second pool,
and `aspen-metadata`.

### Creating Pools

Creating a pool adds room for more objects. All of the decisions were made when its pool group was created, so this is a
short command, and the one you'll use most often as your data grows.

A new pool group has no pools. Create the first one, and every later one, with `create-pool <pool-group>`:

```shell
aspen create-pool index-content
```

The command prints the new pool's name and UUID. Pools are named after their pool group and numbered in order:
`index-content-1`, `index-content-2` and so on. A new pool has the pool group's settings, is placed on its device set,
and belongs to all of its allocation groups from the start.

The pool's DataStores are created by the hosts shortly after the command returns, but allocations may already choose
the pool. One that does waits: a missing DataStore doesn't answer, and the client repeats its request for about 20
seconds. It succeeds if enough DataStores to meet the write threshold are created in that time. Otherwise it fails
with an unknown outcome, and applications that retry such transactions try again. Therefore check a new pool after
creating it: `show-pool <pool>` lists the devices of its DataStores, and `show-device <device-uuid>` shows the state of
each DataStore on a device. The state is `Initializing` until the DataStore has been created, and then becomes `Active`.
If it stays at `Initializing`, check that the device's host is running. A running host that missed the request creates
the DataStore at its hourly check.

When the pools start filling up, run the same command again. New allocations start using the new pool within about 20
seconds, and favor it while it is emptier than the others.

A pool works best when its set has at least as many devices, on as many different hosts, as its width.
If there are fewer, some devices hold more than one of the pool's DataStores, so losing one device
costs the pool more than one DataStore. A set with no devices cannot hold a pool at all.

### FSIF Pools

FSIF is one of the two backends, the formats in which DataStores keep their objects on disk. The default, `rocksdb`, suits
most pools. Consider FSIF for large amounts of bulk data in objects of similar size.

An `fsif` DataStore is a flat file divided into fixed-size segments, each holding one object. It handles appends and
small writes into large objects efficiently, which makes it the backend of choice for virtual disks and the
content of files. It must be told how large the objects may be and how many of them each DataStore can hold:

```shell
# Objects of up to 5 MiB, at most 200,000 of them. Each DataStore uses up to about 100 GB
aspen create-pool-group file-content random-access-reed-solomon 16 10 12 hdd \
    --backend fsif --max-object-size 5242880 --segment-count 200000 \
    --purpose "Contents of user files" --allocation-group app-files
aspen create-pool file-content
```

Both values are fixed when the pool group is created. Every object occupies a whole segment however small it is, so
don't use these pools for objects of widely varying sizes. Key-value objects work but are inefficient. The file grows
as needed and shrinks again when objects are deleted. If the device runs out of space, the DataStore holds its writes
until space is available and continues to serve reads.

The segments in use are recorded in several bitmap objects in the pool's metadata group. Each allocation uses one of
them, chosen at random, and each deletion the one its object came from. Transactions that use the same one may wait
for each other or be retried. `--allocation-bitmaps <n>` sets their number, from 1 to 256 (default 25, and never more
than the segment count). It is also fixed when the pool group is created. A higher number helps when many clients
allocate and delete at once, but in a nearly full pool an allocation may have to read up to all of them, one after
another, to find a free segment.

The segment size is also an object size limit. An allocation group must therefore be created with a compatible
`--max-slice-size` before a pool group of `fsif` pools can be assigned to it (see
[Allocation Groups](#allocation-groups)).

### Assigning a Pool Group to an Allocation Group

Assigning connects the two kinds of group: it makes the pools of a pool group available to the applications that allocate
from an allocation group. Until then, no new objects reach the pools through that allocation group.

A pool group can be assigned to any number of allocation groups, when it is created or later:

```shell
aspen create-allocation-group video-uploads 0 random-access-reed-solomon 16 10 12
aspen assign-pool-group app-bulk video-uploads

# Undo the assignment
aspen unassign-pool-group app-bulk video-uploads
```

Assigning fails with a clear error, and changes nothing, if the pool group's IDA does not match the allocation group's
or its size limit is not compatible with the allocation group's.

Both commands return once the change is recorded. Pools created from then on follow it at once. Existing pools are
updated in the background, even if hosts restart in the meantime. That work normally starts at once. If the message that
announces it is lost, it starts within about two minutes.
`show-pool-group` shows how far it is.

**Unassigning only stops new allocations.** The objects already in the pools stay where they are and remain in use.
Clients cache the allocation group, so they may keep allocating from a pool for about 20 seconds after it was removed.

**Don't unassign the last pool group of an allocation group that is still in use.** Once its pools are removed there is
nothing left to allocate from, and every allocation from it fails until another pool group with at least one pool is
assigned. Assign the replacement first. This matters most for `aspen-default-storage-pool-metadata`: see
[Metadata Pools](#metadata-pools).

### Moving a Pool Group to Other Devices

A pool group isn't tied to the devices it started out on. You can move all of its pools to another device set, from old
hardware to new for example, while applications keep using them. You start the move with one command, and Aspen does the
rest in the background.

To move a pool group, create the set, add
devices to it, and move the pool group:

```shell
aspen create-device-set hdd-2026 0
aspen create-storage-device /srv/aspen/host-b disk7 hdd-2026    # And the other new devices
aspen move-pool-group-to-set file-content hdd-2026
```

This command also returns once the change is recorded. New pools are placed on the new set at once. The existing pools
are moved in the background, **one pool at a time**, and stay in use while they move.

**Moving is slow, even if the pools hold little data.** A DataStore is offline while it is copied, so Aspen moves only
a few of a pool's DataStores at once. The next ones start once those have arrived and caught up on the updates they
missed, which takes at least 30 seconds. With all DataStores online, the number that can move at once is the width minus
the write threshold, minus 2, but always at least one. A pool with a width of 16 and a write threshold of 12 therefore
moves two at a time and takes at least 4 minutes. Twenty such pools take well over an hour. Large DataStores, and busy
ones that have more to catch up on, take longer still.

`show-pool-group` shows the progress:

```
Pool Group: file-content
  Purpose:           Contents of user files
  IDA:               RandomAccessReedSolomon 16/10/12
  Backend:           fsif, 200000 segments
  Max Store Size:    unbounded
  Metadata Group:    aspen-default-storage-pool-metadata
  Device Set:        hdd-2026          1 of 3 pools moved
  Allocation Groups: app-files         3 of 3 pools added
  Pool Updates:      running
  Pools:
    file-content-1   hdd-2026
    file-content-2   hdd, moving to hdd-2026
    file-content-3   hdd, moving to hdd-2026
```

A pool is counted as moved only once all of its DataStores have moved. The pools still waiting for their turn also read
"moving to", although only one is moving. To see that one advance, run `show-pool <pool>`. It shows
`Migration: InProgress` for the pool that is moving, and its list of devices changes as the DataStores move. Don't
choose another set just because the count hasn't changed for a while.

`Pool Updates` tells whether Aspen is still working on bringing the pools into line with the pool group, for
allocation groups as well as for devices. It reads `running` from the moment a change is recorded until every pool has
followed, also while the work waits to start or can't make progress. `not running` is normal when all pools are up to
date. If it reads `not running` although some are not, nothing is working on them. The next change to the pool group's
allocation groups or device set starts the work again, for all of its pools.

If a pool can't move, it keeps trying and the pools after it wait. There are two common reasons:

* **The new devices are full.** Make room by adding devices to the set, or choose another set by running
  `move-pool-group-to-set` again. That is allowed at any time, and may also name the original set. Pools that have
  already moved then move again.
* **Some of the pool's DataStores are offline.** The pool may be unable to spare any more until they are back. Choosing
  another set doesn't help. The move continues on its own once the cause is dealt with:
  * **A host is down.** Bring it back.
  * **A device has failed or is hung.** Bringing hosts back doesn't help. If its data can't be recovered, declare it
    failed, and Aspen rebuilds its DataStores on other devices. See
    [Failed and Hung Devices](#failed-and-hung-devices).
  * **DataStores are being rebuilt.** `show-device` shows them as Rebuilding, on their new device. Wait until they are
    Active. A rebuild that starts during the move goes to the new set, which needs enough free space for it. One that
    was already running stays in the old set, and that DataStore moves afterwards.

### Using Different Settings

Most settings of a pool group can't be changed, but that doesn't lock you in. An allocation group can have several pool
groups, so new data can go to pools with new settings while the old data stays where it is.

To use other settings for new data, such as another backend or a larger segment count, create a second pool group and
assign it to the same allocation group. The application allocates from both and notices nothing:

```shell
aspen create-pool-group file-content-dense random-access-reed-solomon 16 10 12 hdd-2026 \
    --backend fsif --max-object-size 5242880 --segment-count 400000 \
    --purpose "Contents of user files, on devices of 20 TB and up" --allocation-group app-files
aspen create-pool file-content-dense
```

The allocation group accepts the second pool group only under its own rules: the IDA must be the same, unless the
allocation group was created with `--allow-any-ida`, and the size limit must be compatible. To change the IDA of an
application's data, it therefore has to allocate from another allocation group.

To stop filling the old pools, unassign the old pool group from the allocation group. Their objects stay where they are.

### Metadata Pools

Metadata pools are where Aspen keeps its own records about the content of all other pools. They are what makes it possible
to repair a DataStore that missed updates and to rebuild one that was lost. Applications don't use them directly.

Aspen records every object allocated from a pool, and every update that one of its DataStores missed, in trees that are
stored outside of the pool. They are kept in metadata pools, which hold nothing else. `bootstrap` creates one,
`aspen-metadata-1`, in the pool group `aspen-metadata`. That pool group is assigned to the allocation group
`aspen-default-storage-pool-metadata`. New pools keep their trees there unless their pool group was created with
`--metadata-group` naming another.

Nothing further is needed to get started. As the system grows, add more metadata pools. If the bootstrap IDA suits them,
one command is enough:

```shell
aspen create-pool aspen-metadata
```

Place metadata pools on fast devices, since every allocation in the system writes to them. `aspen-metadata` starts out
on the `bootstrap` set and can be moved like any other pool group. For metadata pools with other settings, create a
pool group with `--metadata`:

```shell
aspen create-pool-group fast-metadata replication 5 3 4 ssd --metadata \
    --purpose "Metadata pools on SSDs" --allocation-group aspen-default-storage-pool-metadata
aspen create-pool fast-metadata
```

`--metadata` can't be combined with `--metadata-group` or the `fsif` backend. Leave out `--max-slice-size` too, as
`aspen-default-storage-pool-metadata` has no size limit and accepts only pools without one. Separate metadata groups
may be created with `create-allocation-group --metadata`, for example to keep the metadata of a site's pools at that
site. Metadata pools can only join metadata groups and ordinary pools can only join ordinary groups.

**Never leave `aspen-default-storage-pool-metadata` without pools.** Unassigning `aspen-metadata` from it, when no other
pool group with pools is assigned, makes `create-pool` fail for every pool group that uses it, and the trees of existing
pools can't grow either. This lasts until another metadata pool group that has a pool is assigned. To replace
`aspen-metadata`, first assign the new pool group, create a pool in it, and wait until `show-pool-group` shows the pool
as added. The same applies to any other metadata group.

Protect metadata pools at least as well as the pools that depend on them. Without its metadata, a pool can't
record new allocations or rebuild a lost DataStore.

### Moving Data Between Devices

DataStores aren't tied to the device they were created on. Aspen moves them between devices while the system is running,
mostly by itself, to keep devices evenly filled. This section covers the ways in which DataStores move and how to control
them.

A DataStore is offline while it is being copied, so Aspen
only starts as many transfers at once as the pools involved can tolerate.

* **Rebalancing** evens out the usage of the devices in a level-0 set. It happens every 8 hours by default.
  `system-rebalance-period` displays the interval and changes it:

  ```shell
  aspen system-rebalance-period 
  aspen system-rebalance-period 2 days
  aspen system-rebalance-period disabled
  ```

* **Moving a pool group** moves all of its pools to another device set, from HDD to SSD for example. See
  [Moving a Pool Group to Other Devices](#moving-a-pool-group-to-other-devices).

* **Transferring a single DataStore** to a specific device is occasionally useful. The DataStore is named by the pool's UUID
  and the store's index within the pool. The command first waits, normally for about 30 seconds and at most for
  about 2 minutes, until the pool's other DataStores have been brought up to date. It refuses a transfer that would
  leave the pool with too few up-to-date, online DataStores. `--force` skips both the wait and the check:

  ```shell
  aspen transfer-store <pool-uuid>:<index> <device-uuid>
  ```

### Moving a Drive to Another Host

Sometimes it is easier to move the drive than the data on it, for example when a machine is being replaced or has died. You
can take a drive out of one host and put it in another, and Aspen carries on with the data that is on it.

Everything a storage device needs is stored on the device itself, including the transactions it was working on. A
drive can therefore be moved to another host. For a planned move, shut the device down first:

```shell
aspen shutdown-device <device-uuid>
aspen show-device <device-uuid>    # Wait for the status to read Shutdown
```

The command is refused if it would leave any pool unable to accept writes. Once the status reads Shutdown, move
the drive and mount it in the `storage-devices/` directory of the new host. That host finds it within about 10 seconds,
takes ownership of it, and brings its DataStores back into service. To return a shut-down device to service in its
original host, use `restart-device`.

If a host dies, its drives can be moved the same way without being shut down first. Never let two hosts have access to
the same drive at the same time.

### Failed and Hung Devices

Drives fail, and pools are designed for it: the other DataStores of each affected pool still have what is needed to
rebuild what was lost. Your part is to tell Aspen that a drive is gone for good. Aspen does the rest.

Aspen does not decide on its own that a drive is dead. When a drive has failed and its data cannot be recovered, declare
it failed:

```shell
aspen fail-storage-device <device-uuid>
```

Aspen then rebuilds each of its DataStores from the rest of its pool, on other devices in the pool's device set. The set needs
enough free space to hold them. **This cannot be undone**, and unlike `shutdown-device` it does not check whether the pools
can spare the device. Don't use it for a drive that could come back, such as one in a host that is down.
To use a drive again after it was declared failed, wipe it and register it as a new device.

`show-device` lists the state of each DataStore on a device. Those that are being rebuilt are shown as Rebuilding, on
their new device, and become Active when they are complete. A rebuild retries objects that it cannot read and
does not finish until it has them all. If some have been lost for good, because too many DataStores of the pool
failed, the rebuild has to be told to finish without them:

```shell
aspen accept-rebuild-loss <pool-uuid>:<index>
```

Only use this when the remaining DataStores of the pool cannot be brought back. Read the warning the command
prints, as older copies of the DataStore are deleted afterwards.

Some drives don't fail outright but stop responding. Each host regularly writes to a small file on each of its
devices. If the write gets stuck, the host logs a warning and the `Health` line of `show-device` changes from
`Healthy` to `Hung`. With the default settings, this takes up to about 4 minutes. The device's DataStores are effectively
offline, but the host's other devices are not affected. Aspen takes no further action. If the drive does not recover,
replace it and declare it failed.

### Log Messages to Watch For

Hosts deal with most problems by themselves, and most of what they log needs no action. The following messages in a
host's log are the exceptions and deserve an operator's attention:

| Message | Meaning |
|---|---|
| `FINALIZATION STALLED` | Transactions have committed but their FinalizationActions keep failing. Usually, a metadata pool is unavailable or the host is missing your application's jars |
| `UNDECIDABLE TRANSACTION` | A transaction's outcome can't be determined, and its objects remain locked, because too many of the DataStores involved were lost |
| `REBUILD OUT OF SPACE` | The device a DataStore is being rebuilt on is full |
| `REBUILD CO-LOCATED` | A DataStore is being rebuilt on a device that already holds another DataStore of its pool. Add devices to the set |
| `REBUILD ACCEPTED LOSS` | A rebuild finished without some objects after `accept-rebuild-loss` |

### The System Event Log

The system event log is a log of events that is stored in Aspen itself. Applications can record events in it and read them
back from anywhere. Aspen does not record any events of its own yet. To display the log:

```shell
# One day of entries
aspen event-log --since 2026-12-03T00:00:00Z --until 2026-12-04T00:00:00Z

# At most 20 entries of one type
aspen event-log --type <event-type-uuid> --limit 20
```

The command gives up after 60 seconds by default, which `--timeout <seconds>` changes. The log may be unreadable for a time
if a host goes down in the middle of writing to it. `event-log-observers` lists the observers registered with the log. How
to record events and write observers is described in the [Usage Guide](UsageGuide.md#system-event-log).

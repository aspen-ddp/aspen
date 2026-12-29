# Operating Aspen Deployments

This page will likely see a lot of updates in the future. Aspen is a young system and currently
everything must be done by hand. This is sufficient for early adopters but, obviously, more
advanced solutions will be needed to reach non-trivial scales. For the moment though,
everything is managed through a simple CLI.

The CLI is structured similar to Git where there is a top-level binary and all operations
are performed via sub commands such as `aspen list-hosts`. There are quite a few commands
and the majority of them are self-explanitory so not all commands will
be covered here. `aspen <command> --help` can be used to get command-specific details when
needed. Instead, this guide will walk through the overall workflow and implementation
details to provide and understanding of how everything is intended to work together and the
process of setting up and maintaining an Aspen deployment. Again, this tooling is very much
"early days" so expect changes.

## Bootstrapping an Aspen System
Bootstrapping a new Aspen system is done by way of the `bootstrap` CLI command and the key
arguments are the IDA configuration to use for the `aspen-bootstrap` pool which will contain
the metadata needed to bring up an Aspen system. 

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
pool with the same IDA, `aspen-initial-storage-pool-metadata`, which keeps track of the content of the
pools you create later (see [Metadata Pools](#metadata-pools)). This is the basis from
which the deployment will grow. To expand the system, add new hosts and new storage devices.

The `<address>` argument is needed to facilitate the expansion of the system. It is combined with
the host's `http-port` (default 4751, `--http-port`) to form the first entry in the client config's
list of bootstrap hosts. The `<ida-type> <read-threshold> <write-threshold> <width>` arguments define
the IDA of the bootstrap storage pool. More information on this can be found below in the section
that describes creating new storage pools. A good general-purpose choice would be a read-threshold of
10, a write-threshold of 12, and a width of 16.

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

## The Client Config and the Bootstrap Config

The `aspen-bootstrap-config.yaml` file is **not** static. Each host maintains a writeable copy in
its root host directory and updates it as the DataStores backing the `aspen-bootstrap` pool are
migrated throughout the system. Every host serves the current copy over plain HTTP on its
`http-port` (default 4751, `--http-port`): `GET /bootstrap` returns the Radicle copy, falling back
to the host's on-disk copy if the Radicle cannot be read within two seconds, and responds 503 if
both fail. This endpoint is unauthenticated, which is an accepted risk for now.

Clients never need a hand-maintained copy of the bootstrap config. Instead, every client command
(everything except `bootstrap` and `host`, including those of applications such as `amoebafs` and `amoebadisk`) starts from
an `aspen-client-config.yaml` file. `bootstrap` writes it with owner-only (0600) permissions to the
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

### Selecting a system

A client command uses the first of these that applies, so one machine can administer several
systems:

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

Bootstrapping also creates the Aspen certificate authority (CA). Each host's config file
(`aspen-host-config.yaml`) contains that host's TLS certificate and private key, signed by the CA.
The bootstrap yaml holds only the CA certificate. The client key is not stored in the bootstrap
yaml, in the host directories, or in the Radicle.

Systems bootstrapped by earlier versions are not supported: a fresh bootstrap is required.

## Networking

Hosts and clients communicate with Netty QUIC over UDP on each host's `data-port`. Every connection
is mutual TLS against the Aspen CA: hosts present the certificate in their host config, clients the
one in the client config.

**Synchronize the clocks of every machine** that runs a host or a client, using NTP or similar. Aspen
bounds the lifetime of each transaction to 20 seconds by comparing the start time chosen by the client with
the clocks of the hosts. Hosts ignore a transaction that starts more than 2 seconds in their future until their
clocks catch up, and refuse one that appears to be more than 20 seconds old. A machine whose clock is off by more
than a second or two therefore sees slow or failing transactions. See "The Transaction Horizon" in
[Architecture](Architecture.md#the-transaction-horizon).

Operations do not fail when hosts are unreachable. By default, reads wait for as long as it takes, so a command or
application that appears to be stuck is usually waiting for a pool that has too few DataStores online.

## Operation

Once the system is bootstrapped, the storage pools, allocation groups, and storage device
sets will need to be created to support the application and runtime environment. How best
to set up and manage this is currently and open-ended question. Given that Aspen is
presently in the late alpha/early-beta stage, there isn't much practical experience 
to guide decisions so a few trailblazers will be needed to figure this out.

The rest of this section walks through the everyday tasks of growing a system: running hosts, adding
hosts and storage devices, organizing devices into sets, and creating the pools and allocation groups
your application stores its data in. The examples build a small system step by step. They assume the
client config written by `bootstrap` has been copied to `~/aspen/aspen-client-config.yaml` on every
machine you run commands from, and that commands are run from `~/aspen`, where client commands find
it on their own (see "Selecting a system" above).

Most commands print the UUID of whatever they create. Names are usually more convenient, and most
commands accept either. The `list-*` and `show-*` commands are useful for checking your work as you go:

```shell
aspen list-hosts 
aspen show-host bootstrap-host
aspen list-devices bootstrap-host
aspen list-device-sets 
aspen list-pools 
aspen list-allocation-groups 
```

### Running a Host

A host is a long-running process that serves the DataStores on the storage devices it owns. Start it by
pointing `aspen host` at its host directory:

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

If your application defines its own FinalizationActions, DurableTasks, or DurableServices, every host
needs that code too. The hosts are the ones that run it:

* **FinalizationActions** run on the hosts that store the objects a transaction changed.
* **DurableTasks** are handed to a randomly chosen host to run.
* **DurableServices** run on whichever host claims them, and move to another host if that one goes away.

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
keeps its data. A pool is created on a set and spreads its DataStores across that set's devices. Sets are
usually organized by the kind of storage, by location, or by both. For example:

* `ssd`: the fast NVMe drives, for the upper tiers of B-trees and other hot data
* `hdd`: the large, slow drives, for bulk data

Sets have a **level**:

* **Level 0** sets contain storage devices directly. Every device belongs to exactly one level-0 set.
  Level-0 sets are also where automatic rebalancing happens: Aspen moves DataStores between the devices
  in a level-0 set to keep their usage even.
* **Level 1 and above** contain other sets of a lower level. A pool created on a higher-level set spreads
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

A storage device is one physical drive (or volume) owned by a host. Aspen treats each device as a single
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

### Creating a Storage Pool

A storage pool is where objects are actually stored. Each pool has:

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
* **A storage device set**: where the pool's DataStores live.
* **A backend**: how the DataStores keep the objects on disk. `rocksdb` is the default and suits most pools.
  `fsif` is meant for large numbers of similarly sized data objects. See [FSIF Pools](#fsif-pools).

Choosing the right IDA requires a good understanding of the [IDAs](IDA.md) and the
application's design. The chosen IDA doesn't have to be ideally matched to the initial runtime
environment. Everything will work just fine on the bootstrap host with a single storage device.
If in doubt, a good general-purpose IDA is ReedSolomon with a read-threshold of 10, a write-threshold 
of 12, and a width of 16.

The command is `create-pool <pool-name> <ida-type> <width> <read-threshold> <write-threshold>
<device-set-name> [maximum-store-size]`:

```shell
# Erasure coded across 16 SSDs: any 10 pieces rebuild an object, writes need 12
aspen create-pool app-index reed-solomon 16 10 12 ssd

# Five full copies on the HDD set: writes need 4, so a new object survives the loss of one of those
aspen create-pool app-meta replication 5 3 4 hdd

# Appendable, range-readable bulk data, with a soft 100 GiB per-store size limit
aspen create-pool app-bulk random-access-reed-solomon 16 10 12 hdd \
    107374182400
```

Note that the IDA choice needs to be guided by a blend of application design choices and operational
environment considerations. Just because the chosen IDA provides random-access-reed-solomon, an
application won't automatically be able to take advantage of the random-access capabilities of the
pool unless it is designed to do so. And, conversely, using a random-access-reed-solomon IDA for
pools that will host large numbers of small objects, and KeyValue objects in particular, will almost
always be a mistake. Make sure to read the [IDA guide](IDA.md) to understand the tradeoffs involved.

Options:

* `--max-slice-size <bytes>` caps how much of any one object a single DataStore holds, which in turn
  caps the object size the pool accepts (see "Object Size Limits" in the [Usage Guide](UsageGuide.md)).
  It is fixed when the pool is created.
* `--cell-size <bytes>` sets the row cell size for `random-access-reed-solomon` (default 16).
* `--metadata-group <group-name>` chooses the metadata group that keeps track of the pool's content. See
  [Metadata Pools](#metadata-pools).
* `--backend`, `--max-object-size`, `--segment-count` and `--allocation-bitmaps` select and size the backend. See
  [FSIF Pools](#fsif-pools).

Whatever the limits, no object may exceed 8 MiB, and no transaction may send more than 32 MiB to a single DataStore.
Clients reject transactions over either cap when building them (see "Object Size Limits" in the
[Usage Guide](UsageGuide.md)). Both caps come from the current implementation and could be raised in the future;
they are not limits of the system's design.

A pool works best when its set has at least as many devices, on as many different hosts, as its width.
If there are fewer, some devices hold more than one of the pool's DataStores, so losing one device
costs the pool more than one DataStore. A set with no devices cannot hold a pool at all. A pool can be
moved to a different set later with `migrate-pool`.

#### FSIF Pools

An `fsif` DataStore is a flat file divided into fixed-size segments, each holding one object. It handles appends and
small writes into large objects efficiently, which makes it the backend of choice for virtual disks and the
content of files. It must be told how large the objects may be and how many of them each DataStore can hold:

```shell
# Objects of up to 5 MiB, at most 200,000 of them. Each DataStore uses up to about 100 GB
aspen create-pool app-files random-access-reed-solomon 16 10 12 hdd \
    --backend fsif --max-object-size 5242880 --segment-count 200000
```

Both values are fixed when the pool is created. Every object occupies a whole segment however small it is, so don't
use these pools for objects of widely varying sizes. Key-value objects work but are inefficient. The file grows as needed
and shrinks again when objects are deleted. If the device runs out of space, the DataStore holds its writes until
space is available and continues to serve reads.

The segments in use are recorded in several bitmap objects in the pool's metadata group. Each allocation uses one of
them, chosen at random, and each deletion the one its object came from. Transactions that use the same one may wait for
each other or be retried. `--allocation-bitmaps <n>` sets their number, from 1 to 256 (default 25, and never more than
the segment count). It is also fixed when the pool is created. A higher number helps when many clients allocate and
delete at once, but in a nearly full pool an allocation may have to
read up to all of them, one after another, to find a free segment.

The segment size is also an object size limit. An allocation group must therefore be created with a compatible
`--max-slice-size` before an `fsif` pool can join it (see below).

#### Metadata Pools

Aspen records every object allocated from a pool, and every update that one of its DataStores missed, in trees that are
stored outside of the pool. They are kept in metadata pools, which hold nothing else. `bootstrap` creates one, and
the allocation group `aspen-default-storage-pool-metadata` which contains it. New pools use that group unless
`--metadata-group` names another.

Nothing further is needed to get started. As the system grows, add more metadata pools to the group. Place them on fast
devices, since every allocation in the system writes to them:

```shell
aspen create-metadata-pool app-metadata-1 replication 5 3 4 ssd
aspen add-pool-to-group app-metadata-1 aspen-default-storage-pool-metadata
```

`create-metadata-pool` takes the same arguments as `create-pool` except for `--metadata-group`, and it does not support the
`fsif` backend. Separate metadata groups may be created with `create-allocation-group --metadata`, for example to keep
the metadata of a site's pools at that site. Metadata pools can only join metadata groups and ordinary pools can only join
ordinary groups.

Protect metadata pools at least as well as the pools that depend on them. Without its metadata, a pool can't
record new allocations or rebuild a lost DataStore.

### Allocation Groups

An application can allocate new objects directly from a pool, but pools fill up and a single pool limits
how far the data can spread. An **allocation group** lets the application allocate from a named group
instead, and Aspen picks a pool inside the group for each new object. Emptier pools get proportionally
more of the new objects. This gives you room to grow: when the group is getting full, create another
pool and add it to the group. The application keeps allocating from the same group name and never needs
to know.

Like device sets, groups have a **level**:

* **Level 0** groups contain storage pools.
* **Level 1 and above** contain other groups of a lower level. For example, a level-1 group could combine
  a level-0 group of pools in each data center.

A group is normally created with an IDA, and only pools and groups with exactly that IDA (the same type,
width, and thresholds) may join it. This stops a pool with weaker protection from being added by
mistake. The command is `create-allocation-group <name> <level> <ida-type> <width> <read-threshold>
<write-threshold>`, with the IDA arguments in the same order as `create-pool`:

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
  aspen add-pool-to-group app-files app-files
  ```

* `--metadata` creates a metadata group (see [Metadata Pools](#metadata-pools)).
* `--cell-size <bytes>` is used with `random-access-reed-solomon`, as for `create-pool`.

The group's IDA, policy, and size limit are fixed when it is created.

Applications allocate from a group by looking up its id and asking the client for its allocator:

```scala
for
  groupId   <- client.getAllocationGroupId("app-index")
  allocator <- client.getAllocator(GroupObjectAllocatorId(groupId))
yield allocator
```

### Adding Pools to Allocation Groups

Add a pool to a group with `add-pool-to-group <pool-name> <group-name>`:

```shell
aspen add-pool-to-group app-index app-index
```

When the group's pools start filling up, create another pool and add it. New allocations start using it
right away and favor it while it is emptier than the others:

```shell
aspen create-pool app-index-2 reed-solomon 16 10 12 ssd
aspen add-pool-to-group app-index-2 app-index
```

Adding fails with a clear error if the pool's IDA does not match the group's or its size limit is not
compatible with the group's. Groups are nested the same way with `add-group-to-group <source-group> <destination-group>`.
The destination must have a higher level than the source:

```shell
aspen create-allocation-group app-index-global 1 reed-solomon 16 10 12
aspen add-group-to-group app-index app-index-global
```

### Moving Data Between Devices

Aspen moves DataStores while the system is running. A DataStore is offline while it is being copied, so Aspen
only starts as many transfers at once as the pools involved can tolerate.

* **Rebalancing** evens out the usage of the devices in a level-0 set. It happens every 8 hours by default.
  `system-rebalance-period` displays the interval and changes it:

  ```shell
  aspen system-rebalance-period 
  aspen system-rebalance-period 2 days
  aspen system-rebalance-period disabled
  ```

* **Migrating a pool** moves all of its DataStores to another device set, from HDD to SSD for example. `show-pool`
  shows the progress:

  ```shell
  aspen migrate-pool app-meta ssd
  ```

* **Transferring a single DataStore** to a specific device is occasionally useful. The DataStore is named by the pool's UUID
  and the store's index within the pool. The command refuses a transfer that would leave the pool with too few online
  DataStores unless `--force` is given:

  ```shell
  aspen transfer-store <pool-uuid>:<index> <device-uuid>
  ```

### Moving a Drive to Another Host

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

The following messages in a host's log deserve an operator's attention:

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

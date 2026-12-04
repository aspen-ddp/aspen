# Serving Aspen virtual disks over iSCSI

This guide exports an Aspen virtual disk as an iSCSI LUN through LIO and the kernel's TCMU user backstore. The path
is:

    initiator -> LIO (kernel) -> target_core_user ring (/dev/uioN) -> amoeba-disk serve -> Aspen

There is no tcmu-runner. `amoeba-disk serve` drives TCMU directly and provides the `org.kernel.TCMUService1` D-Bus
service that targetcli uses to find the `user:aspen` backstore type. It runs as root.

`scripts/amoeba-disk-e2e/setup.sh` does steps 2 to 6 and `teardown.sh` undoes them; see
`scripts/amoeba-disk-e2e/README.md`. To go from nothing to a mounted disk on one machine, follow "Walk-through" below.
The numbered steps after it explain each part. "Two hosts" covers failover.

**Status.** On a real kernel (7.3), `setup.sh` without its fio job (`SMOKE=0`: steps 2 to 5) and `alua-check.sh` have
been run. The other scripts have not: fio, growing, restart under I/O, and failover between two hosts. Those parts are
checked only against the kernel's headers, the tcmu-runner and targetcli-fb sources, and the non-root tests. Items
marked *verify on first run* could not be checked without root.

## Prerequisites
* Linux with the kernel modules `target_core_user` and `iscsi_target_mod`
  (`sudo modprobe target_core_user iscsi_target_mod`).
* `targetcli` (targetcli-fb), `open-iscsi` (`iscsiadm`) and `fio`.
* **tcmu-runner stopped and disabled**: `sudo systemctl disable --now tcmu-runner`. Both want the D-Bus name
  `org.kernel.TCMUService1` and the TCMU devices, so they cannot run on the same host. `amoeba-disk serve` refuses to
  start while the name is owned.
* A running Aspen system and a client config (`aspen-client-config.yaml`).
* An allocation group with a maximum slice size, holding one or more storage pools. A disk's objects are spread
  across the group's pools, so it can grow larger than any one pool. For example, with an existing device set
  `<devset>`:

      aspen create-pool <client-config> amoeba-disk-pool-1 random-access-reed-solomon 16 10 12 <devset> \
          --backend fsif --max-object-size 5120000 --segment-count <n>
      aspen show-pool <client-config> amoeba-disk-pool-1        # note its "Max Slice Size"
      aspen create-allocation-group <client-config> amoeba-disk-group 0 random-access-reed-solomon 16 10 12 \
          --max-slice-size <pool's max slice size>
      aspen add-pool-to-group <client-config> amoeba-disk-pool-1 amoeba-disk-group

  The group's IDA must match its pools', and its `--max-slice-size` must be no larger than any member's: it is a
  floor every member meets. Add more pools the same way as the disk grows. (The client config file is the first
  argument of every command that talks to a running system. `create-pool` also requires `--segment-count`, the
  objects each store can hold.)

## Walk-through: one machine, from nothing
This makes a test system in `local/`, which git ignores, and mounts a disk from it on `/mnt/vd1`. The prerequisites
above are needed, except for the Aspen system and its group, which it creates. Build first, as yourself, so that the
launchers' classpath cache exists and root does not invoke sbt:

    sbt compile
    ./amoeba-disk --help
    mkdir -p local && cd local

Create the system and start its host. Leave the host running, and use a second terminal, also in `local/`, for the rest:

    ../aspen bootstrap bootstrap-host bootstrap-host 127.0.0.1 replication 2 3 3
    ../aspen host bootstrap-host

`bootstrap` wrote `aspen-client-config.yaml`, which every later command needs. Create an allocation group, a pool in it,
and the disk:

    ../aspen create-allocation-group aspen-client-config.yaml agroup 0 random-access-reed-solomon 16 10 12 \
        --max-slice-size 524288
    ../aspen create-pool aspen-client-config.yaml fsifpool random-access-reed-solomon 16 10 12 bootstrap \
        --backend fsif --max-object-size 5242880 --segment-count 10240
    ../aspen add-pool-to-group aspen-client-config.yaml fsifpool agroup
    ../amoeba-disk create aspen-client-config.yaml vd1 10G --group agroup

Serve it over iSCSI on 127.0.0.1, log in, format, mount, and run a short fio job (`SMOKE=0` skips fio):

    cd .. && sudo CLIENT_CONFIG=$PWD/local/aspen-client-config.yaml scripts/amoeba-disk-e2e/setup.sh

`sudo scripts/amoeba-disk-e2e/teardown.sh` undoes that last step. Run it before you make a new Aspen system: an
`amoeba-disk serve` that is still running goes on using the old one. Then stop the host and delete
`local/bootstrap-host` and `local/aspen-client-config.yaml`, and nothing else that you keep in `local/`.

## 1. Create the disk
    amoeba-disk create <client-config> vd1 10G --group amoeba-disk-group [--write-cache write-through|write-back] \
        [--access single|alua]

The size must be a multiple of the logical block size (4096 by default; `--block-size 512` is available).
`amoeba-disk list <client-config>` shows it, with its settings. "Write cache" and "Two hosts" below explain the two
options; the defaults are `write-through` and `single`. The kernel's TCMU device must use the same block size, which
step 4 sets with `hw_block_size`.

## 2. Install the D-Bus policy
    sudo install -m 0644 deploy/dbus/org.kernel.TCMUService1.conf /etc/dbus-1/system.d/
    sudo busctl call org.freedesktop.DBus /org/freedesktop/DBus org.freedesktop.DBus ReloadConfig

The policy lets root own `org.kernel.TCMUService1` and lets anyone (targetcli) call it. A distribution tcmu-runner
package's `/etc/dbus-1/system.d/tcmu-runner.conf` may already allow the same; leaving both installed is harmless.

## 3. Start the daemon
    sudo amoeba-disk serve <client-config> --network-cache-dir /var/lib/aspen/amoeba-disk-cache

It must run as root (it maps the TCMU rings, writes configfs and owns the D-Bus name) and exits with
`Error: amoeba-disk serve must run as root` otherwise. The `amoeba-disk` launcher passes
`--enable-native-access=ALL-UNNAMED`, which the Foreign Function & Memory calls need. Run `./amoeba-disk --help` once as
yourself first, so the launcher's classpath cache exists and root does not invoke sbt; under `sudo`, pass `JAVA_HOME` if
java is not on root's PATH.

At startup it opens the TCMU netlink socket, takes the D-Bus name, serves any `user:aspen` devices that already exist
(see "Daemon restart"), and then prints `Serving virtual disks through TCMU`. It exits with an error if
`target_core_user` is not loaded or the D-Bus name is already owned
(`org.kernel.TCMUService1 is already owned on the system bus (is tcmu-runner running?)`).

Check that targetcli sees the backstore type:

    busctl introspect org.kernel.TCMUService1 /org/kernel/TCMUService1/aspen   # CheckConfig, ConfigDesc
    sudo targetcli ls /backstores                                               # shows user:aspen

## 4. Create the backstore, target, LUN, ACL and portal
The cfgstring is just the disk name: targetcli adds the `aspen/` prefix, so the kernel's cfgstring is `aspen/vd1`.
(Typing `cfgstring=aspen/vd1` would look for a disk named `aspen/vd1`.) targetcli asks amoeba-disk serve's `CheckConfig`
first, which refuses an unknown disk. The old `vd1@<socket>` form is rejected.

    sudo targetcli /backstores/user:aspen create name=vd1 size=10G cfgstring=vd1 control=hw_block_size=4096

* **Block size.** The kernel block size (`hw_block_size`, 512 unless set) must equal the disk's logical block size
  (4096 by default), or the create fails.
* **Size.** A targetcli size equal to the Aspen size is the normal case. A smaller size is served as given (the
  initiator sees only that much). A **larger size grows the Aspen disk** to match when the device is added; the log
  shows a warning with both sizes. Grow cannot be undone, so check the size.

`control=` is a comma-separated list of target_core_user options written to the device's configfs `control` file
before it is enabled. Larger transfers need `hw_max_sectors`: the default of 128 sectors caps each command at 512 KiB
with 4 KiB blocks. For example `control=hw_block_size=4096,hw_max_sectors=2048` allows 8 MiB (*verify on first run*;
the kernel may also cap it). The other commands are:

    sudo targetcli /iscsi create iqn.2026-10.io.github.aspen-ddp:vd1
    sudo targetcli /iscsi/iqn.2026-10.io.github.aspen-ddp:vd1/tpg1/luns create /backstores/user:aspen/vd1
    sudo targetcli /iscsi/iqn.2026-10.io.github.aspen-ddp:vd1/tpg1/acls create <initiator-iqn>
    sudo targetcli /iscsi/iqn.2026-10.io.github.aspen-ddp:vd1/tpg1/portals create 127.0.0.1
    sudo targetcli saveconfig

On a loopback test the ACL is the initiator's name in `/etc/iscsi/initiatorname.iscsi`. Older targetcli versions may
need `set attribute authentication=0 generate_node_acls=0` on the TPG (`/iscsi/<iqn>/tpg1`) before the initiator can
log in.

## 5. Log in, format, mount
    sudo iscsiadm -m discovery -t st -p 127.0.0.1
    sudo iscsiadm -m node -T iqn.2026-10.io.github.aspen-ddp:vd1 -p 127.0.0.1 --login
    lsblk                      # find the new disk, e.g. /dev/sdX
    sudo mkfs.ext4 /dev/sdX
    sudo mkdir -p /mnt/vd1
    sudo mount /dev/sdX /mnt/vd1

## 6. Exercise it
    sudo fio scripts/amoeba-disk-e2e/smoke.fio --directory=/mnt/vd1
    # then, for example, unpack and build a Linux kernel tree under /mnt/vd1

Expected: individual writes well under 100 ms, a FLUSH within a couple of seconds, and no stalls. Check `dmesg` after
the first ext4 mount (lazy-init zeroout).

## Behavior to know about
* **Write cache.** A disk has one of two modes:

  | Mode | A WRITE completes | If `amoeba-disk serve` dies |
  |------|-------------------|-----------------------|
  | `write-through` (default) | once it is committed in Aspen | nothing acknowledged is lost |
  | `write-back` | from memory; durable at SYNCHRONIZE CACHE or a FUA write | acknowledged, unflushed writes are lost |

  The device reports which it is (WCE in MODE SENSE). Both advertise FUA (DPOFUA).

  **Write-back and restarts.** A filesystem survives the loss of a disk's write cache if its own machine went down too,
  as in a power loss: it then recovers from its journal. An initiator that keeps running while `amoeba-disk serve`
  restarts does not. It has marked the lost pages clean and never resends them, and its next flush succeeds, so the
  filesystem can be corrupted silently. **Unmount a write-back disk before a planned restart of `amoeba-disk serve`**,
  and expect to check or restore the filesystem after a crash.
* **Changing the settings.**

      amoeba-disk set-write-cache <client-config> vd1 write-through|write-back
      amoeba-disk set-access <client-config> vd1 single|alua

  A change takes effect once each server of the disk has been restarted or its backstore re-added. Then log in again or
  rescan on the initiator. Unmount first if the disk is still write-back. `alua` with `write-back` is refused. Change
  the access mode in the order given under "Two hosts".
* **Older disks.** Disks created before these settings existed cannot be loaded. `amoeba-disk delete` fails on such a
  disk and `amoeba-disk list` fails while one exists. Delete them with the version that made them, or make a new Aspen
  system.
* **UNMAP and WRITE SAME.** The device reports thin provisioning (LBPME, LBPRZ: unmapped blocks read as zero) with an
  unmap granularity of one block object. UNMAP releases whole block objects and zeroes partial ranges. Linux issues
  WRITE ZEROES as WRITE SAME(16) with the UNMAP bit; when its start and length are aligned to one block object it is
  served as an UNMAP, otherwise as ordinary writes of zeros. Each command covers at most 1024 block objects, which the
  device reports, so the initiator splits longer ranges. FORMAT UNIT unmaps the whole device. COMPARE AND WRITE
  is supported.
* **Growing.** Disks only grow; a smaller size fails. Any of these works:
  * Set the backstore's size: `sudo targetcli /backstores/user:aspen/vd1 set attribute dev_size=<bytes>` (if
    targetcli refuses, write the bytes to `/sys/kernel/config/target/core/user_<N>/vd1/attrib/dev_size`; the
    `user_<N>` directory containing `vd1` is yours). The kernel sends amoeba-disk serve a reconfig, which commits the
    grow in Aspen before replying; the initiator then gets a CAPACITY DATA HAS CHANGED unit attention
    (*verify on first run*). targetcli has no resize command for user backstores.
  * Run `amoeba-disk grow <client-config> vd1 <new-size>` first, then set `dev_size` as above. Until then the device
    keeps serving its old size, and a daemon restart in between still opens it (a kernel size smaller than the Aspen
    size is fine).
  * Re-create the backstore at the larger size: the add grows the Aspen disk to match.

  Then rescan on the initiator (`sudo iscsiadm -m session --rescan`) and run `sudo resize2fs /dev/sdX`. Run
  `sudo targetcli saveconfig` so a restored configuration has the new size. `scripts/amoeba-disk-e2e/grow.sh` does all
  three (`MODE=resize`, `ASPEN_FIRST=1`, `MODE=readd`).
* **Ownership.** A `single` disk is taken by the server that adds its device, which fences out any other server of it.
  An `alua` disk is taken by the host that the initiator activates ("Two hosts").
* **Daemon restart.** amoeba-disk serve is crash-only: stop it with `kill -9`; there is no clean shutdown. While it is
  down the kernel keeps the devices and queues commands, and the initiator stalls. On restart it finds the existing
  `aspen` UIO devices, resets each ring (the kernel fails the queued commands back for retry), takes ownership of
  `single` disks again and serves. Nothing acknowledged is lost on a write-through disk. For a write-back one see "Write
  cache" above. The restart must finish within the device's `cmd_time_out` (below), or the kernel fails the outstanding
  commands and the filesystem sees I/O errors. `scripts/amoeba-disk-e2e/restart-under-io.sh` tests this.
* **Aspen stalls.** The kernel fails a command amoeba-disk serve has not completed within the TCMU `cmd_time_out`
  (default 30 s, in `/sys/kernel/config/target/core/user_<N>/vd1/attrib/cmd_time_out`), so a long Aspen stall turns into
  I/O errors rather than a hang. Raise it if Aspen may stall or restart for longer. Set it before the LUN is created,
  since the kernel refuses the change while the device is exported (*verify on first run*), and consider the
  initiator's own SCSI command timeout (`/sys/block/sdX/device/timeout`, 30 s by default) too.
  Reads stall with Aspen as well, also cached ones, once it has been unreachable for 5 s. amoeba-disk serve then logs
  `its lease has lapsed, so reads wait until it is renewed`, and `its lease is renewed` once they go on.
* **Large discards.** On a write-through disk an UNMAP waits for its deletions and for those still outstanding from
  earlier ones. One command covers at most 1024 block objects, but many may be queued. A FORMAT UNIT (`sg_format`) has
  no such limit and waits for the deletion of the whole disk. Either may take longer than `cmd_time_out` and then fail.
  This has not been measured. If `fstrim` or `mkfs` fails that way, raise `cmd_time_out`, make the initiator's discards
  smaller (`/sys/block/sdX/queue/discard_max_bytes`), or skip the discard (`mkfs.ext4 -E nodiscard`).

## Two hosts
Two hosts can serve one disk, so that an initiator with multipath moves to the other when one fails. One host is active
and the other in standby. The initiator chooses with explicit ALUA: it sends SET TARGET PORT GROUPS to the host it
wants, which then takes the disk. **Failover has not been run between two machines yet**:
`scripts/amoeba-disk-e2e/alua-failover.sh` does that (see `scripts/amoeba-disk-e2e/README.md`).

**Requirements**
* The initiator uses ALUA-aware multipath. Never mount a path device (`/dev/sdX`) directly.
* Both hosts run the same version of `amoeba-disk serve`. The lease durations are built in and must be the same.
* **Hosts must not be suspended, nor VMs paused,** while they serve the disk. For up to 5 s after it resumes such a host
  can return stale data from its cache. That includes snapshots and migrations that pause a VM.
* Nothing on the disk may rely on persistent reservations, so no clustered filesystem. They stay on the host that got
  them.
* Aspen runs somewhere else, at an address that both hosts reach. A system bootstrapped on 127.0.0.1 will not do.

**Create the disk**, always write-through:

    amoeba-disk create <client-config> vd1 10G --group amoeba-disk-group --access alua

**Configure both hosts.** `scripts/amoeba-disk-e2e/alua-host.sh 1` on one and `alua-host.sh 2` on the other do all of
this:

    sudo CLIENT_CONFIG=<client-config> HOST_IP=<this host's address> INITIATOR_IQN=<initiator-iqn> \
        scripts/amoeba-disk-e2e/alua-host.sh 1

Set `SIZE` too if the disk's current size is not 10G. A larger one would grow the disk for good.

By hand, after steps 2 and 3, each host gets the same configuration, made in the same order:

| | Host 1 | Host 2 |
|---|---|---|
| Backstore | `vd1`, same size and `control=` | the same |
| Target | `iqn.2026-10.io.github.aspen-ddp:vd1` | the same IQN |
| TPGs | 1 and 2, each with LUN 0 (`vd1`) and the initiator's ACL | the same |
| Relative target port ids | 1 for TPG 1, 2 for TPG 2 | the same |
| Port groups of the backstore | `host1` (id 1) with TPG 1's LUN, `host2` (id 2) with TPG 2's LUN | the same |
| Enabled TPG | only 1 | only 2 |
| Portal | in TPG 1, on host 1's address | in TPG 2, on host 2's address |

* The enabled TPG is how amoeba-disk serve knows which port group is its own, so the other one must stay disabled.
  targetcli enables every TPG it creates: `sudo targetcli /iscsi/<iqn>/tpg2 disable`.
* targetcli also gives a new target a portal on every address. Delete it.
* Relative target port ids. Newer kernels have a file `rtpi` in each TPG's configfs directory,
  `/sys/kernel/config/target/iscsi/<iqn>/tpgt_<n>/`. They otherwise pick an id when a TPG is enabled, which would be the
  same one on both hosts. Write `<n>` to it while the TPG is disabled. Ids must be unique among all TPGs enabled on a
  host, so other targets there need others. Older kernels number a device's LUNs in the order they are created, so
  create TPG 1's first on both hosts (*verify on first run*).
* Port groups are made in the backstore's configfs directory, and the LUN is then put in its group:

      cd /sys/kernel/config/target/core/user_<N>/vd1/alua
      mkdir host1 && echo 1 > host1/tg_pt_gp_id
      echo host1 > /sys/kernel/config/target/iscsi/<iqn>/tpgt_1/lun/lun_0/alua_tg_pt_gp

  and the same with `host2`, 2 and `tpgt_2`.
* **Leave the groups' `alua_access_state` alone**, at active/optimized. amoeba-disk serve keeps the real state itself.
  If the kernel believed a group to be in standby, it would reject I/O.
* `targetcli saveconfig` does not store `rtpi`, so a TPG restored after a reboot is enabled and may have the wrong id.
  Disable it, write the id and enable it again, or run `alua-host.sh` again, which does that.

**Configure the initiator.** Install `multipath-tools` and put this in the `devices` section of `/etc/multipath.conf`
(*verify on first run*):

```
device {
    vendor "LIO-ORG"
    product "TCMU device"
    hardware_handler "1 alua"
    path_grouping_policy "failover"
    prio "alua"
    path_checker "tur"
    failback "manual"
    no_path_retry 12
}
```

Then discover each host and log in to both:

    sudo iscsiadm -m discovery -t st -p <host 1's address>
    sudo iscsiadm -m discovery -t st -p <host 2's address>
    sudo iscsiadm -m node -T iqn.2026-10.io.github.aspen-ddp:vd1 --login
    sudo multipath -ll          # one device with two paths, each in its own group

Use `/dev/mapper/<name>`. Both paths are in standby until the initiator activates one, normally at the first I/O.

**What to expect**
* **A failover** takes the initiator's own time to notice, then about 5.5 s, and the time to load the disk. The 5.5 s
  let the old host's right to serve cached reads run out. They are skipped only after a clean release, which a switch to
  another path normally is not.
* How long the initiator takes depends on the failure. A host whose `amoeba-disk serve` was killed still accepts
  commands, so the initiator notices only when they time out, after 30 s by default and perhaps longer (not measured).
* **A host that loses Aspen** but not its initiator gives the disk up after 15 s, and the initiator moves.
* **A restarted host** is in standby. It does not take the disk back, and with `failback "manual"` the initiator does
  not return to it until the other path fails.
* An activation that takes longer than 25 s fails, and the host stays in standby.

**Growing** must be done on every host, to the same size, before the initiator rescans:
1. On each host: `sudo targetcli /backstores/user:aspen/vd1 set attribute dev_size=<bytes>` (or configfs, as under
   "Growing" above). The first one grows the Aspen disk, whether that host is active or in standby. The others find it
   grown already.
2. On the initiator: `sudo iscsiadm -m session --rescan`, then `sudo multipathd resize map <name>` (*verify on first
   run*), then grow the filesystem.

A host with the old size rejects I/O past it, so do not skip one. A host in standby may know only the size that the disk
had when it last opened or served it. There a `dev_size` between that and the disk's present size is refused (`EINVAL`),
while exactly the present size works.

**Changing the access mode**

From `single` to `alua`:
1. If the disk is write-back, unmount it and run `amoeba-disk set-write-cache <client-config> vd1 write-through`.
2. `amoeba-disk set-access <client-config> vd1 alua`.
3. Unmount the disk and restart the server that serves it now. **Do this before the second host is added.** Until then
   that server may still acknowledge writes from memory, and it still works as the only owner.
4. Configure both hosts and the initiator as above. If `setup.sh` configured the first one, run `teardown.sh` there
   before `alua-host.sh`.

From `alua` to `single`:
1. Unmount the disk and log out of both hosts.
2. **Stop `amoeba-disk serve` on every other host**, or delete its backstore of the disk. A server still in `alua` mode
   could take the disk back.
3. `amoeba-disk set-access <client-config> vd1 single`.
4. Restart the remaining server and log in to it alone. It takes the disk when it starts, and first waits
   about 5.5 s if the last owner did not release it.

## Teardown
    sudo umount /mnt/vd1
    sudo scripts/amoeba-disk-e2e/teardown.sh

This logs out, deletes the target and backstore, and kills amoeba-disk serve (`KEEP_SERVER=1` keeps it). It does not
delete the Aspen disk (`amoeba-disk delete <client-config> vd1`) or the D-Bus policy.

## Troubleshooting
* **The amoeba-disk serve log** records each device add, remove and reconfig, and every failure. A failed add names the
  step and errno, for example `tcmu: adding device vd1 (uio0, disk vd1) failed at check geometry: errno 22:
  configfs block size 512 does not match the disk's 4096` (the backstore was created without
  `control=hw_block_size=4096`). errno 2 (`ENOENT`) means the disk does not exist; 110 (`ETIMEDOUT`) means Aspen did
  not open, hand over or grow the disk within 60 s. A remove whose release takes longer than 60 s closes the disk
  without releasing it and still succeeds.
* **`targetcli ls /backstores` has no `user:aspen`.** amoeba-disk serve is not running, or the D-Bus policy is not
  installed (amoeba-disk serve then fails to start with the D-Bus error).
* **amoeba-disk serve will not start.** "already owned on the system bus": tcmu-runner (or another amoeba-disk serve) is
  running. "resolve TCM-USER family": `target_core_user` is not loaded. "must run as root": run it with sudo.
* **The log has no line for each command.** amoeba-disk serve logs at info and above, and its per-command trace is at
  debug.
* **An `alua` path stays in standby, or multipath sees no port groups.** Look for these in the amoeba-disk serve log:
  `no-local-port-group` (no group, or more than one, has an enabled TPG: see the table under "Two hosts"),
  `takeover-failed` and `takeover-timeout` (an activation failed, with the reason), `fence-read` (Aspen did not answer).
  On the initiator, `multipath -ll` and `dmesg | grep alua`.
* **`dmesg`** shows kernel iSCSI/SCSI errors, ext4 errors, and TCMU timeouts.
* **A command fails with sense data and the log shows a ring dump** (`malformed-entry`, `ring-corrupt`,
  `command-error` and so on). That command failed and the device kept serving. Repeats of the same kind within a minute
  are only counted, then summarized in one warning line; the first, full line has the details and, for an unexpected
  exception (`command-error`), its stack trace. Every line names the device, its UIO minor and its disk.

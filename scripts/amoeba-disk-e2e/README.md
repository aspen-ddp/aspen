# amoeba-disk end-to-end scripts

**Status.** `setup.sh` (with `SMOKE=0`, so without its fio job) and `alua-check.sh` have been run, on kernel 7.3.
`alua-check.sh` passed: REPORT and SET TARGET PORT GROUPS reach the server, and an `O_DIRECT` read works in a new port
group. The other scripts have not been run. They need root, and were checked only with `bash -n`.

Root-only checks of `amoeba-disk serve` through the kernel: LIO, the TCMU user backstore `user:aspen`, iSCSI, ext4 and
fio. All but `alua-host.sh` and `alua-failover.sh` use one machine and 127.0.0.1. Nothing runs them automatically.

**Starting from nothing?** `docs/amoeba-disk-tcmu-setup.md`, "Walk-through", has every command, from bootstrapping an
Aspen system to a mounted disk.

## Prerequisites
* Kernel modules `target_core_user` and `iscsi_target_mod` (`setup.sh` loads them).
* `targetcli` (targetcli-fb), `open-iscsi`, `fio`, `busctl` and `numfmt`; `sg_raw` (sg3_utils) for `alua-check.sh`;
  `multipath-tools` and `dmsetup` on the initiator of `alua-failover.sh`.
* tcmu-runner stopped and disabled (`systemctl disable --now tcmu-runner`). amoeba-disk serve replaces it, and the
  scripts refuse to run while it is active.
* A running Aspen system, a client config, and an existing disk (`amoeba-disk create <client-config> vd1 10G --group
  <group>`).
* The launcher's classpath cache: run `./amoeba-disk --help` once as yourself first, so that root does not invoke
  sbt. Under `sudo`, pass `JAVA_HOME` if java is not on root's PATH.

## Scripts
Each reads its settings from the environment; `common.sh` has the defaults (`DISK=vd1`, `SIZE=10G`,
`BLOCK_SIZE=4096`, `MOUNT=/mnt/$DISK`, `LOG=/var/log/aspen-amoeba-disk-server.log`).

| Script | What it does |
|---|---|
| `setup.sh` | Installs `deploy/dbus/org.kernel.TCMUService1.conf` in `/etc/dbus-1/system.d/` and reloads D-Bus, starts `amoeba-disk serve`, checks that `busctl introspect org.kernel.TCMUService1 /org/kernel/TCMUService1/aspen` shows the handler and `targetcli ls /backstores` shows `user:aspen`, creates the backstore (`cfgstring=<disk>`: targetcli adds `aspen/`), target, LUN, ACL and portal, logs in, formats (only a blank disk, or `MKFS=1`), mounts and runs `smoke.fio`. |
| `restart-under-io.sh` | Runs `restart.fio` (synchronous writes with verify), kills amoeba-disk serve with `kill -9` after `DELAY` seconds, restarts it, and checks that fio finishes cleanly and the filesystem stays read-write. The restart must finish within the device's `cmd_time_out` (30 s by default). |
| `grow.sh` | Grows the disk to `NEW_SIZE`, then runs `resize2fs` and a short fio run. `MODE=resize` sets the backstore's `dev_size` attribute (`targetcli ... set attribute dev_size=`, falling back to configfs `attrib/dev_size`) and saves the config; the kernel passes it to amoeba-disk serve as a reconfig (with `ASPEN_FIRST=1`, `amoeba-disk grow` runs first). `MODE=readd` re-creates the backstore at the larger size, so the add grows the disk. targetcli has no resize command for user backstores. |
| `alua-check.sh` | Run after `setup.sh`; the disk may stay mounted, nothing is written to it. Puts the LUN in a new port group `aspen_check` (configfs `alua/aspen_check`, `tg_pt_gp_id` 1), sends RTPG (`a3`) and STPG (`a4`) 20 times each with `sg_raw`, and passes when the device's uio event counter (`/sys/class/uio/uio<N>/event`, raised once per command queued to user space) rises as much, which shows that the kernel passes ALUA commands through (the server may reject them). TEST UNIT READY and REPORT LUNS are the controls. Keep the disk idle meanwhile. Also reads one block with `O_DIRECT` and prints the backstore's `attrib/alua_support`. An exit trap always puts the LUN back in `default_tg_pt_gp` and removes the group. Prints `PASS` or `FAIL: <which>`. |
| `alua-host.sh 1\|2` | Configures this machine as host 1 or 2 of a disk that two hosts serve: see "Two hosts" below. Starts `amoeba-disk serve`; creates the backstore, the target with portal groups 1 and 2, their LUNs and ACLs, and the port groups `host1` and `host2`; enables only its own portal group, on `HOST_IP`; and checks that the port groups look to `amoeba-disk serve` as they should. Refuses a disk that is not `alua` or not of size `SIZE`, and a machine set up by `setup.sh` (run `teardown.sh` first). Never changes the disk's settings. Idempotent. Does not save the targetcli configuration. |
| `alua-failover.sh` | Run on the initiator. **Destroys the content of the disk** behind the multipath device `MPATH_DEV`, after asking. Writes with fio and crc32c while the operator breaks the active host in three ways. |
| `teardown.sh` | Unmounts, logs out, deletes the target and backstore, and kills amoeba-disk serve (`KEEP_SERVER=1` keeps it). It does not delete the Aspen disk or the D-Bus policy. |

## Example
    sudo CLIENT_CONFIG=$PWD/aspen-client-config.yaml scripts/amoeba-disk-e2e/setup.sh
    sudo CLIENT_CONFIG=$PWD/aspen-client-config.yaml scripts/amoeba-disk-e2e/restart-under-io.sh
    sudo CLIENT_CONFIG=$PWD/aspen-client-config.yaml NEW_SIZE=12G scripts/amoeba-disk-e2e/grow.sh
    sudo CLIENT_CONFIG=$PWD/aspen-client-config.yaml NEW_SIZE=14G MODE=readd scripts/amoeba-disk-e2e/grow.sh
    sudo scripts/amoeba-disk-e2e/alua-check.sh
    sudo scripts/amoeba-disk-e2e/teardown.sh

## Two hosts
This needs three machines: two hosts, which may be VMs, and an initiator. One kernel cannot hold two `amoeba-disk
serve`. Aspen must not run on either of the two hosts, since the test cuts one of them off from it, and must be
reachable from both: bootstrap it with an address of its own, not 127.0.0.1. The initiator may run on the Aspen machine.
The hosts must not be suspended or paused during the test. `docs/amoeba-disk-tcmu-setup.md`, "Two hosts", explains the
configuration and has the `multipath.conf`.

1. Create the disk: `amoeba-disk create <client-config> vd1 10G --group <group> --access alua`.
2. On each host, with a checkout built there and the client config copied to it:

       sudo CLIENT_CONFIG=<client-config> HOST_IP=<this host's address> INITIATOR_IQN=<iqn> \
           scripts/amoeba-disk-e2e/alua-host.sh 1        # 2 on the other host

   `INITIATOR_IQN` is the `InitiatorName` in the initiator's `/etc/iscsi/initiatorname.iscsi`. `DISK`, `SIZE`,
   `BLOCK_SIZE`, `CONTROL` and `IQN` must be the same on both hosts. `SIZE` (10G by default) must be the disk's
   current size, also when the script is run again after a grow: a larger one would grow the disk for good, and with a
   smaller one I/O past it would fail after a failover. The script compares it with `amoeba-disk list`, which rounds to
   0.1 of a unit, so it does not notice a smaller difference. The script prints what to do next.
3. On the initiator, set up `multipath.conf`, log in to both hosts, and find the device with `multipath -ll`.
4. On the initiator: `sudo MPATH_DEV=/dev/mapper/<name> scripts/amoeba-disk-e2e/alua-failover.sh`.

`alua-failover.sh` runs three rounds. In each, fio writes, the script names the active host and prints the commands that
break it, and the operator runs them there and presses Enter:
1. `kill -9` of its `amoeba-disk serve`;
2. its initiator network is cut (iptables, iSCSI only);
3. its Aspen network is cut (iptables, UDP to and from the Aspen hosts).

A round passes when I/O goes on through the other host, fio sees no error, and everything written in the round reads
back. Then the operator repairs the host and the script waits for its path. By default fio writes 2048 MiB at 8 MiB/s,
so there are about four minutes to break the host (`IO_SIZE`, `RATE`), and I/O may take 180 s to move
(`RESUME_TIMEOUT`).

What the test must confirm, and how it shows:
* **RTPG and STPG reach the server.** Both hosts start in standby, where the server refuses reads and writes, so I/O on
  a path means that an STPG activated its host. `alua-check.sh` has shown it for commands sent with `sg_raw`. On the
  initiator `dmesg | grep alua` shows the port groups and states that RTPG reported: groups 1 and 2, one of them active.
* **The kernel applies no ALUA state check of its own.** I/O works on whichever host is active, while
  `alua_access_state` of both groups stays 0 in each host's configfs.
* **`scsi_dh_alua` sends STPG when only a standby path is left.** Each round leaves only that path, so I/O that goes on
  through it shows this.

If a round fails, look at the `amoeba-disk serve` log of both hosts. It has failed activations (`takeover-failed`,
`takeover-timeout`) and missing port groups (`no-local-port-group`), but no line for each command. To undo everything:
log out on the initiator (`iscsiadm -m node -T <iqn> --logout`), then run `teardown.sh` on each host.

The amoeba-disk serve log, `/var/log/aspen-amoeba-disk-server.log` by default, records each device add, reconfig and
failure. `dmesg` shows the kernel's side.

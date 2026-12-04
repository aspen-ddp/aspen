# vdisk: ALUA failover and write-through

Addresses the first item of `Todo.txt` ("vdisk: Add ALUA failover support"). Background: `vdisk/DESIGN.md`.
Markers: **[user]** is a decision the user made; **[call]** is the designer's, open to correction.

## Intent

Two or more hosts run `vdisk serve` for the same disk. An initiator using multipath moves to another host when the one
it uses fails, and whatever is using the disk carries on: no acknowledged write is lost and no old data is read.

Today that would silently corrupt a mounted filesystem. A WRITE is acknowledged from memory. If the host is then lost or
fenced, the initiator, which is still running, has marked those pages clean and will not resend them; its next
SYNCHRONIZE CACHE goes to the new host, which has nothing to flush and returns GOOD. Restarting a single `vdisk serve`
under a live initiator has the same hole. It is not "as on power loss", as our documents say: there the initiator
normally goes down too, and recovers from its journal.

## Goals

- A write-through mode, the default for every disk. Write-back is opt-in **[user]**.
- A CLI flag at creation and a CLI command afterwards choose the mode. A change is picked up only on a restart **[user]**.
- Active/passive failover by explicit ALUA **[user]**, always write-through **[user]**.
- A fenced owner never serves a read older than what the new owner acknowledged, by a lease **[user]**.
- A fenced owner finds out within about a second, even when idle.

## Non-goals

- Active/active serving; implicit ALUA transitions; a host taking a disk back by itself.
- Persistent reservations across hosts, so no clustered filesystem or other use that relies on them.
- Failover for initiators without ALUA-aware multipath.
- Instant planned switchover. A switch from a live owner takes as long as one after a crash (see Takeover).
- Hosts that are suspended, or VMs that are paused, while they own a disk (see Lease).
- Compatibility with disks created before this change.

## Anti-goals

- Any configuration in which an ALUA disk acknowledges a write that is not committed.
- A round trip to Aspen added to a cache-hit read, or any per-command cost for failover.
- An idle path's probes (boot scan, partition scan, path checker) moving ownership.

## Approaches

**Ownership transfer.**
- *Explicit ALUA* (picked). The initiator names the active host with SET TARGET PORT GROUPS (STPG). Probes on a standby
  path are rejected and change nothing. Needs an ALUA-aware initiator and the same port group ids on every host.
- *Implicit ALUA*, as the 2026-10-30 spec assumed. I/O at a non-owner takes ownership, so a boot scan steals the disk
  unless reads are served without ownership, by a separate uncached path. This design replaces that part of the spec.

tcmu-runner has explicit-ALUA code but refuses the configuration as unsupported (`alua.c`, `tcmu_get_alua_grp`). It is a
reference for formats and for finding the groups, not evidence that this works with every initiator.

**Stale reads at a fenced owner.**
- *Lease* (picked). No cost per read; a takeover waits out the previous owner's lease.
- *Check the fence on every read.* No wait at takeover, but every cache hit costs a round trip.

## Design

### 1. Disk settings

Two settings in the disk's config object, read when a server adds the device and fixed until it is added again:

| Setting | Values | Default |
|---------|--------|---------|
| write cache | `write-through`, `write-back` | `write-through` |
| access **[call]** | `single`, `alua` | `single` |

Access is a property of the disk, not of one host's backstore **[call]**:
- The server must know it at device add, so as not to take ownership. The kernel's port groups do not exist yet then:
  targetcli creates them, and links the LUN, after the backstore.
- Hosts cannot disagree about it. One host adding the disk as `single` would fence the active one.

CLI (names **[call]**):

    vdisk create ... [--write-cache write-through|write-back] [--access single|alua]
    vdisk set-write-cache <client-config> <disk> write-through|write-back
    vdisk set-access <client-config> <disk> single|alua

- `alua` with `write-back` is refused by all three, with a message saying why. Concurrent `set-*` commands must not be able
  to produce the pair, so each change is conditional on both settings as read. A server that finds the pair anyway
  refuses to add the device.
- Setting the value a disk already has succeeds and changes nothing.
- The set commands print that the change applies once each server of the disk has been restarted or the backstore
  re-added, and that the initiator must then log in again or rescan.
- `vdisk list` shows both settings.
- Moving a disk to `alua` requires restarting the server already serving it **before** a second host is added: until
  then it may still be acknowledging writes from memory. Moving to `single` requires stopping every other host's server
  first, since one still in `alua` mode could take the disk back. The setup guide says both, and so does `set-access`.

### 2. Write-through

- WRITE, WRITE SAME, COMPARE AND WRITE, UNMAP and FORMAT UNIT complete only once everything they changed is committed. That
  includes the deletions an UNMAP queues and the zeros it writes to partial blocks, which today commit later.
- A command waits for its own changes, not for a disk-wide flush.
- Writes start committing at once, as FUA writes do now. Those that arrive during a block's commit share the next one. The
  coalescing window plays no part.
- MODE SENSE reports WCE=0. DPOFUA stays, and SYNCHRONIZE CACHE still works and normally has nothing to wait for.
- A read may return a write that has not been acknowledged yet, as today.
- The clean cache and readahead are unchanged.
- Write-back mode behaves exactly as now.

### 3. Lease

Every owner, whatever the access mode, holds a lease on its right to serve reads **[call: one code path, and it is also
the active fence check]**.

- **Renewal.** Every second the owner does a settled read of the fence, bounded by a deadline. If the fence is at the
  owner's revision, the lease runs until *the time the read began* + 5 s. If the fence has moved, the disk stops with
  `Fenced`, as `fenceHeld` does now. A read that fails or times out leaves the lease as it was.
- **Settled, not ordinary.** A settled read shows every transaction committed before it began, so seeing the old revision
  proves the takeover had not committed by then. An ordinary read can miss a committed takeover.
- **Reads.** Once a read has gathered all its bytes, and before it completes, the lease must be valid. This covers cache
  hits, fetches, and zeros for blocks believed unallocated. If the lease has lapsed, the read waits for a successful
  renewal, or fails with `Fenced`. It does not fail just because Aspen is slow, except by stepping down (below). The check
  belongs in `VirtualDisk.read`, so it also covers the read inside COMPARE AND WRITE, whose MISCOMPARE no commit checks.
- **Start.** A new owner's lease runs from when its takeover's transaction began.
- **Stepping down [call].** An `alua` owner whose last successful renewal began more than 15 s ago gives up the disk: it stops
  as if fenced, its waiting commands fail with NOT READY 0x040B, and it reports standby. Otherwise a host that has lost Aspen
  but not its initiator would go on reporting an active path, and only the kernel's 30 s command timeout could move the
  initiator. Nothing acknowledged is lost, because the disk is write-through. 15 s rides out short stalls. If no host can reach
  Aspen, every path is standby until one can be activated. `single` disks never step down: there is nowhere to go.
- **Writes** need no lease: every commit already carries a shared lock on the fence.
- **Clock.** The local monotonic clock. Hosts need to agree on the rate of time, not on the time. A suspended host or paused
  VM can stop that clock, so it could serve stale cached reads for up to 5 s after it resumes. This is unsupported, and the
  setup guide says so.
- The two durations are constants in `VDiskConfig`, not command-line options, because every host must use the same ones.

The cost is one small read per second per served disk. If Aspen is unreachable for more than 5 s, cached reads now wait for
it too.

### 4. Takeover and the fence

The fence object becomes `epoch, owner, port group id, released`.

Taking an `alua` disk:
1. Overwrite the fence with the new epoch, owner and local port group id, `released = false`.
2. Unless the fence it replaced said `released`, wait the lease duration plus a 500 ms margin, from when the overwrite was
   known to have committed.
3. Load the disk as `VirtualDisk.acquire` does, and serve. Loading may overlap the wait; serving any I/O may not.

*Why it is safe.* The old owner's last successful renewal began before the overwrite committed, so its lease ends before the
wait does. Its commits cannot pass once the overwrite has committed. Settled reads show the new owner everything the old
one committed.

**Releasing.** A clean release flushes, stops serving reads, and then marks the fence `released`, on condition that the fence
is still its own. It must not do so if it has not finished its own wait in step 2: an earlier owner's lease may still be
running, and the next owner would skip the wait that covers it. In that case the fence is left as it is, and the next owner
waits. A failed mark is logged and ignored, since it costs only a wait.

A release happens when the device is removed, or when the initiator sets the local group to standby. An initiator that moves
to another host normally tells only the new host, so a planned path switch usually includes the wait of about 5.5 s.

The fence names group 0 when a `single` owner or `vdisk delete` takes it. Taking a `single` disk waits only if the fence it
replaces names a non-zero group and is not `released`, which happens just after a change from `alua` **[call]**. Otherwise it
serves at once, as now: only one path exists in that mode, so no initiator can read through the old server. `delete` never
waits, since it serves nothing. A `single` takeover that is interrupted after its fence commit forgets an `alua` owner it
was still waiting out, so the next `single` owner serves at once: accepted, as it needs the old `alua` server to be still
running against the rule to stop the other hosts first.

An owner that takes its own disk again (after `DiskFailed`, say) waits like any other. That is rare, and not worth a special
case.

### 5. Device lifecycle

- **Add, `alua`.** Open the disk, check its geometry and start serving in standby without taking ownership. This applies to
  the startup scan too: a restarted server does not take back what it owned, and the initiator activates it again.
- **Add, `single`.** As now.
- **Size.** If the kernel's size is larger than the Aspen size, the add grows the disk, as now. `DiskCatalog.grow` does not
  need ownership, so a standby host can do it, but `DiskHandle.grow` requires it today and has to change. An online grow means setting `dev_size` on every host. A takeover must load a
  disk at least as large as the kernel's size; if not, the activation fails and is logged.
- **Remove.** Release if it is the owner, then close.
- **Identity.** The unit serial and the NAA designator are derived from the disk's Aspen id, for every disk, instead of from
  the backstore's serial **[call]**. Multipath joins paths by these, and targetcli gives each host's backstore its own random
  serial. `DeviceSettings.wwn` carries it.

### 6. ALUA in the SCSI emulation

Only for `alua` disks. `single` disks answer as now (TPGS=0, no MAINTENANCE IN or OUT).

**Port groups.** They come from the device's `alua/` directory in configfs, found the way tcmu-runner does
(`alua.c:tcmu_get_alua_grps`, `target.c:tcmu_get_tgt_port`):
- `default_tg_pt_gp` is ignored.
- The local group is the one with a member port whose TPG is enabled.
- The other hosts' groups are configured on every host with the same ids, with their TPGs disabled.
- TCMU does not say which port a command came in on, so exactly one local group is supported.
- They are read when needed, because they change after the device is added, but not for data commands.
- With no local group, or more than one, the device stays in standby, STPG and RTPG fail, and the reason is logged through
  `FailureLog`.

**States.** The server keeps the state itself and never writes it to configfs. The kernel's own group states stay at
active/optimized, the default, so the kernel does not reject I/O.

| This process | Local group reports | Data commands and TEST UNIT READY |
|--------------|---------------------|------------------------------------|
| owns the disk and serves | active/optimized | served |
| is taking it | transitioning | NOT READY 0x040A |
| anything else | standby | NOT READY 0x040B |

INQUIRY, REQUEST SENSE, MODE SENSE, READ CAPACITY, RTPG and STPG are answered in every state.

An owner whose disk has failed (`DiskFailed`) keeps its group active and returns medium errors, as now. It is not a path
failure, and moving would not fix a broken invariant. An STPG to active on that host acquires the disk again.

**INQUIRY.** Standard data reports TPGS = explicit only. VPD 0x83 adds the relative target port and target port group
designators of the local port, as `scsi.c` does.

**REPORT TARGET PORT GROUPS** (MAINTENANCE IN 0x0A), both header formats. It lists every configured group with its ports:
- The local group's state is from the table above.
- A remote group is active if the fence names it as owner and is not `released`, and standby otherwise.
- If this process owns the disk, remote groups are standby and the fence is not read. Otherwise the fence is read with a
  settled read, bounded by a few seconds; on failure the command returns BUSY so the initiator retries.
- If the fence names the local group but this process does not own the disk (it restarted), the local group is standby.
- Supported states: active/optimized, standby, transitioning.

**SET TARGET PORT GROUPS** (MAINTENANCE OUT 0x0A).
- Local group to active/optimized: take ownership (section 4), and reply once the disk is being served. If this process
  already owns it, reply GOOD at once. Concurrent requests share one takeover.
- Local group to standby: release, then GOOD.
- A remote group to standby: accepted and ignored, since activating the local group implies it.
- A remote group to active, an unsupported state, or an unknown group: a CHECK CONDITION, with nothing changed. The whole
  parameter list is checked before anything is done.
- A failed or timed-out takeover returns SET TARGET PORT GROUPS COMMAND FAILED (0x670A) and leaves the host in standby. A
  takeover that then completes late must be released, not served.
- The wait and the load fit well within the kernel's default 30 s `cmd_time_out`. The takeover is bounded below that, so it
  cannot use `TcmuServiceConfig.acquireTimeout` (60 s).

STPG and RTPG must not block the device's ring thread.

### 7. Task management

No change: TMR entries are still only logged **[call]**. A command already consumed is either completed here, in order with
later ones, or fenced. After a takeover an old host's late write cannot commit. `Todo.txt` and `DESIGN.md` record this
as the answer to the open question.

## Failure behavior

| Event | Result |
|-------|--------|
| The active host dies | The initiator activates another path. I/O pauses for its own detection time plus about 5.5 s and the takeover. |
| The active host loses its initiator network only | The same. The old host finds it is fenced within about a second, drops its caches and reports standby. |
| The initiator returns to the old host | Standby, until an STPG activates it, which loads the disk afresh. |
| The active host loses Aspen | Writes wait, and reads once the lease lapses. After 15 s it steps down and the initiator activates another host. |
| `vdisk serve` restarts, `single`, write-through | Nothing acknowledged is lost. |
| `vdisk serve` restarts, `single`, write-back | Acknowledged, unflushed writes are lost, and a filesystem mounted on a live initiator can be silently corrupted. |
| Two initiators activate different hosts | Ownership moves back and forth. It is slow but safe. |

## Testing

- **Lease:** an injected clock and controllable fence reads, not real waits. An expired lease holds a cache hit; a renewal
  releases it; a moved fence fails it; the lease counts from when the read began; a takeover committed but not yet applied
  is seen (see `TakeoverReadSuite`).
- **Takeover:** two `DiskHandle`s on one in-process Aspen. The new owner serves nothing before the wait ends; it skips the wait
  after a clean release; an owner that releases during its own wait does not mark the fence.
- **Write-through:** crash-only close right after each acknowledged WRITE, WRITE SAME, COMPARE AND WRITE, partial and whole
  UNMAP and FORMAT UNIT, then reopen: the change is there.
- **SCSI:** golden vectors for INQUIRY, VPD 0x83, RTPG and STPG, and each state's sense data.
- **Failover:** two `FakeKernel` rings with their `TcmuDevice`s, on one Aspen: write at A, activate B, read at B, write at B,
  read at A (rejected), activate A, read B's data.
- **Configfs:** group discovery on a temporary tree, including no local group and several.
- **CLI:** the flags, both set commands, and the refused combination, including a race between the two commands.
- **On a real kernel:** two VMs, since one kernel cannot hold two servers. A script and a guide, run by hand as root. It has to
  confirm what could not be checked from the headers and tcmu-runner: that the kernel passes MAINTENANCE IN and OUT through,
  that it does not apply its own ALUA state checks, and that Linux `scsi_dh_alua` sends STPG when only the standby path is
  left.

Tests run in parallel, are deterministic and do not wait for real time.

## Documents to update

`vdisk/DESIGN.md` (sections 3, 4, 6, 8, 9, 11, 14), `vdisk/CLAUDE.md`, `docs/vdisk-tcmu-setup.md` (a two-host section with
targetcli groups and a `multipath.conf`; correct "as on power loss"; unmount before a planned restart of a write-back disk),
`scripts/vdisk-e2e/`, and `Todo.txt`.

## Left to the builder

- Names, file layout, config key and fence encodings, and how write-through is threaded through `VirtualDisk`.
- Where the lease and the access state live, and how tests control the clock.
- The exact deadline of a lease renewal, of the RTPG fence read and of the takeover, within the bounds above.
- Phasing. A sensible order: write-through and its CLI (useful alone), the lease, the fence and takeover, then ALUA.

Not left open: **check the kernel before building section 6 [call].** Section 6 rests on the kernel passing MAINTENANCE IN and
OUT to user space. That can be tested with today's server on one machine: export a disk with a port group configured, send
RTPG and STPG, and see whether the device's uio event counter rises with each (`vdisk serve` never writes its debug trace,
so its log cannot show it). It needs root, so the user runs it from a small script. If they do not arrive, stop and revise
section 6 (the device's `alua_support` attribute, or writing group states to configfs) rather than build on it. Sections 1
to 4 do not depend on the result.

# vdisk ALUA Failover and Write-Through Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Two hosts can serve one virtual disk active/passive, and a failover loses no acknowledged write and serves no old read.

**Architecture:** Disks become write-through by default: every modifying command waits for its own commits. Each owner holds a
5 s lease, renewed by a settled read of the fence, and completes no read without it. A takeover of an ALUA disk waits out the
previous owner's lease. The SCSI layer reports and accepts explicit ALUA, and maps it to `LockableBlockDevice.acquire/release`.

**Tech Stack:** Scala 3, Aspen client transactions, TCMU/configfs, ScalaTest (`IntegrationTestSuite`), bash for e2e.

**Spec:** `docs/superpowers/specs/2026-12-03-vdisk-alua-failover-design.md`

## Global Constraints

- Read `src/main/scala/org/aspen_ddp/aspen/vdisk/CLAUDE.md` and `DESIGN.md` first. Scala 3 quiet syntax, indented
  if/then/else, 120 columns, os-lib for files.
- Work on `main`, no feature branch. End every commit message with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Persisted formats may change freely; no compatibility code.
- Defaults: write cache `write-through`, access `single`. `alua` with `write-back` is never allowed.
- Lease 5 s, renewal every 1 s, takeover margin 500 ms, step-down after 15 s, takeover bound for STPG 25 s.
- No round trip to Aspen on a cache-hit read, and no configfs read for a data command.
- All `VirtualDisk` state is under its monitor, which is never held across a Future. Nothing blocks a ring thread.
- Tests are deterministic and never wait in real time for the lease, a renewal or the takeover wait. Run one suite with
  `sbt 'testOnly *SuiteName'`. Full runs use a 100 s timeout.
- Paths below are relative to `src/main/scala/org/aspen_ddp/aspen/vdisk/` (main) and
  `src/test/scala/org/aspen_ddp/aspen/vdisk/` (test) unless they start with `docs/`, `scripts/` or `Todo.txt`.

## Review Focus

1. A large WRITE SAME that is not block-aligned, on a write-through disk: it must not take one commit round trip per MiB in
   sequence, or it runs past the kernel's 30 s `cmd_time_out`. (Task 3)
2. `vdisk delete` while a server owns the disk but is idle: the server must notice and report `Fenced`, not go on serving
   its cache or retry forever. (Task 4)
3. A takeover attempt that committed but reported failure, then retried: the retry sees its own fence and must not forget
   that the owner before it may still hold a lease. (Task 5)
4. An initiator asking for RTPG with a short allocation length (Linux probes with a small buffer first): truncated data with
   the full length in the header, never an error or an overflow. (Task 8)
5. An STPG that timed out, followed by another: the second must get its own takeover, and the first's late one must not leave
   the host serving without having told anyone. (Task 8)

## File Structure

| File | Responsibility |
|------|----------------|
| `DiskSettings.scala` (new) | `WriteCache`, `DiskAccess`, `DiskSettings`, their encoding and the forbidden pair |
| `OwnerLease.scala` (new) | Pure lease arithmetic and waiters; no Aspen |
| `Fence.scala`, `DiskCatalog.scala` | Fence contents, takeover, release mark, settings in the config |
| `VirtualDisk.scala` | Write-through, lease renewal and read gating, step-down |
| `DiskHandle.scala`, `BlockDevice.scala` | Takeover wait, release mark, non-owner grow, new trait members |
| `tcmu/PortGroups.scala` (new) | `PortGroup`/`TargetPort` and their discovery from configfs |
| `tcmu/scsi/Alua.scala` (new) | Access state, RTPG, STPG, VPD designators |
| `tcmu/scsi/{Emulation,ScsiCommands,ScsiResult,Cdb}.scala`, `tcmu/{TcmuService,DeviceSettings,Configfs}.scala` | Wiring |
| `cmdline/{Main,VdiskArgs}.scala` | Flags and `set-*` commands |

---

### Task 1: Script that checks the kernel passes ALUA commands through

Tasks 7 to 9 depend on its result. Tasks 2 to 6 do not, so go on with them while the user runs it.

**Files:** Create `scripts/vdisk-e2e/alua-check.sh`; modify `scripts/vdisk-e2e/README.md`.

**Interfaces:** Consumes `common.sh` (`require_root`, `backstore_dir`, `wait_for_device`, `$IQN`, `$LOG`, `die`).

- [ ] **Step 1: Write the script.** It runs after `setup.sh`, against today's server, and:
  1. requires `sg_raw` (sg3_utils);
  2. creates `$(backstore_dir)/alua/aspen_check`, writes `1` to its `tg_pt_gp_id`, and writes `aspen_check` to
     `/sys/kernel/config/target/iscsi/$IQN/tpgt_1/lun/lun_0/alua_tg_pt_gp`;
  3. records the line count of `$LOG`, then sends RTPG `a3 0a 00 00 00 00 00 00 00 80 00 00` (128 bytes in) and STPG
     `a4 0a 00 00 00 00 00 00 00 08 00 00` with the 8 bytes `00 00 00 00 00 00 00 01`;
  4. passes when new log lines contain `op=0xa3` and `op=0xa4` (changed since: `vdisk serve` never writes those lines, so
     the script counts the device's uio events). Today's server rejects both with INVALID COMMAND OPERATION CODE, so
     `sg_raw`'s exit status is ignored;
  5. reads one block with `dd iflag=direct`, to show the kernel does not reject I/O in a group at its default state;
  6. on exit (trap) writes `default_tg_pt_gp` back to `alua_tg_pt_gp` and removes the group;
  7. prints `PASS` or `FAIL: <which>`, plus the device's `attrib/alua_support` if that file exists.
- [ ] **Step 2: Check it.** `bash -n scripts/vdisk-e2e/alua-check.sh`, and `shellcheck` if installed. Expected: no output.
- [ ] **Step 3: Describe it in the README**, then commit: `vdisk-e2e: check that the kernel passes RTPG and STPG through`.
- [ ] **Step 4: Ask the user to run it** (root): `setup.sh`, then `alua-check.sh`, and to paste the output. **On FAIL, do not
  start Task 7**: take the output back to the user and revise section 6 of the spec.

---

### Task 2: Disk settings and their CLI

**Files:**
- Create: `DiskSettings.scala`
- Modify: `DiskConfig.scala`, `DiskCatalog.scala`, `cmdline/VdiskArgs.scala`, `cmdline/Main.scala`
- Test: `DiskCatalogSuite.scala`, `cmdline/MainSuite.scala`

**Interfaces (produces):**

```scala
enum WriteCache(val label: String):
  case WriteThrough extends WriteCache("write-through")
  case WriteBack extends WriteCache("write-back")
enum DiskAccess(val label: String):
  case Single extends DiskAccess("single")
  case Alua extends DiskAccess("alua")
// Each companion: def parse(s: String): Option[...], by label

final case class DiskSettings(writeCache: WriteCache = WriteCache.WriteThrough, access: DiskAccess = DiskAccess.Single):
  def invalid: Option[String]   // Some(reason) for Alua + WriteBack
  def toArray: Array[Byte]
object DiskSettings:
  def fromArray(arr: Array[Byte]): DiskSettings

// DiskInfo gains a last field: settings: DiskSettings
// DiskConfig gains: val SettingsKey: Key = Key("settings")
// DiskCatalog:
def create(client, name, allocator, size, logicalBlockSize = 4096, settings: DiskSettings = DiskSettings()): Future[DiskInfo]
def changeSettings(client: AspenClient, name: String, change: DiskSettings => DiskSettings): Future[DiskInfo]
```

Both settings share one key, so one `KeyRevision` requirement covers both and two concurrent changes cannot make the pair.
The reason text is: `an alua disk must be write-through: a failover would lose writes acknowledged from memory`.

- [ ] **Step 1: Write the failing catalog tests**, with these assertions:
  - `create defaults to write-through and single`: `load(...).settings should be (DiskSettings())`.
  - `create keeps the given settings`: for `DiskSettings(WriteBack, Single)` and `DiskSettings(WriteThrough, Alua)`.
  - `create refuses an alua write-back disk`: fails with `InvalidRequest`, and `load` then fails with `DiskNotFound`.
  - `changeSettings changes one setting and keeps the other`.
  - `changeSettings to the current value commits nothing`: the config object's key revision of `SettingsKey` is unchanged.
  - `changeSettings refuses the pair`, from both directions: `InvalidRequest`, and the stored value is unchanged.
  - `concurrent changes cannot make an alua write-back disk`: start both `_.copy(writeCache = WriteBack)` and
    `_.copy(access = Alua)` together; exactly one fails with `InvalidRequest`, and `load(...).settings.invalid should be (None)`.
  - `changeSettings of an unknown disk`: `DiskNotFound`.
- [ ] **Step 2: Run** `sbt 'testOnly *DiskCatalogSuite'`. Expected: does not compile.
- [ ] **Step 3: Implement.** `changeSettings` follows `grow`: `transactUntilSuccessful`, re-reading the settings on each
  attempt, `StopRetrying` for a final error, and no transaction when nothing changes.
- [ ] **Step 4: Run the suite.** Expected: PASS.
- [ ] **Step 5: Write the failing CLI tests** in `MainSuite`, in its existing style: `create` accepts `--write-cache` and
  `--access` with the defaults above; unknown values are parse errors; `set-write-cache <config> <disk> write-back` and
  `set-access <config> <disk> alua` parse; `create --write-cache write-back --access alua` is rejected while parsing; and
  `formatDiskInfo` includes `write-through` and `single`.
- [ ] **Step 6: Implement the CLI.** `VdiskArgs` gains `writeCache: WriteCache` and `access: DiskAccess`. Add commands
  `set-write-cache` and `set-access`. On success they print the disk line, then:
  - both: `Takes effect once each server of this disk is restarted, or its backstore re-added. Then log in again or rescan on the initiator.`
  - `set-access alua`: `Restart the server already serving this disk before adding it on a second host: until then it may acknowledge writes from memory.`
  - `set-access single`: `Stop every other host's server of this disk first: one still in alua mode can take the disk back.`
  - `diskErrorMessage` also covers `InvalidRequest`.
- [ ] **Step 7: Run** `sbt 'testOnly *DiskCatalogSuite *vdisk.cmdline.MainSuite'`. Expected: PASS.
- [ ] **Step 8: Commit** `vdisk: write-cache and access settings, chosen at creation or by set-write-cache and set-access`.

---

### Task 3: Write-through

**Files:**
- Modify: `VirtualDisk.scala`, `DiskHandle.scala`, `BlockDevice.scala`, `tcmu/DeviceSettings.scala`,
  `tcmu/scsi/Emulation.scala`, `tcmu/scsi/ScsiCommands.scala`, `tcmu/TcmuService.scala`
- Test: create `WriteThroughSuite.scala`; modify `tcmu/EmulationSuite.scala`, `tcmu/ScsiCommandsSuite.scala`,
  `tcmu/FakeBlockDevice.scala`, and every suite that creates a disk and expects write-back

**Interfaces:**
- Consumes: Task 2's `DiskSettings`.
- Produces:
  - `LockableBlockDevice.settings: DiskSettings`: the settings as of `DiskHandle.open`, never re-read by the handle.
  - `VirtualDisk.acquire(client, name, config, settings: Option[DiskSettings] = None, beforeOverwrite)`; None uses the disk's
    stored settings. `DiskHandle` passes its own.
  - `DeviceSettings` gains `writeBack: Boolean`.
  - `FakeBlockDevice` gains `@volatile var settings: DiskSettings = DiskSettings()`.

- [ ] **Step 1: Keep the existing suites on write-back.** Pass `settings = DiskSettings(WriteCache.WriteBack)` in the
  `createDisk` helpers of `VirtualDiskSuite`, `VirtualDiskFailureSuite`, `TakeoverReadSuite`, `DiskHandleSuite` and
  `TcmuIntegrationSuite`. Run those suites. Expected: PASS.
- [ ] **Step 2: Write `WriteThroughSuite`** (an `IntegrationTestSuite` like `DiskHandleSuite`, with the `Held` 10 s coalescing
  window, so anything that waits for writeback times out). "Crash" is `close()`, followed by a new `VirtualDisk.acquire`:
  - `an acknowledged write survives a crash`, for one segment and for a write across two block objects.
  - `an acknowledged whole-block unmap survives a crash`: reads zeros, and `blockPointer` is None in the new owner's map.
  - `an acknowledged partial unmap survives a crash`.
  - `a partial unmap of a block whose deletion is still running waits for it`: hold a whole-block unmap with
    `deleteLookupGate`, then unmap part of the same block. The second must not complete before the gate opens.
  - `a write waits only for its own commit`: hold the first write's commit with `commitGate`; a write to another block
    completes.
  - `writes during a block's commit share the next one`: hold a commit, issue 4 writes to that block, release, and expect
    exactly 2 data transactions in `stats` for the 5 writes.
  - `a write-back disk still completes a write from memory`.
  - `a handle keeps the settings it was opened with`: open, `changeSettings` to write-back, acquire; a write is still durable
    when acknowledged.
- [ ] **Step 3: Run it.** Expected: the durability tests FAIL.
- [ ] **Step 4: Implement in `VirtualDisk`.** On a write-through disk, `write` treats every write as `fua`. `applyUnmap` puts
  its zeros with `fua = true`, and completes after those waits and `awaitDeletes(nextDeleteSeq)`. It always awaits the
  deletions, even when it queued none, since an earlier unmap of the same block may still be in a running map transaction.
- [ ] **Step 5: Run it.** Expected: PASS.
- [ ] **Step 6: Write the failing SCSI tests.**
  - `EmulationSuite`: caching page byte 2 is `0x04` with `writeBack = true` and `0x00` with `false`; DPOFUA is set in both;
    MODE SELECT accepts only the current value in each.
  - `ScsiCommandsSuite`: `a chunked WRITE SAME has several chunks in flight`: with `auto = false`, a 64 MiB unaligned WRITE SAME
    has exactly 16 `write` calls outstanding, and completing one issues the next. `a failed chunk fails the command only once
    the chunks in flight have ended`, so the range lock is held until then.
- [ ] **Step 7: Implement.** `Emulation`'s mode pages take `DeviceSettings`. `writeSame` keeps at most 16 chunks in flight; all
  chunks carry the same data, so order does not matter. `TcmuService.serve` sets `writeBack` from `device.settings`. Update
  the existing sequential-chunk tests.
- [ ] **Step 8: Run** `sbt 'testOnly *vdisk.*'`. Expected: PASS.
- [ ] **Step 9: Commit** `vdisk: write-through disks acknowledge a change once it is committed`.

---

### Task 4: The owner's lease

**Files:**
- Create: `OwnerLease.scala`
- Modify: `VDiskConfig.scala`, `VirtualDisk.scala`
- Test: create `OwnerLeaseSuite.scala` (plain `AnyFunSuite`) and `LeaseSuite.scala` (`IntegrationTestSuite with LaggingStores`);
  modify the suites named in Step 5

**Interfaces (produces):**

```scala
/** Times are nanoseconds of one monotonic clock */
final class OwnerLease(duration: FiniteDuration, start: Long, clock: () => Long):
  def valid: Boolean                        // lock-free: one volatile read and a clock read
  def lastRenewal: Long                     // start of the last successful renewal, else `start`
  def renewed(readBegan: Long): Unit        // never moves the expiry back; completes waiters if now valid
  def whenValid: Future[Unit]               // completed at once when valid
  def stop(err: VDiskError): Unit           // fails present and later waiters

// VDiskConfig gains, with comments saying that every host must use the same values:
leaseDuration: FiniteDuration = 5.seconds
leaseRenewInterval: FiniteDuration = 1.second
leaseMargin: FiniteDuration = 500.millis
stepDownAfter: FiniteDuration = 15.seconds
nanoTime: () => Long = () => System.nanoTime()
// and: require(leaseRenewInterval < leaseDuration)

// VirtualDisk:
private[vdisk] def renewLease(): Future[Unit]   // one renewal; never fails
```

- [ ] **Step 1: Write `OwnerLeaseSuite`** with a settable clock: valid until exactly `start + duration`; `renewed(t)` gives
  `t + duration`, not now + duration; an older renewal arriving late does not shorten it; a waiter completes on a renewal that
  makes it valid, and not on one whose `t + duration` has already passed; `stop` fails waiters and later `whenValid` calls.
  Compare times by subtraction: `nanoTime` may be negative or wrap.
- [ ] **Step 2: Run, implement, run.** Expected: FAIL to compile, then PASS.
- [ ] **Step 3: Write `LeaseSuite`**, with a settable `nanoTime` and the timer out of the way (`leaseRenewInterval` 30 min and
  `leaseDuration` 1 h, moving the fake clock in hours; `stepDownAfter` 3 h). `renewLease()` is called directly:
  - `an expired lease holds a cached read until it is renewed`: write, read, advance past the lease, read again and assert it has
    not completed; `renewLease()` completes it with the right bytes, and `fetchCount` is unchanged.
  - `an expired lease holds a read of an unallocated block` and `... a read that had to fetch`: hold the fetch with `readGate` and
    advance the clock before releasing it.
  - `an idle fenced owner finds out`: B acquires; A's `renewLease()` makes `A.state` `Fenced`; a held cached read fails with
    `Fenced`.
  - `a takeover that its stores have not applied is seen`: with the fence in the lagging pool, acknowledge B's takeover only, as
    `TakeoverReadSuite.whileUnapplied` does. A's renewal must end `Fenced`, not renewed.
  - `a failed renewal leaves the lease as it was`: make the fence read fail through a `private[vdisk] var fenceReader` hook.
  - `an owner of a deleted disk is fenced`: `DiskCatalog.delete`, then `renewLease()`: `Fenced`.
  - `an alua owner steps down after 15 s without a renewal`: failed renewal at just under `stepDownAfter`: still `Serving`; just
    over: `Fenced`, and a held read and a held write fail with `Fenced`. `a single owner never steps down`.
  - `renewals run by themselves`: `leaseRenewInterval = 5.millis` with `fenceReader` counting calls; the third call completes a
    promise the test waits for. After `close()` no further call starts.
- [ ] **Step 4: Implement in `VirtualDisk`.**
  - `acquire` reads the clock **before** `takeOwnership` and passes it as the lease's start.
  - `renewLease` notes the time, reads the fence with `client.settledReaderBy(2.seconds.fromNow)`, and then: same revision →
    `renewed(began)`; another revision, or `InvalidObject` → `stop(Fenced)`; anything else → step down if due, at warn.
  - The next renewal is scheduled `leaseRenewInterval` after the last began, or at once if that has passed. Never two at a time.
    Cancelled by `stop`, which also calls `lease.stop`.
  - `read` checks the lease once, after all its segments are assembled. When it is valid, it adds no Future hop to a read that
    is already complete.
- [ ] **Step 5: Keep the older suites off the lease timer.** Suites where an owner must learn of a fencing only through a commit
  (`DiskHandleSuite`, `VirtualDiskFailureSuite`, `VirtualDiskSuite`, `TakeoverReadSuite`, `TcmuIntegrationSuite`) use
  `leaseDuration = 1.hour, leaseRenewInterval = 30.minutes` in every `VDiskConfig` they build, including where they relied on
  the default argument. Put it in a shared test object `VDiskTestConfig.NoRenewals`.
- [ ] **Step 6: Run** `sbt 'testOnly *vdisk.*'` three times. Expected: PASS each time.
- [ ] **Step 7: Commit** `vdisk: an owner serves reads only under a lease, and finds out it was fenced`.

---

### Task 5: Takeover wait, clean release and non-owner grow

**Files:**
- Modify: `Fence.scala`, `DiskCatalog.scala`, `VirtualDisk.scala`, `BlockDevice.scala`, `DiskHandle.scala`
- Test: `DiskHandleSuite.scala`, `DiskCatalogSuite.scala`; create `TakeoverWaitSuite.scala`; modify `tcmu/FakeBlockDevice.scala`

**Interfaces:**
- Consumes: Task 4's lease settings and `renewLease`.
- Produces:

```scala
final case class FenceState(epoch: Long, owner: UUID, portGroup: Int, released: Boolean)  // EncodedSize = 29
// FenceState.Initial = FenceState(0L, new UUID(0L, 0L), 0, released = true): a first takeover waits for nobody

// DiskCatalog
final case class Takeover(state: FenceState, revision: ObjectRevision, mayBeLeased: Boolean)
def takeOwnership(client, info, owner: UUID, portGroup: Int, access: DiskAccess, beforeOverwrite = ...): Future[Takeover]
def markReleased(client, info, owned: FenceState, revision: ObjectRevision): Future[Unit]   // one attempt
def readFence(client, info, within: FiniteDuration): Future[FenceState]                     // settled

// BlockDevice.scala
enum LockState: case Unlocked, Acquiring, Locked, Fenced; case Failed(reason: String)
trait LockableBlockDevice:
  def acquire(portGroup: Int = 0): Future[Unit]
  def fenceState(within: FiniteDuration): Future[FenceState]
  def diskId: UUID

// DiskHandle
@volatile private[vdisk] var takeoverWait: FiniteDuration => Future[Unit]   // default: backgroundTaskManager.schedule
```

`mayBeLeased` is true if **any** attempt replaced a fence that could cover a live lease: for `Alua`, one not `released`; for
`Single`, one not `released` whose `portGroup` is not 0. Attempts are or-ed because a retry after a lost reply reads this
takeover's own fence. `DiskCatalog.delete` passes group 0 and `Single`, and ignores `mayBeLeased`.

- [ ] **Step 1: Write the failing catalog tests.** Fence round trip (29 bytes); a first takeover is not `mayBeLeased`; the whole
  table above, for both access modes; `a retry does not forget the owner it replaced`: the first attempt commits but reports
  failure. Use `beforeOverwrite` to let the first attempt's read happen, then commit the same owner's fence from outside and
  let the overwrite abort. The result is `mayBeLeased` although the fence it finally replaced is its own.
  `markReleased` sets the flag and keeps epoch, owner and group, and fails without changing anything once the fence has moved.
- [ ] **Step 2: Implement and run** `sbt 'testOnly *DiskCatalogSuite'`. Expected: PASS.
- [ ] **Step 3: Write `TakeoverWaitSuite`** on an `Alua` disk. `takeoverWait` records its argument and returns a promise:
  - `a takeover serves nothing until the wait ends`: A owns; `B.acquire(2)` asks for a wait of 5.5 s (`leaseDuration +
    leaseMargin`); until the promise completes `B.lockState` is `Acquiring` and `B.read` fails with `NotOwner`; afterwards B
    reads what A wrote.
  - `the wait starts only after the fence has moved`: when `takeoverWait` is called, `fenceState` already names B's group.
  - `no wait after a clean release`, `no wait for a new disk`, `a wait after a crash` (`close()`).
  - `a release during the takeover waits for it, then marks the fence`.
  - `close during the wait leaves the fence unmarked, and the next owner waits`.
  - `an owner fenced during its wait does not serve`: C acquires while B waits; B's `acquire` fails with `Fenced`.
  - `the lease is valid when serving begins`: the fake clock moves 5.5 s during the wait; B's first read completes without a
    further renewal.
  - `a single disk does not wait for a crashed single owner`, and `it waits for a crashed alua one`.
- [ ] **Step 4: Implement.**
  - The `VirtualDisk` is built, and renewing, before the wait. After it, `DiskHandle` calls `renewLease()` and fails the takeover
    with the disk's error unless its state is `Serving`.
  - `release`: flush, close the disk, then `markReleased`, only if the flush succeeded. A failed mark is logged at info and
    ignored. A release never overlaps its own takeover's wait, because `release` already waits for the pending takeover.
  - `lockState` is `Acquiring` while `takeover` is set.
- [ ] **Step 5: Write the failing grow test** in `DiskHandleSuite`: `grow without ownership grows the disk and takes nothing`:
  size and `geometry` are updated, and the fence's epoch is unchanged. Also for a handle whose disk is `Fenced`. Replace any
  test that expects `NotOwner` from `grow`.
- [ ] **Step 6: Implement it** with `DiskCatalog.grow`, updating `lastGeometry`.
- [ ] **Step 7: Run** `sbt 'testOnly *vdisk.*'`. Expected: PASS.
- [ ] **Step 8: Commit** `vdisk: a takeover of an alua disk waits out the previous owner's lease`.

---

### Task 6: Identity from the Aspen disk id

**Files:** Modify `tcmu/TcmuService.scala`, `tcmu/DeviceSettings.scala`, `tcmu/Configfs.scala`; test `tcmu/TcmuServiceSuite.scala`,
`tcmu/ConfigfsSuite.scala`, `tcmu/FakeTcmuKernel.scala`, `tcmu/FakeBlockDevice.scala`.

**Interfaces:** Consumes `LockableBlockDevice.diskId`. Produces `DeviceSettings.wwn == device.diskId.toString`.

- [ ] **Step 1: Write the failing test** in `TcmuServiceSuite`: `two hosts' devices for one disk have the same identity`: two
  minors with different device names over fakes with the same `diskId` return identical VPD 0x80 and 0x83 pages; a different
  `diskId` gives different ones.
- [ ] **Step 2: Run it** (FAIL), then implement. Delete `Configfs.unitSerial`, `KernelView.serial`, the `serial` parameter of
  `FakeTcmuKernel.addDevice`, and their tests: nothing uses them any more.
- [ ] **Step 3: Run** `sbt 'testOnly *vdisk.tcmu.*'`. Expected: PASS.
- [ ] **Step 4: Commit** `vdisk: a device's serial and NAA id come from the Aspen disk`.

---

### Task 7: Port groups from configfs

**Do not start before Task 1's script has passed on a real kernel.**

**Files:** Create `tcmu/PortGroups.scala`; modify `tcmu/Configfs.scala`; test `tcmu/ConfigfsSuite.scala`, `tcmu/FakeTcmuKernel.scala`.

**Interfaces (produces):**

```scala
final case class TargetPort(relativeId: Int, protocolId: Int, enabled: Boolean)
final case class PortGroup(name: String, id: Int, preferred: Boolean, implicitTransSecs: Int, ports: List[TargetPort])
final case class PortGroups(all: List[PortGroup]):
  def local: Either[String, (PortGroup, TargetPort)]  // the one group with an enabled port, and its first enabled port
// Configfs
def portGroups(hba: String, device: String): PortGroups     // blocking; sorted by id; without default_tg_pt_gp
// FakeTcmuKernel
def addPortGroup(minor: Int, name: String, id: Int, tpgt: Int, relativeId: Int, enabled: Boolean): Unit
```

Files read, as in tcmu-runner's `alua.c:tcmu_get_alua_grp` and `target.c:tcmu_get_tgt_port`:
- `<device>/alua/<group>/{tg_pt_gp_id,preferred,implicit_trans_secs,members}`.
- Each `members` line is `<fabric>/<wwn>/tpgt_<n>/lun_<m>`; the fabric `iSCSI` is the directory `iscsi`.
- The port is under `<target root>/<fabric>/<wwn>/tpgt_<n>/`: `enable`, `lun/lun_<m>/statistics/scsi_port/indx`,
  `lun/lun_<m>/statistics/scsi_transport/proto_id`. The target root is `core / os.up`.

- [ ] **Step 1: Write the failing tests:** two groups with one enabled; `default_tg_pt_gp` ignored; a group with no members; no
  `alua` directory gives an empty list; a member line that does not parse names the file; `local` with none
  (`no port group has an enabled port`) and with two (the message names both groups); two enabled ports in one group are fine.
- [ ] **Step 2: Run (FAIL), implement, run** `sbt 'testOnly *ConfigfsSuite'` (PASS).
- [ ] **Step 3: Commit** `vdisk.tcmu: read a device's port groups from configfs`.

---

### Task 8: ALUA in the SCSI layer

**Files:**
- Create: `tcmu/scsi/Alua.scala`
- Modify: `tcmu/scsi/Cdb.scala` (`MaintenanceOut = 0xA4`), `tcmu/scsi/ScsiResult.scala`, `tcmu/scsi/Emulation.scala`,
  `tcmu/scsi/ScsiCommands.scala`
- Test: create `tcmu/AluaSuite.scala`; modify `tcmu/ScsiCommandsSuite.scala`, `tcmu/EmulationSuite.scala`

**Interfaces:**
- Consumes: `PortGroups` (Task 7); `acquire(portGroup)`, `release`, `fenceState`, `lockState` (Task 5).
- Produces:

```scala
// Sense: Transitioning = check(2, 0x040A); StpgFailed = check(4, 0x670A); the existing Fenced is 0x040B, standby
// ScsiResult: Busy = ScsiResult(ScsiStatus.Busy)
final class Alua(device: LockableBlockDevice, groups: () => PortGroups, requiredSize: () => Long, failures: FailureLog,
                 takeoverTimeout: FiniteDuration = 25.seconds)(using ExecutionContext):
  def refusal: Option[ScsiResult]                              // for data commands and TEST UNIT READY; no I/O
  def report(cdb: Array[Byte]): Future[(ScsiResult, Array[Byte])]                      // RTPG
  def set(cdb: Array[Byte], data: Array[Byte]): Future[(ScsiResult, Array[Byte])]      // STPG
  def designators(): Future[Array[Byte]]                       // the two VPD 0x83 descriptors, empty without a local port
// ScsiCommands gains a constructor parameter: alua: Option[Alua] = None
```

`groups()` blocks on configfs, so `Alua` calls it on a virtual thread, never on the caller's. `dataOut()` is called before that,
synchronously in `handle`.

- [ ] **Step 1: Write the failing state tests.** For each `LockState`:

  | `lockState` | `refusal` | Local group in RTPG |
  |-------------|-----------|---------------------|
  | `Locked`, `Failed` | None | `0x0` |
  | `Acquiring` | `Transitioning` | `0xF` |
  | `Unlocked`, `Fenced` | `Sense.Fenced` | `0x2` |

  In `ScsiCommandsSuite`, with an `Alua` in standby: READ, WRITE, UNMAP, SYNCHRONIZE CACHE, WRITE SAME, COMPARE AND WRITE, FORMAT
  UNIT and TEST UNIT READY are refused and the device sees no call. INQUIRY, REQUEST SENSE, MODE SENSE and both READ CAPACITYs
  succeed. Without an `Alua`, opcodes 0xA3 and 0xA4 still give INVALID COMMAND OPERATION CODE.
- [ ] **Step 2: Write the failing RTPG tests**, with golden bytes for local group 1 (port 1) and remote group 2 (port 2):
  - Local active: `00 00 00 18 | 00 85 00 01 00 00 00 01 00 00 00 01 | 02 85 00 02 00 00 00 01 00 00 00 02`. `0x85` is
    active/optimized, standby and transitioning supported.
  - Extended header (`cdb(1) & 0x20`): the length is `0x1c`, then `10 <implicitTransSecs> 00 00`, then the same descriptors.
  - A preferred group has `0x80` set in its first byte.
  - Not the owner, fence at group 2 and not released: local `2`, remote `0`. Released: both `2`. Fence at group 1 (this host
    restarted): local `2`.
  - The owner and an acquiring host make no `fenceState` call. A failed one gives `Busy`.
  - Allocation lengths 0, 4, 8 and 10 return that many bytes with the full length in the header.
  - No local group: `Sense.InvalidOpcode`, reported to `failures` once.
- [ ] **Step 3: Write the failing STPG tests** (4 reserved bytes, then `state, 0, id(2)` per group):
  - Local to `0`: `acquire(1)`, and GOOD only once it completes. `Locked` already: GOOD with no `acquire`.
  - Local to `2`: `release`, then GOOD.
  - `[1 → 0, 2 → 2]`: GOOD, `acquire(1)` only. Remote to `0`, an unknown group, state `1`, or the local group listed twice with
    different states: `Sense.InvalidFieldInParamList`, and no call, even when the bad descriptor comes last.
  - A list length of 0: GOOD. One that is not 4 plus a multiple of 4, or longer than the data: `Sense.ParamListLength`.
  - A failed `acquire`: `StpgFailed`. `geometry.size < requiredSize()` after it: `release`, `StpgFailed`, reported.
  - `a takeover that times out is released` (`takeoverTimeout = 10.millis`, `acquire` held): `StpgFailed`, then `release` is
    called. `an STPG after a timed-out one makes its own acquire call`.
- [ ] **Step 4: Write the failing INQUIRY tests.** With an `Alua`: standard data byte 5 is `0x20`, and VPD 0x83 ends with
  `51 94 00 04 00 00 00 01` and `51 95 00 04 00 00 00 01` (iSCSI, protocol 5) with the page length to match. Without one, both
  are as now, byte for byte.
- [ ] **Step 5: Run** `sbt 'testOnly *AluaSuite *EmulationSuite *ScsiCommandsSuite'`. Expected: does not compile.
- [ ] **Step 6: Implement.** RTPG is 0xA3 and STPG 0xA4, each with service action `0x0A`; other service actions stay INVALID
  COMMAND OPERATION CODE. Both lengths are CDB bytes 6 to 9. The RTPG fence read is bounded by 3 s. After a timeout, `release()`
  is enough: it waits for the pending takeover and then gives the disk up. A failure to read configfs is `Busy`, reported.
- [ ] **Step 7: Run the three suites.** Expected: PASS.
- [ ] **Step 8: Commit** `vdisk.tcmu: explicit ALUA: RTPG, STPG and access states`.

---

### Task 9: Serve ALUA disks, and fail over

**Files:** Modify `tcmu/TcmuService.scala`; test `tcmu/TcmuServiceSuite.scala`; create `tcmu/FailoverSuite.scala`.

**Interfaces:** Consumes everything above. Produces no new API.

- [ ] **Step 1: Write the failing lifecycle tests** in `TcmuServiceSuite`, with a fake whose settings are `alua`:
  - An add, and a startup-scan add, serve without `acquire`; TEST UNIT READY gives 2/04/0B.
  - A kernel size above the disk's calls `grow` and still not `acquire`.
  - `alua` with write-back settings: the add replies `-EINVAL` and the log line has the reason.
  - A remove calls `release`.
  - A `single` add is unchanged.
- [ ] **Step 2: Run (FAIL), implement, run (PASS).** `add` skips `acquire` for `alua` and builds
  `Alua(d, () => configfs.portGroups(hba, device), () => commands.settings.size, failures)`. The size is read through a function
  because a reconfig changes it.
- [ ] **Step 3: Write `FailoverSuite`.** Two `FakeTcmuKernel`s with a `TcmuService` each, over one in-process Aspen and one `alua`
  disk, each kernel with both groups and its own enabled. The lease's timer is off and `takeoverWait` returns at once, except
  where a test holds it. Move the `run` helper and CDB builders out of `TcmuIntegrationSuite` into a shared trait rather than
  copying them:
  - `failover keeps every acknowledged write`: STPG A; write X at A; drop A's handle crash-only; STPG B; read X at B.
  - `a live old owner is cut off`: STPG A; write and read X at A (cached); STPG B; write Y over it at B. After A's renewal, a read
    at A gives 2/04/0B. RTPG at A reports group 2 active. STPG A, and a read at A gives Y.
  - `probes on the standby path move nothing`: with A active, send READ, TEST UNIT READY, INQUIRY, READ CAPACITY and RTPG to B; the
    fence's epoch is unchanged and A still writes.
  - `a write in flight at the old owner is never acknowledged after the takeover`: hold A's commit with `commitGate`, STPG B,
    release the gate. A's write ends 2/04/0B, and B reads the old bytes.
  - `a restarted server is in standby until it is activated again`.
- [ ] **Step 4: Run** `sbt 'testOnly *FailoverSuite *TcmuServiceSuite *TcmuIntegrationSuite'` five times. Expected: PASS each time.
- [ ] **Step 5: Run the whole suite**: `timeout 100 sbt test`. Expected: PASS. If the timeout cuts off a run that is still making
  progress, say so and run it again with a longer one.
- [ ] **Step 6: Commit** `vdisk: serve alua disks in standby until the initiator activates them`.

---

### Task 10: Documents and the two-host test

**Files:** Modify `DESIGN.md`, `CLAUDE.md`, `docs/vdisk-tcmu-setup.md`, `scripts/vdisk-e2e/README.md`, `Todo.txt`; create
`scripts/vdisk-e2e/alua-host.sh` and `scripts/vdisk-e2e/alua-failover.sh`.

- [ ] **Step 1: `DESIGN.md`.** Sections 3 (settings), 4 (fence fields, lease, takeover wait, and the safety argument from the
  spec), 5 (write-through), 6 (states, release mark, non-owner grow), 8 (alua add, identity), 9 (ALUA commands, WCE, TPGS),
  11 (failure table from the spec), 12 (new suites) and 14. Section 14 drops the lazy-fencing, TMR and Part 3 items, and gains
  the suspended-host limitation and that persistent reservations are per host. Correct every "as on power loss": it holds only
  when the initiator went down too.
- [ ] **Step 2: `CLAUDE.md`.** Change the write-back bullet to write-through by default, and add one bullet each for the lease and
  for explicit ALUA. Keep it an index.
- [ ] **Step 3: Setup guide.** Write-cache modes and the restart hazard of write-back (unmount before a planned restart); the
  `set-*` commands; a "Two hosts" section: the same IQN on both, TPG 1 and TPG 2 with each host enabling only its own, port
  groups `host1` (id 1) and `host2` (id 2) on both hosts, kernel group states left alone, growing on both hosts, changing
  access mode in the safe order, hosts that must not be suspended, and this `multipath.conf`, marked *verify on first run*:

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
- [ ] **Step 4: Scripts.** `alua-host.sh <1|2>` configures one VM as that host, reusing `common.sh`. `alua-failover.sh` runs on the
  initiator: it writes with `fio --verify=crc32c` through the multipath device, and prompts the operator to `kill -9` the active
  host's server, then to cut its initiator network, then to cut its Aspen network. After each it checks that I/O resumed and that
  the data verifies. The README lists what it must confirm: RTPG and STPG reach the server, the kernel applies no ALUA state check
  of its own, and `scsi_dh_alua` sends STPG when only a standby path is left. Check both with `bash -n`.
- [ ] **Step 5: `Todo.txt`.** Remove the ALUA item. Add `vdisk: run scripts/vdisk-e2e/alua-failover.sh on two VMs` in its place,
  and remove that once the user has run it.
- [ ] **Step 6: Commit** `vdisk: document write-through and ALUA failover; two-host scripts`.
- [ ] **Step 7: Ask the user to run the two-VM test**, and report it as not yet done until they have.

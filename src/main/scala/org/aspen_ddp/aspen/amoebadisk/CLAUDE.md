### Amoeba disks
- A virtual block device on Aspen. `DiskCatalog` names disks in registry namespace `amoeba-disk`; CLI `amoeba-disk
  create`, `list`, `grow`, `delete`, `set-write-cache`, `set-access`. Full design: `DESIGN.md` here; setup:
  `docs/amoeba-disk-tcmu-setup.md`
- Per disk: a KV config object (geometry plus a `DataObjectTKVL` block map) and a DataObject fence. The owner takes
  ownership by overwriting the fence and every commit carries a `SharedRevisionLock` on it, so a newer owner fences
  out older ones
- An ordinary read can miss a commit the old owner was acknowledged, so a read whose result nothing checks must be
  settled (`client.settledReader`): the config in `acquire`, the block map, and whatever a block learns its revision
  from. Once the revision is known, fetches are ordinary and compared with it (`DESIGN.md` section 4)
- Write-through by default: a write or unmap completes once committed. Write-back is opt-in: WRITE completes from
  memory, durable at FLUSH/FUA, and a server restart under a live initiator can silently corrupt its filesystem. Block
  objects are the largest multiple of the logical block size <= the allocator's `maxObjectSize`
- One UNMAP or WRITE SAME covers at most 1024 block objects (`DeviceSettings.maxUnmapBlocks`), because a write-through
  unmap waits for its deletions and the kernel fails a command after 30 s. FORMAT UNIT has no limit
- Lease: an owner serves reads only under a 5 s lease that it renews every second with a settled read of the fence
  (`OwnerLease`, `VirtualDisk.renewLease`). Taking an `alua` disk waits it out unless the fence is marked `released`
  (`DiskHandle`). The durations are in `AmoebaDiskConfig` and must be the same on every host (`DESIGN.md` section 4)
- Explicit ALUA: an `alua` disk is served in standby on every host until an initiator activates one with SET TARGET PORT
  GROUPS (`tcmu.scsi.Alua`). The port groups come from configfs; the access state is never written there. A takeover
  that is given up must be cancelled before the initiator is answered (`DESIGN.md` section 9). Its check runs for each
  command on the ring's thread, so `DiskHandle.lockState` and `VirtualDisk.state` take no monitor
- Per-disk `DiskSettings` (write cache, access mode) live under one config key `settings`, so one `KeyRevision`
  covers both and `DiskCatalog.changeSettings` cannot let two changes make an alua write-back pair. CLI: `create
  --write-cache/--access`, `set-write-cache`, `set-access`
- A block's clean (`CleanBlock`) and dirty (`SegmentSnapshot`) pieces are kept sorted and non-overlapping, and are
  never coalesced: random 4 KiB writes or fetches leave a block as ~1000 pieces. A scan or sort of all of them cost
  60-70 us per cache-hit read, so a read looks only at the pieces in its range: `VirtualDisk.gaps`, `covers` and
  `assemble` binary search, and `SegmentMap.slice` takes the dirty ones. A commit makes a fixed number of linear passes
  (`snapshot`, `overlapping`, `mergeAll`, `removeUpTo`), never one per write
- The block map's `LruTierCache(anyRoot = true)` relies on it being the single writer; `BlockMap.refresh` clears it
  (`client/tkvl/CLAUDE.md`)
- `amoeba-disk serve` drives the kernel's TCMU interface directly through FFM (`amoebadisk.tcmu`: netlink, configfs, the
  `/dev/uioN` ring, SCSI emulation in `amoebadisk.tcmu.scsi`; Java parts under `src/main/java/.../amoebadisk`) and owns
  `org.kernel.TCMUService1` on the system D-Bus so targetcli sees `user:aspen`. It runs as root and refuses to start
  while tcmu-runner holds that name. `LockableBlockDevice` is the frontend seam

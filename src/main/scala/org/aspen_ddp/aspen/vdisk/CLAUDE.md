### VDisks
- A virtual block device on Aspen. `DiskCatalog` names disks in registry namespace `vdisk`; CLI `vdisk create`,
  `vdisk list`, `vdisk grow`, `vdisk delete`. Full design: `DESIGN.md` here; setup: `docs/vdisk-tcmu-setup.md`
- Per disk: a KV config object (geometry plus a `DataObjectTKVL` block map) and a DataObject fence. The owner takes
  ownership by overwriting the fence and every commit carries a `SharedRevisionLock` on it, so a newer owner fences
  out older ones
- An ordinary read can miss a commit the old owner was acknowledged, so a read whose result nothing checks must be
  settled (`client.settledReader`): the config in `acquire`, the block map, and whatever a block learns its revision
  from. Once the revision is known, fetches are ordinary and compared with it (`DESIGN.md` section 4)
- Write-back: WRITE completes from memory; durable at FLUSH/FUA. Block objects are the largest multiple of the
  logical block size <= the allocator's `maxObjectSize`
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
- `vdisk serve` drives the kernel's TCMU interface directly through FFM (`vdisk.tcmu`: netlink, configfs, the
  `/dev/uioN` ring, SCSI emulation in `vdisk.tcmu.scsi`; Java parts under `src/main/java/.../vdisk`) and owns
  `org.kernel.TCMUService1` on the system D-Bus so targetcli sees `user:aspen`. It runs as root and refuses to start
  while tcmu-runner holds that name. `LockableBlockDevice` is the frontend seam
